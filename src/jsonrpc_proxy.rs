use crate::assets;
use crate::state::{ProcessKind, ProcessStatus, State as ProcessState};
use anyhow::{Context, Result};
use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::extract::{Request, State};
use axum::http::header::CONNECTION;
use axum::http::{HeaderMap, HeaderName, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use nix::errno::Errno;
use nix::sys::signal::kill;
use nix::unistd::Pid;
use rand::prelude::IndexedRandom;
use serde_json::Value;
use std::collections::{BTreeSet, HashSet};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinHandle;

type UpstreamResolver = Arc<dyn Fn(u32) -> String + Send + Sync>;
type NodeSelector = Arc<dyn Fn(&[u32]) -> Option<u32> + Send + Sync>;
type LogSink = Arc<dyn Fn(String) + Send + Sync>;

const SHUTDOWN_GRACE_PERIOD: Duration = Duration::from_secs(5);

#[derive(Clone)]
struct ProxyState {
    processes: Arc<Mutex<ProcessState>>,
    http: reqwest::Client,
    request_sequence: Arc<AtomicU64>,
    snoop_jsonrpc: bool,
    upstream_resolver: UpstreamResolver,
    node_selector: NodeSelector,
    log_sink: LogSink,
}

pub(crate) struct JsonRpcProxyReservation {
    listener: TcpListener,
    http: reqwest::Client,
    port_offset: u32,
}

#[derive(Debug)]
pub(crate) struct JsonRpcProxyHandle {
    shutdown_tx: Option<oneshot::Sender<()>>,
    server_task: Option<JoinHandle<()>>,
    intentional_shutdown: Arc<AtomicBool>,
    failure_rx: Option<oneshot::Receiver<String>>,
}

impl JsonRpcProxyReservation {
    pub(crate) fn start(
        self,
        processes: Arc<Mutex<ProcessState>>,
        snoop_jsonrpc: bool,
    ) -> JsonRpcProxyHandle {
        let config = ProxyConfig::production(snoop_jsonrpc, self.port_offset);
        start_with_config(self.listener, self.http, processes, config)
    }
}

impl JsonRpcProxyHandle {
    pub(crate) fn take_failure_receiver(&mut self) -> Option<oneshot::Receiver<String>> {
        self.failure_rx.take()
    }

    pub(crate) async fn shutdown(mut self) {
        self.intentional_shutdown.store(true, Ordering::SeqCst);
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(mut task) = self.server_task.take()
            && tokio::time::timeout(SHUTDOWN_GRACE_PERIOD, &mut task)
                .await
                .is_err()
        {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for JsonRpcProxyHandle {
    fn drop(&mut self) {
        self.intentional_shutdown.store(true, Ordering::SeqCst);
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

struct ProxyConfig {
    snoop_jsonrpc: bool,
    upstream_resolver: UpstreamResolver,
    node_selector: NodeSelector,
    log_sink: LogSink,
}

impl ProxyConfig {
    fn production(snoop_jsonrpc: bool, port_offset: u32) -> Self {
        Self {
            snoop_jsonrpc,
            upstream_resolver: Arc::new(move |node_id| assets::rpc_endpoint(node_id, port_offset)),
            node_selector: Arc::new(select_random_node),
            log_sink: Arc::new(|line| eprintln!("{line}")),
        }
    }
}

pub(crate) async fn reserve(port_offset: u32) -> Result<JsonRpcProxyReservation> {
    let address = SocketAddr::from((
        Ipv4Addr::UNSPECIFIED,
        assets::rpc_proxy_port(port_offset) as u16,
    ));
    reserve_at(address, port_offset).await
}

async fn reserve_at(address: SocketAddr, port_offset: u32) -> Result<JsonRpcProxyReservation> {
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("bind JSON-RPC proxy to {address}"))?;
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .pool_max_idle_per_host(0)
        .build()
        .context("build JSON-RPC proxy HTTP client")?;
    Ok(JsonRpcProxyReservation {
        listener,
        http,
        port_offset,
    })
}

fn start_with_config(
    listener: TcpListener,
    http: reqwest::Client,
    processes: Arc<Mutex<ProcessState>>,
    config: ProxyConfig,
) -> JsonRpcProxyHandle {
    let state = ProxyState {
        processes,
        http,
        request_sequence: Arc::new(AtomicU64::new(1)),
        snoop_jsonrpc: config.snoop_jsonrpc,
        upstream_resolver: config.upstream_resolver,
        node_selector: config.node_selector,
        log_sink: config.log_sink,
    };
    let app = Router::new()
        .route("/rpc", any(proxy_handler))
        .route("/rpc/", any(proxy_handler))
        .with_state(state);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let (failure_tx, failure_rx) = oneshot::channel();
    let intentional_shutdown = Arc::new(AtomicBool::new(false));
    let intentional_shutdown_for_task = Arc::clone(&intentional_shutdown);
    let server = axum::serve(listener, app).with_graceful_shutdown(async {
        let _ = shutdown_rx.await;
    });
    let server_task = tokio::spawn(async move {
        let result = server.await;
        if !intentional_shutdown_for_task.load(Ordering::SeqCst) {
            let message = match result {
                Ok(()) => "JSON-RPC proxy stopped unexpectedly".to_string(),
                Err(error) => format!("JSON-RPC proxy exited: {error}"),
            };
            let _ = failure_tx.send(message);
        }
    });

    JsonRpcProxyHandle {
        shutdown_tx: Some(shutdown_tx),
        server_task: Some(server_task),
        intentional_shutdown,
        failure_rx: Some(failure_rx),
    }
}

async fn proxy_handler(State(state): State<ProxyState>, request: Request) -> Response {
    let proxy_request_id = state.request_sequence.fetch_add(1, Ordering::Relaxed);
    let started_at = Instant::now();
    let (parts, body) = request.into_parts();
    let body = match to_bytes(body, usize::MAX).await {
        Ok(body) => body,
        Err(error) => {
            emit_failure_log(
                &state,
                None,
                proxy_request_id,
                None,
                None,
                StatusCode::BAD_REQUEST,
                started_at,
                format!("failed to read request body: {error}"),
            );
            return (
                StatusCode::BAD_REQUEST,
                format!("failed to read request body: {error}"),
            )
                .into_response();
        }
    };
    let rpc_request = RpcRequestInfo::from_body(&body);

    let candidates = {
        let processes = state.processes.lock().await;
        running_sidecar_node_ids(&processes)
    };
    let selected_node = (state.node_selector)(&candidates);
    let upstream = selected_node.map(|node_id| {
        let mut upstream = (state.upstream_resolver)(node_id);
        if let Some(query) = parts.uri.query() {
            upstream.push('?');
            upstream.push_str(query);
        }
        upstream
    });

    emit_request_log(
        &state,
        &rpc_request,
        proxy_request_id,
        selected_node,
        upstream.as_deref(),
        &body,
    );

    let (Some(node_id), Some(upstream)) = (selected_node, upstream) else {
        let message = "no running JSON-RPC sidecars available".to_string();
        emit_failure_log(
            &state,
            Some(&rpc_request),
            proxy_request_id,
            None,
            None,
            StatusCode::SERVICE_UNAVAILABLE,
            started_at,
            message.clone(),
        );
        return (StatusCode::SERVICE_UNAVAILABLE, message).into_response();
    };

    let request_headers = forwarded_headers(&parts.headers);
    let upstream_response = match state
        .http
        .request(parts.method, &upstream)
        .headers(request_headers)
        .body(body)
        .send()
        .await
    {
        Ok(response) => response,
        Err(error) => {
            let message = format!("JSON-RPC upstream unavailable: {error}");
            emit_failure_log(
                &state,
                Some(&rpc_request),
                proxy_request_id,
                Some(node_id),
                Some(&upstream),
                StatusCode::BAD_GATEWAY,
                started_at,
                message.clone(),
            );
            return (StatusCode::BAD_GATEWAY, message).into_response();
        }
    };

    let status = upstream_response.status();
    let response_headers = forwarded_headers(upstream_response.headers());
    let response_body = match upstream_response.bytes().await {
        Ok(body) => body,
        Err(error) => {
            let message = format!("failed to read JSON-RPC upstream response: {error}");
            emit_failure_log(
                &state,
                Some(&rpc_request),
                proxy_request_id,
                Some(node_id),
                Some(&upstream),
                StatusCode::BAD_GATEWAY,
                started_at,
                message.clone(),
            );
            return (StatusCode::BAD_GATEWAY, message).into_response();
        }
    };

    emit_response_log(
        &state,
        &rpc_request,
        proxy_request_id,
        node_id,
        &upstream,
        status,
        started_at.elapsed().as_millis(),
        &response_body,
    );

    let mut response = Response::new(Body::from(response_body));
    *response.status_mut() = status;
    *response.headers_mut() = response_headers;
    response
}

fn running_sidecar_node_ids(state: &ProcessState) -> Vec<u32> {
    state
        .processes
        .iter()
        .filter(|process| matches!(process.kind, ProcessKind::Sidecar))
        .filter(|process| matches!(process.last_status, ProcessStatus::Running))
        .filter_map(|process| {
            process
                .current_pid()
                .filter(|pid| is_pid_running(*pid))
                .map(|_| process.node_id)
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn is_pid_running(pid: u32) -> bool {
    match kill(Pid::from_raw(pid as i32), None) {
        Ok(()) => true,
        Err(Errno::ESRCH) => false,
        Err(_) => true,
    }
}

fn select_random_node(candidates: &[u32]) -> Option<u32> {
    candidates.choose(&mut rand::rng()).copied()
}

fn forwarded_headers(source: &HeaderMap) -> HeaderMap {
    let connection_headers = connection_header_names(source);
    let mut forwarded = HeaderMap::new();
    for (name, value) in source {
        if is_hop_by_hop_header(name) || connection_headers.contains(name) {
            continue;
        }
        forwarded.append(name.clone(), value.clone());
    }
    forwarded
}

fn connection_header_names(headers: &HeaderMap) -> HashSet<HeaderName> {
    headers
        .get_all(CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|name| HeaderName::from_bytes(name.trim().as_bytes()).ok())
        .collect()
}

fn is_hop_by_hop_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "connection"
            | "content-length"
            | "host"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "proxy-connection"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
    )
}

#[derive(Debug)]
struct RpcRequestInfo {
    calls: Vec<RpcCall>,
    batch: bool,
    parse_error: Option<String>,
}

#[derive(Debug)]
struct RpcCall {
    method: String,
    id: Option<Value>,
    params: Option<Value>,
    raw: Option<Value>,
}

impl RpcRequestInfo {
    fn from_body(body: &[u8]) -> Self {
        match serde_json::from_slice::<Value>(body) {
            Ok(Value::Array(messages)) => Self {
                calls: messages.iter().map(RpcCall::from_value).collect(),
                batch: true,
                parse_error: None,
            },
            Ok(message) => Self {
                calls: vec![RpcCall::from_value(&message)],
                batch: false,
                parse_error: None,
            },
            Err(error) => Self {
                calls: Vec::new(),
                batch: false,
                parse_error: Some(error.to_string()),
            },
        }
    }

    fn method_summary(&self) -> String {
        if self.parse_error.is_some() {
            return "<invalid JSON-RPC request>".to_string();
        }
        if self.calls.is_empty() {
            return if self.batch {
                "<empty JSON-RPC batch>".to_string()
            } else {
                "<invalid JSON-RPC request>".to_string()
            };
        }
        self.calls
            .iter()
            .map(|call| call.method.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn method_for_response(&self, response: &Value) -> &str {
        let response_id = response.as_object().and_then(|object| object.get("id"));
        if let Some(response_id) = response_id
            && let Some(call) = self
                .calls
                .iter()
                .find(|call| call.id.as_ref() == Some(response_id))
        {
            return &call.method;
        }
        if self.calls.len() == 1 {
            &self.calls[0].method
        } else {
            "<unknown JSON-RPC method>"
        }
    }
}

impl RpcCall {
    fn from_value(value: &Value) -> Self {
        let Some(object) = value.as_object() else {
            return Self {
                method: "<invalid JSON-RPC request>".to_string(),
                id: None,
                params: None,
                raw: Some(value.clone()),
            };
        };
        let (method, valid) = match object.get("method") {
            Some(Value::String(method)) => (method.clone(), true),
            Some(method) => (format!("<invalid method {}>", compact_json(method)), false),
            None => ("<missing JSON-RPC method>".to_string(), false),
        };
        Self {
            method,
            id: object.get("id").cloned(),
            params: object.get("params").cloned(),
            raw: (!valid).then(|| value.clone()),
        }
    }
}

fn emit_request_log(
    state: &ProxyState,
    request: &RpcRequestInfo,
    proxy_request_id: u64,
    node_id: Option<u32>,
    upstream: Option<&str>,
    body: &Bytes,
) {
    if !state.snoop_jsonrpc {
        let lines = if request.calls.is_empty() {
            vec![format!("[JSON-RPC] {}", request.method_summary())]
        } else {
            request
                .calls
                .iter()
                .map(|call| format!("[JSON-RPC] {}", call.method))
                .collect()
        };
        emit_text(state, lines.join("\n"));
        return;
    }

    let mut blocks = Vec::new();
    if request.calls.is_empty() {
        let mut block = verbose_header(proxy_request_id, "->", node_id, &request.method_summary());
        append_request_metadata(&mut block, upstream, body.len());
        if let Some(error) = &request.parse_error {
            append_detail(&mut block, "parse error", error);
        }
        append_detail(&mut block, "body", &format_body(body));
        blocks.push(block);
    } else {
        for call in &request.calls {
            let mut block = verbose_header(proxy_request_id, "->", node_id, &call.method);
            append_request_metadata(&mut block, upstream, body.len());
            if let Some(id) = &call.id {
                append_detail(&mut block, "id", &compact_json(id));
            }
            if let Some(params) = &call.params {
                append_detail(&mut block, "params", &pretty_json(params));
            }
            if let Some(raw) = &call.raw {
                append_detail(&mut block, "request", &pretty_json(raw));
            }
            blocks.push(block);
        }
    }
    emit_text(state, blocks.join("\n"));
}

fn append_request_metadata(output: &mut String, upstream: Option<&str>, bytes: usize) {
    if let Some(upstream) = upstream {
        append_detail(output, "upstream", upstream);
    }
    append_detail(output, "request size", &format_bytes(bytes));
}

#[allow(clippy::too_many_arguments)]
fn emit_response_log(
    state: &ProxyState,
    request: &RpcRequestInfo,
    proxy_request_id: u64,
    node_id: u32,
    upstream: &str,
    status: StatusCode,
    latency_ms: u128,
    body: &Bytes,
) {
    let parsed = serde_json::from_slice::<Value>(body);
    let messages = match &parsed {
        Ok(Value::Array(messages)) => messages.as_slice(),
        Ok(message) => std::slice::from_ref(message),
        Err(_) => &[],
    };
    let has_rpc_error = messages
        .iter()
        .any(|message| message.get("error").is_some());
    let invalid_response = !body.is_empty()
        && (matches!(&parsed, Ok(Value::Array(messages)) if messages.is_empty())
            || parsed.is_err()
            || messages.iter().any(|message| {
                message.as_object().is_none_or(|object| {
                    !object.contains_key("result") && !object.contains_key("error")
                })
            }));

    if !state.snoop_jsonrpc && status.is_success() && !has_rpc_error && !invalid_response {
        return;
    }

    let log = if state.snoop_jsonrpc {
        verbose_response_log(
            request,
            proxy_request_id,
            node_id,
            upstream,
            status,
            latency_ms,
            body,
            &parsed,
            messages,
        )
    } else {
        error_response_log(request, status, body, &parsed, messages)
    };
    emit_text(state, log);
}

#[allow(clippy::too_many_arguments)]
fn verbose_response_log(
    request: &RpcRequestInfo,
    proxy_request_id: u64,
    node_id: u32,
    upstream: &str,
    status: StatusCode,
    latency_ms: u128,
    body: &[u8],
    parsed: &Result<Value, serde_json::Error>,
    messages: &[Value],
) -> String {
    if messages.is_empty() {
        let mut block = verbose_header(
            proxy_request_id,
            "<-",
            Some(node_id),
            &request.method_summary(),
        );
        append_response_metadata(&mut block, upstream, status, latency_ms, body.len());
        if let Err(error) = parsed
            && !body.is_empty()
        {
            append_detail(&mut block, "parse error", &error.to_string());
        }
        let response = if body.is_empty() {
            "<empty>".to_string()
        } else {
            format_body(body)
        };
        append_detail(&mut block, "response", &response);
        return block;
    }

    let mut blocks = Vec::new();
    for message in messages {
        let method = request.method_for_response(message);
        let mut block = verbose_header(proxy_request_id, "<-", Some(node_id), method);
        append_response_metadata(&mut block, upstream, status, latency_ms, body.len());
        if let Some(id) = message.get("id") {
            append_detail(&mut block, "id", &compact_json(id));
        }
        if let Some(result) = message.get("result") {
            append_detail(&mut block, "result", &pretty_json(result));
        }
        if let Some(error) = message.get("error") {
            append_detail(&mut block, "error", &pretty_json(error));
        }
        if message.get("result").is_none() && message.get("error").is_none() {
            append_detail(&mut block, "response", &pretty_json(message));
        }
        blocks.push(block);
    }
    blocks.join("\n")
}

fn append_response_metadata(
    output: &mut String,
    upstream: &str,
    status: StatusCode,
    latency_ms: u128,
    bytes: usize,
) {
    append_detail(output, "upstream", upstream);
    append_detail(output, "status", &format_http_status(status));
    append_detail(output, "latency", &format!("{latency_ms} ms"));
    append_detail(output, "response size", &format_bytes(bytes));
}

fn error_response_log(
    request: &RpcRequestInfo,
    status: StatusCode,
    body: &[u8],
    parsed: &Result<Value, serde_json::Error>,
    messages: &[Value],
) -> String {
    let status_suffix = if status.is_success() {
        String::new()
    } else {
        format!(" ({})", format_http_status(status))
    };
    let error_messages = messages
        .iter()
        .filter(|message| message.get("error").is_some())
        .collect::<Vec<_>>();

    if !error_messages.is_empty() {
        return error_messages
            .into_iter()
            .map(|message| {
                let mut block = format!(
                    "[JSON-RPC ERROR] {}{status_suffix}",
                    request.method_for_response(message)
                );
                append_detail(
                    &mut block,
                    "error",
                    &pretty_json(message.get("error").expect("checked above")),
                );
                block
            })
            .collect::<Vec<_>>()
            .join("\n");
    }

    let mut block = format!(
        "[JSON-RPC ERROR] {}{status_suffix}",
        request.method_summary()
    );
    if let Err(error) = parsed
        && !body.is_empty()
    {
        append_detail(&mut block, "parse error", &error.to_string());
    }
    if !body.is_empty() {
        append_detail(&mut block, "response", &format_body(body));
    }
    block
}

#[allow(clippy::too_many_arguments)]
fn emit_failure_log(
    state: &ProxyState,
    request: Option<&RpcRequestInfo>,
    proxy_request_id: u64,
    node_id: Option<u32>,
    upstream: Option<&str>,
    status: StatusCode,
    started_at: Instant,
    error: String,
) {
    let method = request
        .map(RpcRequestInfo::method_summary)
        .unwrap_or_else(|| "<unreadable JSON-RPC request>".to_string());
    let mut output = if state.snoop_jsonrpc {
        verbose_header(proxy_request_id, "<-", node_id, &method)
    } else {
        format!("[JSON-RPC ERROR] {method} ({})", format_http_status(status))
    };
    if state.snoop_jsonrpc {
        if let Some(upstream) = upstream {
            append_detail(&mut output, "upstream", upstream);
        }
        append_detail(&mut output, "status", &format_http_status(status));
        append_detail(
            &mut output,
            "latency",
            &format!("{} ms", started_at.elapsed().as_millis()),
        );
    }
    append_detail(&mut output, "error", &error);
    emit_text(state, output);
}

fn verbose_header(
    proxy_request_id: u64,
    direction: &str,
    node_id: Option<u32>,
    method: &str,
) -> String {
    let node = node_id
        .map(|node_id| format!("node-{node_id}"))
        .unwrap_or_else(|| "no-node".to_string());
    format!(
        "{} [JSON-RPC #{proxy_request_id} {direction} {node}] {method}",
        timestamp()
    )
}

fn append_detail(output: &mut String, label: &str, value: &str) {
    let mut lines = value.lines();
    output.push_str("\n  ");
    output.push_str(label);
    output.push_str(": ");
    if let Some(first) = lines.next() {
        output.push_str(first);
    }
    for line in lines {
        output.push_str("\n    ");
        output.push_str(line);
    }
}

fn emit_text(state: &ProxyState, text: String) {
    (state.log_sink)(text);
}

fn timestamp() -> String {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_else(|_| "unknown-time".to_string())
}

fn format_http_status(status: StatusCode) -> String {
    match status.canonical_reason() {
        Some(reason) => format!("HTTP {} {reason}", status.as_u16()),
        None => format!("HTTP {}", status.as_u16()),
    }
}

fn format_bytes(bytes: usize) -> String {
    if bytes == 1 {
        "1 byte".to_string()
    } else {
        format!("{bytes} bytes")
    }
}

fn compact_json(value: &Value) -> String {
    serde_json::to_string(value).unwrap_or_else(|error| format!("<unprintable JSON: {error}>"))
}

fn pretty_json(value: &Value) -> String {
    serde_json::to_string_pretty(value)
        .unwrap_or_else(|error| format!("<unprintable JSON: {error}>"))
}

fn format_body(body: &[u8]) -> String {
    if let Ok(value) = serde_json::from_slice::<Value>(body) {
        return pretty_json(&value);
    }
    if let Ok(text) = std::str::from_utf8(body) {
        return text.to_string();
    }
    format!("0x{}", encode_hex(body))
}

fn encode_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;

    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(&mut encoded, "{byte:02x}");
    }
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::{ProcessGroup, ProcessRecord};
    use std::path::Path;
    use std::sync::Mutex as StdMutex;

    #[derive(Debug)]
    struct CapturedRequest {
        method: String,
        uri: String,
        headers: HeaderMap,
        body: Bytes,
    }

    struct MockUpstream {
        address: SocketAddr,
        requests: Arc<Mutex<Vec<CapturedRequest>>>,
        shutdown_tx: Option<oneshot::Sender<()>>,
        task: JoinHandle<()>,
    }

    impl MockUpstream {
        async fn shutdown(mut self) {
            if let Some(tx) = self.shutdown_tx.take() {
                let _ = tx.send(());
            }
            let _ = self.task.await;
        }
    }

    fn process_record(node_id: u32, kind: ProcessKind, status: ProcessStatus) -> ProcessRecord {
        ProcessRecord {
            id: format!("process-{node_id}"),
            node_id,
            kind,
            group: ProcessGroup::Validators1,
            command: "test".to_string(),
            args: Vec::new(),
            cwd: "/tmp".to_string(),
            pid: Some(std::process::id()),
            pid_handle: None,
            shutdown_handle: None,
            stdout_path: "/tmp/stdout".to_string(),
            stderr_path: "/tmp/stderr".to_string(),
            started_at: None,
            stopped_at: None,
            exit_code: None,
            exit_signal: None,
            last_status: status,
        }
    }

    async fn process_state(path: &Path) -> ProcessState {
        ProcessState::new(path.join("state.json")).await.unwrap()
    }

    async fn spawn_mock_upstream(
        response_status: StatusCode,
        response_body: Bytes,
    ) -> MockUpstream {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let response_body_for_handler = response_body.clone();
        let app = Router::new()
            .route(
                "/rpc",
                any(
                    move |State(requests): State<Arc<Mutex<Vec<CapturedRequest>>>>,
                          request: Request| {
                        let response_body = response_body_for_handler.clone();
                        async move {
                            let (parts, body) = request.into_parts();
                            let body = to_bytes(body, usize::MAX).await.unwrap();
                            requests.lock().await.push(CapturedRequest {
                                method: parts.method.to_string(),
                                uri: parts.uri.to_string(),
                                headers: parts.headers,
                                body,
                            });
                            let mut response = Response::new(Body::from(response_body));
                            *response.status_mut() = response_status;
                            response.headers_mut().insert(
                                axum::http::header::CONTENT_TYPE,
                                "application/json".parse().unwrap(),
                            );
                            if response_status.is_redirection() {
                                response.headers_mut().insert(
                                    axum::http::header::LOCATION,
                                    "/redirected".parse().unwrap(),
                                );
                            }
                            response
                                .headers_mut()
                                .insert("x-upstream", "mock".parse().unwrap());
                            response
                        }
                    },
                ),
            )
            .with_state(Arc::clone(&requests));
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = shutdown_rx.await;
                })
                .await
                .unwrap();
        });
        MockUpstream {
            address,
            requests,
            shutdown_tx: Some(shutdown_tx),
            task,
        }
    }

    async fn spawn_test_proxy(
        processes: Arc<Mutex<ProcessState>>,
        upstream: String,
        snoop_jsonrpc: bool,
    ) -> (SocketAddr, JsonRpcProxyHandle, Arc<StdMutex<Vec<String>>>) {
        let reservation = reserve_at(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 0)
            .await
            .unwrap();
        let address = reservation.listener.local_addr().unwrap();
        let logs = Arc::new(StdMutex::new(Vec::new()));
        let log_sink = {
            let logs = Arc::clone(&logs);
            Arc::new(move |line| logs.lock().unwrap().push(line)) as LogSink
        };
        let config = ProxyConfig {
            snoop_jsonrpc,
            upstream_resolver: Arc::new(move |_| upstream.clone()),
            node_selector: Arc::new(|candidates| candidates.first().copied()),
            log_sink,
        };
        let handle = start_with_config(reservation.listener, reservation.http, processes, config);
        (address, handle, logs)
    }

    fn test_http_client() -> reqwest::Client {
        reqwest::Client::builder().no_proxy().build().unwrap()
    }

    #[tokio::test]
    async fn running_sidecars_are_live_and_deduplicated() {
        let temp = tempfile::tempdir().unwrap();
        let mut state = process_state(temp.path()).await;
        state.processes = vec![
            process_record(2, ProcessKind::Sidecar, ProcessStatus::Running),
            process_record(1, ProcessKind::Sidecar, ProcessStatus::Running),
            process_record(1, ProcessKind::Sidecar, ProcessStatus::Running),
            process_record(3, ProcessKind::Node, ProcessStatus::Running),
            process_record(4, ProcessKind::Sidecar, ProcessStatus::Stopped),
        ];

        assert_eq!(running_sidecar_node_ids(&state), vec![1, 2]);
    }

    #[tokio::test]
    async fn reservation_rejects_conflicts_before_server_start() {
        let first = reserve_at(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 0)
            .await
            .unwrap();
        let address = first.listener.local_addr().unwrap();

        assert!(reserve_at(address, 0).await.is_err());

        drop(first);
        let rebound = reserve_at(address, 0).await.unwrap();
        drop(rebound);
    }

    #[tokio::test]
    async fn unexpected_server_completion_notifies_lifecycle_owner() {
        let temp = tempfile::tempdir().unwrap();
        let processes = Arc::new(Mutex::new(process_state(temp.path()).await));
        let (proxy_address, mut proxy, _) =
            spawn_test_proxy(processes, "http://127.0.0.1:1/rpc".to_string(), false).await;
        let failure = proxy.take_failure_receiver().unwrap();

        drop(proxy.shutdown_tx.take());
        let error = tokio::time::timeout(Duration::from_secs(1), failure)
            .await
            .unwrap()
            .unwrap();

        assert!(error.contains("stopped unexpectedly"));
        proxy.shutdown().await;
        let rebound = TcpListener::bind(proxy_address).await.unwrap();
        drop(rebound);
    }

    #[test]
    fn extracts_calls_and_formats_non_json_bodies() {
        let single = RpcRequestInfo::from_body(
            br#"{"jsonrpc":"2.0","id":1,"method":"info_get_status","params":[]}"#,
        );
        assert!(!single.batch);
        assert_eq!(single.calls[0].method, "info_get_status");
        assert_eq!(single.calls[0].id, Some(Value::from(1)));
        assert_eq!(single.calls[0].params, Some(Value::Array(Vec::new())));

        let batch = RpcRequestInfo::from_body(
            br#"[{"jsonrpc":"2.0","id":1,"method":"one"},{"jsonrpc":"2.0","id":2,"method":"two"}]"#,
        );
        assert!(batch.batch);
        assert_eq!(batch.calls.len(), 2);
        assert_eq!(batch.method_summary(), "one, two");

        let malformed = RpcRequestInfo::from_body(b"{broken");
        assert!(malformed.parse_error.is_some());
        assert_eq!(malformed.method_summary(), "<invalid JSON-RPC request>");

        assert_eq!(format_body(&[0xff, 0x00, 0x7f]), "0xff007f");
    }

    #[test]
    fn strips_hop_by_hop_and_connection_named_headers() {
        let mut headers = HeaderMap::new();
        headers.insert(CONNECTION, "x-remove".parse().unwrap());
        headers.insert("x-remove", "remove-me".parse().unwrap());
        headers.insert("x-keep", "keep-me".parse().unwrap());
        headers.insert(axum::http::header::CONTENT_LENGTH, "42".parse().unwrap());

        let forwarded = forwarded_headers(&headers);

        assert_eq!(forwarded.get("x-keep").unwrap(), "keep-me");
        assert!(!forwarded.contains_key("x-remove"));
        assert!(!forwarded.contains_key(CONNECTION));
        assert!(!forwarded.contains_key(axum::http::header::CONTENT_LENGTH));
    }

    #[tokio::test]
    async fn forwards_batch_request_and_preserves_upstream_response() {
        let upstream_body = Bytes::from_static(
            br#"[{"jsonrpc":"2.0","id":2,"result":{"height":7}},{"jsonrpc":"2.0","id":1,"error":{"code":-1,"message":"rejected"}}]"#,
        );
        let upstream = spawn_mock_upstream(StatusCode::IM_A_TEAPOT, upstream_body.clone()).await;
        let temp = tempfile::tempdir().unwrap();
        let mut state = process_state(temp.path()).await;
        state.processes.push(process_record(
            1,
            ProcessKind::Sidecar,
            ProcessStatus::Running,
        ));
        let processes = Arc::new(Mutex::new(state));
        let upstream_url = format!("http://{}/rpc", upstream.address);
        let (proxy_address, proxy, logs) = spawn_test_proxy(processes, upstream_url, true).await;
        let request_body = Bytes::from_static(
            br#"[{"jsonrpc":"2.0","id":1,"method":"one","params":{"amount":3}},{"jsonrpc":"2.0","id":2,"method":"two","params":[]}]"#,
        );

        let response = test_http_client()
            .post(format!("http://{proxy_address}/rpc?trace=yes"))
            .header("content-type", "application/json")
            .header("x-forwarded-test", "kept")
            .header("connection", "x-remove")
            .header("x-remove", "removed")
            .body(request_body.clone())
            .send()
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::IM_A_TEAPOT);
        assert_eq!(response.headers()["content-type"], "application/json");
        assert_eq!(response.headers()["x-upstream"], "mock");
        assert_eq!(response.bytes().await.unwrap(), upstream_body);

        let requests = upstream.requests.lock().await;
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, "POST");
        assert_eq!(requests[0].uri, "/rpc?trace=yes");
        assert_eq!(requests[0].headers["x-forwarded-test"], "kept");
        assert!(!requests[0].headers.contains_key("x-remove"));
        assert_eq!(requests[0].body, request_body);
        drop(requests);

        {
            let logs = logs.lock().unwrap();
            assert_eq!(logs.len(), 2);
            assert!(logs[0].contains("[JSON-RPC #1 -> node-1] one"));
            assert!(logs[0].contains("[JSON-RPC #1 -> node-1] two"));
            assert!(logs[0].contains(&format!(
                "upstream: http://{}/rpc?trace=yes",
                upstream.address
            )));
            assert!(logs[0].contains("params: {"));
            assert!(logs[0].contains("\"amount\": 3"));
            assert!(logs[0].contains("params: []"));
            assert!(logs[1].contains("[JSON-RPC #1 <- node-1] two"));
            assert!(logs[1].contains("result: {"));
            assert!(logs[1].contains("\"height\": 7"));
            assert!(logs[1].contains("[JSON-RPC #1 <- node-1] one"));
            assert!(logs[1].contains("status: HTTP 418 I'm a teapot"));
            assert!(logs[1].contains("error: {"));
            assert!(logs[1].contains("\"message\": \"rejected\""));
        }

        proxy.shutdown().await;
        upstream.shutdown().await;
    }

    #[tokio::test]
    async fn default_log_shows_invalid_upstream_response_without_request_body() {
        let upstream_body = Bytes::from_static(b"not-json-response");
        let upstream = spawn_mock_upstream(StatusCode::OK, upstream_body.clone()).await;
        let temp = tempfile::tempdir().unwrap();
        let mut state = process_state(temp.path()).await;
        state.processes.push(process_record(
            1,
            ProcessKind::Sidecar,
            ProcessStatus::Running,
        ));
        let processes = Arc::new(Mutex::new(state));
        let upstream_url = format!("http://{}/rpc", upstream.address);
        let (proxy_address, proxy, logs) = spawn_test_proxy(processes, upstream_url, false).await;
        let malformed = Bytes::from_static(b"{broken");

        let response = test_http_client()
            .post(format!("http://{proxy_address}/rpc"))
            .body(malformed.clone())
            .send()
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.bytes().await.unwrap(), upstream_body);
        assert_eq!(upstream.requests.lock().await[0].body, malformed);

        {
            let logs = logs.lock().unwrap();
            assert_eq!(logs.len(), 2);
            assert_eq!(logs[0], "[JSON-RPC] <invalid JSON-RPC request>");
            assert!(!logs[0].contains("{broken"));
            assert!(logs[1].starts_with("[JSON-RPC ERROR] <invalid JSON-RPC request>"));
            assert!(logs[1].contains("parse error:"));
            assert!(logs[1].contains("response: not-json-response"));
        }

        proxy.shutdown().await;
        upstream.shutdown().await;
    }

    #[tokio::test]
    async fn default_log_shows_only_method_for_success_and_payload_for_rpc_error() {
        let success_body =
            Bytes::from_static(br#"{"jsonrpc":"2.0","id":1,"result":{"api_version":"2.0.0"}}"#);
        let success_upstream = spawn_mock_upstream(StatusCode::OK, success_body).await;
        let temp = tempfile::tempdir().unwrap();
        let mut state = process_state(temp.path()).await;
        state.processes.push(process_record(
            1,
            ProcessKind::Sidecar,
            ProcessStatus::Running,
        ));
        let processes = Arc::new(Mutex::new(state));
        let success_url = format!("http://{}/rpc", success_upstream.address);
        let (proxy_address, proxy, logs) = spawn_test_proxy(processes, success_url, false).await;

        let response = test_http_client()
            .post(format!("http://{proxy_address}/rpc"))
            .body(r#"{"jsonrpc":"2.0","id":1,"method":"info_get_status","params":[]}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            logs.lock().unwrap().as_slice(),
            ["[JSON-RPC] info_get_status"]
        );

        proxy.shutdown().await;
        success_upstream.shutdown().await;

        let error_body = Bytes::from_static(
            br#"{"jsonrpc":"2.0","id":7,"error":{"code":-32001,"message":"block not found","data":{"height":99}}}"#,
        );
        let error_upstream = spawn_mock_upstream(StatusCode::OK, error_body).await;
        let temp = tempfile::tempdir().unwrap();
        let mut state = process_state(temp.path()).await;
        state.processes.push(process_record(
            1,
            ProcessKind::Sidecar,
            ProcessStatus::Running,
        ));
        let processes = Arc::new(Mutex::new(state));
        let error_url = format!("http://{}/rpc", error_upstream.address);
        let (proxy_address, proxy, logs) = spawn_test_proxy(processes, error_url, false).await;

        let response = test_http_client()
            .post(format!("http://{proxy_address}/rpc"))
            .body(r#"{"jsonrpc":"2.0","id":7,"method":"chain_get_block","params":{"height":99}}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        {
            let logs = logs.lock().unwrap();
            assert_eq!(logs.len(), 2);
            assert_eq!(logs[0], "[JSON-RPC] chain_get_block");
            assert!(logs[1].starts_with("[JSON-RPC ERROR] chain_get_block"));
            assert!(logs[1].contains("\"code\": -32001"));
            assert!(logs[1].contains("\"message\": \"block not found\""));
            assert!(logs[1].contains("\"height\": 99"));
            assert!(!logs[0].contains("height"));
        }

        proxy.shutdown().await;
        error_upstream.shutdown().await;
    }

    #[tokio::test]
    async fn forwards_bodies_larger_than_axums_default_limit() {
        let upstream = spawn_mock_upstream(StatusCode::OK, Bytes::from_static(b"ok")).await;
        let temp = tempfile::tempdir().unwrap();
        let mut state = process_state(temp.path()).await;
        state.processes.push(process_record(
            1,
            ProcessKind::Sidecar,
            ProcessStatus::Running,
        ));
        let processes = Arc::new(Mutex::new(state));
        let upstream_url = format!("http://{}/rpc", upstream.address);
        let (proxy_address, proxy, _) = spawn_test_proxy(processes, upstream_url, false).await;
        let request_body = Bytes::from(vec![b'x'; 2 * 1024 * 1024 + 1]);

        let response = test_http_client()
            .post(format!("http://{proxy_address}/rpc"))
            .body(request_body.clone())
            .send()
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(upstream.requests.lock().await[0].body, request_body);
        proxy.shutdown().await;
        upstream.shutdown().await;
    }

    #[tokio::test]
    async fn discovers_new_sidecars_and_releases_proxy_port_on_shutdown() {
        let upstream_body = Bytes::from_static(br#"{"jsonrpc":"2.0","id":1,"result":{}}"#);
        let upstream = spawn_mock_upstream(StatusCode::OK, upstream_body).await;
        let temp = tempfile::tempdir().unwrap();
        let processes = Arc::new(Mutex::new(process_state(temp.path()).await));
        let upstream_url = format!("http://{}/rpc", upstream.address);
        let (proxy_address, mut proxy, logs) =
            spawn_test_proxy(Arc::clone(&processes), upstream_url, false).await;
        let proxy_failure = proxy.take_failure_receiver().unwrap();
        let client = test_http_client();
        let request_body = r#"{"jsonrpc":"2.0","id":1,"method":"info_get_status","params":[]}"#;

        let unavailable = client
            .post(format!("http://{proxy_address}/rpc"))
            .body(request_body)
            .send()
            .await
            .unwrap();
        assert_eq!(unavailable.status(), StatusCode::SERVICE_UNAVAILABLE);

        processes.lock().await.processes.push(process_record(
            3,
            ProcessKind::Sidecar,
            ProcessStatus::Running,
        ));
        let available = client
            .post(format!("http://{proxy_address}/rpc"))
            .body(request_body)
            .send()
            .await
            .unwrap();
        assert_eq!(available.status(), StatusCode::OK);
        assert_eq!(upstream.requests.lock().await.len(), 1);
        {
            let logs = logs.lock().unwrap();
            assert_eq!(logs.len(), 3);
            assert_eq!(logs[0], "[JSON-RPC] info_get_status");
            assert!(
                logs[1]
                    .starts_with("[JSON-RPC ERROR] info_get_status (HTTP 503 Service Unavailable)")
            );
            assert!(logs[1].contains("error: no running JSON-RPC sidecars available"));
            assert_eq!(logs[2], "[JSON-RPC] info_get_status");
        }

        proxy.shutdown().await;
        assert!(proxy_failure.await.is_err());
        let rebound = TcpListener::bind(proxy_address).await.unwrap();
        drop(rebound);
        upstream.shutdown().await;
    }

    #[tokio::test]
    async fn returns_bad_gateway_without_retrying_an_unavailable_upstream() {
        let resetting_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let unavailable_address = resetting_listener.local_addr().unwrap();
        let connection_count = Arc::new(AtomicU64::new(0));
        let connection_count_for_task = Arc::clone(&connection_count);
        let accept_task = tokio::spawn(async move {
            while let Ok(Ok((stream, _))) =
                tokio::time::timeout(Duration::from_millis(250), resetting_listener.accept()).await
            {
                connection_count_for_task.fetch_add(1, Ordering::Relaxed);
                drop(stream);
            }
        });
        let temp = tempfile::tempdir().unwrap();
        let mut state = process_state(temp.path()).await;
        state.processes.push(process_record(
            1,
            ProcessKind::Sidecar,
            ProcessStatus::Running,
        ));
        state.processes.push(process_record(
            2,
            ProcessKind::Sidecar,
            ProcessStatus::Running,
        ));
        let processes = Arc::new(Mutex::new(state));
        let resolver_calls = Arc::new(AtomicU64::new(0));
        let reservation = reserve_at(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 0)
            .await
            .unwrap();
        let proxy_address = reservation.listener.local_addr().unwrap();
        let resolver = {
            let resolver_calls = Arc::clone(&resolver_calls);
            Arc::new(move |_| {
                resolver_calls.fetch_add(1, Ordering::Relaxed);
                format!("http://{unavailable_address}/rpc")
            }) as UpstreamResolver
        };
        let config = ProxyConfig {
            snoop_jsonrpc: false,
            upstream_resolver: resolver,
            node_selector: Arc::new(|candidates| candidates.first().copied()),
            log_sink: Arc::new(|_| {}),
        };
        let proxy = start_with_config(reservation.listener, reservation.http, processes, config);

        let response = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap()
            .post(format!("http://{proxy_address}/rpc"))
            .body("{}")
            .send()
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        assert_eq!(resolver_calls.load(Ordering::Relaxed), 1);
        accept_task.await.unwrap();
        assert_eq!(connection_count.load(Ordering::Relaxed), 1);
        proxy.shutdown().await;
    }

    #[tokio::test]
    async fn preserves_redirect_response_without_following_it() {
        let upstream = spawn_mock_upstream(
            StatusCode::TEMPORARY_REDIRECT,
            Bytes::from_static(b"redirect"),
        )
        .await;
        let temp = tempfile::tempdir().unwrap();
        let mut state = process_state(temp.path()).await;
        state.processes.push(process_record(
            1,
            ProcessKind::Sidecar,
            ProcessStatus::Running,
        ));
        let processes = Arc::new(Mutex::new(state));
        let upstream_url = format!("http://{}/rpc", upstream.address);
        let (proxy_address, proxy, logs) = spawn_test_proxy(processes, upstream_url, false).await;

        let response = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap()
            .post(format!("http://{proxy_address}/rpc"))
            .body(r#"{"jsonrpc":"2.0","id":1,"method":"chain_get_block"}"#)
            .send()
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(response.headers()["location"], "/redirected");
        assert_eq!(upstream.requests.lock().await.len(), 1);
        {
            let logs = logs.lock().unwrap();
            assert_eq!(logs.len(), 2);
            assert_eq!(logs[0], "[JSON-RPC] chain_get_block");
            assert!(
                logs[1]
                    .starts_with("[JSON-RPC ERROR] chain_get_block (HTTP 307 Temporary Redirect)")
            );
            assert!(logs[1].contains("response: redirect"));
        }
        proxy.shutdown().await;
        upstream.shutdown().await;
    }
}
