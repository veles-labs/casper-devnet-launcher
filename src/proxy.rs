//! One network listener for RPC, diagnostics and live contract prints.

use crate::state::State as ProcessState;
use crate::{
    assets, assets::AssetsLayout, diagnostics_port, jsonrpc_proxy, print_output::PrintHub,
};
use anyhow::{Context, Result};
use axum::Router;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, oneshot, watch};
use tokio::task::JoinHandle;

pub(crate) struct ProxyReservation {
    listener: TcpListener,
    http: reqwest::Client,
    port_offset: u32,
}

#[derive(Debug)]
pub(crate) struct ProxyHandle {
    pub(crate) shutdown: watch::Sender<bool>,
    server_task: Option<JoinHandle<()>>,
    intentional_shutdown: Arc<AtomicBool>,
    failure_rx: Option<oneshot::Receiver<String>>,
}

impl ProxyReservation {
    #[cfg(test)]
    pub(crate) fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    #[cfg(test)]
    pub(crate) fn into_parts(self) -> (TcpListener, reqwest::Client) {
        (self.listener, self.http)
    }

    pub(crate) fn start(
        self,
        layout: &AssetsLayout,
        processes: Arc<Mutex<ProcessState>>,
        prints: PrintHub,
        snoop_jsonrpc: bool,
    ) -> ProxyHandle {
        let (shutdown, _) = watch::channel(false);
        let app = jsonrpc_proxy::router(self.http, processes, snoop_jsonrpc, self.port_offset)
            .merge(diagnostics_port::router(layout, shutdown.subscribe()))
            .merge(prints.router(shutdown.subscribe()));
        serve(self.listener, app, shutdown)
    }
}

pub(crate) async fn reserve(port_offset: u32) -> Result<ProxyReservation> {
    reserve_at(
        SocketAddr::from((
            Ipv4Addr::UNSPECIFIED,
            assets::rpc_proxy_port(port_offset) as u16,
        )),
        port_offset,
    )
    .await
}

pub(crate) async fn reserve_at(address: SocketAddr, port_offset: u32) -> Result<ProxyReservation> {
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("bind network proxy to {address}"))?;
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .pool_max_idle_per_host(0)
        .build()
        .context("build proxy HTTP client")?;
    Ok(ProxyReservation {
        listener,
        http,
        port_offset,
    })
}

pub(crate) fn serve(
    listener: TcpListener,
    app: Router,
    shutdown: watch::Sender<bool>,
) -> ProxyHandle {
    let (failure_tx, failure_rx) = oneshot::channel();
    let intentional_shutdown = Arc::new(AtomicBool::new(false));
    let intentional = Arc::clone(&intentional_shutdown);
    let mut shutdown_rx = shutdown.subscribe();
    let server_task = tokio::spawn(async move {
        let result = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                wait_shutdown(&mut shutdown_rx).await;
            })
            .await;
        if !intentional.load(Ordering::SeqCst) {
            let error = match result {
                Ok(()) => "network proxy stopped unexpectedly".to_string(),
                Err(error) => format!("network proxy exited: {error}"),
            };
            let _ = failure_tx.send(error);
        }
    });
    ProxyHandle {
        shutdown,
        server_task: Some(server_task),
        intentional_shutdown,
        failure_rx: Some(failure_rx),
    }
}

pub(crate) async fn wait_shutdown(shutdown: &mut watch::Receiver<bool>) {
    if !*shutdown.borrow() {
        let _ = shutdown.wait_for(|stopped| *stopped).await;
    }
}

impl ProxyHandle {
    pub(crate) fn take_failure_receiver(&mut self) -> Option<oneshot::Receiver<String>> {
        self.failure_rx.take()
    }

    pub(crate) async fn shutdown(mut self) {
        self.intentional_shutdown.store(true, Ordering::SeqCst);
        self.shutdown.send_replace(true);
        if let Some(mut task) = self.server_task.take()
            && tokio::time::timeout(Duration::from_secs(5), &mut task)
                .await
                .is_err()
        {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for ProxyHandle {
    fn drop(&mut self) {
        self.intentional_shutdown.store(true, Ordering::SeqCst);
        self.shutdown.send_replace(true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consensus_key_provider::ConsensusKeyProviderConfig;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixListener;
    use tokio::process::Command;

    async fn websocket(
        http: &reqwest::Client,
        address: SocketAddr,
        path: &str,
    ) -> reqwest::Upgraded {
        let response = http
            .get(format!("http://{address}{path}"))
            .header("connection", "upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-version", "13")
            .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 101);
        response.upgrade().await.unwrap()
    }

    // These fixtures only receive small, unmasked server frames.
    async fn frame(socket: &mut reqwest::Upgraded) -> (u8, String) {
        tokio::time::timeout(Duration::from_secs(3), async {
            let opcode = socket.read_u8().await.unwrap() & 0xf;
            let length = socket.read_u8().await.unwrap();
            assert!(length < 126);
            let mut bytes = vec![0; length as usize];
            socket.read_exact(&mut bytes).await.unwrap();
            (opcode, String::from_utf8_lossy(&bytes).into_owned())
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn shared_listener_forwards_child_prints_and_diagnostics_then_releases_port() {
        let temp = tempfile::tempdir().unwrap();
        let layout = AssetsLayout::new(temp.path().into(), format!("proxy-{}", std::process::id()));
        let socket_path = assets::diagnostics_socket_path(layout.network_name(), 1);
        let unix = UnixListener::bind(&socket_path).unwrap();
        let diagnostics = tokio::spawn(async move {
            let (stream, _) = unix.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            assert_eq!(line, "set --quiet false --output json\n");
            stream
                .get_mut()
                .write_all(b"{\"Success\":null}\n")
                .await
                .unwrap();
            line.clear();
            stream.read_line(&mut line).await.unwrap();
            assert_eq!(line, "net-info\n");
            stream.get_mut().write_all(b"{\"node\":1}\n").await.unwrap();
        });

        let config = temp.path().join("config.toml");
        tokio::fs::write(&config, "[consensus]\nsecret_key_path='unused'\n")
            .await
            .unwrap();
        let mut keys = ConsensusKeyProviderConfig::for_layout(&layout, 1, Arc::from("seed"))
            .prepare(&[config.clone(), config])
            .await
            .unwrap();
        let prints = PrintHub::new(true);
        let pipe = prints.prepare(1, keys.inherited_fd_end()).unwrap();
        let mut command = Command::new("sh");
        command.arg("-c").arg(r#"set -e; read -r go; cat /dev/fd/42 /dev/fd/43 >/dev/null; printf 'hello λ\n\nlast' > "/dev/fd/$CASPER_DEVNET_EXPERIMENTAL_PRINT_FD""#)
            .stdin(std::process::Stdio::piped()).kill_on_drop(true);
        pipe.install_on_command(&mut command);
        keys.install_on_command(&mut command);
        let mut child = command.spawn().unwrap();
        let reader = pipe.spawn_reader();
        keys.close_parent_read_ends();
        let delivery = keys.spawn_delivery(None).unwrap();

        let reservation = reserve_at((Ipv4Addr::LOCALHOST, 0).into(), 0)
            .await
            .unwrap();
        let address = reservation.local_addr().unwrap();
        let state = ProcessState::new(temp.path().join("state.json"))
            .await
            .unwrap();
        let proxy = reservation.start(&layout, Arc::new(Mutex::new(state)), prints.clone(), false);
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        assert_eq!(
            http.post(format!("http://{address}/rpc"))
                .body("{}")
                .send()
                .await
                .unwrap()
                .status(),
            503
        );
        let response = http
            .post(format!("http://{address}/diagnostics/node-1/"))
            .body("net-info")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.text().await.unwrap(), "{\"node\":1}\n");
        diagnostics.await.unwrap();
        tokio::fs::remove_file(socket_path).await.unwrap();

        let mut first = websocket(&http, address, "/prints/node-1/").await;
        let mut second = websocket(&http, address, "/prints/node-1").await;
        child
            .stdin
            .take()
            .unwrap()
            .write_all(b"go\n")
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(3), child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
        delivery.await.unwrap().unwrap();
        reader.await.unwrap();
        keys.cleanup().await.unwrap();
        for socket in [&mut first, &mut second] {
            for expected in ["hello λ", "", "last"] {
                assert_eq!(frame(socket).await, (1, expected.into()));
            }
            assert_eq!(frame(socket).await.0, 8); // EOF closes both subscribers.
        }
        // A restarted child gets a new stream at the same URL. Shutdown must
        // close an idle upgraded socket as well as release the TCP listener.
        let idle = prints.prepare(1, 3).unwrap();
        let mut restarted = websocket(&http, address, "/prints/node-1/").await;
        proxy.shutdown().await;
        assert_eq!(frame(&mut restarted).await.0, 8);
        drop(idle);
        let _rebound = TcpListener::bind(address).await.unwrap();
    }
}
