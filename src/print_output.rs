//! Live, line-oriented forwarding of the node patch's experimental print pipe.

use anyhow::{Context, Result};
use axum::Router;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use futures::StreamExt;
use nix::fcntl::{FcntlArg, FdFlag, fcntl};
use std::collections::HashMap;
use std::io::Write;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::{Arc, Mutex, Weak, mpsc};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::unix::pipe;
use tokio::process::Command;
use tokio::sync::{broadcast, watch};

pub(crate) const PRINT_FD_ENV: &str = "CASPER_DEVNET_EXPERIMENTAL_PRINT_FD";
const QUEUE_LINES: usize = 256;
const MAX_LINE_BYTES: usize = 1024 * 1024;
type PrintLine = Result<Arc<str>, Arc<str>>;

/// Unpatched nodes reject the query; only an explicit successful advertisement
/// enables capture. Asset source and protocol version do not imply support.
pub(crate) async fn supports_print_fd(command: &Command) -> bool {
    let command = command.as_std();
    let mut probe = Command::new(command.get_program());
    if let Some(cwd) = command.get_current_dir() {
        probe.current_dir(cwd);
    }
    probe
        .arg("--devnet-capabilities")
        .env_remove(PRINT_FD_ENV)
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true);
    let Ok(Ok(output)) = tokio::time::timeout(Duration::from_secs(3), probe.output()).await else {
        tracing::debug!("print FD capability probe failed; capture disabled");
        return false;
    };
    output.status.success()
        && serde_json::from_slice::<serde_json::Value>(&output.stdout)
            .ok()
            .and_then(|value| value.get("print_fd").and_then(serde_json::Value::as_bool))
            == Some(true)
}

#[derive(Clone, Debug)]
pub(crate) struct PrintHub {
    streams: Arc<Mutex<HashMap<u32, Weak<broadcast::Sender<PrintLine>>>>>,
    console: mpsc::SyncSender<(u32, Arc<str>)>,
}

impl PrintHub {
    pub(crate) fn new(to_stderr: bool) -> Self {
        let (console, receiver) = mpsc::sync_channel::<(u32, Arc<str>)>(QUEUE_LINES);
        // A blocked terminal must not block the pipe reader or Tokio's shutdown.
        std::thread::spawn(move || {
            let mut output: Box<dyn Write> = if to_stderr {
                Box::new(std::io::stderr())
            } else {
                Box::new(std::io::stdout())
            };
            while let Ok((node_id, line)) = receiver.recv() {
                if writeln!(output, "node-{node_id} casper_print: {line}").is_err() {
                    break;
                }
            }
        });
        Self {
            streams: Arc::default(),
            console,
        }
    }

    pub(crate) fn prepare(&self, node_id: u32, min_fd: RawFd) -> Result<PrintPipe> {
        let (writer, reader) = pipe::pipe().context("create contract print pipe")?;
        let writer = writer.into_blocking_fd()?;
        // Stay above the key provider's dup2 targets, even during migration.
        let raw_fd = fcntl(writer.as_raw_fd(), FcntlArg::F_DUPFD_CLOEXEC(min_fd))?;
        // SAFETY: F_DUPFD_CLOEXEC returned a new descriptor owned by this pipe.
        let writer = unsafe { OwnedFd::from_raw_fd(raw_fd) };
        let (sender, _) = broadcast::channel(QUEUE_LINES);
        let sender = Arc::new(sender);
        self.streams
            .lock()
            .unwrap()
            .insert(node_id, Arc::downgrade(&sender));
        Ok(PrintPipe {
            writer,
            reader,
            sender,
            console: self.console.clone(),
            node_id,
        })
    }

    pub(crate) fn router(self, shutdown: watch::Receiver<bool>) -> Router {
        Router::new()
            .route("/prints/{node}", get(subscribe))
            .route("/prints/{node}/", get(subscribe))
            .with_state((self, shutdown))
    }
}

pub(crate) struct PrintPipe {
    writer: OwnedFd,
    reader: pipe::Receiver,
    sender: Arc<broadcast::Sender<PrintLine>>,
    console: mpsc::SyncSender<(u32, Arc<str>)>,
    node_id: u32,
}

impl PrintPipe {
    pub(crate) fn install_on_command(&self, command: &mut Command) {
        let fd = self.writer.as_raw_fd();
        command.env(PRINT_FD_ENV, fd.to_string());
        // SAFETY: only async-signal-safe fcntl is called after fork. The parent
        // retains ownership until spawn returns; the closure captures no owner.
        unsafe {
            command.pre_exec(move || {
                fcntl(fd, FcntlArg::F_SETFD(FdFlag::empty()))?;
                Ok(())
            });
        }
    }

    pub(crate) fn spawn_reader(self) -> tokio::task::JoinHandle<()> {
        let Self {
            writer,
            reader,
            sender,
            console,
            node_id,
        } = self;
        drop(writer); // EOF must reflect the child, not a parent-held writer.
        tokio::spawn(async move {
            let mut reader = BufReader::new(reader);
            let mut line = Vec::new();
            let result: Result<()> = async {
                loop {
                    let buffer = reader.fill_buf().await?;
                    if buffer.is_empty() {
                        if !line.is_empty() {
                            publish(&sender, &console, node_id, &line);
                        }
                        return Ok(());
                    }
                    let end = buffer.iter().position(|byte| *byte == b'\n');
                    let count = end.map_or(buffer.len(), |end| end + 1);
                    anyhow::ensure!(
                        line.len() + count <= MAX_LINE_BYTES,
                        "contract print line exceeds 1 MiB"
                    );
                    line.extend_from_slice(&buffer[..count]);
                    reader.consume(count);
                    if end.is_some() {
                        line.pop();
                        publish(&sender, &console, node_id, &line);
                        line.clear();
                    }
                }
            }
            .await;
            if let Err(error) = result {
                let _ = sender.send(Err(Arc::from(error.to_string())));
                drop(sender);
                tracing::warn!(node_id, %error, "contract print forwarding stopped");
                // Keep draining even when a malformed/oversized line cannot be
                // forwarded: contract execution must not wait on a consumer.
                let _ = tokio::io::copy(&mut reader, &mut tokio::io::sink()).await;
            }
        })
    }
}

fn publish(
    sender: &broadcast::Sender<PrintLine>,
    console: &mpsc::SyncSender<(u32, Arc<str>)>,
    node_id: u32,
    bytes: &[u8],
) {
    let line: Arc<str> = String::from_utf8_lossy(bytes).into_owned().into();
    let _ = sender.send(Ok(Arc::clone(&line)));
    let _ = console.try_send((node_id, line));
}

pub(crate) async fn finish_reader(task: Option<tokio::task::JoinHandle<()>>) {
    if let Some(mut task) = task
        && tokio::time::timeout(Duration::from_secs(1), &mut task)
            .await
            .is_err()
    {
        task.abort();
        let _ = task.await;
        tracing::warn!("contract print pipe remained open after node exit; capture closed");
    }
}

async fn subscribe(
    ws: WebSocketUpgrade,
    State((hub, mut shutdown)): State<(PrintHub, watch::Receiver<bool>)>,
    Path(label): Path<String>,
) -> Response {
    let Some(node_id) = label
        .strip_prefix("node-")
        .and_then(|id| id.parse::<u32>().ok())
        .filter(|id| *id > 0)
    else {
        return (StatusCode::BAD_REQUEST, "invalid node id").into_response();
    };
    let receiver = hub
        .streams
        .lock()
        .unwrap()
        .get(&node_id)
        .and_then(Weak::upgrade)
        .map(|stream| stream.subscribe());
    let Some(receiver) = receiver else {
        return (StatusCode::NOT_FOUND, "node print stream unavailable").into_response();
    };
    ws.on_upgrade(move |mut socket| async move {
        let (code, reason) = tokio::select! {
            _ = crate::proxy::wait_shutdown(&mut shutdown) => (1001, "network proxy stopped"),
            result = forward(&mut socket, receiver) => result,
        };
        let _ = tokio::time::timeout(
            Duration::from_secs(1),
            socket.send(Message::Close(Some(CloseFrame {
                code,
                reason: reason.into(),
            }))),
        )
        .await;
    })
}

async fn forward(
    socket: &mut WebSocket,
    mut receiver: broadcast::Receiver<PrintLine>,
) -> (u16, &'static str) {
    loop {
        tokio::select! {
            line = receiver.recv() => match line {
                Ok(Ok(line)) => if socket.send(Message::Text(line.to_string().into())).await.is_err() { return (1000, "client disconnected"); },
                Ok(Err(_)) => return (1011, "contract print forwarding failed"),
                Err(broadcast::error::RecvError::Closed) => return (1000, "node print stream ended"),
                Err(broadcast::error::RecvError::Lagged(_)) => return (1013, "print consumer fell behind; output lost"),
            },
            message = socket.next() => match message {
                Some(Ok(Message::Ping(bytes))) => if socket.send(Message::Pong(bytes)).await.is_err() { return (1000, "client disconnected"); },
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return (1000, "client disconnected"),
                _ => {},
            }
        }
    }
}
