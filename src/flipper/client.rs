//! An async client for the Flipper Zero protobuf RPC protocol over USB serial.
//!
//! Opening the port drops the Flipper into its text CLI. `start_rpc_session` switches the
//! session to RPC, after which both directions carry varint length-delimited `PB.Main`
//! messages (see [`super::codec`]). Each request carries a `command_id`. The Flipper answers
//! with the same id, sometimes over several messages flagged `has_next`. A background reader
//! task routes the answers back to the waiting caller.
//!
//! Closing the port (dropping every clone of the client) ends the RPC session. The firmware
//! then closes whatever app the session had open, which also stops a Sub-GHz transmission.

use std::{
    collections::{BTreeMap, HashMap},
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, bail};
use bytes::BytesMut;
use flipper_rpc::proto::{CommandStatus, Main, app, main::Content, storage, system};
use log::{debug, trace, warn};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf},
    sync::{oneshot, watch},
    task::JoinHandle,
    time::{Instant, timeout},
};
use tokio_serial::{SerialPort, SerialPortBuilderExt, SerialStream};

use super::codec;

const BAUD: u32 = 115_200;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(3);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// Storage reads and directory listings stream many parts; give them longer.
const STORAGE_TIMEOUT: Duration = Duration::from_secs(20);

/// Why an RPC request failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcError {
    /// The Flipper answered with a non-OK status.
    Status(CommandStatus),
    /// The serial session is gone.
    Disconnected,
    /// No answer in time.
    Timeout,
    /// Writing to the port failed.
    Io(String),
    /// The answer was not the kind of message the request expects.
    Unexpected(String),
}

impl fmt::Display for RpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RpcError::Status(s) => write!(f, "flipper returned {}", s.as_str_name()),
            RpcError::Disconnected => write!(f, "flipper disconnected"),
            RpcError::Timeout => write!(f, "flipper did not answer in time"),
            RpcError::Io(e) => write!(f, "serial write failed: {e}"),
            RpcError::Unexpected(e) => write!(f, "unexpected answer from flipper: {e}"),
        }
    }
}

impl std::error::Error for RpcError {}

type Reply = Result<Vec<Main>, RpcError>;

struct Pending {
    parts: Vec<Main>,
    tx: oneshot::Sender<Reply>,
}

/// State shared with the reader task.
struct Shared {
    pending: Mutex<HashMap<u32, Pending>>,
    closed: watch::Sender<bool>,
}

impl Shared {
    fn fail_all(&self) {
        let pending: Vec<_> = self.pending.lock().unwrap().drain().collect();
        for (_, p) in pending {
            let _ = p.tx.send(Err(RpcError::Disconnected));
        }
    }
}

struct Inner {
    shared: Arc<Shared>,
    writer: tokio::sync::Mutex<WriteHalf<SerialStream>>,
    next_id: AtomicU32,
    session: u64,
    port_name: String,
    reader: JoinHandle<()>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.reader.abort();
        self.shared.fail_all();
    }
}

/// A connected RPC session. Cheap to clone; the port closes when the last clone is dropped.
#[derive(Clone)]
pub struct FlipperClient {
    inner: Arc<Inner>,
}

impl fmt::Debug for FlipperClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlipperClient")
            .field("port", &self.inner.port_name)
            .field("session", &self.inner.session)
            .finish()
    }
}

impl FlipperClient {
    /// Opens `path`, switches the CLI into an RPC session and checks it with a ping.
    /// `session` is an id the caller uses to tell sessions apart after a reconnect.
    pub async fn connect(path: &str, session: u64) -> anyhow::Result<FlipperClient> {
        let mut port = tokio_serial::new(path, BAUD)
            .timeout(Duration::from_millis(100))
            .open_native_async()
            .with_context(|| format!("could not open serial port {path}"))?;
        // The Flipper only starts a CLI session once the host asserts DTR.
        if let Err(e) = port.write_data_terminal_ready(true) {
            // not fatal: ptys (and some adapters) do not support it
            debug!("could not set DTR on {path}: {e}");
        }
        Self::from_stream(port, path, session).await
    }

    /// Starts an RPC session on an already opened port. `path` is only used in messages.
    pub async fn from_stream(
        mut port: SerialStream,
        path: &str,
        session: u64,
    ) -> anyhow::Result<FlipperClient> {
        let leftover = timeout(HANDSHAKE_TIMEOUT * 2, start_rpc_session(&mut port))
            .await
            .with_context(|| format!("timed out starting an rpc session on {path}"))?
            .with_context(|| format!("could not start an rpc session on {path}"))?;

        let (reader, writer) = tokio::io::split(port);
        let (closed, _) = watch::channel(false);
        let shared = Arc::new(Shared {
            pending: Mutex::new(HashMap::new()),
            closed,
        });
        let reader = tokio::spawn(read_loop(reader, leftover, shared.clone()));

        let client = FlipperClient {
            inner: Arc::new(Inner {
                shared,
                writer: tokio::sync::Mutex::new(writer),
                next_id: AtomicU32::new(1),
                session,
                port_name: path.to_string(),
                reader,
            }),
        };
        client
            .ping()
            .await
            .context("the rpc session did not answer a ping")?;
        Ok(client)
    }

    pub fn session(&self) -> u64 {
        self.inner.session
    }

    pub fn is_closed(&self) -> bool {
        *self.inner.shared.closed.borrow()
    }

    /// Resolves once the serial session has ended.
    pub async fn closed(&self) {
        let mut rx = self.inner.shared.closed.subscribe();
        let _ = rx.wait_for(|closed| *closed).await;
    }

    /// Sends one request and collects every part of the answer.
    pub async fn request(&self, content: Content, limit: Duration) -> Result<Vec<Main>, RpcError> {
        if self.is_closed() {
            return Err(RpcError::Disconnected);
        }
        let mut id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        if id == 0 {
            // 0 is what the Flipper uses for messages nobody asked for
            id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        }
        let (tx, rx) = oneshot::channel();
        self.inner
            .shared
            .pending
            .lock()
            .unwrap()
            .insert(id, Pending { parts: vec![], tx });

        let msg = Main {
            command_id: id,
            command_status: 0,
            has_next: false,
            content: Some(content),
        };
        trace!("rpc -> {msg:?}");
        let frame = codec::encode(&msg);
        let write_result = {
            let mut writer = self.inner.writer.lock().await;
            match writer.write_all(&frame).await {
                Ok(()) => writer.flush().await,
                Err(e) => Err(e),
            }
        };
        if let Err(e) = write_result {
            self.inner.shared.pending.lock().unwrap().remove(&id);
            return Err(RpcError::Io(e.to_string()));
        }

        match timeout(limit, rx).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(_)) => Err(RpcError::Disconnected),
            Err(_) => {
                self.inner.shared.pending.lock().unwrap().remove(&id);
                Err(RpcError::Timeout)
            }
        }
    }

    async fn simple(&self, content: Content) -> Result<(), RpcError> {
        self.request(content, REQUEST_TIMEOUT).await.map(|_| ())
    }

    pub async fn ping(&self) -> Result<(), RpcError> {
        let data = b"f02mqtt".to_vec();
        let parts = self
            .request(
                Content::SystemPingRequest(system::PingRequest { data: data.clone() }),
                REQUEST_TIMEOUT,
            )
            .await?;
        match parts.first().and_then(|m| m.content.as_ref()) {
            Some(Content::SystemPingResponse(r)) if r.data == data => Ok(()),
            other => Err(RpcError::Unexpected(format!(
                "ping answered with {other:?}"
            ))),
        }
    }

    /// Device information as key/value pairs, e.g. `hardware_name`, `firmware_version`.
    pub async fn device_info(&self) -> Result<BTreeMap<String, String>, RpcError> {
        let parts = self
            .request(
                Content::SystemDeviceInfoRequest(system::DeviceInfoRequest {}),
                REQUEST_TIMEOUT,
            )
            .await?;
        Ok(parts
            .into_iter()
            .filter_map(|m| match m.content {
                Some(Content::SystemDeviceInfoResponse(r)) => {
                    Some((normalize_key(&r.key), r.value))
                }
                _ => None,
            })
            .collect())
    }

    /// Battery information as key/value pairs, e.g. `charge_level`, `charge_state`.
    pub async fn power_info(&self) -> Result<BTreeMap<String, String>, RpcError> {
        let parts = self
            .request(
                Content::SystemPowerInfoRequest(system::PowerInfoRequest {}),
                REQUEST_TIMEOUT,
            )
            .await?;
        Ok(parts
            .into_iter()
            .filter_map(|m| match m.content {
                Some(Content::SystemPowerInfoResponse(r)) => Some((normalize_key(&r.key), r.value)),
                _ => None,
            })
            .collect())
    }

    /// The entries of one directory (not recursive).
    pub async fn list_dir(&self, path: &str) -> Result<Vec<storage::File>, RpcError> {
        let req = storage::ListRequest {
            path: path.to_string(),
            include_md5: false,
            filter_max_size: 0,
        };
        let parts = self
            .request(Content::StorageListRequest(req), STORAGE_TIMEOUT)
            .await?;
        Ok(parts
            .into_iter()
            .filter_map(|m| match m.content {
                Some(Content::StorageListResponse(r)) => Some(r.file),
                _ => None,
            })
            .flatten()
            .collect())
    }

    /// The whole contents of a file.
    pub async fn read_file(&self, path: &str) -> Result<Vec<u8>, RpcError> {
        let req = storage::ReadRequest {
            path: path.to_string(),
        };
        let parts = self
            .request(Content::StorageReadRequest(req), STORAGE_TIMEOUT)
            .await?;
        let mut data = vec![];
        for part in parts {
            if let Some(Content::StorageReadResponse(storage::ReadResponse { file: Some(f) })) =
                part.content
            {
                data.extend(f.data);
            }
        }
        Ok(data)
    }

    pub async fn app_start(&self, name: &str, args: &str) -> Result<(), RpcError> {
        self.simple(Content::AppStartRequest(app::StartRequest {
            name: name.to_string(),
            args: args.to_string(),
        }))
        .await
    }

    pub async fn app_load_file(&self, path: &str) -> Result<(), RpcError> {
        self.simple(Content::AppLoadFileRequest(app::AppLoadFileRequest {
            path: path.to_string(),
        }))
        .await
    }

    /// Starts transmitting the loaded file. It keeps going until [`Self::app_button_release`].
    pub async fn app_button_press(&self) -> Result<(), RpcError> {
        self.simple(Content::AppButtonPressRequest(app::AppButtonPressRequest {
            args: String::new(),
            index: 0,
        }))
        .await
    }

    pub async fn app_button_release(&self) -> Result<(), RpcError> {
        self.simple(Content::AppButtonReleaseRequest(
            app::AppButtonReleaseRequest {},
        ))
        .await
    }

    pub async fn app_exit(&self) -> Result<(), RpcError> {
        self.simple(Content::AppExitRequest(app::AppExitRequest {}))
            .await
    }
}

/// Older firmware reports `hardware_name`, newer property-style output `hardware.name`.
fn normalize_key(key: &str) -> String {
    key.replace('.', "_")
}

/// Brings the CLI to a prompt and switches it into an RPC session. Returns any bytes that were
/// read past the end of the command echo: they already belong to the RPC stream.
async fn start_rpc_session(port: &mut SerialStream) -> anyhow::Result<BytesMut> {
    // A fresh connection prints a banner ending in the prompt; a newline gets a prompt from a
    // session that was already showing one.
    port.write_all(b"\r").await?;
    port.flush().await?;
    let mut buf = BytesMut::new();
    read_until(
        port,
        &mut buf,
        |b| find(b, b">: ").is_some(),
        HANDSHAKE_TIMEOUT,
    )
    .await
    .context("no cli prompt from the flipper (is another program such as qFlipper using it?)")?;

    // Let the rest of the banner (or a second prompt) arrive, then throw it all away so the
    // command echo below is the only thing in front of the rpc stream.
    drain_quiet(port, Duration::from_millis(150)).await?;

    const CMD: &[u8] = b"start_rpc_session";
    port.write_all(b"start_rpc_session\r").await?;
    port.flush().await?;
    let mut buf = BytesMut::new();
    read_until(
        port,
        &mut buf,
        |b| find(b, CMD).is_some_and(|at| b[at..].contains(&b'\n')),
        HANDSHAKE_TIMEOUT,
    )
    .await
    .context("the flipper did not echo start_rpc_session")?;

    let at = find(&buf, CMD).unwrap();
    let newline = at + buf[at..].iter().position(|b| *b == b'\n').unwrap();
    let _ = buf.split_to(newline + 1);
    debug!("rpc session started ({} bytes already buffered)", buf.len());
    Ok(buf)
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

async fn read_until(
    port: &mut SerialStream,
    buf: &mut BytesMut,
    done: impl Fn(&[u8]) -> bool,
    limit: Duration,
) -> anyhow::Result<()> {
    let deadline = Instant::now() + limit;
    let mut chunk = [0u8; 256];
    while !done(buf) {
        let n = match tokio::time::timeout_at(deadline, port.read(&mut chunk)).await {
            Ok(r) => r?,
            Err(_) => bail!("timed out, received {:?}", String::from_utf8_lossy(buf)),
        };
        if n == 0 {
            bail!("serial port closed");
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    Ok(())
}

async fn drain_quiet(port: &mut SerialStream, quiet: Duration) -> anyhow::Result<()> {
    let mut chunk = [0u8; 256];
    while let Ok(r) = timeout(quiet, port.read(&mut chunk)).await {
        if r? == 0 {
            bail!("serial port closed");
        }
    }
    Ok(())
}

async fn read_loop(mut reader: ReadHalf<SerialStream>, mut buf: BytesMut, shared: Arc<Shared>) {
    let mut chunk = vec![0u8; 4096];
    'outer: loop {
        loop {
            match codec::decode(&mut buf) {
                Ok(Some(Main {
                    content: Some(Content::StopSession(_)),
                    ..
                })) => {
                    warn!("the flipper ended the rpc session");
                    break 'outer;
                }
                Ok(Some(msg)) => dispatch(&shared, msg),
                Ok(None) => break,
                Err(e) => {
                    warn!("rpc stream is corrupt, closing the session: {e:#}");
                    break 'outer;
                }
            }
        }
        match reader.read(&mut chunk).await {
            Ok(0) => {
                debug!("serial port closed");
                break;
            }
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            // the port is opened with a short timeout so it can be polled; that is not an error
            Err(e) if e.kind() == std::io::ErrorKind::TimedOut => continue,
            Err(e) => {
                warn!("serial read failed: {e}");
                break;
            }
        }
    }
    shared.closed.send_replace(true);
    shared.fail_all();
}

fn dispatch(shared: &Shared, msg: Main) {
    trace!("rpc <- {msg:?}");
    let mut pending = shared.pending.lock().unwrap();
    let Some(entry) = pending.get_mut(&msg.command_id) else {
        drop(pending);
        unsolicited(msg);
        return;
    };
    let status = CommandStatus::try_from(msg.command_status).unwrap_or(CommandStatus::Error);
    if status != CommandStatus::Ok {
        let p = pending.remove(&msg.command_id).unwrap();
        let _ = p.tx.send(Err(RpcError::Status(status)));
        return;
    }
    let (id, has_next) = (msg.command_id, msg.has_next);
    entry.parts.push(msg);
    if !has_next {
        let p = pending.remove(&id).unwrap();
        let _ = p.tx.send(Ok(p.parts));
    }
}

fn unsolicited(msg: Main) {
    match msg.content {
        Some(Content::AppStateResponse(app::AppStateResponse { state })) => {
            let state = app::AppState::try_from(state)
                .map(|s| s.as_str_name())
                .unwrap_or("unknown");
            debug!("flipper app state: {state}");
        }
        other => debug!("unsolicited rpc message {}: {other:?}", msg.command_id),
    }
}
