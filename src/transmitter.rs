//! The hold engine: the one place that drives the Flipper's radio.
//!
//! How the Sub-GHz app behaves in RPC mode (from `subghz_scene_rpc.c`), which shapes everything
//! below:
//! - It has three states. `LoadFile` only works in Idle and moves to Loaded. `ButtonPress` only
//!   works in Loaded and moves to Tx. `ButtonRelease` stops the radio and always moves to Idle.
//!   So every press needs a fresh load first.
//! - A press does not transmit forever. A RAW file plays through once. A protocol file (e.g.
//!   Princeton) sends 200 repeats. Either way the app stays in Tx afterwards and no event says
//!   that playback has ended.
//!
//! To keep transmitting for as long as a button is held, we restart the playback (release,
//! load, press) when it runs out. For RAW files that is when the file's own length has passed.
//! For protocol files it is a configurable interval, well inside the 200 repeats.
//!
//! There is only one radio, so there is only one active transmission. Holds pre-empt whatever is
//! running. Taps and timed holds queue behind each other. Every transmission has a hard upper
//! limit (`max_hold`). A hold from the web remote also needs heartbeats (a lease), so a closed
//! browser tab cannot leave the radio on.
//!
//! Never let the serial session end while the Sub-GHz app is open in RPC mode. On firmware 1.5.1
//! the Flipper crashes ("furi_check failed") and reboots when the port closes with the app still
//! open, whether the bridge exits or the cable is pulled. With the app closed first it does not.
//! So [`TxRequest::Shutdown`] exits the app before the bridge closes the port, and the app is
//! closed again soon after each transmission (`idle_close`), which keeps the window in which an
//! unplugged cable can crash it short.

use std::{collections::VecDeque, future::Future, time::Duration};

use flipper_rpc::proto::CommandStatus;
use log::{debug, info, warn};
use serde::Serialize;
use tokio::{
    sync::{mpsc, watch},
    time::{Instant, sleep, sleep_until},
};

use crate::{
    discovery::Command,
    flipper::client::{FlipperClient, RpcError},
};

/// A queue this long means something upstream is spamming us.
const MAX_QUEUE: usize = 8;
/// Played-through RAW files get this much extra time, so we never cut off the tail.
const RAW_MARGIN: Duration = Duration::from_millis(50);
/// Never restart playback more often than this, however short the file.
const MIN_RETRIGGER: Duration = Duration::from_millis(100);
/// Right after the app starts it may not be ready for a file yet.
const APP_READY_RETRIES: u32 = 10;
const APP_READY_DELAY: Duration = Duration::from_millis(100);

/// The Sub-GHz operations the engine needs. Implemented by [`LiveSubGhz`] for the real
/// Flipper and by a mock in the tests.
pub trait SubGhz: Send + 'static {
    /// Identifies the current serial session; `None` when disconnected.
    fn session(&self) -> Option<u64>;
    fn start_app(&self) -> impl Future<Output = Result<(), RpcError>> + Send;
    fn load(&self, path: &str) -> impl Future<Output = Result<(), RpcError>> + Send;
    fn press(&self) -> impl Future<Output = Result<(), RpcError>> + Send;
    fn release(&self) -> impl Future<Output = Result<(), RpcError>> + Send;
    fn exit_app(&self) -> impl Future<Output = Result<(), RpcError>> + Send;
}

/// [`SubGhz`] over whichever [`FlipperClient`] is connected right now.
pub struct LiveSubGhz {
    pub client: watch::Receiver<Option<FlipperClient>>,
    pub app_name: String,
}

impl LiveSubGhz {
    fn client(&self) -> Result<FlipperClient, RpcError> {
        self.client.borrow().clone().ok_or(RpcError::Disconnected)
    }
}

impl SubGhz for LiveSubGhz {
    fn session(&self) -> Option<u64> {
        self.client.borrow().as_ref().map(FlipperClient::session)
    }
    fn start_app(&self) -> impl Future<Output = Result<(), RpcError>> + Send {
        let client = self.client();
        let name = self.app_name.clone();
        async move { client?.app_start(&name, "RPC").await }
    }
    fn load(&self, path: &str) -> impl Future<Output = Result<(), RpcError>> + Send {
        let client = self.client();
        let path = path.to_string();
        async move { client?.app_load_file(&path).await }
    }
    fn press(&self) -> impl Future<Output = Result<(), RpcError>> + Send {
        let client = self.client();
        async move { client?.app_button_press().await }
    }
    fn release(&self) -> impl Future<Output = Result<(), RpcError>> + Send {
        let client = self.client();
        async move { client?.app_button_release().await }
    }
    fn exit_app(&self) -> impl Future<Output = Result<(), RpcError>> + Send {
        let client = self.client();
        async move { client?.app_exit().await }
    }
}

#[derive(Debug, Clone)]
pub struct TxConfig {
    /// How long a tap transmits a protocol file (RAW files play through once).
    pub tap: Duration,
    /// Hard limit for any transmission.
    pub max_hold: Duration,
    /// Restart interval for held protocol files.
    pub retrigger: Duration,
    /// Close the Sub-GHz app after this long without transmitting.
    pub idle_close: Option<Duration>,
    /// How long a leased hold survives without a heartbeat.
    pub lease: Duration,
}

#[derive(Debug, Clone)]
pub enum TxRequest {
    /// Transmit until released. With `lease`, it also stops when heartbeats stop.
    Hold { cmd: Command, lease: bool },
    /// Stop the hold of this command, if it is the one transmitting.
    Release { id: String },
    /// Heartbeat for a leased hold.
    Renew { id: String },
    /// A short press: RAW files play once, protocol files transmit for the tap duration.
    Tap { cmd: Command },
    /// Transmit for a fixed time.
    HoldFor { cmd: Command, duration: Duration },
    /// Stop everything and forget the queue.
    StopAll,
    /// Stop everything, close the Sub-GHz app and end the actor. Sent before the program exits,
    /// so the serial port never closes with the app open (see the module doc).
    Shutdown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TxMode {
    /// Runs until released.
    Hold,
    /// Runs for a set time (tap or timed hold).
    Timed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ActiveTx {
    pub id: String,
    pub name: String,
    pub mode: TxMode,
}

/// What the radio is doing, published for MQTT and the web remote.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize)]
pub struct TxState {
    pub active: Option<ActiveTx>,
}

#[derive(Debug, Clone)]
enum JobKind {
    Hold { lease: bool },
    Timed(Duration),
}

#[derive(Debug, Clone)]
struct Job {
    cmd: Command,
    kind: JobKind,
}

struct Active {
    job: Job,
    started: Instant,
    stop_at: Instant,
    retrigger_at: Option<Instant>,
    lease_until: Option<Instant>,
}

impl Active {
    fn is_hold_of(&self, id: &str) -> bool {
        matches!(self.job.kind, JobKind::Hold { .. }) && self.job.cmd.id == id
    }
}

pub struct Transmitter<S: SubGhz> {
    ops: S,
    cfg: TxConfig,
    rx: mpsc::Receiver<TxRequest>,
    state: watch::Sender<TxState>,
    active: Option<Active>,
    queue: VecDeque<Job>,
    /// The session the Sub-GHz app was started in; `None` when we think it is closed.
    app_session: Option<u64>,
    last_activity: Instant,
}

impl<S: SubGhz> Transmitter<S> {
    pub fn new(
        ops: S,
        cfg: TxConfig,
        rx: mpsc::Receiver<TxRequest>,
        state: watch::Sender<TxState>,
    ) -> Self {
        Transmitter {
            ops,
            cfg,
            rx,
            state,
            active: None,
            queue: VecDeque::new(),
            app_session: None,
            last_activity: Instant::now(),
        }
    }

    pub async fn run(mut self) {
        loop {
            let wake = self.next_wake();
            tokio::select! {
                req = self.rx.recv() => match req {
                    Some(TxRequest::Shutdown) | None => break,
                    Some(req) => self.handle(req).await,
                },
                _ = sleep_until(wake.unwrap_or_else(far_future)), if wake.is_some() => self.on_timer().await,
            }
        }
        self.queue.clear();
        self.finish_active("shutting down").await;
        self.close_app().await;
    }

    fn next_wake(&self) -> Option<Instant> {
        match &self.active {
            Some(a) => [Some(a.stop_at), a.retrigger_at, a.lease_until]
                .into_iter()
                .flatten()
                .min(),
            None => match (self.app_open(), self.cfg.idle_close) {
                (true, Some(idle)) => Some(self.last_activity + idle),
                _ => None,
            },
        }
    }

    fn app_open(&self) -> bool {
        self.app_session.is_some() && self.app_session == self.ops.session()
    }

    async fn handle(&mut self, req: TxRequest) {
        debug!("transmitter request: {req:?}");
        match req {
            TxRequest::Hold { cmd, lease } => {
                if let Some(a) = self.active.as_mut().filter(|a| a.is_hold_of(&cmd.id)) {
                    // A repeated "on" for what is already held only refreshes the lease.
                    if lease {
                        a.lease_until = Some(Instant::now() + self.cfg.lease);
                    }
                    return;
                }
                if let Some(a) = &self.active {
                    info!("{} pre-empts {}", cmd.name, a.job.cmd.name);
                    self.stop_active().await;
                }
                self.start(Job {
                    cmd,
                    kind: JobKind::Hold { lease },
                })
                .await;
            }
            TxRequest::Release { id } => {
                let Some(a) = self.active.as_ref().filter(|a| a.is_hold_of(&id)) else {
                    return;
                };
                // A press shorter than a tap still sends one whole tap, so a quick click (or
                // ON quickly followed by OFF) never cuts a signal short.
                let min_end = a.started + self.tap_duration(&a.job.cmd);
                if Instant::now() < min_end {
                    let a = self.active.as_mut().unwrap();
                    a.job.kind = JobKind::Timed(min_end - a.started);
                    a.stop_at = min_end.min(a.stop_at);
                    a.lease_until = None;
                    if a.retrigger_at.is_some_and(|t| t >= a.stop_at) {
                        a.retrigger_at = None;
                    }
                    self.publish();
                } else {
                    self.finish_active("released").await;
                }
            }
            TxRequest::Renew { id } => {
                let lease = self.cfg.lease;
                if let Some(a) = self.active.as_mut().filter(|a| a.is_hold_of(&id))
                    && a.lease_until.is_some()
                {
                    a.lease_until = Some(Instant::now() + lease);
                }
            }
            TxRequest::Tap { cmd } => {
                let duration = self.tap_duration(&cmd);
                self.enqueue(Job {
                    cmd,
                    kind: JobKind::Timed(duration),
                })
                .await;
            }
            TxRequest::HoldFor { cmd, duration } => {
                self.enqueue(Job {
                    cmd,
                    kind: JobKind::Timed(duration),
                })
                .await;
            }
            TxRequest::StopAll => {
                self.queue.clear();
                self.finish_active("stopped").await;
            }
            // Handled by `run`, which ends the actor.
            TxRequest::Shutdown => {}
        }
    }

    fn tap_duration(&self, cmd: &Command) -> Duration {
        match cmd.raw_duration() {
            Some(d) => d + RAW_MARGIN,
            None => self.cfg.tap,
        }
    }

    /// How long one press keeps transmitting before it has to be restarted.
    fn playback_length(&self, cmd: &Command) -> Duration {
        match cmd.raw_duration() {
            Some(d) => (d + RAW_MARGIN).max(MIN_RETRIGGER),
            None => self.cfg.retrigger,
        }
    }

    async fn enqueue(&mut self, job: Job) {
        if self.active.is_none() {
            self.start(job).await;
        } else if self.queue.len() < MAX_QUEUE {
            self.queue.push_back(job);
        } else {
            warn!(
                "dropping {}: {MAX_QUEUE} transmissions are already queued",
                job.cmd.name
            );
        }
    }

    async fn on_timer(&mut self) {
        let now = Instant::now();
        let Some(a) = &self.active else {
            if self.app_open() {
                debug!("closing the sub-ghz app after being idle");
                self.close_app().await;
            }
            return;
        };
        if now >= a.stop_at {
            let reason = match a.job.kind {
                JobKind::Hold { .. } => {
                    warn!(
                        "{} was held for the {}s limit, stopping it",
                        a.job.cmd.name,
                        self.cfg.max_hold.as_secs()
                    );
                    "hold limit reached"
                }
                JobKind::Timed(_) => "done",
            };
            self.finish_active(reason).await;
        } else if a.lease_until.is_some_and(|t| now >= t) {
            info!(
                "{}: the web remote stopped sending heartbeats, releasing",
                a.job.cmd.name
            );
            self.finish_active("lease expired").await;
        } else if a.retrigger_at.is_some_and(|t| now >= t) {
            self.retrigger().await;
        }
    }

    async fn start(&mut self, job: Job) {
        if let Err(e) = self.begin(&job.cmd.path).await {
            warn!("could not transmit {}: {e}", job.cmd.name);
            self.publish();
            return;
        }
        let now = Instant::now();
        let stop_at = now
            + match job.kind {
                JobKind::Hold { .. } => self.cfg.max_hold,
                JobKind::Timed(d) => d.min(self.cfg.max_hold),
            };
        let retrigger_at = Some(now + self.playback_length(&job.cmd)).filter(|t| *t < stop_at);
        let lease_until =
            matches!(job.kind, JobKind::Hold { lease: true }).then(|| now + self.cfg.lease);
        info!("transmitting {} ({:?})", job.cmd.name, job.kind);
        self.active = Some(Active {
            job,
            started: now,
            stop_at,
            retrigger_at,
            lease_until,
        });
        self.last_activity = now;
        self.publish();
    }

    /// Restarts the playback of the active command.
    async fn retrigger(&mut self) {
        let Some(a) = &self.active else { return };
        let path = a.job.cmd.path.clone();
        debug!("restarting playback of {}", a.job.cmd.name);
        if let Err(e) = self.release_radio().await {
            debug!("release before restart: {e}");
        }
        match self.begin(&path).await {
            Ok(()) => {
                let now = Instant::now();
                let length = self.playback_length(&self.active.as_ref().unwrap().job.cmd);
                let a = self.active.as_mut().unwrap();
                a.retrigger_at = Some(now + length).filter(|t| *t < a.stop_at);
                self.last_activity = now;
            }
            Err(e) => {
                warn!("could not keep transmitting {}: {e}", a_name(&self.active));
                self.active = None;
                self.publish();
                self.start_next().await;
            }
        }
    }

    /// Releases the radio and clears the active transmission without starting the next one.
    async fn stop_active(&mut self) {
        if let Some(a) = self.active.take() {
            if let Err(e) = self.release_radio().await {
                debug!("release of {}: {e}", a.job.cmd.name);
            }
            self.last_activity = Instant::now();
            self.publish();
        }
    }

    /// Ends the active transmission and moves on to the queue.
    async fn finish_active(&mut self, reason: &str) {
        if let Some(a) = &self.active {
            info!("stopped {} ({reason})", a.job.cmd.name);
        }
        self.stop_active().await;
        self.start_next().await;
    }

    async fn start_next(&mut self) {
        // Box the recursion start -> retrigger/finish -> start_next -> start.
        while self.active.is_none() {
            let Some(job) = self.queue.pop_front() else {
                return;
            };
            Box::pin(self.start(job)).await;
        }
    }

    async fn release_radio(&mut self) -> Result<(), RpcError> {
        match self.ops.release().await {
            // Not transmitting (already stopped): fine, the app is Idle either way.
            Ok(()) | Err(RpcError::Status(CommandStatus::ErrorAppCmdError)) => Ok(()),
            Err(RpcError::Status(CommandStatus::ErrorAppNotRunning)) => {
                self.app_session = None;
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// Gets the app running with `path` loaded, and starts transmitting it.
    async fn begin(&mut self, path: &str) -> Result<(), RpcError> {
        let fresh = self.ensure_app().await?;
        match self.load(path, fresh).await {
            Ok(()) => {}
            // The app is not Idle (left Loaded or in Tx): a release always resets it.
            Err(RpcError::Status(CommandStatus::ErrorAppCmdError)) => {
                self.release_radio().await?;
                self.load(path, false).await?;
            }
            // Someone closed the app on the Flipper itself.
            Err(RpcError::Status(CommandStatus::ErrorAppNotRunning)) => {
                self.app_session = None;
                let fresh = self.ensure_app().await?;
                self.load(path, fresh).await?;
            }
            Err(e) => return Err(e),
        }
        self.ops.press().await
    }

    async fn load(&mut self, path: &str, fresh: bool) -> Result<(), RpcError> {
        let mut attempt = 0;
        loop {
            match self.ops.load(path).await {
                Err(RpcError::Status(CommandStatus::ErrorAppNotRunning))
                    if fresh && attempt < APP_READY_RETRIES =>
                {
                    attempt += 1;
                    sleep(APP_READY_DELAY).await;
                }
                other => return other,
            }
        }
    }

    /// Starts the Sub-GHz app unless it is already open in this session.
    /// Returns whether it was just started.
    async fn ensure_app(&mut self) -> Result<bool, RpcError> {
        if self.app_open() {
            return Ok(false);
        }
        let session = self.ops.session().ok_or(RpcError::Disconnected)?;
        match self.ops.start_app().await {
            Ok(()) => {}
            Err(RpcError::Status(CommandStatus::ErrorAppCantStart)) => {
                // Possibly our own app from before we lost track of it: close it and retry.
                debug!("sub-ghz app would not start, closing any open app and retrying");
                let _ = self.ops.exit_app().await;
                self.ops.start_app().await.inspect_err(log_start_hint)?;
            }
            Err(e) => {
                log_start_hint(&e);
                return Err(e);
            }
        }
        debug!("sub-ghz app started");
        self.app_session = Some(session);
        Ok(true)
    }

    async fn close_app(&mut self) {
        if self.app_open()
            && let Err(e) = self.ops.exit_app().await
        {
            debug!("closing the sub-ghz app: {e}");
        }
        self.app_session = None;
    }

    fn publish(&self) {
        let active = self.active.as_ref().map(|a| ActiveTx {
            id: a.job.cmd.id.clone(),
            name: a.job.cmd.name.clone(),
            mode: match a.job.kind {
                JobKind::Hold { .. } => TxMode::Hold,
                JobKind::Timed(_) => TxMode::Timed,
            },
        });
        self.state.send_if_modified(|s| {
            if s.active == active {
                false
            } else {
                s.active = active;
                true
            }
        });
    }
}

fn a_name(active: &Option<Active>) -> &str {
    active
        .as_ref()
        .map(|a| a.job.cmd.name.as_str())
        .unwrap_or("?")
}

fn log_start_hint(e: &RpcError) {
    if matches!(
        e,
        RpcError::Status(CommandStatus::ErrorAppCantStart | CommandStatus::ErrorAppSystemLocked)
    ) {
        warn!(
            "the flipper refused to open the sub-ghz app: unlock it and close any app open on its screen"
        );
    }
}

fn far_future() -> Instant {
    Instant::now() + Duration::from_secs(86_400 * 365)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::SignalInfo;
    use std::{
        collections::VecDeque,
        sync::{
            Arc, Mutex,
            atomic::{AtomicU64, Ordering},
        },
    };

    #[derive(Clone, Default)]
    struct Mock {
        calls: Arc<Mutex<Vec<String>>>,
        /// Errors returned by the next calls of the named op, in order.
        failures: Arc<Mutex<VecDeque<(&'static str, RpcError)>>>,
        session: Arc<AtomicU64>,
    }

    impl Mock {
        fn new() -> Self {
            let m = Mock::default();
            m.session.store(1, Ordering::SeqCst);
            m
        }
        fn record(&self, op: &'static str, detail: &str) -> Result<(), RpcError> {
            let entry = if detail.is_empty() {
                op.to_string()
            } else {
                format!("{op} {detail}")
            };
            self.calls
                .lock()
                .unwrap()
                .push(format!("{:?} {entry}", Instant::now().elapsed_ms()));
            let mut failures = self.failures.lock().unwrap();
            if failures.front().is_some_and(|(o, _)| *o == op) {
                return Err(failures.pop_front().unwrap().1);
            }
            Ok(())
        }
        fn fail(&self, op: &'static str, e: RpcError) {
            self.failures.lock().unwrap().push_back((op, e));
        }
        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
        /// Calls without their timestamps.
        fn ops(&self) -> Vec<String> {
            self.calls()
                .iter()
                .map(|c| c.split_once(' ').unwrap().1.to_string())
                .collect()
        }
    }

    trait ElapsedMs {
        fn elapsed_ms(&self) -> u128;
    }
    impl ElapsedMs for Instant {
        fn elapsed_ms(&self) -> u128 {
            START.with(|s| {
                self.duration_since(*s.get_or_init(Instant::now))
                    .as_millis()
            })
        }
    }
    thread_local! {
        static START: std::cell::OnceCell<Instant> = const { std::cell::OnceCell::new() };
    }

    impl SubGhz for Mock {
        fn session(&self) -> Option<u64> {
            match self.session.load(Ordering::SeqCst) {
                0 => None,
                s => Some(s),
            }
        }
        fn start_app(&self) -> impl Future<Output = Result<(), RpcError>> + Send {
            let r = self.record("start", "");
            async move { r }
        }
        fn load(&self, path: &str) -> impl Future<Output = Result<(), RpcError>> + Send {
            let r = self.record("load", path);
            async move { r }
        }
        fn press(&self) -> impl Future<Output = Result<(), RpcError>> + Send {
            let r = self.record("press", "");
            async move { r }
        }
        fn release(&self) -> impl Future<Output = Result<(), RpcError>> + Send {
            let r = self.record("release", "");
            async move { r }
        }
        fn exit_app(&self) -> impl Future<Output = Result<(), RpcError>> + Send {
            let r = self.record("exit", "");
            async move { r }
        }
    }

    fn cmd(id: &str, raw_ms: Option<u64>) -> Command {
        Command {
            id: id.to_string(),
            name: id.to_string(),
            path: format!("/ext/subghz/{id}.sub"),
            rel_path: format!("{id}.sub"),
            signal: SignalInfo {
                protocol: Some(if raw_ms.is_some() { "RAW" } else { "Princeton" }.to_string()),
                raw_duration_ms: raw_ms,
                ..Default::default()
            },
            device: None,
        }
    }

    fn cfg() -> TxConfig {
        TxConfig {
            tap: Duration::from_millis(500),
            max_hold: Duration::from_secs(10),
            retrigger: Duration::from_secs(2),
            idle_close: None,
            lease: Duration::from_secs(1),
        }
    }

    struct Harness {
        mock: Mock,
        tx: mpsc::Sender<TxRequest>,
        state: watch::Receiver<TxState>,
    }

    fn spawn(cfg: TxConfig) -> Harness {
        START.with(|s| {
            let _ = s.set(Instant::now());
        });
        let mock = Mock::new();
        let (tx, rx) = mpsc::channel(16);
        let (state_tx, state) = watch::channel(TxState::default());
        tokio::spawn(Transmitter::new(mock.clone(), cfg, rx, state_tx).run());
        Harness { mock, tx, state }
    }

    impl Harness {
        async fn send(&self, req: TxRequest) {
            self.tx.send(req).await.unwrap();
            // let the actor process it
            sleep(Duration::from_millis(1)).await;
        }
        fn active(&self) -> Option<String> {
            self.state.borrow().active.as_ref().map(|a| a.id.clone())
        }
    }

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn tap_of_protocol_file_transmits_for_tap_duration() {
        let h = spawn(cfg());
        h.send(TxRequest::Tap {
            cmd: cmd("fan", None),
        })
        .await;
        assert_eq!(h.active().as_deref(), Some("fan"));
        sleep(Duration::from_millis(600)).await;
        assert_eq!(h.active(), None);
        assert_eq!(
            h.mock.calls(),
            s(&[
                "0 start",
                "0 load /ext/subghz/fan.sub",
                "0 press",
                "500 release"
            ])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn tap_of_raw_file_plays_it_once() {
        let h = spawn(cfg());
        h.send(TxRequest::Tap {
            cmd: cmd("fire", Some(1200)),
        })
        .await;
        sleep(Duration::from_secs(3)).await;
        assert_eq!(
            h.mock.calls(),
            s(&[
                "0 start",
                "0 load /ext/subghz/fire.sub",
                "0 press",
                "1250 release"
            ])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn hold_until_release() {
        let h = spawn(cfg());
        h.send(TxRequest::Hold {
            cmd: cmd("fan", None),
            lease: false,
        })
        .await;
        sleep(Duration::from_millis(1500)).await;
        h.send(TxRequest::Release { id: "fan".into() }).await;
        assert_eq!(h.active(), None);
        assert_eq!(
            h.mock.ops(),
            s(&["start", "load /ext/subghz/fan.sub", "press", "release"])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn quick_release_still_sends_a_whole_tap() {
        let h = spawn(cfg());
        h.send(TxRequest::Hold {
            cmd: cmd("fire", Some(1200)),
            lease: true,
        })
        .await;
        sleep(Duration::from_millis(100)).await;
        h.send(TxRequest::Release { id: "fire".into() }).await;
        let mode = h.state.borrow().active.as_ref().map(|a| a.mode);
        assert_eq!(
            mode,
            Some(TxMode::Timed),
            "the hold switch turns off straight away"
        );
        sleep(Duration::from_secs(3)).await;
        assert_eq!(
            h.mock.calls(),
            s(&[
                "0 start",
                "0 load /ext/subghz/fire.sub",
                "0 press",
                "1250 release"
            ]),
            "the RAW file played to the end and was not restarted"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn release_of_another_command_is_ignored() {
        let h = spawn(cfg());
        h.send(TxRequest::Hold {
            cmd: cmd("fan", None),
            lease: false,
        })
        .await;
        h.send(TxRequest::Release { id: "fire".into() }).await;
        assert_eq!(h.active().as_deref(), Some("fan"));
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_hold_is_idempotent() {
        let h = spawn(cfg());
        h.send(TxRequest::Hold {
            cmd: cmd("fan", None),
            lease: false,
        })
        .await;
        h.send(TxRequest::Hold {
            cmd: cmd("fan", None),
            lease: false,
        })
        .await;
        assert_eq!(
            h.mock.ops(),
            s(&["start", "load /ext/subghz/fan.sub", "press"])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn held_raw_file_restarts_when_playback_ends() {
        let h = spawn(cfg());
        h.send(TxRequest::Hold {
            cmd: cmd("fire", Some(1000)),
            lease: false,
        })
        .await;
        sleep(Duration::from_millis(2200)).await;
        h.send(TxRequest::Release { id: "fire".into() }).await;
        assert_eq!(
            h.mock.calls(),
            s(&[
                "0 start",
                "0 load /ext/subghz/fire.sub",
                "0 press",
                "1050 release",
                "1050 load /ext/subghz/fire.sub",
                "1050 press",
                "2100 release",
                "2100 load /ext/subghz/fire.sub",
                "2100 press",
                "2201 release",
            ])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn held_protocol_file_restarts_on_interval() {
        let h = spawn(cfg());
        h.send(TxRequest::Hold {
            cmd: cmd("fan", None),
            lease: false,
        })
        .await;
        sleep(Duration::from_millis(4500)).await;
        let presses: Vec<_> = h
            .mock
            .calls()
            .into_iter()
            .filter(|c| c.ends_with("press"))
            .collect();
        assert_eq!(presses, s(&["0 press", "2000 press", "4000 press"]));
    }

    #[tokio::test(start_paused = true)]
    async fn hold_stops_at_max_hold() {
        let h = spawn(TxConfig {
            max_hold: Duration::from_secs(3),
            retrigger: Duration::from_secs(5),
            ..cfg()
        });
        h.send(TxRequest::Hold {
            cmd: cmd("fan", None),
            lease: false,
        })
        .await;
        sleep(Duration::from_secs(4)).await;
        assert_eq!(h.active(), None);
        assert_eq!(h.mock.calls().last().unwrap(), "3000 release");
    }

    #[tokio::test(start_paused = true)]
    async fn leased_hold_needs_heartbeats() {
        let h = spawn(cfg());
        h.send(TxRequest::Hold {
            cmd: cmd("fan", None),
            lease: true,
        })
        .await;
        for _ in 0..6 {
            sleep(Duration::from_millis(250)).await;
            h.send(TxRequest::Renew { id: "fan".into() }).await;
        }
        assert_eq!(
            h.active().as_deref(),
            Some("fan"),
            "heartbeats keep it alive"
        );
        sleep(Duration::from_millis(1100)).await;
        assert_eq!(h.active(), None, "no heartbeat for a second releases it");
        assert!(h.mock.calls().last().unwrap().ends_with("release"));
    }

    #[tokio::test(start_paused = true)]
    async fn timed_hold_is_capped_by_max_hold() {
        let h = spawn(TxConfig {
            max_hold: Duration::from_secs(1),
            ..cfg()
        });
        h.send(TxRequest::HoldFor {
            cmd: cmd("fan", None),
            duration: Duration::from_secs(60),
        })
        .await;
        sleep(Duration::from_secs(2)).await;
        assert_eq!(h.mock.calls().last().unwrap(), "1000 release");
    }

    #[tokio::test(start_paused = true)]
    async fn hold_preempts_and_reloads() {
        let h = spawn(cfg());
        h.send(TxRequest::Hold {
            cmd: cmd("up", None),
            lease: false,
        })
        .await;
        h.send(TxRequest::Hold {
            cmd: cmd("down", None),
            lease: false,
        })
        .await;
        assert_eq!(h.active().as_deref(), Some("down"));
        assert_eq!(
            h.mock.ops(),
            s(&[
                "start",
                "load /ext/subghz/up.sub",
                "press",
                "release",
                "load /ext/subghz/down.sub",
                "press"
            ])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn taps_queue_in_order() {
        let h = spawn(cfg());
        h.send(TxRequest::Tap {
            cmd: cmd("a", None),
        })
        .await;
        h.send(TxRequest::Tap {
            cmd: cmd("b", None),
        })
        .await;
        sleep(Duration::from_secs(2)).await;
        assert_eq!(
            h.mock.calls(),
            s(&[
                "0 start",
                "0 load /ext/subghz/a.sub",
                "0 press",
                "500 release",
                "500 load /ext/subghz/b.sub",
                "500 press",
                "1000 release",
            ])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stop_all_clears_queue() {
        let h = spawn(cfg());
        h.send(TxRequest::Tap {
            cmd: cmd("a", None),
        })
        .await;
        h.send(TxRequest::Tap {
            cmd: cmd("b", None),
        })
        .await;
        h.send(TxRequest::StopAll).await;
        sleep(Duration::from_secs(2)).await;
        assert_eq!(
            h.mock.ops(),
            s(&["start", "load /ext/subghz/a.sub", "press", "release"])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn load_refused_when_not_idle_resets_with_release() {
        let h = spawn(cfg());
        h.mock
            .fail("load", RpcError::Status(CommandStatus::ErrorAppCmdError));
        h.send(TxRequest::Hold {
            cmd: cmd("fan", None),
            lease: false,
        })
        .await;
        assert_eq!(
            h.mock.ops(),
            s(&[
                "start",
                "load /ext/subghz/fan.sub",
                "release",
                "load /ext/subghz/fan.sub",
                "press"
            ])
        );
        assert_eq!(h.active().as_deref(), Some("fan"));
    }

    #[tokio::test(start_paused = true)]
    async fn app_closed_on_the_flipper_is_restarted() {
        let h = spawn(cfg());
        h.send(TxRequest::Tap {
            cmd: cmd("a", None),
        })
        .await;
        sleep(Duration::from_secs(1)).await;
        h.mock
            .fail("load", RpcError::Status(CommandStatus::ErrorAppNotRunning));
        h.send(TxRequest::Hold {
            cmd: cmd("b", None),
            lease: false,
        })
        .await;
        assert_eq!(
            h.mock.ops()[4..],
            s(&[
                "load /ext/subghz/b.sub",
                "start",
                "load /ext/subghz/b.sub",
                "press"
            ])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn fresh_app_gets_time_to_become_ready() {
        let h = spawn(cfg());
        h.mock
            .fail("load", RpcError::Status(CommandStatus::ErrorAppNotRunning));
        h.mock
            .fail("load", RpcError::Status(CommandStatus::ErrorAppNotRunning));
        h.send(TxRequest::Hold {
            cmd: cmd("fan", None),
            lease: false,
        })
        .await;
        sleep(Duration::from_millis(500)).await;
        assert_eq!(
            h.mock.calls(),
            s(&[
                "0 start",
                "0 load /ext/subghz/fan.sub",
                "100 load /ext/subghz/fan.sub",
                "200 load /ext/subghz/fan.sub",
                "200 press",
            ])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn failed_press_leaves_nothing_active() {
        let h = spawn(cfg());
        h.mock.fail("press", RpcError::Timeout);
        h.send(TxRequest::Hold {
            cmd: cmd("fan", None),
            lease: false,
        })
        .await;
        assert_eq!(h.active(), None);
        // and the next request works normally
        h.send(TxRequest::Hold {
            cmd: cmd("fan", None),
            lease: false,
        })
        .await;
        assert_eq!(h.active().as_deref(), Some("fan"));
    }

    #[tokio::test(start_paused = true)]
    async fn disconnected_flipper_does_nothing() {
        let h = spawn(cfg());
        h.mock.session.store(0, Ordering::SeqCst);
        h.send(TxRequest::Hold {
            cmd: cmd("fan", None),
            lease: false,
        })
        .await;
        assert_eq!(h.active(), None);
        assert!(h.mock.calls().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn reconnect_mid_hold_restarts_the_app() {
        let h = spawn(cfg());
        h.send(TxRequest::Hold {
            cmd: cmd("fan", None),
            lease: false,
        })
        .await;
        h.mock.session.store(2, Ordering::SeqCst); // the flipper was replugged
        sleep(Duration::from_millis(2100)).await;
        assert_eq!(h.active().as_deref(), Some("fan"));
        assert_eq!(
            h.mock.ops()[3..],
            s(&["release", "start", "load /ext/subghz/fan.sub", "press"])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn idle_app_is_closed() {
        let h = spawn(TxConfig {
            idle_close: Some(Duration::from_secs(30)),
            ..cfg()
        });
        h.send(TxRequest::Tap {
            cmd: cmd("fan", None),
        })
        .await;
        sleep(Duration::from_secs(40)).await;
        assert_eq!(h.mock.calls().last().unwrap(), "30500 exit");
        // the next press starts the app again
        h.send(TxRequest::Tap {
            cmd: cmd("fan", None),
        })
        .await;
        assert!(
            h.mock
                .ops()
                .ends_with(&s(&["start", "load /ext/subghz/fan.sub", "press"]))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_request_closes_the_app_while_senders_remain() {
        // The bridge and the web remote keep their senders until the process exits, so shutdown
        // must not depend on the channel closing.
        let h = spawn(cfg());
        h.send(TxRequest::Hold {
            cmd: cmd("fan", None),
            lease: false,
        })
        .await;
        // queues behind the hold
        h.send(TxRequest::Tap {
            cmd: cmd("light", None),
        })
        .await;
        h.send(TxRequest::Shutdown).await;
        // the actor is gone, so nothing later can start a transmission
        assert!(
            h.tx.send(TxRequest::Tap {
                cmd: cmd("fan", None),
            })
            .await
            .is_err()
        );
        sleep(Duration::from_secs(1)).await;
        assert_eq!(
            h.mock.ops(),
            s(&[
                "start",
                "load /ext/subghz/fan.sub",
                "press",
                "release",
                "exit"
            ])
        );
        assert_eq!(h.active(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_closes_an_idle_app() {
        let h = spawn(TxConfig {
            idle_close: Some(Duration::from_secs(30)),
            ..cfg()
        });
        h.send(TxRequest::Tap {
            cmd: cmd("fan", None),
        })
        .await;
        sleep(Duration::from_secs(3)).await;
        h.send(TxRequest::Shutdown).await;
        assert_eq!(h.mock.calls().last().unwrap(), "3001 exit");
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_releases_and_closes() {
        let h = spawn(cfg());
        h.send(TxRequest::Hold {
            cmd: cmd("fan", None),
            lease: false,
        })
        .await;
        let mock = h.mock.clone();
        drop(h.tx);
        sleep(Duration::from_millis(10)).await;
        assert!(mock.ops().ends_with(&s(&["release", "exit"])));
    }
}
