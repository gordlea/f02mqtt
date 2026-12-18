//! The web remote, shown in Home Assistant's sidebar through add-on ingress.
//!
//! Stock dashboard cards cannot report when a button is let go, so they can't do
//! hold-to-transmit. This page can: pointer down sends `press`, pointer up sends `release`, and
//! while held the page sends a `renew` heartbeat every 250 ms. The hold is leased, so if the
//! heartbeats stop (closed tab, lost wifi) the transmitter releases by itself. A websocket
//! that closes while holding is released straight away.

use std::{
    net::{IpAddr, SocketAddr},
    sync::Arc,
};

use axum::{
    Router,
    extract::{
        ConnectInfo, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use log::{debug, info, warn};
use serde::Deserialize;
use serde_json::json;
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
};

use crate::{
    discovery::Command,
    flipper::supervisor::FlipperStatus,
    transmitter::{TxRequest, TxState},
};

const INDEX_HTML: &str = include_str!("../web/index.html");

#[derive(Clone)]
pub struct WebState {
    pub commands: watch::Receiver<Option<Arc<Vec<Command>>>>,
    pub tx_state: watch::Receiver<TxState>,
    pub status: watch::Receiver<FlipperStatus>,
    pub tx: mpsc::Sender<TxRequest>,
    /// Client addresses allowed in; `None` allows everyone.
    pub allow: Option<Vec<IpAddr>>,
}

impl WebState {
    fn allowed(&self, addr: &SocketAddr) -> bool {
        let ip = addr.ip().to_canonical();
        self.allow.as_ref().is_none_or(|list| list.contains(&ip))
    }

    fn find(&self, id: &str) -> Option<Command> {
        self.commands
            .borrow()
            .as_ref()
            .and_then(|c| c.iter().find(|c| c.id == id).cloned())
    }
}

pub async fn serve(port: u16, state: WebState) -> anyhow::Result<()> {
    let listener = TcpListener::bind(("0.0.0.0", port)).await?;
    info!("web remote listening on port {port}");
    serve_on(listener, state).await
}

/// Serves the web remote on an already bound listener.
pub async fn serve_on(listener: TcpListener, state: WebState) -> anyhow::Result<()> {
    let app = Router::new()
        .route("/", get(index))
        .route("/ws", get(ws_upgrade))
        .with_state(Arc::new(state));
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await?;
    Ok(())
}

fn forbidden(addr: &SocketAddr) -> Response {
    warn!("web remote: refused connection from {addr}");
    StatusCode::FORBIDDEN.into_response()
}

async fn index(
    State(st): State<Arc<WebState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
) -> Response {
    if !st.allowed(&addr) {
        return forbidden(&addr);
    }
    (
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        INDEX_HTML,
    )
        .into_response()
}

async fn ws_upgrade(
    ws: WebSocketUpgrade,
    State(st): State<Arc<WebState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
) -> Response {
    if !st.allowed(&addr) {
        return forbidden(&addr);
    }
    ws.on_upgrade(move |socket| client(socket, st))
}

/// A message from the page.
#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum ClientMsg {
    Press { id: String },
    Release { id: String },
    Renew { id: String },
    Tap { id: String },
    Stop,
}

fn snapshot(st: &mut WebState) -> String {
    let commands = st.commands.borrow_and_update().clone();
    let tx = st.tx_state.borrow_and_update().clone();
    let status = st.status.borrow_and_update().clone();
    let commands: Vec<_> = commands
        .iter()
        .flat_map(|c| c.iter())
        .map(|c| {
            json!({
                "id": c.id,
                "name": c.name,
                "rel_path": c.rel_path,
                "device": c.device.as_ref().map(|d| json!({"id": d.id, "name": d.name})),
                "protocol": c.signal.protocol,
                "frequency_hz": c.signal.frequency_hz,
                "raw_duration_ms": c.signal.raw_duration_ms,
            })
        })
        .collect();
    json!({
        "type": "state",
        "connected": status.connected,
        "name": status.info.as_ref().map(|i| i.name.clone()),
        "battery": status.power.get("charge_level"),
        "scanned": st.commands.borrow().is_some(),
        "commands": commands,
        "active": tx.active,
    })
    .to_string()
}

async fn client(mut socket: WebSocket, st: Arc<WebState>) {
    let mut st = (*st).clone();
    // The command this page is holding, released if the page goes away.
    let mut held: Option<String> = None;
    debug!("web remote connected");
    if socket
        .send(Message::Text(snapshot(&mut st).into()))
        .await
        .is_err()
    {
        return;
    }
    loop {
        tokio::select! {
            msg = socket.recv() => match msg {
                Some(Ok(Message::Text(text))) => match serde_json::from_str::<ClientMsg>(&text) {
                    Ok(msg) => handle(&st, &mut held, msg).await,
                    Err(e) => debug!("web remote: bad message {text:?}: {e}"),
                },
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                Some(Ok(_)) => {}
            },
            Ok(()) = st.commands.changed() => if send(&mut socket, &mut st).await.is_err() { break },
            Ok(()) = st.tx_state.changed() => if send(&mut socket, &mut st).await.is_err() { break },
            Ok(()) = st.status.changed() => if send(&mut socket, &mut st).await.is_err() { break },
        }
    }
    if let Some(id) = held {
        debug!("web remote went away while holding {id}, releasing");
        let _ = st.tx.send(TxRequest::Release { id }).await;
    }
    debug!("web remote disconnected");
}

async fn send(socket: &mut WebSocket, st: &mut WebState) -> Result<(), axum::Error> {
    socket.send(Message::Text(snapshot(st).into())).await
}

async fn handle(st: &WebState, held: &mut Option<String>, msg: ClientMsg) {
    let req = match msg {
        ClientMsg::Press { id } => {
            let Some(cmd) = st.find(&id) else { return };
            *held = Some(id);
            TxRequest::Hold { cmd, lease: true }
        }
        ClientMsg::Release { id } => {
            if held.as_deref() == Some(id.as_str()) {
                *held = None;
            }
            TxRequest::Release { id }
        }
        ClientMsg::Renew { id } => TxRequest::Renew { id },
        ClientMsg::Tap { id } => {
            let Some(cmd) = st.find(&id) else { return };
            TxRequest::Tap { cmd }
        }
        ClientMsg::Stop => {
            *held = None;
            TxRequest::StopAll
        }
    };
    let _ = st.tx.send(req).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_messages_parse() {
        let m: ClientMsg = serde_json::from_str(r#"{"op":"press","id":"fan"}"#).unwrap();
        assert!(matches!(m, ClientMsg::Press { id } if id == "fan"));
        let m: ClientMsg = serde_json::from_str(r#"{"op":"stop"}"#).unwrap();
        assert!(matches!(m, ClientMsg::Stop));
        assert!(serde_json::from_str::<ClientMsg>(r#"{"op":"explode"}"#).is_err());
    }

    #[test]
    fn allow_list_matches_mapped_ipv4() {
        let (_, commands) = watch::channel(None);
        let (_, tx_state) = watch::channel(TxState::default());
        let (_, status) = watch::channel(FlipperStatus::default());
        let (tx, _) = mpsc::channel(1);
        let st = WebState {
            commands,
            tx_state,
            status,
            tx,
            allow: Some(vec!["172.30.32.2".parse().unwrap()]),
        };
        assert!(st.allowed(&"172.30.32.2:1234".parse().unwrap()));
        assert!(st.allowed(&"[::ffff:172.30.32.2]:1234".parse().unwrap()));
        assert!(!st.allowed(&"172.30.32.3:1234".parse().unwrap()));
        let open = WebState { allow: None, ..st };
        assert!(open.allowed(&"10.0.0.1:1".parse().unwrap()));
    }
}
