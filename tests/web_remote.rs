//! The web remote's websocket protocol: state snapshots out, press/renew/release in, and the
//! safety release when a page goes away mid-hold.

use std::{sync::Arc, time::Duration};

use f02mqtt::{
    discovery::{Command, DeviceGroup, SignalInfo},
    flipper::supervisor::FlipperStatus,
    transmitter::{ActiveTx, TxMode, TxRequest, TxState},
    web::{WebState, serve_on},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
    time::timeout,
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

type Ws = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

struct Remote {
    url: String,
    requests: mpsc::Receiver<TxRequest>,
    tx_state: watch::Sender<TxState>,
    _commands: watch::Sender<Option<Arc<Vec<Command>>>>,
    _status: watch::Sender<FlipperStatus>,
}

fn fan() -> Command {
    Command {
        id: "fan".into(),
        name: "Fan".into(),
        path: "/ext/subghz/Fan.sub".into(),
        rel_path: "Fan.sub".into(),
        signal: SignalInfo {
            protocol: Some("Princeton".into()),
            ..Default::default()
        },
        device: None,
    }
}

fn lamp() -> Command {
    Command {
        id: "bedroom_lamp_on".into(),
        name: "Lamp on".into(),
        path: "/ext/subghz/Bedroom/Lamp_on.sub".into(),
        rel_path: "Bedroom/Lamp_on.sub".into(),
        signal: SignalInfo::default(),
        device: Some(DeviceGroup {
            id: "bedroom".into(),
            name: "Bedroom".into(),
            rel_dir: "Bedroom".into(),
        }),
    }
}

async fn start(allow: Option<Vec<std::net::IpAddr>>) -> Remote {
    let (commands_tx, commands) = watch::channel(Some(Arc::new(vec![fan(), lamp()])));
    let (tx_state_tx, tx_state) = watch::channel(TxState::default());
    let (status_tx, status) = watch::channel(FlipperStatus {
        connected: true,
        ..Default::default()
    });
    let (tx, requests) = mpsc::channel(16);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve_on(
        listener,
        WebState {
            commands,
            tx_state,
            status,
            tx,
            allow,
        },
    ));
    Remote {
        url: format!("ws://{addr}/ws"),
        requests,
        tx_state: tx_state_tx,
        _commands: commands_tx,
        _status: status_tx,
    }
}

async fn next_state(ws: &mut Ws) -> Value {
    loop {
        let msg = timeout(Duration::from_secs(2), ws.next())
            .await
            .expect("no message")
            .unwrap()
            .unwrap();
        if let Message::Text(t) = msg {
            return serde_json::from_str(&t).unwrap();
        }
    }
}

async fn next_request(r: &mut Remote) -> TxRequest {
    timeout(Duration::from_secs(2), r.requests.recv())
        .await
        .expect("no request")
        .unwrap()
}

async fn send(ws: &mut Ws, json: &str) {
    ws.send(Message::Text(json.into())).await.unwrap();
}

#[tokio::test]
async fn snapshot_press_renew_release() {
    let mut r = start(None).await;
    let (mut ws, _) = connect_async(&r.url).await.unwrap();

    let state = next_state(&mut ws).await;
    assert_eq!(state["connected"], true);
    assert_eq!(state["commands"][0]["id"], "fan");
    assert_eq!(state["commands"][0]["device"], Value::Null);
    assert_eq!(state["commands"][1]["device"]["id"], "bedroom");
    assert_eq!(state["commands"][1]["device"]["name"], "Bedroom");
    assert_eq!(state["active"], Value::Null);

    send(&mut ws, r#"{"op":"press","id":"fan"}"#).await;
    assert!(
        matches!(next_request(&mut r).await, TxRequest::Hold { cmd, lease: true } if cmd.id == "fan")
    );
    send(&mut ws, r#"{"op":"renew","id":"fan"}"#).await;
    assert!(matches!(next_request(&mut r).await, TxRequest::Renew { id } if id == "fan"));

    // transmitter state changes are pushed to the page
    r.tx_state.send_replace(TxState {
        active: Some(ActiveTx {
            id: "fan".into(),
            name: "Fan".into(),
            mode: TxMode::Hold,
        }),
    });
    assert_eq!(next_state(&mut ws).await["active"]["id"], "fan");

    send(&mut ws, r#"{"op":"release","id":"fan"}"#).await;
    assert!(matches!(next_request(&mut r).await, TxRequest::Release { id } if id == "fan"));

    send(&mut ws, r#"{"op":"tap","id":"fan"}"#).await;
    assert!(matches!(next_request(&mut r).await, TxRequest::Tap { cmd } if cmd.id == "fan"));
    send(&mut ws, r#"{"op":"stop"}"#).await;
    assert!(matches!(next_request(&mut r).await, TxRequest::StopAll));
}

#[tokio::test]
async fn unknown_commands_and_bad_messages_are_ignored() {
    let mut r = start(None).await;
    let (mut ws, _) = connect_async(&r.url).await.unwrap();
    next_state(&mut ws).await;
    send(&mut ws, r#"{"op":"press","id":"nope"}"#).await;
    send(&mut ws, "not json").await;
    send(&mut ws, r#"{"op":"tap","id":"fan"}"#).await;
    assert!(
        matches!(next_request(&mut r).await, TxRequest::Tap { .. }),
        "only the valid tap gets through"
    );
}

#[tokio::test]
async fn page_closing_mid_hold_releases() {
    let mut r = start(None).await;
    let (mut ws, _) = connect_async(&r.url).await.unwrap();
    next_state(&mut ws).await;
    send(&mut ws, r#"{"op":"press","id":"fan"}"#).await;
    assert!(matches!(next_request(&mut r).await, TxRequest::Hold { .. }));
    drop(ws); // tab closed without a release
    assert!(matches!(next_request(&mut r).await, TxRequest::Release { id } if id == "fan"));
}

#[tokio::test]
async fn allow_list_refuses_other_clients() {
    let r = start(Some(vec!["172.30.32.2".parse().unwrap()])).await;
    let err = connect_async(&r.url).await.unwrap_err();
    assert!(err.to_string().contains("403"), "{err}");
}

#[tokio::test]
async fn page_is_served() {
    let r = start(None).await;
    let http = r.url.replace("ws://", "").replace("/ws", "");
    let mut stream = tokio::net::TcpStream::connect(&http).await.unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut body = String::new();
    stream.read_to_string(&mut body).await.unwrap();
    assert!(body.starts_with("HTTP/1.1 200"), "{body}");
    assert!(
        body.contains("new URL(\"ws\", location.href)"),
        "the page connects relative to itself (ingress)"
    );
}
