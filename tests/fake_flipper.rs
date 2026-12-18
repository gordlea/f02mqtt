//! End-to-end tests of the serial RPC client and the transmitter against the fake Flipper
//! (`f02mqtt::flipper::fake`) on a pseudo-terminal.

use std::time::Duration;

use f02mqtt::{
    discovery::{self, FileFilter},
    flipper::{
        client::{FlipperClient, RpcError},
        fake::{self, AppState, Shared},
    },
    transmitter::{LiveSubGhz, Transmitter, TxConfig, TxRequest, TxState},
};
use flipper_rpc::proto::CommandStatus;
use tokio::{
    sync::{mpsc, watch},
    time::sleep,
};
use tokio_serial::SerialStream;

async fn connect() -> (FlipperClient, Shared) {
    let (host, fake) = fake::spawn().expect("could not create a pty pair");
    let client = FlipperClient::from_stream(host, "pty", 1)
        .await
        .expect("handshake with the fake flipper");
    (client, fake)
}

#[tokio::test]
async fn handshake_info_and_scan() {
    let (client, _) = connect().await;
    client.ping().await.unwrap();

    let info = client.device_info().await.unwrap();
    assert_eq!(info.get("hardware_name").map(String::as_str), Some("Fake"));
    assert_eq!(info.len(), 3);

    let power = client.power_info().await.unwrap();
    assert_eq!(
        power.get("charge_level").map(String::as_str),
        Some("88"),
        "dotted keys are normalised"
    );

    let filter = FileFilter::new(&[], &["assets/**".into()]).unwrap();
    let commands = discovery::scan(&client, "/ext/subghz", &filter)
        .await
        .unwrap();
    let ids: Vec<_> = commands.iter().map(|c| c.id.as_str()).collect();
    assert_eq!(ids, vec!["fans_fan_off", "fire_up"]);
    assert_eq!(commands[0].path, "/ext/subghz/fans/Fan_off.sub");
    let fans = commands[0]
        .device
        .as_ref()
        .expect("files in a folder get a device");
    assert_eq!((fans.id.as_str(), fans.name.as_str()), ("fans", "fans"));
    assert_eq!(commands[1].device, None, "root files belong to the Flipper");
    assert_eq!(commands[0].signal.protocol.as_deref(), Some("Princeton"));
    assert_eq!(commands[1].signal.raw_duration_ms, Some(300));
    assert_eq!(commands[1].signal.frequency_hz, Some(433_920_000));
}

#[tokio::test]
async fn errors_come_back_as_status() {
    let (client, _) = connect().await;
    assert_eq!(
        client.app_load_file("/ext/subghz/x.sub").await,
        Err(RpcError::Status(CommandStatus::ErrorAppNotRunning))
    );
    assert_eq!(
        client.list_dir("/nope").await,
        Err(RpcError::Status(CommandStatus::ErrorStorageNotExist))
    );
    // the session is still fine afterwards
    client.ping().await.unwrap();
}

#[tokio::test]
async fn closing_the_device_end_is_noticed() {
    let (device, host) = SerialStream::pair().unwrap();
    let fake = Shared::default();
    let task = tokio::spawn(fake::run(device, fake));
    let client = FlipperClient::from_stream(host, "pty", 1).await.unwrap();
    task.abort();
    let _ = task.await;
    tokio::time::timeout(Duration::from_secs(2), client.closed())
        .await
        .expect("closed was not noticed");
    assert_eq!(client.ping().await, Err(RpcError::Disconnected));
}

async fn transmitter() -> (
    mpsc::Sender<TxRequest>,
    watch::Receiver<TxState>,
    Shared,
    Vec<discovery::Command>,
) {
    let (client, fake) = connect().await;
    let filter = FileFilter::new(&[], &[]).unwrap();
    let commands = discovery::scan(&client, "/ext/subghz", &filter)
        .await
        .unwrap();
    let (_client_tx, client_rx) = watch::channel(Some(client));
    let (req_tx, req_rx) = mpsc::channel(8);
    let (state_tx, state_rx) = watch::channel(TxState::default());
    let tx = Transmitter::new(
        LiveSubGhz {
            client: client_rx,
            app_name: "Sub-GHz".into(),
        },
        TxConfig {
            tap: Duration::from_millis(200),
            max_hold: Duration::from_secs(5),
            retrigger: Duration::from_millis(400),
            idle_close: None,
            lease: Duration::from_secs(1),
        },
        req_rx,
        state_tx,
    );
    tokio::spawn(async move {
        let _keep_client_alive = _client_tx;
        tx.run().await
    });
    (req_tx, state_rx, fake, commands)
}

fn events(fake: &Shared) -> Vec<String> {
    fake.lock().unwrap().events.clone()
}

#[tokio::test]
async fn hold_and_release_against_the_fake() {
    let (tx, state, fake, commands) = transmitter().await;
    let fan = commands
        .iter()
        .find(|c| c.id == "fans_fan_off")
        .unwrap()
        .clone();

    tx.send(TxRequest::Hold {
        cmd: fan.clone(),
        lease: false,
    })
    .await
    .unwrap();
    sleep(Duration::from_millis(300)).await;
    assert_eq!(
        state.borrow().active.as_ref().map(|a| a.id.as_str()),
        Some("fans_fan_off")
    );
    assert_eq!(fake.lock().unwrap().app, Some(AppState::Tx));

    tx.send(TxRequest::Release { id: fan.id.clone() })
        .await
        .unwrap();
    sleep(Duration::from_millis(100)).await;
    assert_eq!(state.borrow().active, None);
    assert_eq!(fake.lock().unwrap().app, Some(AppState::Idle));
    assert_eq!(
        events(&fake),
        vec![
            "start Sub-GHz",
            "load /ext/subghz/fans/Fan_off.sub",
            "press",
            "release"
        ]
    );
}

#[tokio::test]
async fn held_raw_file_is_restarted_against_the_fake() {
    let (tx, _state, fake, commands) = transmitter().await;
    let fire = commands.iter().find(|c| c.id == "fire_up").unwrap().clone();

    // 300 ms of playback (+50 ms margin): held for ~800 ms it is restarted twice
    tx.send(TxRequest::Hold {
        cmd: fire.clone(),
        lease: false,
    })
    .await
    .unwrap();
    sleep(Duration::from_millis(800)).await;
    tx.send(TxRequest::Release {
        id: fire.id.clone(),
    })
    .await
    .unwrap();
    sleep(Duration::from_millis(100)).await;

    let ev = events(&fake);
    assert_eq!(ev.iter().filter(|e| *e == "press").count(), 3, "{ev:?}");
    assert_eq!(ev.last().map(String::as_str), Some("release"));
    assert_eq!(fake.lock().unwrap().app, Some(AppState::Idle));
}

#[tokio::test]
async fn switching_files_mid_hold_against_the_fake() {
    let (tx, state, fake, commands) = transmitter().await;
    let fan = commands
        .iter()
        .find(|c| c.id == "fans_fan_off")
        .unwrap()
        .clone();
    let fire = commands.iter().find(|c| c.id == "fire_up").unwrap().clone();

    tx.send(TxRequest::Hold {
        cmd: fan,
        lease: false,
    })
    .await
    .unwrap();
    tx.send(TxRequest::Hold {
        cmd: fire.clone(),
        lease: false,
    })
    .await
    .unwrap();
    sleep(Duration::from_millis(200)).await;
    assert_eq!(
        state.borrow().active.as_ref().map(|a| a.id.as_str()),
        Some("fire_up")
    );
    assert_eq!(
        events(&fake),
        vec![
            "start Sub-GHz",
            "load /ext/subghz/fans/Fan_off.sub",
            "press",
            "release",
            "load /ext/subghz/Fire_up.sub",
            "press"
        ]
    );
    tx.send(TxRequest::StopAll).await.unwrap();
    sleep(Duration::from_millis(100)).await;
    assert_eq!(fake.lock().unwrap().app, Some(AppState::Idle));
}

#[tokio::test]
async fn app_closed_on_the_device_is_reopened() {
    let (tx, state, fake, commands) = transmitter().await;
    let fan = commands
        .iter()
        .find(|c| c.id == "fans_fan_off")
        .unwrap()
        .clone();

    tx.send(TxRequest::Tap { cmd: fan.clone() }).await.unwrap();
    sleep(Duration::from_millis(400)).await;
    // someone pressed Back on the Flipper, closing the app
    fake.lock().unwrap().app = None;
    tx.send(TxRequest::Tap { cmd: fan.clone() }).await.unwrap();
    sleep(Duration::from_millis(100)).await;
    assert_eq!(
        state.borrow().active.as_ref().map(|a| a.id.as_str()),
        Some("fans_fan_off")
    );
    assert_eq!(
        events(&fake)[4..],
        [
            "load /ext/subghz/fans/Fan_off.sub",
            "start Sub-GHz",
            "load /ext/subghz/fans/Fan_off.sub",
            "press"
        ]
    );
}
