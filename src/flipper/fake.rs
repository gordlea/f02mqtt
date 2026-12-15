//! A fake Flipper Zero for tests and demos, spoken to over a pseudo-terminal.
//!
//! It does the CLI handshake, speaks the RPC framing, serves a small `/ext/subghz` folder, and
//! models the Sub-GHz app's RPC states (Idle, Loaded, Tx) the way `subghz_scene_rpc.c` does.
//! It never transmits anything.

use std::sync::{Arc, Mutex};

use bytes::BytesMut;
use flipper_rpc::proto::{
    CommandStatus, Main,
    app::AppStateResponse,
    main::Content,
    storage::{self, file::FileType},
    system,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_serial::SerialStream;

use super::codec;

/// Creates a pty pair and runs a fake Flipper on one end. Returns the other end, ready for
/// [`super::client::FlipperClient::from_stream`], and the fake's state.
pub fn spawn() -> std::io::Result<(SerialStream, Shared)> {
    let (device, host) = SerialStream::pair().map_err(std::io::Error::other)?;
    let fake = Shared::default();
    tokio::spawn(run(device, fake.clone()));
    Ok((host, fake))
}

/// 300 ms of RAW playback.
pub const FIRE_SUB: &str = "Filetype: Flipper SubGhz RAW File\nVersion: 1\nFrequency: 433920000\nPreset: FuriHalSubGhzPresetOok650Async\nProtocol: RAW\nRAW_Data: 100000 -100000\nRAW_Data: 50000 -50000\n";
pub const FAN_SUB: &str = "Filetype: Flipper SubGhz Key File\nVersion: 1\nFrequency: 315000000\nPreset: FuriHalSubGhzPresetOok650Async\nProtocol: Princeton\nBit: 24\nKey: 00 00 00 00 00 95 D5 D4\nTE: 400\n";

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AppState {
    Idle,
    Loaded,
    Tx,
}

#[derive(Default)]
pub struct Fake {
    /// Every app request, e.g. `start Sub-GHz`, `load /ext/subghz/x.sub`, `press`.
    pub events: Vec<String>,
    /// The Sub-GHz app, `None` when closed.
    pub app: Option<AppState>,
}

pub type Shared = Arc<Mutex<Fake>>;

fn reply(id: u32, status: CommandStatus, has_next: bool, content: Option<Content>) -> Main {
    Main {
        command_id: id,
        command_status: status as i32,
        has_next,
        content,
    }
}

fn file(name: &str, kind: FileType) -> storage::File {
    storage::File {
        r#type: kind as i32,
        name: name.to_string(),
        ..Default::default()
    }
}

fn handle(fake: &Shared, msg: Main) -> Vec<Main> {
    let id = msg.command_id;
    let ok = |content| vec![reply(id, CommandStatus::Ok, false, content)];
    let err = |status| vec![reply(id, status, false, None)];
    let mut f = fake.lock().unwrap();
    match msg.content.expect("request without content") {
        Content::SystemPingRequest(r) => {
            ok(Some(Content::SystemPingResponse(system::PingResponse {
                data: r.data,
            })))
        }
        Content::SystemDeviceInfoRequest(_) => {
            let pairs = [
                ("hardware_name", "Fake"),
                ("hardware_uid", "00AA11BB"),
                ("firmware_version", "1.0.0"),
            ];
            pairs
                .iter()
                .enumerate()
                .map(|(i, (k, v))| {
                    reply(
                        id,
                        CommandStatus::Ok,
                        i + 1 < pairs.len(),
                        Some(Content::SystemDeviceInfoResponse(
                            system::DeviceInfoResponse {
                                key: k.to_string(),
                                value: v.to_string(),
                            },
                        )),
                    )
                })
                .collect()
        }
        Content::SystemPowerInfoRequest(_) => vec![
            reply(
                id,
                CommandStatus::Ok,
                true,
                Some(Content::SystemPowerInfoResponse(
                    system::PowerInfoResponse {
                        key: "charge.level".into(),
                        value: "88".into(),
                    },
                )),
            ),
            reply(
                id,
                CommandStatus::Ok,
                false,
                Some(Content::SystemPowerInfoResponse(
                    system::PowerInfoResponse {
                        key: "charge.state".into(),
                        value: "charging".into(),
                    },
                )),
            ),
        ],
        Content::StorageListRequest(r) => {
            let files = match r.path.as_str() {
                "/ext/subghz" => vec![
                    file("Fire_up.sub", FileType::File),
                    file("notes.txt", FileType::File),
                    file("assets", FileType::Dir),
                    file("fans", FileType::Dir),
                ],
                "/ext/subghz/fans" => vec![file("Fan_off.sub", FileType::File)],
                "/ext/subghz/assets" => vec![file("keeloq.sub", FileType::File)],
                _ => return err(CommandStatus::ErrorStorageNotExist),
            };
            // split over two messages, as the firmware does for long listings
            let (a, b) = files.split_at(1);
            vec![
                reply(
                    id,
                    CommandStatus::Ok,
                    true,
                    Some(Content::StorageListResponse(storage::ListResponse {
                        file: a.to_vec(),
                    })),
                ),
                reply(
                    id,
                    CommandStatus::Ok,
                    false,
                    Some(Content::StorageListResponse(storage::ListResponse {
                        file: b.to_vec(),
                    })),
                ),
            ]
        }
        Content::StorageReadRequest(r) => {
            let text = match r.path.as_str() {
                "/ext/subghz/Fire_up.sub" => FIRE_SUB,
                "/ext/subghz/fans/Fan_off.sub" => FAN_SUB,
                _ => return err(CommandStatus::ErrorStorageNotExist),
            };
            let chunks: Vec<&[u8]> = text.as_bytes().chunks(64).collect();
            chunks
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    let file = storage::File {
                        data: c.to_vec(),
                        ..Default::default()
                    };
                    reply(
                        id,
                        CommandStatus::Ok,
                        i + 1 < chunks.len(),
                        Some(Content::StorageReadResponse(storage::ReadResponse {
                            file: Some(file),
                        })),
                    )
                })
                .collect()
        }
        Content::AppStartRequest(r) => {
            f.events.push(format!("start {}", r.name));
            if r.name != "Sub-GHz" || r.args != "RPC" {
                return err(CommandStatus::ErrorInvalidParameters);
            }
            if f.app.is_some() {
                return err(CommandStatus::ErrorAppCantStart);
            }
            f.app = Some(AppState::Idle);
            let mut out = ok(None);
            // the firmware also announces the app, unsolicited
            out.push(reply(
                0,
                CommandStatus::Ok,
                false,
                Some(Content::AppStateResponse(AppStateResponse { state: 1 })),
            ));
            out
        }
        Content::AppLoadFileRequest(r) => {
            f.events.push(format!("load {}", r.path));
            match f.app {
                None => err(CommandStatus::ErrorAppNotRunning),
                Some(AppState::Idle) => {
                    f.app = Some(AppState::Loaded);
                    ok(None)
                }
                Some(_) => err(CommandStatus::ErrorAppCmdError),
            }
        }
        Content::AppButtonPressRequest(_) => {
            f.events.push("press".into());
            match f.app {
                None => err(CommandStatus::ErrorAppNotRunning),
                Some(AppState::Loaded) => {
                    f.app = Some(AppState::Tx);
                    ok(None)
                }
                Some(_) => err(CommandStatus::ErrorAppCmdError),
            }
        }
        Content::AppButtonReleaseRequest(_) => {
            f.events.push("release".into());
            match f.app {
                None => err(CommandStatus::ErrorAppNotRunning),
                Some(state) => {
                    f.app = Some(AppState::Idle);
                    if state == AppState::Tx {
                        ok(None)
                    } else {
                        err(CommandStatus::ErrorAppCmdError)
                    }
                }
            }
        }
        Content::AppExitRequest(_) => {
            f.events.push("exit".into());
            if f.app.take().is_some() {
                ok(None)
            } else {
                err(CommandStatus::ErrorAppNotRunning)
            }
        }
        other => panic!("the fake flipper does not handle {other:?}"),
    }
}

/// Runs the device end of the pty: the CLI until `start_rpc_session`, then RPC.
pub async fn run(mut port: SerialStream, fake: Shared) {
    let mut buf = BytesMut::new();
    let mut chunk = [0u8; 1024];
    // CLI phase
    loop {
        let n = match port.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        buf.extend_from_slice(&chunk[..n]);
        if let Some(at) = buf.windows(18).position(|w| w == b"start_rpc_session\r") {
            port.write_all(b"start_rpc_session\r\n").await.unwrap();
            let _ = buf.split_to(at + 18);
            break;
        }
        if buf.ends_with(b"\r") {
            port.write_all(b"\r\n\r\n   _.-------.._   Fake Flipper\r\n\r\n>: ")
                .await
                .unwrap();
            buf.clear();
        }
    }
    // RPC phase
    loop {
        while let Some(msg) = codec::decode(&mut buf).unwrap() {
            for out in handle(&fake, msg) {
                port.write_all(&codec::encode(&out)).await.unwrap();
            }
        }
        match port.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    }
}
