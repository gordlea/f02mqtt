//! Keeps a connection to the Flipper: finds the port, connects, keeps an eye on it with pings,
//! polls the battery, scans the SD card, and reconnects after a replug or reboot.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use log::{debug, info, warn};
use serde::Serialize;
use tokio::{
    sync::{mpsc, watch},
    time::{MissedTickBehavior, interval, sleep},
};

use super::client::{FlipperClient, RpcError};
use crate::{
    config::F02MqttConfig,
    discovery::{self, Command, FileFilter},
};

const PING_INTERVAL: Duration = Duration::from_secs(5);
const POWER_INTERVAL: Duration = Duration::from_secs(60);
const MIN_BACKOFF: Duration = Duration::from_secs(2);
const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// A Flipper that misses this many pings in a row is treated as gone.
const MAX_MISSED_PINGS: u32 = 2;

/// Identity of the connected Flipper, from its device info.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DeviceInfo {
    /// Hardware uid; the stable id for MQTT topics.
    pub uid: String,
    /// The name the owner gave the Flipper.
    pub name: String,
    pub firmware: Option<String>,
    pub hardware: Option<String>,
}

impl DeviceInfo {
    pub fn from_map(map: &BTreeMap<String, String>) -> DeviceInfo {
        let get = |k: &str| {
            map.get(k)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let name = get("hardware_name").unwrap_or_else(|| "Flipper".to_string());
        let uid = get("hardware_uid")
            .map(|u| u.to_lowercase())
            .unwrap_or_else(|| discovery::slugify(&name));
        let firmware = match (
            get("firmware_version"),
            get("firmware_branch"),
            get("firmware_commit"),
        ) {
            (Some(v), _, Some(c)) => Some(format!("{v} ({c})")),
            (Some(v), _, None) => Some(v),
            (None, Some(b), Some(c)) => Some(format!("{b} ({c})")),
            (None, b, _) => b,
        };
        let hardware = get("hardware_ver");
        DeviceInfo {
            uid,
            name,
            firmware,
            hardware,
        }
    }
}

/// What the rest of the program knows about the Flipper.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FlipperStatus {
    pub connected: bool,
    /// Kept after a disconnect so the entities stay put.
    pub info: Option<DeviceInfo>,
    pub power: BTreeMap<String, String>,
}

pub struct Supervisor {
    pub cfg: Arc<F02MqttConfig>,
    pub filter: FileFilter,
    pub client: watch::Sender<Option<FlipperClient>>,
    pub status: watch::Sender<FlipperStatus>,
    /// `None` until the first scan finished.
    pub commands: watch::Sender<Option<Arc<Vec<Command>>>>,
    pub rescan: mpsc::Receiver<()>,
}

impl Supervisor {
    pub async fn run(mut self) {
        let mut session = 0u64;
        let mut backoff = MIN_BACKOFF;
        let mut waiting_logged = false;
        loop {
            let Some(path) = resolve_port(self.cfg.serial_port.as_deref()) else {
                if !waiting_logged {
                    match &self.cfg.serial_port {
                        Some(p) => info!("waiting for the flipper at {p}"),
                        None => info!(
                            "waiting for a flipper to be plugged in (no /dev/serial/by-id/*Flipper* device yet)"
                        ),
                    }
                    waiting_logged = true;
                }
                sleep(MIN_BACKOFF).await;
                continue;
            };
            session += 1;
            debug!("connecting to {path}");
            match FlipperClient::connect(&path, session).await {
                Ok(client) => {
                    info!("connected to the flipper on {path}");
                    waiting_logged = false;
                    backoff = MIN_BACKOFF;
                    self.connected(client).await;
                    info!("lost the connection to the flipper");
                }
                Err(e) => {
                    warn!("{e:#}");
                    sleep(backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }

    /// Runs one connection until it fails.
    async fn connected(&mut self, client: FlipperClient) {
        let info = match client.device_info().await {
            Ok(map) => {
                debug!("device info: {map:?}");
                let info = DeviceInfo::from_map(&map);
                info!(
                    "flipper {} (uid {}), firmware {}",
                    info.name,
                    info.uid,
                    info.firmware.as_deref().unwrap_or("unknown")
                );
                info
            }
            Err(e) => {
                warn!("could not read the flipper's device info: {e}");
                return;
            }
        };
        self.client.send_replace(Some(client.clone()));
        self.status.send_modify(|s| {
            s.connected = true;
            s.info = Some(info);
        });
        self.update_power(&client).await;
        if self.scan(&client).await.is_err() {
            self.disconnected();
            return;
        }

        let mut ping = interval(PING_INTERVAL);
        let mut power = interval(POWER_INTERVAL);
        let mut rescan = interval(
            self.cfg
                .rescan_interval
                .unwrap_or(Duration::from_secs(86_400)),
        );
        for t in [&mut ping, &mut power, &mut rescan] {
            t.set_missed_tick_behavior(MissedTickBehavior::Delay);
            t.reset();
        }
        let mut missed = 0;
        loop {
            tokio::select! {
                _ = client.closed() => break,
                _ = ping.tick() => match client.ping().await {
                    Ok(()) => missed = 0,
                    Err(RpcError::Timeout) if missed + 1 < MAX_MISSED_PINGS => {
                        missed += 1;
                        debug!("flipper missed a ping");
                    }
                    Err(e) => {
                        warn!("flipper ping failed: {e}");
                        break;
                    }
                },
                _ = power.tick() => self.update_power(&client).await,
                _ = rescan.tick(), if self.cfg.rescan_interval.is_some() => {
                    if self.scan(&client).await.is_err() { break; }
                }
                Some(()) = self.rescan.recv() => {
                    if self.scan(&client).await.is_err() { break; }
                }
            }
        }
        self.disconnected();
    }

    fn disconnected(&mut self) {
        self.client.send_replace(None);
        self.status.send_modify(|s| {
            s.connected = false;
        });
    }

    async fn update_power(&self, client: &FlipperClient) {
        match client.power_info().await {
            Ok(power) => {
                self.status.send_if_modified(|s| {
                    if s.power == power {
                        false
                    } else {
                        s.power = power;
                        true
                    }
                });
            }
            Err(e) => debug!("could not read power info: {e}"),
        }
    }

    /// Rescans the SD card. Only a lost connection is an error; anything else keeps the
    /// previous command list.
    async fn scan(&self, client: &FlipperClient) -> Result<(), RpcError> {
        match discovery::scan(client, &self.cfg.subghz_path, &self.filter).await {
            Ok(commands) => {
                self.commands.send_replace(Some(Arc::new(commands)));
                Ok(())
            }
            Err(RpcError::Disconnected) => Err(RpcError::Disconnected),
            Err(e) => {
                warn!(
                    "could not scan {} on the flipper: {e}",
                    self.cfg.subghz_path
                );
                Ok(())
            }
        }
    }
}

/// The serial device to use: the configured one once it exists, otherwise the first Flipper found.
pub fn resolve_port(configured: Option<&str>) -> Option<String> {
    match configured {
        Some(p) => Path::new(p).exists().then(|| p.to_string()),
        None => find_by_id(Path::new("/dev/serial/by-id"))
            .or_else(|| find_by_sysfs(Path::new("/sys/class/tty"))),
    }
}

/// `/dev/serial/by-id/usb-Flipper_Devices_Inc._Flipper_Name_flip_Name-if00`
fn find_by_id(dir: &Path) -> Option<String> {
    let mut found: Vec<PathBuf> = std::fs::read_dir(dir)
        .ok()?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.to_lowercase().contains("flipper"))
        })
        .collect();
    found.sort();
    found.first().map(|p| p.to_string_lossy().into_owned())
}

/// Fallback when udev's by-id links are missing: look for a ttyACM whose USB device reports
/// the Flipper's manufacturer string.
fn find_by_sysfs(dir: &Path) -> Option<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .ok()?
        .filter_map(Result::ok)
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|n| n.starts_with("ttyACM"))
        .collect();
    names.sort();
    names.into_iter().find_map(|name| {
        let manufacturer =
            std::fs::read_to_string(dir.join(&name).join("device/../manufacturer")).ok()?;
        manufacturer
            .trim()
            .eq_ignore_ascii_case("Flipper Devices Inc.")
            .then(|| format!("/dev/{name}"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn device_info_from_firmware_keys() {
        let info = DeviceInfo::from_map(&map(&[
            ("hardware_name", "Gordo"),
            ("hardware_uid", "0123ABCD"),
            ("firmware_version", "1.3.4"),
            ("firmware_commit", "abc123"),
            ("hardware_ver", "12"),
        ]));
        assert_eq!(info.uid, "0123abcd");
        assert_eq!(info.name, "Gordo");
        assert_eq!(info.firmware.as_deref(), Some("1.3.4 (abc123)"));
        assert_eq!(info.hardware.as_deref(), Some("12"));
    }

    #[test]
    fn device_info_without_uid_falls_back_to_name() {
        let info = DeviceInfo::from_map(&map(&[("hardware_name", "My Flipper")]));
        assert_eq!(info.uid, "my_flipper");
        assert_eq!(info.firmware, None);
    }

    #[test]
    fn by_id_lookup_matches_flipper_links() {
        let dir = std::env::temp_dir().join(format!("f02mqtt-byid-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("usb-Other_Thing-if00"), "").unwrap();
        assert_eq!(find_by_id(&dir), None);
        std::fs::write(
            dir.join("usb-Flipper_Devices_Inc._Flipper_Gordo_flip_Gordo-if00"),
            "",
        )
        .unwrap();
        let found = find_by_id(&dir).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(found.ends_with("usb-Flipper_Devices_Inc._Flipper_Gordo_flip_Gordo-if00"));
    }

    #[test]
    fn configured_port_must_exist() {
        assert_eq!(resolve_port(Some("/nonexistent/ttyACM9")), None);
    }
}
