//! The MQTT side: Home Assistant discovery, state topics, and turning command topics into
//! transmitter requests.
//!
//! Topics, with `<base>` = `f02mqtt` and `<uid>` the Flipper's hardware uid:
//!
//! | topic | direction | payload |
//! |---|---|---|
//! | `<base>/status` | out, retained, LWT | `online` / `offline`, the bridge itself |
//! | `<base>/<uid>/availability` | out, retained | `online` / `offline`, the Flipper's USB connection |
//! | `<base>/<uid>/power` | out, retained | JSON power info (`charge_level`, `charge_state`, ...) |
//! | `<base>/<uid>/transmitting` | out, retained | name of the command on air, or `idle` |
//! | `<base>/<uid>/cmd/<id>/press` | in | anything: a tap |
//! | `<base>/<uid>/cmd/<id>/hold/set` | in | `ON` starts transmitting, `OFF` stops |
//! | `<base>/<uid>/cmd/<id>/hold/state` | out, retained | `ON` / `OFF` |
//! | `<base>/<uid>/cmd/<id>/hold_for` | in | milliseconds to transmit for |
//! | `<base>/<uid>/rescan` | in | anything: rescan the SD card |
//! | `<base>/<uid>/stop` | in | anything: stop transmitting and clear the queue |
//!
//! Devices: the Flipper is one device (`f02mqtt_<uid>`) with its battery, status and control
//! entities, plus the buttons of files directly in the scanned folder. Every folder that holds
//! files is a device of its own (`f02mqtt_<uid>_dir_<folder slug>`), connected via the Flipper.
//! A file belongs to the folder it sits in, however deep. Only the `device` block depends on
//! this: unique ids and topics are the same wherever a file lives.

use std::{collections::HashSet, sync::Arc, time::Duration};

use bytes::Bytes;
use log::{debug, info, warn};
use rumqttc::v5::mqttbytes::QoS;
use serde_json::{Value, json};
use tokio::{
    sync::{mpsc, watch},
    time::{Instant, sleep_until},
};

use crate::{
    constants::{OFF, OFFLINE, ON, ONLINE},
    discovery::{Command, DeviceGroup},
    flipper::supervisor::{DeviceInfo, FlipperStatus},
    mqtt_action::{MQTTAction, MQTTInbound},
    transmitter::{TxMode, TxRequest, TxState},
};

/// How long after subscribing we wait for the broker to replay retained discovery configs
/// before deleting the ones that no longer match a file.
const CLEANUP_DELAY: Duration = Duration::from_secs(5);

/// What the MQTT event loop tells the bridge.
#[derive(Debug)]
pub enum MqttEvent {
    /// (Re)connected to the broker: subscriptions and retained state need refreshing.
    Connected,
    Message(MQTTInbound),
}

/// Topic names, all derived from the config and the Flipper's uid.
#[derive(Debug, Clone)]
pub struct Topics {
    pub base: String,
    pub discovery: String,
}

impl Topics {
    pub fn bridge_status(&self) -> String {
        format!("{}/status", self.base)
    }
    pub fn ha_status(&self) -> String {
        format!("{}/status", self.discovery)
    }
    pub fn node_id(uid: &str) -> String {
        format!("f02mqtt_{uid}")
    }
    pub fn device(&self, uid: &str) -> String {
        format!("{}/{uid}", self.base)
    }
    pub fn availability(&self, uid: &str) -> String {
        format!("{}/availability", self.device(uid))
    }
    pub fn power(&self, uid: &str) -> String {
        format!("{}/power", self.device(uid))
    }
    pub fn transmitting(&self, uid: &str) -> String {
        format!("{}/transmitting", self.device(uid))
    }
    pub fn rescan(&self, uid: &str) -> String {
        format!("{}/rescan", self.device(uid))
    }
    pub fn stop(&self, uid: &str) -> String {
        format!("{}/stop", self.device(uid))
    }
    pub fn cmd(&self, uid: &str, id: &str) -> String {
        format!("{}/cmd/{id}", self.device(uid))
    }
    pub fn config(&self, component: &str, uid: &str, object_id: &str) -> String {
        format!(
            "{}/{component}/{}/{object_id}/config",
            self.discovery,
            Self::node_id(uid)
        )
    }
    /// Every discovery config of this Flipper, for the stale-config sweep.
    pub fn config_wildcard(&self, uid: &str) -> String {
        format!("{}/+/{}/+/config", self.discovery, Self::node_id(uid))
    }

    /// Recognises `<discovery>/<component>/f02mqtt_<uid>/<object_id>/config`.
    pub fn is_own_config(&self, uid: &str, topic: &str) -> bool {
        let Some(rest) = topic
            .strip_prefix(&self.discovery)
            .and_then(|r| r.strip_prefix('/'))
        else {
            return false;
        };
        let parts: Vec<&str> = rest.split('/').collect();
        parts.len() == 4 && parts[1] == Self::node_id(uid) && parts[3] == "config"
    }
}

/// What an inbound command topic asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Inbound {
    Press(String),
    HoldSet(String, bool),
    HoldFor(String, Duration),
    Rescan,
    Stop,
}

/// Parses a message on one of this Flipper's command topics.
pub fn parse_inbound(topics: &Topics, uid: &str, topic: &str, payload: &[u8]) -> Option<Inbound> {
    if topic == topics.rescan(uid) {
        return Some(Inbound::Rescan);
    }
    if topic == topics.stop(uid) {
        return Some(Inbound::Stop);
    }
    let prefix = format!("{}/cmd/", topics.device(uid));
    let rest = topic.strip_prefix(&prefix)?;
    let (id, action) = rest.split_once('/')?;
    let payload = String::from_utf8_lossy(payload);
    let payload = payload.trim();
    match action {
        "press" => Some(Inbound::Press(id.to_string())),
        "hold/set" => match payload.to_ascii_uppercase().as_str() {
            "ON" | "PRESS" | "1" | "TRUE" => Some(Inbound::HoldSet(id.to_string(), true)),
            "OFF" | "RELEASE" | "0" | "FALSE" => Some(Inbound::HoldSet(id.to_string(), false)),
            _ => {
                warn!("ignoring {topic}: expected ON or OFF, got {payload:?}");
                None
            }
        },
        "hold_for" => match payload.parse::<u64>() {
            Ok(ms) if ms > 0 => Some(Inbound::HoldFor(id.to_string(), Duration::from_millis(ms))),
            _ => {
                warn!("ignoring {topic}: expected a number of milliseconds, got {payload:?}");
                None
            }
        },
        _ => None,
    }
}

/// Discovery payloads for one Flipper, kept separate from the bridge so their shape can be tested.
pub struct DiscoveryBuilder<'a> {
    pub topics: &'a Topics,
    pub info: &'a DeviceInfo,
}

impl DiscoveryBuilder<'_> {
    fn uid(&self) -> &str {
        &self.info.uid
    }

    fn device(&self) -> Value {
        let mut device = json!({
            "identifiers": [Topics::node_id(self.uid())],
            "name": format!("Flipper {}", self.info.name),
            "manufacturer": "Flipper Devices",
            "model": "Flipper Zero",
            "serial_number": self.uid(),
        });
        if let Some(fw) = &self.info.firmware {
            device["sw_version"] = json!(fw);
        }
        if let Some(hw) = &self.info.hardware {
            device["hw_version"] = json!(hw);
        }
        device
    }

    /// The device of one folder of files, linked to the Flipper that transmits for it.
    fn group_device(&self, group: &DeviceGroup) -> Value {
        json!({
            "identifiers": [format!("{}_dir_{}", Topics::node_id(self.uid()), group.id)],
            "name": group.name,
            "manufacturer": "f02mqtt",
            "model": "Sub-GHz remote",
            "via_device": Topics::node_id(self.uid()),
        })
    }

    fn base(&self, object_id: &str, name: &str, device: Value) -> Value {
        json!({
            "unique_id": format!("{}_{object_id}", Topics::node_id(self.uid())),
            "name": name,
            "device": device,
            "origin": {
                "name": "f02mqtt",
                "sw_version": env!("CARGO_PKG_VERSION"),
                "support_url": "https://github.com/gordlea/f02mqtt",
            },
            "availability_mode": "all",
            "availability": [
                {"topic": self.topics.bridge_status()},
                {"topic": self.topics.availability(self.uid())},
            ],
        })
    }

    /// `(topic, payload)` for each entity of a command.
    pub fn command(&self, cmd: &Command) -> Vec<(String, Value)> {
        let uid = self.uid();
        let cmd_topic = self.topics.cmd(uid, &cmd.id);
        let device = match &cmd.device {
            Some(group) => self.group_device(group),
            None => self.device(),
        };
        let mut press = self.base(&format!("{}_press", cmd.id), &cmd.name, device.clone());
        press["command_topic"] = json!(format!("{cmd_topic}/press"));
        press["payload_press"] = json!("PRESS");
        press["icon"] = json!("mdi:remote");

        let mut hold = self.base(
            &format!("{}_hold", cmd.id),
            &format!("{} hold", cmd.name),
            device,
        );
        hold["command_topic"] = json!(format!("{cmd_topic}/hold/set"));
        hold["state_topic"] = json!(format!("{cmd_topic}/hold/state"));
        hold["payload_on"] = json!(ON);
        hold["payload_off"] = json!(OFF);
        hold["icon"] = json!("mdi:gesture-tap-hold");

        vec![
            (
                self.topics
                    .config("button", uid, &format!("{}_press", cmd.id)),
                press,
            ),
            (
                self.topics
                    .config("switch", uid, &format!("{}_hold", cmd.id)),
                hold,
            ),
        ]
    }

    /// `(topic, payload)` for the Flipper's own entities.
    pub fn device_entities(&self) -> Vec<(String, Value)> {
        let uid = self.uid();
        let topics = self.topics;

        let mut battery = self.base("battery", "Battery", self.device());
        battery["state_topic"] = json!(topics.power(uid));
        battery["value_template"] = json!("{{ value_json.charge_level | default(None) }}");
        battery["json_attributes_topic"] = json!(topics.power(uid));
        battery["device_class"] = json!("battery");
        battery["unit_of_measurement"] = json!("%");
        battery["state_class"] = json!("measurement");
        battery["entity_category"] = json!("diagnostic");

        let mut charging = self.base("charging", "Charging", self.device());
        charging["state_topic"] = json!(topics.power(uid));
        charging["value_template"] = json!(
            "{{ 'ON' if (value_json.charge_state | default('') | lower) == 'charging' else 'OFF' }}"
        );
        charging["device_class"] = json!("battery_charging");
        charging["entity_category"] = json!("diagnostic");

        // Reports the USB link itself, so it must stay available while the Flipper is not.
        let mut connected = self.base("connected", "Connected", self.device());
        connected["availability"] = json!([{"topic": topics.bridge_status()}]);
        connected
            .as_object_mut()
            .unwrap()
            .remove("availability_mode");
        connected["state_topic"] = json!(topics.availability(uid));
        connected["payload_on"] = json!(ONLINE);
        connected["payload_off"] = json!(OFFLINE);
        connected["device_class"] = json!("connectivity");
        connected["entity_category"] = json!("diagnostic");

        let mut transmitting = self.base("transmitting", "Transmitting", self.device());
        transmitting["state_topic"] = json!(topics.transmitting(uid));
        transmitting["icon"] = json!("mdi:radio-tower");

        let mut stop = self.base("stop", "Stop transmitting", self.device());
        stop["command_topic"] = json!(topics.stop(uid));
        stop["icon"] = json!("mdi:stop-circle-outline");

        let mut rescan = self.base("rescan", "Rescan files", self.device());
        rescan["command_topic"] = json!(topics.rescan(uid));
        rescan["icon"] = json!("mdi:folder-refresh-outline");
        rescan["entity_category"] = json!("config");

        vec![
            (topics.config("sensor", uid, "battery"), battery),
            (topics.config("binary_sensor", uid, "charging"), charging),
            (topics.config("binary_sensor", uid, "connected"), connected),
            (topics.config("sensor", uid, "transmitting"), transmitting),
            (topics.config("button", uid, "stop"), stop),
            (topics.config("button", uid, "rescan"), rescan),
        ]
    }
}

pub struct Bridge {
    pub topics: Topics,
    pub mqtt: mpsc::Sender<MQTTAction>,
    pub events: mpsc::Receiver<MqttEvent>,
    pub status: watch::Receiver<FlipperStatus>,
    pub commands: watch::Receiver<Option<Arc<Vec<Command>>>>,
    pub tx_state: watch::Receiver<TxState>,
    pub tx: mpsc::Sender<TxRequest>,
    pub rescan: mpsc::Sender<()>,
}

/// Mutable bookkeeping of the bridge loop.
#[derive(Default)]
struct BridgeState {
    mqtt_connected: bool,
    /// The uid whose command topics we subscribed to.
    subscribed_uid: Option<String>,
    /// Discovery configs of the Flipper's own entities, published this run.
    device_configs: HashSet<String>,
    /// Discovery configs of the current commands, and their ids.
    command_configs: HashSet<String>,
    command_ids: HashSet<String>,
    /// Retained discovery configs the broker replayed to us.
    in_broker: HashSet<String>,
    cleanup_at: Option<Instant>,
    /// Commands whose hold switch we last reported ON.
    hold_on: HashSet<String>,
}

impl Bridge {
    pub async fn run(mut self) {
        let mut st = BridgeState::default();
        loop {
            let cleanup_at = st.cleanup_at;
            tokio::select! {
                ev = self.events.recv() => match ev {
                    Some(MqttEvent::Connected) => self.on_mqtt_connected(&mut st).await,
                    Some(MqttEvent::Message(msg)) => self.on_message(&mut st, msg).await,
                    None => return,
                },
                Ok(()) = self.status.changed() => self.on_status(&mut st).await,
                Ok(()) = self.commands.changed() => self.on_commands(&mut st).await,
                Ok(()) = self.tx_state.changed() => self.publish_tx_state(&mut st).await,
                _ = sleep_until(cleanup_at.unwrap_or_else(Instant::now)), if cleanup_at.is_some() => {
                    st.cleanup_at = None;
                    self.cleanup(&mut st).await;
                }
            }
        }
    }

    fn info(&self) -> Option<DeviceInfo> {
        self.status.borrow().info.clone()
    }

    fn current_commands(&self) -> Option<Arc<Vec<Command>>> {
        self.commands.borrow().clone()
    }

    async fn publish(&self, topic: String, retain: bool, payload: impl Into<Bytes>) {
        let _ = self
            .mqtt
            .send(MQTTAction::Publish {
                topic,
                qos: QoS::AtLeastOnce,
                retain,
                payload: payload.into(),
                props: None,
            })
            .await;
    }

    async fn subscribe(&self, topic: String) {
        let _ = self
            .mqtt
            .send(MQTTAction::Subscribe {
                topic,
                qos: QoS::AtLeastOnce,
                props: None,
            })
            .await;
    }

    async fn on_mqtt_connected(&mut self, st: &mut BridgeState) {
        info!("connected to the mqtt broker");
        st.mqtt_connected = true;
        st.subscribed_uid = None;
        st.in_broker.clear();
        self.publish(self.topics.bridge_status(), true, ONLINE)
            .await;
        self.subscribe(self.topics.ha_status()).await;
        self.publish_everything(st).await;
    }

    async fn on_status(&mut self, st: &mut BridgeState) {
        if !st.mqtt_connected {
            return;
        }
        let needs_full = self
            .info()
            .is_some_and(|i| st.subscribed_uid.as_deref() != Some(i.uid.as_str()));
        if needs_full {
            self.publish_everything(st).await;
        } else {
            self.publish_device_state().await;
        }
    }

    async fn on_commands(&mut self, st: &mut BridgeState) {
        if st.mqtt_connected {
            self.publish_commands(st).await;
            st.cleanup_at = Some(Instant::now() + CLEANUP_DELAY);
        }
    }

    /// Subscriptions, every discovery config and every state, for a new broker connection,
    /// a new Flipper, or a restarted Home Assistant.
    async fn publish_everything(&mut self, st: &mut BridgeState) {
        let Some(info) = self.info() else { return };
        if st.subscribed_uid.as_deref() != Some(info.uid.as_str()) {
            st.in_broker.clear();
            self.subscribe(format!("{}/cmd/+/press", self.topics.device(&info.uid)))
                .await;
            self.subscribe(format!("{}/cmd/+/hold/set", self.topics.device(&info.uid)))
                .await;
            self.subscribe(format!("{}/cmd/+/hold_for", self.topics.device(&info.uid)))
                .await;
            self.subscribe(self.topics.rescan(&info.uid)).await;
            self.subscribe(self.topics.stop(&info.uid)).await;
            self.subscribe(self.topics.config_wildcard(&info.uid)).await;
            st.subscribed_uid = Some(info.uid.clone());
        }
        let builder = DiscoveryBuilder {
            topics: &self.topics,
            info: &info,
        };
        for (topic, payload) in builder.device_entities() {
            st.device_configs.insert(topic.clone());
            self.publish(topic, true, payload.to_string()).await;
        }
        self.publish_device_state().await;
        st.hold_on.clear();
        self.publish_commands(st).await;
        self.publish_tx_state(st).await;
        if self.current_commands().is_some() {
            st.cleanup_at = Some(Instant::now() + CLEANUP_DELAY);
        }
    }

    async fn publish_device_state(&self) {
        let status = self.status.borrow().clone();
        let Some(info) = &status.info else { return };
        let availability = if status.connected { ONLINE } else { OFFLINE };
        self.publish(self.topics.availability(&info.uid), true, availability)
            .await;
        if !status.power.is_empty() {
            let power = serde_json::to_string(&status.power).unwrap_or_default();
            self.publish(self.topics.power(&info.uid), true, power)
                .await;
        }
    }

    async fn publish_commands(&self, st: &mut BridgeState) {
        let (Some(info), Some(commands)) = (self.info(), self.current_commands()) else {
            return;
        };
        let builder = DiscoveryBuilder {
            topics: &self.topics,
            info: &info,
        };
        let mut configs = HashSet::new();
        for cmd in commands.iter() {
            for (topic, payload) in builder.command(cmd) {
                configs.insert(topic.clone());
                self.publish(topic, true, payload.to_string()).await;
            }
            if !st.hold_on.contains(&cmd.id) {
                self.publish(
                    format!("{}/hold/state", self.topics.cmd(&info.uid, &cmd.id)),
                    true,
                    OFF,
                )
                .await;
            }
        }
        // Files that disappeared since the last scan: remove their entities and states.
        for topic in st.command_configs.difference(&configs) {
            info!("removing discovery config {topic}");
            self.publish(topic.clone(), true, Bytes::new()).await;
        }
        let ids: HashSet<String> = commands.iter().map(|c| c.id.clone()).collect();
        for id in st.command_ids.difference(&ids) {
            self.publish(
                format!("{}/hold/state", self.topics.cmd(&info.uid, id)),
                true,
                Bytes::new(),
            )
            .await;
        }
        st.command_configs = configs;
        st.command_ids = ids;
        debug!("published discovery for {} commands", commands.len());
    }

    async fn publish_tx_state(&self, st: &mut BridgeState) {
        let Some(info) = self.info() else { return };
        let state = self.tx_state.borrow().clone();
        let on_air = state
            .active
            .as_ref()
            .map(|a| a.name.as_str())
            .unwrap_or("idle");
        self.publish(
            self.topics.transmitting(&info.uid),
            true,
            on_air.to_string(),
        )
        .await;

        let now_on: HashSet<String> = state
            .active
            .iter()
            .filter(|a| a.mode == TxMode::Hold)
            .map(|a| a.id.clone())
            .collect();
        for id in st.hold_on.difference(&now_on) {
            self.publish(
                format!("{}/hold/state", self.topics.cmd(&info.uid, id)),
                true,
                OFF,
            )
            .await;
        }
        for id in now_on.difference(&st.hold_on) {
            self.publish(
                format!("{}/hold/state", self.topics.cmd(&info.uid, id)),
                true,
                ON,
            )
            .await;
        }
        st.hold_on = now_on;
    }

    /// Deletes retained discovery configs of ours that are not part of this run any more,
    /// i.e. files that were removed or filtered out.
    async fn cleanup(&self, st: &mut BridgeState) {
        if self.current_commands().is_none() {
            return; // without a scan every command config would look stale
        }
        let stale: Vec<String> = st
            .in_broker
            .iter()
            .filter(|t| !st.device_configs.contains(*t) && !st.command_configs.contains(*t))
            .cloned()
            .collect();
        for topic in stale {
            info!("removing stale discovery config {topic}");
            self.publish(topic.clone(), true, Bytes::new()).await;
            st.in_broker.remove(&topic);
        }
    }

    async fn on_message(&mut self, st: &mut BridgeState, msg: MQTTInbound) {
        if msg.topic == self.topics.ha_status() {
            if msg.payload.as_ref() == ONLINE.as_bytes() {
                info!("home assistant came online, republishing discovery");
                self.publish_everything(st).await;
            }
            return;
        }
        let Some(uid) = st.subscribed_uid.clone() else {
            return;
        };
        if self.topics.is_own_config(&uid, &msg.topic) {
            // Only replays of retained messages count; our own publishes echo back unretained.
            if msg.payload.is_empty() {
                st.in_broker.remove(&msg.topic);
            } else if msg.retain {
                st.in_broker.insert(msg.topic);
            }
            return;
        }
        let Some(inbound) = parse_inbound(&self.topics, &uid, &msg.topic, &msg.payload) else {
            return;
        };
        debug!("mqtt command: {inbound:?}");
        let find = |id: &str| -> Option<Command> {
            let found = self
                .current_commands()
                .and_then(|c| c.iter().find(|c| c.id == id).cloned());
            if found.is_none() {
                warn!("no sub-ghz file with id {id}");
            }
            found
        };
        let req = match inbound {
            Inbound::Press(id) => find(&id).map(|cmd| TxRequest::Tap { cmd }),
            Inbound::HoldSet(id, true) => {
                find(&id).map(|cmd| TxRequest::Hold { cmd, lease: false })
            }
            Inbound::HoldSet(id, false) => Some(TxRequest::Release { id }),
            Inbound::HoldFor(id, duration) => {
                find(&id).map(|cmd| TxRequest::HoldFor { cmd, duration })
            }
            Inbound::Stop => Some(TxRequest::StopAll),
            Inbound::Rescan => {
                let _ = self.rescan.try_send(());
                None
            }
        };
        if let Some(req) = req {
            let _ = self.tx.send(req).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::SignalInfo;

    fn topics() -> Topics {
        Topics {
            base: "f02mqtt".into(),
            discovery: "homeassistant".into(),
        }
    }

    fn info() -> DeviceInfo {
        DeviceInfo {
            uid: "abc123".into(),
            name: "Gordo".into(),
            firmware: Some("1.3.4".into()),
            hardware: None,
        }
    }

    fn cmd() -> Command {
        Command {
            id: "fan_spd_1".into(),
            name: "Fan spd 1".into(),
            path: "/ext/subghz/Fan_spd_1.sub".into(),
            rel_path: "Fan_spd_1.sub".into(),
            signal: SignalInfo::default(),
            device: None,
        }
    }

    #[test]
    fn folder_commands_get_their_own_device() {
        let t = topics();
        let i = info();
        let b = DiscoveryBuilder {
            topics: &t,
            info: &i,
        };
        let mut c = cmd();
        c.id = "fans_off".into();
        c.rel_path = "fans/Off.sub".into();
        c.device = Some(DeviceGroup {
            id: "fans".into(),
            name: "Fans".into(),
            rel_dir: "fans".into(),
        });
        let entities = b.command(&c);
        for (topic, payload) in &entities {
            assert!(t.is_own_config("abc123", topic), "{topic}");
            assert_eq!(
                payload["device"]["identifiers"][0],
                "f02mqtt_abc123_dir_fans"
            );
            assert_eq!(payload["device"]["name"], "Fans");
            assert_eq!(payload["device"]["via_device"], "f02mqtt_abc123");
            assert_eq!(payload["availability_mode"], "all");
            assert_eq!(payload["availability"].as_array().unwrap().len(), 2);
        }
        assert_eq!(entities[0].1["unique_id"], "f02mqtt_abc123_fans_off_press");
        assert_eq!(
            entities[0].1["command_topic"],
            "f02mqtt/abc123/cmd/fans_off/press"
        );
    }

    #[test]
    fn command_entities() {
        let t = topics();
        let i = info();
        let b = DiscoveryBuilder {
            topics: &t,
            info: &i,
        };
        let entities = b.command(&cmd());
        let (topic, press) = &entities[0];
        assert_eq!(
            topic,
            "homeassistant/button/f02mqtt_abc123/fan_spd_1_press/config"
        );
        assert_eq!(press["unique_id"], "f02mqtt_abc123_fan_spd_1_press");
        assert_eq!(press["command_topic"], "f02mqtt/abc123/cmd/fan_spd_1/press");
        assert_eq!(press["device"]["identifiers"][0], "f02mqtt_abc123");
        assert_eq!(press["device"]["name"], "Flipper Gordo");
        assert_eq!(
            press["availability"][1]["topic"],
            "f02mqtt/abc123/availability"
        );

        let (topic, hold) = &entities[1];
        assert_eq!(
            topic,
            "homeassistant/switch/f02mqtt_abc123/fan_spd_1_hold/config"
        );
        assert_eq!(
            hold["command_topic"],
            "f02mqtt/abc123/cmd/fan_spd_1/hold/set"
        );
        assert_eq!(
            hold["state_topic"],
            "f02mqtt/abc123/cmd/fan_spd_1/hold/state"
        );
        assert_eq!(hold["name"], "Fan spd 1 hold");
    }

    #[test]
    fn device_entities_are_unique_and_own() {
        let t = topics();
        let i = info();
        let b = DiscoveryBuilder {
            topics: &t,
            info: &i,
        };
        let entities = b.device_entities();
        let ids: HashSet<_> = entities
            .iter()
            .map(|(_, p)| p["unique_id"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(ids.len(), entities.len());
        for (topic, _) in &entities {
            assert!(t.is_own_config("abc123", topic), "{topic}");
        }
        let connected = &entities
            .iter()
            .find(|(t, _)| t.contains("/connected/"))
            .unwrap()
            .1;
        assert_eq!(connected["availability"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn own_config_matching() {
        let t = topics();
        assert!(t.is_own_config(
            "abc123",
            "homeassistant/button/f02mqtt_abc123/x_press/config"
        ));
        assert!(!t.is_own_config(
            "abc123",
            "homeassistant/button/f02mqtt_other/x_press/config"
        ));
        assert!(!t.is_own_config("abc123", "homeassistant/button/f02mqtt_abc123/config"));
        assert!(!t.is_own_config("abc123", "other/button/f02mqtt_abc123/x/config"));
    }

    #[test]
    fn inbound_parsing() {
        let t = topics();
        let p = |topic: &str, payload: &str| parse_inbound(&t, "abc123", topic, payload.as_bytes());
        assert_eq!(
            p("f02mqtt/abc123/cmd/fan/press", "PRESS"),
            Some(Inbound::Press("fan".into()))
        );
        assert_eq!(
            p("f02mqtt/abc123/cmd/fan/hold/set", "ON"),
            Some(Inbound::HoldSet("fan".into(), true))
        );
        assert_eq!(
            p("f02mqtt/abc123/cmd/fan/hold/set", "off"),
            Some(Inbound::HoldSet("fan".into(), false))
        );
        assert_eq!(p("f02mqtt/abc123/cmd/fan/hold/set", "maybe"), None);
        assert_eq!(
            p("f02mqtt/abc123/cmd/fan/hold_for", " 3000 "),
            Some(Inbound::HoldFor("fan".into(), Duration::from_millis(3000)))
        );
        assert_eq!(p("f02mqtt/abc123/cmd/fan/hold_for", "soon"), None);
        assert_eq!(p("f02mqtt/abc123/cmd/fan/hold_for", "0"), None);
        assert_eq!(p("f02mqtt/abc123/rescan", ""), Some(Inbound::Rescan));
        assert_eq!(p("f02mqtt/abc123/stop", ""), Some(Inbound::Stop));
        assert_eq!(p("f02mqtt/other/cmd/fan/press", ""), None);
        assert_eq!(p("f02mqtt/abc123/cmd/fan/hold/state", "ON"), None);
    }
}
