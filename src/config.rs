use std::{net::IpAddr, process, time::Duration};

use log::{debug, error, info, warn};
use serde::Serialize;
use twelf::{Layer, config};
use url::Url;

struct ConfigDefaults {}
impl ConfigDefaults {
    pub fn mqtt_url_default() -> String {
        "mqtt://localhost:1883".to_string()
    }
    pub fn mqtt_discovery_topic_default() -> String {
        "homeassistant".to_string()
    }
    pub fn mqtt_base_topic_default() -> String {
        "f02mqtt".to_string()
    }
    pub fn mqtt_clientid_default() -> String {
        "f02mqtt".to_string()
    }
    pub fn none_default() -> Option<String> {
        None
    }
    pub fn subghz_path_default() -> String {
        "/ext/subghz".to_string()
    }
    pub fn subghz_app_name_default() -> String {
        "Sub-GHz".to_string()
    }
    pub fn exclude_default() -> Option<String> {
        Some("assets/**".to_string())
    }
    pub fn tap_duration_ms_default() -> u64 {
        500
    }
    pub fn max_hold_seconds_default() -> u64 {
        30
    }
    pub fn retrigger_ms_default() -> u64 {
        2000
    }
    /// Short on purpose: firmware 1.5.1 crashes if the USB cable is pulled while the app is open
    /// (see the `transmitter` module doc), so it should not stay open long after a send.
    pub fn app_idle_close_seconds_default() -> u64 {
        5
    }
    pub fn rescan_interval_minutes_default() -> u64 {
        0
    }
    pub fn memory_log_minutes_default() -> u64 {
        0
    }
    pub fn web_port_default() -> u16 {
        8099
    }
    pub fn web_allow_default() -> String {
        "127.0.0.1,::1".to_string()
    }
}

#[config]
#[derive(Debug, Clone, Default)]
pub struct F02MqttConfigEnv {
    /// `F02MQTT_SERIAL_PORT`: the Flipper's serial device. Auto-detected when unset.
    #[serde(default = "ConfigDefaults::none_default")]
    pub serial_port: Option<String>,
    /// `F02MQTT_SUBGHZ_PATH`: the folder on the Flipper scanned for .sub files.
    #[serde(default = "ConfigDefaults::subghz_path_default")]
    pub subghz_path: String,
    /// `F02MQTT_SUBGHZ_APP_NAME`: the loader name of the Sub-GHz app.
    #[serde(default = "ConfigDefaults::subghz_app_name_default")]
    pub subghz_app_name: String,
    /// `F02MQTT_INCLUDE`: comma separated globs, relative to the subghz path. Empty means all.
    #[serde(default = "ConfigDefaults::none_default")]
    pub include: Option<String>,
    /// `F02MQTT_EXCLUDE`: comma separated globs, relative to the subghz path.
    #[serde(default = "ConfigDefaults::exclude_default")]
    pub exclude: Option<String>,
    /// `F02MQTT_TAP_DURATION_MS`: how long a tap transmits a protocol (non-RAW) file.
    #[serde(default = "ConfigDefaults::tap_duration_ms_default")]
    pub tap_duration_ms: u64,
    /// `F02MQTT_MAX_HOLD_SECONDS`: safety limit, every transmission stops after this long.
    #[serde(default = "ConfigDefaults::max_hold_seconds_default")]
    pub max_hold_seconds: u64,
    /// `F02MQTT_RETRIGGER_MS`: how often a held protocol (non-RAW) file is restarted.
    #[serde(default = "ConfigDefaults::retrigger_ms_default")]
    pub retrigger_ms: u64,
    /// `F02MQTT_APP_IDLE_CLOSE_SECONDS`: close the Sub-GHz app on the Flipper after this long
    /// without transmitting. 0 keeps it open.
    #[serde(default = "ConfigDefaults::app_idle_close_seconds_default")]
    pub app_idle_close_seconds: u64,
    /// `F02MQTT_RESCAN_INTERVAL_MINUTES`: rescan the SD card periodically. 0 disables.
    #[serde(default = "ConfigDefaults::rescan_interval_minutes_default")]
    pub rescan_interval_minutes: u64,
    /// `F02MQTT_MEMORY_LOG_MINUTES`: log this process's memory use this often. 0 disables.
    #[serde(default = "ConfigDefaults::memory_log_minutes_default")]
    pub memory_log_minutes: u64,
    /// `F02MQTT_WEB_PORT`: port of the web remote (the add-on's ingress panel). 0 disables it.
    #[serde(default = "ConfigDefaults::web_port_default")]
    pub web_port: u16,
    /// `F02MQTT_WEB_ALLOW`: comma separated client IPs allowed to use the web remote,
    /// or `*` for everyone. Defaults to localhost only.
    #[serde(default = "ConfigDefaults::web_allow_default")]
    pub web_allow: String,

    /// `F02MQTT_MQTT_URL`
    #[serde(default = "ConfigDefaults::mqtt_url_default")]
    pub mqtt_url: String,
    /// `F02MQTT_MQTT_TLS_CA_FILE`
    #[serde(default = "ConfigDefaults::none_default")]
    pub mqtt_tls_ca_file: Option<String>,
    /// `F02MQTT_MQTT_DISCOVERY_TOPIC`
    #[serde(default = "ConfigDefaults::mqtt_discovery_topic_default")]
    pub mqtt_discovery_topic: String,
    /// `F02MQTT_MQTT_BASE_TOPIC`
    #[serde(default = "ConfigDefaults::mqtt_base_topic_default")]
    pub mqtt_base_topic: String,
    /// `F02MQTT_MQTT_USERNAME`
    #[serde(default = "ConfigDefaults::none_default")]
    pub mqtt_username: Option<String>,
    /// `F02MQTT_MQTT_PASSWORD`
    #[serde(default = "ConfigDefaults::none_default")]
    pub mqtt_password: Option<String>,
    /// `F02MQTT_MQTT_CLIENTID`
    #[serde(default = "ConfigDefaults::mqtt_clientid_default")]
    pub mqtt_clientid: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct MqttCredentials {
    pub username: String,
    #[serde(skip_serializing)]
    pub password: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct F02MqttConfig {
    pub serial_port: Option<String>,
    pub subghz_path: String,
    pub subghz_app_name: String,
    pub include: Vec<String>,
    pub exclude: Vec<String>,
    pub tap_duration: Duration,
    pub max_hold: Duration,
    pub retrigger: Duration,
    /// `None` keeps the Sub-GHz app open.
    pub app_idle_close: Option<Duration>,
    pub rescan_interval: Option<Duration>,
    /// `None` disables memory logging.
    pub memory_log_interval: Option<Duration>,
    /// `None` disables the web remote.
    pub web_port: Option<u16>,
    /// `None` allows every client.
    pub web_allow: Option<Vec<IpAddr>>,
    pub mqtt_host: String,
    pub mqtt_port: u16,
    pub mqtt_use_tls: bool,
    /// Path to a PEM file with extra CA certificate(s) to trust for the mqtt broker.
    pub mqtt_tls_ca_file: Option<String>,
    pub mqtt_discovery_topic: String,
    pub mqtt_base_topic: String,
    pub mqtt_credentials: Option<MqttCredentials>,
    pub mqtt_clientid: String,
}

/// Splits a comma separated option into trimmed, non-empty parts.
pub fn split_list(value: Option<&str>) -> Vec<String> {
    value
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

pub fn load_cfg_from_env() -> F02MqttConfig {
    debug!("loading config from env");
    let cfg = match F02MqttConfigEnv::with_layers(&[Layer::Env(Some("F02MQTT_".to_string()))]) {
        Ok(cfg) => cfg,
        Err(e) => {
            error!("invalid configuration: {e}");
            process::exit(1);
        }
    };
    let mut cfg_load_error = false;

    if cfg.mqtt_username.is_none() {
        info!("missing or empty env var F02MQTT_MQTT_USERNAME, mqtt will operate in anonymous mode")
    }

    let mqtt_endpoint = match Url::parse(&cfg.mqtt_url) {
        Ok(url) => match parse_mqtt_url(&url) {
            Ok(endpoint) => Some(endpoint),
            Err(err) => {
                error!("Invalid mqtt url {}: {}", cfg.mqtt_url, err);
                cfg_load_error = true;
                None
            }
        },
        Err(err) => {
            error!("Error parsing mqtt url {}: {}", cfg.mqtt_url, err);
            cfg_load_error = true;
            None
        }
    };

    let web_allow = match parse_web_allow(&cfg.web_allow) {
        Ok(allow) => allow,
        Err(e) => {
            error!("Invalid F02MQTT_WEB_ALLOW: {e}");
            cfg_load_error = true;
            None
        }
    };

    if !cfg.subghz_path.starts_with('/') {
        error!(
            "F02MQTT_SUBGHZ_PATH must be an absolute Flipper path such as /ext/subghz, got {}",
            cfg.subghz_path
        );
        cfg_load_error = true;
    }

    let include = split_list(cfg.include.as_deref());
    let exclude = split_list(cfg.exclude.as_deref());
    if let Err(e) = crate::discovery::FileFilter::new(&include, &exclude) {
        error!("invalid include/exclude pattern: {e:#}");
        cfg_load_error = true;
    }

    if cfg_load_error {
        process::exit(1);
    }
    let mqtt_endpoint = mqtt_endpoint.unwrap();

    if cfg.mqtt_tls_ca_file.is_some() && !mqtt_endpoint.use_tls {
        warn!(
            "F02MQTT_MQTT_TLS_CA_FILE is set but the mqtt url {} does not use tls, the ca file will be ignored",
            cfg.mqtt_url
        );
    }

    let max_hold_seconds = if cfg.max_hold_seconds == 0 {
        warn!("F02MQTT_MAX_HOLD_SECONDS must be at least 1, using 1");
        1
    } else {
        cfg.max_hold_seconds
    };
    let retrigger_ms = if cfg.retrigger_ms < 200 {
        warn!("F02MQTT_RETRIGGER_MS must be at least 200, using 200");
        200
    } else {
        cfg.retrigger_ms
    };

    F02MqttConfig {
        serial_port: cfg.serial_port.filter(|s| !s.trim().is_empty()),
        subghz_path: cfg.subghz_path.trim_end_matches('/').to_string(),
        subghz_app_name: cfg.subghz_app_name,
        include,
        exclude,
        tap_duration: Duration::from_millis(cfg.tap_duration_ms),
        max_hold: Duration::from_secs(max_hold_seconds),
        retrigger: Duration::from_millis(retrigger_ms),
        app_idle_close: (cfg.app_idle_close_seconds > 0)
            .then(|| Duration::from_secs(cfg.app_idle_close_seconds)),
        rescan_interval: (cfg.rescan_interval_minutes > 0)
            .then(|| Duration::from_secs(cfg.rescan_interval_minutes * 60)),
        memory_log_interval: (cfg.memory_log_minutes > 0)
            .then(|| Duration::from_secs(cfg.memory_log_minutes * 60)),
        web_port: (cfg.web_port > 0).then_some(cfg.web_port),
        web_allow,
        mqtt_host: mqtt_endpoint.host,
        mqtt_port: mqtt_endpoint.port,
        mqtt_use_tls: mqtt_endpoint.use_tls,
        mqtt_tls_ca_file: cfg.mqtt_tls_ca_file,
        mqtt_base_topic: cfg.mqtt_base_topic.trim_end_matches('/').to_string(),
        mqtt_discovery_topic: cfg.mqtt_discovery_topic.trim_end_matches('/').to_string(),
        mqtt_credentials: cfg.mqtt_username.map(|username| MqttCredentials {
            username,
            password: cfg.mqtt_password.unwrap_or_default(),
        }),
        mqtt_clientid: cfg.mqtt_clientid,
    }
}

fn parse_ip_list(value: &str) -> Result<Vec<IpAddr>, String> {
    split_list(Some(value))
        .iter()
        .map(|s| s.parse::<IpAddr>().map_err(|e| format!("{s}: {e}")))
        .collect()
}

/// `*` allows everyone (`None`). Anything else must be a non-empty list of IPs,
/// so an empty value can't silently open or close the remote.
fn parse_web_allow(value: &str) -> Result<Option<Vec<IpAddr>>, String> {
    if value.trim() == "*" {
        return Ok(None);
    }
    let ips = parse_ip_list(value)?;
    if ips.is_empty() {
        return Err("empty; list client IPs, or use * to allow everyone".to_string());
    }
    Ok(Some(ips))
}

/// The broker connection details derived from `F02MQTT_MQTT_URL`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MqttEndpoint {
    /// Hostname or IP literal, without brackets for IPv6 so it can be handed
    /// straight to rumqttc / rustls as a server name.
    pub host: String,
    pub port: u16,
    pub use_tls: bool,
}

/// Derives host, port and TLS mode from an mqtt broker url.
///
/// Accepted schemes are `mqtt`/`tcp` (plaintext, default port 1883) and
/// `mqtts`/`ssl`/`tls` (TLS, default port 8883). Anything else is an error so a
/// typo can never silently downgrade a connection the user meant to be encrypted.
pub fn parse_mqtt_url(url: &Url) -> Result<MqttEndpoint, String> {
    let use_tls = match url.scheme() {
        "mqtts" | "ssl" | "tls" => true,
        "mqtt" | "tcp" => false,
        other => {
            return Err(format!(
                "unrecognized url scheme '{other}', use 'mqtt://' (plaintext) or 'mqtts://' (tls)"
            ));
        }
    };

    let host = match url.host() {
        Some(url::Host::Domain(domain)) => domain.to_string(),
        Some(url::Host::Ipv4(ip)) => ip.to_string(),
        Some(url::Host::Ipv6(ip)) => ip.to_string(),
        None => return Err("url has no host".to_string()),
    };

    let port = url.port().unwrap_or(if use_tls { 8883 } else { 1883 });

    Ok(MqttEndpoint {
        host,
        port,
        use_tls,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(s: &str) -> Result<MqttEndpoint, String> {
        parse_mqtt_url(&Url::parse(s).expect("test url must parse"))
    }

    fn endpoint(host: &str, port: u16, use_tls: bool) -> MqttEndpoint {
        MqttEndpoint {
            host: host.to_string(),
            port,
            use_tls,
        }
    }

    #[test]
    fn plaintext_scheme_defaults_to_1883() {
        assert_eq!(
            parse("mqtt://broker").unwrap(),
            endpoint("broker", 1883, false)
        );
        assert_eq!(
            parse("tcp://broker").unwrap(),
            endpoint("broker", 1883, false)
        );
    }

    #[test]
    fn tls_schemes_default_to_8883() {
        for scheme in ["mqtts", "ssl", "tls"] {
            assert_eq!(
                parse(&format!("{scheme}://broker")).unwrap(),
                endpoint("broker", 8883, true),
                "scheme {scheme}"
            );
        }
    }

    #[test]
    fn explicit_port_wins_over_default() {
        assert_eq!(
            parse("mqtt://broker:1884").unwrap(),
            endpoint("broker", 1884, false)
        );
        assert_eq!(
            parse("mqtts://broker:1883").unwrap(),
            endpoint("broker", 1883, true)
        );
    }

    #[test]
    fn ipv4_host_is_preserved() {
        assert_eq!(
            parse("mqtt://192.168.1.10").unwrap(),
            endpoint("192.168.1.10", 1883, false)
        );
    }

    #[test]
    fn ipv6_host_has_no_brackets() {
        assert_eq!(
            parse("mqtts://[fd00::10]:8883").unwrap(),
            endpoint("fd00::10", 8883, true)
        );
        assert_eq!(parse("mqtt://[::1]").unwrap(), endpoint("::1", 1883, false));
    }

    #[test]
    fn unknown_scheme_is_an_error() {
        for url in ["wss://broker:443", "http://broker", "mqttss://broker"] {
            let err = parse(url).unwrap_err();
            assert!(err.contains("unrecognized url scheme"), "{url}: {err}");
        }
    }

    #[test]
    fn missing_host_is_an_error() {
        assert_eq!(parse("mqtt:///").unwrap_err(), "url has no host");
    }

    #[test]
    fn split_list_trims_and_drops_empties() {
        assert_eq!(split_list(Some(" a , b,,c ")), vec!["a", "b", "c"]);
        assert!(split_list(Some("")).is_empty());
        assert!(split_list(None).is_empty());
    }

    #[test]
    fn ip_list_parses_v4_and_v6() {
        let ips = parse_ip_list("172.30.32.2, ::1").unwrap();
        assert_eq!(ips.len(), 2);
        assert!(parse_ip_list("not-an-ip").is_err());
    }

    #[test]
    fn web_allow_defaults_to_localhost() {
        let allow = parse_web_allow(&ConfigDefaults::web_allow_default()).unwrap();
        assert_eq!(
            allow,
            Some(vec!["127.0.0.1".parse().unwrap(), "::1".parse().unwrap()])
        );
    }

    #[test]
    fn web_allow_star_allows_everyone_and_empty_is_rejected() {
        assert_eq!(parse_web_allow(" * ").unwrap(), None);
        assert!(parse_web_allow("").is_err());
        assert!(parse_web_allow(" , ").is_err());
        assert!(parse_web_allow("10.0.0.1, *").is_err());
    }
}
