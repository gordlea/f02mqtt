use std::{process, sync::Arc, time::Duration};

use env_logger::{Builder, Env};
use log::{debug, error, info, trace, warn};
use rumqttc::v5::{
    AsyncClient, Event, Incoming, MqttOptions,
    mqttbytes::{QoS, v5::LastWill},
};
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::{mpsc, watch},
    time::sleep,
};

use f02mqtt::{
    bridge::{Bridge, MqttEvent, Topics},
    config::load_cfg_from_env,
    constants::OFFLINE,
    discovery::FileFilter,
    flipper::supervisor::{FlipperStatus, Supervisor},
    memstats,
    mqtt_action::{MQTTAction, MQTTInbound},
    tls,
    transmitter::{LiveSubGhz, Transmitter, TxConfig, TxRequest, TxState},
    web,
};

/// How long a hold from the web remote lasts without a heartbeat.
const WEB_LEASE: Duration = Duration::from_secs(1);
/// How long shutdown waits for the radio to be released and the Sub-GHz app closed. Each step
/// can take up to the RPC timeout; this keeps the whole shutdown inside Docker's 10 s stop timeout.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(6);

// One thread is plenty for a few messages a second, and a work-stealing runtime would start a
// worker per core. Nothing may block it: use `spawn_blocking` for anything slow.
#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut builder = Builder::from_env(Env::default().default_filter_or("f02mqtt=info"));
    builder.target(env_logger::Target::Stdout);
    builder.init();

    let cfg = Arc::new(load_cfg_from_env());
    debug!(
        "config loaded successfully: {}",
        serde_json::to_string_pretty(&*cfg).unwrap()
    );

    let topics = Topics {
        base: cfg.mqtt_base_topic.clone(),
        discovery: cfg.mqtt_discovery_topic.clone(),
    };

    // State shared between the tasks. Each has exactly one writer.
    let (client_tx, client_rx) = watch::channel(None); // supervisor
    let (status_tx, status_rx) = watch::channel(FlipperStatus::default()); // supervisor
    let (commands_tx, commands_rx) = watch::channel(None); // supervisor
    let (tx_state_tx, tx_state_rx) = watch::channel(TxState::default()); // transmitter
    let (tx_req_tx, tx_req_rx) = mpsc::channel::<TxRequest>(32);
    let (rescan_tx, rescan_rx) = mpsc::channel::<()>(1);
    let (mqtt_tx, mut mqtt_rx) = mpsc::channel::<MQTTAction>(64);
    let (event_tx, event_rx) = mpsc::channel::<MqttEvent>(256);

    // Only mqtts:// needs it, and it means loading the whole platform root store.
    let tls = if cfg.mqtt_use_tls {
        match tls::build_client_config(cfg.mqtt_tls_ca_file.as_deref()) {
            Ok(tls) => Some(tls),
            Err(e) => {
                error!("tls configuration error: {e:#}");
                process::exit(1);
            }
        }
    } else {
        None
    };

    let (mqtt_client, mut mqtt_eventloop) = {
        let scheme = if cfg.mqtt_use_tls { "mqtts" } else { "mqtt" };
        info!(
            "connecting to mqtt broker at {}://{}:{} with clientId {}",
            scheme, cfg.mqtt_host, cfg.mqtt_port, cfg.mqtt_clientid
        );
        let mut mqtt_options = MqttOptions::new(
            cfg.mqtt_clientid.clone(),
            cfg.mqtt_host.clone(),
            cfg.mqtt_port,
        );
        if let Some(tls) = &tls {
            mqtt_options.set_transport(tls::mqtt_transport(tls));
        }
        // rumqttc preallocates its outgoing-publish table from this limit (default u16::MAX).
        mqtt_options.set_outgoing_inflight_upper_limit(64);
        mqtt_options.set_keep_alive(Duration::from_secs(30));
        if let Some(c) = &cfg.mqtt_credentials {
            mqtt_options.set_credentials(c.username.clone(), c.password.clone());
        }
        mqtt_options.set_last_will(LastWill::new(
            topics.bridge_status(),
            OFFLINE,
            QoS::AtLeastOnce,
            true,
            None,
        ));
        AsyncClient::new(mqtt_options, 64)
    };

    // Flipper connection.
    let filter = FileFilter::new(&cfg.include, &cfg.exclude).expect("validated in config");
    tokio::spawn(
        Supervisor {
            cfg: cfg.clone(),
            filter,
            client: client_tx,
            status: status_tx,
            commands: commands_tx,
            rescan: rescan_rx,
        }
        .run(),
    );

    // The hold engine.
    let transmitter = Transmitter::new(
        LiveSubGhz {
            client: client_rx,
            app_name: cfg.subghz_app_name.clone(),
        },
        TxConfig {
            tap: cfg.tap_duration,
            max_hold: cfg.max_hold,
            retrigger: cfg.retrigger,
            idle_close: cfg.app_idle_close,
            lease: WEB_LEASE,
        },
        tx_req_rx,
        tx_state_tx,
    );
    let transmitter_task = tokio::spawn(transmitter.run());

    // MQTT side.
    tokio::spawn(
        Bridge {
            topics: topics.clone(),
            mqtt: mqtt_tx.clone(),
            events: event_rx,
            status: status_rx.clone(),
            commands: commands_rx.clone(),
            tx_state: tx_state_rx.clone(),
            tx: tx_req_tx.clone(),
            rescan: rescan_tx,
        }
        .run(),
    );

    // Web remote.
    if let Some(port) = cfg.web_port {
        let state = web::WebState {
            commands: commands_rx,
            tx_state: tx_state_rx,
            status: status_rx,
            tx: tx_req_tx.clone(),
            allow: cfg.web_allow.clone(),
        };
        tokio::spawn(async move {
            if let Err(e) = web::serve(port, state).await {
                error!("web remote failed: {e:#}");
            }
        });
    }

    if let Some(every) = cfg.memory_log_interval {
        tokio::spawn(memstats::log_every(every));
    }

    // Publishes go through one task so the producers never block on the client.
    let publisher = mqtt_client.clone();
    tokio::spawn(async move {
        while let Some(action) = mqtt_rx.recv().await {
            let result = match action {
                MQTTAction::Publish {
                    topic,
                    qos,
                    retain,
                    payload,
                    props,
                } => {
                    trace!(
                        "publishing to mqtt: topic={topic:?}, retain={retain:?}, payload={payload:?}"
                    );
                    match props {
                        Some(p) => {
                            publisher
                                .publish_with_properties(topic, qos, retain, payload, p)
                                .await
                        }
                        None => publisher.publish(topic, qos, retain, payload).await,
                    }
                }
                MQTTAction::Subscribe { topic, qos, props } => match props {
                    Some(p) => publisher.subscribe_with_properties(topic, qos, p).await,
                    None => publisher.subscribe(topic, qos).await,
                },
                MQTTAction::Unsubscribe { topic, props } => match props {
                    Some(p) => publisher.unsubscribe_with_properties(topic, p).await,
                    None => publisher.unsubscribe(topic).await,
                },
            };
            if let Err(e) = result {
                warn!("mqtt request failed: {e}");
            }
        }
    });

    // Stop the radio and say goodbye on shutdown (Home Assistant sends SIGTERM).
    let shutdown = {
        let tx = tx_req_tx.clone();
        let client = mqtt_client.clone();
        let status_topic = topics.bridge_status();
        async move {
            let mut term =
                signal(SignalKind::terminate()).expect("could not install the SIGTERM handler");
            tokio::select! {
                _ = term.recv() => {},
                _ = tokio::signal::ctrl_c() => {},
            }
            info!("shutting down");
            // Release the radio and close the Sub-GHz app before the serial port closes: the
            // Flipper crashes if the session ends with the app still open.
            let _ = tx.send(TxRequest::Shutdown).await;
            drop(tx);
            if tokio::time::timeout(SHUTDOWN_GRACE, transmitter_task)
                .await
                .is_err()
            {
                warn!("the flipper did not confirm closing the sub-ghz app before shutdown");
            }
            let _ = client
                .publish(status_topic, QoS::AtLeastOnce, true, OFFLINE)
                .await;
            let _ = client.disconnect().await;
        }
    };
    let mut shutdown = Box::pin(shutdown);
    let mut shutting_down = false;
    drop(tx_req_tx);

    loop {
        tokio::select! {
            event = mqtt_eventloop.poll() => match event {
                Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                    let _ = event_tx.send(MqttEvent::Connected).await;
                }
                Ok(Event::Incoming(Incoming::Publish(publish))) => {
                    let inbound = MQTTInbound {
                        topic: String::from_utf8_lossy(&publish.topic).into_owned(),
                        payload: publish.payload.clone(),
                        retain: publish.retain,
                    };
                    if let Err(e) = event_tx.try_send(MqttEvent::Message(inbound)) {
                        warn!("dropping inbound mqtt message: {e}");
                    }
                }
                Ok(Event::Incoming(Incoming::Disconnect(_))) if shutting_down => break,
                Ok(v) => trace!("mqtt event: {v:?}"),
                Err(e) => {
                    if shutting_down {
                        break;
                    }
                    error!("mqtt error: {e}");
                    if cfg.mqtt_use_tls {
                        error!(
                            "the mqtt connection uses tls: check that the broker is listening for tls on this port \
                             (use mqtt:// for a plaintext broker) and, for a self-signed or private ca, point \
                             F02MQTT_MQTT_TLS_CA_FILE at its ca certificate"
                        );
                    }
                    // rumqttc reconnects on the next poll; the bridge refreshes everything on ConnAck.
                    sleep(Duration::from_secs(5)).await;
                }
            },
            _ = &mut shutdown, if !shutting_down => {
                shutting_down = true;
                // keep polling so the offline status and disconnect are flushed
                tokio::spawn(async { sleep(Duration::from_secs(2)).await; process::exit(0) });
            }
        }
    }
    process::exit(0);
}
