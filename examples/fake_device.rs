//! Runs the fake Flipper on a pseudo-terminal so the whole bridge can be tried without
//! hardware. Prints the pty path, then every request the fake receives:
//!
//! ```sh
//! cargo run --example fake_device
//! # in another shell, with the printed path:
//! F02MQTT_SERIAL_PORT=/dev/pts/7 F02MQTT_MQTT_URL=mqtt://localhost cargo run
//! ```
//!
//! The fake serves one connection; restart it to connect again.

use std::time::Duration;

use f02mqtt::flipper::fake;
use tokio_serial::SerialPort;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let (host, fake) = fake::spawn()?;
    let path = host
        .name()
        .ok_or_else(|| anyhow::anyhow!("the pty has no name"))?;
    println!("fake flipper listening on {path}");
    // `host` stays open (and unread) so the pty survives until the bridge opens it.
    let mut seen = 0;
    loop {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let f = fake.lock().unwrap();
        for e in &f.events[seen..] {
            println!("{:>8.3}s  {e:<45} app: {:?}", now(), f.app);
        }
        seen = f.events.len();
    }
}

fn now() -> f64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
        % 1000.0
}
