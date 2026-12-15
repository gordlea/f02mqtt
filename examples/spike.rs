//! Hardware check: talks to a real Flipper and walks through a transmission step by step,
//! timing each call. Run it with the Flipper plugged in and qFlipper closed:
//!
//! ```sh
//! RUST_LOG=f02mqtt=debug cargo run --example spike -- [file] [hold-seconds] [port]
//! cargo run --example spike -- /ext/subghz/Fan_off.sub 5
//! ```
//!
//! It checks what the transmitter relies on:
//! 1. the rpc session, device info, power info and a listing of /ext/subghz work;
//! 2. the Sub-GHz app starts in rpc mode and loads the file;
//! 3. press transmits (watch the Flipper's LED) until release, or until the file ends;
//! 4. after a release, a second press without a reload is refused (the app went back to Idle);
//! 5. how long release -> load -> press takes, which is the gap when a hold restarts playback.

use std::time::{Duration, Instant};

use f02mqtt::{discovery, flipper::client::FlipperClient, flipper::supervisor::resolve_port};

async fn timed<T, E: std::fmt::Display>(
    what: &str,
    f: impl std::future::Future<Output = Result<T, E>>,
) -> Option<T> {
    let start = Instant::now();
    let result = f.await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    match result {
        Ok(v) => {
            println!("  ok    {what:<40} {ms:7.1} ms");
            Some(v)
        }
        Err(e) => {
            println!("  ERROR {what:<40} {ms:7.1} ms  {e}");
            None
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    env_logger::init();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let file = args.first().cloned();
    let hold: u64 = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(5);
    let port = args
        .get(2)
        .cloned()
        .or_else(|| resolve_port(None))
        .ok_or_else(|| {
            anyhow::anyhow!(
                "no flipper found under /dev/serial/by-id; pass the port as the third argument"
            )
        })?;

    println!("connecting to {port}");
    let client = FlipperClient::connect(&port, 1).await?;
    println!("rpc session up");

    if let Some(info) = timed("device info", client.device_info()).await {
        for (k, v) in &info {
            println!("        {k} = {v}");
        }
    }
    if let Some(power) = timed("power info", client.power_info()).await {
        for (k, v) in &power {
            println!("        {k} = {v}");
        }
    }
    let filter = discovery::FileFilter::new(&[], &["assets/**".into()])?;
    let commands = timed(
        "scan /ext/subghz",
        discovery::scan(&client, "/ext/subghz", &filter),
    )
    .await
    .unwrap_or_default();
    for c in &commands {
        println!(
            "        {:<32} {:<12} {:>12} Hz  raw {:?} ms",
            c.rel_path,
            c.signal.protocol.as_deref().unwrap_or("?"),
            c.signal.frequency_hz.unwrap_or_default(),
            c.signal.raw_duration_ms
        );
    }

    let Some(path) = file.or_else(|| commands.first().map(|c| c.path.clone())) else {
        println!("no file to transmit");
        return Ok(());
    };
    let raw = commands
        .iter()
        .find(|c| c.path == path)
        .and_then(|c| c.raw_duration());
    println!("\ntransmitting {path} (raw playback {raw:?}), holding for {hold}s");

    for name in ["Sub-GHz", "subghz"] {
        if timed(
            &format!("app start {name:?}"),
            client.app_start(name, "RPC"),
        )
        .await
        .is_some()
        {
            break;
        }
    }
    if timed("load file", client.app_load_file(&path))
        .await
        .is_none()
    {
        // the app may still be getting ready
        tokio::time::sleep(Duration::from_millis(300)).await;
        timed("load file (retry)", client.app_load_file(&path)).await;
    }
    timed("press", client.app_button_press()).await;
    println!("        transmitting... watch the LED: does it stop on its own when the file ends?");
    tokio::time::sleep(Duration::from_secs(hold)).await;
    timed("release", client.app_button_release()).await;

    println!("\nafter a release the app should be Idle, so a press without a load should fail:");
    if timed(
        "press without reload (expect ERROR)",
        client.app_button_press(),
    )
    .await
    .is_some()
    {
        timed("release", client.app_button_release()).await;
    }

    println!("\nrestart gap (release -> load -> press), as used while holding:");
    timed("load file", client.app_load_file(&path)).await;
    timed("press", client.app_button_press()).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let start = Instant::now();
    timed("release", client.app_button_release()).await;
    timed("load file", client.app_load_file(&path)).await;
    timed("press", client.app_button_press()).await;
    println!(
        "        gap: {:.1} ms",
        start.elapsed().as_secs_f64() * 1000.0
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    timed("release", client.app_button_release()).await;

    timed("app exit", client.app_exit()).await;
    timed("ping", client.ping()).await;
    println!("done");
    Ok(())
}
