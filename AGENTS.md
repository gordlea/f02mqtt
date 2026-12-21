# AGENTS.md

f02mqtt is a Rust bridge that drives a USB-connected Flipper Zero's Sub-GHz app over its protobuf RPC. It exposes every `.sub` file on the SD card to Home Assistant through MQTT discovery and through a press-and-hold web remote, which is the add-on's ingress panel. It ships as a Home Assistant add-on and as a standalone Docker image. The structure mirrors `~/dev/ha/fireboard2mqtt`, so when in doubt, copy what that repo does.

## Toolchain

- Stable Rust (`rust-toolchain.toml`), edition 2024.
- `tokio-serial` is built without default features, so there is no libudev and no system library to install. TLS is rustls with the aws-lc-rs provider (`src/tls.rs`), so there is no OpenSSL either.
- The tokio runtime is single-threaded (`current_thread`) to keep memory and wakeups down. Never block it: anything slow goes through `tokio::task::spawn_blocking`. tokio and env_logger features are trimmed to what is used, so add a feature in `Cargo.toml` rather than reaching for `full`.
- `flipper-rpc` is used **only** for its prost bindings (feature `proto`). Its own transport is blocking; ours is `src/flipper/client.rs`.
- `.envrc` loads `.env` through direnv. `.env` is git-ignored: never commit it or print its contents.

## Commands

| Task | Command |
| --- | --- |
| Tests (CI) | `cargo test --locked` |
| Lint (CI) | `cargo clippy --all-targets --locked -- -D warnings` |
| Format | `cargo fmt` |
| Fake Flipper on a pty, no hardware needed | `cargo run --example fake_device`, then `F02MQTT_SERIAL_PORT=<printed pty> F02MQTT_MQTT_URL=mqtt://localhost cargo run` |
| Hardware check against a real Flipper | `cargo run --example spike -- /ext/subghz/<file>.sub [hold-seconds] [port]` (qFlipper must be closed) |
| Run the bridge | `F02MQTT_MQTT_URL=mqtt://<broker> cargo run` |
| Images | `docker buildx build -f docker/Dockerfile --target standalone .` or `--target addon` (the add-on stage needs `BUILD_FROM`, see `ci.yml`) |

The Dockerfile uses `RUN --mount` cache mounts, so it needs BuildKit/buildx. The legacy builder rejects it.

`release.yml` repeats the `ci.yml` test steps for edge builds. Change both together.

## Layout

| Path | Purpose |
| --- | --- |
| `src/main.rs` | Wiring: config, channels, MQTT event loop, task spawning, graceful shutdown. |
| `src/config.rs` | `F02MQTT_*` env config (twelf), defaults, validation, MQTT URL parsing. |
| `src/flipper/codec.rs` | Varint length-delimited `PB.Main` framing. |
| `src/flipper/client.rs` | Async RPC client: CLI handshake, request/response by `command_id`, multi-part replies, typed helpers. |
| `src/flipper/supervisor.rs` | Finds the port (by-id, sysfs), connects and reconnects with backoff, pings, polls power, triggers scans. |
| `src/flipper/fake.rs` | A fake Flipper speaking the real protocol over a pty. Used by the tests and `examples/fake_device.rs`. |
| `src/discovery.rs` | SD card scan, `.sub` parsing (protocol, frequency, RAW duration), include/exclude globs, command ids. |
| `src/transmitter.rs` | The hold engine: the only code that drives the radio. Its module doc describes the firmware behaviour it relies on. |
| `src/bridge.rs` | MQTT topics, HA discovery payloads, inbound command parsing, stale entity cleanup. The module doc has the topic table. |
| `src/web.rs`, `web/index.html` | Ingress web remote (axum + websocket), embedded with `include_str!`. |
| `src/tls.rs`, `src/mqtt_action.rs` | Carried over from fireboard2mqtt. |
| `tests/` | Integration tests against the fake Flipper and the web remote. |
| `examples/` | `spike.rs` (hardware check), `fake_device.rs`. |
| `addon/` | Add-on manifest, `run.sh`, translations, README, icons. Synced to the add-ons repo on release. |
| `docker/` | Multi-stage Dockerfile (`builder`, `standalone`, `addon`) and the standalone entrypoint. |
| `assets/` | SVG sources for `icon.png` / `logo.png`. |

## How it fits together

- The `Supervisor` owns the serial connection. It publishes the current client, the Flipper status and the scanned command list on `watch` channels.
- The `Transmitter` is a single actor fed by an `mpsc` of `TxRequest`s, because there is one radio. It reports `TxState` (what is transmitting) on a `watch` channel.
- The `Bridge` turns MQTT messages into `TxRequest`s and the watch channels into discovery and state publishes. `web.rs` does the same for websocket clients.
- MQTT publishes go through one publisher task via `MQTTAction`. Nothing else holds the `AsyncClient`.

## Flipper firmware facts

These come from the firmware source (`applications/main/subghz/scenes/subghz_scene_rpc.c`):

- **Session setup:** open the CDC serial port at 115200, send `\r`, wait for the `>: ` prompt, send `start_rpc_session\r`. After that, both directions carry varint-length-delimited `PB.Main` frames.
- **The Sub-GHz app in RPC mode has three states:**
  - `LoadFile` only works in Idle and moves to Loaded.
  - `ButtonPress` only works in Loaded and moves to Tx.
  - `ButtonRelease` always returns to Idle, so **every press needs a fresh load**.
- **A press does not transmit forever:**
  - A RAW file plays once.
  - A protocol file sends 200 repeats.
  - Neither sends an "ended" event.
  - Holding is therefore emulated by restarting (release, load, press) when playback runs out.
- **Never use `AppButtonPressReleaseRequest`.** Its stale-state bug can leave the radio on. Send press and release as separate messages.
- The app's loader name is `Sub-GHz` (configurable for custom firmware). Closing the RPC session stops TX.
- **Never end the RPC session with the Sub-GHz app open.** Confirmed on firmware 1.5.1: if the serial port closes while the app is open in RPC mode (bridge exit, `kill -9`, cable pulled), the Flipper crashes with "furi_check failed" and reboots. If `AppExit` went first, it doesn't. So shutdown sends `TxRequest::Shutdown` and waits for the app to close, and the app idle-closes 5 s after a send by default.

Apart from that crash, none of this has been confirmed on real hardware yet. If a device behaves differently, run `examples/spike.rs`. Then fix `transmitter.rs` and its module doc, and the fake in `src/flipper/fake.rs`, so they all agree.

## Safety invariants

A bug here leaves a transmitter keyed up. Do not regress any of these:

- **Every transmission has a hard limit** (`max_hold`), including switch holds that are never turned off.
- **Web remote holds are leases.** They stop within about a second without heartbeats, and a closed socket releases its hold.
- **A release before one full tap has played still sends the whole tap.** Never send half a recording.
- **Holds pre-empt everything else.** Taps and `hold_for` queue, and the queue is bounded.
- **Shutdown releases the radio and closes the Sub-GHz app** (`TxRequest::Shutdown`) before publishing `offline` and exiting. It must not rely on the request channel closing: the bridge and the web remote hold senders until the process exits.
- **The web remote only accepts localhost** unless `F02MQTT_WEB_ALLOW` lists IPs or is `*`. The add-on sets it to the ingress proxy (`172.30.32.2`). Keep defaults closed.

Any new path that can start a transmission needs the same limits plus a paused-time test (`#[tokio::test(start_paused = true)]`) in `transmitter.rs`.

## Adding or changing a config option

One option touches all of these:

1. `src/config.rs`:
   - the env field and its default in `ConfigDefaults`;
   - the parsed field on `F02MqttConfig`;
   - validation, which logs the problem and sets `cfg_load_error` instead of panicking.
2. The env var table in the top-level `README.md`.
3. `addon/config.yaml` `options` and `schema`, and `addon/translations/en.yaml`.
4. The export in `addon/run.sh`. List options become comma-joined strings there.
5. `addon/README.md`, if users would notice.

## MQTT and Home Assistant conventions

- The topic layout is documented at the top of `src/bridge.rs`.
  - Device topics live under `<base>/<uid>/…`.
  - Command topics live under `<base>/<uid>/cmd/<id>/…`.
  - `<uid>` is the Flipper's lowercased hardware UID.
- Each SD card folder holding files is its own HA device (`f02mqtt_<uid>_dir_<folder slug>`, `via_device` the Flipper). Root files and the Flipper's own entities stay on the Flipper device (`f02mqtt_<uid>`). See `build_commands` in `src/discovery.rs`.
- Unique IDs (`f02mqtt_<uid>_<object_id>`), device identifiers, command ids (slugs of the file path) and topic names are effectively public API. Changing them orphans entities and breaks users' automations, so treat that as a breaking change (`feat!:`).
- Every entity uses `availability_mode: all` with the bridge LWT (`<base>/status`) plus the per-Flipper availability. The exception is the "connected" sensor, which follows only the bridge.
- Discovery is republished when Home Assistant's `homeassistant/status` goes `online`.
- **Stale entities:**
  - The bridge subscribes to its own retained configs.
  - It deletes the ones that aren't in the current scan, but only after the first scan.
  - Files that disappear between scans are deleted together with their retained state.

## Testing

- Prefer the fake Flipper and the `transmitter.rs` mock over hardware. When adding an RPC call to `client.rs`, teach `src/flipper/fake.rs` to answer it and cover it in `tests/fake_flipper.rs`.
- Transmitter tests run on paused tokio time and assert the exact sequence of timestamped radio operations. Keep them deterministic, so no real sleeps.
- Changes to the web remote's protocol or page need `tests/web_remote.rs` updated.

## Commits and releases

- **Commit messages:** use [Conventional Commits](https://www.conventionalcommits.org/) (`feat:`, `fix:`, `chore:`, …). release-please derives the version and `CHANGELOG.md` from them.
- **Versions:** never edit them by hand. That covers `Cargo.toml`, `.release-please-manifest.json`, and the `# x-release-please-version` line in `addon/config.yaml`.
- **Releases:** a published release builds the images on GHCR (`ghcr.io/gordlea/f02mqtt` and `ghcr.io/gordlea/f02mqtt-addon-{arch}`). It then copies `addon/` into `gordlea/home-assistant-addons` as `f02mqtt/`. Pushes to `main` publish the `f02mqtt-edge` add-on there. Files the add-on store needs belong in `addon/`, and the sync step in `release.yml` must list them.
- **`AI-DECLARATION.md`:** keep it accurate.

## Legal

Only transmit to devices you own, on frequencies you are allowed to use. Don't add features aimed at other people's equipment, such as brute-forcing, jamming or replaying rolling codes.
