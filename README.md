<p align="center"><img src="logo.png" alt="f02mqtt"></p>


# f02mqtt

Bridges a USB-connected [Flipper Zero](https://flipperzero.one/) to MQTT, so Home Assistant (through MQTT discovery) can send the Flipper's saved Sub-GHz recordings. That includes **hold-to-transmit**: the Flipper keeps transmitting for as long as a button is held, like the original remote.

It runs as a [Home Assistant add-on](addon/README.md) (with a sidebar remote for press-and-hold), or standalone in Docker or straight from cargo.

> Only transmit to devices you own, on frequencies you are allowed to use where you live.

## TL;DR

Put the `.sub` files of each remote in their own folder on the Flipper's SD card. Each folder becomes a Home Assistant device, connected via the Flipper:

```
/ext/subghz/
├── Fireplace/              → device "Fireplace"
│   ├── Flame Up.sub        → button "Flame Up" + switch "Flame Up hold"
│   └── Flame Down.sub      → button "Flame Down" + switch "Flame Down hold"
├── Stairs Fan/             → device "Stairs Fan"
│   ├── Light.sub
│   ├── Speed 1.sub
│   └── Stop.sub
└── Garage door.sub         → button on the Flipper's own device
```

Then point f02mqtt at your broker. The Home Assistant add-on has the same settings as options, see [its README](addon/README.md).

| Variable | When to set it |
|---|---|
| `F02MQTT_MQTT_URL` | Always, unless the broker is `mqtt://localhost:1883`. |
| `F02MQTT_MQTT_USERNAME`, `F02MQTT_MQTT_PASSWORD` | The broker needs a login. |
| `F02MQTT_INCLUDE`, `F02MQTT_EXCLUDE` | To expose only some files. Comma separated globs that match the path including the folder, e.g. `Fireplace/**`. |
| `F02MQTT_SERIAL_PORT` | Only if more than one Flipper is plugged in. |

All options are listed under [Configuration](#configuration).

## How it works

f02mqtt talks to the Flipper over USB using the same protobuf RPC protocol as qFlipper and the mobile app. It lists the `.sub` files on the SD card, reads each header (and, for RAW recordings, the playback length), and publishes a Home Assistant button and "hold" switch for each one.

To transmit, it opens the Sub-GHz app in RPC mode, loads the file and presses the app's button. The firmware does not keep transmitting for as long as that button is held: a RAW recording plays once, and a protocol file (Princeton, CAME...) sends 200 repeats. While a hold is on, f02mqtt therefore restarts the transmission (release, load, press) when it would run out: RAW files right after their playback ends, protocol files every `F02MQTT_RETRIGGER_MS`. Every hold has a hard time limit, and holds from the web remote need a heartbeat, so a lost connection can never leave the radio on.

## Devices in Home Assistant

The Flipper is one device, with its battery, charging, connection and transmitting entities, the **Stop transmitting** and **Rescan files** buttons, and the files that sit directly in the scanned folder. Every folder that holds `.sub` files becomes a device of its own, connected via the Flipper, so one Flipper can stand in for the remotes of several things: `Ceiling_fan/Off.sub` and `Ceiling_fan/Light.sub` are two buttons on a "Ceiling fan" device. A file belongs to the folder it is directly in (`Ceiling_fan/Light/On.sub` is on a "Light" device). When two folders have the same name, both devices are named after their whole path (`Bedroom Fan`, `Kitchen Fan`). Ids come from the file path, so a moved file becomes a new entity and the old one is removed.

## MQTT topics

`<base>` is `f02mqtt` by default and `<uid>` is the Flipper's hardware uid (in the log at startup). `<id>` is the file's path relative to the scanned folder, slugified: `Fan_spd_1.sub` → `fan_spd_1`, `fans/Off.sub` → `fans_off`.

| Topic | | Payload |
|---|---|---|
| `<base>/status` | published, retained | `online` / `offline` (the bridge, also its last will) |
| `<base>/<uid>/availability` | published, retained | `online` / `offline` (the Flipper's USB connection) |
| `<base>/<uid>/power` | published, retained | JSON power info from the Flipper (`charge_level`, `charge_state`, ...) |
| `<base>/<uid>/transmitting` | published, retained | name of the file on air, or `idle` |
| `<base>/<uid>/cmd/<id>/press` | subscribed | anything: send once (RAW plays through, protocol files for the tap duration) |
| `<base>/<uid>/cmd/<id>/hold/set` | subscribed | `ON` starts transmitting, `OFF` stops |
| `<base>/<uid>/cmd/<id>/hold/state` | published, retained | `ON` / `OFF` |
| `<base>/<uid>/cmd/<id>/hold_for` | subscribed | milliseconds to transmit for |
| `<base>/<uid>/stop` | subscribed | anything: stop transmitting and drop queued presses |
| `<base>/<uid>/rescan` | subscribed | anything: rescan the SD card |

There is one radio, so one transmission at a time. A hold pre-empts whatever is on air. Presses and `hold_for` queue behind each other.

## Configuration

Environment variables (the add-on sets these from its options):

| Variable | Default | |
|---|---|---|
| `F02MQTT_SERIAL_PORT` | auto | Serial device. Auto-detection looks for `/dev/serial/by-id/*Flipper*`, then a `ttyACM*` whose USB manufacturer is Flipper Devices. |
| `F02MQTT_SUBGHZ_PATH` | `/ext/subghz` | Folder scanned for `.sub` files (up to 3 levels of subfolders). |
| `F02MQTT_INCLUDE` | | Comma separated globs, relative to the folder. Empty includes everything. |
| `F02MQTT_EXCLUDE` | `assets/**` | Comma separated globs to leave out. |
| `F02MQTT_TAP_DURATION_MS` | `500` | How long a press transmits a protocol file. |
| `F02MQTT_MAX_HOLD_SECONDS` | `30` | Hard limit for any transmission. |
| `F02MQTT_RETRIGGER_MS` | `2000` | Restart interval for held protocol files. |
| `F02MQTT_APP_IDLE_CLOSE_SECONDS` | `5` | Close the Sub-GHz app after this long idle; `0` keeps it open. The Flipper (firmware 1.5.1) crashes if it is unplugged while the app is open, so keep this short. |
| `F02MQTT_RESCAN_INTERVAL_MINUTES` | `0` | Periodic rescan; `0` only scans at connect and on request. |
| `F02MQTT_MEMORY_LOG_MINUTES` | `0` | Log the bridge's own memory use (resident, peak, change since start) this often; `0` disables. |
| `F02MQTT_SUBGHZ_APP_NAME` | `Sub-GHz` | The app's loader name, for custom firmware that renames it. |
| `F02MQTT_WEB_PORT` | `8099` | Port of the web remote; `0` disables it. |
| `F02MQTT_WEB_ALLOW` | `127.0.0.1,::1` | Comma separated client IPs allowed to use the web remote, or `*` for everyone. Only localhost by default; the add-on sets it to the ingress proxy. |
| `F02MQTT_MQTT_URL` | `mqtt://localhost:1883` | `mqtt://` or `mqtts://`. |
| `F02MQTT_MQTT_TLS_CA_FILE` | | Extra CA certificate (PEM) for a broker with a private CA. |
| `F02MQTT_MQTT_USERNAME`, `F02MQTT_MQTT_PASSWORD` | | Omit for anonymous. |
| `F02MQTT_MQTT_DISCOVERY_TOPIC` | `homeassistant` | |
| `F02MQTT_MQTT_BASE_TOPIC` | `f02mqtt` | |
| `F02MQTT_MQTT_CLIENTID` | `f02mqtt` | |
| `RUST_LOG` | `f02mqtt=info` | e.g. `f02mqtt=debug`, or `f02mqtt=trace` to log every RPC message. |

## Running standalone

```sh
docker run -d --name f02mqtt \
  --device /dev/serial/by-id/usb-Flipper_Devices_Inc._Flipper_XXX_flip_XXX-if00:/dev/flipper \
  -e F02MQTT_MQTT_URL=mqtt://broker:1883 \
  -e F02MQTT_MQTT_USERNAME=user -e F02MQTT_MQTT_PASSWORD=secret \
  -e F02MQTT_WEB_ALLOW=192.168.1.20,192.168.1.21 \
  -p 8099:8099 \
  ghcr.io/gordlea/f02mqtt
```

The web remote only accepts localhost by default, which inside a container means nobody, so set `F02MQTT_WEB_ALLOW` to the machines that should use it (or `*` on a trusted network).

Or from source: `F02MQTT_MQTT_URL=mqtt://broker:1883 cargo run --release`.

## Development

```sh
cargo test                                  # unit tests + a fake Flipper on a pseudo-terminal
cargo clippy --all-targets -- -D warnings
cargo run --example spike -- /ext/subghz/Fan_off.sub 5   # step-by-step check against a real Flipper
cargo run --example fake_device             # a fake Flipper on a pty, to run the bridge without hardware
```

`examples/spike.rs` times each RPC call and confirms the Sub-GHz app's behaviour on your firmware. It is the first thing to run on a new firmware version.

Releases follow fireboard2mqtt: conventional commits, release-please, images built per architecture on GitHub Actions and published to `gordlea/home-assistant-addons`.
