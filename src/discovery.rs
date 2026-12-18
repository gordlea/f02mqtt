//! Turns the `.sub` files on the Flipper's SD card into commands.

use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use anyhow::{Context, Result};
use flipper_rpc::proto::storage::file::FileType;
use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use log::{debug, info, warn};
use serde::Serialize;

use crate::flipper::client::{FlipperClient, RpcError};

/// How deep below the subghz folder we look for files.
const MAX_DEPTH: usize = 4;

/// One transmittable file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Command {
    /// Stable id used in MQTT topics and unique ids, derived from the relative path.
    pub id: String,
    /// Display name, derived from the file name.
    pub name: String,
    /// Absolute path on the Flipper, e.g. `/ext/subghz/Fan_off.sub`.
    pub path: String,
    /// Path relative to the scanned folder, e.g. `Fan_off.sub` or `fans/off.sub`.
    pub rel_path: String,
    pub signal: SignalInfo,
    /// The folder the file sits in, which is its own Home Assistant device. `None` for files
    /// directly in the scanned folder: those belong to the Flipper's device.
    pub device: Option<DeviceGroup>,
}

/// A folder of `.sub` files, exposed as one device controlled through the Flipper.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DeviceGroup {
    /// Stable id used in the device identifier, the slug of the folder path.
    pub id: String,
    /// Display name: the folder's own name, or its whole path when two folders share a name.
    pub name: String,
    /// Folder path relative to the scanned folder, e.g. `fans` or `bedroom/fan`.
    pub rel_dir: String,
}

impl Command {
    /// RAW files play once per press; this is how long that takes.
    pub fn raw_duration(&self) -> Option<Duration> {
        self.signal.raw_duration_ms.map(Duration::from_millis)
    }
}

/// What the `.sub` header says about the signal.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize)]
pub struct SignalInfo {
    pub protocol: Option<String>,
    pub frequency_hz: Option<u64>,
    pub preset: Option<String>,
    /// Total playback time of a RAW file, the sum of all its pulse and gap durations.
    pub raw_duration_ms: Option<u64>,
}

impl SignalInfo {
    pub fn is_raw(&self) -> bool {
        self.protocol
            .as_deref()
            .is_some_and(|p| p.eq_ignore_ascii_case("RAW"))
    }
}

/// Reads the header and, for RAW files, the playback length of a Flipper `.sub` file.
pub fn parse_sub_file(text: &str) -> SignalInfo {
    let mut info = SignalInfo::default();
    let mut raw_us: u64 = 0;
    let mut saw_raw = false;
    for line in text.lines() {
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim();
        match key.trim() {
            "Protocol" => info.protocol = Some(value.to_string()),
            "Frequency" => info.frequency_hz = value.parse().ok(),
            "Preset" => info.preset = Some(value.to_string()),
            "RAW_Data" => {
                saw_raw = true;
                raw_us += value
                    .split_ascii_whitespace()
                    .filter_map(|v| v.parse::<i64>().ok())
                    .map(i64::unsigned_abs)
                    .sum::<u64>();
            }
            _ => {}
        }
    }
    if info.is_raw() && saw_raw {
        info.raw_duration_ms = Some(raw_us.div_ceil(1000));
    }
    info
}

/// Include/exclude globs, matched case-insensitively (the SD card is FAT) against the path
/// relative to the scanned folder.
pub struct FileFilter {
    include: Option<GlobSet>,
    exclude: GlobSet,
}

impl FileFilter {
    pub fn new(include: &[String], exclude: &[String]) -> Result<FileFilter> {
        fn build(patterns: &[String]) -> Result<GlobSet> {
            let mut set = GlobSetBuilder::new();
            for p in patterns {
                set.add(
                    GlobBuilder::new(p)
                        .case_insensitive(true)
                        .literal_separator(false)
                        .build()
                        .with_context(|| format!("bad glob {p:?}"))?,
                );
            }
            Ok(set.build()?)
        }
        Ok(FileFilter {
            include: if include.is_empty() {
                None
            } else {
                Some(build(include)?)
            },
            exclude: build(exclude)?,
        })
    }

    /// Whether the exclude list rules this path out. Directories are only checked against this,
    /// so that an include such as `fans/*.sub` can still reach files inside `fans/`.
    pub fn excludes(&self, rel_path: &str) -> bool {
        self.exclude.is_match(rel_path)
    }

    pub fn accepts(&self, rel_path: &str) -> bool {
        if self.excludes(rel_path) {
            return false;
        }
        self.include
            .as_ref()
            .is_none_or(|set| set.is_match(rel_path))
    }
}

/// `fans/Fan_spd_1.sub` -> `fans_fan_spd_1`.
pub fn slugify(rel_path: &str) -> String {
    let stem = rel_path
        .strip_suffix(".sub")
        .or_else(|| rel_path.strip_suffix(".SUB"))
        .unwrap_or(rel_path);
    let mut slug = String::with_capacity(stem.len());
    for c in stem.chars() {
        if c.is_ascii_alphanumeric() {
            slug.push(c.to_ascii_lowercase());
        } else if !slug.ends_with('_') {
            slug.push('_');
        }
    }
    let slug = slug.trim_matches('_');
    if slug.is_empty() {
        "signal".to_string()
    } else {
        slug.to_string()
    }
}

/// `fans/Fan_spd_1.sub` -> `Fan spd 1`.
pub fn display_name(rel_path: &str) -> String {
    let file = rel_path.rsplit('/').next().unwrap_or(rel_path);
    let stem = file.rsplit_once('.').map(|(s, _)| s).unwrap_or(file);
    let name = stem.replace(['_', '-'], " ");
    let name = name.split_whitespace().collect::<Vec<_>>().join(" ");
    if name.is_empty() {
        file.to_string()
    } else {
        name
    }
}

/// `Ceiling_fan` -> `Ceiling fan`. Unlike [`display_name`] this keeps dots, folders have no
/// extension.
pub fn folder_name(name: &str) -> String {
    let cleaned = name.replace(['_', '-'], " ");
    let cleaned = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
    if cleaned.is_empty() {
        name.to_string()
    } else {
        cleaned
    }
}

/// The folder part of a relative path, empty for files in the scanned folder itself.
fn rel_dir(rel_path: &str) -> &str {
    rel_path.rsplit_once('/').map(|(d, _)| d).unwrap_or("")
}

/// Returns `base`, or `base_2`, `base_3`, ... if it is taken, and marks the result as taken.
fn unique_id(used: &mut HashSet<String>, base: String) -> String {
    let mut id = base.clone();
    let mut n = 2;
    while !used.insert(id.clone()) {
        id = format!("{base}_{n}");
        n += 1;
    }
    id
}

/// One device per folder that directly holds files, keyed by the folder path.
fn build_groups<'a>(dirs: impl Iterator<Item = &'a str>) -> HashMap<String, DeviceGroup> {
    let mut dirs: Vec<&str> = dirs
        .filter(|d| !d.is_empty())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    dirs.sort_by_key(|d| (d.to_lowercase(), d.to_string()));
    let leaf = |d: &str| folder_name(d.rsplit('/').next().unwrap_or(d)).to_lowercase();
    let mut leaf_count: HashMap<String, usize> = HashMap::new();
    for d in &dirs {
        *leaf_count.entry(leaf(d)).or_default() += 1;
    }
    let mut used = HashSet::new();
    dirs.into_iter()
        .map(|d| {
            let name = if leaf_count[&leaf(d)] > 1 {
                folder_name(&d.replace('/', " "))
            } else {
                folder_name(d.rsplit('/').next().unwrap_or(d))
            };
            let id = unique_id(&mut used, slugify(d));
            let group = DeviceGroup {
                id,
                name,
                rel_dir: d.to_string(),
            };
            (d.to_string(), group)
        })
        .collect()
}

/// Builds commands from relative paths and their contents, giving each a unique id and
/// grouping them into a device per folder.
pub fn build_commands(root: &str, files: Vec<(String, SignalInfo)>) -> Vec<Command> {
    let mut files = files;
    files.sort_by_key(|f| f.0.to_lowercase());
    let groups = build_groups(files.iter().map(|f| rel_dir(&f.0)));
    let mut used = HashSet::new();
    files
        .into_iter()
        .map(|(rel_path, signal)| Command {
            id: unique_id(&mut used, slugify(&rel_path)),
            name: display_name(&rel_path),
            path: format!("{root}/{rel_path}"),
            device: groups.get(rel_dir(&rel_path)).cloned(),
            rel_path,
            signal,
        })
        .collect()
}

/// Lists every accepted `.sub` file under `root` and reads its header.
pub async fn scan(
    client: &FlipperClient,
    root: &str,
    filter: &FileFilter,
) -> Result<Vec<Command>, RpcError> {
    let mut found: Vec<String> = vec![];
    let mut dirs = vec![(String::new(), 0usize)];
    while let Some((rel_dir, depth)) = dirs.pop() {
        let abs = if rel_dir.is_empty() {
            root.to_string()
        } else {
            format!("{root}/{rel_dir}")
        };
        for entry in client.list_dir(&abs).await? {
            if entry.name.starts_with('.') {
                continue;
            }
            let rel = if rel_dir.is_empty() {
                entry.name.clone()
            } else {
                format!("{rel_dir}/{}", entry.name)
            };
            if entry.r#type == FileType::Dir as i32 {
                if depth + 1 < MAX_DEPTH && !filter.excludes(&format!("{rel}/")) {
                    dirs.push((rel, depth + 1));
                }
            } else if entry.name.to_lowercase().ends_with(".sub") && filter.accepts(&rel) {
                found.push(rel);
            } else {
                debug!("skipping {rel}");
            }
        }
    }

    let mut files = Vec::with_capacity(found.len());
    for rel in found {
        let path = format!("{root}/{rel}");
        let signal = match client.read_file(&path).await {
            Ok(bytes) => parse_sub_file(&String::from_utf8_lossy(&bytes)),
            Err(RpcError::Disconnected) => return Err(RpcError::Disconnected),
            Err(e) => {
                warn!("could not read {path}: {e}");
                SignalInfo::default()
            }
        };
        debug!("{rel}: {signal:?}");
        files.push((rel, signal));
    }
    let commands = build_commands(root, files);
    info!("found {} sub-ghz files under {root}", commands.len());
    Ok(commands)
}

#[cfg(test)]
mod tests {
    use super::*;

    const RAW: &str = "Filetype: Flipper SubGhz RAW File\nVersion: 1\nFrequency: 433920000\nPreset: FuriHalSubGhzPresetOok650Async\nProtocol: RAW\nRAW_Data: 500 -500 1000\nRAW_Data: -2000 1000\n";
    const PRINCETON: &str = "Filetype: Flipper SubGhz Key File\nVersion: 1\nFrequency: 315000000\nPreset: FuriHalSubGhzPresetOok650Async\nProtocol: Princeton\nBit: 24\nKey: 00 00 00 00 00 95 D5 D4\nTE: 400\n";

    #[test]
    fn raw_duration_sums_all_lines() {
        let info = parse_sub_file(RAW);
        assert!(info.is_raw());
        assert_eq!(info.frequency_hz, Some(433_920_000));
        assert_eq!(info.raw_duration_ms, Some(5));
    }

    #[test]
    fn raw_duration_rounds_up() {
        let info = parse_sub_file("Protocol: RAW\nRAW_Data: 1 -1\n");
        assert_eq!(info.raw_duration_ms, Some(1));
    }

    #[test]
    fn protocol_file_has_no_raw_duration() {
        let info = parse_sub_file(PRINCETON);
        assert_eq!(info.protocol.as_deref(), Some("Princeton"));
        assert!(!info.is_raw());
        assert_eq!(info.raw_duration_ms, None);
    }

    #[test]
    fn handles_crlf() {
        let info = parse_sub_file(&RAW.replace('\n', "\r\n"));
        assert_eq!(info.raw_duration_ms, Some(5));
        assert_eq!(
            info.preset.as_deref(),
            Some("FuriHalSubGhzPresetOok650Async")
        );
    }

    #[test]
    fn slugs() {
        assert_eq!(slugify("Fan_spd_1.sub"), "fan_spd_1");
        assert_eq!(slugify("fans/Fan spd 1.sub"), "fans_fan_spd_1");
        assert_eq!(
            slugify("315MHz_AM650_Tesla-Long.sub"),
            "315mhz_am650_tesla_long"
        );
        assert_eq!(slugify("__.sub"), "signal");
    }

    #[test]
    fn names() {
        assert_eq!(display_name("fans/Fan_spd_1.sub"), "Fan spd 1");
        assert_eq!(display_name("Fire_up_edit1.sub"), "Fire up edit1");
    }

    #[test]
    fn ids_are_unique_and_sorted() {
        let cmds = build_commands(
            "/ext/subghz",
            vec![
                ("b/x.sub".into(), SignalInfo::default()),
                ("B_x.sub".into(), SignalInfo::default()),
                ("a.sub".into(), SignalInfo::default()),
            ],
        );
        let ids: Vec<_> = cmds.iter().map(|c| c.id.as_str()).collect();
        assert_eq!(ids, vec!["a", "b_x", "b_x_2"]);
        assert_eq!(cmds[0].path, "/ext/subghz/a.sub");
    }

    fn groups(paths: &[&str]) -> Vec<(String, Option<(String, String)>)> {
        build_commands(
            "/ext/subghz",
            paths
                .iter()
                .map(|p| (p.to_string(), SignalInfo::default()))
                .collect(),
        )
        .into_iter()
        .map(|c| (c.rel_path, c.device.map(|d| (d.id, d.name))))
        .collect()
    }

    fn g(id: &str, name: &str) -> Option<(String, String)> {
        Some((id.into(), name.into()))
    }

    #[test]
    fn folders_become_devices() {
        assert_eq!(
            groups(&[
                "Fire.sub",
                "Ceiling_fan/Off.sub",
                "Ceiling_fan/Light/On.sub"
            ]),
            vec![
                (
                    "Ceiling_fan/Light/On.sub".into(),
                    g("ceiling_fan_light", "Light")
                ),
                (
                    "Ceiling_fan/Off.sub".into(),
                    g("ceiling_fan", "Ceiling fan")
                ),
                ("Fire.sub".into(), None),
            ]
        );
    }

    #[test]
    fn same_folder_name_uses_whole_path() {
        assert_eq!(
            groups(&[
                "Kitchen/Fan/on.sub",
                "Bedroom/fan/on.sub",
                "Bedroom/Lamp/on.sub"
            ]),
            vec![
                ("Bedroom/fan/on.sub".into(), g("bedroom_fan", "Bedroom fan")),
                ("Bedroom/Lamp/on.sub".into(), g("bedroom_lamp", "Lamp")),
                ("Kitchen/Fan/on.sub".into(), g("kitchen_fan", "Kitchen Fan")),
            ]
        );
    }

    #[test]
    fn device_ids_are_unique_and_stable() {
        let a = groups(&["a b/x.sub", "a_b/y.sub", "a_b/z.sub"]);
        let b = groups(&["a_b/z.sub", "a_b/y.sub", "a b/x.sub"]);
        assert_eq!(a, b);
        assert_eq!(
            a,
            vec![
                ("a b/x.sub".into(), g("a_b", "a b")),
                ("a_b/y.sub".into(), g("a_b_2", "a b")),
                ("a_b/z.sub".into(), g("a_b_2", "a b")),
            ]
        );
    }

    #[test]
    fn folder_names_keep_dots() {
        assert_eq!(folder_name("Garage_door_v1.2"), "Garage door v1.2");
        assert_eq!(folder_name("__"), "__");
    }

    #[test]
    fn filter_defaults_exclude_assets() {
        let f = FileFilter::new(&[], &["assets/**".into()]).unwrap();
        assert!(f.accepts("Fan_off.sub"));
        assert!(f.accepts("fans/off.sub"));
        assert!(f.excludes("assets/"));
        assert!(!f.accepts("assets/keeloq_mfcodes"));
    }

    #[test]
    fn filter_include_is_case_insensitive() {
        let f = FileFilter::new(
            &["fan_*".into(), "fire/**".into()],
            &["*bruteforce*".into()],
        )
        .unwrap();
        assert!(f.accepts("Fan_spd_1.sub"));
        assert!(f.accepts("fire/up.sub"));
        assert!(!f.accepts("Ceiling_light.sub"));
        assert!(!f.accepts("fan_t119bruteforcer.sub"));
    }

    #[test]
    fn bad_glob_is_an_error() {
        assert!(FileFilter::new(&["[".into()], &[]).is_err());
    }
}
