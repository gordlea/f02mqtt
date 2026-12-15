//! Optional periodic logging of the process's own memory use (`F02MQTT_MEMORY_LOG_MINUTES`),
//! for spotting leaks in a long-running add-on. Reads `/proc/self/status`, so it only works
//! on Linux, which is where the add-on and images run.

use std::time::Duration;

use log::{info, warn};
use tokio::time::{MissedTickBehavior, interval};

/// Memory figures from `/proc/self/status`, in KiB.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemStats {
    /// `VmRSS`: resident memory right now.
    pub rss_kib: u64,
    /// `VmHWM`: the highest resident memory so far.
    pub peak_kib: u64,
}

/// Picks `VmRSS` and `VmHWM` out of the contents of `/proc/<pid>/status`.
pub fn parse_status(status: &str) -> Option<MemStats> {
    let field = |name: &str| {
        status.lines().find_map(|line| {
            let rest = line.strip_prefix(name)?.strip_prefix(':')?;
            rest.split_whitespace().next()?.parse::<u64>().ok()
        })
    };
    Some(MemStats {
        rss_kib: field("VmRSS")?,
        peak_kib: field("VmHWM")?,
    })
}

/// The current process's memory use, or `None` where `/proc` isn't available.
pub fn read() -> Option<MemStats> {
    parse_status(&std::fs::read_to_string("/proc/self/status").ok()?)
}

fn mib(kib: u64) -> f64 {
    kib as f64 / 1024.0
}

/// One log line, with the change in resident memory since `baseline`.
pub fn describe(now: MemStats, baseline: MemStats) -> String {
    let delta = now.rss_kib as f64 - baseline.rss_kib as f64;
    format!(
        "memory: rss {:.1} MiB, peak {:.1} MiB, {:+.1} MiB since start",
        mib(now.rss_kib),
        mib(now.peak_kib),
        delta / 1024.0
    )
}

/// Logs memory use now and then every `every`, until the process exits.
pub async fn log_every(every: Duration) {
    let Some(baseline) = read() else {
        warn!("memory logging is unavailable: /proc/self/status could not be read");
        return;
    };
    let mut ticker = interval(every);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        // The first tick completes immediately, so the baseline is logged at start.
        ticker.tick().await;
        match read() {
            Some(now) => info!("{}", describe(now, baseline)),
            None => {
                warn!("memory logging stopped: /proc/self/status could not be read");
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STATUS: &str = "Name:\tf02mqtt\nVmPeak:\t  120000 kB\nVmSize:\t  110000 kB\n\
                          VmHWM:\t    7168 kB\nVmRSS:\t    6348 kB\nRssAnon:\t    2048 kB\n";

    #[test]
    fn parses_rss_and_peak() {
        assert_eq!(
            parse_status(STATUS),
            Some(MemStats {
                rss_kib: 6348,
                peak_kib: 7168
            })
        );
    }

    #[test]
    fn missing_fields_give_none() {
        assert_eq!(parse_status("Name:\tkthreadd\nVmHWM:\t 1 kB\n"), None);
        assert_eq!(parse_status(""), None);
    }

    #[test]
    fn reads_own_status_on_linux() {
        if cfg!(target_os = "linux") {
            let stats = read().expect("/proc/self/status");
            assert!(stats.rss_kib > 0 && stats.peak_kib >= stats.rss_kib);
        }
    }

    #[test]
    fn describes_growth_and_shrinkage() {
        let base = MemStats {
            rss_kib: 6144,
            peak_kib: 6144,
        };
        let grown = MemStats {
            rss_kib: 7168,
            peak_kib: 7168,
        };
        assert_eq!(
            describe(grown, base),
            "memory: rss 7.0 MiB, peak 7.0 MiB, +1.0 MiB since start"
        );
        let shrunk = MemStats {
            rss_kib: 5632,
            peak_kib: 7168,
        };
        assert_eq!(
            describe(shrunk, base),
            "memory: rss 5.5 MiB, peak 7.0 MiB, -0.5 MiB since start"
        );
    }
}
