//! Process memory markers for the peak-RSS investigation. Each call appends one JSON line to the file named by
//! `SUITE_PHASE_LOG`. When the variable is not set, the call does nothing, so normal runs are unaffected. Shared by the
//! suite example and the library's test build through `#[path]` includes.

use std::fs::OpenOptions;
use std::io::Write;
use std::process::Command;

use serde_json::json;

/// Records the memory of this process at a named point: OS RSS, thread count, and the counted heap when the
/// `bench-heap` feature is on (null otherwise).
pub fn phase(name: &str) {
    let Ok(path) = std::env::var("SUITE_PHASE_LOG") else {
        return;
    };
    let pid = std::process::id().to_string();
    let rss_kib = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .ok()
        .and_then(|o| {
            String::from_utf8_lossy(&o.stdout)
                .trim()
                .parse::<u64>()
                .ok()
        });
    let threads = Command::new("ps")
        .args(["-M", "-p", &pid])
        .output()
        .ok()
        .map(|o| {
            String::from_utf8_lossy(&o.stdout)
                .lines()
                .count()
                .saturating_sub(1)
        });
    let t_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    #[cfg(feature = "bench-heap")]
    let (heap, heap_peak) = (json!(crate::heap::current()), json!(crate::heap::peak()));
    #[cfg(not(feature = "bench-heap"))]
    let (heap, heap_peak) = (json!(null), json!(null));
    let line = json!({
        "t_ms": t_ms, "phase": name,
        "rss_bytes": rss_kib.map(|k| k * 1024), "threads": threads,
        "heap_bytes": heap, "heap_peak_bytes": heap_peak,
    });
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .expect("open the phase log");
    writeln!(f, "{line}").expect("write the phase log");
}
