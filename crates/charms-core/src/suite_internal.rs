//! Internal part of the benchmark suite: the concurrent workload with the test-build counters, and the allocator
//! overhead comparison. Test-only and ignored by default. Nothing here adds public API.
//!
//! Run (latency, system allocator; the default test build):
//!   SUITE_OUT=<dir> SUITE_ROWS=100000 SUITE_SECS=10 SUITE_WARMUP=3 \
//!   cargo test --release -p charms-core suite_internal -- --ignored --nocapture
//!
//! Run (heap counting on or off, same binary; needs the `bench-heap` feature):
//!   BENCH_HEAP_COUNTING=1|0 SUITE_OUT=<dir> ... cargo test --release -p charms-core --features bench-heap suite_internal -- --ignored --nocapture
//!
//! Each case is one JSON line in `<SUITE_OUT>/internal.jsonl`. `counting` records the switch, and `heap_available`
//! says whether the heap readings are real.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::{Value, json};

use crate::bench_search::{self, Config, Report};

const DIM: usize = 384;

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_f64(name: &str, default: f64) -> f64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn out_dir() -> PathBuf {
    let dir = std::env::var("SUITE_OUT").expect("SUITE_OUT names the results directory");
    fs::create_dir_all(&dir).expect("create the results directory");
    PathBuf::from(dir)
}

fn command_text(program: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(program).args(args).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn append(dir: &Path, record: &Value) {
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("internal.jsonl"))
        .expect("open internal.jsonl");
    writeln!(f, "{record}").expect("write a record");
}

fn ms(sample: &mut [u64], p: f64) -> Value {
    let x = bench_search::percentile_ms(sample, p);
    if x.is_nan() { Value::Null } else { json!(x) }
}

fn mean_ms(total_ns: u64, n: u64) -> Value {
    if n == 0 {
        Value::Null
    } else {
        json!(total_ns as f64 / n as f64 / 1e6)
    }
}

fn lock_summary(r: &Report) -> Value {
    let mut out = serde_json::Map::new();
    for op in [
        "add_stage",
        "add_commit",
        "delete_stage",
        "delete_commit",
        "swap",
    ] {
        let of: Vec<&crate::LockEvent> = r.lock_events.iter().filter(|e| e.op == op).collect();
        if of.is_empty() {
            continue;
        }
        let w: Vec<u64> = of.iter().map(|e| e.wait_ns).collect();
        let mut h: Vec<u64> = of.iter().map(|e| e.hold_ns).collect();
        out.insert(
            op.to_string(),
            json!({
                "n": of.len(),
                "wait_ms_p50": ms(&mut w.clone(), 0.5),
                "hold_ms_p50": ms(&mut h.clone(), 0.5),
                "hold_ms_max": ms(&mut h, 1.0),
            }),
        );
    }
    Value::Object(out)
}

/// The counting switch for this process, from `BENCH_HEAP_COUNTING`, set before any measured work.
fn counting_switch() -> Value {
    #[cfg(feature = "bench-heap")]
    {
        let on = std::env::var("BENCH_HEAP_COUNTING")
            .map(|v| v != "0")
            .unwrap_or(true);
        crate::heap::set_counting(on);
        json!(on)
    }
    #[cfg(not(feature = "bench-heap"))]
    {
        json!(null)
    }
}

fn concurrent_case(group: &str, case: &str, cfg: &Config, seed: u64, counting: &Value) -> Value {
    crate::phase::phase(&format!("start:{group}:{case}"));
    let r = bench_search::run(cfg);
    crate::phase::phase(&format!("end:{group}:{case}"));
    let wall = r.wall_secs;
    let mut search = r.search_ns.clone();
    let mut write = r.write_ns.clone();
    let groups = r.sync_groups;
    json!({
        "suite": "internal",
        "group": group,
        "case": case,
        "params": {
            "rows": cfg.live, "dim": cfg.dim, "readers": cfg.readers, "writers": cfg.writers,
            "batch": cfg.batch, "top_k": cfg.top_k, "measured_secs": cfg.secs,
            "warmup_secs": cfg.warmup_secs, "seed": seed,
        },
        "heap": {
            "counting_switch": counting,
            "heap_available": r.heap_available,
            "heap_base_bytes_relative": 0,
            "heap_peak_above_base_bytes": if r.heap_available { json!(r.peak_heap - r.base_heap) } else { Value::Null },
            "heap_after_above_base_bytes": if r.heap_available { json!(r.heap_at_stop - r.base_heap) } else { Value::Null },
            "allocations_per_search": if r.heap_available { json!(r.allocs as f64 / r.search_ns.len().max(1) as f64) } else { Value::Null },
        },
        "metrics": {
            "search_n": r.search_ns.len(),
            "search_per_s": r.search_ns.len() as f64 / wall,
            "search_ms_p50": ms(&mut search.clone(), 0.50),
            "search_ms_p95": ms(&mut search.clone(), 0.95),
            "search_ms_p99": ms(&mut search, 0.99),
            "writer_batches": r.write_ns.len(),
            "writer_batches_per_s": r.write_ns.len() as f64 / wall,
            "writer_rows_per_s": r.write_ns.len() as f64 * cfg.batch as f64 / wall,
            "writer_ms_p50": ms(&mut write.clone(), 0.50),
            "writer_ms_p95": ms(&mut write.clone(), 0.95),
            "writer_ms_p99": ms(&mut write, 0.99),
            "sync_groups": groups,
            "writes_per_group": r.synced_writes as f64 / groups.max(1) as f64,
            "group_size_histogram": r.group_writes.iter().enumerate().filter(|(_, c)| **c > 0)
                .map(|(i, c)| json!({"size": i + 1, "groups": c})).collect::<Vec<_>>(),
            "writer_announcements_from_write_holds": r.writer_announcements,
            "read_acquisitions": r.read_acquisitions,
            "read_acquire_mean_ms": mean_ms(r.read_acquire_total_ns, r.read_acquisitions),
            "gate_blocked_reads_test_build_counter": r.gate_blocked_reads,
            "search_retries": r.retries,
            "lock_events": lock_summary(&r),
        },
    })
}

fn concurrency(dir: &Path, rows: u64, secs: f64, warmup: f64, seed: u64, counting: &Value) {
    // SUITE_CASE=<name> runs one case only, for the allocator comparison.
    let only = std::env::var("SUITE_CASE").ok();
    let want = |name: &str| only.as_deref().is_none_or(|c| c == name);
    let base = Config {
        live: rows,
        dim: DIM,
        batch: 1000,
        top_k: 10,
        secs,
        warmup_secs: warmup,
        ..Config::default()
    };
    for (name, readers, writers) in [
        ("1R1W", 1, 1),
        ("8R1W", 8, 1),
        ("8R4W", 8, 4),
        ("16R4W", 16, 4),
    ] {
        if want(name) {
            let cfg = Config {
                readers,
                writers,
                ..base.clone()
            };
            append(
                dir,
                &concurrent_case("concurrency", name, &cfg, seed, counting),
            );
        }
    }
    // Writers only, one row per write: group sizes with no readers competing for the lock.
    for (name, writers) in [("0R4W_batch1", 4), ("0R8W_batch1", 8)] {
        if want(name) {
            let cfg = Config {
                readers: 0,
                writers,
                batch: 1,
                ..base.clone()
            };
            append(
                dir,
                &concurrent_case("group_commit", name, &cfg, seed, counting),
            );
        }
    }
}

/// Entry point. Ignored by default; run only with the commands in the module documentation.
#[test]
#[ignore = "benchmark suite: run with --ignored --nocapture, see the module documentation"]
fn suite_internal() {
    let dir = out_dir();
    let rows = env_u64("SUITE_ROWS", 100_000);
    let secs = env_f64("SUITE_SECS", 10.0);
    let warmup = env_f64("SUITE_WARMUP", 3.0);
    let seed = env_u64("SUITE_SEED", 42);
    let counting = counting_switch();
    let env = json!({
        "process": "internal (test build, library counters)",
        "counting_switch": counting,
        "heap_feature": cfg!(feature = "bench-heap"),
        "commit": command_text("git", &["rev-parse", "HEAD"]),
        "working_tree_dirty": command_text("git", &["status", "--porcelain"]).map(|s| !s.is_empty()),
        "rustc": command_text("rustc", &["-V"]),
    });
    append(
        &dir,
        &json!({"type": "run", "environment": env, "rows": rows, "secs": secs, "warmup": warmup}),
    );
    concurrency(&dir, rows, secs, warmup, seed, &counting);
}
