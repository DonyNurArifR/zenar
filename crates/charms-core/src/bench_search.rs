//! Concurrent search and write workload, run against the production code. Test-only and ignored by default.
//!
//! Run one configuration:
//!   BATCH=1000 READERS=8 WRITERS=1 TOP_K=10 LIVE=200000 SECS=5 \
//!   cargo test --release -p charms-core bench_search_workload -- --ignored --nocapture
//!
//! Reports the search and writer latency percentiles, the peak heap above the heap at the end of the window (the
//! transient allocation), allocations per search, and how many searches retried with the full over-fetch.
//!
//! The workload is also callable from `suite_internal` (the benchmark suite), through `run`, so both report the same
//! measurements. Test-only, like the rest of this module.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crate::Record;
use crate::database::VectorDB;
use crate::value::MetaValue;

/// Heap readings. Real values only when the `bench-heap` feature is on; zeros otherwise, and `heap_available` says so.
#[cfg(feature = "bench-heap")]
mod heap_probe {
    pub fn current() -> isize {
        crate::heap::current()
    }
    pub fn peak() -> isize {
        crate::heap::peak()
    }
    pub fn reset_peak() {
        crate::heap::reset_peak()
    }
    pub fn allocations() -> u64 {
        crate::heap::allocations()
    }
    pub fn allocated_bytes() -> u64 {
        crate::heap::allocated_bytes()
    }
    pub const AVAILABLE: bool = true;
}

#[cfg(not(feature = "bench-heap"))]
mod heap_probe {
    pub fn current() -> isize {
        0
    }
    pub fn peak() -> isize {
        0
    }
    pub fn reset_peak() {}
    pub fn allocations() -> u64 {
        0
    }
    pub fn allocated_bytes() -> u64 {
        0
    }
    pub const AVAILABLE: bool = false;
}

fn env_num(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn vector(id: u64, dim: usize) -> Vec<f32> {
    let mut s = id.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..dim)
        .map(|_| {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            (s % 2000) as f32 / 1000.0 - 1.0
        })
        .collect()
}

fn record(id: u64, dim: usize) -> Record {
    Record {
        id,
        vector: vector(id, dim),
        text: "doc".into(),
        metadata: vec![
            (
                "tenant".into(),
                MetaValue::Text(if id.is_multiple_of(2) { "A" } else { "B" }.into()),
            ),
            ("price".into(), MetaValue::Float((id % 1000) as f64)),
        ],
    }
}

/// One configuration of the concurrent workload. The defaults match `bench_search_workload` without environment
/// variables.
#[derive(Clone, Debug)]
pub(crate) struct Config {
    pub live: u64,
    pub dim: usize,
    pub readers: usize,
    pub writers: usize,
    pub batch: u64,
    pub top_k: usize,
    /// Measured window, in seconds, after the warm-up.
    pub secs: f64,
    /// Seconds of load before the measured window. Latencies in the warm-up are discarded.
    pub warmup_secs: f64,
    /// HOT=h: readers search h fixed vectors, and every written vector is one of them.
    pub hot: Option<u64>,
    /// A deleter removes the rows of the writers as they are acknowledged, so compactions run.
    pub deletes: bool,
    /// Deletes `burst_fraction` of the seed rows at the start of the measured window, so the first compaction is due at
    /// once.
    pub burst: bool,
    pub burst_fraction: f64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            live: 200_000,
            dim: 64,
            readers: 8,
            writers: 1,
            batch: 1000,
            top_k: 10,
            secs: 5.0,
            warmup_secs: 0.0,
            hot: None,
            deletes: false,
            burst: false,
            burst_fraction: 0.8,
        }
    }
}

/// The measurements of one run. Latencies are in nanoseconds, one entry per completed call in the measured window.
#[derive(Debug)]
pub(crate) struct Report {
    pub search_ns: Vec<u64>,
    pub write_ns: Vec<u64>,
    pub wall_secs: f64,
    /// Heap readings, in bytes, relative to the start of the measured window. Zero unless `bench-heap` is on.
    pub heap_available: bool,
    pub base_heap: isize,
    pub peak_heap: isize,
    pub heap_at_stop: isize,
    pub allocs: u64,
    pub alloc_bytes: u64,
    pub retries: u64,
    pub sync_groups: u64,
    pub synced_writes: u64,
    /// `group_writes[i]` counts the synced groups with `i + 1` writes, as `Collection::write_stats` reports them.
    pub group_writes: [u64; crate::GROUP_BUCKETS],
    pub write_holds: u64,
    pub write_hold_total_ns: u64,
    /// Shared acquisitions of the state lock by readers in the window. Every search takes one, whether or not it
    /// waited, so this counts acquisitions, not waits.
    pub read_acquisitions: u64,
    /// Total time spent acquiring the state lock for reads, over every acquisition in the window.
    pub read_acquire_total_ns: u64,
    /// Readers that found the admission gate closed (a writer announced) and waited there. Test-build counter only,
    /// not in the public API; zero when the counter is unavailable.
    pub gate_blocked_reads: u64,
    /// Writer announcements in the window. Equal to the exclusive holds by writes (`write_holds`), since each write
    /// takes the lock once.
    pub writer_announcements: u64,
    pub lock_events: Vec<crate::LockEvent>,
    pub deleted_rows: u64,
    pub compactions_swapped: usize,
}

fn database_dir(tag: &str) -> std::path::PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("charms-bench-{tag}-{}-{n}", std::process::id()))
}

/// Heap bytes allocated right now (zero unless `bench-heap` is on).
pub(crate) fn heap_now() -> isize {
    heap_probe::current()
}

/// The highest heap level since the last `reset_heap_peak` (zero unless `bench-heap` is on).
pub(crate) fn heap_peak() -> isize {
    heap_probe::peak()
}

/// Starts a new peak at the current heap level.
pub(crate) fn reset_heap_peak() {
    heap_probe::reset_peak()
}

/// Whether the heap counters are live in this build.
pub(crate) const HEAP_AVAILABLE: bool = heap_probe::AVAILABLE;

/// Milliseconds at the given quantile (nearest rank) of a sample of nanoseconds. NaN for an empty sample.
pub(crate) fn percentile_ms(v: &mut [u64], p: f64) -> f64 {
    if v.is_empty() {
        return f64::NAN;
    }
    v.sort_unstable();
    v[((v.len() as f64 - 1.0) * p).round() as usize] as f64 / 1e6
}

/// Runs one configuration of the concurrent workload: search under concurrent writes.
pub(crate) fn run(cfg: &Config) -> Report {
    let (live, dim, batch, top_k) = (cfg.live, cfg.dim, cfg.batch, cfg.top_k);
    let hot = cfg.hot;
    let dir = database_dir("search");
    let _ = std::fs::remove_dir_all(&dir);
    let db = VectorDB::open(&dir).unwrap();
    let col = db.create_collection("c", Some(dim), 4).unwrap();
    let mut next = 0u64;
    while next < live {
        let recs: Vec<Record> = (next..(next + 1000).min(live))
            .map(|i| record(i, dim))
            .collect();
        col.add_many(&recs).unwrap();
        next += 1000;
    }
    db.flush().unwrap();
    thread::sleep(Duration::from_millis(500));

    let stop = Arc::new(AtomicBool::new(false));
    let measuring = Arc::new(AtomicBool::new(false));
    let written = Arc::new(AtomicU64::new(10_000_000));
    let reader_handles: Vec<_> = (0..cfg.readers)
        .map(|r| {
            let (col, stop, measuring) =
                (Arc::clone(&col), Arc::clone(&stop), Arc::clone(&measuring));
            thread::spawn(move || {
                let mut lat = Vec::new();
                let mut i = r as u64;
                while !stop.load(Ordering::Relaxed) {
                    let q = vector(hot.map_or(i, |h| i % h) * 7919 + 1, dim);
                    let t = Instant::now();
                    col.search(&q, top_k, None).unwrap();
                    if measuring.load(Ordering::Relaxed) {
                        lat.push(t.elapsed().as_nanos() as u64);
                    }
                    i += 1;
                }
                lat
            })
        })
        .collect();
    let writer_handles: Vec<_> = (0..cfg.writers)
        .map(|w| {
            let (col, stop, written, measuring) = (
                Arc::clone(&col),
                Arc::clone(&stop),
                Arc::clone(&written),
                Arc::clone(&measuring),
            );
            thread::spawn(move || {
                let mut lat = Vec::new();
                let mut id = 10_000_000u64 * (w as u64 + 1);
                while !stop.load(Ordering::Relaxed) {
                    let recs: Vec<Record> = (id..id + batch)
                        .map(|i| {
                            let mut r = record(i, dim);
                            if let Some(h) = hot {
                                r.vector = vector((i % h) * 7919 + 1, dim);
                            }
                            r
                        })
                        .collect();
                    let t = Instant::now();
                    col.add_many(&recs).unwrap();
                    if measuring.load(Ordering::Relaxed) {
                        lat.push(t.elapsed().as_nanos() as u64);
                    }
                    id += batch;
                    if w == 0 {
                        written.store(id, Ordering::Relaxed);
                    }
                }
                lat
            })
        })
        .collect();
    let deleter = cfg.deletes.then(|| {
        let (col, stop, written, measuring) = (
            Arc::clone(&col),
            Arc::clone(&stop),
            Arc::clone(&written),
            Arc::clone(&measuring),
        );
        let (burst, burst_fraction) = (cfg.burst, cfg.burst_fraction);
        thread::spawn(move || {
            let mut removed = 0u64;
            if burst {
                while !measuring.load(Ordering::Relaxed) {
                    thread::sleep(Duration::from_millis(5));
                }
                let seed_end = (live as f64 * burst_fraction) as u64;
                let mut at = 0u64;
                while at < seed_end {
                    let end = (at + 1000).min(seed_end);
                    let ids: Vec<u64> = (at..end).collect();
                    removed += col.delete_many(&ids).unwrap_or(0) as u64;
                    at = end;
                }
            }
            let mut next = 10_000_000u64;
            while !stop.load(Ordering::Relaxed) {
                let high = written.load(Ordering::Relaxed);
                let end = (next + 1000).min(high);
                if end > next {
                    let ids: Vec<u64> = (next..end).collect();
                    removed += col.delete_many(&ids).unwrap_or(0) as u64;
                    next = end;
                }
                thread::sleep(Duration::from_millis(20));
            }
            removed
        })
    });

    // Warm-up: the load runs, nothing is measured.
    thread::sleep(Duration::from_secs_f64(cfg.warmup_secs));
    // Measured window: every counter is read as a delta from here.
    col.set_lock_trace(true);
    let ws0 = col.write_stats();
    let retries0 = col.search_retry_count();
    let gate0 = col.gate_waits();
    let base = heap_now();
    reset_heap_peak();
    let allocs0 = heap_probe::allocations();
    let bytes0 = heap_probe::allocated_bytes();
    let wall0 = Instant::now();
    measuring.store(true, Ordering::Relaxed);
    thread::sleep(Duration::from_secs_f64(cfg.secs));
    let peak = heap_peak();
    let heap_at_stop = heap_now();
    measuring.store(false, Ordering::Relaxed);
    stop.store(true, Ordering::Relaxed);
    let search_ns: Vec<u64> = reader_handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();
    let write_ns: Vec<u64> = writer_handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();
    let wall_secs = wall0.elapsed().as_secs_f64();
    let deleted_rows = deleter.map_or(0, |d| d.join().unwrap());
    let ws1 = col.write_stats();
    let events = col.take_lock_trace();
    col.set_lock_trace(false);
    let allocs = heap_probe::allocations() - allocs0;
    let alloc_bytes = heap_probe::allocated_bytes() - bytes0;
    let mut group_writes = [0u64; crate::GROUP_BUCKETS];
    for (i, out) in group_writes.iter_mut().enumerate() {
        *out = ws1.group_writes[i] - ws0.group_writes[i];
    }
    let report = Report {
        search_ns,
        write_ns,
        wall_secs,
        heap_available: HEAP_AVAILABLE,
        base_heap: base,
        peak_heap: peak,
        heap_at_stop,
        allocs,
        alloc_bytes,
        retries: col.search_retry_count() - retries0,
        sync_groups: ws1.sync_groups - ws0.sync_groups,
        synced_writes: ws1.synced_writes - ws0.synced_writes,
        group_writes,
        write_holds: ws1.write_holds - ws0.write_holds,
        write_hold_total_ns: ws1.write_hold_total_ns - ws0.write_hold_total_ns,
        read_acquisitions: ws1.read_waits - ws0.read_waits,
        read_acquire_total_ns: ws1.read_wait_total_ns - ws0.read_wait_total_ns,
        gate_blocked_reads: col.gate_waits() - gate0,
        writer_announcements: ws1.write_holds - ws0.write_holds,
        compactions_swapped: events.iter().filter(|e| e.op == "swap").count(),
        lock_events: events,
        deleted_rows,
    };
    drop(col);
    drop(db);
    std::fs::remove_dir_all(&dir).ok();
    report
}

/// The workload: search under concurrent writes. Configured by environment variables.
#[test]
#[ignore = "benchmark: run with --ignored --nocapture"]
fn bench_search_workload() {
    let defaults = Config::default();
    let cfg = Config {
        live: env_num("LIVE", defaults.live),
        dim: env_num("DIM", 64) as usize,
        readers: env_num("READERS", 8) as usize,
        writers: env_num("WRITERS", 1) as usize,
        batch: env_num("BATCH", 1000),
        top_k: env_num("TOP_K", 10) as usize,
        secs: env_num("SECS", 5) as f64,
        warmup_secs: 0.0,
        hot: std::env::var("HOT")
            .ok()
            .and_then(|v| v.parse::<u64>().ok()),
        deletes: env_num("DELETES", 0) > 0,
        burst: env_num("BURST", 0) > 0,
        burst_fraction: 0.8,
    };
    let r = run(&cfg);
    print_report(&cfg, &r);
}

fn print_report(cfg: &Config, r: &Report) {
    let (batch, readers, writers, top_k, live, secs) = (
        cfg.batch,
        cfg.readers,
        cfg.writers,
        cfg.top_k,
        cfg.live,
        cfg.secs,
    );
    let wall = r.wall_secs;
    let mut search = r.search_ns.clone();
    let mut write = r.write_ns.clone();
    let n = search.len().max(1) as f64;
    let mb = |b: isize| b as f64 / (1024.0 * 1024.0);
    let groups = r.sync_groups;
    let grouped = r.synced_writes;
    let mean_ms = |total: u64, n: u64| total as f64 / n.max(1) as f64 / 1e6;
    println!(
        "bench_search batch {batch} readers {readers} writers {writers} top_k {top_k} live {live} secs {secs}"
    );
    println!(
        "  search {:.0}/s  p50 {:.3}  p95 {:.3}  p99 {:.3} ms  (n {})",
        search.len() as f64 / wall,
        percentile_ms(&mut search.clone(), 0.50),
        percentile_ms(&mut search.clone(), 0.95),
        percentile_ms(&mut search, 0.99),
        n as u64
    );
    println!(
        "  writer {:.1} batches/s ({:.0} rows/s)  p50 {:.2}  p95 {:.2}  p99 {:.2} ms",
        write.len() as f64 / wall,
        write.len() as f64 * batch as f64 / wall,
        percentile_ms(&mut write.clone(), 0.50),
        percentile_ms(&mut write.clone(), 0.95),
        percentile_ms(&mut write, 0.99)
    );
    println!(
        "  transient {:.1} MB (peak {:+.1} MB over base, heap at stop {:+.1} MB)",
        mb(r.peak_heap - r.heap_at_stop),
        mb(r.peak_heap - r.base_heap),
        mb(r.heap_at_stop) - mb(r.base_heap)
    );
    println!(
        "  per search: {:.0} allocations, {:.0} bytes; retries {} ({:.3}% of searches)",
        r.allocs as f64 / n,
        r.alloc_bytes as f64 / n,
        r.retries,
        100.0 * r.retries as f64 / n
    );
    println!(
        "  groups: {groups} syncs, {:.2} writes per group; state lock held by writes {} times (mean {:.3} ms); read acquisitions {} (mean acquire {:.3} ms)",
        grouped as f64 / groups.max(1) as f64,
        r.write_holds,
        mean_ms(r.write_hold_total_ns, r.write_holds),
        r.read_acquisitions,
        mean_ms(r.read_acquire_total_ns, r.read_acquisitions)
    );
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
        let mut w: Vec<u64> = of.iter().map(|e| e.wait_ns).collect();
        let mut h: Vec<u64> = of.iter().map(|e| e.hold_ns).collect();
        println!(
            "  lock {op:<13} n {:>5}  wait p50 {:.3} p95 {:.3} max {:.3} ms  hold p50 {:.3} max {:.3} ms",
            of.len(),
            percentile_ms(&mut w.clone(), 0.5),
            percentile_ms(&mut w.clone(), 0.95),
            percentile_ms(&mut w, 1.0),
            percentile_ms(&mut h.clone(), 0.5),
            percentile_ms(&mut h, 1.0)
        );
    }
    if cfg.deletes {
        println!(
            "  deleted rows: {}; compactions swapped: {}",
            r.deleted_rows, r.compactions_swapped
        );
    }
}

/// Checks that the counters balance: allocation, reallocation and release of known sizes return the total to its
/// starting value, and the peak equals the largest live size. Run with one test thread, so that no other test
/// allocates during the check: `--features bench-heap heap_counters_balance -- --ignored --test-threads=1`.
#[cfg(feature = "bench-heap")]
#[test]
#[ignore = "heap accounting check: run with --test-threads=1"]
fn heap_counters_balance() {
    use crate::heap;
    heap::set_counting(true);
    let base = heap::current();
    let mut v: Vec<u8> = Vec::with_capacity(1000);
    assert_eq!(heap::current() - base, 1000, "allocation is counted");
    v.resize(100_000, 1);
    assert_eq!(
        heap::current() - base,
        100_000,
        "reallocation replaces the old size"
    );
    drop(v);
    assert_eq!(
        heap::current(),
        base,
        "release returns the total to its start"
    );
    heap::reset_peak();
    let w: Vec<u8> = vec![7; 500_000];
    drop(w);
    assert_eq!(
        heap::peak() - base,
        500_000,
        "peak is the largest live size"
    );
    assert_eq!(heap::current(), base, "a second release also balances");
}
