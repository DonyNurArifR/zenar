//! Diagnostic for memory retained across open/close cycles. Benchmark-only; not part of the public API.
//!
//! One process per experiment. Modes:
//!   reopen           build a database, then per cycle: open, one search, drop the results, collection and database
//!   reopen_nosearch  as reopen, but open, count, drop (the persistence case's reopen loop)
//!   control          one open kept for every cycle, one search per cycle, never dropped
//!   idle             one open kept for every cycle, no operations; sleeps the same interval as a reopen cycle
//!   turbovec         build a database, then per cycle: load its vector file with `IdMapIndex::load` and drop it. No Charms
//!                    database object, collection or document store is involved.
//!   synthetic        no database. Per cycle: allocate blocks of the given sizes, touch every page, free them in the
//!                    given order. Pure allocator replay of an allocation pattern.
//!
//! The global allocator forwards every call to the system allocator and keeps counters around it: live bytes, peak
//! bytes, and the allocations of at least 1 MiB ("large"). During cycle 1 it also logs each large allocation: its
//! pointer, size, and the event numbers of its allocation and free, plus the return addresses of its call stack (up
//! to FRAMES). `atos` turns the addresses into symbols (see the analysis script). The logging does not allocate.
//!
//!   cargo run --release -p charms-core --example memdiag -- --mode reopen --rows 100000 --cycles 50 --out DIR

#![allow(dead_code)]

// memdiag measures with its own allocator (`track` below), so the suite's shared heap counters are not used here.
// The stub only satisfies the suite helpers this example compiles; every reading is zero.
#[cfg(feature = "bench-heap")]
#[allow(dead_code)]
mod heap {
    pub fn counting() -> bool {
        false
    }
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
}

#[allow(dead_code)]
#[path = "suite/common.rs"]
mod common;

mod track {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::ffi::c_void;
    use std::os::raw::c_int;
    use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicU64, AtomicUsize, Ordering::Relaxed};

    unsafe extern "C" {
        fn backtrace(buffer: *mut *mut c_void, size: c_int) -> c_int;
    }

    /// Allocations at least this large are counted separately and logged.
    pub const LARGE: usize = 1 << 20;
    /// Capacity of the allocation log.
    pub const LOG_LEN: usize = 256;
    /// Return addresses kept per logged allocation.
    pub const FRAMES: usize = 14;

    pub struct Track;

    static LIVE: AtomicIsize = AtomicIsize::new(0);
    static PEAK: AtomicIsize = AtomicIsize::new(0);
    static LARGE_LIVE: AtomicIsize = AtomicIsize::new(0);
    static LARGE_ALLOCS: AtomicU64 = AtomicU64::new(0);
    static LARGE_BYTES: AtomicU64 = AtomicU64::new(0);

    static LOGGING: AtomicBool = AtomicBool::new(false);
    static IN_HOOK: AtomicBool = AtomicBool::new(false);
    static EVENT: AtomicUsize = AtomicUsize::new(0);
    static LOG_NEXT: AtomicUsize = AtomicUsize::new(0);
    // A const used only as the initial value of the statics below; each array element is a fresh atomic.
    #[allow(clippy::declare_interior_mutable_const)]
    const Z: AtomicUsize = AtomicUsize::new(0);
    static LOG_PTR: [AtomicUsize; LOG_LEN] = [Z; LOG_LEN];
    static LOG_SIZE: [AtomicUsize; LOG_LEN] = [Z; LOG_LEN];
    static LOG_ALLOC_EV: [AtomicUsize; LOG_LEN] = [Z; LOG_LEN];
    static LOG_FREE_EV: [AtomicUsize; LOG_LEN] = [Z; LOG_LEN];
    static LOG_FRAMES: [[AtomicUsize; FRAMES]; LOG_LEN] =
        [const { [const { AtomicUsize::new(0) }; FRAMES] }; LOG_LEN];

    fn record_alloc(size: usize, ptr: *mut u8) {
        if !LOGGING.load(Relaxed) || IN_HOOK.swap(true, Relaxed) {
            return;
        }
        let ev = EVENT.fetch_add(1, Relaxed) + 1;
        let i = LOG_NEXT.fetch_add(1, Relaxed);
        if i < LOG_LEN {
            LOG_PTR[i].store(ptr as usize, Relaxed);
            LOG_SIZE[i].store(size, Relaxed);
            LOG_ALLOC_EV[i].store(ev, Relaxed);
            LOG_FREE_EV[i].store(0, Relaxed);
            let mut buf = [std::ptr::null_mut::<c_void>(); FRAMES];
            // SAFETY: `buf` has room for FRAMES pointers. The IN_HOOK guard stops the allocations that backtrace may make
            // from being logged again.
            let n = unsafe { backtrace(buf.as_mut_ptr(), FRAMES as c_int) };
            for (k, slot) in LOG_FRAMES[i].iter().enumerate() {
                let addr = if (k as c_int) < n { buf[k] as usize } else { 0 };
                slot.store(addr, Relaxed);
            }
        }
        IN_HOOK.store(false, Relaxed);
    }

    fn record_free(ptr: *mut u8) {
        if !LOGGING.load(Relaxed) || IN_HOOK.swap(true, Relaxed) {
            return;
        }
        let p = ptr as usize;
        let n = LOG_NEXT.load(Relaxed).min(LOG_LEN);
        for i in (0..n).rev() {
            if LOG_PTR[i].load(Relaxed) == p && LOG_FREE_EV[i].load(Relaxed) == 0 {
                let ev = EVENT.fetch_add(1, Relaxed) + 1;
                LOG_FREE_EV[i].store(ev, Relaxed);
                break;
            }
        }
        IN_HOOK.store(false, Relaxed);
    }

    fn add(size: usize, ptr: *mut u8) {
        let now = LIVE.fetch_add(size as isize, Relaxed) + size as isize;
        PEAK.fetch_max(now, Relaxed);
        if size >= LARGE {
            LARGE_LIVE.fetch_add(1, Relaxed);
            LARGE_ALLOCS.fetch_add(1, Relaxed);
            LARGE_BYTES.fetch_add(size as u64, Relaxed);
            record_alloc(size, ptr);
        }
    }

    fn sub(size: usize, ptr: *mut u8) {
        LIVE.fetch_sub(size as isize, Relaxed);
        if size >= LARGE {
            LARGE_LIVE.fetch_sub(1, Relaxed);
            record_free(ptr);
        }
    }

    // SAFETY: every method forwards to the system allocator with the same arguments and returns its result unchanged.
    // The counters are updated only after a successful call, and only with the sizes the caller passed.
    unsafe impl GlobalAlloc for Track {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let p = unsafe { System.alloc(layout) };
            if !p.is_null() {
                add(layout.size(), p);
            }
            p
        }
        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            let p = unsafe { System.alloc_zeroed(layout) };
            if !p.is_null() {
                add(layout.size(), p);
            }
            p
        }
        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            sub(layout.size(), ptr);
            unsafe { System.dealloc(ptr, layout) }
        }
        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            let p = unsafe { System.realloc(ptr, layout, new_size) };
            if !p.is_null() {
                sub(layout.size(), ptr);
                add(new_size, p);
            }
            p
        }
    }

    pub fn live() -> isize {
        LIVE.load(Relaxed)
    }
    pub fn peak() -> isize {
        PEAK.load(Relaxed)
    }
    pub fn reset_peak() {
        PEAK.store(LIVE.load(Relaxed), Relaxed);
    }
    pub fn large_live() -> isize {
        LARGE_LIVE.load(Relaxed)
    }
    pub fn large_allocs() -> u64 {
        LARGE_ALLOCS.load(Relaxed)
    }
    pub fn large_bytes() -> u64 {
        LARGE_BYTES.load(Relaxed)
    }

    /// Starts a new allocation log. Entries from before are discarded.
    pub fn log_start() {
        LOG_NEXT.store(0, Relaxed);
        EVENT.store(0, Relaxed);
        LOGGING.store(true, Relaxed);
    }
    pub fn log_stop() {
        LOGGING.store(false, Relaxed);
    }

    pub struct Entry {
        pub ptr: usize,
        pub size: usize,
        pub alloc_ev: usize,
        /// 0 while the block is still allocated.
        pub free_ev: usize,
        pub frames: Vec<usize>,
    }

    pub fn entries() -> Vec<Entry> {
        let n = LOG_NEXT.load(Relaxed).min(LOG_LEN);
        (0..n)
            .map(|i| Entry {
                ptr: LOG_PTR[i].load(Relaxed),
                size: LOG_SIZE[i].load(Relaxed),
                alloc_ev: LOG_ALLOC_EV[i].load(Relaxed),
                free_ev: LOG_FREE_EV[i].load(Relaxed),
                frames: LOG_FRAMES[i]
                    .iter()
                    .map(|f| f.load(Relaxed))
                    .take_while(|&f| f != 0)
                    .collect(),
            })
            .collect()
    }
    pub fn event() -> usize {
        EVENT.load(Relaxed)
    }
    pub fn log_overflow() -> bool {
        LOG_NEXT.load(Relaxed) > LOG_LEN
    }
}

#[global_allocator]
static GLOBAL: track::Track = track::Track;

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use charms_core::{Record, VectorDB};
use serde_json::{Value, json};

use common::{Kind, dataset_vector, fresh_dir, meta};

struct Args {
    mode: String,
    rows: u64,
    dim: usize,
    seed: u64,
    cycles: u64,
    out: PathBuf,
    sizes: Vec<usize>,
    ops: Option<PathBuf>,
    varied: bool,
    free_fifo: bool,
}

fn parse() -> Args {
    let mut a = Args {
        mode: "reopen".into(),
        rows: 100_000,
        dim: 384,
        seed: 42,
        cycles: 50,
        out: PathBuf::from("memdiag"),
        sizes: Vec::new(),
        ops: None,
        varied: false,
        free_fifo: false,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let val = it.next().unwrap_or_else(|| panic!("{flag} needs a value"));
        match flag.as_str() {
            "--mode" => a.mode = val,
            "--rows" => a.rows = val.parse().expect("rows"),
            "--dim" => a.dim = val.parse().expect("dim"),
            "--seed" => a.seed = val.parse().expect("seed"),
            "--cycles" => a.cycles = val.parse().expect("cycles"),
            "--out" => a.out = PathBuf::from(val),
            "--sizes" => a.sizes = val.split(',').map(|s| s.parse().expect("size")).collect(),
            "--ops" => a.ops = Some(PathBuf::from(val)),
            "--order" => a.varied = val == "varied",
            "--free" => a.free_fifo = val == "fifo",
            other => panic!("unknown flag {other}"),
        }
    }
    assert!(
        matches!(
            a.mode.as_str(),
            "reopen" | "reopen_nosearch" | "control" | "idle" | "turbovec" | "synthetic"
        ),
        "unknown mode {}",
        a.mode
    );
    a
}

struct Snap {
    rss: u64,
    vsz: u64,
    threads: u64,
}

/// OS view of this process. `ps` reports RSS and VSZ in KiB on macOS and Linux.
fn snap() -> Snap {
    let pid = std::process::id().to_string();
    let (rss, vsz) = Command::new("ps")
        .args(["-o", "rss=,vsz=", "-p", &pid])
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .and_then(|s| {
            let mut it = s.split_whitespace();
            Some((
                it.next()?.parse::<u64>().ok()?,
                it.next()?.parse::<u64>().ok()?,
            ))
        })
        .unwrap_or((0, 0));
    // `ps -M` prints one line per thread, after a header.
    let threads = Command::new("ps")
        .args(["-M", "-p", &pid])
        .output()
        .ok()
        .map(|o| {
            String::from_utf8_lossy(&o.stdout)
                .lines()
                .count()
                .saturating_sub(1) as u64
        })
        .unwrap_or(0);
    Snap {
        rss: rss * 1024,
        vsz: vsz * 1024,
        threads,
    }
}

fn vmmap(path: &Path) {
    let pid = std::process::id().to_string();
    if let Ok(o) = Command::new("vmmap").args(["-summary", &pid]).output() {
        let _ = fs::write(path, o.stdout);
    }
}

/// Counter values at one point of the run.
struct Counts {
    live: isize,
    large_live: isize,
    large_allocs: u64,
    large_bytes: u64,
}

fn counts() -> Counts {
    Counts {
        live: track::live(),
        large_live: track::large_live(),
        large_allocs: track::large_allocs(),
        large_bytes: track::large_bytes(),
    }
}

// Eight arguments: the log, the mode, the cycle and phase, the snapshot, the counters, and the counters since the start.
#[allow(clippy::too_many_arguments)]
fn emit(
    log: &mut fs::File,
    a: &Args,
    cycle: u64,
    phase: &str,
    s: &Snap,
    c: &Counts,
    since: &Counts,
    extra: Value,
) {
    let mut line = json!({
        "mode": a.mode, "rows": a.rows, "dim": a.dim, "seed": a.seed, "cycle": cycle, "phase": phase,
        "rss_bytes": s.rss, "vsz_bytes": s.vsz, "threads": s.threads,
        "live_bytes": c.live, "peak_bytes": track::peak(),
        "large_live_blocks": c.large_live,
        "large_allocs_since": c.large_allocs - since.large_allocs,
        "large_bytes_since": c.large_bytes - since.large_bytes,
    });
    if let (Some(obj), Some(extra)) = (line.as_object_mut(), extra.as_object()) {
        for (k, v) in extra {
            obj.insert(k.clone(), v.clone());
        }
    }
    writeln!(log, "{line}").expect("write log");
}

/// The logged large allocations, as JSON. Addresses are hex strings.
fn log_json() -> Value {
    let entries: Vec<Value> = track::entries()
        .into_iter()
        .map(|e| {
            json!({
                "ptr": format!("{:#x}", e.ptr), "size_bytes": e.size,
                "alloc_event": e.alloc_ev, "free_event": e.free_ev,
                "frames": e.frames.iter().map(|f| format!("{f:#x}")).collect::<Vec<_>>(),
            })
        })
        .collect();
    json!({"large_log": entries, "log_events": track::event(), "log_overflow": track::log_overflow()})
}

fn query(seed: u64, q: u64, dim: usize) -> Vec<f32> {
    dataset_vector(Kind::Uniform, false, seed ^ 0x5151_5151, 50 + q, dim, &[])
}

fn build(root: &Path, rows: u64, dim: usize, seed: u64) {
    let db = VectorDB::open(root).expect("open");
    let col = db.create_collection("c", Some(dim), 4).expect("create");
    let mut loaded = 0u64;
    while loaded < rows {
        let end = (loaded + 1000).min(rows);
        let recs: Vec<Record> = (loaded..end)
            .map(|i| Record {
                id: i,
                vector: dataset_vector(Kind::Uniform, false, seed, i, dim, &[]),
                text: "doc".into(),
                metadata: meta(i),
            })
            .collect();
        col.add_many(&recs).expect("add_many");
        loaded = end;
    }
    db.flush().expect("flush");
    drop(col);
    drop(db);
}

fn checkpoint(a: &Args, c: u64) -> bool {
    c == 0 || c.is_multiple_of(10) || c == a.cycles
}

/// Sizes for one cycle. Identical order: the given sizes every cycle. Varied: each size scaled by a deterministic
/// factor between 0.5 and 1.5, which changes per cycle and per block, with the same count.
fn cycle_sizes(a: &Args, c: u64) -> Vec<usize> {
    if !a.varied {
        return a.sizes.clone();
    }
    a.sizes
        .iter()
        .enumerate()
        .map(|(k, &s)| {
            let h = (c.wrapping_mul(2_654_435_761) ^ (k as u64).wrapping_mul(40_503))
                .wrapping_mul(2_246_822_519)
                >> 40;
            let factor = 0.5 + (h % 1000) as f64 / 1000.0;
            ((s as f64 * factor) as usize).max(LARGE_MIN)
        })
        .collect()
}
const LARGE_MIN: usize = 1 << 20;

/// A function whose address locates this executable at runtime, for symbolizing logged return addresses.
#[inline(never)]
fn anchor() -> usize {
    anchor as *const () as usize
}

fn main() {
    let a = parse();
    fs::create_dir_all(a.out.join("vmmap")).expect("out dir");
    fs::write(
        a.out.join("anchor.json"),
        json!({"anchor_runtime": format!("{:#x}", anchor())}).to_string(),
    )
    .expect("anchor");
    let mut log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(a.out.join("memdiag.jsonl"))
        .expect("log");
    let vm = |c: u64| {
        a.out
            .join("vmmap")
            .join(format!("{}-{}-cycle{c:04}.txt", a.mode, a.rows))
    };

    if a.mode == "synthetic" {
        assert!(
            a.ops.is_some() || !a.sizes.is_empty(),
            "synthetic needs --sizes or --ops"
        );
        let base = counts();
        let s0 = snap();
        emit(&mut log, &a, 0, "start", &s0, &base, &base, json!({}));
        vmmap(&vm(0));
        for c in 1..=a.cycles {
            track::reset_peak();
            let before = counts();
            if c == 1 {
                track::log_start();
            }
            if let Some(path) = &a.ops {
                // Exact replay of the logged event sequence of one open: A = allocate, F = free, S = shrink in place.
                let text = fs::read_to_string(path).expect("ops file");
                let mut slots: Vec<Option<Vec<u8>>> = Vec::new();
                for line in text.lines() {
                    let f: Vec<&str> = line.split_whitespace().collect();
                    match f.as_slice() {
                        ["A", id, size] => {
                            let (id, size): (usize, usize) =
                                (id.parse().unwrap(), size.parse().unwrap());
                            if slots.len() <= id {
                                slots.resize_with(id + 1, || None);
                            }
                            let mut v = vec![0u8; size];
                            for page in v.chunks_mut(4096) {
                                page[0] = 1;
                            }
                            slots[id] = Some(v);
                        }
                        ["S", id, size] => {
                            let (id, size): (usize, usize) =
                                (id.parse().unwrap(), size.parse().unwrap());
                            let v = slots[id].as_mut().expect("shrink of a live block");
                            v.truncate(size);
                            v.shrink_to_fit();
                        }
                        ["F", id] => {
                            let id: usize = id.parse().unwrap();
                            slots[id] = None;
                        }
                        _ => panic!("bad op line {line}"),
                    }
                }
            }
            let sizes = if a.ops.is_some() {
                Vec::new()
            } else {
                cycle_sizes(&a, c)
            };
            let mut blocks: Vec<Vec<u8>> = sizes
                .iter()
                .map(|&s| {
                    let mut v = vec![0u8; s];
                    // Touch every page, so that the block is resident as a real buffer would be.
                    for page in v.chunks_mut(4096) {
                        page[0] = 1;
                    }
                    v
                })
                .collect();
            let peak_in_cycle = track::peak();
            if a.free_fifo {
                for b in blocks.drain(..) {
                    drop(b);
                }
            } else {
                while let Some(b) = blocks.pop() {
                    drop(b);
                }
            }
            let s = snap();
            let now = counts();
            let extra = if c == 1 {
                let mut x = log_json();
                x["sizes_requested"] = json!(sizes);
                x["peak_in_cycle_bytes"] = json!(peak_in_cycle);
                x
            } else {
                json!({})
            };
            emit(&mut log, &a, c, "after_step", &s, &now, &before, extra);
            if c == 1 {
                track::log_stop();
            }
            if checkpoint(&a, c) {
                vmmap(&vm(c));
            }
        }
        return;
    }

    let root = fresh_dir(&format!("memdiag-{}-{}", a.mode, a.rows));
    build(&root, a.rows, a.dim, a.seed);

    // Lifecycle boundary 0: everything from the build is dropped.
    let base = counts();
    let s0 = snap();
    emit(
        &mut log,
        &a,
        0,
        "after_build_dropped",
        &s0,
        &base,
        &base,
        json!({}),
    );
    vmmap(&vm(0));

    if a.mode == "turbovec" {
        let index = root.join("vectors").join("c.cvec");
        for c in 1..=a.cycles {
            track::reset_peak();
            let before = counts();
            if c == 1 {
                track::log_start();
            }
            let t = Instant::now();
            let idx = turbovec::IdMapIndex::load(&index).expect("load index");
            let load_ms = t.elapsed().as_secs_f64() * 1e3;
            let s_open = snap();
            let open_counts = counts();
            let len = idx.len();
            emit(
                &mut log,
                &a,
                c,
                "while_open",
                &s_open,
                &open_counts,
                &before,
                json!({"load_ms": load_ms, "index_len": len}),
            );
            drop(idx);
            let s_close = snap();
            let close_counts = counts();
            let extra = if c == 1 { log_json() } else { json!({}) };
            emit(
                &mut log,
                &a,
                c,
                "after_close",
                &s_close,
                &close_counts,
                &before,
                extra,
            );
            if c == 1 {
                track::log_stop();
            }
            if checkpoint(&a, c) {
                vmmap(&vm(c));
            }
        }
        let _ = fs::remove_dir_all(&root);
        return;
    }

    if a.mode == "control" || a.mode == "idle" {
        let db = VectorDB::open(&root).expect("open");
        let col = db.get_collection("c").expect("collection");
        let open = counts();
        for c in 1..=a.cycles {
            track::reset_peak();
            let before = counts();
            if a.mode == "control" {
                let hits = col
                    .search(&query(a.seed, c, a.dim), 10, None)
                    .expect("search");
                drop(hits);
            } else {
                std::thread::sleep(Duration::from_millis(50));
            }
            let s = snap();
            let now = counts();
            emit(&mut log, &a, c, "after_step", &s, &now, &before, json!({}));
            if checkpoint(&a, c) {
                vmmap(&vm(c));
            }
        }
        drop(col);
        drop(db);
        let s = snap();
        let fin = counts();
        emit(
            &mut log,
            &a,
            a.cycles,
            "after_final_close",
            &s,
            &fin,
            &open,
            json!({}),
        );
        let _ = fs::remove_dir_all(&root);
        return;
    }

    for c in 1..=a.cycles {
        track::reset_peak();
        let before = counts();
        if c == 1 {
            track::log_start();
        }
        let t = Instant::now();
        let db = VectorDB::open(&root).expect("reopen");
        let open_ms = t.elapsed().as_secs_f64() * 1e3;
        if a.mode == "reopen" {
            let col = db.get_collection("c").expect("collection");
            let hits = col
                .search(&query(a.seed, c, a.dim), 10, None)
                .expect("search");
            drop(hits);
            drop(col);
        } else {
            let n = db
                .get_collection("c")
                .and_then(|c| c.count())
                .expect("count");
            assert_eq!(n, a.rows as usize, "document count after reopen");
        }
        let s_open = snap();
        let open_counts = counts();
        let open_extra = if c == 1 { log_json() } else { json!({}) };
        let mut oe = json!({"open_ms": open_ms});
        if let (Some(o), Some(x)) = (oe.as_object_mut(), open_extra.as_object()) {
            for (k, v) in x {
                o.insert(k.clone(), v.clone());
            }
        }
        emit(
            &mut log,
            &a,
            c,
            "while_open",
            &s_open,
            &open_counts,
            &before,
            oe,
        );
        drop(db);
        let s_close = snap();
        let close_counts = counts();
        let extra = if c == 1 { log_json() } else { json!({}) };
        let mut ce = json!({"open_ms": open_ms});
        if let (Some(o), Some(x)) = (ce.as_object_mut(), extra.as_object()) {
            for (k, v) in x {
                o.insert(k.clone(), v.clone());
            }
        }
        emit(
            &mut log,
            &a,
            c,
            "after_close",
            &s_close,
            &close_counts,
            &before,
            ce,
        );
        if c == 1 {
            track::log_stop();
        }
        if checkpoint(&a, c) {
            vmmap(&vm(c));
        }
    }
    let _ = fs::remove_dir_all(&root);
}
