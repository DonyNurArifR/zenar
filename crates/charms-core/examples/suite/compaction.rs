//! Compaction under concurrent search and writes: a sliding window.
//!
//! The collection holds `rows` live documents throughout. Each round adds `batch` new documents and deletes the
//! `batch` oldest, so the dead rows grow by `batch` per round and the live count stays at `rows`. The store compacts
//! when dead rows exceed live rows and 4096 (`DocStore::compaction_due_after`, the threshold of the implementation),
//! so with `rows = L` a compaction is due about every `L / batch` rounds, and the schedule is set by the workload.
//!
//! Predicted compactions: a model counts the rounds at which the threshold is crossed, with the dead count reset at
//! each crossing. Rows deleted while a build runs stay dead until the next compaction, so the model can be off by one
//! at each crossing. A run is accepted when the observed swaps are within one of the prediction; otherwise it is
//! rejected and the record says so.
//!
//! Observation: swap events come from `take_lock_trace()`, the public trace, polled every 10 ms. Each swap is
//! therefore known to within about 10 ms. A compaction interval runs from the moment the writer's delete that crosses
//! the threshold returns, to the first poll that shows its swap. Both ends are approximate.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use charms_core::{Collection, Record, VectorDB};
use serde_json::json;

use super::common::{
    Kind, append, dataset_vector, fresh_dir, heap_allocs, heap_block, heap_now, heap_peak,
    heap_reset_peak, latency_summary, meta, rss_bytes,
};

const QUERY_POOL: u64 = 50;
const THRESHOLD_FLOOR: u64 = 4096;
const POLL: Duration = Duration::from_millis(10);

#[derive(Clone, Copy)]
struct Op {
    start: u64,
    end: u64,
    ns: u64,
}

fn overlaps(op: Op, intervals: &[(u64, u64)]) -> bool {
    intervals.iter().any(|&(a, b)| op.start < b && op.end > a)
}

fn stats_of(ops: &[Op], intervals: &[(u64, u64)]) -> (serde_json::Value, serde_json::Value) {
    let (inside, outside): (Vec<&Op>, Vec<&Op>) =
        ops.iter().partition(|o| overlaps(**o, intervals));
    let f = |v: &[&Op]| {
        let lat: Vec<u64> = v.iter().map(|o| o.ns).collect();
        latency_summary(&lat)
    };
    (f(&inside), f(&outside))
}

pub fn run(dir: &Path, rows: u64, dim: usize, seed: u64, rounds: u64, batch: u64, readers: usize) {
    let root = fresh_dir("compaction");
    let db = VectorDB::open(&root).expect("open");
    let col: Arc<Collection> = db.create_collection("c", Some(dim), 4).expect("create");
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
        col.add_many(&recs).expect("seed");
        loaded = end;
    }
    db.flush().expect("flush");
    thread::sleep(Duration::from_millis(300));
    let queries: Arc<Vec<Vec<f32>>> = Arc::new(
        (0..QUERY_POOL)
            .map(|q| dataset_vector(Kind::Uniform, false, seed ^ 0x5151_5151, q, dim, &[]))
            .collect(),
    );

    let rss_before = rss_bytes();
    let base = heap_now();
    heap_reset_peak();
    let (allocs0, bytes0) = heap_allocs();
    let t0 = Instant::now();
    let since = move |t: Instant| t.duration_since(t0).as_nanos() as u64;
    col.set_lock_trace(true);
    let stop = Arc::new(AtomicBool::new(false));

    // Readers: eight threads searching the query pool until the writer stops.
    let reader_handles: Vec<_> = (0..readers)
        .map(|r| {
            let (col, stop, queries) = (Arc::clone(&col), Arc::clone(&stop), Arc::clone(&queries));
            thread::spawn(move || {
                let mut ops = Vec::new();
                let mut i = r;
                while !stop.load(Ordering::Relaxed) {
                    let q = &queries[i % queries.len()];
                    let s = Instant::now();
                    col.search(q, 10, None).expect("search");
                    let e = Instant::now();
                    ops.push(Op {
                        start: since(s),
                        end: since(e),
                        ns: e.duration_since(s).as_nanos() as u64,
                    });
                    i += 1;
                }
                ops
            })
        })
        .collect();

    // Monitor: polls the public lock trace and records each swap as it is seen.
    let swap_count = Arc::new(AtomicUsize::new(0));
    let monitor = {
        let (col, stop, swap_count) =
            (Arc::clone(&col), Arc::clone(&stop), Arc::clone(&swap_count));
        thread::spawn(move || {
            let mut swaps = Vec::new();
            let mut holds = 0u64;
            loop {
                let done = stop.load(Ordering::Relaxed);
                for e in col.take_lock_trace() {
                    if e.op == "swap" {
                        swaps.push(since(Instant::now()));
                        swap_count.fetch_add(1, Ordering::SeqCst);
                    }
                    if e.op.ends_with("commit") || e.op.ends_with("stage") {
                        holds += 1;
                    }
                }
                if done {
                    break;
                }
                thread::sleep(POLL);
            }
            (swaps, holds)
        })
    };

    // Writer: sliding window, on this thread.
    let mut writes: Vec<Op> = Vec::new();
    let mut deletes: Vec<Op> = Vec::new();
    let mut predicted_crossings: Vec<u64> = Vec::new();
    let mut dead_model = 0u64;
    let mut deleted_total = 0u64;
    for r in 0..rounds {
        let new_start = rows + r * batch;
        let recs: Vec<Record> = (new_start..new_start + batch)
            .map(|i| Record {
                id: i,
                vector: dataset_vector(Kind::Uniform, false, seed, i, dim, &[]),
                text: "doc".into(),
                metadata: meta(i),
            })
            .collect();
        let s = Instant::now();
        col.add_many(&recs).expect("add_many");
        let e = Instant::now();
        writes.push(Op {
            start: since(s),
            end: since(e),
            ns: e.duration_since(s).as_nanos() as u64,
        });

        let old: Vec<u64> = (r * batch..(r + 1) * batch).collect();
        let s = Instant::now();
        let removed = col.delete_many(&old).expect("delete_many");
        let e = Instant::now();
        deleted_total += removed as u64;
        deletes.push(Op {
            start: since(s),
            end: since(e),
            ns: e.duration_since(s).as_nanos() as u64,
        });
        // Model: dead rows grow by `batch`; the threshold is dead > live (= rows) and dead > the floor.
        dead_model += batch;
        if dead_model > rows && dead_model > THRESHOLD_FLOOR {
            predicted_crossings.push(since(e));
            dead_model = 0;
        }
    }
    // Let any build in progress finish: stop once no new swap has been seen for two seconds, or after 60 s.
    let settle = Instant::now();
    let mut last = swap_count.load(Ordering::SeqCst);
    let mut last_change = Instant::now();
    loop {
        thread::sleep(Duration::from_millis(200));
        let now = swap_count.load(Ordering::SeqCst);
        if now != last {
            last = now;
            last_change = Instant::now();
        }
        if last_change.elapsed() >= Duration::from_secs(2)
            || settle.elapsed() > Duration::from_secs(60)
        {
            break;
        }
    }
    stop.store(true, Ordering::Relaxed);
    let reads: Vec<Op> = reader_handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();
    let (observed_swaps, holds) = monitor.join().unwrap();
    let end_ns = since(Instant::now());
    let peak = heap_peak();
    let heap_after = heap_now();
    let (allocs1, bytes1) = heap_allocs();
    let rss_after = rss_bytes();
    let documents = col.count().expect("count");
    col.set_lock_trace(false);
    let _ = swap_count;

    // Pair each predicted crossing with the next observed swap, in order, to form the compaction intervals.
    let mut intervals = Vec::new();
    for (i, c) in predicted_crossings.iter().enumerate() {
        if let Some(s) = observed_swaps.get(i) {
            intervals.push((*c, (*s).max(*c)));
        }
    }
    let predicted = predicted_crossings.len();
    let observed = observed_swaps.len();
    let diff = observed as i64 - predicted as i64;
    let accepted = diff.abs() <= 1 && observed > 0;
    let (read_in, read_out) = stats_of(&reads, &intervals);
    let (write_in, write_out) = stats_of(&writes, &intervals);
    let (delete_in, delete_out) = stats_of(&deletes, &intervals);
    let durations_ms: Vec<f64> = intervals
        .iter()
        .map(|(a, b)| (b - a) as f64 / 1e6)
        .collect();
    let active_ns: u64 = intervals.iter().map(|(a, b)| b - a).sum();
    append(
        dir,
        &json!({
            "suite": "public", "group": "compaction", "case": "sliding_window",
            "params": {
                "live_rows": rows, "batch": batch, "rounds": rounds, "readers": readers, "writers": 1,
                "deleted_total": deleted_total, "dim": dim, "seed": seed,
                "threshold_rule": "dead rows > live rows and > 4096 (DocStore::compaction_due_after)",
                "lock_trace_poll_ms": 10,
            },
            "metrics": {
                "predicted_compactions": predicted, "observed_swaps": observed, "difference": diff,
                "accepted": accepted,
                "status": if accepted { "accepted" } else { "rejected: observed swaps differ from the prediction by more than one" },
                "documents_after": documents, "expected_documents": rows,
                "compaction_intervals_ms": durations_ms,
                "compaction_active_fraction_of_run": active_ns as f64 / end_ns.max(1) as f64,
                "lock_holds_seen_by_trace": holds,
                "search_during_compaction": read_in,
                "search_outside_compaction": read_out,
                "writer_add_during_compaction": write_in,
                "writer_add_outside_compaction": write_out,
                "writer_delete_during_compaction": delete_in,
                "writer_delete_outside_compaction": delete_out,
                "rss_before_bytes": rss_before,
                "rss_after_bytes": rss_after,
                "heap": heap_block(base, peak, heap_after, allocs1 - allocs0, bytes1 - bytes0),
            },
        }),
    );
    drop(col);
    drop(db);
    let _ = std::fs::remove_dir_all(&root);
}
