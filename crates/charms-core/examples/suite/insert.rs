//! Insertion, one durability path per case. Each case runs in its own process, so that its memory readings are not
//! affected by the others. The guarantee is recorded with each case: paths with different guarantees are not
//! comparable as equivalent operations.
//!
//! Cases:
//! - `add_default`: `add()` per row, default durability. Not durable on return. Synced every 1000 unsynced adds.
//! - `add_durable`: `add()` per row with `MetadataSync::Full` (Python: `durable=True`). Each add is synced before it
//!   returns, index and log.
//! - `add_many_b1`, `_b32`, `_b256`, `_b1000`: `add_many()` in batches. Each call is synced before it returns, and is
//!   atomic.
//! - `add_default_then_flush`: `add()` per row, default durability, then one `flush()`. Durable after the flush.

use std::path::Path;
use std::time::Instant;

use charms_core::{MetadataSync, Record, VectorDB};
use serde_json::json;

use super::common::{
    Kind, append, dataset_vector, disk_bytes, fresh_dir, heap_allocs, heap_block, heap_now,
    heap_peak, heap_reset_peak, latency_summary, meta, rss_bytes,
};

/// Rows inserted before measuring starts.
const WARMUP_ROWS: u64 = 5_000;
pub const CASES: [&str; 7] = [
    "add_default",
    "add_durable",
    "add_many_b1",
    "add_many_b32",
    "add_many_b256",
    "add_many_b1000",
    "add_default_then_flush",
];

fn guarantee(case: &str) -> &'static str {
    match case {
        "add_default" => "not durable on return; synced every 1000 unsynced adds and by flush()",
        "add_durable" => "each add synced (index and log) before it returns",
        "add_default_then_flush" => {
            "not durable on return; durable after the single flush() at the end"
        }
        _ => "each call synced (index and log) before it returns; atomic per call",
    }
}

pub fn run(dir: &Path, rows: u64, dim: usize, seed: u64, only: Option<&str>) {
    for case in CASES {
        if only.is_none_or(|c| c == case) {
            run_case(dir, case, rows, dim, seed);
        }
    }
}

fn run_case(dir: &Path, case: &str, rows: u64, dim: usize, seed: u64) {
    let root = fresh_dir(case);
    let durable = case == "add_durable";
    let db = if durable {
        VectorDB::open_with(&root, MetadataSync::Full).expect("open durable")
    } else {
        VectorDB::open(&root).expect("open")
    };
    let col = db.create_collection("c", Some(dim), 4).expect("create");
    let batch: Option<usize> = case
        .strip_prefix("add_many_b")
        .map(|b| b.parse().expect("batch size"));
    let mut lat = Vec::new();
    let mut measured_rows = 0u64;
    let rss_before = rss_bytes();
    let base = heap_now();
    heap_reset_peak();
    let (allocs0, bytes0) = heap_allocs();
    let before = col.write_stats();
    let mut flush_ms = None;
    // Whole-case interval, for checking the per-call sum. On macOS `Instant` does not advance while the machine sleeps,
    // so this excludes sleep; the OS wall clock in process-metrics.jsonl does not.
    let case_t = Instant::now();
    let mut next = 0u64;
    while next < rows {
        let end = match batch {
            Some(b) => (next + b as u64).min(rows),
            None => next + 1,
        };
        if let Some(_b) = batch {
            // Records are built before the timer starts, so the timing covers the insert call only.
            let recs: Vec<Record> = (next..end)
                .map(|i| Record {
                    id: i,
                    vector: dataset_vector(Kind::Uniform, false, seed, i, dim, &[]),
                    text: "doc".into(),
                    metadata: meta(i),
                })
                .collect();
            let t = Instant::now();
            col.add_many(&recs).expect("add_many");
            let took = t.elapsed().as_nanos() as u64;
            if next >= WARMUP_ROWS {
                lat.push(took);
                measured_rows += end - next;
            }
        } else {
            let v = dataset_vector(Kind::Uniform, false, seed, next, dim, &[]);
            let m = meta(next);
            let t = Instant::now();
            col.add(next, &v, "doc", m).expect("add");
            let took = t.elapsed().as_nanos() as u64;
            if next >= WARMUP_ROWS {
                lat.push(took);
                measured_rows += 1;
            }
        }
        next = end;
    }
    if case == "add_default_then_flush" {
        let t = Instant::now();
        db.flush().expect("flush");
        flush_ms = Some(t.elapsed().as_secs_f64() * 1e3);
    }
    let case_elapsed_s = case_t.elapsed().as_secs_f64();
    let after = col.write_stats();
    let peak = heap_peak();
    let (allocs1, bytes1) = heap_allocs();
    let heap_after = heap_now();
    let rss_after = rss_bytes();
    let secs: f64 = lat.iter().map(|&n| n as f64 / 1e9).sum();
    let documents = col.count().expect("count");
    append(
        dir,
        &json!({
            "suite": "public", "group": "insert", "case": case,
            "params": {
                "rows": rows, "dim": dim, "seed": seed, "warmup_rows": WARMUP_ROWS,
                "call": if batch.is_some() { "add_many" } else { "add" },
                "batch_size": batch.unwrap_or(1),
                "durability_path": if durable { "MetadataSync::Full (durable=True)" } else { "MetadataSync::Normal (default)" },
                "guarantee_on_return": guarantee(case),
            },
            "metrics": {
                "calls_measured": lat.len(),
                "rows_measured": measured_rows,
                "call_latency": latency_summary(&lat),
                "rows_per_s": if secs > 0.0 { measured_rows as f64 / secs } else { 0.0 },
                "call_sum_s": secs,
                "case_elapsed_s": case_elapsed_s,
                "flush_ms": flush_ms,
                "sync_groups": after.sync_groups - before.sync_groups,
                "synced_writes": after.synced_writes - before.synced_writes,
                "write_holds": after.write_holds - before.write_holds,
                "documents_after": documents,
                "expected_documents": rows,
                "disk_bytes": disk_bytes(&root),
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
