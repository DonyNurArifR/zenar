//! Memory, disk, reopen time and recovery of a persisted database. Run in its own process.
//!
//! The reopen series records RSS and, in the instrumented build, the live heap after every reopen. Growth that
//! levels off is reported as stable; growth that keeps rising is reported as growing, with the readings.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

use charms_core::{Record, VectorDB};
use serde_json::json;

use super::common::{
    Kind, append, dataset_vector, disk_bytes, fresh_dir, heap_allocs, heap_block, heap_now,
    heap_peak, heap_reset_peak, meta, rss_bytes,
};

const REOPENS: usize = 10;
const SEARCHES: u64 = 200;

fn docs_log(root: &Path) -> PathBuf {
    root.join("docs").join("c.cdocs")
}

fn copy_dir(from: &Path, to: &Path) {
    let _ = fs::remove_dir_all(to);
    fs::create_dir_all(to).expect("create the copy");
    for e in fs::read_dir(from).expect("read the source").flatten() {
        let p = e.path();
        let dest = to.join(e.file_name());
        if p.is_dir() {
            copy_dir(&p, &dest)
        } else {
            fs::copy(&p, &dest).expect("copy a file");
        }
    }
}

fn open_outcome(root: &Path) -> (String, Option<usize>) {
    match VectorDB::open(root) {
        Ok(db) => (
            "opened".into(),
            db.get_collection("c").and_then(|c| c.count()).ok(),
        ),
        Err(e) => (format!("refused: {e}"), None),
    }
}

pub fn run(dir: &Path, rows: u64, dim: usize, seed: u64) {
    let rss_start = rss_bytes();
    let root = fresh_dir("persistence");
    let base = heap_now();
    heap_reset_peak();
    let (allocs0, bytes0) = heap_allocs();
    let db = VectorDB::open(&root).expect("open");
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
    let rss_after_build = rss_bytes();
    let peak_after_build = heap_peak();
    let heap_after_build = heap_now();
    let queries: Vec<Vec<f32>> = (0..SEARCHES)
        .map(|q| dataset_vector(Kind::Uniform, false, seed ^ 0x5151_5151, 50 + q, dim, &[]))
        .collect();
    for q in &queries {
        col.search(q, 10, None).expect("search");
    }
    let rss_after_search = rss_bytes();
    let documents = col.count().expect("count");
    let disk = disk_bytes(&root);
    drop(col);
    drop(db);
    let heap_after_drop = heap_now();

    // Reopen series: open, check the count, close, and record the memory afterwards.
    let mut series = Vec::new();
    let mut open_ms = Vec::new();
    for i in 1..=REOPENS {
        let t = Instant::now();
        let db = VectorDB::open(&root).expect("reopen");
        let ms = t.elapsed().as_secs_f64() * 1e3;
        let count = db.get_collection("c").and_then(|c| c.count()).ok();
        let open_heap = heap_now();
        drop(db);
        series.push(json!({
            "reopen": i, "open_ms": ms, "documents": count,
            "rss_after_close_bytes": rss_bytes(), "heap_while_open_bytes": open_heap, "heap_after_close_bytes": heap_now(),
        }));
        open_ms.push(ms);
    }
    let first_rss = series
        .first()
        .and_then(|s| s["rss_after_close_bytes"].as_u64());
    let last_rss = series
        .last()
        .and_then(|s| s["rss_after_close_bytes"].as_u64());
    let tail: Vec<u64> = series
        .iter()
        .rev()
        .take(5)
        .filter_map(|s| s["rss_after_close_bytes"].as_u64())
        .collect();
    // Window check kept for compatibility with earlier results: the last five after-close values lie within 16 MiB.
    // It is not a measure of stability; the fields below describe the series itself.
    let stable = tail.len() == 5
        && tail.iter().max().unwrap() - tail.iter().min().unwrap() <= 16 * 1024 * 1024;
    // Range of the last five after-close values, in bytes; null with fewer than five cycles.
    let last5_range: Option<u64> =
        (tail.len() == 5).then(|| tail.iter().max().unwrap() - tail.iter().min().unwrap());
    // Retained RSS per cycle: after-close RSS minus the RSS right after the build. Null where either value is missing.
    let retained_by_cycle: Vec<Option<i64>> = series
        .iter()
        .map(|s| {
            s["rss_after_close_bytes"]
                .as_u64()
                .zip(rss_after_build)
                .map(|(after, build)| after as i64 - build as i64)
        })
        .collect();
    let mut sorted = open_ms.clone();
    sorted.sort_by(|a, b| a.total_cmp(b));
    append(
        dir,
        &json!({
            "suite": "public", "group": "persistence", "case": "build_search_reopen",
            "params": {"rows": rows, "dim": dim, "seed": seed, "searches": SEARCHES, "reopens": REOPENS},
            "metrics": {
                "documents_after_build": documents, "expected_documents": rows,
                "disk_bytes": disk, "disk_bytes_per_document": disk as f64 / rows as f64,
                "open_ms_p50": sorted[sorted.len() / 2], "open_ms_max": sorted[sorted.len() - 1],
                "rss_start_bytes": rss_start, "rss_after_build_bytes": rss_after_build, "rss_after_search_bytes": rss_after_search,
                "rss_after_first_reopen_bytes": first_rss, "rss_after_last_reopen_bytes": last_rss,
                "rss_reopen_series_stable_last_5": stable,
                "rss_after_close_last5_range_bytes": last5_range,
                "rss_after_close_retained_by_cycle_bytes": retained_by_cycle,
                "legacy_definitions": {
                    "rss_reopen_series_stable_last_5": "window check: the last five after-close RSS values all lie within 16 MiB; not a stability measure"
                },
                "heap_build": heap_block(base, peak_after_build, heap_after_build, 0, 0),
                "heap_after_drop_bytes_above_base": heap_after_drop - base,
                "reopen_series": series,
            },
        }),
    );
    let _ = (allocs0, bytes0);
    let _ = fs::remove_dir_all(&root);
}

/// Recovery cases, each on a copy of a freshly built database.
pub fn recovery(dir: &Path, rows: u64, dim: usize, seed: u64) {
    let root = fresh_dir("recovery-src");
    {
        let db = VectorDB::open(&root).expect("open");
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
    }
    let torn = fresh_dir("recovery-torn");
    copy_dir(&root, &torn);
    {
        let mut f = OpenOptions::new()
            .append(true)
            .open(docs_log(&torn))
            .expect("open the log");
        f.write_all(&[0xAB; 7]).expect("append the torn tail");
    }
    let (outcome, count) = open_outcome(&torn);
    append(
        dir,
        &json!({
            "suite": "public", "group": "persistence", "case": "recovery_torn_tail",
            "params": {"damage": "7 bytes appended to the document log", "expected": "opened, every document kept", "rows": rows},
            "metrics": {"outcome": outcome, "documents": count, "expected_documents": rows, "matches_expectation": count == Some(rows as usize)},
        }),
    );
    let cut = fresh_dir("recovery-cut");
    copy_dir(&root, &cut);
    {
        let log = docs_log(&cut);
        let len = fs::metadata(&log).expect("stat the log").len();
        let f = OpenOptions::new()
            .write(true)
            .open(&log)
            .expect("open the log");
        f.set_len(len - 4096).expect("cut the log");
    }
    let (outcome, count) = open_outcome(&cut);
    append(
        dir,
        &json!({
            "suite": "public", "group": "persistence", "case": "recovery_log_cut_short",
            "params": {"damage": "4096 bytes removed from the end of the document log", "expected": "refused", "rows": rows},
            "metrics": {"outcome": outcome, "documents": count, "matches_expectation": outcome.starts_with("refused")},
        }),
    );
    for d in [&torn, &cut, &root] {
        let _ = fs::remove_dir_all(d);
    }
}
