//! Search latency and correctness: unfiltered and filtered, at several `top_k`, over one consistent query set.

use std::path::Path;

use charms_core::{Filter, MetaValue};
use serde_json::json;

use super::common::{FILTER_TENANT, append, latency_summary, rss_bytes, timed, vector};

/// Queries run before measuring, discarded.
pub const WARMUP_QUERIES: usize = 50;
/// Queries measured per case.
pub const MEASURED_QUERIES: usize = 200;
pub const TOP_KS: [usize; 3] = [10, 50, 100];

/// The equality filter of the filtered cases: `tenant = T{FILTER_TENANT}`, 10% of the rows.
pub fn tenant_filter() -> Filter {
    Filter::Eq {
        field: "tenant".into(),
        value: MetaValue::Text(format!("T{FILTER_TENANT}")),
    }
}

/// The query set shared by the search and retrieval groups. Its seed is fixed, so it is the same on every run.
pub fn queries(seed: u64, dim: usize) -> Vec<Vec<f32>> {
    (0..(WARMUP_QUERIES + MEASURED_QUERIES) as u64)
        .map(|q| vector(seed ^ 0x5151_5151, q, dim))
        .collect()
}

pub fn run(dir: &Path, rows: u64, dim: usize, seed: u64) {
    let (db, col, root) = super::common::build("search", rows, dim, seed);
    std::thread::sleep(std::time::Duration::from_millis(300));
    let rss = rss_bytes();
    let qs = queries(seed, dim);
    let filter = tenant_filter();
    let matched_expected = super::common::tenant_ids(rows).len();
    for (label, use_filter) in [("unfiltered", false), ("filtered", true)] {
        for top_k in TOP_KS {
            let f = use_filter.then_some(&filter);
            // Warm-up: the same kind of call, discarded.
            for q in &qs[..WARMUP_QUERIES] {
                col.search(q, top_k, f).expect("search");
            }
            let mut lat = Vec::with_capacity(MEASURED_QUERIES);
            let mut result_lengths = Vec::with_capacity(MEASURED_QUERIES);
            let mut wrong_length = 0usize;
            let mut violations = 0usize;
            for q in &qs[WARMUP_QUERIES..] {
                let (hits, took) = timed(|| col.search(q, top_k, f).expect("search"));
                lat.push(took.as_nanos() as u64);
                result_lengths.push(hits.len());
                let expected = if use_filter {
                    top_k.min(matched_expected)
                } else {
                    top_k.min(rows as usize)
                };
                if hits.len() != expected {
                    wrong_length += 1;
                }
                if use_filter {
                    for h in &hits {
                        let ok = h.metadata.iter().any(|(k, v)| {
                            k == "tenant" && *v == MetaValue::Text(format!("T{FILTER_TENANT}"))
                        });
                        if !ok {
                            violations += 1;
                        }
                    }
                }
            }
            append(
                dir,
                &json!({
                    "suite": "public",
                    "group": "search",
                    "case": format!("{label}_top{top_k}"),
                    "params": {
                        "rows": rows, "dim": dim, "top_k": top_k, "filter": if use_filter { "tenant = T3" } else { "none" },
                        "warmup_queries": WARMUP_QUERIES, "measured_queries": MEASURED_QUERIES,
                        "query_seed": seed ^ 0x5151_5151, "seed": seed,
                    },
                    "metrics": {
                        "latency": latency_summary(&lat),
                        "results_per_query_min": result_lengths.iter().min(),
                        "results_per_query_max": result_lengths.iter().max(),
                        "queries_with_wrong_result_count": wrong_length,
                        "filter_violations": violations,
                        "rss_bytes": rss_bytes().or(rss),
                    },
                }),
            );
        }
    }
    drop(col);
    drop(db);
    let _ = std::fs::remove_dir_all(&root);
}
