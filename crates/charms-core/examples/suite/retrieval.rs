//! Retrieval quality over a matrix of datasets, bit widths, calibration, filters and `top_k`.
//!
//! Reference: an exact float64 inner product over the vectors as written, with ties broken by the smaller id. It
//! is computed here, independently of the store. Charms's results are compared with it, and so are the results of
//! TurboVec called directly (`IdMapIndex`) on the same vectors, with the same bit width, calibration, queries and
//! allowlist. The second comparison isolates any loss that Charms adds on top of the index.
//!
//! Recall@K = |returned top-K ∩ reference top-K| / K, over sets. Ties at the boundary are not resolved on the
//! returned side, so a tie can lower recall; with random data they are rare.

use std::path::Path;

use crate::phase::phase;

use charms_core::{Filter, MetaValue, Record, VectorDB};
use serde_json::json;
use turbovec::IdMapIndex;

use super::common::{
    FILTER_TENANT, Kind, append, centres, checksum, cluster_validation, dataset_vector, meta,
};

pub const QUERIES: usize = 200;
/// Queries are stream indices `QUERY_OFFSET..QUERY_OFFSET + QUERIES`, the same as the Python harness uses.
const QUERY_OFFSET: u64 = 50;
const CALIBRATION_ROWS: u64 = 2_000;
const BITS: [usize; 3] = [2, 3, 4];
pub const KS: [usize; 3] = [10, 50, 100];
const DATASETS: [(Kind, bool); 6] = [
    (Kind::Uniform, false),
    (Kind::Uniform, true),
    (Kind::Gaussian, false),
    (Kind::Gaussian, true),
    (Kind::Anisotropic, false),
    (Kind::Clustered, true),
];

#[derive(Clone, Copy)]
struct FilterCase {
    name: &'static str,
    /// Whether document `id` matches.
    matches: fn(u64) -> bool,
    charms: fn() -> Option<Filter>,
}

const FILTERS: [FilterCase; 3] = [
    FilterCase {
        name: "none",
        matches: |_| true,
        charms: || None,
    },
    FilterCase {
        name: "tenant_10pct",
        matches: |id| id % 10 == FILTER_TENANT,
        charms: || {
            Some(Filter::Eq {
                field: "tenant".into(),
                value: MetaValue::Text(format!("T{FILTER_TENANT}")),
            })
        },
    },
    FilterCase {
        name: "sku_1pct",
        matches: |id| id % 100 == 7,
        charms: || {
            Some(Filter::Eq {
                field: "sku".into(),
                value: MetaValue::Integer(7),
            })
        },
    },
];

fn dot(a: &[f32], b: &[f32]) -> f64 {
    a.iter()
        .zip(b)
        .map(|(x, y)| f64::from(*x) * f64::from(*y))
        .sum()
}

/// Every candidate with its exact score, best first, ties by the smaller id.
fn exact_ranking(query: &[f32], data: &[Vec<f32>], candidates: &[u64]) -> Vec<(f64, u64)> {
    let mut scored: Vec<(f64, u64)> = candidates
        .iter()
        .map(|&id| (dot(query, &data[id as usize]), id))
        .collect();
    scored.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
    scored
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    let rank = ((sorted.len() as f64 * p).ceil() as usize).clamp(1, sorted.len());
    sorted[rank - 1]
}

fn median(values: &mut [f64]) -> f64 {
    values.sort_by(|a, b| a.total_cmp(b));
    percentile(values, 0.5)
}

pub fn run(dir: &Path, rows: u64, dim: usize, seed: u64) {
    let cents = centres(seed, dim);
    for (kind, unit) in DATASETS {
        let name = format!("{kind:?}_{}", if unit { "unit" } else { "raw" }).to_lowercase();
        let data: Vec<Vec<f32>> = (0..rows)
            .map(|i| dataset_vector(kind, unit, seed, i, dim, &cents))
            .collect();
        let queries: Vec<Vec<f32>> = (0..QUERIES as u64)
            .map(|q| {
                dataset_vector(
                    kind,
                    unit,
                    seed ^ 0x5151_5151,
                    QUERY_OFFSET + q,
                    dim,
                    &cents,
                )
            })
            .collect();
        let sample: Vec<f32> = (0..CALIBRATION_ROWS)
            .flat_map(|i| dataset_vector(kind, unit, seed ^ 0xCA11, i, dim, &cents))
            .collect();
        let norms: Vec<f64> = data.iter().take(1000).map(|v| dot(v, v).sqrt()).collect();
        let mut dataset_record = json!({
            "suite": "public", "group": "retrieval", "case": format!("dataset_{name}"),
            "params": {"distribution": format!("{kind:?}").to_lowercase(), "unit_normalised": unit, "rows": rows,
                       "dim": dim, "seed": seed, "queries": QUERIES, "query_offset": QUERY_OFFSET,
                       "calibration_rows": CALIBRATION_ROWS, "calibration_seed": seed ^ 0xCA11},
            "metrics": {"dataset_fnv1a64": checksum(&data), "query_fnv1a64": checksum(&queries),
                        "mean_norm_first_1000": norms.iter().sum::<f64>() / norms.len() as f64},
        });
        if kind == Kind::Clustered {
            dataset_record["metrics"]["cluster_validation"] =
                cluster_validation(&data, &cents, 2000);
        }
        append(dir, &dataset_record);

        // Exact references for each filter, computed once per dataset.
        let refs: Vec<Vec<Vec<(f64, u64)>>> = FILTERS
            .iter()
            .map(|f| {
                let candidates: Vec<u64> = (0..rows).filter(|&i| (f.matches)(i)).collect();
                queries
                    .iter()
                    .map(|q| exact_ranking(q, &data, &candidates))
                    .collect()
            })
            .collect();
        if name == "uniform_raw" {
            // The Python harness checks this reference against its own numpy computation.
            let top100: Vec<Vec<u64>> = refs[0]
                .iter()
                .map(|r| r.iter().take(100).map(|x| x.1).collect())
                .collect();
            let file = json!({
                "dataset_fnv1a64": checksum(&data), "query_fnv1a64": checksum(&queries),
                "rows": rows, "dim": dim, "seed": seed, "query_offset": QUERY_OFFSET, "top_k": 100,
                "tie_rule": "score descending, then id ascending; scores are exact f64 inner products",
                "exact_top_ids": top100,
            });
            std::fs::write(
                dir.join("retrieval-reference-rust.json"),
                serde_json::to_string(&file).expect("serialise the reference") + "\n",
            )
            .expect("write the reference");
        }

        for bits in BITS {
            for calibrated in [false, true] {
                build_and_measure(
                    dir, &name, kind, unit, rows, dim, seed, bits, calibrated, &data, &queries,
                    &sample, &refs,
                );
            }
        }
        phase(&format!("dataset_done:{name}"));
        drop(data);
    }
}

#[allow(clippy::too_many_arguments)]
fn build_and_measure(
    dir: &Path,
    name: &str,
    kind: Kind,
    unit: bool,
    rows: u64,
    dim: usize,
    seed: u64,
    bits: usize,
    calibrated: bool,
    data: &[Vec<f32>],
    queries: &[Vec<f32>],
    sample: &[f32],
    refs: &[Vec<Vec<(f64, u64)>>],
) {
    // Charms.
    let root = std::env::temp_dir().join(format!(
        "charms-suite-retrieval-{}-{name}-{bits}-{calibrated}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let db = VectorDB::open(&root).expect("open");
    let col = db.create_collection("c", Some(dim), bits).expect("create");
    if calibrated {
        col.calibrate(sample).expect("calibrate");
    }
    for start in (0..rows).step_by(1000) {
        let end = (start + 1000).min(rows);
        let recs: Vec<Record> = (start..end)
            .map(|i| Record {
                id: i,
                vector: data[i as usize].clone(),
                text: "doc".into(),
                metadata: meta(i),
            })
            .collect();
        col.add_many(&recs).expect("add_many");
    }
    // TurboVec, called directly on the same vectors, bit width, calibration and allowlists.
    let mut index = IdMapIndex::new(dim, bits).expect("turbovec construct");
    if calibrated {
        index.calibrate(sample).expect("turbovec calibrate");
    }
    phase(&format!("charms_built:{name}:b{bits}:cal{calibrated}"));
    let flat: Vec<f32> = data.iter().flatten().copied().collect();
    let ids: Vec<u64> = (0..rows).collect();
    index.add_with_ids(&flat, &ids).expect("turbovec add");

    for (fi, f) in FILTERS.iter().enumerate() {
        let candidates: Vec<u64> = (0..rows).filter(|&i| (f.matches)(i)).collect();
        let filter = (f.charms)();
        for &k in &KS {
            let mut z_recall = Vec::with_capacity(queries.len());
            let mut c_recall = Vec::with_capacity(queries.len());
            let mut agree = 0usize;
            let mut z_err = Vec::new();
            let mut c_err = Vec::new();
            let mut gap = Vec::with_capacity(queries.len());
            let mut count_ok = 0usize;
            for (qi, q) in queries.iter().enumerate() {
                let reference = &refs[fi][qi];
                let k_eff = k.min(reference.len());
                let reference_set: Vec<u64> = reference.iter().take(k_eff).map(|x| x.1).collect();
                if k_eff < reference.len() && k_eff > 0 {
                    gap.push(
                        (reference[k_eff - 1].0 - reference[k_eff].0)
                            / reference[k_eff - 1].0.abs().max(1e-12),
                    );
                }
                let zh = col.search(q, k, filter.as_ref()).expect("search");
                if zh.len() == k.min(candidates.len()) {
                    count_ok += 1;
                }
                let z_ids: Vec<u64> = zh.iter().map(|h| h.id).collect();
                for h in &zh {
                    let exact = dot(q, &data[h.id as usize]);
                    if exact.abs() > 1e-12 {
                        z_err.push(((f64::from(h.score) - exact) / exact).abs());
                    }
                }
                let (c_scores, c_ids) = if filter.is_some() {
                    index
                        .search_with_allowlist(q, k, Some(&candidates))
                        .expect("turbovec search")
                } else {
                    index.search(q, k)
                };
                for (score, id) in c_scores.iter().zip(&c_ids) {
                    let exact = dot(q, &data[*id as usize]);
                    if exact.abs() > 1e-12 {
                        c_err.push(((f64::from(*score) - exact) / exact).abs());
                    }
                }
                let den = k_eff.max(1) as f64;
                z_recall.push(
                    z_ids.iter().filter(|id| reference_set.contains(id)).count() as f64 / den,
                );
                c_recall.push(
                    c_ids.iter().filter(|id| reference_set.contains(id)).count() as f64 / den,
                );
                let mut zs = z_ids.clone();
                let mut cs = c_ids.clone();
                zs.sort_unstable();
                cs.sort_unstable();
                if zs == cs {
                    agree += 1;
                }
            }
            let zmean = z_recall.iter().sum::<f64>() / z_recall.len() as f64;
            let cmean = c_recall.iter().sum::<f64>() / c_recall.len() as f64;
            let zmin = z_recall.iter().cloned().fold(f64::INFINITY, f64::min);
            let cmin = c_recall.iter().cloned().fold(f64::INFINITY, f64::min);
            let case = format!(
                "{name}_b{bits}_{}_{}_k{k}",
                if calibrated { "cal" } else { "nocal" },
                f.name
            );
            let gap_p10 = {
                let mut g = gap.clone();
                g.sort_by(|a, b| a.total_cmp(b));
                percentile(&g, 0.10)
            };
            let z_err_p90 = {
                let mut e = z_err.clone();
                e.sort_by(|a, b| a.total_cmp(b));
                percentile(&e, 0.90)
            };
            let c_err_p90 = {
                let mut e = c_err.clone();
                e.sort_by(|a, b| a.total_cmp(b));
                percentile(&e, 0.90)
            };
            let gap_median = median(&mut gap.clone());
            let z_err_median = median(&mut z_err.clone());
            let c_err_median = median(&mut c_err.clone());
            let agree_fraction = agree as f64 / queries.len() as f64;
            let count_fraction = count_ok as f64 / queries.len() as f64;
            append(
                dir,
                &json!({
                    "suite": "public", "group": "retrieval",
                    "case": case,
                    "params": {
                        "distribution": format!("{kind:?}").to_lowercase(), "unit_normalised": unit,
                        "bit_width": bits, "calibrated": calibrated, "filter": f.name, "top_k": k,
                        "rows": rows, "candidates": candidates.len(), "dim": dim, "seed": seed,
                        "queries": queries.len(), "metric": "inner product", "reference": "exact float64, ties by smaller id",
                    },
                    "metrics": {
                        "charms_recall_mean": zmean, "charms_recall_min": zmin,
                        "turbovec_recall_mean": cmean, "turbovec_recall_min": cmin,
                        "charms_minus_turbovec_recall_mean": zmean - cmean,
                        "charms_turbovec_id_set_identical_fraction": agree_fraction,
                        "result_count_as_expected_fraction": count_fraction,
                        "reference_rank_gap_median": gap_median,
                        "reference_rank_gap_p10": gap_p10,
                        "charms_score_error_median": z_err_median,
                        "charms_score_error_p90": z_err_p90,
                        "turbovec_score_error_median": c_err_median,
                        "turbovec_score_error_p90": c_err_p90,
                    },
                }),
            );
        }
    }
    phase(&format!("cell_done:{name}:b{bits}:cal{calibrated}"));
    drop(col);
    drop(db);
    let _ = std::fs::remove_dir_all(&root);
    phase(&format!("dropped:{name}:b{bits}:cal{calibrated}"));
}
