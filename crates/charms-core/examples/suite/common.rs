//! Shared pieces of the benchmark suite's public-API groups: the seeded dataset, the exact reference, percentiles,
//! memory and disk readings, the environment record, and the JSON Lines output.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use charms_core::{MetaValue, Record};
use serde_json::{Value, json};

/// The tenants of the dataset: `tenant = "T{id % 10}"`, so an equality filter on one tenant selects 10% of rows.
pub const TENANTS: u64 = 10;
/// The tenant that the filtered cases select.
pub const FILTER_TENANT: u64 = 3;

/// splitmix64: a fixed, portable generator. The same seed gives the same numbers on every platform.
fn splitmix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// The vector of `index` in the stream of `seed`: `dim` floats in [-1, 1), quantised to 1/1000 steps so that the
/// values are exact in f32.
pub fn vector(seed: u64, index: u64, dim: usize) -> Vec<f32> {
    let mut state = splitmix(seed ^ splitmix(index));
    (0..dim)
        .map(|_| {
            state = splitmix(state);
            (state % 2000) as f32 / 1000.0 - 1.0
        })
        .collect()
}

/// The record of document `id`: a vector from the dataset stream, and two metadata fields.
pub fn record(seed: u64, id: u64, dim: usize) -> Record {
    Record {
        id,
        vector: dataset_vector(Kind::Uniform, false, seed, id, dim, &[]),
        text: "doc".into(),
        metadata: vec![
            (
                "tenant".into(),
                MetaValue::Text(format!("T{}", id % TENANTS)),
            ),
            ("category".into(), MetaValue::Integer((id % 7) as i64)),
            ("sku".into(), MetaValue::Integer((id % 100) as i64)),
        ],
    }
}

/// The distributions of the retrieval study. `Uniform`, `Gaussian` and `Anisotropic` are generated raw, and `unit`
/// normalises them. `Clustered` is always unit-normalised, around 60 centres drawn from the dataset seed.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Kind {
    Uniform,
    Gaussian,
    Anisotropic,
    Clustered,
}

pub const CLUSTERS: usize = 60;
/// Noise scale of the clusters. Each coordinate of the noise is scaled by 1/sqrt(dim), so the noise has norm about
/// `CLUSTER_NOISE` against a centre of norm one: a vector's cosine to its centre is about 0.86.
pub const CLUSTER_NOISE: f64 = 0.6;

/// Uniform in [0, 1) from the top 53 bits of a splitmix state.
fn unit_interval(state: u64) -> f64 {
    ((state >> 11) as f64 + 0.5) / (1u64 << 53) as f64
}

/// A standard normal from two splitmix states, by Box-Muller, in f64.
fn normal_pair(state: &mut u64) -> (f64, f64) {
    *state = splitmix(*state);
    let u1 = unit_interval(*state);
    *state = splitmix(*state);
    let u2 = unit_interval(*state);
    let r = (-2.0 * u1.ln()).sqrt();
    let t = 2.0 * std::f64::consts::PI * u2;
    (r * t.cos(), r * t.sin())
}

fn normal_vector(state: &mut u64, dim: usize) -> Vec<f64> {
    let mut out = Vec::with_capacity(dim);
    while out.len() < dim {
        let (a, b) = normal_pair(state);
        out.push(a);
        if out.len() < dim {
            out.push(b);
        }
    }
    out
}

fn normalise(v: &mut [f64]) {
    let n = v.iter().map(|x| x * x).sum::<f64>().sqrt();
    if n > 0.0 {
        v.iter_mut().for_each(|x| *x /= n);
    }
}

/// The cluster centres of a dataset seed: `CLUSTERS` unit vectors, fixed by the seed alone.
pub fn centres(seed: u64, dim: usize) -> Vec<Vec<f64>> {
    (0..CLUSTERS as u64)
        .map(|c| {
            let mut state = splitmix(seed ^ 0xC1C1_C1C1 ^ splitmix(c));
            let mut v = normal_vector(&mut state, dim);
            normalise(&mut v);
            v
        })
        .collect()
}

/// The vector of `index` in the stream of `seed` for a distribution. `centres` is used by `Clustered` only.
/// Values are rounded to f32 once, at the end, so every implementation that follows the same formula agrees.
pub fn dataset_vector(
    kind: Kind,
    unit: bool,
    seed: u64,
    index: u64,
    dim: usize,
    centres: &[Vec<f64>],
) -> Vec<f32> {
    let mut state = splitmix(seed ^ splitmix(index));
    if kind == Kind::Uniform && !unit {
        // The original formula, in f32 arithmetic, so that the raw uniform data stays exactly as it was.
        return (0..dim)
            .map(|_| {
                state = splitmix(state);
                (state % 2000) as f32 / 1000.0 - 1.0
            })
            .collect();
    }
    let mut v: Vec<f64> = match kind {
        Kind::Uniform => (0..dim)
            .map(|_| {
                state = splitmix(state);
                (state % 2000) as f64 / 1000.0 - 1.0
            })
            .collect(),
        Kind::Gaussian => normal_vector(&mut state, dim),
        Kind::Anisotropic => normal_vector(&mut state, dim)
            .into_iter()
            .enumerate()
            .map(|(j, x)| x / ((j + 1) as f64).sqrt())
            .collect(),
        Kind::Clustered => {
            let c = (splitmix(state ^ 0x77) % CLUSTERS as u64) as usize;
            let noise = normal_vector(&mut state, dim);
            centres[c]
                .iter()
                .zip(noise)
                .map(|(m, z)| m + CLUSTER_NOISE * z / (dim as f64).sqrt())
                .collect()
        }
    };
    if unit || kind == Kind::Clustered {
        normalise(&mut v);
    }
    v.into_iter().map(|x| x as f32).collect()
}

/// Checks that `Clustered` data has clusters. For each vector: the cosine to its nearest centre, and the margin of
/// the nearest centre over the second nearest. Meaningful clusters give a high mean cosine and a clear margin, and
/// the centres themselves are close to orthogonal. Returns the statistics recorded with the dataset.
pub fn cluster_validation(vectors: &[Vec<f32>], centres: &[Vec<f64>], sample: usize) -> Value {
    let n = vectors.len().min(sample);
    let mut nearest_sum = 0.0f64;
    let mut margin_sum = 0.0f64;
    let mut clearly_clustered = 0usize;
    for v in vectors.iter().take(n) {
        let mut scores: Vec<f64> = centres
            .iter()
            .map(|c| c.iter().zip(v).map(|(a, b)| a * f64::from(*b)).sum())
            .collect();
        scores.sort_by(|a, b| b.total_cmp(a));
        nearest_sum += scores[0];
        margin_sum += scores[0] - scores[1];
        if scores[0] > 0.5 && scores[0] - scores[1] > 0.2 {
            clearly_clustered += 1;
        }
    }
    let mut between = 0.0f64;
    let mut pairs = 0usize;
    for i in 0..centres.len() {
        for j in (i + 1)..centres.len() {
            between += centres[i]
                .iter()
                .zip(&centres[j])
                .map(|(a, b)| a * b)
                .sum::<f64>()
                .abs();
            pairs += 1;
        }
    }
    json!({
        "sample": n,
        "mean_cosine_to_nearest_centre": nearest_sum / n.max(1) as f64,
        "mean_margin_nearest_over_second": margin_sum / n.max(1) as f64,
        "fraction_clearly_clustered": clearly_clustered as f64 / n.max(1) as f64,
        "mean_abs_cosine_between_centres": between / pairs.max(1) as f64,
        "centres": CLUSTERS,
    })
}

/// Heap readings for a record: real values when `bench-heap` is on, otherwise `null`.
pub fn heap_block(base: isize, peak: isize, after: isize, allocs: u64, alloc_bytes: u64) -> Value {
    #[cfg(feature = "bench-heap")]
    {
        json!({
            "counting": crate::heap::counting(),
            "base_bytes": base,
            "peak_bytes": peak,
            "after_bytes": after,
            "persistent_bytes": after - base,
            "transient_peak_bytes": peak - after,
            "allocations": allocs,
            "allocated_bytes": alloc_bytes,
        })
    }
    #[cfg(not(feature = "bench-heap"))]
    {
        let _ = (base, peak, after, allocs, alloc_bytes);
        Value::Null
    }
}

/// The ids of the dataset that match the tenant filter, in order.
pub fn tenant_ids(rows: u64) -> Vec<u64> {
    (0..rows)
        .filter(|id| id % TENANTS == FILTER_TENANT)
        .collect()
}

/// FNV-1a over the little-endian bytes of the floats: a checksum that records which dataset a result came from.
pub fn checksum(vectors: &[Vec<f32>]) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for v in vectors {
        for x in v {
            for b in x.to_le_bytes() {
                h ^= b as u64;
                h = h.wrapping_mul(0x0000_0100_0000_01b3);
            }
        }
    }
    format!("{h:016x}")
}

/// Nearest-rank percentile of nanoseconds, in milliseconds. `None` for an empty sample.
pub fn percentile_ms(sample: &mut [u64], p: f64) -> Option<f64> {
    if sample.is_empty() {
        return None;
    }
    sample.sort_unstable();
    let rank = ((sample.len() as f64 * p).ceil() as usize).clamp(1, sample.len());
    Some(sample[rank - 1] as f64 / 1e6)
}

/// Summary of a latency sample: count, mean, and p50, p95, p99 and max, in milliseconds.
pub fn latency_summary(sample_ns: &[u64]) -> Value {
    let mut s = sample_ns.to_vec();
    let n = s.len();
    let mean = if n == 0 {
        None
    } else {
        Some(s.iter().sum::<u64>() as f64 / n as f64 / 1e6)
    };
    json!({
        "n": n,
        "mean_ms": mean,
        "p50_ms": percentile_ms(&mut s.clone(), 0.50),
        "p95_ms": percentile_ms(&mut s.clone(), 0.95),
        "p99_ms": percentile_ms(&mut s.clone(), 0.99),
        "max_ms": percentile_ms(&mut s, 1.0),
    })
}

/// Resident set size of this process, in bytes. `ps` reports kibibytes on macOS and Linux. Windows is not supported,
/// and the value is then `null`.
pub fn rss_bytes() -> Option<u64> {
    let out = Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    let kib: u64 = String::from_utf8_lossy(&out.stdout).trim().parse().ok()?;
    Some(kib * 1024)
}

/// Bytes of all files under `path`.
pub fn disk_bytes(path: &Path) -> u64 {
    let mut total = 0;
    if let Ok(entries) = fs::read_dir(path) {
        for e in entries.flatten() {
            let p = e.path();
            total += if p.is_dir() {
                disk_bytes(&p)
            } else {
                e.metadata().map(|m| m.len()).unwrap_or(0)
            };
        }
    }
    total
}

/// A fresh, empty directory under the system temporary directory, named for this run and the case.
pub fn fresh_dir(case: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("charms-suite-{}-{case}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

/// Runs `f` and returns its result with the elapsed time.
pub fn timed<T>(f: impl FnOnce() -> T) -> (T, Duration) {
    let t = Instant::now();
    let out = f();
    (out, t.elapsed())
}

pub fn command_text(program: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(program).args(args).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// Writes `environment-rust.json` into the results directory: machine, toolchain, commit and crate versions. The
/// Python harness writes its own record. Both are written once per run, apart from the measurements.
pub fn write_environment(dir: &Path) {
    let dirty = command_text("git", &["status", "--porcelain"])
        .map(|s| !s.is_empty())
        .unwrap_or(true);
    let turbovec =
        fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.lock"))
            .ok()
            .and_then(|text| {
                let mut lines = text.lines();
                while let Some(line) = lines.next() {
                    if line.trim() == "name = \"turbovec\"" {
                        return lines
                            .next()
                            .and_then(|v| v.split('"').nth(1))
                            .map(str::to_string);
                    }
                }
                None
            });
    let env = json!({
        "os": command_text("uname", &["-srm"]),
        "macos_version": command_text("sw_vers", &["-productVersion"]),
        "cpu": command_text("sysctl", &["-n", "machdep.cpu.brand_string"]),
        "model": command_text("sysctl", &["-n", "hw.model"]),
        "logical_cpus": command_text("sysctl", &["-n", "hw.ncpu"]),
        "memory_bytes": command_text("sysctl", &["-n", "hw.memsize"]).and_then(|v| v.parse::<u64>().ok()),
        "rustc": command_text("rustc", &["-V"]),
        "commit": command_text("git", &["rev-parse", "HEAD"]),
        "working_tree_dirty": dirty,
        "turbovec": turbovec,
        "rss_unit": "bytes",
    });
    fs::write(
        dir.join("environment-rust.json"),
        serde_json::to_string_pretty(&env).expect("serialise the environment") + "\n",
    )
    .expect("write the environment record");
}

/// Appends one record to `public.jsonl` in the results directory.
pub fn append(dir: &Path, record: &Value) {
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("public.jsonl"))
        .expect("open public.jsonl");
    writeln!(f, "{record}").expect("write a record");
}

/// Builds a collection of `rows` documents in a fresh directory, flushed to disk, in batches of 1000. Returns the
/// database, the collection and the directory.
pub fn build(
    case: &str,
    rows: u64,
    dim: usize,
    seed: u64,
) -> (
    charms_core::VectorDB,
    std::sync::Arc<charms_core::Collection>,
    PathBuf,
) {
    let root = fresh_dir(case);
    let db = charms_core::VectorDB::open(&root).expect("open the database");
    let col = db
        .create_collection("c", Some(dim), 4)
        .expect("create the collection");
    let mut next = 0u64;
    while next < rows {
        let end = (next + 1000).min(rows);
        let recs: Vec<Record> = (next..end).map(|i| record(seed, i, dim)).collect();
        col.add_many(&recs).expect("add_many");
        next = end;
    }
    db.flush().expect("flush");
    (db, col, root)
}

/// The metadata of document `id`: `tenant`, `category` and `sku`. Used by every group.
pub fn meta(id: u64) -> Vec<(String, MetaValue)> {
    vec![
        (
            "tenant".into(),
            MetaValue::Text(format!("T{}", id % TENANTS)),
        ),
        ("category".into(), MetaValue::Integer((id % 7) as i64)),
        ("sku".into(), MetaValue::Integer((id % 100) as i64)),
    ]
}

/// Heap probes for the examples: live values with `bench-heap`, zeros without it.
#[cfg(feature = "bench-heap")]
pub fn heap_now() -> isize {
    crate::heap::current()
}

#[cfg(not(feature = "bench-heap"))]
pub fn heap_now() -> isize {
    0
}

#[cfg(feature = "bench-heap")]
pub fn heap_peak() -> isize {
    crate::heap::peak()
}

#[cfg(not(feature = "bench-heap"))]
pub fn heap_peak() -> isize {
    0
}

#[cfg(feature = "bench-heap")]
pub fn heap_reset_peak() {
    crate::heap::reset_peak()
}

#[cfg(not(feature = "bench-heap"))]
pub fn heap_reset_peak() {}

#[cfg(feature = "bench-heap")]
pub fn heap_allocs() -> (u64, u64) {
    (crate::heap::allocations(), crate::heap::allocated_bytes())
}

#[cfg(not(feature = "bench-heap"))]
pub fn heap_allocs() -> (u64, u64) {
    (0, 0)
}
