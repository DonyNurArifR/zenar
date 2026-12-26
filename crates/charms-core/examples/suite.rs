//! Benchmark suite for the public Rust API. Writes JSON Lines and an environment record into a results directory.
//!
//! Usage:
//!   cargo run --release -p charms-core --example suite -- <group> [--case NAME] [--rows N] [--dim D] [--seed S]
//!                                                         [--rounds R] [--batch B] [--readers K] [--out DIR]
//! Groups: insert, search, retrieval, persistence, recovery, compaction, all.
//!
//! Heap readings need `--features bench-heap`, which installs the counting allocator, and the switch
//! `BENCH_HEAP_COUNTING=1|0` chooses whether counting is on for the run. Latency runs use the system allocator and do
//! not pass the feature.
//!
//! Each case in its own process is the rule for memory-sensitive groups: run `--case` once per case.

#[path = "suite/common.rs"]
mod common;
#[path = "suite/compaction.rs"]
mod compaction;
#[path = "suite/insert.rs"]
mod insert;
#[path = "suite/persistence.rs"]
mod persistence;
#[path = "suite/phase.rs"]
mod phase;
#[path = "suite/retrieval.rs"]
mod retrieval;
#[path = "suite/search.rs"]
mod search;

#[cfg(feature = "bench-heap")]
#[path = "suite/heap.rs"]
mod heap;

use std::path::PathBuf;

struct Args {
    group: String,
    case: Option<String>,
    rows: u64,
    dim: usize,
    seed: u64,
    rounds: u64,
    batch: u64,
    readers: usize,
    out: Option<PathBuf>,
}

fn parse() -> Args {
    let mut args = std::env::args().skip(1);
    let mut a = Args {
        group: String::new(),
        case: None,
        rows: 100_000,
        dim: 384,
        seed: 42,
        rounds: 450,
        batch: 1000,
        readers: 8,
        out: None,
    };
    while let Some(arg) = args.next() {
        let mut value = || args.next().unwrap_or_else(|| panic!("{arg} needs a value"));
        match arg.as_str() {
            "--case" => a.case = Some(value()),
            "--rows" => a.rows = value().parse().expect("--rows N"),
            "--dim" => a.dim = value().parse().expect("--dim D"),
            "--seed" => a.seed = value().parse().expect("--seed S"),
            "--rounds" => a.rounds = value().parse().expect("--rounds R"),
            "--batch" => a.batch = value().parse().expect("--batch B"),
            "--readers" => a.readers = value().parse().expect("--readers K"),
            "--out" => a.out = Some(PathBuf::from(value())),
            other if a.group.is_empty() => a.group = other.to_string(),
            other => panic!("unexpected argument {other:?}"),
        }
    }
    if a.group.is_empty() {
        panic!(
            "usage: suite <insert|search|retrieval|persistence|recovery|compaction|all> [options]"
        );
    }
    a
}

fn default_out() -> PathBuf {
    let base = std::env::var("TMPDIR").unwrap_or_else(|_| "/tmp".into());
    let commit = common::command_text("git", &["rev-parse", "--short", "HEAD"])
        .unwrap_or_else(|| "unknown".into());
    PathBuf::from(base)
        .join("charms-bench-results")
        .join(commit)
}

fn main() {
    let a = parse();
    #[cfg(feature = "bench-heap")]
    {
        let on = std::env::var("BENCH_HEAP_COUNTING")
            .map(|v| v != "0")
            .unwrap_or(true);
        heap::set_counting(on);
    }
    let dir = a.out.clone().unwrap_or_else(default_out);
    std::fs::create_dir_all(&dir).expect("create the results directory");
    common::write_environment(&dir);
    let all = a.group == "all";
    let only = a.case.as_deref();
    match a.group.as_str() {
        "insert" => insert::run(&dir, a.rows, a.dim, a.seed, only),
        "search" => search::run(&dir, a.rows, a.dim, a.seed),
        "retrieval" => retrieval::run(&dir, a.rows, a.dim, a.seed),
        "persistence" => persistence::run(&dir, a.rows, a.dim, a.seed),
        "recovery" => persistence::recovery(&dir, a.rows, a.dim, a.seed),
        "compaction" => compaction::run(&dir, a.rows, a.dim, a.seed, a.rounds, a.batch, a.readers),
        "all" => {
            insert::run(&dir, a.rows, a.dim, a.seed, None);
            search::run(&dir, a.rows, a.dim, a.seed);
            retrieval::run(&dir, a.rows, a.dim, a.seed);
            persistence::run(&dir, a.rows, a.dim, a.seed);
            persistence::recovery(&dir, a.rows, a.dim, a.seed);
            compaction::run(&dir, a.rows, a.dim, a.seed, a.rounds, a.batch, a.readers);
        }
        other => panic!("unknown group {other:?}"),
    }
    let _ = all;
    println!("results in {}", dir.display());
}
