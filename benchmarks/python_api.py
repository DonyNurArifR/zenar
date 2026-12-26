#!/usr/bin/env python3
"""Benchmark of the Python API: insertion, search, retrieval quality and persistence.

Measures the Python call path: the timing wraps the call into the Rust core, so each figure includes the bindings.
The Rust suite (`crates/charms-core/examples/suite.rs`) measures the core alone on the same data, so the difference
between the two is the cost of the Python layer.

The dataset and the queries are generated exactly as the Rust suite generates them (splitmix64, the same f32
arithmetic), so both suites measure the same vectors. The exact reference is computed here with numpy, in float64,
and compared with the Rust suite's reference (`retrieval-reference-rust.json`) to check both independently.

Usage:
  python benchmarks/python_api.py --rows 100000 --out <dir>
  --rows N        documents (default 100000)
  --dim D         dimension (default 384)
  --seed S        dataset seed (default 42); queries use seed ^ 0x51515151, as in the Rust suite
  --out DIR       results directory (default $TMPDIR/charms-bench-results/<commit>/)
  --only GROUPS   comma-separated subset of: insert, search, retrieval, persistence (default: all)

Writes `python.jsonl` and `environment-python.json` into the results directory.
"""

import argparse
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import numpy as np

import charms
from charms import VectorDB

TENANTS = 10
FILTER_TENANT = 3
WARMUP_ROWS = 5000
WARMUP_QUERIES = 50
MEASURED_QUERIES = 200
TOP_KS = (10, 50, 100)
BATCHES = (1, 32, 256, 1000)
MASK = (1 << 64) - 1


def splitmix(x):
    """splitmix64 on a numpy uint64 array, wrapping as the Rust code does."""
    x = (x + np.uint64(0x9E3779B97F4A7C15)).astype(np.uint64)
    z = x
    z = ((z ^ (z >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)).astype(np.uint64)
    z = ((z ^ (z >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)).astype(np.uint64)
    return z ^ (z >> np.uint64(31))


def vectors(seed, indices, dim):
    """Row i of the result is the Rust suite's `vector(seed, indices[i], dim)`, value for value."""
    indices = np.asarray(indices, dtype=np.uint64)
    state = splitmix(np.uint64(seed) ^ splitmix(indices))
    out = np.empty((len(indices), dim), dtype=np.float32)
    thousand = np.float32(1000.0)
    one = np.float32(1.0)
    for d in range(dim):
        state = splitmix(state)
        out[:, d] = (state % np.uint64(2000)).astype(np.float32) / thousand - one
    return out


def tenant_of(i):
    return f"T{i % TENANTS}"


def metadata_of(i):
    return {"tenant": tenant_of(i), "category": int(i % 7)}


def query_set(seed, dim):
    return vectors(seed ^ 0x51515151, np.arange(WARMUP_QUERIES + MEASURED_QUERIES), dim)


def percentiles_ms(ns):
    if not ns:
        return {"n": 0, "mean_ms": None, "p50_ms": None, "p95_ms": None, "p99_ms": None, "max_ms": None}
    a = np.sort(np.asarray(ns, dtype=np.float64))

    def at(p):
        rank = max(1, int(np.ceil(len(a) * p)))
        return float(a[rank - 1] / 1e6)

    return {"n": len(a), "mean_ms": float(a.mean() / 1e6), "p50_ms": at(0.50), "p95_ms": at(0.95),
            "p99_ms": at(0.99), "max_ms": float(a[-1] / 1e6)}


def rss_bytes():
    try:
        out = subprocess.run(["ps", "-o", "rss=", "-p", str(os.getpid())], capture_output=True, text=True).stdout
        return int(out.strip()) * 1024
    except (OSError, ValueError):
        return None


def disk_bytes(path):
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            total += os.path.getsize(os.path.join(root, f))
    return total


def command_text(*args):
    try:
        out = subprocess.run(args, capture_output=True, text=True, check=True).stdout.strip()
        return out or None
    except (OSError, subprocess.CalledProcessError):
        return None


def turbovec_version(repo):
    lock = Path(repo) / "Cargo.lock"
    if not lock.exists():
        return None
    lines = lock.read_text(encoding="utf-8").splitlines()
    for i, line in enumerate(lines):
        if line.strip() == 'name = "turbovec"' and i + 1 < len(lines):
            return lines[i + 1].split('"')[1]
    return None


def write_environment(out, repo):
    dirty = bool(command_text("git", "-C", str(repo), "status", "--porcelain"))
    env = {
        "os": f"{platform.system()} {platform.release()} {platform.machine()}",
        "macos_version": command_text("sw_vers", "-productVersion"),
        "cpu": command_text("sysctl", "-n", "machdep.cpu.brand_string"),
        "model": command_text("sysctl", "-n", "hw.model"),
        "logical_cpus": command_text("sysctl", "-n", "hw.ncpu"),
        "memory_bytes": command_text("sysctl", "-n", "hw.memsize"),
        "python": platform.python_version(),
        "python_executable": sys.executable,
        "numpy": np.__version__,
        "charms_package": getattr(charms, "__file__", None),
        "commit": command_text("git", "-C", str(repo), "rev-parse", "HEAD"),
        "working_tree_dirty": dirty,
        "turbovec": turbovec_version(repo),
        "rss_unit": "bytes",
    }
    (out / "environment-python.json").write_text(json.dumps(env, indent=2) + "\n", encoding="utf-8")


def append(out, record):
    with open(out / "python.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(record) + "\n")


def fresh(name):
    root = Path(tempfile.gettempdir()) / f"charms-pybench-{os.getpid()}-{name}"
    shutil.rmtree(root, ignore_errors=True)
    return root


INSERT_CASES = ("add_default", "add_durable", "add_many_b1", "add_many_b32", "add_many_b256", "add_many_b1000",
                "add_default_then_flush")
GUARANTEES = {
    "add_default": "not durable on return; synced every 1000 unsynced adds and by flush()",
    "add_durable": "each add synced (index and log) before it returns (durable=True)",
    "add_default_then_flush": "not durable on return; durable after the single flush() at the end",
}


def peak_rss_bytes():
    """Peak resident set size of this process. macOS reports bytes; Linux reports kibibytes. Other platforms: None."""
    import resource
    if sys.platform == "darwin":
        return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    if sys.platform.startswith("linux"):
        return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss) * 1024
    return None


def phase(name):
    # Memory marker for the peak-RSS investigation: one JSON line to $SUITE_PHASE_LOG when that variable is set.
    path = os.environ.get("SUITE_PHASE_LOG")
    if path:
        with open(path, "a", encoding="utf-8") as f:
            f.write(json.dumps({"t_ms": int(time.time() * 1000), "phase": name, "rss_bytes": rss_bytes(),
                                "threads": None, "heap_bytes": None, "heap_peak_bytes": None}) + "\n")


def insert_group(out, rows, dim, seed, only=None):
    for case in INSERT_CASES:
        if only is not None and case != only:
            continue
        durable = case == "add_durable"
        batch = int(case.split("_b")[1]) if case.startswith("add_many_b") else None
        root = fresh(case)
        db = VectorDB(str(root), durable=durable)
        col = db.create_collection("c", dimension=dim)
        phase(f"opened:{case}")
        rss_before = rss_bytes()
        lat = []
        measured_rows = 0
        nxt = 0
        # Whole-case interval, for checking the per-call sum. perf_counter does not advance during sleep on macOS.
        case_t = time.perf_counter_ns()
        while nxt < rows:
            end = min(nxt + (batch or 1), rows)
            if batch is None:
                v = vectors(seed, [nxt], dim)[0].tolist()
                m = metadata_of(nxt)
                t = time.perf_counter_ns()
                col.add(nxt, v, "doc", m)
                took = time.perf_counter_ns() - t
            else:
                recs = [dict(id=i, vector=x.tolist(), text="doc", metadata=metadata_of(i))
                        for i, x in zip(range(nxt, end), vectors(seed, np.arange(nxt, end), dim))]
                t = time.perf_counter_ns()
                col.add_many(recs)
                took = time.perf_counter_ns() - t
            if nxt >= WARMUP_ROWS:
                lat.append(took)
                measured_rows += end - nxt
            if end // 10000 != nxt // 10000:
                phase(f"rows:{case}:{end}")
            nxt = end
        phase(f"loop_done:{case}")
        flush_ms = None
        if case == "add_default_then_flush":
            t = time.perf_counter_ns()
            db.flush()
            flush_ms = (time.perf_counter_ns() - t) / 1e6
        case_elapsed_s = (time.perf_counter_ns() - case_t) / 1e9
        secs = sum(lat) / 1e9
        append(out, {
            "suite": "python", "group": "insert", "case": case,
            "params": {"rows": rows, "dim": dim, "seed": seed, "warmup_rows": WARMUP_ROWS,
                       "call": "add_many" if batch else "add", "batch_size": batch or 1,
                       "durability_path": "durable=True" if durable else "default",
                       "guarantee_on_return": GUARANTEES.get(case, "each call synced (index and log) before it "
                                                                   "returns; atomic per call")},
            "metrics": {
                "calls_measured": len(lat), "rows_measured": measured_rows,
                "call_latency": percentiles_ms(lat),
                "rows_per_s": measured_rows / secs if secs else None,
                "call_sum_s": secs, "case_elapsed_s": case_elapsed_s,
                "flush_ms": flush_ms,
                "documents_after": col.count(), "expected_documents": rows,
                "rss_before_bytes": rss_before, "rss_after_bytes": rss_bytes(),
                "peak_rss_bytes_process": peak_rss_bytes(),
                "disk_bytes": disk_bytes(root),
                "sync_counts": "not exposed to Python; see the Rust suite (write_stats)",
            },
        })
        del col, db
        shutil.rmtree(root, ignore_errors=True)
        phase(f"dropped:{case}")


def build(name, rows, dim, seed):
    root = fresh(name)
    db = VectorDB(str(root))
    col = db.create_collection("c", dimension=dim)
    data = vectors(seed, np.arange(rows), dim)
    for start in range(0, rows, 1000):
        end = min(start + 1000, rows)
        col.add_many([dict(id=i, vector=data[i].tolist(), text="doc", metadata=metadata_of(i))
                      for i in range(start, end)])
    return root, db, col, data


def search_group(out, rows, dim, seed):
    root, db, col, _ = build("search", rows, dim, seed)
    time.sleep(0.3)
    qs = query_set(seed, dim)
    matched_expected = sum(1 for i in range(rows) if i % TENANTS == FILTER_TENANT)
    for label, filtered in (("unfiltered", False), ("filtered", True)):
        for top_k in TOP_KS:
            kwargs = {"tenant": f"T{FILTER_TENANT}"} if filtered else {}
            for q in qs[:WARMUP_QUERIES]:
                col.search(q.tolist(), top_k=top_k, **kwargs)
            lat, lengths, wrong, violations = [], [], 0, 0
            expected = min(top_k, matched_expected if filtered else rows)
            for q in qs[WARMUP_QUERIES:]:
                ql = q.tolist()
                t = time.perf_counter_ns()
                hits = col.search(ql, top_k=top_k, **kwargs)
                lat.append(time.perf_counter_ns() - t)
                lengths.append(len(hits))
                if len(hits) != expected:
                    wrong += 1
                if filtered:
                    violations += sum(1 for h in hits if h["metadata"].get("tenant") != f"T{FILTER_TENANT}")
            append(out, {
                "suite": "python", "group": "search", "case": f"{label}_top{top_k}",
                "params": {"rows": rows, "dim": dim, "top_k": top_k,
                           "filter": f"tenant = T{FILTER_TENANT}" if filtered else "none",
                           "warmup_queries": WARMUP_QUERIES, "measured_queries": MEASURED_QUERIES,
                           "query_seed": seed ^ 0x51515151, "seed": seed},
                "metrics": {"latency": percentiles_ms(lat),
                            "results_per_query_min": min(lengths), "results_per_query_max": max(lengths),
                            "queries_with_wrong_result_count": wrong, "filter_violations": violations,
                            "rss_bytes": rss_bytes()},
            })
    del col, db
    shutil.rmtree(root, ignore_errors=True)


def exact_top(q, data, candidates, k):
    """Exact top-k by inner product in float64, ties broken by the smaller id."""
    scores = data[candidates].astype(np.float64) @ q.astype(np.float64)
    order = np.lexsort((candidates, -scores))[:k]
    return candidates[order].tolist()


def retrieval_group(out, rows, dim, seed, rust_reference):
    root, db, col, data = build("retrieval", rows, dim, seed)
    time.sleep(0.3)
    qs = query_set(seed, dim)[WARMUP_QUERIES:]
    all_ids = np.arange(rows)
    tenant_ids = np.array([i for i in range(rows) if i % TENANTS == FILTER_TENANT], dtype=np.int64)
    # Independent check of the Rust suite's exact reference: the same top-100 ids, query by query.
    if rust_reference is not None:
        same = 0
        for qi, q in enumerate(qs):
            py_top = exact_top(q, data, all_ids, 100)
            if py_top == rust_reference["exact_top_ids"][qi]:
                same += 1
        append(out, {
            "suite": "python", "group": "retrieval", "case": "reference_cross_check",
            "params": {"rows": rows, "dim": dim, "queries": len(qs), "top_k": 100, "seed": seed},
            "metrics": {"queries_with_identical_top100": same, "queries": len(qs),
                        "identical_fraction": same / len(qs),
                        "rust_reference_file": "retrieval-reference-rust.json"},
        })
    for label, filtered in (("unfiltered", False), ("filtered", True)):
        candidates = tenant_ids if filtered else all_ids
        for top_k in TOP_KS:
            kwargs = {"tenant": f"T{FILTER_TENANT}"} if filtered else {}
            recalls, perfect = [], 0
            for q in qs:
                exact = exact_top(q, data, candidates, top_k)
                got = [h["id"] for h in col.search(q.tolist(), top_k=top_k, **kwargs)]
                overlap = len(set(exact) & set(got))
                recall = overlap / max(1, min(top_k, len(exact)))
                recalls.append(recall)
                perfect += overlap == min(top_k, len(exact))
            append(out, {
                "suite": "python", "group": "retrieval", "case": f"{label}_recall_at{top_k}",
                "params": {"rows": rows, "dim": dim, "top_k": top_k, "bit_width": 4, "calibrated": False,
                           "queries": len(qs), "candidates": len(candidates), "seed": seed,
                           "filter": f"tenant = T{FILTER_TENANT}" if filtered else "none"},
                "metrics": {"recall_mean": float(np.mean(recalls)), "recall_min": float(np.min(recalls)),
                            "queries_with_full_recall": perfect,
                            "queries_with_full_recall_fraction": perfect / len(qs)},
            })
    del col, db
    shutil.rmtree(root, ignore_errors=True)


def persistence_group(out, rows, dim, seed):
    root, db, col, _ = build("persistence", rows, dim, seed)
    qs = query_set(seed, dim)[WARMUP_QUERIES:]
    rss_after_build = rss_bytes()
    for q in qs:
        col.search(q.tolist(), top_k=10)
    rss_after_search = rss_bytes()
    disk = disk_bytes(root)
    documents = col.count()
    del col, db
    opens = []
    for _ in range(5):
        t = time.perf_counter_ns()
        db = VectorDB(str(root))
        opens.append((time.perf_counter_ns() - t) / 1e6)
        del db
    reopened = VectorDB(str(root))
    reopened_count = reopened.get_collection("c").count() if hasattr(reopened, "get_collection") else None
    del reopened
    opens.sort()
    append(out, {
        "suite": "python", "group": "persistence", "case": "build_search_reopen",
        "params": {"rows": rows, "dim": dim, "opens": 5, "seed": seed},
        "metrics": {"documents_after_build": documents, "expected_documents": rows,
                    "reopened_documents": reopened_count, "disk_bytes": disk,
                    "disk_bytes_per_document": disk / rows,
                    "open_ms_p50": opens[len(opens) // 2], "open_ms_max": opens[-1],
                    "rss_after_build_bytes": rss_after_build, "rss_after_search_bytes": rss_after_search,
                    "rss_after_reopen_bytes": rss_bytes()},
    })
    shutil.rmtree(root, ignore_errors=True)


def default_out(repo):
    base = os.environ.get("TMPDIR", "/tmp")
    commit = command_text("git", "-C", str(repo), "rev-parse", "--short", "HEAD") or "unknown"
    return Path(base) / "charms-bench-results" / commit


def main():
    repo = Path(__file__).resolve().parent.parent
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=100_000)
    ap.add_argument("--dim", type=int, default=384)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", type=Path, default=None)
    ap.add_argument("--only", default="insert,search,retrieval,persistence")
    ap.add_argument("--case", default=None, help="insert only: run one durability case (see python_api.INSERT_CASES)")
    args = ap.parse_args()
    out = args.out or default_out(repo)
    out.mkdir(parents=True, exist_ok=True)
    write_environment(out, repo)
    groups = set(args.only.split(","))
    ref_path = out / "retrieval-reference-rust.json"
    rust_reference = json.loads(ref_path.read_text()) if ref_path.exists() else None
    if rust_reference is not None and (rust_reference["rows"] != args.rows or rust_reference["seed"] != args.seed):
        rust_reference = None
    if "insert" in groups:
        insert_group(out, args.rows, args.dim, args.seed, args.case)
    if "search" in groups:
        search_group(out, args.rows, args.dim, args.seed)
    if "retrieval" in groups:
        retrieval_group(out, args.rows, args.dim, args.seed, rust_reference)
    if "persistence" in groups:
        persistence_group(out, args.rows, args.dim, args.seed)
    print(f"results in {out}")


if __name__ == "__main__":
    main()
