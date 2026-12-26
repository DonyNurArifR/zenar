#!/usr/bin/env python3
"""Memory report, schema "charms-memory-report/2". Reads a results folder and writes summary.json and summary.md into a
new output folder. It never writes into the input folder, and it does not change any earlier result.

    python3 benchmarks/memory_report.py <input-folder> <output-folder>

Input layout (any part may be missing):
  process-metrics.jsonl        one line per fresh process: label, exit, real_s, cpu_s, peak_rss_bytes (OS maximum)
  <label>-rep<k>/memdiag.jsonl (or memdiag-py.jsonl) per-cycle records from memdiag or the Python diagnostic (phases after_build_dropped, while_open,
                               after_close, after_step). Current RSS is `rss_bytes` of each record. Rust counters
                               (`live_bytes`, `peak_bytes`, large allocations) exist only for memdiag runs.
  <label>-rep<k>/env.txt       commit and power state recorded before and after the process

Definitions (fixed here, and stated in the output):
  peak RSS        OS maximum resident set size of one fresh process (from /usr/bin/time). Repetitions are fresh
                  processes; the statistics are over those.
  current RSS     RSS sampled at a lifecycle point (ps), not a maximum.
  retained RSS    current RSS at cycle c minus current RSS after the build was dropped (cycle 0). It is reported per
                  cycle, and as the minimum and maximum over cycles 1..N for each repetition.
  Rust counters   in-process allocator counters. They are NOT OS memory and are reported in their own section.
"""

import json
import os
import platform
import statistics
import subprocess
import sys
from pathlib import Path

SCHEMA = "charms-memory-report/2"
MB = 1e6


def load_jsonl(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def stats(values):
    v = [x for x in values if x is not None]
    if not v:
        return {"n": 0, "median": None, "min": None, "max": None}
    return {"n": len(v), "median": statistics.median(v), "min": min(v), "max": max(v)}


def process_section(root):
    rows = load_jsonl(root / "process-metrics.jsonl")
    by_label = {}
    for r in rows:
        by_label.setdefault(r["label"], []).append(r)
    out = []
    for label, reps in sorted(by_label.items()):
        peaks = [r.get("peak_rss_bytes") for r in reps if r.get("exit") == 0]
        out.append({
            "label": label,
            "failed": [r for r in reps if r.get("exit") != 0],
            "peak_rss_bytes": stats(peaks),
            "real_s": stats([r.get("real_s") for r in reps if r.get("exit") == 0]),
            "cpu_s": stats([r.get("cpu_s") for r in reps if r.get("exit") == 0]),
            "repetitions": [{"exit": r.get("exit"), "real_s": r.get("real_s"), "cpu_s": r.get("cpu_s"),
                             "peak_rss_bytes": r.get("peak_rss_bytes")} for r in reps],
        })
    return out


def power_of(run_dir):
    env = run_dir / "env.txt"
    if not env.exists():
        return None
    text = env.read_text(encoding="utf-8")
    before = [l for l in text.splitlines() if l.startswith("power_before")]
    after = [l for l in text.splitlines() if l.startswith("power_after")]
    return {"before": before[0].split(":", 1)[1].strip() if before else None,
            "after": after[0].split(":", 1)[1].strip() if after else None}


def reopen_section(root):
    series = {}
    for run in sorted(p for p in root.iterdir() if p.is_dir() and "-rep" in p.name):
        mem = next((run / n for n in ("memdiag.jsonl", "memdiag-py.jsonl") if (run / n).exists()), None)
        if mem is None:
            continue
        label, rep = run.name.rsplit("-rep", 1)
        recs = load_jsonl(mem)
        base = next((r for r in recs if r["phase"] in ("after_build_dropped", "start")), None)
        if base is None:
            continue
        steps = {r["cycle"]: r for r in recs if r["phase"] in ("after_close", "after_step") and r["cycle"] >= 1}
        if not steps:
            continue
        cycles = sorted(steps)
        baseline = base["rss_bytes"]
        retained = {c: steps[c]["rss_bytes"] - baseline for c in cycles}
        series.setdefault(label, []).append({
            "rep": rep,
            "cycles": len(cycles),
            "baseline_rss_bytes": baseline,
            "current_rss_bytes_by_cycle": [steps[c]["rss_bytes"] for c in cycles],
            "retained_rss_bytes_by_cycle": [retained[c] for c in cycles],
            "retained_min_bytes": min(retained.values()),
            "retained_max_bytes": max(retained.values()),
            "retained_at_last_cycle_bytes": retained[cycles[-1]],
            "power": power_of(run),
        })
    out = []
    for label, reps in sorted(series.items()):
        n_cycles = min(r["cycles"] for r in reps)
        per_cycle = []
        for i in range(n_cycles):
            vals = [r["retained_rss_bytes_by_cycle"][i] for r in reps]
            per_cycle.append({"cycle": i + 1, **stats(vals)})
        out.append({
            "label": label,
            "repetitions": len(reps),
            "retained_max_bytes_over_cycles": stats([r["retained_max_bytes"] for r in reps]),
            "retained_at_last_cycle_bytes": stats([r["retained_at_last_cycle_bytes"] for r in reps]),
            "retained_per_cycle_bytes": per_cycle,
            "per_repetition": reps,
        })
    return out


def suite_persistence_section(root):
    """Reopen fields written by the suite's persistence case (benchmarks' build_search_reopen record).

    `rss_reopen_series_stable_last_5` is a legacy window check (last five after-close values within 16 MiB), kept for
    compatibility. The named fields `rss_after_close_last5_range_bytes` and `rss_after_close_retained_by_cycle_bytes`
    are written by newer runs; older records have only the legacy field and are reported as "legacy-only".
    """
    out = []
    for name in ("latency/public.jsonl", "heap/public.jsonl"):
        for rec in load_jsonl(root / name):
            if rec.get("group") != "persistence" or rec.get("case") != "build_search_reopen":
                continue
            m = rec["metrics"]
            has_new = "rss_after_close_retained_by_cycle_bytes" in m
            out.append({
                "source": name,
                "schema": "named-fields" if has_new else "legacy-only",
                "legacy_rss_reopen_series_stable_last_5": m.get("rss_reopen_series_stable_last_5"),
                "rss_after_close_last5_range_bytes": m.get("rss_after_close_last5_range_bytes") if has_new else None,
                "rss_after_close_retained_by_cycle_bytes": m.get("rss_after_close_retained_by_cycle_bytes") if has_new else None,
                "rss_after_build_bytes": m.get("rss_after_build_bytes"),
            })
    return out


def rust_counter_section(root):
    out = []
    for run in sorted(p for p in root.iterdir() if p.is_dir() and "-rep" in p.name):
        mem = run / "memdiag.jsonl"
        if not mem.exists():
            continue
        recs = load_jsonl(mem)
        closes = [r for r in recs if r["phase"] in ("after_close", "after_step") and r["cycle"] >= 1]
        if not closes or "live_bytes" not in closes[0]:
            continue
        out.append({
            "run": run.name,
            "live_bytes_after_close_max": max(r["live_bytes"] for r in closes),
            "large_blocks_live_after_close_max": max(r["large_live_blocks"] for r in closes),
            "large_allocations_per_cycle_median": statistics.median(r["large_allocs_since"] for r in closes),
            "note": "in-process allocator counters; not OS memory",
        })
    return out


def environment(root):
    commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True,
                            cwd=Path(__file__).resolve().parent.parent).stdout.strip()
    return {
        "commit": commit,
        "platform": platform.platform(),
        "machine": platform.machine(),
        "wrapper": "/usr/bin/time -l (macOS maximum resident set size), no caffeinate",
        "allocator": "macOS libmalloc (system allocator). Counting allocators in the diagnostic forward every call to it.",
        "input": str(root),
    }


LIMITATIONS = [
    "macOS only. Peak RSS is libmalloc's view. Linux and Windows are not measured by these runs.",
    "Freed large allocations can stay resident in libmalloc's 'Malloc Large (empty)' regions. Such memory is not live and "
    "is not returned by malloc_zone_pressure_relief in these runs; this report does not classify it further.",
    "Counted Rust heap bytes are separate from OS memory and are not added to it.",
    "Python processes use the system allocator without counters, so only OS memory is reported for them.",
    "The wrapper is the same for every process in this report. Results from other wrappers (caffeinate, earlier "
    "runner) are not comparable with it and are not included here.",
    "Repetitions are few (3 to 5). The statistics are descriptive; they are not confidence intervals.",
]


def markdown(doc):
    lines = [f"# Memory report ({SCHEMA})", "", f"commit {doc['environment']['commit']}, {doc['environment']['platform']}",
             "", "## Peak RSS per fresh process (OS maximum, MB)", "",
             "| label | n ok | failed | median | min | max | real s (median) | cpu s (median) |", "|---|---|---|---|---|---|---|---|"]
    for p in doc["process_peaks"]:
        s = p["peak_rss_bytes"]
        fmt = lambda v: f"{v / MB:.1f}" if v is not None else "-"
        lines.append(f"| {p['label']} | {s['n']} | {len(p['failed'])} | {fmt(s['median'])} | {fmt(s['min'])} | {fmt(s['max'])} | "
                     f"{p['real_s']['median'] or '-'} | {p['cpu_s']['median'] or '-'} |")
    lines += ["", "## Reopen: retained RSS (current RSS minus cycle-0 RSS, MB)", "",
              "| label | reps | max over cycles (median [min-max]) | last cycle (median [min-max]) |", "|---|---|---|---|"]
    for r in doc["reopen_series"]:
        m, l = r["retained_max_bytes_over_cycles"], r["retained_at_last_cycle_bytes"]
        lines.append(f"| {r['label']} | {r['repetitions']} | {m['median'] / MB:.1f} [{m['min'] / MB:.1f}-{m['max'] / MB:.1f}] | "
                     f"{l['median'] / MB:.1f} [{l['min'] / MB:.1f}-{l['max'] / MB:.1f}] |")
    if doc.get("suite_persistence"):
        lines += ["", "## Suite persistence case (reopen fields)", "",
                  "| source | schema | legacy window flag | last-5 range (MB) | retained by cycle (MB, first, last) |",
                  "|---|---|---|---|---|"]
        for p in doc["suite_persistence"]:
            rng = p["rss_after_close_last5_range_bytes"]
            ret = p["rss_after_close_retained_by_cycle_bytes"]
            retxt = f"{ret[0] / MB:.1f}, {ret[-1] / MB:.1f}" if ret else "-"
            lines.append(f"| {p['source']} | {p['schema']} | {p['legacy_rss_reopen_series_stable_last_5']} | "
                         f"{rng / MB:.2f} | {retxt} |" if rng is not None else
                         f"| {p['source']} | {p['schema']} | {p['legacy_rss_reopen_series_stable_last_5']} | - | {retxt} |")
    lines += ["", "## Rust allocator counters (in-process, not OS memory)", ""]
    for c in doc["rust_counters"]:
        lines.append(f"- {c['run']}: live after close max {c['live_bytes_after_close_max']} B, large blocks live after close "
                     f"max {c['large_blocks_live_after_close_max']}, large allocations per cycle median "
                     f"{c['large_allocations_per_cycle_median']}")
    lines += ["", "## Limitations", ""] + [f"- {x}" for x in LIMITATIONS]
    return "\n".join(lines) + "\n"


def main(argv):
    if len(argv) != 2:
        print(__doc__)
        return 2
    root, out = Path(argv[0]), Path(argv[1])
    if not root.is_dir():
        print(f"no such folder: {root}", file=sys.stderr)
        return 1
    out.mkdir(parents=True, exist_ok=False)
    doc = {
        "schema": SCHEMA,
        "environment": environment(root),
        "process_peaks": process_section(root),
        "reopen_series": reopen_section(root),
        "suite_persistence": suite_persistence_section(root),
        "rust_counters": rust_counter_section(root),
        "limitations": LIMITATIONS,
    }
    (out / "summary.json").write_text(json.dumps(doc, indent=2), encoding="utf-8")
    (out / "summary.md").write_text(markdown(doc), encoding="utf-8")
    print(f"wrote {out / 'summary.json'} and {out / 'summary.md'}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
