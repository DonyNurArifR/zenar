#!/usr/bin/env python3
"""Checks insertion timings in a results folder against the OS timer.

    python3 benchmarks/check_timing.py <results-dir>
    python3 benchmarks/check_timing.py --self-test

For each insert record that has call_sum_s and case_elapsed_s (records written after the timing fix):
  1. rows_per_s == rows_measured / call_sum_s       throughput and elapsed time come from the same calls
  2. call_sum_s <= case_elapsed_s                   the calls lie inside the case's interval
  3. case_elapsed_s <= real_s of its process        the case lies inside its process (real_s is from the OS)
Any failure exits with status 1.

Records without these fields (written before the fix) are listed and skipped.
A gap real_s - case_elapsed_s is process start-up, dataset setup, teardown and any time the machine was asleep.
The record cannot separate those, so a large gap is reported as a warning, with the CPU time, and does not fail.
"""

import json
import math
import sys
from pathlib import Path

GAP_WARN_S = 60.0
TOLERANCE_S = 0.5

# results file -> label prefix used in process-metrics.jsonl
SOURCES = {
    "latency/public.jsonl": "latency_insert_",
    "heap/public.jsonl": "heap_insert_",
    "python/python.jsonl": "python_insert_",
}


def problems_for(metrics, case, real_s):
    """Returns (problems, warnings) for one insert record."""
    problems, warnings = [], []
    rows = metrics["rows_measured"]
    call_sum = metrics["call_sum_s"]
    case_elapsed = metrics["case_elapsed_s"]
    rows_per_s = metrics["rows_per_s"]
    if rows_per_s is None or call_sum == 0:
        if rows == 0:
            return problems, warnings
        problems.append(f"{case}: rows_per_s missing with {rows} measured rows")
        return problems, warnings
    if not math.isclose(rows_per_s, rows / call_sum, rel_tol=1e-6):
        problems.append(f"{case}: rows_per_s {rows_per_s:.3f} != rows {rows} / call_sum_s {call_sum:.3f}")
    if call_sum > case_elapsed + TOLERANCE_S:
        problems.append(f"{case}: call_sum_s {call_sum:.3f} exceeds case_elapsed_s {case_elapsed:.3f}")
    if real_s is not None and case_elapsed > real_s + TOLERANCE_S:
        problems.append(f"{case}: case_elapsed_s {case_elapsed:.3f} exceeds the process real_s {real_s:.3f}")
    if real_s is not None and real_s - case_elapsed > GAP_WARN_S:
        warnings.append(
            f"{case}: real_s {real_s:.1f} is {real_s - case_elapsed:.1f} s above case_elapsed_s {case_elapsed:.1f} "
            f"(sleep, start-up, teardown or idle waits; the record cannot tell which)"
        )
    return problems, warnings


def load_metrics(root):
    path = root / "process-metrics.jsonl"
    if not path.exists():
        return {}
    out = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            row = json.loads(line)
            out[row["label"]] = row
    return out


def check_folder(root):
    metrics = load_metrics(root)
    problems, warnings, skipped, checked = [], [], [], 0
    for rel, prefix in SOURCES.items():
        path = root / rel
        if not path.exists():
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            rec = json.loads(line)
            if rec.get("group") != "insert":
                continue
            case = rec["case"]
            if "call_sum_s" not in rec["metrics"]:
                skipped.append(f"{rel} {case}")
                continue
            proc = metrics.get(prefix + case, {})
            real_s = proc.get("real_s")
            p, w = problems_for(rec["metrics"], f"{rel} {case}", real_s)
            problems += p
            warnings += w
            checked += 1
    print(f"{root}: {checked} insert records checked, {len(skipped)} skipped (no call_sum_s)")
    for s in skipped:
        print(f"  skipped: {s}")
    for w in warnings:
        print(f"  warn: {w}")
    for p in problems:
        print(f"  FAIL: {p}")
    return 1 if problems else 0


def self_test():
    ok = {"rows_measured": 95000, "call_sum_s": 745.0, "case_elapsed_s": 746.0, "rows_per_s": 95000 / 745.0}
    assert problems_for(ok, "ok", 760.0) == ([], []), "consistent record should pass"
    bad_rate = dict(ok, rows_per_s=ok["rows_per_s"] * 1.1)
    assert problems_for(bad_rate, "rate", 760.0)[0], "a rate that does not match the call sum must fail"
    bad_sum = dict(ok, call_sum_s=800.0)
    assert problems_for(bad_sum, "sum", 900.0)[0], "call sum beyond the case interval must fail"
    assert problems_for(ok, "real", 700.0)[0], "case interval beyond the process wall clock must fail"
    gap = problems_for(ok, "gap", 33364.0)
    assert gap[0] == [] and gap[1], "a large gap must warn, not fail"
    print("self-test passed: 5 cases")
    return 0


def main(argv):
    if argv == ["--self-test"]:
        return self_test()
    if len(argv) != 1:
        print(__doc__)
        return 2
    return check_folder(Path(argv[0]))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
