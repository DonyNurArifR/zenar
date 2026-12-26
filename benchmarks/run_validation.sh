#!/usr/bin/env bash
# Validation run of the benchmark suite. Creates a NEW results folder; refuses to overwrite one.
#
#   benchmarks/run_validation.sh <results-dir> [rows=100000] [rounds=450] [python=python3]
#
# Latency runs use the system allocator. Heap runs are a separate build with the `bench-heap` feature. Memory-sensitive
# cases each run in their own process, and peak RSS is read from the operating system (`/usr/bin/time`). The
# allocator comparison runs the same heap-feature binary with counting on and off, alternately, five times.
set -euo pipefail

OUT=${1:?usage: run_validation.sh <results-dir> [rows] [rounds] [python]}
ROWS=${2:-100000}
ROUNDS=${3:-450}
PY=${4:-python3}
REPO=$(cd "$(dirname "$0")/.." && pwd)
cd "$REPO"

if [ -e "$OUT" ]; then
  echo "refusing to overwrite $OUT" >&2
  exit 1
fi
mkdir -p "$OUT/latency" "$OUT/heap" "$OUT/python" "$OUT/logs" "$OUT/allocator-ab"
PM="$OUT/process-metrics.jsonl"
: > "$PM"

if [ "$(uname)" = "Darwin" ] && pmset -g batt 2>/dev/null | grep -q "Battery Power"; then
  echo "WARNING: on battery power. Lid-close sleep is not prevented; keep the lid open and the charger connected." >&2
fi

# Runs one process under the OS timer (benchmarks/timed_step.sh), and stops the run if it fails.
measure() {
  if ! "$REPO/benchmarks/timed_step.sh" "$OUT" "$@"; then
    echo "FAILED: $1, see $OUT/logs/$1.time" >&2
    exit 1
  fi
}

# Binaries are built first and then run directly, so the measured process is the benchmark itself.
cargo build --release --locked -q -p charms-core --example suite
SUITE=target/release/examples/suite
test_bin() {  # $1 = extra cargo args; prints the path of the library test executable
  cargo test --release --locked -p charms-core --lib $1 --no-run --message-format=json 2>/dev/null \
    | "$PY" -c 'import json,sys
for line in sys.stdin:
    try: m=json.loads(line)
    except ValueError: continue
    if m.get("reason")=="compiler-artifact" and m.get("profile",{}).get("test") and "lib" in m["target"]["kind"]:
        print(m["executable"]); break'
}
PLAIN_TEST=$(test_bin "")
HEAP_TEST=$(test_bin "--features bench-heap")
echo "latency test binary: $PLAIN_TEST"
echo "heap test binary:    $HEAP_TEST"

INSERT_CASES="add_default add_durable add_many_b1 add_many_b32 add_many_b256 add_many_b1000 add_default_then_flush"
# SKIP_SLOW=1 (repeat runs): the two cases that sync on every row, about 12 minutes each at 100,000 rows, are left out.
# The result folder records this, so that the repeat is not read as a complete run.
if [ "${SKIP_SLOW:-0}" = "1" ]; then
  INSERT_CASES="add_default add_many_b32 add_many_b256 add_many_b1000 add_default_then_flush"
fi
echo "insert cases: $INSERT_CASES" | tee "$OUT/cases.txt"

# 1. Concurrency and group commit, system allocator, with the library's test-build counters.
SUITE_OUT="$OUT/latency" SUITE_ROWS=$ROWS SUITE_SECS=10 SUITE_WARMUP=3 \
  measure latency_concurrency env SUITE_OUT="$OUT/latency" SUITE_ROWS=$ROWS SUITE_SECS=10 SUITE_WARMUP=3 \
  "$PLAIN_TEST" suite_internal --ignored --nocapture

# 2. Allocator overhead: same heap-feature binary, counting on and off, alternating, five repetitions, three cases.
for rep in 1 2 3 4 5; do
  for mode in 1 0; do
    for case in 1R1W 8R1W 16R4W; do
      d="$OUT/allocator-ab/rep${rep}-count${mode}-${case}"
      measure "ab_rep${rep}_count${mode}_${case}" env BENCH_HEAP_COUNTING=$mode SUITE_CASE=$case \
        SUITE_OUT="$d" SUITE_ROWS=$ROWS SUITE_SECS=10 SUITE_WARMUP=3 "$HEAP_TEST" suite_internal --ignored --nocapture
    done
  done
done

# 3. Public groups. Each memory-sensitive case is its own process; latency and heap are separate builds.
for case in $INSERT_CASES; do
  measure "latency_insert_${case}" "$SUITE" insert --case "$case" --rows "$ROWS" --out "$OUT/latency"
done
measure latency_search "$SUITE" search --rows "$ROWS" --out "$OUT/latency"
measure latency_retrieval "$SUITE" retrieval --rows "$ROWS" --out "$OUT/latency"
measure latency_persistence "$SUITE" persistence --rows "$ROWS" --out "$OUT/latency"
measure latency_recovery "$SUITE" recovery --rows "$ROWS" --out "$OUT/latency"
measure latency_compaction "$SUITE" compaction --rows "$ROWS" --rounds "$ROUNDS" --out "$OUT/latency"

cargo build --release --locked -q -p charms-core --example suite --features bench-heap
SUITE_HEAP=target/release/examples/suite
for case in $INSERT_CASES; do
  measure "heap_insert_${case}" env BENCH_HEAP_COUNTING=1 "$SUITE_HEAP" insert --case "$case" --rows "$ROWS" --out "$OUT/heap"
done
measure heap_persistence env BENCH_HEAP_COUNTING=1 "$SUITE_HEAP" persistence --rows "$ROWS" --out "$OUT/heap"
measure heap_compaction env BENCH_HEAP_COUNTING=1 "$SUITE_HEAP" compaction --rows "$ROWS" --rounds "$ROUNDS" --out "$OUT/heap"

# 4. Python API: insertion by case, search and persistence. Retrieval runs after the Rust retrieval, which writes the
#    reference the Python harness checks against.
for case in $INSERT_CASES; do
  measure "python_insert_${case}" "$PY" benchmarks/python_api.py --only insert --case "$case" --rows "$ROWS" --out "$OUT/python"
done
measure python_search_persistence "$PY" benchmarks/python_api.py --only search,persistence --rows "$ROWS" --out "$OUT/python"
cp "$OUT/latency/retrieval-reference-rust.json" "$OUT/python/" 2>/dev/null || true
measure python_retrieval "$PY" benchmarks/python_api.py --only retrieval --rows "$ROWS" --out "$OUT/python"

echo "done: $OUT"
