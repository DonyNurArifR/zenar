#!/usr/bin/env bash
# Runs one benchmark process under the OS timer and appends one line to <out>/process-metrics.jsonl.
#
#   benchmarks/timed_step.sh <out> <label> <command...>
#
# real_s is the OS wall clock for the process. It includes any time the machine is asleep, so it is an outer bound.
# cpu_s is user plus system time. Each insert record carries case_elapsed_s, which excludes sleep on macOS; check_timing.py
# compares the two. On macOS the process runs under `caffeinate -dims`, which stops idle and display sleep. It does not
# stop lid-close sleep on battery, so keep the machine on power with the lid open for a run.
set -uo pipefail

OUT=${1:?usage: timed_step.sh <out> <label> <command...>}
LABEL=${2:?label}
shift 2
mkdir -p "$OUT/logs"
ERR="$OUT/logs/$LABEL.time"
LOG="$OUT/logs/$LABEL.out"
PM="$OUT/process-metrics.jsonl"

start=$(date +%s)
if [ "$(uname)" = "Darwin" ]; then
  TIMER=(/usr/bin/time -l)
  if command -v caffeinate >/dev/null 2>&1; then TIMER=(/usr/bin/time -l caffeinate -dims); fi
else
  TIMER=(/usr/bin/time -v)
fi

"${TIMER[@]}" "$@" >"$LOG" 2>"$ERR"
rc=$?

if [ "$(uname)" = "Darwin" ]; then
  peak=$(awk '/maximum resident set size/ {print $1}' "$ERR")
  times=$(awk '{for (i = 2; i <= NF; i++) {
      if ($i == "real") r = $(i - 1)
      if ($i == "user") u = $(i - 1)
      if ($i == "sys") s = $(i - 1)
    }} END {if (r != "") print r, u + s}' "$ERR")
  real_s=${times%% *}
  cpu_s=${times##* }
else
  peak=$(awk -F': ' '/Maximum resident set size/ {print $2 * 1024}' "$ERR")
  real_s=null
  cpu_s=$(awk -F': ' '/User time/ {u = $2} /System time/ {s = $2} END {if (u != "") print u + s; else print "null"}' "$ERR")
fi

printf '{"label":"%s","exit":%s,"wall_s":%s,"real_s":%s,"cpu_s":%s,"peak_rss_bytes":%s}\n' \
  "$LABEL" "$rc" "$(( $(date +%s) - start ))" "${real_s:-null}" "${cpu_s:-null}" "${peak:-null}" >> "$PM"
exit "$rc"
