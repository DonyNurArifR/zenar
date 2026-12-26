"""Tests for benchmarks/memory_report.py. Run from the repository root:

    python3 -m unittest benchmarks/test_memory_report.py

Fixtures are written to temporary folders. Nothing under a real results folder is read or written.
"""

import hashlib
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import memory_report as mr  # noqa: E402

MB = 1_000_000


def write_jsonl(path, records):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")


def persistence_record(legacy_only, build=100 * MB):
    after = [100 * MB + 3 * MB * i for i in range(1, 11)]  # ten reopens, rising 3 MB each
    metrics = {
        "rss_after_build_bytes": build,
        "rss_reopen_series_stable_last_5": False,
        "reopen_series": [{"reopen": i + 1, "rss_after_close_bytes": a} for i, a in enumerate(after)],
    }
    if not legacy_only:
        tail = after[-5:]
        metrics["rss_after_close_last5_range_bytes"] = max(tail) - min(tail)
        metrics["rss_after_close_retained_by_cycle_bytes"] = [a - build for a in after]
        metrics["legacy_definitions"] = {"rss_reopen_series_stable_last_5": "window check"}
    return {"suite": "public", "group": "persistence", "case": "build_search_reopen", "metrics": metrics}


def memdiag_run(root, label, rep, retained_mb):
    """A memdiag-style run: baseline after the build, then one after_close record per cycle."""
    run = root / f"{label}-rep{rep}"
    base = 50 * MB
    recs = [{"phase": "after_build_dropped", "cycle": 0, "rss_bytes": base}]
    for c, r in enumerate(retained_mb, start=1):
        recs.append({"phase": "after_close", "cycle": c, "rss_bytes": base + int(r * MB),
                     "live_bytes": 96_000, "large_live_blocks": 0, "large_allocs_since": 14})
    write_jsonl(run / "memdiag.jsonl", recs)
    return run


class SuitePersistence(unittest.TestCase):
    def test_legacy_only_record_is_labelled_legacy(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            write_jsonl(root / "latency" / "public.jsonl", [persistence_record(legacy_only=True)])
            out = mr.suite_persistence_section(root)
            self.assertEqual(len(out), 1)
            self.assertEqual(out[0]["schema"], "legacy-only")
            self.assertIs(out[0]["legacy_rss_reopen_series_stable_last_5"], False)
            self.assertIsNone(out[0]["rss_after_close_last5_range_bytes"])
            self.assertIsNone(out[0]["rss_after_close_retained_by_cycle_bytes"])

    def test_named_fields_match_the_series(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            rec = persistence_record(legacy_only=False)
            write_jsonl(root / "latency" / "public.jsonl", [rec])
            out = mr.suite_persistence_section(root)[0]
            after = [s["rss_after_close_bytes"] for s in rec["metrics"]["reopen_series"]]
            self.assertEqual(out["schema"], "named-fields")
            self.assertEqual(out["rss_after_close_last5_range_bytes"], max(after[-5:]) - min(after[-5:]))
            self.assertEqual(out["rss_after_close_retained_by_cycle_bytes"], [a - 100 * MB for a in after])

    def test_records_from_other_cases_are_ignored(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            other = {"suite": "public", "group": "insert", "case": "add_default", "metrics": {}}
            write_jsonl(root / "latency" / "public.jsonl", [other])
            self.assertEqual(mr.suite_persistence_section(root), [])


class ReopenSeries(unittest.TestCase):
    def test_retained_is_current_minus_baseline_per_cycle(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            memdiag_run(root, "reopen-100000", 1, [10, 20, 30])
            memdiag_run(root, "reopen-100000", 2, [12, 22, 28])
            out = mr.reopen_section(root)
            self.assertEqual(len(out), 1)
            self.assertEqual(out[0]["repetitions"], 2)
            per_cycle = {c["cycle"]: c for c in out[0]["retained_per_cycle_bytes"]}
            self.assertEqual(per_cycle[1]["median"], 11 * MB)  # median of 10 and 12
            self.assertEqual(per_cycle[3]["min"], 28 * MB)
            self.assertEqual(per_cycle[3]["max"], 30 * MB)

    def test_range_is_over_cycles_per_repetition(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            memdiag_run(root, "reopen-100000", 1, [5, 40, 15])
            out = mr.reopen_section(root)[0]
            self.assertEqual(out["per_repetition"][0]["retained_min_bytes"], 5 * MB)
            self.assertEqual(out["per_repetition"][0]["retained_max_bytes"], 40 * MB)
            self.assertEqual(out["per_repetition"][0]["retained_at_last_cycle_bytes"], 15 * MB)


class ProcessPeaks(unittest.TestCase):
    def test_failed_processes_are_listed_and_excluded_from_statistics(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            rows = [
                {"label": "x", "exit": 0, "real_s": 1.0, "cpu_s": 0.5, "peak_rss_bytes": 100 * MB},
                {"label": "x", "exit": 0, "real_s": 1.2, "cpu_s": 0.6, "peak_rss_bytes": 120 * MB},
                {"label": "x", "exit": 127, "real_s": 0.1, "cpu_s": 0.0, "peak_rss_bytes": 20 * MB},
            ]
            write_jsonl(root / "process-metrics.jsonl", rows)
            out = mr.process_section(root)[0]
            self.assertEqual(out["peak_rss_bytes"]["n"], 2)
            self.assertEqual(out["peak_rss_bytes"]["median"], 110 * MB)
            self.assertEqual(len(out["failed"]), 1)
            self.assertEqual(len(out["repetitions"]), 3)  # every attempt stays in the output


class Outputs(unittest.TestCase):
    def _tree(self, root):
        write_jsonl(root / "latency" / "public.jsonl", [persistence_record(legacy_only=True)])
        memdiag_run(root, "reopen-100000", 1, [10, 20])
        write_jsonl(root / "process-metrics.jsonl",
                    [{"label": "x", "exit": 0, "real_s": 1.0, "cpu_s": 0.5, "peak_rss_bytes": 100 * MB}])

    @staticmethod
    def _digests(root):
        out = {}
        for dp, _, fs in os.walk(root):
            for f in fs:
                p = os.path.join(dp, f)
                with open(p, "rb") as fh:
                    out[p] = hashlib.sha256(fh.read()).hexdigest()
        return out

    def test_inputs_are_not_modified_and_outputs_are_written(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d) / "in"
            self._tree(root)
            before = self._digests(root)
            out = Path(d) / "report"
            self.assertEqual(mr.main([str(root), str(out)]), 0)
            self.assertEqual(self._digests(root), before)
            doc = json.loads((out / "summary.json").read_text(encoding="utf-8"))
            self.assertEqual(doc["schema"], mr.SCHEMA)
            md = (out / "summary.md").read_text(encoding="utf-8")
            self.assertIn("legacy-only", md)

    def test_existing_output_folder_is_refused(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d) / "in"
            self._tree(root)
            out = Path(d) / "report"
            out.mkdir()
            with self.assertRaises(FileExistsError):
                mr.main([str(root), str(out)])


if __name__ == "__main__":
    unittest.main()
