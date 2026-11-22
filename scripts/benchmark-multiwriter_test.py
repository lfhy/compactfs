#!/usr/bin/env python3
"""Bounded tests for the multi-writer benchmark runner."""

import importlib.util
from pathlib import Path
import unittest


MODULE_PATH = Path(__file__).with_name("benchmark-multiwriter.py")
SPEC = importlib.util.spec_from_file_location("benchmark_multiwriter", MODULE_PATH)
BENCHMARK = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(BENCHMARK)


class SplitTest(unittest.TestCase):
    def test_partitions_are_complete_and_disjoint(self):
        runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        for total in (0, 1, 31, 1_000, 10_000, 1_000_000):
            for workers in (1, 2, 4, 8, 16, 32):
                pieces = runner.split(total, workers)
                self.assertEqual(len(pieces), workers)
                self.assertEqual(sum(count for _, count in pieces), total)
                self.assertTrue(all(count >= 0 for _, count in pieces))

    def test_object_cap_rejects_overflow_and_tracks_high_water(self):
        runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        runner.namespace_files_live = 0
        runner.namespace_files_high_water = 0
        runner.account_objects("create", BENCHMARK.MAX_OBJECTS)
        self.assertEqual(runner.namespace_files_live, BENCHMARK.MAX_OBJECTS)
        self.assertEqual(runner.namespace_files_high_water, BENCHMARK.MAX_OBJECTS)
        with self.assertRaises(RuntimeError):
            runner.account_objects("create", 1)


class PercentileTest(unittest.TestCase):
    def test_percentiles_return_bucket_upper_bounds(self):
        histogram = {"100": 98, "200": 1, "300": 1}
        self.assertEqual(BENCHMARK.percentile_from_buckets(histogram, 50), 100)
        self.assertEqual(BENCHMARK.percentile_from_buckets(histogram, 99), 200)
        self.assertEqual(BENCHMARK.percentile_from_buckets(histogram, 100), 300)
        self.assertIsNone(BENCHMARK.percentile_from_buckets({}, 50))


class ReportTest(unittest.TestCase):
    def test_evidence_arguments_and_compact_report_strip_samples(self):
        args = BENCHMARK.parse_args([
            "--profile", "evidence", "--summary-report", "/tmp/summary.json",
        ])
        self.assertEqual(args.profile, "evidence")
        self.assertEqual(args.summary_report, "/tmp/summary.json")
        runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        report = {
            "version": 1, "success": True, "error": None, "started_utc": "s",
            "finished_utc": "f", "profile": "evidence", "plan": {}, "object_limit": {},
            "matrix_reasons": {}, "not_run": [], "unsupported": [], "checks": [],
            "environment": {"binary_module": "large", "binary_sha256": "abc"},
            "configuration": {}, "discovery": {}, "raft_readiness": {}, "roles": {},
            "ports": {}, "work_directory": "/tmp/work", "commands": {}, "actual_matrix": {},
            "scaling_vs_c1": [], "writer_processes_started": 2,
            "stages": [{"key": "s", "results_directory": "/tmp/raw",
                         "worker_commands": ["raw"], "worker_results": ["raw"],
                         "worker_command_template": ["repeated", "command"]}],
            "usage_checkpoints": [], "server_processes": [], "cleanup": {},
        }
        compact = runner.compact_report(report)
        self.assertNotIn("binary_module", compact["environment"])
        self.assertEqual(compact["environment"]["binary_sha256"], "abc")
        self.assertNotIn("results_directory", compact["stages"][0])
        self.assertNotIn("worker_commands", compact["stages"][0])
        self.assertNotIn("worker_command_template", compact["stages"][0])


if __name__ == "__main__":
    unittest.main()
