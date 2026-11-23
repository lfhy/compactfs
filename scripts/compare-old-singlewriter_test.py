#!/usr/bin/env python3
"""Static and unit tests for the legacy/current comparison coordinator."""

import importlib.util
import io
import contextlib
import json
from pathlib import Path
import tempfile
import unittest


MODULE_PATH = Path(__file__).with_name("compare-old-singlewriter.py")
SPEC = importlib.util.spec_from_file_location("compare_old_singlewriter", MODULE_PATH)
COMPARE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(COMPARE)


class StageNormalizationTest(unittest.TestCase):
    def test_first_distributed_commit_server_paths_include_cluster_commands(self):
        self.assertTrue(COMPARE.is_distributed_server_path("cmd/cluster.go"))
        self.assertTrue(COMPARE.is_distributed_server_path("cmd/cluster_meta.go"))
        self.assertTrue(COMPARE.is_distributed_server_path("cmd/cluster/gateway.go"))
        self.assertTrue(COMPARE.is_distributed_server_path("cmd/server/main.go"))
        self.assertFalse(COMPARE.is_distributed_server_path("cmd/blk.go"))
        self.assertFalse(COMPARE.is_distributed_server_path("fs/cluster/auth.go"))

    def test_current_sync_reopen_is_compared_as_legacy_sync(self):
        report = {
            "stages": [
                {"action": "sync_reopen", "scale": 1000, "concurrency": 1, "setup_only": False,
                 "failures": 0, "errors": [], "ops_per_second": 12.5, "MiB_per_second": 0,
                 "p50_us": 100, "p95_us": 200, "p99_us": 300},
                {"action": "stat", "scale": 1000, "concurrency": 1, "setup_only": False,
                 "failures": 0, "errors": [], "ops_per_second": 20, "MiB_per_second": 0,
                 "p50_ns": 500000, "p95_ns": 700000, "p99_ns": 900000},
                {"action": "stat", "scale": 1000, "concurrency": 1, "setup_only": True,
                 "failures": 0, "errors": [], "ops_per_second": 999, "p50_us": 1},
            ]
        }
        stages = COMPARE.stage_index(report, legacy=False)
        self.assertIn(("sync", 1000), stages)
        self.assertIn(("stat", 1000), stages)
        self.assertEqual(stages[("stat", 1000)]["p50_us"], 500.0)
        self.assertEqual(stages[("stat", 1000)]["p99_us"], 900.0)

    def test_duplicate_measured_stage_is_rejected(self):
        stage = {
            "action": "stat", "scale": 1000, "concurrency": 1, "setup_only": False,
            "failures": 0, "errors": [], "ops_per_second": 1, "p50_us": 1,
            "p95_us": 2, "p99_us": 3,
        }
        with self.assertRaises(COMPARE.CompareError):
            COMPARE.stage_index({"stages": [stage, dict(stage)]}, legacy=True)

    def test_failed_stage_is_not_summarized_as_measurement(self):
        stage = {
            "action": "write", "scale": 1000, "concurrency": 1, "setup_only": False,
            "failures": 1, "errors": ["boom"], "ops_per_second": 1, "p50_us": 1,
        }
        with self.assertRaises(COMPARE.CompareError):
            COMPARE.stage_index({"stages": [stage]}, legacy=True)


class AggregationTest(unittest.TestCase):
    def point(self, ops, p50):
        return {
            "operations": 1000, "bytes": 4096, "ops_per_second": ops,
            "MiB_per_second": 1.0, "p50_us": p50, "p95_us": p50 + 1,
            "p99_us": p50 + 2, "entries": 0, "pages": 0,
            "confirmation_boundary": "test", "percentile_method": "test",
        }

    def test_medians_and_ratios_use_paired_round_values(self):
        rounds = []
        for rnd, legacy_ops, current_ops in ((1, 100, 50), (2, 120, 60), (3, 110, 55)):
            rounds.append({
                "legacy": {"round": rnd, "scale": 1000, "stages": {("stat", 1000): self.point(legacy_ops, 10)}},
                "current": {"round": rnd, "scale": 1000, "stages": {("stat", 1000): self.point(current_ops, 20)}},
            })
        rows = COMPARE.aggregate(rounds, (1000,))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["legacy"]["median"]["ops_per_second"], 110)
        self.assertEqual(rows[0]["current"]["median"]["ops_per_second"], 55)
        self.assertAlmostEqual(rows[0]["current_over_legacy"]["ops_per_second"], 0.5)
        self.assertAlmostEqual(rows[0]["current_over_legacy"]["p50_latency"], 2.0)

    def test_unpaired_rounds_are_rejected(self):
        rounds = [{
            "legacy": {"round": 1, "scale": 1000, "stages": {("stat", 1000): self.point(10, 10)}},
            "current": {"round": 1, "scale": 1000, "stages": {}},
        }]
        with self.assertRaises(COMPARE.CompareError):
            COMPARE.aggregate(rounds, (1000,))

    def test_merge_rejects_missing_current_pair(self):
        legacy = [{"round": 1, "scale": 1000}]
        with self.assertRaises(COMPARE.CompareError):
            COMPARE.merge_round_records(legacy, [])


class ArtifactTest(unittest.TestCase):
    def test_current_legacy_equivalent_usage_requires_named_checkpoint(self):
        report = {
            "usage_checkpoints": [
                {"label": "oldcmp-c1-n1000-final", "objects": 1, "apparent_bytes": 2},
                {"label": "oldcmp-c1-n1000-legacy-equivalent", "objects": 3,
                 "apparent_bytes": 4, "allocated_bytes": 5,
                 "logical_write_bytes_at_checkpoint": 6},
            ]
        }
        usage = COMPARE.current_legacy_equivalent_usage(report, 1000)
        self.assertEqual(usage["checkpoint_label"], "oldcmp-c1-n1000-legacy-equivalent")
        self.assertEqual(usage["objects"], 3)
        self.assertIn("does not include Meta bbolt/WAL", usage["scope"])
        with self.assertRaises(COMPARE.CompareError):
            COMPARE.current_legacy_equivalent_usage({"usage_checkpoints": []}, 1000)

    def test_storage_observation_never_combines_different_scopes(self):
        rounds = [{
            "legacy": {
                "scale": 1000,
                "disk_usage": {"apparent_bytes": 100, "allocated_bytes": 120,
                               "regular_files": 5, "directories": 2},
            },
            "current": {
                "scale": 1000,
                "disk_usage": {"apparent_bytes": 300, "allocated_bytes": 360,
                               "objects": 7},
            },
        }]
        rows = COMPARE.storage_observation(rounds)
        self.assertEqual(len(rows), 1)
        self.assertTrue(rows[0]["ratio_suppressed"])
        self.assertEqual(rows[0]["legacy_full_volume"]["apparent_bytes"], 100)
        self.assertEqual(rows[0]["current_data_backends"]["objects"], 7)
        self.assertNotIn("current_over_legacy", rows[0])

    def test_report_publication_never_replaces_existing_json(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            output = directory / "report.json"
            COMPARE.write_json_no_replace(output, {"first": True})
            original = output.read_bytes()
            with self.assertRaises(COMPARE.CompareError):
                COMPARE.write_json_no_replace(output, {"second": True})
            self.assertEqual(output.read_bytes(), original)
            self.assertFalse(any(directory.glob(".*.part-*")))

    def test_refuses_existing_output_during_argument_parsing(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            work = root / "work"
            sources = root / "source"
            work.mkdir()
            sources.mkdir()
            output = root / "existing.json"
            output.write_text("{}\n")
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    COMPARE.parse_args([
                        "--legacy-source", str(sources),
                        "--current-source", str(sources),
                        "--work-root", str(work),
                        "--output", str(output),
                        "--allow-any-work-root",
                    ])


class CurrentProfileTest(unittest.TestCase):
    def test_oldcmp_profile_is_explicit_and_c1_only(self):
        runner = COMPARE_TEST_BENCHMARK.Benchmark.__new__(COMPARE_TEST_BENCHMARK.Benchmark)
        runner.args = type("Args", (), {
            "compare_scale": 10_000,
            "compare_payload_bytes": 4096,
            "compare_append_bytes": 1024,
        })()
        plan = runner.plan_compare_c1()
        self.assertEqual(plan["name"], "oldcmp-c1")
        self.assertEqual(plan["matrix"]["concurrency"], [1])
        self.assertEqual(plan["matrix"]["scale"], 10_000)
        self.assertIn("sync_reopen", plan["matrix"]["operations"])

    def test_oldcmp_requires_one_scale_and_positive_payloads(self):
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                COMPARE_TEST_BENCHMARK.parse_args(["--profile", "oldcmp"])
            with self.assertRaises(SystemExit):
                COMPARE_TEST_BENCHMARK.parse_args([
                    "--profile", "oldcmp", "--compare-scale", "1000",
                    "--compare-payload-bytes", "0",
                ])
        args = COMPARE_TEST_BENCHMARK.parse_args([
            "--profile", "oldcmp", "--compare-scale", "1000",
        ])
        self.assertEqual(args.compare_scale, 1000)
        self.assertTrue(args.compare_warmup)

    def test_oldcmp_resource_bound_covers_rf3_and_round_working_set(self):
        runner = COMPARE_TEST_BENCHMARK.Benchmark.__new__(COMPARE_TEST_BENCHMARK.Benchmark)
        runner.args = type("Args", (), {
            "profile": "oldcmp",
            "compare_scale": 100_000,
            "compare_payload_bytes": 4096,
            "compare_append_bytes": 1024,
            "min_free_gib": 10,
        })()
        runner.work_root = Path(tempfile.gettempdir())
        estimate = runner.resource_estimate()
        self.assertEqual(estimate["profile"], "oldcmp")
        self.assertGreaterEqual(estimate["estimated_logical_data_bytes"], 100_000 * (4096 + 1024 + 4096 + 4096))
        self.assertEqual(estimate["backend_multiplier"], 4)


# Keep the profile module isolated from this coordinator's imported names.
PROFILE_PATH = Path(__file__).with_name("benchmark-multiwriter.py")
PROFILE_SPEC = importlib.util.spec_from_file_location("benchmark_multiwriter_for_compare", PROFILE_PATH)
COMPARE_TEST_BENCHMARK = importlib.util.module_from_spec(PROFILE_SPEC)
PROFILE_SPEC.loader.exec_module(COMPARE_TEST_BENCHMARK)


if __name__ == "__main__":
    unittest.main()
