#!/usr/bin/env python3
"""Bounded tests for the multi-writer benchmark runner."""

import contextlib
import importlib.util
import io
import json
from pathlib import Path
import re
import struct
from types import SimpleNamespace
import tempfile
import unittest


MODULE_PATH = Path(__file__).with_name("benchmark-multiwriter.py")
SPEC = importlib.util.spec_from_file_location("benchmark_multiwriter", MODULE_PATH)
BENCHMARK = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(BENCHMARK)


class StageEventTest(unittest.TestCase):
    def test_stage_event_is_bounded_json_and_marks_data_io(self):
        line = BENCHMARK.stage_start_event_line(
            "seed-smoke-data", "seed_data", "2026-11-23T01:02:03Z"
        )
        self.assertTrue(line.startswith(BENCHMARK.STAGE_START_PREFIX))
        event = json.loads(line[len(BENCHMARK.STAGE_START_PREFIX):])
        self.assertEqual(event, {
            "event": "stage-start",
            "key": "seed-smoke-data",
            "action": "seed_data",
            "data_io": True,
            "started_utc": "2026-11-23T01:02:03Z",
        })
        lookup = json.loads(
            BENCHMARK.stage_start_event_line("smoke-lookup-c1", "lookup", "s")[
                len(BENCHMARK.STAGE_START_PREFIX):
            ]
        )
        self.assertFalse(lookup["data_io"])
        self.assertIn("seed_data", BENCHMARK.DATA_STAGE_ACTIONS)
        self.assertIn("random_write", BENCHMARK.DATA_STAGE_ACTIONS)
        self.assertNotIn("lookup", BENCHMARK.DATA_STAGE_ACTIONS)


class TimestampTest(unittest.TestCase):
    def test_utc_formatter_preserves_nanoseconds_and_epoch_boundaries(self):
        self.assertEqual(
            BENCHMARK.format_utc_nanoseconds(0),
            "1970-01-01T00:00:00.000000000Z",
        )
        self.assertEqual(
            BENCHMARK.format_utc_nanoseconds(1),
            "1970-01-01T00:00:00.000000001Z",
        )
        self.assertEqual(
            BENCHMARK.format_utc_nanoseconds(999_999_999),
            "1970-01-01T00:00:00.999999999Z",
        )
        self.assertEqual(
            BENCHMARK.format_utc_nanoseconds(1_000_000_000),
            "1970-01-01T00:00:01.000000000Z",
        )
        self.assertEqual(
            BENCHMARK.format_utc_nanoseconds(1_700_000_000_123_456_789),
            "2023-11-14T22:13:20.123456789Z",
        )
        instants = (
            0,
            1,
            999_999_999,
            1_000_000_000,
            1_700_000_000_000_000_000,
            1_700_000_000_000_000_001,
        )
        formatted = [BENCHMARK.format_utc_nanoseconds(value)
                     for value in instants]
        self.assertEqual(formatted, sorted(formatted))
        self.assertEqual(len(formatted), len(set(formatted)))
        same_second = formatted[4:6]
        self.assertEqual(same_second[0][:-10], same_second[1][:-10])
        self.assertLess(same_second[0], same_second[1])

    def test_utc_formatter_is_rfc3339_utc_and_now_is_nanosecond_precise(self):
        pattern = re.compile(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
            r"\.[0-9]{9}Z"
        )
        value = BENCHMARK.utc_now_nanoseconds()
        self.assertIsNotNone(pattern.fullmatch(value))
        self.assertTrue(value.endswith("Z"))

    def test_stage_event_preserves_nanosecond_timestamp(self):
        timestamp = BENCHMARK.format_utc_nanoseconds(1_700_000_000_123_456_789)
        line = BENCHMARK.stage_start_event_line(
            "seed-smoke-data", "seed_data", timestamp
        )
        event = json.loads(line[len(BENCHMARK.STAGE_START_PREFIX):])
        self.assertEqual(event["started_utc"], timestamp)
        self.assertTrue(timestamp.endswith(".123456789Z"))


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
        runner.namespace_directories_live = 0
        runner.namespace_files_high_water = 0
        runner.namespace_directories_high_water = 0
        runner.namespace_entries_high_water = 0
        runner.account_objects("create", BENCHMARK.MAX_OBJECTS)
        self.assertEqual(runner.namespace_files_live, BENCHMARK.MAX_OBJECTS)
        self.assertEqual(runner.namespace_files_high_water, BENCHMARK.MAX_OBJECTS)
        with self.assertRaises(RuntimeError):
            runner.account_objects("create", 1)

    def test_directories_count_against_namespace_entries(self):
        files, directories, entries = BENCHMARK.project_namespace(
            "create", 0, 32, 999_968, 0
        )
        self.assertEqual((files, directories, entries), (999_968, 32, 1_000_000))
        with self.assertRaises(RuntimeError):
            BENCHMARK.project_namespace("create", 1, 0, files, directories)
        with self.assertRaises(RuntimeError):
            BENCHMARK.project_namespace("create", 32, 32, 999_968, 0)

    def test_flat_cap_cell_and_one_extra_directory_are_bounded(self):
        files, directories, entries = BENCHMARK.project_namespace(
            "create", BENCHMARK.MAX_OBJECTS, 0, 0, 0
        )
        self.assertEqual((files, directories, entries), (1_000_000, 0, 1_000_000))
        with self.assertRaises(RuntimeError):
            BENCHMARK.project_namespace("create", 1, 1, files, directories)

    def test_remove_dirs_cannot_underflow(self):
        with self.assertRaises(RuntimeError):
            BENCHMARK.project_namespace("remove_dirs", 1, -1, 0, 0)

    def test_measured_mutation_delete_removes_owned_directories(self):
        runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        runner.namespace_files_live = 0
        runner.namespace_directories_live = 0
        runner.namespace_entries_live = 0
        runner.namespace_files_high_water = 0
        runner.namespace_directories_high_water = 0
        runner.namespace_entries_high_water = 0
        runner.account_objects("create", 1_000, directories=32)
        calls = []

        def fake_run_workers(key, action, count, workers, **kwargs):
            calls.append((key, action, count, workers, kwargs))
            if action == "delete":
                runner.account_objects(action, count)
            elif action == "remove_dirs":
                runner.account_objects(action, 0, directories=-count)

        runner.run_workers = fake_run_workers
        runner.delete_mutation_cell(1_000, 32, "mut1000c32")

        self.assertEqual([(call[1], call[2], call[3]) for call in calls], [
            ("delete", 1_000, 32),
            ("remove_dirs", 32, 32),
        ])
        self.assertTrue(calls[1][4]["setup"])
        self.assertEqual(calls[1][4]["requested"], 32)
        self.assertEqual(runner.namespace_files_live, 0)
        self.assertEqual(runner.namespace_directories_live, 0)
        self.assertEqual(runner.namespace_entries_live, 0)


class MeasurementWindowTest(unittest.TestCase):
    def test_window_is_union_of_all_workers_not_max_individual_span(self):
        first, last, seconds, quality = BENCHMARK.global_measurement_window(
            [100, 200], [250, 300], 999
        )
        self.assertEqual((first, last, seconds), (100, 300, 0.0000002))
        self.assertIn("global first timed-operation start", quality)

    def test_window_falls_back_only_without_timed_operations(self):
        first, last, seconds, quality = BENCHMARK.global_measurement_window([], [], 12.5)
        self.assertEqual((first, last, seconds), (None, None, 12.5))
        self.assertIn("fallback", quality)


class InodeSidecarTest(unittest.TestCase):
    def write(self, root, worker, values):
        body = b"".join(struct.pack("<Q", value) for value in values)
        (root / f"worker-{worker}.inodes.bin").write_bytes(body)

    def test_cross_worker_alias_reduces_the_global_union(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self.write(root, 0, [5, 7])
            self.write(root, 1, [7, 9])
            result = BENCHMARK.read_inode_sidecars(root, 2, {0: 2, 1: 2})
            self.assertEqual(result["global_unique_inodes"], 3)
            self.assertEqual(result["files"], 2)
            self.assertEqual(result["errors"], [])

    def test_unsorted_or_duplicate_worker_sidecar_is_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self.write(root, 0, [5, 5])
            result = BENCHMARK.read_inode_sidecars(root, 1, {0: 2})
            self.assertTrue(any("strictly sorted" in error for error in result["errors"]))


class ArtifactTest(unittest.TestCase):
    def test_paths_are_distinct_and_existing_destinations_require_opt_in(self):
        with tempfile.TemporaryDirectory() as temporary:
            work = Path(temporary) / "isolated"
            report, summary, manifest = BENCHMARK.resolve_artifact_paths(
                temporary + "/report.json", temporary + "/summary.json", work
            )
            self.assertEqual(len({report, summary, manifest}), 3)
            with self.assertRaises(ValueError):
                BENCHMARK.resolve_artifact_paths(
                    temporary + "/same.json", temporary + "/same.json", work
                )
            with self.assertRaises(ValueError):
                BENCHMARK.resolve_artifact_paths(
                    temporary + "/summary.json.artifacts.json",
                    temporary + "/summary.json",
                    work,
                )
            summary.write_text("existing\n")
            with self.assertRaises(ValueError):
                BENCHMARK.ensure_artifact_destinations_available(
                    (report, summary, manifest), overwrite=False
                )
            self.assertEqual(
                BENCHMARK.ensure_artifact_destinations_available(
                    (report, summary, manifest), overwrite=True
                ),
                [str(summary)],
            )


class PercentileTest(unittest.TestCase):
    def test_percentiles_return_bucket_upper_bounds(self):
        histogram = {"100": 98, "200": 1, "300": 1}
        self.assertEqual(BENCHMARK.percentile_from_buckets(histogram, 50), 100)
        self.assertEqual(BENCHMARK.percentile_from_buckets(histogram, 99), 200)
        self.assertEqual(BENCHMARK.percentile_from_buckets(histogram, 100), 300)
        self.assertIsNone(BENCHMARK.percentile_from_buckets({}, 50))


class MeasurementSemanticsTest(unittest.TestCase):
    def test_list_units_distinguish_entries_from_directory_pages(self):
        semantics = BENCHMARK.measurement_semantics("list", 2.0, 50, 1_000)
        self.assertEqual(semantics["throughput_unit"], "entries_per_second")
        self.assertEqual(semantics["latency_unit"], "directory_page")
        self.assertEqual(semantics["pages_per_second"], 25)
        self.assertEqual(semantics["entries_per_page"], 20)

    def test_stateful_reuse_and_one_shot_comparison_are_explicit(self):
        semantics = BENCHMARK.measurement_semantics("append", 1.0, 0, 0)
        self.assertTrue(semantics["dataset_reuse"])
        self.assertEqual(semantics["comparison_class"], "ordered_observed_only")

    def test_sync_setup_barrier_precedes_timed_window(self):
        semantics = BENCHMARK.measurement_semantics("sync", 1.0, 0, 0)
        self.assertIn("before the first timed Sync(true)", semantics["setup_barrier"])
        self.assertIsNone(BENCHMARK.measurement_semantics("write", 1.0, 0, 0)["setup_barrier"])

    def test_sync_setup_bytes_are_not_lost_from_untimed_coverage(self):
        self.assertEqual(BENCHMARK.setup_or_untimed_bytes("sync", 262_144, 262_144), 262_144)
        self.assertEqual(BENCHMARK.setup_or_untimed_bytes("write", 262_144, 196_608), 65_536)

    def test_object_limit_wording_tracks_observed_high_water(self):
        reached = BENCHMARK.object_limit_resolution(
            BENCHMARK.MAX_OBJECTS, 0, BENCHMARK.MAX_OBJECTS
        )
        self.assertIn("was reached", reached)
        self.assertIn("Physical RF3 object files", reached)
        smoke = BENCHMARK.object_limit_resolution(5_000, 0, 5_000)
        self.assertIn("did not reach", smoke)

    def test_evidence_owns_no_one_million_cell(self):
        runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        plan = runner.plan_evidence()
        self.assertNotIn("metadata_1m_actions", plan["matrix"])
        self.assertIn("separate cap1m", plan["cap_scale"])
        runner.args = SimpleNamespace(profile="evidence")
        unrun = runner.not_run()
        cap_scale = next(item for item in unrun if 1_000_000 in item["scales"])
        self.assertIn("separate fresh-cluster cap1m", cap_scale["reason"])

    def test_cap_profile_and_cas_matrix_are_explicit(self):
        self.assertEqual(
            BENCHMARK.CAP_1M_MATRIX["actions"],
            {"lookup": [32], "stat": [32], "list": [1]},
        )
        self.assertEqual(BENCHMARK.EVIDENCE_MATRIX["cas_scale_all_concurrency"], 1_000)
        self.assertEqual(BENCHMARK.EVIDENCE_MATRIX["cas_10k_concurrency"], [1, 32])

    def test_oldcmp_profile_requires_scale_and_has_only_one_writer(self):
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                BENCHMARK.parse_args(["--profile", "oldcmp"])
        args = BENCHMARK.parse_args(["--profile", "oldcmp", "--compare-scale", "10000"])
        self.assertEqual(args.compare_scale, 10_000)
        runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        runner.args = args
        plan = runner.plan_compare_c1()
        self.assertEqual(plan["matrix"]["concurrency"], [1])
        self.assertIn("sync_reopen", plan["matrix"]["operations"])
        self.assertIn("not claimed to be byte-identical", plan["adapter"])

    def test_oldcmp_cleanup_snapshots_before_deleting_retained_data(self):
        runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        runner.args = SimpleNamespace(
            compare_warmup=True,
            compare_scale=10_000,
            compare_payload_bytes=4096,
            compare_append_bytes=1024,
        )
        workers = []
        usages = []
        runner.seed_dataset = lambda dataset, count, payload, salt, **kwargs: workers.append(
            ("seed", dataset, count, payload, kwargs)
        )
        runner.run_workers = lambda key, action, count, workers_count, **kwargs: workers.append(
            (key, action, count, workers_count, kwargs)
        )
        runner.usage = lambda label: usages.append(label)

        runner.run_compare_c1()

        self.assertEqual(usages, [
            "oldcmp-c1-n10000-legacy-equivalent",
            "oldcmp-c1-n10000-final",
        ])
        cleanup_keys = [
            item[0] for item in workers
            if item[0].startswith("cleanup-")
        ]
        self.assertIn("cleanup-meta10000", cleanup_keys)
        self.assertIn("cleanup-data10000", cleanup_keys)
        self.assertIn("cleanup-written10000", cleanup_keys)
        self.assertNotIn("cleanup-mut10000", cleanup_keys)
        random_read = next(
            item for item in workers
            if item[1] == "random_read" and item[0].startswith("randomread-n")
        )
        self.assertTrue(random_read[4]["randomize"])
        warmup_seeds = [item[1] for item in workers if item[0] == "seed" and item[3] >= 0]
        self.assertIn("warmup-meta", warmup_seeds)
        self.assertIn("warmup-data", warmup_seeds)


class ReportTest(unittest.TestCase):
    def test_interface_sampler_reports_host_counters_without_payload_claim(self):
        fields = BENCHMARK.NETWORK_STAT_FIELDS
        with tempfile.TemporaryDirectory() as temporary:
            statistics = Path(temporary) / "lo" / "statistics"
            statistics.mkdir(parents=True)
            for index, field in enumerate(fields):
                (statistics / field).write_text(str(100 + index) + "\n")
            before = BENCHMARK.interface_counters("lo", temporary)
            self.assertEqual(before["rx_bytes"], 100)
            for index, field in enumerate(fields):
                (statistics / field).write_text(str(250 + index) + "\n")
            after = BENCHMARK.interface_counters("lo", temporary)
            self.assertEqual(after["tx_errors"] - before["tx_errors"], 150)
            sampler = BENCHMARK.InterfaceSampler("lo", temporary)
            result = sampler.finish()
            self.assertEqual(result["status"], "observed")
            self.assertEqual(result["interface"], "lo")
            self.assertIn("not application payload", result["scope"])
            self.assertGreaterEqual(result["rx_plus_tx_bytes"], 0)

    def test_interface_sampler_rejects_path_like_names(self):
        with self.assertRaises(ValueError):
            BENCHMARK.interface_counters("../lo")
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                BENCHMARK.parse_args(["--network-interface", "../lo"])

    def test_evidence_arguments_and_compact_report_strip_samples(self):
        args = BENCHMARK.parse_args([
            "--profile", "evidence", "--summary-report", "/tmp/summary.json",
        ])
        self.assertEqual(args.profile, "evidence")
        self.assertEqual(args.summary_report, "/tmp/summary.json")
        cap_args = BENCHMARK.parse_args(["--profile", "cap1m"])
        self.assertEqual(cap_args.profile, "cap1m")
        self.assertFalse(cap_args.pprof)
        pprof_args = BENCHMARK.parse_args(["--profile", "smoke", "--pprof"])
        self.assertTrue(pprof_args.pprof)
        self.assertEqual(BENCHMARK.CAP_1M_MATRIX["file_count"], BENCHMARK.MAX_OBJECTS)
        runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        started_utc = BENCHMARK.format_utc_nanoseconds(1_700_000_000_123_456_789)
        finished_utc = BENCHMARK.format_utc_nanoseconds(1_700_000_001_123_456_789)
        report = {
            "version": 1, "success": True, "error": None, "started_utc": started_utc,
            "finished_utc": finished_utc, "profile": "evidence", "plan": {}, "object_limit": {},
            "matrix_reasons": {}, "not_run": [], "unsupported": [], "checks": [],
            "environment": {"binary_module": "large", "binary_sha256": "abc"},
            "configuration": {}, "discovery": {}, "raft_readiness": {}, "roles": {},
            "ports": {}, "work_directory": "/tmp/work", "commands": {}, "actual_matrix": {},
            "observed_concurrency_cells": [], "writer_processes_started": 2,
            "measurement_domains": {"raft_commit_latency": {"status": "unsupported"}},
            "rf3_verification": {"status": "spot_check_content_correlation_only", "verified_checkpoints": []},
            "stages": [{"key": "s", "results_directory": "/tmp/raw",
                         "worker_commands": ["raw"], "worker_results": ["raw"],
                         "worker_command_template": ["repeated", "command"]}],
            "usage_checkpoints": [], "server_processes": [], "cleanup": {},
        }
        compact = runner.compact_report(report)
        self.assertNotIn("binary_module", compact["environment"])
        self.assertEqual(compact["environment"]["binary_sha256"], "abc")
        self.assertEqual(compact["started_utc"], started_utc)
        self.assertEqual(compact["finished_utc"], finished_utc)
        self.assertLess(compact["started_utc"], compact["finished_utc"])
        self.assertNotIn("results_directory", compact["stages"][0])
        self.assertNotIn("worker_commands", compact["stages"][0])
        self.assertNotIn("worker_command_template", compact["stages"][0])
        self.assertEqual(compact["observed_concurrency_cells"], [])
        self.assertEqual(
            compact["rf3_verification"]["status"], "spot_check_content_correlation_only"
        )


if __name__ == "__main__":
    unittest.main()
