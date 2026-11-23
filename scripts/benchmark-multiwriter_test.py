#!/usr/bin/env python3
"""Bounded tests for the multi-writer benchmark runner."""

import contextlib
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import re
import struct
from types import SimpleNamespace
import tempfile
import unittest
from unittest import mock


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

    def test_finalize_writes_linked_report_summary_manifest(self):
        with tempfile.TemporaryDirectory() as temporary:
            paths = [Path(temporary) / name for name in ("report.json", "summary.json", "manifest.json")]
            manifest = BENCHMARK.finalize_artifacts(
                {"version": 1, "success": False, "error": "interrupted"},
                *paths, lambda report: {"success": report["success"], "artifacts": []},
            )
            self.assertTrue(all(path.is_file() for path in paths))
            summary = json.loads(paths[1].read_text())
            self.assertEqual(summary["report_artifact"]["sha256"], manifest["report"]["sha256"])
            self.assertEqual(summary["artifact_manifest_path"], str(paths[2]))
            self.assertEqual(manifest["summary"]["path"], str(paths[1]))

    def test_interrupt_during_error_report_retries_after_cleanup(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            args = BENCHMARK.parse_args([
                "--profile", "evidence", "--work-root", temporary,
                "--report", str(root / "report.json"),
                "--summary-report", str(root / "summary.json"),
            ])
            runner = BENCHMARK.Benchmark(args)
            runner.assert_clean_source = mock.Mock(side_effect=KeyboardInterrupt())
            reports = []

            def report(success, error):
                reports.append((success, error))
                if len(reports) == 1:
                    raise KeyboardInterrupt()
                return {"success": success, "error": error}

            runner.report = report
            runner.compact_report = lambda report: dict(report)
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(KeyboardInterrupt):
                    runner.execute()
            self.assertEqual(len(reports), 2)
            self.assertEqual(reports[-1], (False, "interrupted before report construction"))
            self.assertEqual(json.loads((root / "report.json").read_text())["success"], False)
            self.assertTrue((root / "summary.json.artifacts.json").is_file())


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
        runner.args = BENCHMARK.parse_args(["--profile", "evidence"])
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


class PayloadConfigurationTest(unittest.TestCase):
    """Pure in-process matrix wiring tests, not cluster or fault evidence."""

    def test_defaults_limits_and_profile_restrictions(self):
        for profile in ("evidence", "full"):
            with self.subTest(profile=profile):
                args = BENCHMARK.parse_args(["--profile", profile])
                self.assertEqual(args.data_payload_bytes, 65_536)
                self.assertEqual(args.append_payload_bytes, 4_096)
                boundary = BENCHMARK.parse_args([
                    "--profile", profile, "--data-payload-bytes", "1",
                    "--append-payload-bytes", str(8 << 20),
                ])
                self.assertEqual(boundary.data_payload_bytes, 1)
                self.assertEqual(boundary.append_payload_bytes, 8 << 20)
                reverse_boundary = BENCHMARK.parse_args([
                    "--profile", profile, "--data-payload-bytes", str(8 << 20),
                    "--append-payload-bytes", "1",
                ])
                self.assertEqual(reverse_boundary.data_payload_bytes, 8 << 20)
                self.assertEqual(reverse_boundary.append_payload_bytes, 1)
                for option in ("--data-payload-bytes", "--append-payload-bytes"):
                    for value in ("0", "-1", str((8 << 20) + 1), "not-a-number"):
                        with self.subTest(option=option, value=value):
                            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                                BENCHMARK.parse_args(["--profile", profile, option, value])
        for profile in ("smoke", "cap1m", "oldcmp"):
            base = ["--profile", profile]
            if profile == "oldcmp":
                base += ["--compare-scale", "1000"]
            for option in ("--data-payload-bytes", "--append-payload-bytes"):
                with self.subTest(profile=profile, option=option):
                    with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                        BENCHMARK.parse_args(base + [option, "4096"])

    @staticmethod
    def matrix_trace(profile, data=None, append=None):
        argv = ["--profile", profile]
        if data is not None:
            argv += ["--data-payload-bytes", str(data)]
        if append is not None:
            argv += ["--append-payload-bytes", str(append)]
        runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        runner.args = BENCHMARK.parse_args(argv)
        runner.usage_snapshots = [{}]
        seeds, workers = [], []
        runner.seed_dataset = lambda dataset, count, payload, salt, **kwargs: seeds.append(
            (dataset, count, payload, salt, kwargs)
        )
        runner.run_workers = lambda key, action, count, concurrency, **kwargs: workers.append(
            (key, action, count, concurrency, kwargs)
        )
        for name in ("correctness_ranges", "run_metadata_reads", "snapshot", "delete_dataset",
                     "run_mutation_scale", "run_cas_scale", "run_cas_race", "usage",
                     "assert_rf3_replication"):
            setattr(runner, name, lambda *args, **kwargs: None)
        runner.backend_roots = lambda: []
        getattr(runner, "run_" + profile)()
        return runner, seeds, workers

    def test_4k_payload_wires_all_data_actions_without_changing_matrix(self):
        for profile in ("evidence", "full"):
            with self.subTest(profile=profile):
                default, base_seeds, base_workers = self.matrix_trace(profile)
                runner, seeds, workers = self.matrix_trace(profile, 4096, 4096)
                plan = getattr(runner, "plan_" + profile)()
                self.assertEqual(plan["data_payload_bytes"], 4096)
                self.assertEqual(plan["append_payload_bytes"], 4096)
                self.assertIn("planned inputs", plan["payload_scope"])
                self.assertIn("Different payload sizes", plan["payload_scope"])
                default_plan = getattr(default, "plan_" + profile)()
                self.assertEqual((default_plan["data_payload_bytes"], default_plan["append_payload_bytes"]),
                                 (65_536, 4_096))
                self.assertEqual(default_plan["matrix"], plan["matrix"])
                self.assertEqual(
                    [(dataset, count, salt, kwargs) for dataset, count, _, salt, kwargs in base_seeds],
                    [(dataset, count, salt, kwargs) for dataset, count, _, salt, kwargs in seeds],
                )
                def without_payload(rows):
                    return [(key, action, count, concurrency,
                             {k: v for k, v in kwargs.items() if k != "payload_bytes"})
                            for key, action, count, concurrency, kwargs in rows]
                self.assertEqual(without_payload(base_workers), without_payload(workers))
                data_seeds = [(dataset, count, payload) for dataset, count, payload, _, _ in seeds
                              if dataset.startswith("readdata")]
                self.assertTrue(all(payload == 65_536 for dataset, _, payload, _, _ in base_seeds
                                    if dataset.startswith("readdata")))
                self.assertEqual([item[1] for item in data_seeds], [1_000, 10_000, 100_000])
                self.assertTrue(all(item[2] == 4096 for item in data_seeds))
                self.assertTrue(all(payload == 0 for dataset, _, payload, _, _ in seeds
                                    if dataset.startswith("appenddata")))
                for action in ("random_read", "random_write", "write", "append", "verify_dataset", "sync"):
                    relevant = [kwargs for _, found, _, _, kwargs in workers if found == action]
                    self.assertTrue(relevant, action)
                    self.assertTrue(all(item["payload_bytes"] == 4096 for item in relevant), action)
                    default_relevant = [kwargs for _, found, _, _, kwargs in base_workers if found == action]
                    expected_default = 4_096 if action == "append" else 65_536
                    self.assertTrue(all(item["payload_bytes"] == expected_default for item in default_relevant), action)
                chunks = [kwargs["payload_bytes"] for _, action, _, _, kwargs in workers
                          if action == "chunk_write"]
                self.assertTrue(chunks)
                self.assertTrue(all(size == 1 << 20 for size in chunks))
                self.assertEqual(BENCHMARK.MAX_OBJECTS, 1_000_000)
                self.assertEqual(BENCHMARK.CAP_1M_MATRIX["file_count"], 1_000_000)
                self.assertEqual(plan["matrix"]["all_concurrency"], [1, 2, 4, 8, 16, 32])
                if profile == "full":
                    self.assertIn(1_000_000, [count for dataset, count, _, _, _ in seeds
                                             if dataset.startswith("meta")])
                data_key = ("data_scales_all_concurrency" if profile == "evidence" else "data_scales")
                self.assertEqual(plan["matrix"][data_key], [1_000, 10_000])

    def test_append_payload_is_independent_of_data_payload(self):
        for profile in ("evidence", "full"):
            runner, _, workers = self.matrix_trace(profile, 4096, 123)
            plan = getattr(runner, "plan_" + profile)()
            self.assertEqual(plan["append_payload_bytes"], 123)
            append_sizes = [kwargs["payload_bytes"] for _, action, _, _, kwargs in workers
                            if action == "append"]
            self.assertTrue(append_sizes)
            self.assertTrue(all(size == 123 for size in append_sizes))

    def test_larger_payloads_increase_resource_estimate_without_lowering_default(self):
        for profile in ("evidence", "full"):
            with self.subTest(profile=profile):
                runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
                runner.work_root = "/unused"
                with mock.patch.object(BENCHMARK.shutil, "disk_usage",
                                       return_value=SimpleNamespace(free=1 << 60)):
                    runner.args = BENCHMARK.parse_args(["--profile", profile])
                    baseline = runner.resource_estimate()
                    runner.args = BENCHMARK.parse_args([
                        "--profile", profile, "--data-payload-bytes", "4096",
                    ])
                    smaller = runner.resource_estimate()
                    runner.args = BENCHMARK.parse_args([
                        "--profile", profile, "--data-payload-bytes", "8388608",
                        "--append-payload-bytes", "8388608",
                    ])
                    larger = runner.resource_estimate()
                self.assertEqual(smaller["estimated_logical_data_bytes"], baseline["estimated_logical_data_bytes"])
                self.assertGreater(larger["estimated_logical_data_bytes"], baseline["estimated_logical_data_bytes"])
                self.assertIn("not a physical-space guarantee", larger["estimate_scope"])

    def test_unaccepted_plan_keeps_requested_payload_without_claiming_matrix(self):
        plan = BENCHMARK.unaccepted_plan("evidence", 5000, 301)
        self.assertEqual(plan["name"], "evidence")
        self.assertEqual(plan["data_payload_bytes"], 5000)
        self.assertEqual(plan["append_payload_bytes"], 301)
        self.assertIn("plan was accepted", plan["status"])
        self.assertNotIn("matrix", plan)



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
        runner.args = args
        started_utc = BENCHMARK.format_utc_nanoseconds(1_700_000_000_123_456_789)
        finished_utc = BENCHMARK.format_utc_nanoseconds(1_700_000_001_123_456_789)
        report = {
            "version": 1, "success": True, "error": None, "started_utc": started_utc,
            "finished_utc": finished_utc, "profile": "evidence", "plan": runner.plan_evidence(), "object_limit": {},
            "execution_progress": {"plan_accepted": True, "cluster_started": False, "stages_recorded": 1},
            "matrix_reasons": {}, "not_run": [], "unsupported": [], "checks": [],
            "environment": {"binary_module": "large", "binary_sha256": "abc"},
            "configuration": {}, "discovery": {}, "raft_readiness": {}, "roles": {},
            "ports": {}, "work_directory": "/tmp/work", "commands": {}, "actual_matrix": {},
            "observed_concurrency_cells": [], "writer_processes_started": 2,
            "measurement_domains": {"raft_commit_latency": {"status": "unsupported"}},
            "rf3_verification": {"status": "spot_check_content_correlation_only", "verified_checkpoints": []},
            "stages": [{"key": "s", "client_payload_bytes_argument": 4096,
                         "results_directory": "/tmp/raw",
                         "worker_commands": ["raw"], "worker_results": ["raw"],
                         "worker_command_template": ["repeated", "command"]}],
            "stage_payload_arguments": [
                {"key": "s", "action": "write", "setup_only": False,
                 "client_payload_bytes_argument": 4096},
            ],
            "usage_checkpoints": [], "server_processes": [], "cleanup": {},
        }
        compact = runner.compact_report(report)
        self.assertEqual(compact["plan"]["data_payload_bytes"], 65_536)
        self.assertEqual(compact["execution_progress"]["stages_recorded"], 1)
        self.assertEqual(compact["stages"][0]["client_payload_bytes_argument"], 4096)
        self.assertEqual(compact["stage_payload_arguments"][0]["key"], "s")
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


class SpecialStageReportTest(unittest.TestCase):
    class FakeRangeProcess:
        """Minimal runner-boundary stand-in; no product or network is started."""

        def __init__(self, name, argv, work, env):
            self.name = name
            self.process = self
            self.log = io.StringIO()
            result = Path(argv[argv.index("-result") + 1])
            result.write_text(json.dumps({
                "bytes": 16 << 20,
                "timed_bytes": 16 << 20,
                "operations": 16,
                "failures": 0,
                "measurement_seconds": 0.1,
                "measure_start_unix_ns": 1_000_000_000,
                "measure_finish_unix_ns": 1_100_000_000,
                "latency_buckets": [{"upper_us": 100, "count": 16}],
            }))

        def wait(self, timeout=None):
            return 0

        def poll(self):
            return 0

        def terminate(self):
            return None

        def owned_group_members(self):
            return []

    def make_runner(self, temporary):
        root = Path(temporary)
        args = BENCHMARK.parse_args([
            "--profile", "evidence", "--work-root", temporary,
            "--report", str(root / "report.json"),
            "--summary-report", str(root / "summary.json"),
        ])
        runner = BENCHMARK.Benchmark(args)
        runner.gateway = "http://127.0.0.1:12345"
        runner.leader_index = 0
        runner.artifact_paths = BENCHMARK.resolve_artifact_paths(
            args.report, args.summary_report, runner.work
        )
        return runner

    def produce_special_stages(self, runner):
        # Invoke the real stage constructors. Their external process results
        # are controlled fixtures, not real cluster or performance evidence.
        runner.current_scale = 100_000
        runner.run_command = mock.Mock(return_value=SimpleNamespace(stdout='{"bytes":1234}'))
        runner.snapshot("snapshot-before-1m-n100000")
        runner.run_workers = mock.Mock(return_value=BENCHMARK.Stage(
            "correctness-prepare", {"wall_seconds": 0.1}
        ))
        runner.run_child_direct = mock.Mock(return_value={"verified": 32, "checks": {"verified": True}})
        runner.delete_shared_file = mock.Mock()
        sampler = mock.Mock()
        sampler.start.return_value = sampler
        sampler.finish.return_value = {}
        interface = mock.Mock()
        interface.finish.return_value = {"status": "fixture"}
        with mock.patch.object(BENCHMARK, "OwnedProcess", self.FakeRangeProcess), \
                mock.patch.object(BENCHMARK, "wait_until"), \
                mock.patch.object(BENCHMARK, "ProcSampler", return_value=sampler), \
                mock.patch.object(BENCHMARK, "InterfaceSampler", return_value=interface):
            runner.correctness_ranges()

    def test_real_special_stage_shapes_and_both_report_paths(self):
        with tempfile.TemporaryDirectory() as temporary, contextlib.redirect_stderr(io.StringIO()):
            runner = self.make_runner(temporary)
            self.produce_special_stages(runner)
            self.assertEqual([stage["action"] for stage in runner.stages], [
                "snapshot_create", "multi_writer_disjoint_ranges",
            ])
            self.assertTrue(all(stage["setup_only"] is False for stage in runner.stages))
            for success, error in [(True, None), (False, "later failure")]:
                report = runner.report(success, error)
                self.assertEqual(report["success"], success)
                self.assertEqual(report["error"], error)
                self.assertEqual([stage["setup_only"] for stage in report["stage_payload_arguments"]],
                                 [False, False])
                self.assertEqual(len(report["actual_matrix"]), 2)
            # Existing stage records from before the fix omitted this field.
            # Coverage already interpreted the omission as measured; the
            # payload projection must preserve that same interpretation.
            del runner.stages[0]["setup_only"]
            legacy = runner.report(False, "legacy stage")
            self.assertIs(legacy["stage_payload_arguments"][0]["setup_only"], False)
            self.assertNotIn("setup_only", legacy["stages"][0])

    def test_execute_persists_success_failure_and_fallback_artifacts(self):
        for mode in ("success", "failure", "fallback"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as temporary, \
                    contextlib.redirect_stderr(io.StringIO()):
                runner = self.make_runner(temporary)
                runner.assert_clean_source = mock.Mock()
                runner.initialise_files = mock.Mock()
                runner.build = mock.Mock()
                runner.environment_report = mock.Mock(return_value={})
                runner.resource_estimate = mock.Mock(return_value={"accepted": True})
                runner.start_cluster = mock.Mock()

                def plan():
                    self.produce_special_stages(runner)
                    if mode != "success":
                        raise RuntimeError("synthetic later failure")

                runner.run_plan = plan
                if mode == "fallback":
                    real_report = runner.report
                    report_calls = []

                    def interrupt_first_report(success, error=None):
                        report_calls.append((success, error))
                        if len(report_calls) == 1:
                            raise KeyboardInterrupt("report interrupted")
                        return real_report(success, error)

                    runner.report = interrupt_first_report
                    with self.assertRaises(KeyboardInterrupt):
                        runner.execute()
                    self.assertEqual(len(report_calls), 2)
                else:
                    self.assertEqual(runner.execute(), 0 if mode == "success" else 1)

                report_path = Path(temporary) / "report.json"
                summary_path = Path(temporary) / "summary.json"
                manifest_path = Path(temporary) / "summary.json.artifacts.json"
                report = json.loads(report_path.read_text())
                summary = json.loads(summary_path.read_text())
                manifest = json.loads(manifest_path.read_text())
                self.assertEqual(report["success"], mode == "success")
                self.assertEqual(summary["success"], mode == "success")
                self.assertEqual(report["execution_progress"]["stages_recorded"], 2)
                self.assertEqual([stage["setup_only"] for stage in report["stage_payload_arguments"]],
                                 [False, False])
                self.assertEqual(manifest["report"]["sha256"], hashlib.sha256(report_path.read_bytes()).hexdigest())
                self.assertEqual(manifest["summary"]["sha256"], hashlib.sha256(summary_path.read_bytes()).hexdigest())
                self.assertEqual(summary["report_artifact"]["sha256"], manifest["report"]["sha256"])
                if mode == "failure":
                    self.assertIn("synthetic later failure", report["error"])
                elif mode == "fallback":
                    self.assertEqual(report["error"], "interrupted before report construction")


if __name__ == "__main__":
    unittest.main()
