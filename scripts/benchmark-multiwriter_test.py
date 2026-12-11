#!/usr/bin/env python3
"""Bounded tests for the multi-writer benchmark runner."""

import contextlib
import hashlib
import importlib.util
import io
import json
import os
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


class WorkRootTest(unittest.TestCase):
    def test_default_is_disk2(self):
        self.assertEqual(BENCHMARK.parse_args([]).work_root, "/srv/compactfs-xfs/disk2")

    def test_rejects_data1_and_outside_before_creating_any_work(self):
        for value in ("/data1", "/data1/datanext", "/tmp", "/srv/compactfs-xfs/disk20"):
            with self.subTest(value=value), mock.patch.object(BENCHMARK.tempfile, "mkdtemp") as create:
                args = BENCHMARK.parse_args(["--work-root", value])
                with self.assertRaises(ValueError):
                    BENCHMARK.Benchmark(args)
                create.assert_not_called()

    def test_resolves_symlinks_and_rejects_escape_before_creation(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            allowed = root / "disk2"
            allowed.mkdir()
            safe = allowed / "owned"
            safe.mkdir()
            (allowed / "inside").symlink_to(safe, target_is_directory=True)
            outside = root / "data1"
            outside.mkdir()
            (allowed / "escape").symlink_to(outside, target_is_directory=True)
            with mock.patch.object(BENCHMARK, "WORK_ROOTS", (allowed,)):
                self.assertEqual(BENCHMARK.validate_work_root(allowed / "inside"), safe)
                for value in (allowed / "escape", allowed / "escape" / "new", allowed / ".." / "data1"):
                    with self.subTest(value=value), mock.patch.object(BENCHMARK.tempfile, "mkdtemp") as create:
                        args = BENCHMARK.parse_args(["--work-root", str(value)])
                        with self.assertRaises((ValueError, FileNotFoundError)):
                            BENCHMARK.Benchmark(args)
                        create.assert_not_called()
            self.assertEqual(list(outside.iterdir()), [])


class WritePathProfileTest(unittest.TestCase):
    def runner(self, *extra):
        runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        runner.args = BENCHMARK.parse_args(["--profile", "writepath", *extra])
        return runner

    def test_plan_binds_default_population_and_independent_writers(self):
        plan = self.runner().plan_writepath()
        self.assertEqual(plan["matrix"]["files_per_cell"], 10000)
        self.assertEqual(plan["matrix"]["writers"], [1, 8])
        self.assertEqual(plan["whole_file_coalescing"], "off")
        self.assertEqual(plan["meta_authority_group_commit"]["enabled"], False)
        self.assertEqual(plan["meta_authority_group_commit"]["window_us"], 0)
        self.assertEqual(plan["meta_authority_deferred_native_wal"], False)
        self.assertEqual(plan["meta_publish_close_coalesce"]["enabled"], False)
        self.assertEqual(plan["meta_publish_close_coalesce"]["window_us"], 0)
        custom = self.runner("--writepath-files", "20000", "--writepath-writers", "1,2,8").plan_writepath()
        self.assertEqual(custom["matrix"]["files_per_cell"], 20000)
        self.assertEqual(custom["matrix"]["writers"], [1, 2, 8])

    def test_not_run_reason_reports_the_declared_writepath_matrix(self):
        default = self.runner().not_run()
        self.assertIn("population (10,000 files)", default[0]["reason"])
        self.assertIn("c=1, c=8", default[0]["reason"])
        custom = self.runner(
            "--writepath-files", "20000", "--writepath-writers", "1,8,32"
        ).not_run()
        self.assertIn("population (20,000 files)", custom[0]["reason"])
        self.assertIn("c=1, c=8, c=32", custom[0]["reason"])

    def test_group_commit_window_is_explicit_and_argv_bound(self):
        runner = self.runner("--meta-group-commit-window-us", "250", "--meta-group-commit-callers", "8")
        self.assertEqual(runner.plan_writepath()["meta_authority_group_commit"]["enabled"], True)
        self.assertEqual(
            runner.writepath_meta_group_commit_args(),
            ["--authority-group-commit-window", "250us", "--authority-group-commit-callers", "8"],
        )
        self.assertEqual(self.runner().writepath_meta_group_commit_args(), [])

    def test_deferred_native_wal_is_explicit_and_argv_bound(self):
        runner = self.runner("--meta-deferred-native-wal")
        self.assertEqual(runner.plan_writepath()["meta_authority_deferred_native_wal"], True)
        self.assertEqual(runner.writepath_meta_deferred_native_wal_args(), ["--authority-deferred-native-wal"])
        default = self.runner()
        self.assertEqual(default.plan_writepath()["meta_authority_deferred_native_wal"], False)
        self.assertEqual(default.writepath_meta_deferred_native_wal_args(), [])

    def test_publish_close_coalesce_is_explicit_and_argv_bound(self):
        runner = self.runner("--meta-publish-close-coalesce-window-us", "3000")
        self.assertEqual(runner.plan_writepath()["meta_publish_close_coalesce"]["enabled"], True)
        self.assertEqual(runner.plan_writepath()["meta_publish_close_coalesce"]["window_us"], 3000)
        self.assertEqual(runner.meta_publish_close_coalesce_args(),
                         ["--publish-close-coalesce-window", "3000us"])
        default = self.runner()
        self.assertEqual(default.plan_writepath()["meta_publish_close_coalesce"]["enabled"], False)
        self.assertEqual(default.meta_publish_close_coalesce_args(), [])

    def test_publish_close_auto_is_explicit_and_argv_bound(self):
        runner = self.runner("--meta-publish-close-coalesce-auto")
        plan = runner.plan_writepath()["meta_publish_close_coalesce"]
        self.assertEqual(plan["enabled"], True)
        self.assertEqual(plan["mode"], "auto")
        self.assertEqual(plan["window_us"], 0)
        self.assertEqual(plan["auto_window_us"], 5000)
        self.assertEqual(runner.meta_publish_close_coalesce_args(),
                         ["--publish-close-coalesce-auto"])

    def test_rejects_unbounded_or_duplicate_matrix(self):
        for values in (("--writepath-files", "99"), ("--writepath-files", "100001"),
                       ("--writepath-writers", "0"), ("--writepath-writers", "65"),
                       ("--writepath-writers", "1,1"), ("--writepath-writers", "1,,8"),
                       ("--writepath-writers", "abc")):
            with self.subTest(values=values), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                BENCHMARK.parse_args(["--profile", "writepath", *values])

    def test_writepath_options_are_profile_scoped(self):
        for args in (["--writepath-files", "20000"], ["--writepath-writers", "1,2"],
                     ["--meta-group-commit-window-us", "250"], ["--meta-group-commit-callers", "4"],
                     ["--meta-deferred-native-wal"], ["--meta-publish-close-coalesce-window-us", "250"]):
            with self.subTest(args=args), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                BENCHMARK.parse_args(["--profile", "smoke", *args])
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            BENCHMARK.parse_args(["--profile", "smoke", "--meta-publish-close-coalesce-auto"])

    def test_group_commit_bounds(self):
        for values in (("--meta-group-commit-window-us", "-1"), ("--meta-group-commit-window-us", "100001"),
                       ("--meta-group-commit-callers", "1"), ("--meta-group-commit-callers", "33")):
            with self.subTest(values=values), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                BENCHMARK.parse_args(["--profile", "writepath", *values])

    def test_publish_close_coalesce_bounds(self):
        for value in ("-1", "5001"):
            with self.subTest(value=value), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                BENCHMARK.parse_args(["--profile", "writepath", "--meta-publish-close-coalesce-window-us", value])
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            BENCHMARK.parse_args(["--profile", "writepath", "--meta-publish-close-coalesce-auto",
                                  "--meta-publish-close-coalesce-window-us", "250"])

    def test_run_uses_one_process_per_declared_writer(self):
        runner = self.runner("--writepath-files", "1000")
        calls = []
        runner.run_workers = lambda *args, **kwargs: calls.append((args, kwargs))
        runner.backend_roots = lambda: []
        runner.usage = mock.Mock()
        runner.assert_rf3_replication = mock.Mock()
        runner.run_writepath()
        self.assertEqual([args[3] for args, _ in calls], [1, 8])
        for args, kwargs in calls:
            self.assertEqual(args[1], "write")
            self.assertEqual(args[2], 1000)
            self.assertTrue(kwargs["flat"])
            self.assertTrue(kwargs["full_readback"])
            self.assertEqual(kwargs["payload_bytes"], 4096)
        self.assertNotEqual(calls[0][0][0], calls[1][0][0])


class MixedProfileTest(unittest.TestCase):
    def runner(self, *extra):
        runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        runner.args = BENCHMARK.parse_args(["--profile", "mixed", *extra])
        return runner

    def test_plan_binds_total_c32_and_disjoint_lane_populations(self):
        plan = self.runner().plan_mixed()
        self.assertEqual(plan["matrix"]["files_per_cell"], 10_000)
        self.assertEqual(plan["matrix"]["direct_writers"], 24)
        self.assertEqual(plan["matrix"]["fuse_writers"], 8)
        self.assertEqual(plan["matrix"]["total_writers"], 32)
        self.assertEqual(plan["lane_file_allocation"], {"direct": 7_500, "fuse": 2_500})
        self.assertEqual(plan["mount_processes"], 1)
        self.assertIn("same measured window", plan["purpose"])
        self.assertIn("different client paths", plan["scope"])

    def test_publish_close_defaults_off_and_is_recorded_for_mixed(self):
        runner = self.runner()
        plan = runner.plan_mixed()
        coalesce = plan["meta_publish_close_coalesce"]
        self.assertEqual(plan["whole_file_coalescing"],
                         "off; direct and FUSE clients retain their separate write paths")
        self.assertEqual(coalesce["enabled"], False)
        self.assertEqual(coalesce["mode"], "off")
        self.assertEqual(coalesce["window_us"], 0)
        self.assertEqual(runner.meta_publish_close_coalesce_args(), [])

    def test_mixed_publish_close_auto_and_window_bind_meta_arguments(self):
        auto = self.runner("--meta-publish-close-coalesce-auto")
        auto_plan = auto.plan_mixed()["meta_publish_close_coalesce"]
        self.assertEqual(auto_plan["enabled"], True)
        self.assertEqual(auto_plan["mode"], "auto")
        self.assertEqual(auto_plan["auto_window_us"], 5000)
        self.assertEqual(auto.meta_publish_close_coalesce_args(),
                         ["--publish-close-coalesce-auto"])
        window = self.runner("--meta-publish-close-coalesce-window-us", "2500")
        window_plan = window.plan_mixed()["meta_publish_close_coalesce"]
        self.assertEqual(window_plan["enabled"], True)
        self.assertEqual(window_plan["mode"], "window")
        self.assertEqual(window_plan["window_us"], 2500)
        self.assertEqual(window.meta_publish_close_coalesce_args(),
                         ["--publish-close-coalesce-window", "2500us"])

    def test_mixed_publish_close_options_are_scoped_and_mutually_exclusive(self):
        for profile in ("smoke", "fuse"):
            for option in (
                ["--meta-publish-close-coalesce-auto"],
                ["--meta-publish-close-coalesce-window-us", "250"],
            ):
                with self.subTest(profile=profile, option=option), \
                        contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    BENCHMARK.parse_args(["--profile", profile, *option])
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            BENCHMARK.parse_args([
                "--profile", "mixed", "--meta-publish-close-coalesce-auto",
                "--meta-publish-close-coalesce-window-us", "250",
            ])

    def test_custom_split_preserves_both_lane_minimums(self):
        runner = self.runner("--mixed-files", "101", "--mixed-direct-writers", "40", "--mixed-fuse-writers", "24")
        self.assertEqual(runner.mixed_lane_split(101, 40, 24), (63, 38))
        self.assertEqual(runner.plan_mixed()["matrix"]["total_writers"], 64)

    def test_one_mount_owns_one_simultaneous_cell(self):
        runner = self.runner("--mixed-files", "1000")
        cells, usage, rf3 = [], [], []
        mount_process = object()
        with tempfile.TemporaryDirectory() as temporary:
            runner.work = Path(temporary)
            runner.start_fuse_mount = lambda mountpoint: mount_process
            runner.stop_fuse_mount = lambda mountpoint, process: (
                self.assertIs(process, mount_process) or None
            )
            runner.run_mixed_cell = lambda *values: cells.append(values)
            runner.backend_roots = lambda: []
            runner.usage = lambda label: usage.append(label)
            runner.assert_rf3_replication = lambda before, after, label: rf3.append((before, after, label))
            runner.run_mixed()
        self.assertEqual(len(cells), 1)
        self.assertEqual(cells[0][2:], (1000, 24, 8))
        self.assertTrue(str(cells[0][1]).endswith("fuse-mount"))
        self.assertEqual(usage, ["mixed-final"])
        self.assertEqual(rf3, [([], [], "mixed RF3")])

    def test_mixed_options_are_bounded_and_profile_scoped(self):
        for argv in (
            ["--profile", "mixed", "--mixed-files", "31"],
            ["--profile", "mixed", "--mixed-files", "100001"],
            ["--profile", "mixed", "--mixed-direct-writers", "0"],
            ["--profile", "mixed", "--mixed-fuse-writers", "64"],
            ["--profile", "mixed", "--mixed-direct-writers", "60", "--mixed-fuse-writers", "5"],
            ["--profile", "smoke", "--mixed-files", "1000"],
        ):
            with self.subTest(argv=argv), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                BENCHMARK.parse_args(argv)
        args = BENCHMARK.parse_args(
            ["--profile", "mixed", "--mixed-files", "100", "--mixed-direct-writers", "40",
             "--mixed-fuse-writers", "20"]
        )
        self.assertEqual((args.mixed_direct_writers, args.mixed_fuse_writers), (40, 20))

    def test_mount_pprof_listener_is_loopback_and_fuse_scoped(self):
        args = BENCHMARK.parse_args([
            "--profile", "mixed", "--mount-pprof-listen", "127.0.0.1:39091", "--pprof-runtime",
        ])
        self.assertEqual(args.mount_pprof_listen, "127.0.0.1:39091")
        for argv in (
            ["--profile", "mixed", "--mount-pprof-listen", "0.0.0.0:39091"],
            ["--profile", "mixed", "--mount-pprof-listen", "localhost:39091"],
            ["--profile", "writepath", "--mount-pprof-listen", "127.0.0.1:39091"],
            ["--profile", "mixed", "--pprof-runtime"],
        ):
            with self.subTest(argv=argv), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                BENCHMARK.parse_args(argv)


class BatchComparisonEvidenceTest(unittest.TestCase):
    def plan(self, files=4000, order="scalar-first"):
        runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        runner.args = BENCHMARK.parse_args(["--profile", "batchcmp", "--batchcmp-files", str(files),
                                            "--batchcmp-order", order])
        return runner.plan_batchcmp()

    def batch_worker(self, requests=500):
        files = requests * 8
        return {"requested": files, "operations": files, "verified": files, "full_readback": True,
                "write_batch": {"capability_available": True, "batch_k": 8,
                    "requested_requests": requests, "requested_files": files,
                    "attempted_requests": requests, "attempted_files": files,
                    "successful_requests": requests, "successful_files": files,
                    "failed_requests": 0, "failed_files": 0, "readback_failures": 0}}

    def stages(self, files=4000):
        common = {"scale": files, "concurrency": 1, "client_payload_bytes_argument": 65536,
                  "operations": files, "requested": files, "verified_operations": files,
                  "full_readback": True, "failures": 0, "errors": [], "success": True}
        return [dict(common, key=f"batchcmp-scalar-{files}-c1", action="write", batch_k=None,
                     requested_requests=files),
                dict(common, key=f"batchcmp-k8-{files}-c1", action="write_batch", batch_k=8,
                     requested_requests=files//8, write_batch=self.batch_worker(files//8)["write_batch"])]

    def test_matrix_keeps_actual_batch_width_without_changing_scalar_schema(self):
        stages = self.stages()
        stages.append(dict(stages[1], batch_k=4))
        actual = BENCHMARK.actual_stage_matrix(stages)
        self.assertEqual(actual["write"], [{"scale": 4000, "concurrency": [1]}])
        self.assertEqual(actual["write_batch"], [
            {"scale": 4000, "concurrency": [1], "batch_k": 4},
            {"scale": 4000, "concurrency": [1], "batch_k": 8}])

    def test_plan_must_match_two_actual_complete_branches(self):
        stages = self.stages()
        self.assertTrue(BENCHMARK.batchcmp_execution_evidence(stages, self.plan())["matches_declared_plan"])
        mutations = ({"verified_operations": 0}, {"requested_requests": 499}, {"batch_k": 4},
                     {"concurrency": 8}, {"failures": 1}, {"success": False}, {"full_readback": False})
        for changes in mutations:
            bad = [stages[0], dict(stages[1], **changes)]
            with self.subTest(changes=changes):
                self.assertFalse(BENCHMARK.batchcmp_execution_evidence(bad, self.plan())["matches_declared_plan"])
        for bad in ([], stages[:1], stages+stages):
            self.assertFalse(BENCHMARK.batchcmp_execution_evidence(bad, self.plan())["matches_declared_plan"])
        self.assertFalse(BENCHMARK.batchcmp_execution_evidence(stages[::-1], self.plan())["matches_declared_plan"])
        self.assertTrue(BENCHMARK.batchcmp_execution_evidence(stages[::-1], self.plan(order="batch-first"))["matches_declared_plan"])
        small = self.stages(1000)[::-1]
        self.assertTrue(BENCHMARK.batchcmp_execution_evidence(small, self.plan(1000, "batch-first"))["matches_declared_plan"])
        self.assertFalse(BENCHMARK.batchcmp_execution_evidence(small, self.plan())["matches_declared_plan"])

    def test_batch_requires_explicit_capability_and_exact_request_file_counters(self):
        worker = self.batch_worker()
        self.assertEqual(BENCHMARK.aggregate_write_batch([worker], 8, 500), worker["write_batch"])
        for name, value in (("capability_available", False), ("batch_k", 4), ("attempted_requests", 499),
                            ("successful_files", 3999), ("failed_requests", 1), ("readback_failures", 1)):
            bad = dict(worker, write_batch=dict(worker["write_batch"], **{name:value}))
            with self.subTest(name=name), self.assertRaises(ValueError):
                BENCHMARK.aggregate_write_batch([bad], 8, 500)
        for bad in ({}, dict(worker, full_readback=False), dict(worker, verified=3999)):
            with self.assertRaises(ValueError):
                BENCHMARK.aggregate_write_batch([bad], 8, 500)

    def test_report_does_not_treat_plan_acceptance_as_execution(self):
        with tempfile.TemporaryDirectory() as temporary:
            runner = SpecialStageReportTest.make_runner(self, temporary)
            runner.args.profile = "batchcmp"
            runner.plan = self.plan()
            runner.plan_accepted = True
            report = runner.report(True)
            self.assertFalse(report["success"])
            self.assertFalse(report["batchcmp_execution"]["matches_declared_plan"])
            self.assertTrue(report["execution_progress"]["plan_accepted"])
            self.assertEqual(runner.compact_report(report)["batchcmp_execution"], report["batchcmp_execution"])

    def test_stage_accounts_files_and_bytes_and_forwards_scalar_readback(self):
        for action in ("write", "write_batch"):
            with self.subTest(action=action), tempfile.TemporaryDirectory() as temporary, \
                    contextlib.redirect_stderr(io.StringIO()):
                runner = SpecialStageReportTest.make_runner(self, temporary)
                runner.current_scale = 16
                worker = self.batch_worker(2) if action=="write_batch" else {
                    "requested": 16, "operations": 16, "verified": 16, "full_readback": True}
                worker.update(MeasurementSemanticsTest().whole_file_evidence(attempts=16))
                worker.update({"bytes": 1024, "timed_bytes": 1024, "failures": 0,
                               "measurement_seconds": 0.1, "exec_seconds": 0.2,
                               "measure_start_unix_ns": 1000000000, "measure_finish_unix_ns": 1100000000,
                               "checks": {"write_batch_k": "8"},
                               "latency_buckets": [{"upper_us": 100, "count": 2 if action=="write_batch" else 16}]})
                commands = []

                class FakeWriter(SpecialStageReportTest.FakeRangeProcess):
                    def __init__(self, name, argv, *args, **kwargs):
                        super().__init__(name, argv, *args, **kwargs)
                        commands.append(argv)
                        Path(argv[argv.index("-result")+1]).write_text(json.dumps(worker))

                sampler = mock.Mock()
                sampler.start.return_value = sampler
                sampler.finish.return_value = {"processes": [], "clock_ticks_per_second": BENCHMARK.CLK_TCK}
                with mock.patch.object(BENCHMARK, "OwnedProcess", FakeWriter), \
                        mock.patch.object(BENCHMARK, "wait_until"), \
                        mock.patch.object(BENCHMARK, "ProcSampler", return_value=sampler), \
                        mock.patch.object(BENCHMARK, "InterfaceSampler"):
                    options = {"batch_k": 8} if action=="write_batch" else {"full_readback": True}
                    stage = runner.run_workers("fixture-"+action, action, 2 if action=="write_batch" else 16,
                                               1, flat=True, payload_bytes=64, **options).result
                self.assertEqual(runner.namespace_files_high_water, 16)
                self.assertEqual(runner.total_measured_operations, 16)
                self.assertEqual(runner.logical_written_bytes, 1024)
                self.assertEqual(stage["verified_operations"], 16)
                self.assertEqual(stage["global_measurement_seconds"], 0.1)
                self.assertTrue(stage["success"])
                if action=="write":
                    self.assertIn("-full-readback", commands[0])
                else:
                    self.assertEqual(stage["write_batch"]["successful_requests"], 2)

    def test_default_population_and_bounded_override(self):
        self.assertEqual(self.plan()["matrix"]["files_per_stage"], 4000)
        accepted = BENCHMARK.parse_args(["--profile", "batchcmp", "--batchcmp-files", "10000"])
        self.assertEqual(accepted.batchcmp_files, 10000)
        for files in (0, 7, 9, 1001, 10008):
            with self.subTest(files=files), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                BENCHMARK.parse_args(["--profile", "batchcmp", "--batchcmp-files", str(files)])

    def test_execution_order_and_readback_forwarding(self):
        for order in ("scalar-first", "batch-first"):
            runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
            runner.args = BENCHMARK.parse_args(["--profile", "batchcmp", "--batchcmp-files", "1000",
                                                "--batchcmp-order", order])
            calls = []
            runner.run_workers = lambda *args, **kwargs: calls.append((args, kwargs))
            runner.backend_roots = lambda: []
            runner.usage = mock.Mock()
            runner.assert_rf3_replication = mock.Mock()
            runner.run_batchcmp()
            measured = calls[2:]
            self.assertEqual([args[1] for args, _ in measured],
                             ["write", "write_batch"] if order=="scalar-first" else ["write_batch", "write"])
            scalar = next(kwargs for args, kwargs in measured if args[1]=="write")
            self.assertTrue(scalar["full_readback"])
            batch = next((args,kwargs) for args,kwargs in measured if args[1]=="write_batch")
            self.assertEqual(batch[0][2], 125)
            self.assertEqual(batch[1]["batch_k"], 8)
            self.assertEqual(batch[1]["requested"], 1000)


class StageEventTest(unittest.TestCase):
    def test_runner_reuses_parent_module_cache_with_isolated_home(self):
        with tempfile.TemporaryDirectory() as temporary:
            module_cache = Path(temporary) / "module-cache"
            module_cache.mkdir()
            with mock.patch.dict(os.environ, {"GOMODCACHE": str(module_cache)}):
                args = BENCHMARK.parse_args([
                    "--profile", "smoke", "--work-root", temporary,
                ])
                with mock.patch.object(BENCHMARK, "WORK_ROOTS", (Path(temporary),)):
                    runner = BENCHMARK.Benchmark(args)
            self.assertEqual(runner.env["GOMODCACHE"], str(module_cache))
            self.assertNotEqual(runner.env["HOME"], os.environ.get("HOME"))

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
        self.assertIn("mixed_write", BENCHMARK.DATA_STAGE_ACTIONS)
        self.assertNotIn("lookup", BENCHMARK.DATA_STAGE_ACTIONS)

    def test_stage_finish_event_is_bounded_and_preserves_both_instants(self):
        line = BENCHMARK.stage_finish_event_line(
            "mixed-c32", "mixed_write",
            "2026-11-23T01:02:03.100000000Z",
            "2026-11-23T01:04:03.200000000Z",
        )
        self.assertTrue(line.startswith(BENCHMARK.STAGE_FINISH_PREFIX))
        event = json.loads(line[len(BENCHMARK.STAGE_FINISH_PREFIX):])
        self.assertEqual(event, {
            "event": "stage-finish",
            "key": "mixed-c32",
            "action": "mixed_write",
            "data_io": True,
            "started_utc": "2026-11-23T01:02:03.100000000Z",
            "finished_utc": "2026-11-23T01:04:03.200000000Z",
        })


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
            with mock.patch.object(BENCHMARK, "WORK_ROOTS", (root,)):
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
    def whole_file_evidence(self, path="combined", outcome="durable_closed", attempts=4, api=True):
        return {
            "whole_file_close": {
                "api_available": api,
                "attempts": attempts,
                "paths": {
                    "combined": attempts if path == "combined" else 0,
                    "ordinary_fallback": attempts if path == "ordinary_fallback" else 0,
                    "create_lease_fallback": attempts if path == "create_lease_fallback" else 0,
                    "scalar_no_api": attempts if path == "scalar_no_api" else 0,
                    "unknown": attempts if path == "unknown" else 0,
                },
                "outcomes": {
                    "durable_closed": attempts if outcome == "durable_closed" else 0,
                    "mapping_committed_close_pending": attempts if outcome == "mapping_committed_close_pending" else 0,
                    "rejected": attempts if outcome == "rejected" else 0,
                    "unknown": attempts if outcome == "unknown" else 0,
                },
            }
        }

    def test_whole_file_close_paths_are_summed_from_actual_worker_evidence(self):
        results = [self.whole_file_evidence(attempts=2),
                   self.whole_file_evidence(path="ordinary_fallback", attempts=3)]
        evidence = BENCHMARK.aggregate_whole_file_close(results, 5)
        self.assertTrue(evidence["api_available"])
        self.assertEqual(evidence["paths"]["combined"], 2)
        self.assertEqual(evidence["paths"]["ordinary_fallback"], 3)
        self.assertEqual(evidence["outcomes"]["durable_closed"], 5)

    def test_whole_file_close_rejects_missing_unknown_or_incomplete_evidence(self):
        cases = [
            ([{}], 4),
            ([self.whole_file_evidence(path="unknown")], 4),
            ([self.whole_file_evidence(outcome="mapping_committed_close_pending")], 4),
            ([self.whole_file_evidence(attempts=3)], 4),
        ]
        for results, requested in cases:
            with self.subTest(results=results, requested=requested):
                with self.assertRaises(ValueError):
                    BENCHMARK.aggregate_whole_file_close(results, requested)

    def test_whole_file_close_rejects_mixed_api_availability(self):
        results = [self.whole_file_evidence(attempts=2),
                   self.whole_file_evidence(path="scalar_no_api", attempts=2, api=False)]
        with self.assertRaisesRegex(ValueError, "api_available differs"):
            BENCHMARK.aggregate_whole_file_close(results, 4)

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

    def test_coalesce_profile_records_window_and_writes_only(self):
        runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        runner.args = BENCHMARK.parse_args([
            "--profile", "coalesce", "--whole-file-coalesce-window-us", "200",
            "--whole-file-coalesce-max", "4",
        ])
        workers = []
        runner.run_workers = lambda key, action, count, concurrency, **kwargs: workers.append(
            (key, action, count, concurrency, kwargs)
        )
        runner.usage = lambda *args, **kwargs: None
        runner.run_coalesce()
        self.assertEqual([row[1] for row in workers], ["write"] * 4)
        self.assertEqual([row[2] for row in workers], [1_000] * 4)
        self.assertEqual([row[3] for row in workers], [1, 1, 1, 1])
        self.assertEqual([row[4]["threads"] for row in workers], [1, 2, 4, 8])
        for row in workers:
            self.assertEqual(row[4]["payload_bytes"], 4_096)
            self.assertTrue(row[4]["full_readback"])
            self.assertTrue(row[4]["flat"])
        plan = runner.plan_coalesce()
        self.assertEqual(plan["whole_file_coalescing"], {"window_us": 200, "max_items": 4})
        self.assertEqual(plan["client_processes"], 1)
        self.assertEqual(plan["matrix"]["files_per_cell"], 1_000)
        self.assertIn("Same-host", plan["purpose"])
        self.assertIn("not the formal", plan["scope"])
        scaled = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        scaled.args = BENCHMARK.parse_args(["--profile", "coalesce", "--coalesce-files", "10000"])
        self.assertEqual(scaled.coalesce_file_count(), 10_000)
        self.assertEqual(scaled.plan_coalesce()["matrix"]["files_per_cell"], 10_000)
        unrun = runner.not_run()
        self.assertTrue(any("formal performance matrix" in row["actions"] for row in unrun))
        for argv in (
            ["--profile", "smoke", "--whole-file-coalesce-window-us", "200"],
            ["--profile", "coalesce", "--whole-file-coalesce-window-us", "25001"],
            ["--profile", "coalesce", "--whole-file-coalesce-max", "9"],
            ["--profile", "coalesce", "--coalesce-files", "99"],
            ["--profile", "smoke", "--coalesce-files", "10000"],
        ):
            with self.subTest(argv=argv):
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    BENCHMARK.parse_args(argv)

    def test_fuse_profile_owns_one_mount_and_independent_posix_writers(self):
        self.assertIsNone(BENCHMARK.exact_percentile([], 99))
        self.assertEqual(BENCHMARK.exact_percentile([5], 99), 5)
        self.assertEqual(BENCHMARK.exact_percentile([9, 1, 5], 50), 5)
        self.assertEqual(BENCHMARK.exact_percentile(list(range(1, 101)), 99), 99)
        runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        runner.args = BENCHMARK.parse_args(["--profile", "fuse"])
        cells, usage = [], []
        mount_process = object()
        with tempfile.TemporaryDirectory() as temporary:
            runner.work = Path(temporary)
            runner.usage = lambda label: usage.append(label)
            runner.start_fuse_mount = lambda mountpoint: mount_process
            runner.stop_fuse_mount = lambda mountpoint, process: (
                self.assertIs(process, mount_process) or None
            )
            runner.run_fuse_cell = lambda key, mountpoint, count, workers, prefix: cells.append(
                (key, str(mountpoint), count, workers, prefix)
            )
            runner.run_fuse()
        self.assertEqual([row[2] for row in cells], [1_000] * 4)
        self.assertEqual([row[3] for row in cells], [1, 2, 4, 8])
        self.assertEqual([row[0] for row in cells], ["fuse-write-c1", "fuse-write-c2",
                                                     "fuse-write-c4", "fuse-write-c8"])
        self.assertTrue(all(row[1].endswith("fuse-mount") for row in cells))
        self.assertEqual(usage, ["fuse-final"])
        plan = runner.plan_fuse()
        self.assertEqual(plan["matrix"], BENCHMARK.FUSE_MATRIX)
        self.assertEqual(plan["mount_processes"], 1)
        self.assertIn("not applicable", plan["whole_file_coalescing"])
        self.assertIn("Same-host", plan["purpose"])
        self.assertIn("not the formal", plan["scope"])
        unrun = runner.not_run()
        actions = [action for row in unrun for action in row["actions"]]
        self.assertIn("formal performance matrix", actions)
        self.assertIn("cross-host", actions)
        self.assertIn("power loss", actions)
        self.assertIn("RAID/EC layout", actions)
        for argv in (
            ["--profile", "smoke", "--whole-file-coalesce-window-us", "200"],
            ["--profile", "fuse", "--whole-file-coalesce-window-us", "25001"],
            ["--profile", "fuse", "--whole-file-coalesce-max", "9"],
            ["--profile", "fuse", "--whole-file-coalesce-window-us", "0", "--whole-file-coalesce-max", "1"],
            ["--profile", "fuse", "--whole-file-coalesce-window-us", "200"],
        ):
            with self.subTest(argv=argv):
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    BENCHMARK.parse_args(argv)

    def test_fuse_profile_accepts_exact_standalone_rotation_shape(self):
        runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        runner.args = BENCHMARK.parse_args([
            "--profile", "fuse", "--fuse-files", "10000", "--fuse-writers", "8",
        ])
        cells, usage = [], []
        mount_process = object()
        with tempfile.TemporaryDirectory() as temporary:
            runner.work = Path(temporary)
            runner.usage = lambda label: usage.append(label)
            runner.start_fuse_mount = lambda mountpoint: mount_process
            runner.stop_fuse_mount = lambda mountpoint, process: (
                self.assertIs(process, mount_process) or None
            )
            runner.run_fuse_cell = lambda key, mountpoint, count, workers, prefix: cells.append(
                (key, count, workers, prefix)
            )
            runner.run_fuse()
        self.assertEqual(cells, [("fuse-write-c8", 10_000, 8, "fusew8")])
        self.assertEqual(usage, ["fuse-final"])
        plan = runner.plan_fuse()
        self.assertEqual(plan["matrix"], {
            "files_per_cell": 10_000, "processes": [8], "payload_bytes": 4_096,
        })
        self.assertIn("c=8", plan["purpose"])
        self.assertIn("10000 new", plan["purpose"])
        for argv in (
            ["--profile", "smoke", "--fuse-files", "10000"],
            ["--profile", "smoke", "--fuse-writers", "8"],
            ["--profile", "fuse", "--fuse-files", "99"],
            ["--profile", "fuse", "--fuse-writers", "0"],
            ["--profile", "fuse", "--fuse-writers", "8,8"],
            ["--profile", "fuse", "--fuse-files", "100", "--fuse-writers", "101"],
        ):
            with self.subTest(argv=argv):
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    BENCHMARK.parse_args(argv)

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
        self.assertFalse(cap_args.pprof_runtime)
        pprof_args = BENCHMARK.parse_args(["--profile", "smoke", "--pprof"])
        self.assertTrue(pprof_args.pprof)
        runtime_args = BENCHMARK.parse_args(["--profile", "writepath", "--pprof", "--pprof-runtime"])
        self.assertTrue(runtime_args.pprof and runtime_args.pprof_runtime)
        with self.assertRaises(SystemExit):
            BENCHMARK.parse_args(["--profile", "writepath", "--pprof-runtime"])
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

        def __init__(self, name, argv, work, env, record_command=None, role="other"):
            self.name = name
            self.role = role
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
        with mock.patch.object(BENCHMARK, "WORK_ROOTS", (root,)):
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
        sampler.finish.return_value = {
            "processes": [], "clock_ticks_per_second": BENCHMARK.CLK_TCK,
        }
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


class ProcSamplerTest(unittest.TestCase):
    """Exercise owned-process accounting without sampling real processes."""

    IO_FIELDS = ("read_bytes", "write_bytes", "rchar", "wchar")

    def owned(self, pid, name="meta-1", role="meta"):
        return SimpleNamespace(
            name=name, role=role, pid=pid, pgid=pid, starttime=1000 + pid,
        )

    def identity(self, owned, ticks=12, rss=1024):
        return {
            "pid": owned.pid, "state": "S", "ppid": 1,
            "pgrp": owned.pgid, "starttime": owned.starttime,
            "utime": ticks - 2, "stime": 2, "rss_bytes": rss,
        }

    def counters(self, start):
        return {field: start + index for index, field in enumerate(self.IO_FIELDS)}

    @contextlib.contextmanager
    def sampling(self, owned, identities=None, counters=None):
        identities = identities if identities is not None else {
            item.pid: self.identity(item) for item in owned
        }
        counters = counters if counters is not None else {
            item.pid: self.counters(100) for item in owned
        }

        def identity(pid):
            value = identities[pid]
            if isinstance(value, BaseException):
                raise value
            return dict(value)

        def io_counters(pid):
            value = counters[pid]
            if isinstance(value, BaseException):
                raise value
            return dict(value)

        thread = mock.Mock()
        thread.is_alive.return_value = False
        with mock.patch.object(BENCHMARK.threading, "Thread", return_value=thread), \
                mock.patch.object(BENCHMARK, "proc_identity", side_effect=identity), \
                mock.patch.object(BENCHMARK, "proc_io_counters", side_effect=io_counters,
                                  create=True) as read_io:
            sampler = BENCHMARK.ProcSampler(owned).start()
            yield sampler, identities, counters, read_io, thread

    def rows(self, result):
        return {row["pid"]: row for row in result["processes"]}

    def test_two_processes_keep_identity_and_recompute_aggregates(self):
        meta = self.owned(101)
        writer = self.owned(202, "seed-writer-0", "writer")
        initial_io = {meta.pid: self.counters(100), writer.pid: self.counters(200)}
        with self.sampling([meta, writer], counters=initial_io) as fixture:
            sampler, identities, counters, _, _ = fixture
            identities[meta.pid] = self.identity(meta, ticks=32, rss=4096)
            identities[writer.pid] = self.identity(writer, ticks=42, rss=2048)
            counters[meta.pid] = self.counters(150)
            counters[writer.pid] = self.counters(280)
            result = sampler.finish()
        rows = self.rows(result)
        self.assertEqual(result["processes_version"], 1)
        self.assertEqual(result["io_coverage"], "sampled_observations_only")
        self.assertEqual(result["io_unavailable_processes"], 0)
        self.assertEqual(result["io_regressed_processes"], 0)
        for owned, delta_ticks, first_io, last_io in (
            (meta, 20, 100, 150), (writer, 30, 200, 280),
        ):
            row = rows[owned.pid]
            self.assertEqual(
                [row[key] for key in ("name", "role", "pid", "pgid", "starttime_ticks")],
                [owned.name, owned.role, owned.pid, owned.pgid, owned.starttime],
            )
            self.assertGreaterEqual(row["samples"], 2)
            self.assertEqual(row["cpu"]["first_ticks"], 12)
            self.assertEqual(row["cpu"]["last_ticks"], 12 + delta_ticks)
            self.assertEqual(row["cpu"]["delta_ticks"], delta_ticks)
            self.assertAlmostEqual(row["cpu"]["seconds"], delta_ticks / BENCHMARK.CLK_TCK)
            self.assertEqual(row["io"]["first"]["counters"], self.counters(first_io))
            self.assertEqual(row["io"]["last"]["counters"], self.counters(last_io))
            self.assertEqual(row["io"]["delta"], {
                field: last_io - first_io for field in self.IO_FIELDS
            })
            for snapshot in (row["io"]["first"], row["io"]["last"]):
                self.assertIsInstance(snapshot["observed_from_ns"], int)
                self.assertLessEqual(snapshot["observed_from_ns"], snapshot["observed_to_ns"])
        self.assertEqual(result["sampled_processes"], 2)
        self.assertAlmostEqual(result["cpu_seconds"], sum(
            row["cpu"]["seconds"] for row in rows.values()
        ))
        self.assertEqual(result["rss_peak_sum_bytes"], sum(
            row["rss_peak_bytes"] for row in rows.values()
        ))
        for field in self.IO_FIELDS:
            self.assertEqual(result[field], sum(
                row["io"]["delta"][field] for row in rows.values()
            ))

    def test_pid_reuse_quarantines_process_and_preserves_valid_prefix(self):
        owned = self.owned(101)
        with self.sampling([owned]) as fixture:
            sampler, identities, counters, read_io, _ = fixture
            identities[owned.pid] = self.identity(owned, ticks=22)
            counters[owned.pid] = self.counters(150)
            sampler._sample(owned.pid, BENCHMARK.time.monotonic())
            identities[owned.pid]["starttime"] += 1
            identities[owned.pid]["utime"] = 100000
            counters[owned.pid] = self.counters(100000)
            calls_before = read_io.call_count
            sampler._sample(owned.pid, BENCHMARK.time.monotonic())
            identities[owned.pid] = self.identity(owned, ticks=200000)
            result = sampler.finish()
            self.assertEqual(read_io.call_count, calls_before)
        row = self.rows(result)[owned.pid]
        self.assertEqual(row["cpu"]["last_ticks"], 22)
        self.assertEqual(row["io"]["delta"], {field: 50 for field in self.IO_FIELDS})
        self.assertGreater(sum(row["errors"].values()), 0)

    def test_changed_process_group_cannot_supply_a_new_sample(self):
        owned = self.owned(101)
        with self.sampling([owned]) as fixture:
            sampler, identities, counters, read_io, _ = fixture
            identities[owned.pid]["pgrp"] += 1
            counters[owned.pid] = self.counters(100000)
            calls_before = read_io.call_count
            result = sampler.finish()
            self.assertEqual(read_io.call_count, calls_before)
        row = self.rows(result)[owned.pid]
        self.assertEqual(row["io"]["samples"], 1)
        self.assertEqual(row["io"]["delta"], {field: 0 for field in self.IO_FIELDS})
        self.assertGreater(sum(row["errors"].values()), 0)

    def test_identity_change_during_io_discards_that_io_observation(self):
        owned = self.owned(101)
        with self.sampling([owned]) as fixture:
            sampler, identities, counters, read_io, _ = fixture

            def reused_during_read(pid):
                identities[pid]["starttime"] += 1
                return self.counters(100000)

            read_io.side_effect = reused_during_read
            result = sampler.finish()
        row = self.rows(result)[owned.pid]
        self.assertEqual(row["io"]["samples"], 1)
        self.assertEqual(row["io"]["first"]["counters"], self.counters(100))
        self.assertEqual(row["io"]["last"]["counters"], self.counters(100))
        self.assertEqual(row["io"]["delta"], {field: 0 for field in self.IO_FIELDS})
        self.assertGreater(sum(row["errors"].values()), 0)

    def test_unavailable_io_is_not_reported_as_measured_zero(self):
        owned = self.owned(101)
        with self.sampling([owned], counters={owned.pid: PermissionError("denied")}) as fixture:
            result = fixture[0].finish()
        row = self.rows(result)[owned.pid]
        self.assertEqual(row["io"]["status"], "unavailable")
        self.assertEqual(row["io"]["samples"], 0)
        self.assertIsNone(row["io"]["first"])
        self.assertIsNone(row["io"]["last"])
        self.assertIsNone(row["io"]["delta"])
        self.assertGreater(sum(row["errors"].values()), 0)
        self.assertEqual(result["io_unavailable_processes"], 1)
        self.assertEqual(result["io_coverage"], "sampled_observations_only")

    def test_counter_regression_is_explicit_and_excluded_from_io_total(self):
        bad, good = self.owned(101), self.owned(202, "data-1", "data")
        with self.sampling([bad, good]) as fixture:
            sampler, _, counters, _, _ = fixture
            counters[bad.pid] = self.counters(50)
            sampler._sample(bad.pid, BENCHMARK.time.monotonic())
            counters[bad.pid] = self.counters(160)
            counters[good.pid] = self.counters(140)
            result = sampler.finish()
        rows = self.rows(result)
        self.assertEqual(rows[bad.pid]["io"]["status"], "counter_regression")
        self.assertIsNone(rows[bad.pid]["io"]["delta"])
        self.assertEqual(result["io_regressed_processes"], 1)
        for field in self.IO_FIELDS:
            self.assertEqual(result[field], 40)

    def test_cpu_counter_regression_is_explicit_and_excluded_from_total(self):
        bad, good = self.owned(101), self.owned(202, "data-1", "data")
        with self.sampling([bad, good]) as fixture:
            sampler, identities, _, _, _ = fixture
            identities[bad.pid] = self.identity(bad, ticks=5)
            identities[good.pid] = self.identity(good, ticks=32)
            result = sampler.finish()
        rows = self.rows(result)
        self.assertEqual(rows[bad.pid]["cpu"]["status"], "counter_regression")
        self.assertEqual(rows[bad.pid]["cpu"]["first_ticks"], 12)
        self.assertEqual(rows[bad.pid]["cpu"]["last_ticks"], 5)
        self.assertIsNone(rows[bad.pid]["cpu"]["delta_ticks"])
        self.assertIsNone(rows[bad.pid]["cpu"]["seconds"])
        self.assertAlmostEqual(result["cpu_seconds"], 20 / BENCHMARK.CLK_TCK)

    def test_process_exiting_after_one_sample_keeps_single_sample_label(self):
        owned = self.owned(101)
        with self.sampling([owned]) as fixture:
            sampler, identities, _, _, _ = fixture
            identities[owned.pid] = FileNotFoundError()
            result = sampler.finish()
        row = self.rows(result)[owned.pid]
        self.assertEqual(row["samples"], 1)
        self.assertEqual(row["io"]["status"], "single_sample")
        self.assertEqual(row["io"]["samples"], 1)
        self.assertEqual(row["cpu"]["delta_ticks"], 0)
        self.assertEqual(row["io"]["delta"], {field: 0 for field in self.IO_FIELDS})

    def test_process_exiting_before_initial_sample_stays_unavailable(self):
        owned = self.owned(101)
        with self.sampling([owned], identities={owned.pid: FileNotFoundError()}) as fixture:
            result = fixture[0].finish()
        row = self.rows(result)[owned.pid]
        self.assertEqual(row["samples"], 0)
        self.assertEqual(row["cpu"]["status"], "unavailable")
        self.assertIsNone(row["cpu"]["first_ticks"])
        self.assertIsNone(row["cpu"]["last_ticks"])
        self.assertIsNone(row["cpu"]["delta_ticks"])
        self.assertIsNone(row["cpu"]["seconds"])
        self.assertEqual(row["io"]["status"], "unavailable")
        self.assertIsNone(row["io"]["delta"])
        self.assertEqual(result["sampled_processes"], 0)

    def test_process_budget_is_accepted_at_limit_and_rejected_above_it(self):
        self.assertEqual(BENCHMARK.MAX_SAMPLED_PROCESSES, 128)
        owned = [self.owned(pid) for pid in range(1, 129)]
        with self.sampling(owned) as fixture:
            self.assertEqual(len(fixture[0].finish()["processes"]), 128)
        with mock.patch.object(BENCHMARK, "proc_identity") as read_identity:
            with self.assertRaises(ValueError):
                BENCHMARK.ProcSampler(owned + [self.owned(129)])
            read_identity.assert_not_called()

    def test_duplicate_pid_is_rejected_before_sampling(self):
        with mock.patch.object(BENCHMARK, "proc_identity") as read_identity:
            with self.assertRaises(ValueError):
                BENCHMARK.ProcSampler([self.owned(101), self.owned(101, "data-1", "data")])
            read_identity.assert_not_called()

    def test_invalid_owned_identity_is_rejected_before_sampling(self):
        for field, value in (("pid", 0), ("pid", True), ("pgid", 0), ("starttime", -1)):
            with self.subTest(field=field, value=value):
                owned = self.owned(101)
                setattr(owned, field, value)
                with mock.patch.object(BENCHMARK, "proc_identity") as read_identity:
                    with self.assertRaises(ValueError):
                        BENCHMARK.ProcSampler([owned])
                    read_identity.assert_not_called()

    def test_live_sampler_thread_cannot_be_summarized(self):
        owned = self.owned(101)
        with self.sampling([owned]) as fixture:
            sampler, _, _, _, thread = fixture
            thread.is_alive.return_value = True
            with self.assertRaises(RuntimeError):
                sampler.finish()

    def test_io_parser_requires_all_four_nonnegative_counters(self):
        valid = "\n".join(f"{field}: {value}" for field, value in self.counters(100).items())
        with mock.patch.object(Path, "read_text", return_value=valid + "\ncancelled_write_bytes: 3\n"):
            self.assertEqual(BENCHMARK.proc_io_counters(101), self.counters(100))
        invalid = (
            "read_bytes: 1\nwrite_bytes: 2\nrchar: 3\n",
            valid.replace("read_bytes: 100", "read_bytes: -1"),
            valid.replace("read_bytes: 100", "read_bytes: invalid"),
        )
        for body in invalid:
            with self.subTest(body=body), mock.patch.object(Path, "read_text", return_value=body):
                with self.assertRaises(ValueError):
                    BENCHMARK.proc_io_counters(101)

    def test_process_resource_sidecar_preserves_full_rows_and_aggregate_values(self):
        owned = [self.owned(101), self.owned(202, "data-1", "data")]
        with self.sampling(owned) as fixture:
            sampler, identities, counters, _, _ = fixture
            identities[101] = self.identity(owned[0], ticks=32, rss=4096)
            counters[101] = self.counters(150)
            resources = sampler.finish()
        original = json.loads(json.dumps(resources))
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "stage" / "process-resources.json"
            with mock.patch.object(BENCHMARK.os, "fsync", wraps=BENCHMARK.os.fsync) as sync:
                published = BENCHMARK.publish_process_resources(resources, path)
            self.assertEqual(sync.call_count, 2)
            body = path.read_bytes()
        self.assertIsNot(published, resources)
        self.assertEqual(resources, original)
        self.assertNotIn("processes", published)
        reference = published["processes_file"]
        self.assertEqual(reference, {
            "version": 1, "path": str(path.absolute()), "bytes": len(body),
            "sha256": hashlib.sha256(body).hexdigest(), "rows": len(owned),
        })
        self.assertEqual(json.loads(body), {
            "version": 1, "clock_ticks_per_second": BENCHMARK.CLK_TCK,
            "processes": original["processes"],
        })
        self.assertEqual(
            {key: value for key, value in published.items() if key != "processes_file"},
            {key: value for key, value in original.items() if key != "processes"},
        )

    def test_compact_report_preserves_sidecar_reference_without_process_rows(self):
        with self.sampling([self.owned(101)]) as fixture:
            resources = fixture[0].finish()
        with tempfile.TemporaryDirectory() as temporary:
            published = BENCHMARK.publish_process_resources(
                resources, Path(temporary) / "process-resources.json",
            )
        report = {key: None for key in (
            "version", "success", "error", "started_utc", "finished_utc", "profile", "plan",
            "object_limit", "matrix_reasons", "not_run", "unsupported", "checks", "environment",
            "configuration", "discovery", "raft_readiness", "roles", "ports", "work_directory",
            "commands", "actual_matrix", "observed_concurrency_cells", "writer_processes_started",
            "usage_checkpoints", "server_processes", "cleanup",
        )}
        report["stages"] = [{"key": "sampled-stage", "resources": published}]
        runner = BENCHMARK.Benchmark.__new__(BENCHMARK.Benchmark)
        compact = runner.compact_report(report)
        self.assertEqual(compact["stages"][0]["resources"], published)
        self.assertEqual(
            compact["stages"][0]["resources"]["processes_file"], published["processes_file"],
        )
        self.assertNotIn('"processes":', json.dumps(compact))

    def assert_runner_stops_sampler_after_failure(self, range_mode, fail_at):
        with tempfile.TemporaryDirectory() as temporary, contextlib.redirect_stderr(io.StringIO()):
            runner = SpecialStageReportTest.make_runner(self, temporary)
            sampler = mock.Mock()
            sampler.start.return_value = sampler
            sampler.finish.return_value = {
                "processes": [], "clock_ticks_per_second": BENCHMARK.CLK_TCK,
            }
            interface = mock.Mock()
            interface_options = {"return_value": interface}
            if fail_at == "interface_init":
                interface_options = {"side_effect": RuntimeError("fixture failure")}
            fake_process = SpecialStageReportTest.FakeRangeProcess
            with contextlib.ExitStack() as patches:
                patches.enter_context(mock.patch.object(BENCHMARK, "OwnedProcess", fake_process))
                patches.enter_context(mock.patch.object(BENCHMARK, "wait_until"))
                patches.enter_context(mock.patch.object(BENCHMARK, "ProcSampler", return_value=sampler))
                patches.enter_context(mock.patch.object(BENCHMARK, "InterfaceSampler", **interface_options))
                if fail_at == "writer_wait":
                    patches.enter_context(mock.patch.object(
                        fake_process, "wait", side_effect=RuntimeError("fixture failure"),
                    ))
                if range_mode:
                    runner.run_workers = mock.Mock(return_value=BENCHMARK.Stage("prepare", {}))
                    operation = runner.correctness_ranges
                else:
                    operation = lambda: runner.run_workers("fixture-stage", "lookup", 1, 1)
                with self.assertRaisesRegex(RuntimeError, "fixture failure"):
                    operation()
            sampler.start.assert_called_once_with()
            sampler.finish.assert_called_once_with()

    def test_run_workers_stops_sampler_when_stage_raises(self):
        for fail_at in ("interface_init", "writer_wait"):
            with self.subTest(fail_at=fail_at):
                self.assert_runner_stops_sampler_after_failure(False, fail_at)

    def test_correctness_ranges_stops_sampler_when_stage_raises(self):
        for fail_at in ("interface_init", "writer_wait"):
            with self.subTest(fail_at=fail_at):
                self.assert_runner_stops_sampler_after_failure(True, fail_at)


if __name__ == "__main__":
    unittest.main()
