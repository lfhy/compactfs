#!/usr/bin/env python3
"""Pure/temp tests for the cache-consistency runner; no cluster or FUSE."""

import base64
import ast
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import signal
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest import mock

MODULE_PATH = Path(__file__).with_name("verify-cache-consistency.py")
SPEC = importlib.util.spec_from_file_location("verify_cache_consistency", MODULE_PATH)
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


class TempOnlyTestCase(unittest.TestCase):
    def setUp(self):
        # Exercise protected-root logic against temporary fixtures, never the
        # host's actual protected paths or devices.
        patcher = mock.patch.object(RUNNER, "FORBIDDEN_WORK_ROOTS", ())
        patcher.start()
        self.addCleanup(patcher.stop)


class PlanAndValidationTests(TempOnlyTestCase):
    def test_dry_plan_is_unproven_and_includes_exact_strict_args(self):
        args = RUNNER.build_parser().parse_args([])
        report = RUNNER.plan_report(args)
        self.assertEqual(report["verdict"], "UNPROVEN")
        self.assertEqual(report["status"], "incomplete")
        self.assertTrue(RUNNER.strict_mount_tokens(report["strict_mount_argv"]))
        self.assertIn("recreate", " ".join(report["matrix"]))
        self.assertIn("same 1 MiB", " ".join(report["matrix"]))

    def test_strict_policy_rejects_omissions_and_conflicting_overrides(self):
        good = ["mount", "--consistency", "strict", "--client-metadata-cache-ttl", "0",
                "--kernel-metadata-cache=false", "mnt"]
        self.assertTrue(RUNNER.strict_mount_tokens(good))
        for bad in (
            good[:-2] + ["--kernel-metadata-cache=true", "mnt"],
            good + ["--consistency", "eventual"],
            good + ["--client-metadata-cache-ttl=10s"],
            good + ["--kernel-metadata-cache=true"],
            [value for value in good if value != "strict"],
        ):
            with self.subTest(bad=bad):
                self.assertFalse(RUNNER.strict_mount_tokens(bad))

    def test_report_publication_never_overwrites(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "report.json"
            RUNNER.write_json_new(path, {"verdict": "UNPROVEN"})
            self.assertEqual(json.loads(path.read_text())["verdict"], "UNPROVEN")
            with self.assertRaises(RUNNER.HarnessError):
                RUNNER.write_json_new(path, {"verdict": "PASS"})
            self.assertEqual(json.loads(path.read_text())["verdict"], "UNPROVEN")
            self.assertEqual(list(Path(directory).iterdir()), [path])

    def test_report_publication_never_follows_or_replaces_symlink(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            target = root / "foreign.json"
            target.write_text("keep me\n")
            link = root / "report.json"
            link.symlink_to(target)
            with self.assertRaises(RUNNER.HarnessError):
                RUNNER.write_json_new(link, {"verdict": "PASS"})
            self.assertEqual(target.read_text(), "keep me\n")
            self.assertTrue(link.is_symlink())
            dangling = root / "dangling.json"
            dangling.symlink_to(root / "absent.json")
            with self.assertRaises(RUNNER.HarnessError):
                RUNNER.write_json_new(dangling, {"verdict": "PASS"})
            self.assertFalse((root / "absent.json").exists())
            self.assertEqual(sorted(item.name for item in root.iterdir()),
                             ["dangling.json", "foreign.json", "report.json"])

    def test_dry_cli_writes_incomplete_json_without_starting_processes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "plan.json"
            with mock.patch.object(RUNNER.subprocess, "Popen", side_effect=AssertionError("spawn")), \
                    contextlib.redirect_stdout(io.StringIO()):
                status = RUNNER.main(["--report", str(path)])
            self.assertEqual(status, 2)
            self.assertEqual(json.loads(path.read_text())["verdict"], "UNPROVEN")

    def test_execute_refuses_report_inside_source_without_dirtying_source(self):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "report.json"
            output = io.StringIO()
            with mock.patch.object(RUNNER.subprocess, "Popen", side_effect=AssertionError("spawn")), \
                    contextlib.redirect_stdout(output):
                status = RUNNER.main(["--execute", "--source-root", directory, "--build-binary",
                                      "--report", str(report)])
            self.assertEqual(status, 2)
            self.assertFalse(report.exists())
            self.assertEqual(json.loads(output.getvalue())["verdict"], "UNPROVEN")

    def test_dry_plan_also_refuses_report_inside_source(self):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "plan.json"
            output = io.StringIO()
            with mock.patch.object(RUNNER.subprocess, "Popen",
                                   side_effect=AssertionError("spawn")), \
                    contextlib.redirect_stdout(output):
                status = RUNNER.main(["--source-root", directory, "--report", str(report)])
            self.assertEqual(status, 2)
            self.assertFalse(report.exists())
            self.assertEqual(json.loads(output.getvalue())["verdict"], "UNPROVEN")

    def test_protected_roots_and_symlinks_are_rejected(self):
        with self.assertRaises(ValueError):
            RUNNER.validate_work_root("/")
        with tempfile.TemporaryDirectory() as directory:
            protected = Path(directory) / "protected"
            protected.mkdir()
            nested = protected / "nested"
            nested.mkdir()
            link = Path(directory) / "link"
            link.symlink_to(protected, target_is_directory=True)
            with mock.patch.object(RUNNER, "FORBIDDEN_WORK_ROOTS", (str(protected),)):
                with self.assertRaises(ValueError):
                    RUNNER.validate_work_root(protected)
                with self.assertRaises(ValueError):
                    RUNNER.validate_work_root(link)
                # The protected-path alias itself is tested against both its
                # lexical and resolved forms.
                with mock.patch.object(RUNNER, "FORBIDDEN_WORK_ROOTS", (str(link),)):
                    with self.assertRaises(ValueError):
                        RUNNER.validate_work_root(nested)

    def test_protected_device_alias_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            protected = base / "protected"
            alternate = base / "alternate"
            protected.mkdir()
            alternate.mkdir()
            with mock.patch.object(RUNNER, "FORBIDDEN_WORK_ROOTS", (str(protected),)), \
                    mock.patch.object(RUNNER.os.path, "ismount", return_value=True):
                with self.assertRaises(ValueError):
                    RUNNER.validate_work_root(alternate)

    def test_bind_alias_of_protected_subdirectory_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            protected = root / "protected"
            alias = root / "bind-view"
            nested = alias / "nested"
            protected.mkdir()
            nested.mkdir(parents=True)
            mounts = [
                {"mountpoint": str(root), "major_minor": "8:1", "root": "/disk",
                 "fstype": "xfs"},
                {"mountpoint": str(alias), "major_minor": "8:1", "root": "/disk/protected",
                 "fstype": "xfs"},
            ]
            with mock.patch.object(RUNNER, "FORBIDDEN_WORK_ROOTS", (str(protected),)), \
                    mock.patch.object(RUNNER, "mountinfo_entries", return_value=mounts), \
                    mock.patch.object(RUNNER.os.path, "ismount", return_value=False):
                with self.assertRaises(ValueError):
                    RUNNER.validate_work_root(nested)

    def test_existing_fuse_work_and_report_roots_are_rejected_before_lookup(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "simulated-fuse" / "nested"
            for fstype in ("fuse", "fuse.compactfs", "fuse.sshfs"):
                with self.subTest(fstype=fstype):
                    mounts = [{"mountpoint": str(target.parent), "fstype": fstype}]
                    with mock.patch.object(RUNNER, "mountinfo_entries", return_value=mounts), \
                            mock.patch.object(RUNNER.os, "lstat", side_effect=AssertionError("lookup")):
                        with self.assertRaises(ValueError):
                            RUNNER.validate_work_root(target)
                        with contextlib.redirect_stderr(io.StringIO()):
                            self.assertEqual(RUNNER.main(["--report", str(target / "report.json")]), 2)

    def test_fuse_bind_view_and_symlink_alias_are_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bind = root / "bind-view"
            bind.mkdir()
            alias = root / "alias"
            alias.symlink_to(bind, target_is_directory=True)
            mounts = [{"mountpoint": str(bind), "fstype": "fuse.compactfs"}]
            with mock.patch.object(RUNNER, "mountinfo_entries", return_value=mounts):
                with self.assertRaises(ValueError):
                    RUNNER.validate_work_root(bind)
                with self.assertRaises(ValueError):
                    RUNNER.validate_work_root(alias)
                with self.assertRaises(ValueError):
                    RUNNER.validate_work_root(root / "alias" / ".." / "elsewhere")

    def test_stacked_mounts_are_rejected_as_ambiguous(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            work = root / "work"
            work.mkdir()
            first = {"mountpoint": str(root), "major_minor": "8:1", "root": "/",
                     "fstype": "xfs"}
            stacked = dict(first, major_minor="8:2")
            with mock.patch.object(RUNNER, "mountinfo_entries", return_value=[first, stacked]):
                with self.assertRaises(ValueError):
                    RUNNER.validate_work_root(work)

    def test_benchmark_detection_excludes_only_named_ancestors(self):
        rows = (" 10 python compare-old-singlewriter.py --execute\n"
                " 11 python benchmark-multiwriter.py --profile oldcmp\n"
                " 12 compactfs mount /cpfs\n"
                " 13 shell benchmark-multiwriter.py\n")
        result = RUNNER.active_benchmark_conflicts(rows, [13])
        self.assertEqual([item["pid"] for item in result], [10, 11])

    def test_redaction_does_not_expose_mesh_key(self):
        argv = ["cpfs", "--mesh-key", "private", "--server", "private"]
        redacted = RUNNER.redact_argv(argv, ["private"])
        self.assertNotIn("private", redacted)
        self.assertEqual(redacted, ["cpfs", "--mesh-key", "<redacted>",
                                    "--server", "<redacted>"])

    def test_proc_stat_parser_preserves_spaces_and_parentheses(self):
        fields = ["S", "8", "42"] + ["0"] * 16 + ["123456", "0", "7"]
        identity = RUNNER.parse_proc_stat("42 (name with ) parenthesis) " + " ".join(fields))
        self.assertEqual(identity["pid"], 42)
        self.assertEqual(identity["pgid"], 42)
        self.assertEqual(identity["starttime"], 123456)
        with self.assertRaises(ValueError):
            RUNNER.parse_proc_stat("bad")

    def test_binary_preflight_without_source_is_incomplete_not_pass(self):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "failure.json"
            with contextlib.redirect_stdout(io.StringIO()):
                result = RUNNER.main(["--execute", "--binary", str(Path(directory) / "absent"),
                                      "--report", str(report)])
            self.assertEqual(result, 2)
            value = json.loads(report.read_text())
            self.assertEqual(value["status"], "incomplete")
            self.assertEqual(value["verdict"], "UNPROVEN")
            self.assertEqual(value["cleanup"]["status"], "not_run")

    def test_required_matrix_is_explicit(self):
        required = RUNNER.REQUIRED_CHECK_IDS
        self.assertIn("recreate-does-not-redirect-old-fd", required)
        self.assertIn("old-fd-eof-after-truncate", required)
        self.assertIn("append-old-fd-pread-immediate", required)
        self.assertIn("same-window-no-torn-payload", required)
        self.assertGreaterEqual(len(required), 40)

    def test_missing_and_failed_required_checks_cannot_pass(self):
        complete = [{"id": item, "verdict": "pass"} for item in RUNNER.REQUIRED_CHECK_IDS]
        self.assertEqual(RUNNER.missing_required_checks(complete), [])
        complete[0]["verdict"] = "fail"
        self.assertEqual(RUNNER.missing_required_checks(complete), [complete[0]["id"]])
        self.assertTrue(RUNNER.missing_required_checks([]))

    def test_literal_matrix_check_ids_are_required(self):
        tree = ast.parse(MODULE_PATH.read_text())
        found = set()
        methods = {"add_check", "assert_full", "assert_path_missing"}
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                continue
            if node.func.attr in methods and node.args and isinstance(node.args[0], ast.Constant):
                if isinstance(node.args[0].value, str):
                    found.add(node.args[0].value)
        # Mount and helper IDs are assembled dynamically and checked separately.
        self.assertFalse(found - RUNNER.REQUIRED_CHECK_IDS, found - RUNNER.REQUIRED_CHECK_IDS)
        dynamic = {"mount-mount-a-strict-config", "mount-mount-b-strict-config",
                   "helper-mount-a-helper-mount-identity", "helper-mount-b-helper-mount-identity"}
        self.assertEqual(RUNNER.REQUIRED_CHECK_IDS - found, dynamic)

    def test_active_benchmark_preflight_refuses_before_root_creation(self):
        args = types.SimpleNamespace(binary=None, build_binary=True,
                                     source_root="/tmp", work_root="/tmp")
        report = {"commands": [], "operations": [], "checks": [], "failures": [],
                  "owned_processes": [], "mounts": [], "helpers": []}
        runner = RUNNER.ConsistencyRunner(args, report)
        fake_ps = types.SimpleNamespace(stdout="999999 python compare-old-singlewriter.py --execute\n")
        source = {"root": "/tmp", "head": "a" * 40, "tree": "b" * 40,
                  "porcelain": [], "clean": True}
        with mock.patch.object(RUNNER, "collect_source_state", return_value=source), \
                mock.patch.object(runner, "run_command", return_value=fake_ps), \
                mock.patch.object(runner, "start_cluster") as start:
            self.assertEqual(runner.execute(), 2)
        start.assert_not_called()
        self.assertIsNone(runner.root)
        self.assertEqual(report["verdict"], "UNPROVEN")

    def test_source_state_requires_exact_worktree_and_records_head_tree_dirty(self):
        with tempfile.TemporaryDirectory() as directory:
            outputs = [directory + "\n", "a" * 40 + "\n", "b" * 40 + "\n", "?? new.go\n"]
            with mock.patch.object(RUNNER, "git_text", side_effect=outputs) as command:
                state = RUNNER.collect_source_state(directory)
            self.assertFalse(state["clean"])
            self.assertEqual(state["head"], "a" * 40)
            self.assertEqual(state["tree"], "b" * 40)
            self.assertIn("--untracked-files=all", command.call_args.args)
            self.assertEqual(state["porcelain"], ["?? new.go"])

    def test_git_text_uses_empty_regular_config_instead_of_devnull(self):
        with tempfile.TemporaryDirectory() as directory:
            seen = {}

            def command_runner(command, timeout, env, check):
                self.assertEqual(timeout, 60)
                self.assertFalse(check)
                for key in ("GIT_CONFIG_GLOBAL", "GIT_CONFIG_SYSTEM"):
                    path = Path(env[key])
                    self.assertTrue(path.is_file())
                    self.assertEqual(path.read_bytes(), b"")
                self.assertNotEqual(env["GIT_CONFIG_GLOBAL"], os.devnull)
                attributes = next(item for item in command if item.startswith(
                    "core.attributesFile="))
                self.assertTrue(Path(attributes.split("=", 1)[1]).is_file())
                seen["config"] = env["GIT_CONFIG_GLOBAL"]
                seen["command"] = command
                return types.SimpleNamespace(returncode=0, stdout="ok\n", stderr="")

            self.assertEqual(RUNNER.git_text(directory, "status",
                                              command_runner=command_runner), "ok\n")
            self.assertFalse(Path(seen["config"]).exists())

    def test_go_vcs_stamp_and_clean_source_are_both_required(self):
        source = {"head": "a" * 40, "tree": "b" * 40, "clean": True}
        raw = ("/tmp/compactfs: go1.26.0\n\tbuild\tvcs=git\n"
               "\tbuild\tvcs.revision=" + source["head"]
               + "\n\tbuild\tvcs.modified=false\n")
        info = RUNNER.parse_go_version_m(raw)
        self.assertTrue(RUNNER.binary_provenance("c" * 64, info, source)["verified"])
        for changed in (dict(info, revision="f" * 40), dict(info, modified="true"),
                        dict(info, vcs=None)):
            self.assertFalse(RUNNER.binary_provenance("c" * 64, changed, source)["verified"])
        self.assertFalse(RUNNER.binary_provenance("c" * 64, info,
                                                  dict(source, clean=False))["verified"])

    def test_running_harness_must_match_source_head_blob(self):
        args = types.SimpleNamespace(binary=None, source_root="/tmp", work_root="/tmp")
        report = {"commands": [], "operations": [], "checks": [], "failures": [],
                  "owned_processes": [], "mounts": [], "helpers": []}
        runner = RUNNER.ConsistencyRunner(args, report)
        with mock.patch.object(RUNNER, "git_text", side_effect=["abc\n", "abc\n"]):
            self.assertTrue(runner.verify_harness_source()["verified"])
        with mock.patch.object(RUNNER, "git_text", side_effect=["abc\n", "def\n"]):
            self.assertFalse(runner.verify_harness_source()["verified"])

    def test_dirty_source_and_external_binary_never_enter_cluster(self):
        with tempfile.TemporaryDirectory() as directory:
            report = {"commands": [], "operations": [], "checks": [], "failures": [],
                      "owned_processes": [], "mounts": [], "helpers": []}
            args = types.SimpleNamespace(binary="/bin/true", build_binary=False,
                                         source_root=directory, work_root="/tmp")
            runner = RUNNER.ConsistencyRunner(args, report)
            source = {"root": directory, "head": "a" * 40, "tree": "b" * 40,
                      "porcelain": ["?? untracked"], "clean": False}
            with mock.patch.object(RUNNER, "collect_source_state", return_value=source), \
                    mock.patch.object(runner, "start_cluster") as cluster:
                self.assertEqual(runner.execute(), 2)
            cluster.assert_not_called()
            self.assertEqual(report["verdict"], "UNPROVEN")
            source.update(clean=True, porcelain=[])
            report["failures"].clear()
            with mock.patch.object(RUNNER, "collect_source_state", return_value=source), \
                    mock.patch.object(runner, "start_cluster") as cluster:
                self.assertEqual(runner.execute(), 2)
            cluster.assert_not_called()
            self.assertEqual(report["failures"][-1]["check"], "preflight-binary-mode")

    def test_active_process_evidence_never_contains_argv_secrets(self):
        result = RUNNER.active_benchmark_conflicts(
            "123 python benchmark-multiwriter.py --mesh-key SECRET\n"
        )
        self.assertEqual(result, [{"pid": 123, "matched_markers": ["benchmark-multiwriter.py"]}])
        self.assertNotIn("SECRET", str(result))


class DataVerificationTests(TempOnlyTestCase):
    def test_real_write_syscall_intervals_must_overlap(self):
        def reply(calls, start=1, finish=100):
            return {"started_monotonic_ns": start, "finished_monotonic_ns": finish,
                    "result": {"write_intervals_ns": calls}}

        a = reply([[20, 30], [40, 50]])
        self.assertTrue(RUNNER.race_overlap_evidence(a, reply([[25, 35]]), 10)["overlap"])
        self.assertFalse(RUNNER.race_overlap_evidence(a, reply([[30, 40]]), 10)["overlap"])
        self.assertFalse(RUNNER.race_overlap_evidence(a, reply([[51, 60]]), 10)["overlap"])
        self.assertFalse(RUNNER.race_overlap_evidence(a, reply([]), 10)["overlap"])
        self.assertFalse(RUNNER.race_overlap_evidence(a, reply([[5, 25]]), 10)["overlap"])
        self.assertFalse(RUNNER.race_overlap_evidence(a, reply([[25, 105]]), 10)["overlap"])
        self.assertFalse(RUNNER.race_overlap_evidence(a, {"result": {}}, 10)["overlap"])
        for required in ("append-race-overlap", "distinct-window-overlap", "same-window-overlap"):
            self.assertIn(required, RUNNER.REQUIRED_CHECK_IDS)

    def test_deterministic_payload_and_patch(self):
        data = RUNNER.deterministic_payload("seed", 120)
        self.assertEqual(data, RUNNER.deterministic_payload("seed", 120))
        self.assertNotEqual(data, RUNNER.deterministic_payload("other", 120))
        self.assertEqual(RUNNER.apply_patch(data, 1, b"AB")[1:3], b"AB")
        with self.assertRaises(ValueError):
            RUNNER.apply_patch(data, 119, b"AB")
        with self.assertRaises(ValueError):
            RUNNER.deterministic_payload("", 1)

    def test_complete_append_records_accept_arbitrary_interleaving(self):
        tail = b"".join(RUNNER.append_record(worker, record, 128)
                        for worker, record in ((1, 0), (0, 0), (0, 1), (1, 1)))
        self.assertEqual(RUNNER.parse_append_tail(tail, 2, 2, 128), tail)

    def test_append_torn_duplicate_missing_and_foreign_fail(self):
        r00 = RUNNER.append_record(0, 0, 128)
        r01 = RUNNER.append_record(0, 1, 128)
        r10 = RUNNER.append_record(1, 0, 128)
        r11 = RUNNER.append_record(1, 1, 128)
        for body in (
            r00 + r01 + r10,
            r00 + r01 + r10 + r10,
            r00 + r01 + r10 + r11[:70] + b"X" + r11[71:],
            r00 + r01 + r10 + RUNNER.append_record(2, 0, 128),
        ):
            with self.subTest(length=len(body)), self.assertRaises(ValueError):
                RUNNER.parse_append_tail(body, 2, 2, 128)


class TempHelperTests(TempOnlyTestCase):
    def setUp(self):
        super().setUp()
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.mount = self.root / "plain-directory-not-fuse"
        self.mount.mkdir()
        self.barriers = self.root / "barriers"
        self.barriers.mkdir()
        self.a = RUNNER.HelperEngine("a", self.mount, self.barriers)
        self.b = RUNNER.HelperEngine("b", self.mount, self.barriers)

    def tearDown(self):
        self.a.dispatch("shutdown", {})
        self.b.dispatch("shutdown", {})
        self.temp.cleanup()

    def test_fd_rename_unlink_recreate_and_truncate(self):
        seed_name = "unit-seed"
        seed = RUNNER.deterministic_payload(seed_name, 4096)
        self.b.dispatch("write_seed", {"path": "item", "seed": seed_name, "size": len(seed)})
        old = self.a.dispatch("open", {"path": "item", "access": "read"})["handle"]
        original = self.a.dispatch("fstat", {"handle": old})["ino"]
        self.b.dispatch("truncate", {"path": "item", "size": 101})
        self.assertEqual(self.a.dispatch("fstat", {"handle": old})["size"], 101)
        self.assertEqual(self.a.dispatch("pread", {"handle": old, "offset": 101, "length": 1})["bytes"], 0)
        self.b.dispatch("rename", {"source": "item", "target": "renamed"})
        with self.assertRaises(FileNotFoundError):
            self.a.dispatch("stat", {"path": "item"})
        self.assertEqual(self.a.dispatch("stat", {"path": "renamed"})["ino"], original)
        self.b.dispatch("unlink", {"path": "renamed"})
        self.assertEqual(self.a.dispatch("fstat", {"handle": old})["nlink"], 0)
        self.b.dispatch("write_seed", {"path": "renamed", "seed": "new", "size": 55})
        self.assertNotEqual(self.a.dispatch("stat", {"path": "renamed"})["ino"], original)
        self.assertEqual(self.a.dispatch("read_full", {"handle": old})["sha256"],
                         RUNNER.sha256_bytes(seed[:101]))

    def test_append_is_visible_to_old_fd(self):
        self.a.dispatch("write_seed", {"path": "append", "seed": "seed", "size": 100})
        old = self.a.dispatch("open", {"path": "append", "access": "read"})["handle"]
        self.b.dispatch("append_once", {"path": "append", "data": base64.b64encode(b"new").decode()})
        self.assertEqual(self.a.dispatch("fstat", {"handle": old})["size"], 103)
        self.assertEqual(base64.b64decode(self.a.dispatch(
            "pread", {"handle": old, "offset": 100, "length": 3})["data"]), b"new")

    def test_helper_protocol_returns_monotonic_start_and_finish(self):
        output = io.StringIO()
        stdin = io.StringIO('{"id":1,"op":"shutdown"}\n')
        with mock.patch.object(RUNNER, "exact_mount", return_value={"mount_id": 1}), \
                mock.patch.object(sys, "stdin", stdin), contextlib.redirect_stdout(output):
            result = RUNNER.helper_main(["--helper", "--name", "test", "--mount", str(self.mount),
                                         "--barrier-root", str(self.barriers)])
        self.assertEqual(result, 0)
        reply = json.loads(output.getvalue().splitlines()[1])
        self.assertEqual(reply["id"], 1)
        self.assertTrue(reply["ok"])
        self.assertGreaterEqual(reply["finished_monotonic_ns"], reply["started_monotonic_ns"])

    def test_full_read_restats_and_rejects_concurrent_mutation(self):
        self.a.dispatch("write_seed", {"path": "item", "seed": "seed", "size": 4096})
        original = self.a._pread

        def mutate_during_read(descriptor, length, offset):
            data = original(descriptor, length, offset)
            os.truncate(self.mount / "item", 12)
            return data

        with mock.patch.object(self.a, "_pread", side_effect=mutate_during_read):
            result = self.a.dispatch("read_full", {"path": "item"})
        self.assertFalse(result["stable"])
        self.assertEqual(result["stat_before"]["size"], 4096)
        self.assertEqual(result["stat_after"]["size"], 12)
        args = types.SimpleNamespace(binary=None, work_root=str(self.root))
        report = {"commands": [], "operations": [], "checks": [], "failures": [],
                  "owned_processes": [], "mounts": [], "helpers": []}
        runner = RUNNER.ConsistencyRunner(args, report)
        with mock.patch.object(runner, "read_full", return_value=result), \
                self.assertRaises(RUNNER.HarnessError):
            runner.assert_full("test", None, RUNNER.deterministic_payload("seed", 4096),
                               "unstable read is never pass", path="item")

    def test_helper_rejects_escape_and_unknown_handles(self):
        for path in ("../outside", "/tmp/outside", "a/b"):
            with self.subTest(path=path), self.assertRaises(ValueError):
                self.a.dispatch("stat", {"path": path})
        with self.assertRaises(ValueError):
            self.a.dispatch("fstat", {"handle": "not-owned"})
        with self.assertRaises(ValueError):
            self.a._barrier("../outside")

    def test_two_window_helpers_release_after_both_are_ready(self):
        self.a.dispatch("write_seed", {"path": "windows", "seed": "seed", "size": 8192})
        gate = self.barriers / "gate"
        gate.mkdir()
        output = {}

        def worker(helper, number):
            try:
                output[number] = helper.dispatch(
                    "window_race", {"path": "windows", "worker": number,
                                    "seed": f"writer-{number}", "size": 4096,
                                    "offset": number * 4096, "barrier": "gate", "timeout": 5})
            except Exception as error:
                output[number] = error

        threads = [threading.Thread(target=worker, args=(helper, number))
                   for number, helper in enumerate((self.a, self.b))]
        for thread in threads:
            thread.start()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and not all((gate / f"ready-{n}").exists() for n in (0, 1)):
            time.sleep(.002)
        self.assertTrue(all((gate / f"ready-{n}").exists() for n in (0, 1)))
        (gate / "start").touch(exist_ok=False)
        for thread in threads:
            thread.join(5)
            self.assertFalse(thread.is_alive())
        self.assertTrue(all(isinstance(output[number], dict) for number in (0, 1)), output)
        expected = (RUNNER.deterministic_payload("writer-0", 4096)
                    + RUNNER.deterministic_payload("writer-1", 4096))
        self.assertEqual(self.a.dispatch("read_full", {"path": "windows"})["sha256"],
                         RUNNER.sha256_bytes(expected))


class CleanupTests(TempOnlyTestCase):
    def make_runner(self, root):
        args = types.SimpleNamespace(binary="/bin/true", work_root=str(root))
        report = {"commands": [], "operations": [], "checks": [], "failures": [],
                  "owned_processes": [], "mounts": [], "helpers": []}
        runner = RUNNER.ConsistencyRunner(args, report)
        runner.root = Path(root)
        return runner

    def test_changed_mount_id_is_never_unmounted(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            process = mock.Mock()
            process.name = "owned-mount"
            process.terminate.return_value = []
            target = Path(directory) / "mount-a"
            runner.mounts = [{"point": target, "process": process,
                              "entry": {"mount_id": 111}, "record": {}}]
            with mock.patch.object(RUNNER, "exact_mount", return_value={"mount_id": 222}), \
                    mock.patch.object(runner, "run_command") as command:
                errors = runner.unmount_owned()
            self.assertTrue(errors)
            command.assert_not_called()
            process.terminate.assert_called_once_with(force_kill=True)

    def test_foreign_fuse_type_with_same_id_is_never_unmounted(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            point = Path(directory) / "mount-a"
            entry = {"mount_id": 111, "mountpoint": str(point), "fstype": "fuse.compactfs",
                     "source": "compactfs", "major_minor": "0:42", "root": "/"}
            foreign = dict(entry, fstype="fuse.other")
            process = mock.Mock(pid=123, actual_argv=["compactfs", "mount"])
            process.name = "owned-mount"
            process.poll.return_value = None
            process.identity.return_value = {"starttime": 999, "pgid": 123}
            process.terminate.return_value = []
            runner.mounts = [{"point": point, "process": process,
                              "entry": entry, "record": {}}]
            with mock.patch.object(RUNNER, "exact_mount", return_value=foreign), \
                    mock.patch.object(RUNNER, "proc_argv", return_value=process.actual_argv), \
                    mock.patch.object(runner, "run_command") as command:
                errors = runner.unmount_owned()
            self.assertTrue(errors)
            command.assert_not_called()
            process.terminate.assert_called_once_with(force_kill=True)

    def test_mount_replaced_between_two_preunmount_checks_is_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            point = Path(directory) / "mount-a"
            entry = {"mount_id": 111, "mountpoint": str(point), "fstype": "fuse.compactfs",
                     "source": "compactfs", "major_minor": "0:42", "root": "/"}
            foreign = dict(entry, mount_id=222)
            process = mock.Mock(pid=123, actual_argv=["compactfs", "mount"])
            process.name = "owned-mount"
            process.poll.return_value = None
            process.identity.return_value = {"starttime": 999, "pgid": 123}
            process.terminate.return_value = []
            runner.mounts = [{"point": point, "process": process,
                              "entry": entry, "record": {}}]
            with mock.patch.object(RUNNER, "exact_mount", side_effect=[entry, foreign, foreign]), \
                    mock.patch.object(RUNNER, "proc_argv", return_value=process.actual_argv), \
                    mock.patch.object(runner, "run_command") as command:
                errors = runner.unmount_owned()
            self.assertTrue(errors)
            command.assert_not_called()
            process.terminate.assert_called_once_with(force_kill=True)

    def test_mount_argv_change_refuses_unmount(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            point = Path(directory) / "mount-a"
            entry = {"mount_id": 111, "mountpoint": str(point), "fstype": "fuse.compactfs",
                     "source": "compactfs", "major_minor": "0:42", "root": "/"}
            process = mock.Mock(pid=123, actual_argv=["compactfs", "mount"])
            process.name = "owned-mount"
            process.poll.return_value = None
            process.identity.return_value = {"starttime": 999, "pgid": 123}
            process.terminate.return_value = []
            runner.mounts = [{"point": point, "process": process,
                              "entry": entry, "record": {}}]
            with mock.patch.object(RUNNER, "exact_mount", return_value=entry), \
                    mock.patch.object(RUNNER, "proc_argv", return_value=["foreign"]), \
                    mock.patch.object(runner, "run_command") as command:
                self.assertTrue(runner.unmount_owned())
            command.assert_not_called()
            process.terminate.assert_called_once_with(force_kill=True)

    def test_sigterm_and_sighup_unwind_and_repeated_signal_during_cleanup_is_recorded(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            for sig in (signal.SIGTERM, signal.SIGHUP):
                with self.subTest(sig=sig), self.assertRaises(KeyboardInterrupt):
                    runner.handle_termination(sig, None)
            runner.cleanup_in_progress = True
            runner.handle_termination(signal.SIGTERM, None)
            self.assertEqual(runner.received_signals,
                             [signal.SIGTERM, signal.SIGHUP, signal.SIGTERM])

    def test_signals_during_process_handoff_are_deferred_until_owned(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            runner.env = dict(os.environ)
            item = {"process": None}
            process = mock.Mock()
            process.name = "mount-a"
            process.pid, process.starttime, process.pgid = 101, 202, 101
            process.actual_argv = ["compactfs", "mount"]
            process.log_path = Path(directory) / "mount.log"

            def launch(*arguments):
                arguments[-1](process)
                runner.handle_termination(signal.SIGTERM, None)
                return process

            with mock.patch.object(RUNNER, "OwnedProcess", side_effect=launch), \
                    self.assertRaises(KeyboardInterrupt):
                runner.start("mount-a", ["mount"], "fuse", mount_item=item)
            self.assertIs(item["process"], process)
            self.assertIn(process, runner.processes)
            self.assertEqual(runner.report["owned_processes"][0]["pid"], 101)

    def test_sigterm_and_sighup_call_cleanup_in_fake_execute(self):
        for sig in (signal.SIGTERM, signal.SIGHUP):
            with self.subTest(sig=sig), tempfile.TemporaryDirectory() as directory:
                source_root = Path(directory) / "source"
                source_root.mkdir()
                work_root = Path(directory) / "work"
                work_root.mkdir()
                report = {"commands": [], "operations": [], "checks": [], "failures": [],
                          "owned_processes": [], "mounts": [], "helpers": [], "topology": {}}
                args = types.SimpleNamespace(binary=None, build_binary=True,
                                             source_root=str(source_root), work_root=str(work_root))
                runner = RUNNER.ConsistencyRunner(args, report)
                source = {"root": str(source_root), "head": "a" * 40, "tree": "b" * 40,
                          "porcelain": [], "clean": True}
                original_exists = Path.exists

                def exists(path):
                    return True if str(path) == "/dev/fuse" else original_exists(path)

                with mock.patch.object(RUNNER, "collect_source_state", return_value=source), \
                        mock.patch.object(Path, "exists", exists), \
                        mock.patch.object(RUNNER.shutil, "which", return_value="/fake/fusermount3"), \
                        mock.patch.object(runner, "run_command",
                                          return_value=types.SimpleNamespace(stdout="")), \
                        mock.patch.object(runner, "verify_harness_source",
                                          return_value={"verified": True, "sha256": "c" * 64}), \
                        mock.patch.object(runner, "build_in_owned_root",
                                          return_value={"verified": True}), \
                        mock.patch.object(runner, "start_cluster",
                                          side_effect=lambda: runner.handle_termination(sig, None)), \
                        mock.patch.object(runner, "cleanup", return_value={"status": "clean"}) as cleanup, \
                        contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(runner.execute(), 1)
                cleanup.assert_called_once_with()
                self.assertEqual(report["verdict"], "FAIL")
                self.assertEqual(report["termination_signals"], [sig])

    def test_build_failure_still_runs_cleanup_and_cleanup_failure_prevents_pass(self):
        with tempfile.TemporaryDirectory() as directory:
            source_root = Path(directory) / "source"
            source_root.mkdir()
            work_root = Path(directory) / "work"
            work_root.mkdir()
            report = {"commands": [], "operations": [], "checks": [], "failures": [],
                      "owned_processes": [], "mounts": [], "helpers": [], "topology": {}}
            args = types.SimpleNamespace(binary=None, build_binary=True,
                                         source_root=str(source_root), work_root=str(work_root))
            runner = RUNNER.ConsistencyRunner(args, report)
            source = {"root": str(source_root), "head": "a" * 40, "tree": "b" * 40,
                      "porcelain": [], "clean": True}
            original_exists = Path.exists

            def exists(path):
                return True if str(path) == "/dev/fuse" else original_exists(path)

            with mock.patch.object(RUNNER, "collect_source_state", return_value=source), \
                    mock.patch.object(Path, "exists", exists), \
                    mock.patch.object(RUNNER.shutil, "which", return_value="/fake/fusermount3"), \
                    mock.patch.object(runner, "run_command",
                                      return_value=types.SimpleNamespace(stdout="")), \
                    mock.patch.object(runner, "verify_harness_source",
                                      return_value={"verified": True}), \
                    mock.patch.object(runner, "build_in_owned_root",
                                      side_effect=RUNNER.HarnessError("build failed")), \
                    mock.patch.object(runner, "cleanup", return_value={"status": "failed"}) as cleanup, \
                    contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(runner.execute(), 1)
            cleanup.assert_called_once_with()
            self.assertEqual(report["verdict"], "FAIL")

    def test_unattributed_mount_without_live_owner_is_never_unmounted(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            process = mock.Mock()
            process.name = "failed-mount"
            process.identity.return_value = None
            process.terminate.return_value = []
            runner.mounts = [{"point": Path(directory) / "mount-a", "process": process,
                              "entry": None, "record": None}]
            with mock.patch.object(RUNNER, "exact_mount", return_value={"mount_id": 77}), \
                    mock.patch.object(runner, "run_command") as command:
                errors = runner.unmount_owned()
            self.assertTrue(errors)
            command.assert_not_called()

    def test_rf3_inventory_is_observational_not_a_payload_proof(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            paths = []
            for number in (1, 2, 3):
                root = Path(directory) / f"data-{number}/objects/clusterdata/v1/objects"
                root.mkdir(parents=True)
                target = root / "object-1"
                target.write_bytes(b"payload")
                paths.append(target)
            observation = runner.observe_initial_rf3(b"payload")
            self.assertEqual(observation["verdict"], "observational")
            self.assertFalse(observation["required_for_pass"])
            self.assertFalse(observation["observed"]["payload_correctness_proof"])
            self.assertTrue(observation["observed"]["identical_object_names_and_sha256"])
            paths[2].write_bytes(b"changed")
            observation = runner.observe_initial_rf3(b"payload")
            self.assertFalse(observation["observed"]["identical_object_names_and_sha256"])
            self.assertEqual(observation["verdict"], "observational")

    def test_residual_owned_process_prevents_clean_verdict(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            process = mock.Mock()
            process.name = "gateway"
            process.pid = 123
            process.starttime = 456
            process.pgid = 123
            process.poll.return_value = None
            process.terminate.return_value = []
            process.group_members.return_value = [123]
            runner.processes = [process]
            with mock.patch.object(runner, "unmount_owned", return_value=[]):
                result = runner.cleanup()
            self.assertEqual(result["status"], "failed")
            self.assertEqual(result["residual_owned_processes"][0]["pid"], 123)

    def test_cleanup_continues_after_helper_close_failure_without_resignalling_mount(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            helper = mock.Mock(name="helper")
            helper.name = "helper"
            helper.pgid = 99123
            helper.group_members.return_value = []
            helper.close.side_effect = RuntimeError("close failure")
            runner.helpers = {"a": helper}
            mount = mock.Mock(name="mount")
            mount.name = "mount"
            mount.group_members.return_value = []
            service = mock.Mock(name="gateway")
            service.name = "gateway"
            service.poll.return_value = None
            service.terminate.return_value = []
            service.group_members.return_value = []
            runner.processes = [mount, service]
            runner.mounts = [{"point": Path(directory) / "mount", "process": mount}]
            with mock.patch.object(runner, "unmount_owned", return_value=[]) as unmount, \
                    mock.patch.object(RUNNER, "exact_mount", return_value=None), \
                    mock.patch.object(RUNNER, "process_group_members", return_value=[]):
                result = runner.cleanup()
            unmount.assert_called_once_with()
            mount.terminate.assert_not_called()
            service.terminate.assert_called_once_with()
            self.assertEqual(result["status"], "failed")
            self.assertTrue(any("close failure" in error for error in result["errors"]))

    def test_real_dummy_child_records_argv_and_stops_only_its_group(self):
        with tempfile.TemporaryDirectory() as directory:
            argv = [sys.executable, "-c", "import time; time.sleep(30)"]
            owned = []
            process = RUNNER.OwnedProcess("dummy", argv, Path(directory) / "dummy.log",
                                          os.environ, owned.append)
            try:
                self.assertEqual(owned, [process])
                self.assertEqual(process.actual_argv, argv)
                self.assertEqual(process.pid, process.pgid)
                self.assertEqual(process.identity()["starttime"], process.starttime)
                self.assertIn(process.pid, process.group_members())
            finally:
                errors = process.terminate()
            self.assertEqual(errors, [])
            self.assertFalse(process.group_members())

    def test_short_command_timeout_stops_owned_child_and_descendant(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            marker = Path(directory) / "child-pid"
            source = ("import os,signal,subprocess,sys,time\n"
                      "from pathlib import Path\n"
                      "child=subprocess.Popen([sys.executable,'-c','import time; time.sleep(30)'])\n"
                      "Path(sys.argv[1]).write_text(str(child.pid))\n"
                      "def stop(sig, frame):\n"
                      " child.wait(timeout=3)\n"
                      " sys.exit(0)\n"
                      "signal.signal(signal.SIGTERM,stop)\n"
                      "while True: time.sleep(.05)\n")
            with self.assertRaises(RUNNER.subprocess.TimeoutExpired):
                runner.run_command([sys.executable, "-B", "-c", source, str(marker)], timeout=1.2)
            self.assertTrue(marker.exists())
            child_pid = int(marker.read_text())
            owned = runner.short_commands[-1]
            self.assertTrue(owned.finished)
            self.assertEqual(owned.group_members(), [])
            self.assertFalse(Path(f"/proc/{child_pid}").exists())
            self.assertEqual(runner.short_cleanup_errors, [])

    def test_exited_short_command_cannot_leave_same_group_descendant(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            marker = Path(directory) / "orphan-pid"
            source = ("import subprocess,sys,time\n"
                      "from pathlib import Path\n"
                      "child=subprocess.Popen([sys.executable,'-c','import time; time.sleep(30)'])\n"
                      "Path(sys.argv[1]).write_text(str(child.pid))\n"
                      "sys.exit(0)\n")
            with self.assertRaisesRegex(RUNNER.HarnessError, "descendants"):
                runner.run_command([sys.executable, "-B", "-c", source, str(marker)], timeout=5)
            child_pid = int(marker.read_text())
            owned = runner.short_commands[-1]
            self.assertTrue(owned.finished)
            self.assertEqual(owned.group_members(), [])
            self.assertFalse(Path(f"/proc/{child_pid}").exists())
            self.assertEqual(runner.short_cleanup_errors, [])

    def test_short_command_sensitive_output_is_not_captured(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            result = runner.run_command([sys.executable, "-B", "-c", "print('sensitive')"],
                                        capture=False)
            self.assertEqual(result.stdout, "")
            self.assertEqual(result.stderr, "")
            self.assertIsNone(runner.short_commands[-1].stdout)

    def test_signal_interrupts_short_command_and_cleans_its_group(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            previous = signal.signal(signal.SIGTERM, runner.handle_termination)
            timer = threading.Timer(0.4, lambda: os.kill(os.getpid(), signal.SIGTERM))
            try:
                timer.start()
                with self.assertRaises(KeyboardInterrupt):
                    runner.run_command([sys.executable, "-B", "-c",
                                        "import time; time.sleep(30)"], timeout=5)
            finally:
                timer.cancel()
                timer.join()
                signal.signal(signal.SIGTERM, previous)
            self.assertTrue(runner.short_commands[-1].finished)
            self.assertEqual(runner.short_commands[-1].group_members(), [])
            self.assertEqual(runner.short_cleanup_errors, [])

    def test_unknown_group_identity_fails_closed_without_signalling(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            owner = RUNNER.OwnedGroup()
            owner.name, owner.pid, owner.pgid = "unknown", 987654, 987654
            owner.starttime, owner.finished = 123, False
            owner.process = mock.Mock()
            runner.processes.append(owner)
            identity = {"pid": owner.pid, "pgid": owner.pgid, "starttime": 999, "state": "S"}
            with mock.patch.object(RUNNER, "proc_identity", return_value=identity), \
                    mock.patch.object(RUNNER.os, "killpg") as kill, \
                    mock.patch.object(runner, "unmount_owned", return_value=[]):
                result = runner.cleanup()
            kill.assert_not_called()
            self.assertEqual(result["status"], "failed")
            self.assertTrue(any("identity" in error for error in result["errors"]))

    def test_foreign_child_reaper_refuses_spawn(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            with mock.patch.object(RUNNER.signal, "getsignal", return_value=signal.SIG_IGN), \
                    mock.patch.object(RUNNER.subprocess, "Popen") as spawn, \
                    self.assertRaises(RUNNER.HarnessError):
                runner.run_command([sys.executable, "-B", "-c", "pass"])
            spawn.assert_not_called()
            self.assertEqual(runner.short_commands, [])

    def test_service_identity_failure_is_registered_before_unified_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            runner.binary = Path(sys.executable)
            runner.env = dict(os.environ)
            item = {"process": None}
            with mock.patch.object(RUNNER, "proc_identity", side_effect=OSError("unavailable")), \
                    self.assertRaises(RUNNER.HarnessError):
                runner.start("service", ["-c", "import time; time.sleep(30)"], "service", item)
            self.assertEqual(len(runner.processes), 1)
            self.assertIs(item["process"], runner.processes[0])
            result = runner.cleanup()
            self.assertEqual(result["status"], "clean")
            self.assertTrue(runner.processes[0].finished)

    def test_helper_readiness_failure_is_registered_before_unified_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            runner.env = dict(os.environ)
            popen = RUNNER.subprocess.Popen

            def launch(_argv, **kwargs):
                return popen([sys.executable, "-B", "-c", "import time; time.sleep(30)"], **kwargs)

            with mock.patch.object(RUNNER.subprocess, "Popen", side_effect=launch), \
                    mock.patch.object(RUNNER.HelperProcess, "_receive",
                                      side_effect=RUNNER.HarnessError("readiness failed")), \
                    self.assertRaises(RUNNER.HarnessError):
                runner.start_helpers(Path(directory), Path(directory))
            self.assertIn("a", runner.helpers)
            result = runner.cleanup()
            self.assertEqual(result["status"], "clean")
            self.assertTrue(runner.helpers["a"].finished)

    def test_failed_helper_call_preserves_operation_and_errno(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            helper = mock.Mock()
            helper.name = "a"
            helper.pid = 123
            helper.starttime = 456
            helper.mount = "/test/mount"
            response = {"errno": 5, "errno_name": "EIO", "error": "input/output error"}
            helper.call.side_effect = RUNNER.HelperFailure("a", "fstat", response)
            with self.assertRaises(RUNNER.HelperFailure):
                runner.call_helper(helper, "fstat", handle="fh-1")
            self.assertEqual(runner.operations[-1]["error"]["errno"], 5)
            self.assertEqual(runner.operations[-1]["arguments"], {"handle": "fh-1"})


class FakeTopologyTests(TempOnlyTestCase):
    def make_runner(self, root):
        args = types.SimpleNamespace(binary="/bin/true", work_root=str(root))
        report = {"commands": [], "operations": [], "checks": [], "failures": [],
                  "owned_processes": [], "mounts": [], "helpers": [], "topology": {}}
        runner = RUNNER.ConsistencyRunner(args, report)
        runner.root = Path(root)
        runner.env = dict(os.environ)
        return runner

    def test_build_uses_clean_detached_source_snapshot_and_records_exact_argv(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            runner.source_root = Path(directory) / "original-source"
            source = {"root": str(runner.source_root), "head": "a" * 40, "tree": "b" * 40,
                      "porcelain": [], "clean": True}
            snapshot = dict(source, root=str(Path(directory) / "source-snapshot"))
            command_result = types.SimpleNamespace(returncode=0, stdout="", stderr="")
            with mock.patch.object(RUNNER.shutil, "which", return_value="/fake/git"), \
                    mock.patch.object(runner, "go_executable", return_value="/fake/go"), \
                    mock.patch.object(runner, "run_command", return_value=command_result) as command, \
                    mock.patch.object(RUNNER, "collect_source_state",
                                      side_effect=[snapshot, source, snapshot]), \
                    mock.patch.object(runner, "inspect_binary_provenance",
                                      return_value={"verified": True}):
                result = runner.build_in_owned_root(source)
            self.assertTrue(result["verified"])
            clone = command.call_args_list[0].args[0]
            self.assertEqual(clone[:3], ["/fake/git", "-c", "core.hooksPath=/dev/null"])
            self.assertIn("core.fsmonitor=false", clone)
            self.assertEqual(clone[-6:-3], ["clone", "--shared", "--no-checkout"])
            checkout = command.call_args_list[1].args[0]
            self.assertEqual(checkout[-3:], ["checkout", "--detach", source["head"]])
            build = command.call_args_list[2]
            self.assertEqual(build.kwargs["cwd"], Path(directory) / "source-snapshot")
            self.assertEqual(build.args[0][:4],
                             ["/fake/go", "build", "-mod=readonly", "-trimpath"])

    def test_cluster_construction_uses_three_distinct_voters_and_data_nodes(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            calls = []

            def fake_start(name, argv, role):
                calls.append((name, [str(value) for value in argv], role))
                process = mock.Mock()
                process.name = name
                process.pid = 100 + len(calls)
                process.poll.return_value = None
                return process

            def fake_init(argv, timeout=120, capture=True):
                self.assertFalse(capture)
                values = [str(value) for value in argv]
                credentials = Path(values[values.index("--directory") + 1])
                credentials.mkdir()
                members = [{"id": f"meta-{index}", "weight": 1,
                            "priority": 120 - index * 20} for index in range(1, 4)]
                (credentials / "meta-1.json").write_text(json.dumps({"consensus": {"members": members}}))
                (credentials / "auth.json").write_text(json.dumps({"consensus": {"members": [{"id": "auth-a"}]}}))
                (credentials / "client-2.json").write_text("{}")
                calls.append(("init", values, "init"))

            services = ([{"kind": "meta"}] * 3 + [{"kind": "data"}] * 3 + [{"kind": "auth"}])
            readiness = {"leader_index": 0, "term": 1, "leader_id": "meta-1", "meta": []}
            with mock.patch.object(runner, "start", side_effect=fake_start), \
                    mock.patch.object(runner, "run_command", side_effect=fake_init), \
                    mock.patch.object(runner, "discover", return_value={"services": services}), \
                    mock.patch.object(runner, "leader_readiness", return_value=readiness), \
                    mock.patch.object(RUNNER, "http_ok", return_value=True):
                runner.start_cluster()
            self.assertEqual(sum(name.startswith("meta-") for name, _, _ in calls), 3)
            self.assertEqual(sum(name.startswith("data-") for name, _, _ in calls), 3)
            init = next(argv for name, argv, _ in calls if name == "init")
            self.assertEqual(init, [
                str(Path("/bin/true").resolve()), "server", "init", "--directory",
                str(Path(directory) / "credentials"),
                "--data-nodes", "3", "--compute-nodes", "0", "--namespace-keys", "2",
                "--meta-server", runner.gateway, "--meta-raft-members", ",".join(
                    f"meta-{index}@{runner.gateway}/v1/services/meta/meta-{index}@1@{120-index*20}"
                    for index in range(1, 4)
                ),
            ])
            self.assertEqual(runner.report["topology"]["meta_weights_actual"],
                             {"meta-1": 1, "meta-2": 1, "meta-3": 1})
            self.assertEqual(len(set(runner.meta_ports + runner.data_ports)), 6)
            for name, argv, _ in calls:
                if name.startswith("meta-"):
                    self.assertIn("--authority-directory", argv)
                    self.assertIn("--external-auth", argv)
                if name.startswith("data-"):
                    self.assertIn("--directory", argv)

    def test_mount_builder_requires_real_fuse_type_and_strict_arguments(self):
        with tempfile.TemporaryDirectory() as directory:
            runner = self.make_runner(directory)
            runner.gateway = "http://127.0.0.1:12345"
            point = Path(directory) / "mount-a"
            entry = {"mount_id": 123, "mountpoint": str(point), "fstype": "fuse.compactfs",
                     "source": "compactfs", "major_minor": "0:12", "root": "/"}

            def fake_start(name, argv, role, mount_item=None):
                process = mock.Mock()
                process.name = name
                process.pid, process.starttime, process.pgid = 55, 66, 55
                process.actual_argv = ["/bin/true"] + [str(item) for item in argv]
                if mount_item is not None:
                    mount_item["process"] = process
                return process

            with mock.patch.object(runner, "start", side_effect=fake_start), \
                    mock.patch.object(RUNNER, "exact_mount", side_effect=[None, entry]), \
                    mock.patch.object(RUNNER, "proc_argv", side_effect=lambda pid:
                                      runner.mounts[0]["process"].actual_argv), \
                    mock.patch.object(RUNNER, "wait_until", return_value=True):
                runner.start_mount("mount-a", point, Path(directory) / "client.json", "direct")
            recorded = runner.report["mounts"][0]
            self.assertTrue(RUNNER.strict_mount_tokens(recorded["argv"]))
            self.assertEqual(recorded["mountinfo"]["fstype"], "fuse.compactfs")
            self.assertEqual(recorded["pid"], 55)


if __name__ == "__main__":
    unittest.main()
