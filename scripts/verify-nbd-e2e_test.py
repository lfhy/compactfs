#!/usr/bin/env python3
"""Filesystem-local tests for the real NBD end-to-end runner.

These tests never load the nbd module, open /dev/nbdN, run mkfs/mount, or touch
the active benchmark. They cover canonical device selection, deterministic
payload generation, atomic report publication, mount parsing and final stats.
"""

import importlib.util
import json
import pathlib
import shutil
import tempfile
import types
import unittest
from unittest import mock

MODULE_PATH = pathlib.Path(__file__).with_name("verify-nbd-e2e.py")
SPEC = importlib.util.spec_from_file_location("verify_nbd_e2e", MODULE_PATH)
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


class DeviceNameTest(unittest.TestCase):
    def test_accepts_only_canonical_nbd_names(self):
        self.assertEqual(RUNNER.parse_nbd_device("/dev/nbd0"), 0)
        self.assertEqual(RUNNER.parse_nbd_device("/dev/nbd15"), 15)
        for value in ("/dev/nbd", "/dev/nbd-1", "/dev/nbd1x", "/tmp/nbd0", "/dev/loop0"):
            with self.assertRaises(ValueError, msg=value):
                RUNNER.parse_nbd_device(value)

    def test_sysfs_device_is_derived_from_the_exact_basename(self):
        self.assertEqual(RUNNER.sysfs_device("/dev/nbd7"), pathlib.Path("/sys/class/block/nbd7"))
        with self.assertRaises(ValueError):
            RUNNER.sysfs_device("/dev/nbd7/child")


class LayoutTest(unittest.TestCase):
    def test_new_run_root_has_owned_token_and_identity(self):
        with tempfile.TemporaryDirectory() as temporary:
            parent = pathlib.Path(temporary)
            with mock.patch.object(RUNNER, "ALLOWED_ROOT", parent):
                token, root, identity = RUNNER.create_run_root(types.SimpleNamespace())
            self.assertRegex(token, RUNNER.TOKEN_RE)
            self.assertEqual(root.parent, parent)
            self.assertEqual(root.name, "cpfs-nbd-realdevice-" + token)
            self.assertTrue(root.is_dir())
            self.assertEqual(identity["device"], root.stat().st_dev)
            self.assertEqual(identity["inode"], root.stat().st_ino)

    def test_refuses_to_remove_a_foreign_directory(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = pathlib.Path(temporary) / "foreign"
            path.mkdir()
            with self.assertRaisesRegex(RUNNER.OwnershipError, "owned token"):
                RUNNER.safe_remove_tree(path, "a" * 32)
            self.assertTrue(path.is_dir())


class AtomicPublicationTest(unittest.TestCase):
    def test_report_is_complete_and_never_replaced(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = pathlib.Path(temporary) / "report.json"
            RUNNER.write_new_atomic(path, "first\n")
            self.assertEqual(path.read_text(), "first\n")
            with self.assertRaises(FileExistsError):
                RUNNER.write_new_atomic(path, "second\n")
            self.assertEqual(path.read_text(), "first\n")
            self.assertEqual(list(path.parent.iterdir()), [path])


class OwnershipTest(unittest.TestCase):
    def test_remove_tree_refuses_outside_allowed_parent(self):
        with tempfile.TemporaryDirectory() as temporary:
            allowed = pathlib.Path(temporary) / "allowed"
            allowed.mkdir()
            token = "a" * 32
            outside = pathlib.Path(temporary) / ("cpfs-nbd-realdevice-" + token)
            outside.mkdir()
            with mock.patch.object(RUNNER, "ALLOWED_ROOT", allowed):
                with self.assertRaisesRegex(RUNNER.OwnershipError, "outside"):
                    RUNNER.safe_remove_tree(outside, token)
            self.assertTrue(outside.is_dir())

    def test_remove_tree_refuses_live_mount(self):
        with tempfile.TemporaryDirectory() as temporary:
            parent = pathlib.Path(temporary)
            token = "b" * 32
            root = parent / ("cpfs-nbd-realdevice-" + token)
            mounted = root / "mnt"
            mounted.mkdir(parents=True)
            mount = {"target": str(mounted), "source": "/dev/nbd3", "fstype": "ext4"}
            with mock.patch.object(RUNNER, "ALLOWED_ROOT", parent), \
                    mock.patch.object(RUNNER, "mount_records", return_value=[mount]):
                with self.assertRaisesRegex(RUNNER.OwnershipError, "live mount"):
                    RUNNER.safe_remove_tree(root, token)
            self.assertTrue(mounted.is_dir())

    def test_server_identity_requires_exact_start_pgid_and_argv(self):
        record = {
            "pid": 1234,
            "start_ticks": 77,
            "pgid": 1234,
            "expected_argv": ["/owned/compactfs", "blk", "serve"],
        }
        current = {"pid": 1234, "start_ticks": 77, "pgid": 1234}
        with mock.patch.object(RUNNER, "process_info", return_value=current), \
                mock.patch.object(RUNNER, "process_argv", return_value=record["expected_argv"]):
            self.assertEqual(RUNNER.require_server_identity(record, "test"), current)
        for changed in (
            ({**current, "start_ticks": 78}, record["expected_argv"]),
            ({**current, "pgid": 9}, record["expected_argv"]),
            (current, ["/other/binary", "blk", "serve"]),
            (current, None),
        ):
            with mock.patch.object(RUNNER, "process_info", return_value=changed[0]), \
                    mock.patch.object(RUNNER, "process_argv", return_value=changed[1]):
                with self.assertRaises(RUNNER.OwnershipError):
                    RUNNER.require_server_identity(record, "test")

    def test_stop_server_never_signals_changed_argv(self):
        class Process:
            pid = 4321
            returncode = None
        record = {
            "process": Process(),
            "pid": 4321,
            "start_ticks": 55,
            "pgid": 4321,
            "expected_argv": ["/owned/compactfs", "blk", "serve"],
        }
        with mock.patch.object(RUNNER, "process_info", return_value={
                "pid": 4321, "start_ticks": 55, "pgid": 4321}), \
                mock.patch.object(RUNNER, "process_argv", return_value=["/other"]), \
                mock.patch.object(RUNNER.os, "killpg") as killpg:
            with self.assertRaisesRegex(RUNNER.OwnershipError, "argv changed"):
                RUNNER.stop_server(record, "/dev/nbd0")
        killpg.assert_not_called()


class CleanBuildTest(unittest.TestCase):
    def test_process_visible_argv_omits_explicit_empty_arguments(self):
        self.assertEqual(RUNNER.process_visible_argv(["bin", "--cache", "", "--read-only"]),
                         ["bin", "--cache", "--read-only"])

    def test_server_leader_waits_for_child_exec(self):
        class Process:
            pid = 9876
            returncode = None

            def poll(self):
                return None

        expected = ["/owned/compactfs", "blk", "serve"]
        observations = iter([None, [], {"pid": 9876, "pgid": 9876}, expected])

        def fake_info(_pid):
            return next(observations)

        def fake_argv(_pid):
            return next(observations)

        with mock.patch.object(RUNNER, "process_info", side_effect=fake_info), \
                mock.patch.object(RUNNER, "process_argv", side_effect=fake_argv), \
                mock.patch.object(RUNNER.time, "sleep"):
            info, argv = RUNNER.wait_server_leader(Process(), expected)
        self.assertEqual(info["pgid"], 9876)
        self.assertEqual(argv, expected)

    def test_remove_checkout_refuses_foreign_or_symlinked_paths(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = pathlib.Path(temporary)
            root = base / "owned"
            root.mkdir()
            outside = base / "outside"
            outside.mkdir()
            with self.assertRaisesRegex(RUNNER.OwnershipError, "outside"):
                RUNNER.remove_clean_checkout(root, outside)
            self.assertTrue(outside.is_dir())
            link = root / "src"
            link.symlink_to(outside, target_is_directory=True)
            with self.assertRaisesRegex(RUNNER.OwnershipError, "symlinked"):
                RUNNER.remove_clean_checkout(root, link)
            self.assertTrue(outside.is_dir())

    def test_failed_build_removes_only_the_new_clone(self):
        with tempfile.TemporaryDirectory() as temporary:
            repo = pathlib.Path(temporary) / "repo"
            root = pathlib.Path(temporary) / "run"
            evidence = root / "evidence"
            repo.mkdir()
            evidence.mkdir(parents=True)
            report = {"source": {}, "evidence": str(evidence)}
            calls = []

            def fake_run(argv, **kwargs):
                values = [str(value) for value in argv]
                calls.append(values)
                if values[:2] == ["git", "clone"]:
                    pathlib.Path(values[5]).mkdir()
                    return {"stdout": "", "stderr": "", "exit_code": 0}
                if values[:2] == ["git", "checkout"]:
                    return {"stdout": "", "stderr": "", "exit_code": 0}
                if values[:2] == ["git", "rev-parse"]:
                    return {"stdout": "a" * 40 + "\n", "stderr": "", "exit_code": 0}
                if values[:3] == ["git", "status", "--porcelain"]:
                    return {"stdout": "", "stderr": "", "exit_code": 0}
                if values[:2] == ["go", "version"]:
                    return {"stdout": "go version go-test\n", "stderr": "", "exit_code": 0}
                if values[:2] == ["go", "build"]:
                    raise RUNNER.HarnessError("synthetic build failure")
                raise AssertionError("unexpected command: " + repr(values))

            with mock.patch.object(RUNNER, "run", side_effect=fake_run):
                with self.assertRaisesRegex(RUNNER.HarnessError, "synthetic build failure"):
                    RUNNER.build_clean_worktree(repo, root, "a" * 40, report)
            self.assertFalse((root / "src").exists())
            cleanup = report["build_worktree_error_cleanup"]
            self.assertTrue(cleanup["removed"])
            self.assertIn("synthetic build failure", cleanup["error"])
            self.assertTrue(any(call[:2] == ["git", "clone"] for call in calls))
            self.assertTrue(any(call[:2] == ["git", "checkout"] for call in calls))


class PayloadTest(unittest.TestCase):
    def test_pattern_is_deterministic_and_seed_sensitive(self):
        first = RUNNER.pattern_block("seed-a", 2, 64 << 10)
        again = RUNNER.pattern_block("seed-a", 2, 64 << 10)
        other = RUNNER.pattern_block("seed-b", 2, 64 << 10)
        self.assertEqual(first, again)
        self.assertEqual(len(first), 64 << 10)
        self.assertNotEqual(first, other)

    def test_worker_file_hash_and_verifier(self):
        with tempfile.TemporaryDirectory() as temporary:
            mountpoint = pathlib.Path(temporary)
            result_path = mountpoint / "result.json"
            target = mountpoint / "data-0.bin"
            RUNNER.run_write_worker(target, 2 << 20, "seed", result_path)
            record = json.loads(result_path.read_text())
            self.assertEqual(record["size"], 2 << 20)
            self.assertEqual(record["sha256"], RUNNER.sha256_file(target))
            report = {}
            RUNNER.verify_files(mountpoint, [record], "verified", report)
            self.assertEqual(report["verified"][0]["sha256"], record["sha256"])

    def test_worker_rejects_non_mib_sizes(self):
        with tempfile.TemporaryDirectory() as temporary:
            with self.assertRaises(ValueError):
                RUNNER.write_pattern_file(pathlib.Path(temporary) / "bad", 1024, "seed")


class MountAndStatsTest(unittest.TestCase):
    def test_first_stats_allow_zero_active_connections_after_disconnect(self):
        stats = {"connections": 0, "requests": 286, "write_bytes": 67_524_608,
                 "flushes": 13, "trims": 28, "errors": 0}
        RUNNER.require_first_stats(stats, 64 << 20)
        with self.assertRaisesRegex(RUNNER.HarnessError, "flush/trim/write"):
            RUNNER.require_first_stats({**stats, "trims": 0}, 64 << 20)

    def test_mountinfo_parser_unescapes_and_filters_exact_target(self):
        text = (
            "36 1 8:1 / /tmp/owned rw,noatime - ext4 /dev/nbd3 rw\n"
            "37 1 8:2 / /tmp/other rw - xfs /dev/nvme0n1 rw\n"
        )
        records = RUNNER.mount_records("/tmp/owned", text=text)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["source"], "/dev/nbd3")
        self.assertEqual(records[0]["fstype"], "ext4")

    def test_final_server_stats_are_parsed_from_the_last_record(self):
        with tempfile.TemporaryDirectory() as temporary:
            log = pathlib.Path(temporary) / "server.log"
            log.write_text(
                "startup\ncompactfs blk stopped {\"errors\": 0, \"flushes\": 2}\n"
                "compactfs blk stopped {\"errors\": 0, \"flushes\": 9, \"trims\": 1}\n"
            )
            self.assertEqual(RUNNER.parse_server_stats(log)["flushes"], 9)

    def test_missing_final_stats_fail_closed(self):
        with tempfile.TemporaryDirectory() as temporary:
            log = pathlib.Path(temporary) / "server.log"
            log.write_text("startup only\n")
            with self.assertRaisesRegex(RUNNER.HarnessError, "no final stats"):
                RUNNER.parse_server_stats(log)


if __name__ == "__main__":
    unittest.main()
