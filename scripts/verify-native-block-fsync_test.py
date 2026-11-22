#!/usr/bin/env python3
"""Static and filesystem-local unit tests for the block-fault runner.

These tests never create a loop device, dm mapping, filesystem or mount. They
cover table construction, unique layout generation, sentinel classification and
cleanup continuation after an interrupted owned block-stack reset.
"""

import importlib.util
import pathlib
import tempfile
import types
import unittest
from unittest import mock

MODULE_PATH = pathlib.Path(__file__).with_name("verify-native-block-fsync.py")
SPEC = importlib.util.spec_from_file_location("native_block_fsync", MODULE_PATH)
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


class FlakeyTableTest(unittest.TestCase):
    def test_modes_are_exact(self):
        self.assertEqual(
            RUNNER.flakey_table("/dev/loop7", 4096, "normal"),
            "0 4096 flakey /dev/loop7 0 86400 0 0",
        )
        self.assertEqual(
            RUNNER.flakey_table("/dev/loop7", 4096, "error-writes"),
            "0 4096 flakey /dev/loop7 0 0 86400 1 error_writes",
        )
        self.assertEqual(
            RUNNER.flakey_table("/dev/loop7", 4096, "drop-writes"),
            "0 4096 flakey /dev/loop7 0 0 86400 1 drop_writes",
        )
        with self.assertRaises(ValueError):
            RUNNER.flakey_table("/dev/loop7", 4096, "unknown")


class LayoutTest(unittest.TestCase):
    def test_names_are_unique_and_topology_is_fixed(self):
        first = types.SimpleNamespace()
        second = types.SimpleNamespace()
        RUNNER.setup_args(first)
        RUNNER.setup_args(second)
        self.assertRegex(first.token, RUNNER.TOKEN_RE)
        self.assertNotEqual(first.token, second.token)
        self.assertEqual(first.run_root.parent, RUNNER.ALLOWED_ROOT)
        self.assertEqual(first.evidence.parent, RUNNER.ALLOWED_ROOT)
        self.assertRegex(first.run_root.name, RUNNER.DM_NAME_RE)
        self.assertEqual(first.backing.parent, first.run_root)
        self.assertEqual(first.mountpoint, first.run_root / "mount")
        self.assertEqual(first.coord, first.run_root / "coord")
        self.assertNotEqual(first.run_root, first.evidence)


class EventPublicationTest(unittest.TestCase):
    def test_event_becomes_visible_with_a_complete_body(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = pathlib.Path(temporary)
            token = "c" * 32
            RUNNER.publish_event(root, token, "armed", token)
            event = root / f"{token}.armed"
            self.assertEqual(event.read_text(), token + "\n")
            self.assertEqual(list(root.iterdir()), [event])

    def test_event_publication_does_not_replace_an_existing_event(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = pathlib.Path(temporary)
            token = "c" * 32
            RUNNER.publish_event(root, token, "armed", "first")
            with self.assertRaises(FileExistsError):
                RUNNER.publish_event(root, token, "armed", "second")
            self.assertEqual((root / f"{token}.armed").read_text(), "first\n")
            self.assertEqual(list(root.iterdir()), [root / f"{token}.armed"])


class DroppedSentinelTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self.temp.name)
        self.token = "a" * 32
        self.args = types.SimpleNamespace(token=self.token, mountpoint=self.root)
        (self.root / f".cpfs-probe-{self.token}").write_text(self.token + "\n")
        self.expected = ("must-not-survive-" + self.token + "\n").encode()
        self.lost = self.root / f"drop-write-{self.token}"

    def tearDown(self):
        self.temp.cleanup()

    def test_absent_payload_is_accepted(self):
        report = {}
        RUNNER.verify_dropped_sentinel(self.args, report)
        self.assertEqual(report["dropped_sentinel_after_remount"]["dropped_payload"], "absent")

    def test_zeroed_or_changed_payload_is_accepted_as_loss(self):
        self.lost.write_bytes(b"\0" * len(self.expected))
        report = {}
        RUNNER.verify_dropped_sentinel(self.args, report)
        observation = report["dropped_sentinel_after_remount"]
        self.assertTrue(observation["dropped_present"])
        self.assertTrue(observation["dropped_payload"]["all_zero"])

    def test_exact_fsynced_payload_fails_the_proof(self):
        self.lost.write_bytes(self.expected)
        report = {}
        with self.assertRaisesRegex(RUNNER.HarnessError, "remained byte-identical"):
            RUNNER.verify_dropped_sentinel(self.args, report)


class StartTestRecordTest(unittest.TestCase):
    def test_start_test_returns_owned_process_record(self):
        class Process:
            pid = 4321

            def poll(self):
                return None

            def wait(self, timeout=None):
                return 0

        with tempfile.TemporaryDirectory() as temporary:
            output = pathlib.Path(temporary) / "inject.log"
            binary = pathlib.Path(temporary) / "fault.test"
            binary.write_bytes(b"test binary")
            with mock.patch.object(RUNNER.subprocess, "Popen", return_value=Process()) as popen, mock.patch.object(
                RUNNER,
                "process_info",
                return_value={"pgid": 4321, "start_ticks": 123},
            ), mock.patch.object(RUNNER, "process_argv", return_value=[str(binary)]):
                record = RUNNER.start_test(binary, {"A": "B"}, output)
        self.assertEqual(record["pid"], 4321)
        self.assertEqual(record["start_ticks"], 123)
        self.assertEqual(record["argv"], [str(binary)])
        self.assertEqual(record["log"], str(output))
        self.assertIs(record["process"], popen.return_value)


class CleanupContinuationTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self.temp.name) / ("cpfs-blockfault-" + "b" * 32)
        self.root.mkdir()
        self.backing = self.root / "backing.img"
        self.backing.write_bytes(b"owned backing")
        self.args = types.SimpleNamespace(
            token="b" * 32,
            run_root=self.root,
            evidence=pathlib.Path(self.temp.name) / "evidence",
            backing=self.backing,
            mountpoint=self.root / "mount",
            dm=None,
            loop="/dev/loop7",
        )
        self.state = {
            "run_created": True,
            "backing_identity": RUNNER.filesystem_identity(self.backing),
            "child": None,
            "dm_created": True,
            "loop": "/dev/loop7",
        }

    def tearDown(self):
        self.temp.cleanup()

    def test_absent_dm_after_interrupted_reset_still_detaches_owned_loop(self):
        report = {}
        with mock.patch.object(RUNNER, "dm_sysfs_optional", return_value=None), mock.patch.object(
            RUNNER, "loops_for_backing", return_value=["/dev/loop7"]
        ), mock.patch.object(RUNNER, "mount_records", return_value=[]), mock.patch.object(
            RUNNER, "verify_loop"
        ), mock.patch.object(
            RUNNER, "verify_loop_detached"
        ), mock.patch.object(
            RUNNER, "safe_rmtree_owned"
        ) as remove_root, mock.patch.object(
            RUNNER, "run", return_value={"stdout": "", "stderr": "", "exit_code": 0}
        ) as run:
            errors = RUNNER.cleanup(self.args, self.state, report)
        self.assertEqual(errors, [])
        self.assertTrue(report["cleanup_safe"])
        self.assertIn(
            ["losetup", "--detach", "/dev/loop7"],
            [call.args[0] for call in run.call_args_list],
        )
        remove_root.assert_called_once()
        self.assertFalse(self.backing.exists())

    def test_loop_lookup_error_preserves_backing_and_run_root(self):
        report = {}
        with mock.patch.object(RUNNER, "dm_sysfs_optional", return_value=None), mock.patch.object(
            RUNNER, "loops_for_backing", side_effect=RUNNER.OwnershipError("ambiguous loop")
        ), mock.patch.object(RUNNER, "mount_records", return_value=[]), mock.patch.object(
            RUNNER, "safe_rmtree_owned"
        ) as remove_root:
            errors = RUNNER.cleanup(self.args, self.state, report)
        self.assertTrue(errors)
        self.assertFalse(report["cleanup_safe"])
        self.assertTrue(self.backing.exists())
        self.assertTrue(self.root.exists())
        remove_root.assert_not_called()


if __name__ == "__main__":
    unittest.main()
