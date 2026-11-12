#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Small mock tests; no mount, unmount, loop, block device or core I/O."""

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock


SPEC = importlib.util.spec_from_file_location("mount_adapter", Path(__file__).with_name("xfstests-mount-adapter.py"))
ADAPTER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ADAPTER)


class AdapterTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.volume = self.root / "volume"
        self.volume.mkdir()
        self.target = self.root / "target"
        self.target.mkdir()
        self.registry = self.root / "registry"
        self.registry.mkdir()
        self.helper = self.root / "helper"
        self.helper.write_bytes(b"#!/bin/sh\nexit 1\n")
        self.helper.chmod(0o700)
        self.entry = {"source": "owned-1", "volume": str(self.volume), "mountpoint": str(self.target),
                      "engine": "bbolt", "exclusive_metadata_cache": False, "mount_helper": str(self.helper),
                      "helper_sha256": hashlib.sha256(self.helper.read_bytes()).hexdigest()}
        self.marker = {"kind": ADAPTER.VOLUME_KIND, "root": str(self.volume), "source": "owned-1",
                       "engine": "bbolt", "mountpoint": str(self.target), "exclusive_metadata_cache": False}
        self.write(self.volume / "volume.json", self.marker)
        self.write(self.registry / "owned-1.json", self.entry)
        self.config = self.root / "adapter.json"
        self.write(self.config, {"kind": ADAPTER.CONFIG_KIND, "mount_namespace": "mnt:[owned]", "registry_dir": str(self.registry)})
        self.environment = mock.patch.dict(os.environ, {ADAPTER.CONFIG_ENV: str(self.config)})
        self.environment.start()
        self.addCleanup(self.environment.stop)
        self.namespace = mock.patch.object(ADAPTER, "namespace", return_value="mnt:[owned]")
        self.namespace.start()
        self.addCleanup(self.namespace.stop)

    @staticmethod
    def write(path, value):
        path.write_text(json.dumps(value), encoding="utf-8")

    def test_argument_options_are_preserved(self):
        source, target, options = ADAPTER.parse_args(["owned-1", str(self.target), "-n", "-v", "-o", "ro,nodev", "-onoexec", "--options=unknown=value"])
        self.assertEqual((source, target, options), ("owned-1", str(self.target), "ro,nodev,noexec,unknown=value"))
        for args in (["owned-1", str(self.target), "-f"], ["owned-1", str(self.target), "-s"],
                     ["owned-1", str(self.target), "-t", "xfs"], ["../escape", str(self.target)], ["owned-1"]):
            with self.subTest(args=args), self.assertRaises(ADAPTER.HarnessError):
                ADAPTER.parse_args(args)

    def test_registry_namespace_marker_and_binary_are_required(self):
        self.assertEqual(ADAPTER.load_entry("owned-1", str(self.target)), self.entry)
        with mock.patch.object(ADAPTER, "namespace", return_value="mnt:[host]"):
            with self.assertRaisesRegex(ADAPTER.HarnessError, "namespace"):
                ADAPTER.load_entry("owned-1", str(self.target))
        with self.assertRaisesRegex(ADAPTER.HarnessError, "mountpoint"):
            ADAPTER.load_entry("owned-1", str(self.root))
        self.helper.write_bytes(b"changed executable")
        with self.assertRaisesRegex(ADAPTER.HarnessError, "SHA256"):
            ADAPTER.load_entry("owned-1", str(self.target))
        self.entry["helper_sha256"] = hashlib.sha256(self.helper.read_bytes()).hexdigest()
        self.write(self.registry / "owned-1.json", self.entry)
        self.marker["source"] = "different"
        self.write(self.volume / "volume.json", self.marker)
        with self.assertRaisesRegex(ADAPTER.HarnessError, "marker"):
            ADAPTER.load_entry("owned-1", str(self.target))

    def fake_process(self, argv, **kwargs):
        self.assertNotIn("start_new_session", kwargs)
        self.assertNotIn("preexec_fn", kwargs)
        self.launched.append(argv)
        report = Path(argv[argv.index("--report-dir") + 1])
        report.mkdir()
        self.write(report / "ready.json", {"pid": 777, "process_start_ticks": 123, "process_group": 88,
                  "mount_namespace": "mnt:[owned]", "source": "owned-1", "mountpoint": str(self.target),
                  "binary_sha256": self.entry["helper_sha256"], "exclusive_metadata_cache": self.entry["exclusive_metadata_cache"]})
        process = mock.Mock(pid=777)
        process.poll.return_value = None
        return process

    def test_new_generations_keep_evidence_and_inherit_group(self):
        mounted = {"source": "owned-1", "target": str(self.target), "fstype": "fuse", "options": "ro,nodev"}
        self.launched = []
        with mock.patch.object(ADAPTER, "mount_at", side_effect=[None, mounted, None, mounted]), \
             mock.patch.object(ADAPTER, "process_identity", return_value={"pid": 777, "process_start_ticks": 123, "process_group": 88}), \
             mock.patch.object(ADAPTER.subprocess, "Popen", side_effect=self.fake_process):
            ADAPTER.mount_entry(self.entry, "ro,unknown=value")
            first_path = next((self.volume / "mounts").glob("*.adapter.json"))
            first = first_path.read_bytes()
            ADAPTER.mount_entry(self.entry, "rw,dev")
        self.assertEqual(first_path.read_bytes(), first)
        records = [json.loads(path.read_text()) for path in (self.volume / "mounts").glob("*.adapter.json")]
        self.assertEqual(len(records), 2)
        self.assertTrue(all(record["completed"] for record in records))
        self.assertEqual(self.launched[0][self.launched[0].index("--mount-options") + 1], "ro,unknown=value")
        self.assertNotEqual(records[0]["report_dir"], records[1]["report_dir"])
        self.assertTrue(all("--exclusive-metadata-cache" not in argv for argv in self.launched))

    def test_exclusive_cache_policy_survives_every_remount(self):
        self.entry["engine"], self.marker["engine"] = "native", "native"
        self.entry["exclusive_metadata_cache"] = self.marker["exclusive_metadata_cache"] = True
        self.write(self.volume / "volume.json", self.marker)
        self.write(self.registry / "owned-1.json", self.entry)
        entry = ADAPTER.load_entry("owned-1", str(self.target))
        mounted = {"source": "owned-1", "target": str(self.target), "fstype": "fuse", "options": "rw,nodev"}
        self.launched = []
        with mock.patch.object(ADAPTER, "mount_at", side_effect=[None, mounted, None, mounted]), \
             mock.patch.object(ADAPTER, "process_identity", return_value={"pid": 777, "process_start_ticks": 123, "process_group": 88}), \
             mock.patch.object(ADAPTER.subprocess, "Popen", side_effect=self.fake_process):
            ADAPTER.mount_entry(entry, "rw,nodev")
            ADAPTER.mount_entry(entry, "ro,nodev")
        self.assertTrue(all(argv.count("--exclusive-metadata-cache") == 1 for argv in self.launched))
        records = [json.loads(path.read_text()) for path in (self.volume / "mounts").glob("*.adapter.json")]
        self.assertEqual(len(records), 2)
        self.assertTrue(all(record["completed"] and record["exclusive_metadata_cache"] for record in records))

    def test_registry_rejects_changed_or_malformed_cache_policy(self):
        for value in (None, "true", 1, 0):
            self.entry["exclusive_metadata_cache"] = value
            self.write(self.registry / "owned-1.json", self.entry)
            with self.subTest(value=value), self.assertRaisesRegex(ADAPTER.HarnessError, "boolean"):
                ADAPTER.load_entry("owned-1", str(self.target))
        self.entry["exclusive_metadata_cache"] = True
        self.write(self.registry / "owned-1.json", self.entry)
        with self.assertRaisesRegex(ADAPTER.HarnessError, "marker"):
            ADAPTER.load_entry("owned-1", str(self.target))

    def test_helper_cannot_silently_drop_cache_policy(self):
        self.entry["exclusive_metadata_cache"] = True
        self.launched = []
        def wrong_policy(argv, **kwargs):
            process = self.fake_process(argv, **kwargs)
            ready_path = Path(argv[argv.index("--report-dir") + 1]) / "ready.json"
            ready = json.loads(ready_path.read_text())
            ready["exclusive_metadata_cache"] = False
            self.write(ready_path, ready)
            return process
        with mock.patch.object(ADAPTER, "mount_at", return_value=None), \
             mock.patch.object(ADAPTER, "process_identity", return_value={"pid": 777, "process_start_ticks": 123, "process_group": 88}), \
             mock.patch.object(ADAPTER.subprocess, "Popen", side_effect=wrong_policy), \
             mock.patch.object(ADAPTER, "cleanup_failed") as cleanup:
            with self.assertRaisesRegex(ADAPTER.HarnessError, "metadata cache policy"):
                ADAPTER.mount_entry(self.entry, "rw,nodev")
            cleanup.assert_called_once()

    def test_existing_mount_and_wrong_actual_type_fail(self):
        mounted = {"source": "owned-1", "target": str(self.target), "fstype": "xfs", "options": "rw"}
        with mock.patch.object(ADAPTER, "mount_at", return_value=mounted):
            with self.assertRaisesRegex(ADAPTER.HarnessError, "already mounted"):
                ADAPTER.mount_entry(self.entry, "")
        self.launched = []
        with mock.patch.object(ADAPTER, "mount_at", side_effect=[None, mounted]), \
             mock.patch.object(ADAPTER, "process_identity", return_value={"pid": 777, "process_start_ticks": 123, "process_group": 88}), \
             mock.patch.object(ADAPTER.subprocess, "Popen", side_effect=self.fake_process), \
             mock.patch.object(ADAPTER, "cleanup_failed") as cleanup:
            with self.assertRaisesRegex(ADAPTER.HarnessError, "actual source, type or target"):
                ADAPTER.mount_entry(self.entry, "")
            cleanup.assert_called_once()
        record = json.loads(next((self.volume / "mounts").glob("*.adapter.json")).read_text())
        self.assertFalse(record["completed"])
        self.assertIn("error", record)

    def test_mountinfo_unescapes_exact_target(self):
        data = "25 1 0:20 / /owned\\040target rw,nosuid - fuse owned-1 rw\n"
        with mock.patch("builtins.open", mock.mock_open(read_data=data)):
            self.assertEqual(ADAPTER.mount_at("/owned target"), {"source": "owned-1", "target": "/owned target", "fstype": "fuse", "options": "rw,nosuid"})
            self.assertIsNone(ADAPTER.mount_at("/other"))


if __name__ == "__main__":
    unittest.main()
