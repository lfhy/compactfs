#!/usr/bin/env python3
"""Static tests for the weighted/cross-host Multi-Writer runner.

These tests import the runner but never create listeners, SSH connections,
product processes, mounts or data files outside a temporary directory.
"""

import contextlib
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import unittest


MODULE_PATH = Path(__file__).with_name("verify-weighted-cluster.py")
SPEC = importlib.util.spec_from_file_location("verify_weighted_cluster", MODULE_PATH)
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


class ArgumentTest(unittest.TestCase):
    def parse(self, argv):
        with contextlib.redirect_stderr(io.StringIO()):
            return RUNNER.parse_args(argv)

    def test_crosshost_mode_requires_explicit_topology_and_yes(self):
        with self.assertRaises(SystemExit):
            self.parse(["--crosshost-multiwriter", "--report", "/tmp/report.json"])
        with self.assertRaises(SystemExit):
            self.parse(["--crosshost-multiwriter", "--yes", "--local-only", "--report", "/tmp/report.json"])
        with self.assertRaises(SystemExit):
            self.parse(["--crosshost-multiwriter", "--yes"])
        args = self.parse(["--crosshost-multiwriter", "--yes", "--report", "/tmp/report.json"])
        self.assertTrue(args.crosshost_multiwriter)
        self.assertFalse(args.local_only)

    def test_crosshost_rejects_loopback_address(self):
        with self.assertRaises(SystemExit):
            self.parse(["--crosshost-multiwriter", "--yes", "--local-address", "127.0.0.1",
                        "--report", "/tmp/report.json"])
        with self.assertRaises(SystemExit):
            self.parse(["--crosshost-multiwriter", "--yes", "--local-address", "127.23.4.5",
                        "--report", "/tmp/report.json"])

    def test_default_has_no_acceptance_side_effect(self):
        args = self.parse([])
        self.assertFalse(args.crosshost_multiwriter)
        self.assertFalse(args.yes)
        self.assertEqual(args.local_address, "192.168.68.254")


class AppendCompositionTest(unittest.TestCase):
    def receipts(self, workers=2, records=2, size=64):
        return [
            {"worker": worker, "record": record,
             "offset": (worker * records + record) * size, "bytes": size}
            for worker in range(workers) for record in range(records)
        ]

    def test_receipts_cover_exact_atomic_append_image(self):
        image = RUNNER.compose_append(self.receipts(), 2, 2, 64)
        expected = b"".join([
            RUNNER.append_record(0, 0, 64),
            RUNNER.append_record(0, 1, 64),
            RUNNER.append_record(1, 0, 64),
            RUNNER.append_record(1, 1, 64),
        ])
        self.assertEqual(image, expected)

    def test_duplicate_overlap_and_missing_ranges_are_rejected(self):
        receipts = self.receipts()
        duplicate = [dict(value) for value in receipts]
        duplicate[1]["offset"] = duplicate[0]["offset"]
        with self.assertRaisesRegex(ValueError, "overlapping|duplicate"):
            RUNNER.compose_append(duplicate, 2, 2, 64)
        with self.assertRaisesRegex(ValueError, "complete"):
            RUNNER.compose_append(receipts[:-1], 2, 2, 64)

    def test_short_receipts_are_rejected(self):
        receipts = self.receipts()
        receipts[0]["bytes"] = 63
        with self.assertRaises(ValueError):
            RUNNER.compose_append(receipts, 2, 2, 64)


class ProcessEvidenceTest(unittest.TestCase):
    def test_remote_signal_script_tolerates_an_already_exited_pid(self):
        result = subprocess.run(
            [sys.executable, "-c", RUNNER.REMOTE_SIGNAL_PROCESS,
             "999999999", "/definitely/not/an/executable", str(signal.SIGTERM), "-1"],
            capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_remote_signal_script_checks_identity_and_signals_exact_process(self):
        sleep = shutil.which("sleep")
        if not sleep:
            self.skipTest("sleep executable is unavailable")
        expected = os.path.realpath(sleep)
        process = subprocess.Popen([expected, "30"])
        try:
            stat = Path(f"/proc/{process.pid}/stat").read_text()
            starttime = int(stat[stat.rfind(")") + 2:].split()[19])
            result = subprocess.run(
                [sys.executable, "-c", RUNNER.REMOTE_SIGNAL_PROCESS,
                 str(process.pid), expected, str(signal.SIGTERM), str(starttime)],
                capture_output=True, text=True, timeout=10)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(process.wait(timeout=5), -signal.SIGTERM)
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=5)

    def test_proc_identity_reads_at_file_pid_source(self):
        sleep = shutil.which("sleep")
        if not sleep:
            self.skipTest("sleep executable is unavailable")
        expected = os.path.realpath(sleep)
        process = subprocess.Popen([expected, "30"])
        try:
            with tempfile.TemporaryDirectory() as temporary:
                pidfile = Path(temporary) / "owned.pid"
                pidfile.write_text(str(process.pid))
                result = subprocess.run(
                    [sys.executable, "-c", RUNNER.PROC_IDENTITY,
                     "@file:" + str(pidfile), expected],
                    check=True, capture_output=True, text=True, timeout=10)
                identity = json.loads(result.stdout)
                self.assertEqual(identity["pid"], process.pid)
                self.assertEqual(identity["exe"], expected)
                self.assertTrue(identity["ownership_verified"])
        finally:
            process.terminate()
            process.wait(timeout=5)

    def test_proc_stat_uses_pgrp_and_starttime_fields(self):
        fields = ["S"] + ["0"] * 20
        fields[2] = "4242"
        fields[19] = "987654321"
        value = "123 (name with ) parenthesis) " + " ".join(fields)
        parsed = RUNNER.parse_proc_stat(value)
        self.assertEqual(parsed, {"pid": 123, "pgid": 4242, "starttime": 987654321})

    def test_cap1m_conflict_detection_ignores_self_and_other_profiles(self):
        table = "\n".join([
            "100 python3 scripts/benchmark-multiwriter.py --profile cap1m",
            "101 python3 scripts/benchmark-multiwriter.py --profile evidence",
            "102 python3 scripts/verify-weighted-cluster.py --crosshost-multiwriter --yes",
        ])
        self.assertEqual([entry["pid"] for entry in RUNNER.cap1m_conflicts(table, 102)], [100])

    def test_evidence_hash_and_build_info_are_independent(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "binary"
            path.write_bytes(b"evidence")
            self.assertEqual(RUNNER.sha256_path(path), hashlib.sha256(b"evidence").hexdigest())
        value = "\n".join([
            "main: module",
            "\tpath\tgithub.com/lfhy/compactfs",
            "\tbuild\tCGO_ENABLED=0",
            "\tbuild\tvcs.revision=abc123",
            "\tbuild\tvcs.modified=false",
        ])
        fields = RUNNER.build_info_fields(value)
        self.assertEqual(fields["vcs.revision"], "abc123")
        self.assertEqual(fields["vcs.modified"], "false")
        self.assertEqual(fields["CGO_ENABLED"], "0")


if __name__ == "__main__":
    unittest.main()
