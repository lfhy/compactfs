#!/usr/bin/env python3
"""Runner unit/integration checks: fake checkouts and owned dummy processes only."""
import contextlib
import importlib.util
import io
import json
import os
import pathlib
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

SPEC = importlib.util.spec_from_file_location("xfstests_runner", pathlib.Path(__file__).with_name("verify-xfstests.py"))
R = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(R)


class RunnerTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="cpfs-runner-unit-")
        self.addCleanup(self.temporary.cleanup)
        self.root = pathlib.Path(self.temporary.name)
        self.root.chmod(0o755)
        self.checkout = self.root / "upstream"
        self.checkout.mkdir()
        (self.checkout / "tests").mkdir()
        self.script("generic/002")
        self.script("generic/035")

    def script(self, name):
        path = self.checkout / "tests" / name
        path.parent.mkdir(exist_ok=True)
        path.write_text("#!/bin/sh\nexit 0\n")
        path.chmod(0o755)
        return path

    def test_enumeration_and_read_only_list(self):
        self.script("generic/1000")
        self.script("other/123")
        nonexec = self.script("generic/900")
        nonexec.chmod(0o644)
        (nonexec.parent / "901").symlink_to(nonexec)
        (nonexec.parent / "902.out").write_text("ignored")
        expected = ["generic/002", "generic/035", "generic/1000"]
        self.assertEqual(R.discover(self.checkout, ["generic"]), expected)
        with mock.patch.object(R.subprocess, "Popen", side_effect=AssertionError("must not execute")), \
             mock.patch.object(R.subprocess, "check_output", side_effect=AssertionError("must not execute")), \
             contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertEqual(R.main(["--xfstests", str(self.checkout), "--all", "--list"]), 0)
        self.assertEqual(json.loads(output.getvalue())["tests"], expected)
        for suites in (["shared"], ["../generic"], ["generic", "generic"]):
            with self.assertRaises(ValueError):
                R.discover(self.checkout, suites)
        for test in ("generic/../002", "generic/901", "generic/900", "/generic/002"):
            with self.assertRaises(ValueError):
                R.script_path(self.checkout, test)

    def test_mount_ownership_and_unescape(self):
        text = "42 1 0:9 / /tmp/owned\\040mount rw,nosuid,nodev - fuse cpfs-owned rw\n"
        records = R.mount_records(pathlib.Path("/tmp/owned mount"), text)
        self.assertEqual(records[0]["source"], "cpfs-owned")
        with mock.patch.object(R, "mount_records", return_value=records), \
             mock.patch.object(R.ctypes, "CDLL") as libc:
            with self.assertRaises(RuntimeError):
                R.detach_owned(pathlib.Path("/tmp/owned mount"), "wrong-source")
            libc.assert_not_called()
        with mock.patch.object(R, "mount_records", side_effect=[records, []]), \
             mock.patch.object(R.ctypes, "CDLL") as libc:
            libc.return_value.umount2.return_value = 0
            self.assertTrue(R.detach_owned(pathlib.Path("/tmp/owned mount"), "cpfs-owned"))
            libc.return_value.umount2.assert_called_once()

    def test_xunit_statuses_and_invalid_results(self):
        directory = self.root / "result"
        directory.mkdir()
        for inner, status in (("", "PASS"), ('<failure message="mismatch"/>', "FAIL"), ('<skipped message="no scratch"/>', "NOTRUN")):
            (directory / "result.xml").write_text('<testsuite><testcase name="generic/002">' + inner + '</testcase></testsuite>')
            self.assertEqual(R.result_xml(directory, "generic/002", 0)["status"], status)
        for xml in ('<testsuite/>', '<testsuite><testcase name="wrong"/></testsuite>', '<testsuite><testcase name="generic/002"><error/></testcase></testsuite>'):
            (directory / "result.xml").write_text(xml)
            with self.assertRaises(RuntimeError):
                R.result_xml(directory, "generic/002", 0)
        (directory / "result.xml").write_text('<testsuite><testcase name="generic/002"/></testsuite>')
        with self.assertRaises(RuntimeError):
            R.result_xml(directory, "generic/002", 1)

    def test_stop_group_after_leader_exit(self):
        code = "import subprocess,sys; subprocess.Popen([sys.executable,'-c','import signal,time; signal.signal(signal.SIGTERM,signal.SIG_IGN); time.sleep(60)']); print('spawned',flush=True)"
        process = subprocess.Popen([sys.executable, "-c", code], start_new_session=True, stdout=subprocess.PIPE, text=True)
        self.addCleanup(lambda: R.stop_check(process, grace=.1))
        self.assertEqual(process.stdout.readline().strip(), "spawned")
        process.wait(timeout=3)
        self.assertTrue(R.active_group(process.pid))
        self.assertEqual(R.stop_check(process, grace=.1), [])
        process.stdout.close()

    def test_subreaper_cleans_escaped_group_and_excludes_other_child(self):
        # Separate supervisor: no other unittest children can be adopted/killed.
        code = '''import importlib.util,subprocess,sys,time,json,os
s=importlib.util.spec_from_file_location('r',sys.argv[1]); r=importlib.util.module_from_spec(s); s.loader.exec_module(r)
r.enable_subreaper()
other=subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)'],start_new_session=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
parent=subprocess.Popen([sys.executable,'-c',"import subprocess,sys; subprocess.Popen([sys.executable,'-c','import signal,time; signal.signal(signal.SIGTERM,signal.SIG_IGN); time.sleep(60)'],start_new_session=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)"],start_new_session=True)
parent.wait(timeout=3)
time.sleep(.1)
remaining=r.stop_adopted(exclude=(other.pid,))
assert not remaining,remaining
assert other.poll() is None
assert not [p for p in r.processes() if p['ppid']==os.getpid() and p['pid']!=other.pid],list(r.processes())
r.stop_check(other,grace=.1)
print('ok')
'''
        result = subprocess.run([sys.executable, "-B", "-c", code, str(pathlib.Path(R.__file__))], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=8)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(result.stdout.strip(), "ok")

    def test_resume_preserves_attempts_and_blocks_without_notrun(self):
        helper = self.root / "helper"
        helper.write_text("fake")
        blocks = self.root / "blocked.json"
        blocks.write_text(json.dumps({"generic/035": "requires host-global facility"}))
        calls = []
        def fake_case(args, root, test, digest, number, adapter, progress):
            calls.append((test, number))
            record = {"test": test, "attempt": number, "finished": False, "status": "HARNESS_ERROR", "cleanup_safe": True}
            progress(record)
            on_disk = json.loads((root / "report.json").read_text())
            self.assertFalse(on_disk["attempts"][-1]["finished"])
            record.update(finished=True, status="HARNESS_ERROR" if number == 1 else "PASS")
            progress(record)
            return record
        with mock.patch.object(R.subprocess, "check_output", return_value="fake-head\n"), \
             mock.patch.object(R, "enable_subreaper"), mock.patch.object(R, "test_case", side_effect=fake_case), \
             contextlib.redirect_stdout(io.StringIO()) as output:
            first = R.main(["--xfstests", str(self.checkout), "--mount-helper", str(helper), "--root", str(self.root), "--all", "--environment-blocked", str(blocks)])
            run = next(self.root.glob("cpfs-xfstests-*"))
            second = R.main(["--resume", str(run), "--root", str(self.root)])
            third = R.main(["--resume", str(run), "--root", str(self.root)])
        self.assertEqual((first, second, third), (1, 0, 0))
        self.assertEqual(calls, [("generic/002", 1), ("generic/002", 2)])
        report = json.loads((run / "report.json").read_text())
        self.assertEqual(len(report["attempts"]), 2)
        self.assertEqual(report["counts"], {"PASS": 1, "FAIL": 0, "NOTRUN": 0, "HARNESS_ERROR": 0})
        self.assertEqual(report["environment_blocked_count"], 1)
        self.assertEqual(report["selection"]["tests"], ["generic/002", "generic/035"])

    def test_unsafe_cleanup_stops_next_case(self):
        helper = self.root / "helper"
        helper.write_text("fake")
        calls = []
        def fake_case(args, root, test, digest, number, adapter, progress):
            calls.append(test)
            record = {"test": test, "attempt": number, "finished": True, "status": "HARNESS_ERROR", "cleanup_safe": False}
            progress(record)
            return record
        with mock.patch.object(R.subprocess, "check_output", return_value="fake-head\n"), \
             mock.patch.object(R, "enable_subreaper"), mock.patch.object(R, "test_case", side_effect=fake_case), \
             contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(R.main(["--xfstests", str(self.checkout), "--mount-helper", str(helper), "--root", str(self.root), "--all"]), 1)
        self.assertEqual(calls, ["generic/002"])

    def test_unfinished_attempt_refuses_other_namespace(self):
        report = {"attempts": [{"directory": "owned", "mountpoint": "/never-mounted", "isolation": {"mount_namespace": "mnt:[other]"}}]}
        with self.assertRaisesRegex(RuntimeError, "another mount namespace"):
            R.validate_unfinished(report)

    def test_unfinished_attempt_refuses_child_mount_and_unverified_cleanup(self):
        report = {"attempts": [{"directory": "owned", "volume": "/owned/volume", "mountpoint": "/owned/volume/mnt", "isolation": {"mount_namespace": os.readlink("/proc/self/ns/mnt")}}]}
        with mock.patch.object(R, "mounts_under", return_value=["/owned/volume/child"]):
            with self.assertRaisesRegex(RuntimeError, "has a mount"):
                R.validate_unfinished(report)
        with mock.patch.object(R, "mounts_under", return_value=[]):
            with self.assertRaisesRegex(RuntimeError, "no verified final cleanup"):
                R.validate_unfinished(report)

    def test_evidence_is_retained_before_discard_and_child_mount_refuses(self):
        case = self.root / "case"
        volume = case / "volume"
        volume.mkdir(parents=True)
        (volume / "ready.json").write_text('{}')
        (volume / "helper-report.json").write_text('{"completed":true}')
        generation = volume / "mounts" / "mount-one"
        generation.mkdir(parents=True)
        (generation / "helper-report.json").write_text('{"completed":true}')
        (volume / "mounts" / "mount-one.adapter.json").write_text(json.dumps({"completed": True, "report_dir": str(generation)}))
        record = {"cleanup_safe": True}
        R.collect_evidence(volume, case, record, True)
        self.assertEqual(len(record["mount_evidence"]), 4)
        with mock.patch.object(R, "mounts_under", return_value=[str(volume / "child")]):
            with self.assertRaises(RuntimeError):
                R.discard_volume(volume, case, record)
        with mock.patch.object(R, "mounts_under", return_value=[]):
            R.discard_volume(volume, case, record)
        self.assertTrue(record["data_discarded"])
        self.assertFalse(volume.exists())
        self.assertTrue(all(pathlib.Path(f["path"]).is_file() for f in record["mount_evidence"]))

    def test_unsuccessful_remount_still_preserves_evidence_and_reclaims_payload(self):
        case = self.root / "failed-case"
        volume = case / "volume"
        (volume / "mounts").mkdir(parents=True)
        (volume / "helper-report.json").write_text('{"completed":true}')
        (volume / "mounts" / "mount-rejected.adapter.json").write_text('{"completed":false,"error":"unsupported option"}')
        record = {"cleanup_safe": True}
        with self.assertRaisesRegex(RuntimeError, "adapter reported failure"):
            R.collect_evidence(volume, case, record, True)
        self.assertTrue(record["mount_evidence_complete"])
        self.assertTrue(record["mount_evidence"])
        with mock.patch.object(R, "mounts_under", return_value=[]):
            R.discard_volume(volume, case, record)
        self.assertTrue(record["data_discarded"])

    def test_state_guard_fixed_argv_and_failure(self):
        guard = self.root / "guard.py"
        guard.write_text("import pathlib,sys,json\np=pathlib.Path(sys.argv[2]); (p/(sys.argv[1]+'.json')).write_text(json.dumps(sys.argv[1:])); sys.exit(7 if sys.argv[1]=='after' else 0)\n")
        self.assertEqual(R.state_guard(guard, "before", self.root)["exit_code"], 0)
        self.assertEqual(R.state_guard(guard, "after", self.root)["exit_code"], 7)
        self.assertEqual(json.loads((self.root / "after.json").read_text()), ["after", str(self.root)])


if __name__ == "__main__":
    unittest.main()
