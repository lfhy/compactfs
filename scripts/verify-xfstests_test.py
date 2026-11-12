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
from types import SimpleNamespace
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

    def test_ready_must_match_explicit_metadata_cache_policy(self):
        volume = self.root / "ready-volume"
        volume.mkdir()
        target = volume / "mnt"
        process = mock.Mock()
        mounted = {"source": "owned", "fstype": "fuse", "target": str(target), "options": "rw,nodev"}
        for enabled in (False, True):
            (volume / "ready.json").write_text(json.dumps({"binary_sha256": "digest", "exclusive_metadata_cache": enabled}))
            with mock.patch.object(R, "owned_mount", return_value=mounted):
                self.assertEqual(R.wait_ready(process, volume, target, "owned", "digest", False, enabled), mounted)
                with self.assertRaisesRegex(RuntimeError, "metadata cache policy"):
                    R.wait_ready(process, volume, target, "owned", "digest", False, not enabled)

    def test_explicit_selection_accepts_numeric_scripts_without_execution(self):
        self.script("generic/075")
        self.script("other/1000")
        tests = ["generic/075", "other/1000", "generic/002"]
        with mock.patch.object(R.subprocess, "Popen", side_effect=AssertionError("must not execute")), \
             mock.patch.object(R.subprocess, "check_output", side_effect=AssertionError("must not execute")), \
             contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertEqual(R.main(["--xfstests", str(self.checkout), "--tests", *tests, "--list"]), 0)
        chosen = json.loads(output.getvalue())
        self.assertEqual(chosen["mode"], "explicit")
        self.assertEqual(chosen["tests"], tests)
        self.assertEqual(chosen["suites"], ["generic", "other"])
        for names in (["generic/075", "generic/075"], ["generic/999"], ["generic/../075"]):
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                R.main(["--xfstests", str(self.checkout), "--tests", *names, "--list"])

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

    def test_scratch_initialization_requires_real_unmount_and_normal_final_report(self):
        volume = self.root / "scratch-volume"
        volume.mkdir()
        (volume / "helper-report.json").write_text('{"completed":true}')
        owner = {"volume": volume, "mountpoint": volume / "mnt", "source": "owned-scratch", "process": None}
        args = SimpleNamespace(mount_helper=self.root / "helper", allow_dev=True, engine="bbolt", exclusive_metadata_cache=True)
        helper, unmount = mock.Mock(pid=101), mock.Mock(pid=102)
        helper.wait.return_value, unmount.wait.return_value = 0, 0
        details = {}
        with mock.patch.object(R.subprocess, "Popen", side_effect=[helper, unmount]) as popen, \
             mock.patch.object(R, "process_info", return_value={"owned": True}), \
             mock.patch.object(R, "wait_ready", return_value={"source": "owned-scratch"}), \
             mock.patch.object(R, "owned_mount", return_value=None), mock.patch.object(R, "stop_check", return_value=[]):
            R.initialize_scratch(args, owner, "digest", details, lambda: None)
        self.assertIs(owner["process"], helper)
        self.assertTrue(details["initialized"])
        self.assertIn("--allow-dev", popen.call_args_list[0].args[0])
        self.assertIn("--exclusive-metadata-cache", popen.call_args_list[0].args[0])
        self.assertTrue(details["exclusive_metadata_cache"])
        self.assertEqual(popen.call_args_list[1].args[0], ["umount", "-i", "--", str(volume / "mnt")])
        self.assertTrue(all(call.kwargs["start_new_session"] for call in popen.call_args_list))
        unmount.wait.assert_called_once_with(timeout=10)
        helper.wait.assert_called_once_with(timeout=10)
        unmount.wait.return_value = 1
        details = {}
        with mock.patch.object(R.subprocess, "Popen", side_effect=[helper, unmount]), \
             mock.patch.object(R, "process_info", return_value=None), mock.patch.object(R, "wait_ready"), \
             mock.patch.object(R, "stop_check", return_value=[]):
            with self.assertRaisesRegex(RuntimeError, "ordinary unmount failed"):
                R.initialize_scratch(args, owner, "digest", details, lambda: None)
        self.assertNotIn("initialized", details)

    def scratch_case(self, enabled=True, fail_initialization=False, allow_dev=False, exclusive_metadata_cache=False):
        run = self.root / (("scratch-run" if enabled else "plain-run") + ("-dev" if allow_dev else ""))
        run.mkdir()
        registry = run / "registry"
        registry.mkdir()
        adapter = run / "adapter.json"
        adapter.write_text(json.dumps({"registry_dir": str(registry)}))
        args = SimpleNamespace(mount_helper=self.root / "helper", allow_dev=allow_dev, engine="bbolt", scratch=enabled,
                               state_guard=None, discard_volumes=False, timeout=1, isolation_label="mock", xfstests=self.checkout, exclusive_metadata_cache=exclusive_metadata_cache)
        initialized = []
        launches = []
        def initialize(args, owner, digest, details, progress):
            if fail_initialization:
                raise RuntimeError("scratch failed to initialize")
            owner["process"] = mock.Mock(pid=333)
            details["initialized"] = True
            initialized.append(True)
            progress()
        def launch(command, **kwargs):
            launches.append(command)
            process = mock.Mock(pid=111 + len(launches))
            process.wait.return_value = 0
            if command[0] == "./check":
                self.assertEqual(bool(initialized), enabled)
                config = (run / "generic-002/attempt-0001/fstests.config").read_text()
                result = run / "generic-002/attempt-0001/results/result.xml"
                result.write_text('<testsuite><testcase name="generic/002"/></testsuite>')
                self.assertIn("export SCRATCH_DEV=", config)
            return process
        def cleanup(test_process, check_process, target, source, record, scratch):
            record["cleanup_safe"] = True
            if enabled:
                self.assertIsNotNone(scratch)
                self.assertNotEqual(source, scratch["source"])
        def collect(volume, case, record, started, *extra):
            record["mount_evidence_complete"] = True
        with mock.patch.object(R.subprocess, "Popen", side_effect=launch), \
             mock.patch.object(R, "process_info", return_value={"owned": True}), \
             mock.patch.object(R, "wait_ready", return_value={"options": "rw,nodev"}), \
             mock.patch.object(R, "initialize_scratch", side_effect=initialize) as init, \
             mock.patch.object(R, "cleanup", side_effect=cleanup), \
             mock.patch.object(R, "collect_evidence", side_effect=collect) as evidence:
            record = R.test_case(args, run, "generic/002", "digest", 1, adapter, lambda record: None)
        config = (run / "generic-002/attempt-0001/fstests.config").read_text()
        entries = [json.loads(path.read_text()) for path in registry.glob("*.json")]
        return record, config, entries, launches, init, evidence

    def test_scratch_case_registers_second_owned_source_before_check(self):
        record, config, entries, launches, _, evidence = self.scratch_case()
        self.assertEqual(record["status"], "PASS")
        self.assertEqual(len(entries), 2)
        self.assertEqual(len(launches), 2)
        self.assertIn("export SCRATCH_DEV=" + record["scratch"]["source"] + "\n", config)
        self.assertIn("export SCRATCH_MNT=" + record["scratch"]["mountpoint"] + "\n", config)
        self.assertNotEqual(record["source"], record["scratch"]["source"])
        self.assertNotEqual(record["volume"], record["scratch"]["volume"])
        self.assertEqual(evidence.call_count, 2)
        self.assertEqual(evidence.call_args_list[1].args[-1], "scratch-mount-evidence")

    def test_cache_policy_is_registered_for_test_and_scratch(self):
        for enabled in (False, True):
            # The fixture creates one owned run; give each policy its own root.
            original = self.root
            self.root = original / ("cache-on" if enabled else "cache-off")
            self.root.mkdir()
            try:
                record, _, entries, launches, _, _ = self.scratch_case(exclusive_metadata_cache=enabled)
            finally:
                self.root = original
            self.assertEqual(record["status"], "PASS")
            self.assertIs(record["exclusive_metadata_cache"], enabled)
            self.assertTrue(all(entry["exclusive_metadata_cache"] is enabled for entry in entries))
            self.assertEqual("--exclusive-metadata-cache" in launches[0], enabled)

    def test_mount_options_expand_to_option_flag_and_value(self):
        for enabled, allow_dev, expected in ((True, False, "nodev,nosuid,noatime"), (False, True, "dev,nosuid,noatime")):
            record, _, _, _, _, _ = self.scratch_case(enabled=enabled, allow_dev=allow_dev)
            config = pathlib.Path(record["directory"]) / "fstests.config"
            expanded = subprocess.check_output(["bash", "-c", 'source "$1"; printf "%s\\n" $MOUNT_OPTIONS', "options-test", str(config)], text=True).splitlines()
            self.assertEqual(expanded, ["-o", expected])

    def test_scratch_failure_never_starts_upstream_and_default_stays_single_volume(self):
        record, _, _, launches, _, evidence = self.scratch_case(fail_initialization=True)
        self.assertEqual(record["status"], "HARNESS_ERROR")
        self.assertEqual(len(launches), 1)
        self.assertTrue(record["safe_to_continue"])
        self.assertEqual(evidence.call_count, 2)
        record, config, entries, launches, init, evidence = self.scratch_case(enabled=False)
        self.assertEqual(record["status"], "PASS")
        self.assertEqual(len(entries), 1)
        self.assertIn("export SCRATCH_DEV=''\n", config)
        self.assertNotIn("scratch", record)
        init.assert_not_called()
        self.assertEqual(evidence.call_count, 1)

    def test_dual_volume_cleanup_refuses_nested_mounts(self):
        case = self.root / "case"
        record = {"status": "PASS", "scratch": {}}
        test_process, scratch_process = mock.Mock(pid=101), mock.Mock(pid=102)
        for process in (test_process, scratch_process):
            process.poll.return_value = 0
            process.wait.return_value = 0
        scratch = {"process": scratch_process, "volume": case / "scratch-volume", "mountpoint": case / "scratch-volume/mnt", "source": "owned-scratch"}
        nested = str(scratch["mountpoint"] / "nested")
        with mock.patch.object(R, "stop_check", return_value=[]), mock.patch.object(R, "stop_adopted", return_value=[]), \
             mock.patch.object(R, "owned_mount", return_value=None), mock.patch.object(R, "source_mounts", return_value=[]), \
             mock.patch.object(R, "mounts_under", return_value=[nested]) as mounts:
            R.cleanup(test_process, None, case / "volume/mnt", "owned-test", record, scratch)
        self.assertEqual(record["helper_exit_code"], 0)
        self.assertEqual(record["scratch"]["helper_exit_code"], 0)
        self.assertFalse(record["cleanup_safe"])
        self.assertEqual(record["status"], "HARNESS_ERROR")
        mounts.assert_called_once_with(case)

    def test_moved_known_source_blocks_cleanup_and_discard(self):
        case = self.root / "moved-case"
        info = "77 1 0:9 / /outside-case rw - fuse owned-scratch rw\n78 1 0:8 / /foreign rw - fuse unrelated rw\n"
        with mock.patch.object(R.pathlib.Path, "read_text", return_value=info):
            moved = R.source_mounts({"owned-test", "owned-scratch"})
        self.assertEqual([mount["target"] for mount in moved], ["/outside-case"])
        record = {"status": "PASS", "scratch": {}}
        process = mock.Mock(pid=101)
        process.poll.return_value = process.wait.return_value = 0
        scratch = {"process": None, "volume": case / "scratch-volume", "mountpoint": case / "scratch-volume/mnt", "source": "owned-scratch"}
        with mock.patch.object(R, "stop_check", return_value=[]), mock.patch.object(R, "stop_adopted", return_value=[]), \
             mock.patch.object(R, "owned_mount", return_value=None), mock.patch.object(R, "mounts_under", return_value=[]), \
             mock.patch.object(R, "source_mounts", return_value=moved) as sources:
            R.cleanup(process, None, case / "volume/mnt", "owned-test", record, scratch)
        sources.assert_called_once_with({"owned-test", "owned-scratch"})
        self.assertFalse(record["cleanup_safe"])
        self.assertEqual(record["status"], "HARNESS_ERROR")
        self.assertEqual(record["source_mounts_remaining"], moved)
        with self.assertRaisesRegex(RuntimeError, "without cleanup"):
            R.discard_volume(case / "volume", case, record)

    def test_scratch_evidence_is_independent_and_survives_discard(self):
        case = self.root / "evidence-case"
        test, scratch = case / "volume", case / "scratch-volume"
        for volume in (test, scratch):
            volume.mkdir(parents=True)
            (volume / "helper-report.json").write_text('{"completed":true}')
        record = {"cleanup_safe": True, "scratch": {"cleanup_safe": True}}
        R.collect_evidence(test, case, record, True)
        R.collect_evidence(scratch, case, record["scratch"], True, "scratch-mount-evidence")
        with mock.patch.object(R, "mounts_under", return_value=[]):
            R.discard_volume(test, case, record)
            R.discard_volume(scratch, case, record["scratch"])
        self.assertTrue(record["data_discarded"])
        self.assertTrue(record["scratch"]["data_discarded"])
        self.assertTrue((case / "mount-evidence/helper-report.json").is_file())
        self.assertTrue((case / "scratch-mount-evidence/helper-report.json").is_file())

    def test_scratch_policy_survives_resume(self):
        helper = self.root / "helper"
        helper.write_text("fake")
        observed = []
        def fake_case(args, root, test, digest, number, adapter, progress):
            observed.append(args.scratch)
            record = {"test": test, "attempt": number, "finished": True, "status": "PASS", "cleanup_safe": True}
            progress(record)
            return record
        with mock.patch.object(R.subprocess, "check_output", return_value="fake-head\n"), \
             mock.patch.object(R, "enable_subreaper"), mock.patch.object(R, "test_case", side_effect=fake_case), \
             mock.patch.object(R, "require_scratch_adapter"), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(R.main(["--xfstests", str(self.checkout), "--mount-helper", str(helper), "--root", str(self.root), "--tests", "generic/002", "--scratch"]), 0)
            run = next(self.root.glob("cpfs-xfstests-*"))
            self.assertEqual(R.main(["--resume", str(run), "--root", str(self.root), "--retry", "PASS"]), 0)
        self.assertEqual(observed, [True, True])
        self.assertTrue(json.loads((run / "report.json").read_text())["scratch"])

    def test_metadata_cache_policy_survives_resume_and_refuses_changes(self):
        helper = self.root / "helper"
        helper.write_text("fake")
        for enabled in (False, True):
            parent = self.root / ("enabled" if enabled else "default")
            parent.mkdir(mode=0o755)
            observed = []
            def fake_case(args, root, test, digest, number, adapter, progress):
                observed.append(args.exclusive_metadata_cache)
                record = {"test": test, "attempt": number, "finished": True, "status": "PASS", "cleanup_safe": True,
                          "exclusive_metadata_cache": args.exclusive_metadata_cache}
                progress(record)
                return record
            with mock.patch.object(R.subprocess, "check_output", return_value="fake-head\n"), \
                 mock.patch.object(R, "enable_subreaper"), mock.patch.object(R, "test_case", side_effect=fake_case), \
                 contextlib.redirect_stdout(io.StringIO()):
                argv = ["--xfstests", str(self.checkout), "--mount-helper", str(helper), "--root", str(parent), "--tests", "generic/002"]
                if enabled:
                    argv.append("--exclusive-metadata-cache")
                self.assertEqual(R.main(argv), 0)
                run = next(parent.glob("cpfs-xfstests-*"))
                self.assertEqual(R.main(["--resume", str(run), "--retry", "PASS"]), 0)
                wrong_flag = "--no-exclusive-metadata-cache" if enabled else "--exclusive-metadata-cache"
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    R.main(["--resume", str(run), wrong_flag])
            self.assertEqual(observed, [enabled, enabled])
            self.assertIs(json.loads((run / "report.json").read_text())["exclusive_metadata_cache"], enabled)

    def test_scratch_requires_namespace_adapter_but_list_is_read_only(self):
        with mock.patch.object(R.pathlib.Path, "is_file", return_value=False):
            with self.assertRaisesRegex(ValueError, "private mount namespace"):
                R.require_scratch_adapter()
        with mock.patch.object(R, "require_scratch_adapter", side_effect=AssertionError("must not require execution setup")), \
             contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(R.main(["--xfstests", str(self.checkout), "--all", "--list", "--scratch"]), 0)


if __name__ == "__main__":
    unittest.main()
