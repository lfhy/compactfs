#!/usr/bin/env python3
"""Static and filesystem-local tests for the VM hard-reset runner.

These tests never start QEMU, KVM, SSH, a network listener, a guest, a loop
device or a mount. The ownership test uses one short-lived local Python child
only to exercise /proc identity checks.
"""

import contextlib
import hashlib
import importlib.util
import io
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import types
import unittest
from unittest import mock

MODULE_PATH = pathlib.Path(__file__).with_name("verify-vm-powerloss.py")
SPEC = importlib.util.spec_from_file_location("verify_vm_powerloss", MODULE_PATH)
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)

TOKEN = "0123456789abcdef0123456789abcdef"
QEMU_NAME = "cpfs-powerloss-" + TOKEN + "-round-01"
SERIAL = "cpfs-0123456789-r01"


def parse(argv):
    with contextlib.redirect_stderr(io.StringIO()):
        return RUNNER.parse_args(argv)


class ArgumentValidationTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self.temp.name)
        self.evidence = self.root / "evidence"
        self.evidence.mkdir()
        self.report = self.root / "report.json"
        self.common = [
            "--evidence-root", str(self.evidence),
            "--report", str(self.report),
            "--work-root", "/srv/cpfs-vm-work",
            "--base-image", "/home/images/base.qcow2",
        ]

    def tearDown(self):
        self.temp.cleanup()

    def test_yes_is_required_and_rounds_are_at_least_three(self):
        with self.assertRaises(SystemExit):
            parse(self.common)
        with self.assertRaises(SystemExit):
            parse(["--yes", "--rounds", "2", *self.common])
        args = parse(["--yes", "--rounds", "3", *self.common])
        self.assertTrue(args.yes)
        self.assertEqual(args.rounds, 3)
        args = parse(["--preflight-only", *self.common])
        self.assertTrue(args.preflight_only)

    def test_remote_paths_are_canonical_and_never_resolved_locally(self):
        args = parse(["--yes", *self.common])
        self.assertEqual(args.work_root, "/srv/cpfs-vm-work")
        for value in ("/srv/../srv/work", "relative/work", "/", "/srv/has space"):
            with self.assertRaises(SystemExit):
                parse(["--yes", "--work-root", value, *self.common[2:]])

    def test_report_is_never_overwritten(self):
        self.report.write_text("existing")
        with self.assertRaises(SystemExit):
            parse(["--yes", *self.common])

    def test_qemu_host_rejects_shell_metacharacters(self):
        with self.assertRaises(SystemExit):
            parse(["--yes", "--qemu-host", "root@host;reboot", *self.common])

    def test_validate_round_count_is_bounded(self):
        with self.assertRaises(ValueError):
            RUNNER.validate_round_count(2)
        self.assertEqual(RUNNER.validate_round_count(3), 3)
        with self.assertRaises(ValueError):
            RUNNER.validate_round_count(11)


class QEMUArgumentTest(unittest.TestCase):
    def argv(self, **overrides):
        values = {
            "qemu": "/usr/libexec/qemu-kvm",
            "qemu_name": QEMU_NAME,
            "overlay": "/srv/run/disk.qcow2",
            "seed_iso": "/srv/run/seed.iso",
            "serial": SERIAL,
            "pidfile": "/srv/run/qemu.pid",
            "port": 22222,
            "console": "/srv/run/console.log",
        }
        values.update(overrides)
        return RUNNER.build_qemu_argv(**values)

    def test_qemu_uses_kvm_odirect_restricted_network_and_no_lifecycle_channel(self):
        argv = self.argv()
        for value in ("-snapshot", "-qmp", "-hmp", "-daemonize", "-action",
                      "-no-shutdown", "system_powerdown"):
            self.assertNotIn(value, argv)
        self.assertEqual(argv[argv.index("-machine") + 1], "q35,accel=kvm")
        self.assertEqual(argv[argv.index("-monitor") + 1], "none")
        self.assertIn("-no-reboot", argv)
        drives = [argv[index + 1] for index, value in enumerate(argv[:-1]) if value == "-drive"]
        overlay_drive = next(value for value in drives if "/srv/run/disk.qcow2" in value)
        self.assertIn("cache=none", overlay_drive)
        self.assertIn("if=none", overlay_drive)
        self.assertNotIn(",serial=", overlay_drive)
        devices = [argv[index + 1] for index, value in enumerate(argv[:-1]) if value == "-device"]
        self.assertIn("virtio-blk-pci,drive=cpfsdisk,serial=" + SERIAL, devices)
        netdev = next(argv[index + 1] for index, value in enumerate(argv[:-1]) if value == "-netdev")
        self.assertIn("restrict=on", netdev)
        self.assertIn("hostfwd=tcp:127.0.0.1:22222-:22", netdev)

    def test_qemu_name_serial_and_ports_are_strict(self):
        for field, value in (
            ("qemu_name", "other"),
            ("serial", "cpfs-nope"),
            ("port", 80),
            ("overlay", "/srv/run/disk,raw"),
        ):
            with self.assertRaises(ValueError):
                self.argv(**{field: value})


class PayloadAndSeedTest(unittest.TestCase):
    def test_uploaded_tools_are_synced_before_the_hard_reset(self):
        args = types.SimpleNamespace(ssh_user="cpfs", command_timeout=180)
        binaries = {
            "product": "/evidence/compactfs", "client": "/evidence/client",
            "product_sha256": "a" * 64, "client_sha256": "b" * 64,
        }
        observed = []

        def fake_guest_run(_args, _host, _port, _key, command, _timeout, check=True):
            observed.append(command)
            if command[0] == "install":
                return {"stdout": "", "stderr": "", "exit_code": 0}
            return {
                "stdout": binaries["product_sha256"] + "  /var/lib/cpfs-powerloss/bin/compactfs\n" +
                          binaries["client_sha256"] + "  /var/lib/cpfs-powerloss/bin/verify-vm-powerloss-client\n",
                "stderr": "", "exit_code": 0,
            }

        with mock.patch.object(RUNNER, "guest_run", side_effect=fake_guest_run), \
                mock.patch.object(RUNNER, "guest_scp_to"):
            result = RUNNER.upload_guest_tools(
                args, "", 22, "/tmp/key", "c" * 32, 1, binaries)
        command = observed[-1][2]
        self.assertIn("sudo -n sync -f /var/lib/cpfs-powerloss/bin", command)
        self.assertTrue(result["observed_sha256"] == {
            "compactfs": binaries["product_sha256"],
            "verify-vm-powerloss-client": binaries["client_sha256"],
        })

    def test_payload_is_deterministic_bounded_and_round_specific(self):
        first = RUNNER.payload_bytes(TOKEN, 1, 1000)
        self.assertEqual(first, RUNNER.payload_bytes(TOKEN, 1, 1000))
        self.assertNotEqual(first, RUNNER.payload_bytes(TOKEN, 2, 1000))
        self.assertEqual(len(first), 1000)
        seed = hashlib.sha256(
            b"compactfs-vm-powerloss-v1\0" + TOKEN.encode() + b"\0" + b"1"
        ).digest()
        self.assertEqual(first[:32], hashlib.sha256(seed + (0).to_bytes(8, "big")).digest())
        with self.assertRaises(ValueError):
            RUNNER.payload_bytes(TOKEN, 0, 1000)

    def test_cloud_init_binds_owner_and_escapes_only_an_exact_public_key(self):
        public = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest cpfs-test"
        user, meta = RUNNER.cloud_init_files(TOKEN, 4, public)
        self.assertIn(public, user)
        self.assertIn('"round": 4', user)
        self.assertIn(TOKEN, user)
        self.assertIn("instance-id: cpfs-powerloss-0123456789abcdef-r4", meta)
        with self.assertRaises(ValueError):
            RUNNER.cloud_init_files(TOKEN, 1, public + "\nssh-rsa forged")


class ReceiptAndScopeTest(unittest.TestCase):
    def receipt(self):
        return {
            "format": RUNNER.HELPER_FORMAT,
            "status": "confirmed",
            "token": TOKEN,
            "round": 1,
            "path": "confirmed.bin",
            "volume_root": "/var/lib/cpfs-powerloss-" + TOKEN + "/volume",
            "payload_sha256": "a" * 64,
            "bytes": 1 << 20,
            "inode": 42,
            "mode": 0o600,
            "volume_id": "b" * 32,
            "chunk_size": 64 << 10,
            "metadata_engine": "native",
            "codec": "raw",
            "guest_pid": 1234,
        }

    def test_receipt_requires_exact_owned_volume_and_guest_pid(self):
        value = self.receipt()
        self.assertTrue(RUNNER.validate_prepare_receipt(
            value, TOKEN, 1, 1 << 20, "a" * 64, value["volume_root"]))
        for field, replacement in (("guest_pid", 0), ("volume_root", "/tmp/volume"),
                                   ("volume_id", "short"), ("path", "../escape")):
            invalid = dict(value)
            invalid[field] = replacement
            with self.assertRaises(RUNNER.HarnessError):
                RUNNER.validate_prepare_receipt(
                    invalid, TOKEN, 1, 1 << 20, "a" * 64, value["volume_root"])

    def test_scope_explicitly_rejects_physical_and_cache_loss_claims(self):
        scope = RUNNER.result_scope()
        self.assertIs(scope["guest_physical_power_loss"], False)
        self.assertIs(scope["host_power_loss"], False)
        self.assertIs(scope["host_survived"], True)
        self.assertIs(scope["torn_write_injected"], False)
        self.assertIs(scope["controller_or_device_cache_loss_proven"], False)
        self.assertIs(scope["dm_flakey_used"], False)
        self.assertIs(scope["drop_writes_used"], False)
        self.assertIs(scope["qmp_shutdown_used"], False)
        self.assertIn("hard-reset evidence only", scope["scope_note"])

    def test_json_decoder_skips_banners_but_requires_the_expected_format(self):
        value = self.receipt()
        text = "banner line\n" + json.dumps(value) + "\n"
        self.assertEqual(RUNNER.decode_json_record(text, expected_format=RUNNER.HELPER_FORMAT),
                         value)
        with self.assertRaises(RUNNER.HarnessError):
            RUNNER.decode_json_record(text, expected_format="other")


class ProcessOwnershipTest(unittest.TestCase):
    def test_actual_proc_identity_must_match_every_owned_marker(self):
        code = "import time; time.sleep(30)"
        argv = RUNNER.build_qemu_argv(
            sys.executable, QEMU_NAME, "/tmp/disk.qcow2", "/tmp/seed.iso",
            SERIAL, "/tmp/qemu.pid", 22222, "/tmp/console.log")
        argv[1:1] = ["-c", code]
        process = subprocess.Popen(
            argv,
            start_new_session=True,
        )
        try:
            identity = RUNNER.process_identity_local(process.pid)
            boot_id = pathlib.Path("/proc/sys/kernel/random/boot_id").read_text().strip()
            expectation = {
                "qemu": sys.executable,
                "qemu_realpath": os.path.realpath(sys.executable),
                "qemu_argv": argv,
                "qemu_name": QEMU_NAME,
                "overlay": "/tmp/disk.qcow2",
                "seed_iso": "/tmp/seed.iso",
                "pidfile": "/tmp/qemu.pid",
                "start_ticks": identity["start_ticks"],
                "host_boot_id": boot_id,
                "uid": os.geteuid(),
            }
            self.assertTrue(RUNNER.validate_qemu_identity(identity, **expectation))
            wrong = dict(expectation, start_ticks=identity["start_ticks"] + 1)
            with self.assertRaises(RUNNER.OwnershipError):
                RUNNER.validate_qemu_identity(identity, **wrong)
            wrong = dict(expectation, qemu_argv=argv[:-1])
            with self.assertRaises(RUNNER.OwnershipError):
                RUNNER.validate_qemu_identity(identity, **wrong)
            self.assertEqual(identity["start_ticks"], RUNNER.process_identity_local(process.pid)["start_ticks"])
        finally:
            process.terminate()
            process.wait(timeout=5)

    def test_production_qemu_argv_with_file_prefixed_drives_is_accepted_exactly(self):
        qemu_argv = RUNNER.build_qemu_argv(
            "/usr/libexec/qemu-kvm", QEMU_NAME, "/srv/run/disk.qcow2",
            "/srv/run/seed.iso", SERIAL, "/srv/run/qemu.pid", 22222,
            "/srv/run/console.log")
        boot_id = pathlib.Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        identity = {
            "pid": 1234, "state": "S", "start_ticks": 99, "uid": 0,
            "exe": "/usr/libexec/qemu-kvm", "argv": qemu_argv,
            "host_boot_id": boot_id,
        }
        expectation = {
            "qemu": "/usr/libexec/qemu-kvm",
            "qemu_realpath": "/usr/libexec/qemu-kvm",
            "qemu_argv": qemu_argv, "qemu_name": QEMU_NAME,
            "overlay": "/srv/run/disk.qcow2", "seed_iso": "/srv/run/seed.iso",
            "pidfile": "/srv/run/qemu.pid", "start_ticks": 99,
            "host_boot_id": boot_id, "uid": 0,
        }
        self.assertTrue(RUNNER.validate_qemu_identity(identity, **expectation))
        mutated = list(qemu_argv)
        seed_index = next(index for index, value in enumerate(mutated)
                          if value.startswith("file=/srv/run/seed.iso,"))
        mutated[seed_index] = mutated[seed_index].replace("readonly=on", "readonly=off")
        with self.assertRaises(RUNNER.OwnershipError):
            RUNNER.validate_qemu_identity(
                dict(identity, argv=mutated), **dict(expectation, qemu_argv=mutated))

    def test_workload_markers_ignore_self_and_non_workloads(self):
        processes = [
            {"pid": 1, "args": "python3 scripts/benchmark-multiwriter.py --profile cap1m"},
            {"pid": 2, "args": "python3 scripts/verify-weighted-cluster.py --crosshost-multiwriter"},
            {"pid": 3, "args": "python3 unrelated.py --cap1m-name-not-command"},
            {"pid": 4, "args": "python3 scripts/verify-vm-powerloss.py --yes"},
        ]
        conflicts = RUNNER.workload_conflicts(processes, self_pid=3,
                                              markers=("benchmark-multiwriter.py",
                                                       "verify-weighted-cluster.py"))
        self.assertEqual([item["pid"] for item in conflicts], [1, 2])


class FilesystemOnlySafetyTest(unittest.TestCase):
    def test_finalization_errors_still_publish_a_create_new_report(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = pathlib.Path(temporary)
            command_log = root / "commands.jsonl"
            command_log.write_text("{}\n")
            report_path = root / "report.json"
            args = types.SimpleNamespace(qemu_host="", rounds=3, report=report_path)
            state = {"token": TOKEN, "qemu_records": [], "current_qemu": None,
                     "key_paths": [], "run_root": None}
            report = {
                "rounds_requested": 3, "rounds_completed": 3,
                "rounds": [{"checks": {"ok": True}} for _ in range(3)],
                "failures": [], "cleanup": None, "checks": {},
                "commands": {"path": str(command_log)}, "success": False,
            }
            with mock.patch.object(RUNNER, "cleanup_resources",
                                   return_value={"safe": True, "errors": []}), \
                    mock.patch.object(RUNNER, "log_event", side_effect=OSError("disk full")):
                error = RUNNER.finalize_report(
                    args, report, state, root, command_log, 0.0)
            self.assertIsNone(error)
            published = json.loads(report_path.read_text())
            self.assertFalse(published["success"])
            self.assertIn("finalization_error", published)
            self.assertIs(published["checks"]["no_failures"], False)
            self.assertEqual(published["commands"]["bytes"], command_log.stat().st_size)

    def test_temporary_key_failure_removes_every_created_key_path(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = pathlib.Path(temporary)

            def partial_keygen(argv, timeout, **kwargs):
                path = pathlib.Path(argv[argv.index("-f") + 1])
                path.write_text("partial-private-key")
                raise OSError("simulated ssh-keygen failure")

            with mock.patch.object(RUNNER, "run", side_effect=partial_keygen):
                with self.assertRaises(OSError):
                    RUNNER.create_temporary_key(root, TOKEN)
            self.assertFalse((root / ("guest-key-" + TOKEN)).exists())
            self.assertFalse((root / ("guest-key-" + TOKEN + ".pub")).exists())

    def test_owned_run_root_is_created_once_with_exact_owner_and_mode(self):
        with tempfile.TemporaryDirectory() as temporary:
            work = pathlib.Path(temporary).resolve() / "work"
            work.mkdir(mode=0o700)
            result = RUNNER.create_run_root("", str(work), TOKEN, os.geteuid())
            self.assertEqual(result["path"], str(work / ("cpfs-vmpowerloss-" + TOKEN)))
            self.assertTrue(result["identity"]["is_dir"])
            self.assertFalse(result["identity"]["is_symlink"])
            self.assertEqual(result["identity"]["mode"] & 0o777, 0o700)
            self.assertEqual(result["identity"]["uid"], os.geteuid())
            with self.assertRaises(RUNNER.OwnershipError):
                RUNNER.create_run_root("", str(work), TOKEN, os.geteuid())

    def test_owned_run_root_with_wrong_expected_owner_is_removed(self):
        with tempfile.TemporaryDirectory() as temporary:
            work = pathlib.Path(temporary).resolve() / "work"
            work.mkdir(mode=0o700)
            path = work / ("cpfs-vmpowerloss-" + TOKEN)
            with self.assertRaises(RUNNER.OwnershipError):
                RUNNER.create_run_root("", str(work), TOKEN, os.geteuid() + 1)
            self.assertFalse(path.exists())

    def test_partial_run_root_mkdir_is_removed_after_parent_fsync_failure(self):
        with tempfile.TemporaryDirectory() as temporary:
            work = pathlib.Path(temporary).resolve() / "work"
            work.mkdir(mode=0o700)
            path = work / ("cpfs-vmpowerloss-" + TOKEN)

            def mkdir_then_fail(host, remote, mode):
                os.mkdir(remote, mode)
                raise OSError("simulated parent fsync failure")

            with mock.patch.object(RUNNER, "host_mkdir", side_effect=mkdir_then_fail):
                with self.assertRaisesRegex(OSError, "parent fsync failure"):
                    RUNNER.create_run_root("", str(work), TOKEN, os.geteuid())
            self.assertFalse(path.exists())

    def test_guest_volume_is_prepared_and_inspected_as_workload_user(self):
        paths = {
            "base": "/var/lib/cpfs-powerloss-" + TOKEN,
            "volume": "/var/lib/cpfs-powerloss-" + TOKEN + "/volume",
            "metadata": "/var/lib/cpfs-powerloss-" + TOKEN + "/volume/metadata",
            "backend": "/var/lib/cpfs-powerloss-" + TOKEN + "/volume/backend",
            "helper": "/var/lib/cpfs-powerloss/bin/verify-vm-powerloss-client",
            "product": "/var/lib/cpfs-powerloss/bin/compactfs",
        }
        args = types.SimpleNamespace(ssh_user="cpfs", command_timeout=30)
        calls = []
        detail = {
            "volume_id": "b" * 32, "metadata_engine": "native", "chunk_size": 64 << 10,
            "codecs": [{"name": "raw", "chunks": 1}],
        }

        def guest_run(*call_args, **kwargs):
            calls.append(call_args)
            return {"exit_code": 0, "stdout": json.dumps(detail) + "\n", "stderr": ""}

        with mock.patch.object(RUNNER, "guest_run", side_effect=guest_run):
            RUNNER.guest_create_volume_parent(args, "", 22222, "/tmp/key", paths)
            result = RUNNER.product_format(args, "", 22222, "/tmp/key", paths, "b" * 32)
        parent_command = calls[0][4]
        self.assertEqual(parent_command[:4], ["sudo", "-n", "install", "-d"])
        self.assertIn("-o", parent_command)
        self.assertEqual(parent_command[parent_command.index("-o") + 1], "cpfs")
        self.assertEqual(parent_command[-1], paths["base"])
        self.assertNotIn(paths["volume"], parent_command)
        self.assertNotIn("-u", parent_command)
        format_command = calls[1][4]
        self.assertEqual(format_command[0], paths["product"])
        self.assertEqual(format_command[1:3], ["format", "--metadata"])
        self.assertNotIn("sudo", format_command)
        self.assertNotIn("-u", format_command)
        self.assertTrue(all(result["checks"].values()))

    def test_start_qemu_registers_identity_before_launch_can_fail(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = pathlib.Path(temporary)
            evidence = root / "evidence"
            evidence.mkdir()
            overlay = {
                "round": 1, "root": "/srv/cpfs-vmpowerloss-" + TOKEN,
                "overlay": "/srv/cpfs-vmpowerloss-" + TOKEN + "/round-01/disk.qcow2",
            }
            args = types.SimpleNamespace(qemu="/usr/libexec/qemu-kvm", qemu_host="",
                                         ssh_user="cpfs")
            preflight = {"qemu_realpath": "/usr/libexec/qemu-kvm",
                         "boot_id": "boot-id", "qemu_uid": 0}
            state = {"qemu_records": [], "current_qemu": None}
            with mock.patch.object(RUNNER, "host_mkdir"), \
                    mock.patch.object(RUNNER, "find_free_port", return_value=22222), \
                    mock.patch.object(RUNNER.subprocess, "Popen", side_effect=OSError("launch failed")):
                with self.assertRaises(OSError):
                    RUNNER.start_qemu(args, "", preflight, overlay, "/srv/run/seed.iso",
                                      QEMU_NAME, SERIAL, "boot-one", evidence, state)
            self.assertEqual(len(state["qemu_records"]), 1)
            record = state["qemu_records"][0]
            self.assertIs(state["current_qemu"], record)
            self.assertTrue(record["provisional"])
            self.assertIsNone(record["controller"])
            self.assertEqual(record["qemu_name"], QEMU_NAME)
            self.assertTrue(record["qemu_argv"])

    def test_report_and_commands_log_are_create_new(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = pathlib.Path(temporary)
            report = root / "report.json"
            RUNNER.write_json_new(report, {"first": True})
            with self.assertRaises(FileExistsError):
                RUNNER.write_json_new(report, {"second": True})
            self.assertEqual(json.loads(report.read_text()), {"first": True})

    def test_owned_run_root_removal_requires_exact_identity(self):
        with tempfile.TemporaryDirectory() as temporary:
            parent = pathlib.Path(temporary)
            path = parent / ("cpfs-vmpowerloss-" + TOKEN)
            path.mkdir()
            (path / "disk.qcow2").write_bytes(b"owned")
            identity = RUNNER.host_stat("", str(path))
            wrong = dict(identity, ino=identity["ino"] + 1)
            with self.assertRaises(RUNNER.HarnessError):
                RUNNER.remove_owned_run_root("", str(path), wrong, TOKEN)
            self.assertTrue(path.exists())
            result = RUNNER.remove_owned_run_root("", str(path), identity, TOKEN)
            self.assertEqual(result["removed"], str(path))
            self.assertFalse(path.exists())

    def test_public_qemu_record_excludes_live_process_objects(self):
        record = {"qemu_pid": 3, "controller": object(), "controller_started": 1,
                  "expectation": {"secret": "not-secret"}, "boot": "boot-one"}
        public = RUNNER.public_qemu_record(record)
        self.assertEqual(public, {"qemu_pid": 3, "boot": "boot-one"})

    def test_cleanup_attempts_every_registered_qemu_boot_not_only_current(self):
        first = {"round": 1, "boot": "boot-one", "console": "/tmp/one.log"}
        second = {"round": 1, "boot": "boot-two", "console": "/tmp/two.log"}
        args = types.SimpleNamespace(qemu_host="", kill_timeout=1)
        state = {"token": TOKEN, "qemu_records": [first, second],
                 "current_qemu": second, "helper_process": None,
                 "key_paths": [], "run_root": None}
        attempted = []

        def stop(args, host, record, cleanup=False):
            attempted.append(record["boot"])
            record["stopped_verified"] = True
            return {"gone": True}

        with mock.patch.object(RUNNER, "stop_qemu_record", side_effect=stop), \
                mock.patch.object(RUNNER, "host_exists", return_value=False), \
                mock.patch.object(RUNNER, "owned_qemu_processes", return_value=[]):
            cleanup = RUNNER.cleanup_resources(
                args, "", state, pathlib.Path(tempfile.gettempdir()))
        self.assertEqual(attempted, ["boot-one", "boot-two"])
        self.assertTrue(cleanup["safe"])

    def test_cleanup_keeps_current_qemu_when_stop_is_not_verified(self):
        first = {"round": 1, "boot": "boot-one", "console": "/tmp/one.log"}
        second = {"round": 1, "boot": "boot-two", "console": "/tmp/two.log"}
        args = types.SimpleNamespace(qemu_host="", kill_timeout=1)
        state = {"token": TOKEN, "qemu_records": [first, second],
                 "current_qemu": second, "helper_process": None,
                 "key_paths": [], "run_root": None}

        def stop(args, host, record, cleanup=False):
            if record["boot"] == "boot-two":
                raise RUNNER.HarnessError("simulated surviving QEMU")
            record["stopped_verified"] = True
            return {"gone": True}

        with mock.patch.object(RUNNER, "stop_qemu_record", side_effect=stop), \
                mock.patch.object(RUNNER, "host_exists", return_value=False), \
                mock.patch.object(RUNNER, "owned_qemu_processes", return_value=[]):
            cleanup = RUNNER.cleanup_resources(
                args, "", state, pathlib.Path(tempfile.gettempdir()))
        self.assertFalse(cleanup["safe"])
        self.assertIs(state["current_qemu"], second)
        self.assertTrue(any("surviving QEMU" in error for error in cleanup["errors"]))


if __name__ == "__main__":
    unittest.main()
