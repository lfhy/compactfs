#!/usr/bin/env python3
"""Run explicit fstests selections on independent owned SDK FUSE volumes.

--tests selects literal numeric scripts. --all explicitly enumerates
numeric scripts in --suites (default generic). --all --list only reads sources,
does not invoke check (including check -n), and needs no mount helper. Full
selections need separately prepared isolation and backing/resource budgets.
"""
import argparse
import ctypes
import errno
import fcntl
import hashlib
import json
import os
import pathlib
import re
import signal
import shutil
import sys
import stat
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET

STATUSES = ("PASS", "FAIL", "NOTRUN", "HARNESS_ERROR")
KIND = "compactfs-xfstests-v2"


def sha(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def save(path, value):
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")
    temporary.replace(path)


def optional_text(path):
    try:
        return pathlib.Path(path).read_text().strip()
    except OSError:
        return None


def isolation(label):
    return {"label": label, "uname": list(os.uname()),
            "boot_id": optional_text("/proc/sys/kernel/random/boot_id"),
            "mount_namespace": os.readlink("/proc/self/ns/mnt"),
            "pid_namespace": os.readlink("/proc/self/ns/pid"),
            "dmi_product": optional_text("/sys/class/dmi/id/product_name")}


def script_path(checkout, test):
    if not re.fullmatch(r"[a-zA-Z0-9_-]+/[0-9]{3,}", test):
        raise ValueError("need literal suite/NNN script: " + test)
    path = checkout / "tests" / test
    if path.parent.is_symlink() or path.is_symlink() or not path.is_file() or not os.access(path, os.X_OK):
        raise ValueError("missing regular executable test script: " + test)
    return path


def discover(checkout, suites):
    if not suites or len(suites) != len(set(suites)):
        raise ValueError("need distinct suite names")
    tests = []
    for suite in suites:
        if not re.fullmatch(r"[a-zA-Z0-9_-]+", suite):
            raise ValueError("need literal suite directory: " + suite)
        directory = checkout / "tests" / suite
        if directory.is_symlink() or not directory.is_dir():
            raise ValueError("upstream suite does not exist: " + suite)
        selected = sorted(suite + "/" + p.name for p in directory.iterdir()
                          if re.fullmatch(r"[0-9]{3,}", p.name) and not p.is_symlink()
                          and p.is_file() and os.access(p, os.X_OK))
        if not selected:
            raise ValueError("suite has no numeric executable scripts: " + suite)
        tests.extend(selected)
    return tests


def manifest(checkout, tests, mode, suites):
    return {"mode": mode, "suites": suites, "tests": tests,
            "scripts": [{"test": test, "sha256": sha(script_path(checkout, test))} for test in tests]}


def mount_records(path, text=None):
    # Avoid stat/statfs and external findmnt on an unresponsive FUSE mount.
    if text is None:
        text = pathlib.Path("/proc/self/mountinfo").read_text()
    records = []
    def unescape(value):
        return re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), value)
    for line in text.splitlines():
        before, separator, after = line.partition(" - ")
        fields, extra = before.split(), after.split()
        if separator and len(fields) >= 6 and len(extra) >= 3 and (path is None or unescape(fields[4]) == str(path)):
            records.append({"source": unescape(extra[1]), "fstype": extra[0],
                            "target": unescape(fields[4]), "options": fields[5], "mount_id": fields[0]})
    return records


def source_mounts(sources):
    # A test can move a known source outside its original directory. Never
    # declare cleanup safe just because its original target is now absent.
    return [record for record in mount_records(None) if record["source"] in sources]


def owned_mount(path, source):
    records = mount_records(path)
    if not records:
        return None
    if len(records) != 1 or records[0]["source"] != source or records[0]["fstype"] != "fuse":
        raise RuntimeError("mount ownership mismatch: " + json.dumps(records))
    return records[0]


def detach_owned(path, source):
    if owned_mount(path, source) is None:
        return False
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.umount2(os.fsencode(path), 1 | 2) != 0:  # MNT_FORCE | MNT_DETACH
        code = ctypes.get_errno()
        if code not in (errno.EINVAL, errno.ENOENT):
            raise OSError(code, os.strerror(code), str(path))
    if mount_records(path):
        raise RuntimeError("mount remains after owned force/detach")
    return True


def process_info(pid):
    try:
        fields = pathlib.Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
        return {"pid": pid, "state": fields[0], "ppid": int(fields[1]), "pgid": int(fields[2]),
                "sid": int(fields[3]), "start_ticks": int(fields[19])}
    except (OSError, IndexError, ValueError):
        return None


def processes():
    for path in pathlib.Path("/proc").iterdir():
        if path.name.isdigit():
            info = process_info(int(path.name))
            if info is not None:
                yield info


def active_group(pgid):
    return [p["pid"] for p in processes() if p["pgid"] == pgid and p["state"] not in ("Z", "X")]


def stop_check(process, grace=1):
    # A successful/failed check leader can exit while descendants remain.
    if process is None:
        return []
    if process.pid == os.getpgrp():
        raise RuntimeError("refusing to signal runner's own process group")
    for signum in (signal.SIGTERM, signal.SIGKILL):
        try:
            os.killpg(process.pid, signum)
        except ProcessLookupError:
            pass
        until = time.monotonic() + grace
        while active_group(process.pid) and time.monotonic() < until:
            time.sleep(.02)
        try:
            process.wait(timeout=.1)
        except subprocess.TimeoutExpired:
            pass
        if not active_group(process.pid):
            return []
    return active_group(process.pid)


def enable_subreaper():
    # Process-local supervision, not a host/global setting.
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(36, 1, 0, 0, 0) != 0:  # PR_SET_CHILD_SUBREAPER
        raise OSError(ctypes.get_errno(), "cannot supervise orphaned test descendants")


def stop_adopted(exclude=()):
    # A child that calls setsid escapes killpg but becomes our child when its
    # parent exits. Repeatedly stop/reap only this runner's adopted children.
    remaining = []
    for signum in (signal.SIGTERM, signal.SIGKILL):
        until = time.monotonic() + 1
        while True:
            children = [p for p in processes() if p["ppid"] == os.getpid() and p["pid"] not in exclude]
            for child in children:
                if child["state"] in ("Z", "X"):
                    try:
                        os.waitpid(child["pid"], os.WNOHANG)
                    except ChildProcessError:
                        pass
                elif (current := process_info(child["pid"])) is not None and current["start_ticks"] == child["start_ticks"] and current["ppid"] == os.getpid():
                    try:
                        os.kill(child["pid"], signum)
                    except ProcessLookupError:
                        pass
            remaining = [p["pid"] for p in processes() if p["ppid"] == os.getpid()
                         and p["pid"] not in exclude and p["state"] not in ("Z", "X")]
            if not remaining or time.monotonic() >= until:
                break
            time.sleep(.02)
    # The last signal can turn the final child into a zombie just before the
    # active-child check; reap that final generation as well.
    for child in processes():
        if child["ppid"] == os.getpid() and child["pid"] not in exclude and child["state"] in ("Z", "X"):
            try:
                os.waitpid(child["pid"], os.WNOHANG)
            except ChildProcessError:
                pass
    return remaining


def cleanup(mount_process, check_process, mountpoint, source, record, scratch=None):
    errors = []
    owners = [(mount_process, mountpoint, source, record)]
    if scratch is not None:
        owners.append((scratch["process"], scratch["mountpoint"], scratch["source"], record["scratch"]))
    stop_check(check_process, grace=5)
    for process, target, tag, details in reversed(owners):
        try:
            mounted = owned_mount(target, tag)
            if process is not None:
                if process.poll() is None and mounted is not None:
                    process.terminate()
                try:
                    details["helper_exit_code"] = process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    details["forced_detach"] = detach_owned(target, tag)
                    stop_check(process)
                    details["helper_exit_code"] = process.poll()
                    errors.append(tag + ": mount helper exceeded graceful close deadline")
                if details["helper_exit_code"] != 0:
                    errors.append(tag + ": mount helper returned failure")
            if owned_mount(target, tag) is not None:
                details["forced_detach"] = detach_owned(target, tag)
                errors.append(tag + ": owned mount required forced detach")
        except Exception as err:
            errors.append(f"{tag}: {type(err).__name__}: {err}")
    # Unmount releases children blocked in FUSE, then join both owned groups.
    remaining = stop_check(check_process)
    for process, _, _, _ in owners:
        remaining += stop_check(process)
    remaining += stop_adopted(exclude=tuple(p.pid for p in (check_process, *(o[0] for o in owners))
                                           if p is not None and p.poll() is None))
    record["processes_remaining"] = sorted(set(remaining))
    record["mount_remaining"] = mounts_under(mountpoint.parent.parent)
    record["source_mounts_remaining"] = source_mounts({owner[2] for owner in owners})
    record["cleanup_safe"] = not record["processes_remaining"] and not record["mount_remaining"] and not record["source_mounts_remaining"]
    if not record["cleanup_safe"]:
        errors.append("owned processes or mount remain; stop before next case")
    if errors:
        record["cleanup_errors"], record["status"] = errors, "HARNESS_ERROR"


def environment(config, adapter):
    env = os.environ.copy()
    for key in list(env):
        if key.startswith(("SCRATCH_", "TEST_", "OVL_")) or key in (
                "HOST_OPTIONS", "FSTYP", "FUSE_SUBTYP", "MOUNT_OPTIONS", "MKFS_OPTIONS",
                "LOGWRITES_DEV", "RESULT_BASE", "CHECK_OPTIONS"):
            env.pop(key)
    env["HOST_OPTIONS"], env["CPFS_XFSTESTS_ADAPTER_CONFIG"] = str(config), str(adapter)
    return env


def result_xml(results, test, exit_code):
    xml = results / "result.xml"
    cases = ET.parse(xml).getroot().findall(".//testcase")
    if len(cases) != 1 or cases[0].get("name") != test:
        raise RuntimeError("missing or unexpected xunit testcase")
    case = cases[0]
    if case.find("error") is not None:
        raise RuntimeError("upstream xunit reports execution error")
    failed, skipped = case.find("failure"), case.find("skipped")
    status = "FAIL" if failed is not None else "NOTRUN" if skipped is not None else "PASS"
    if status == "PASS" and exit_code != 0:
        raise RuntimeError("check failed despite a passing testcase")
    return {"status": status, "upstream_status": status, "xunit": str(xml), "xunit_sha256": sha(xml),
            **({"failure": failed.attrib} if failed is not None else {}),
            **({"notrun": skipped.attrib} if skipped is not None else {})}


def wait_ready(process, volume, target, source, helper_digest, allow_dev, exclusive_metadata_cache):
    until = time.monotonic() + 30
    while not (volume / "ready.json").exists():
        if process.poll() is not None:
            raise RuntimeError("mount helper exited before ready")
        if time.monotonic() > until:
            raise TimeoutError("mount readiness timed out")
        time.sleep(.05)
    ready = json.loads((volume / "ready.json").read_text())
    if ready["binary_sha256"] != helper_digest:
        raise RuntimeError("mounted helper binary differs from recorded binary")
    if ready.get("exclusive_metadata_cache") is not exclusive_metadata_cache:
        raise RuntimeError("mounted metadata cache policy differs from requested policy")
    actual = owned_mount(target, source)
    if actual is None:
        raise RuntimeError("ready helper has no owned mount")
    if ("nodev" in actual["options"].split(",")) == allow_dev:
        raise RuntimeError("mounted device policy differs from --allow-dev")
    return actual


def initialize_scratch(args, owner, helper_digest, details, progress):
    command = [str(args.mount_helper), "--root", str(owner["volume"]), "--source", owner["source"], "--engine", args.engine]
    if args.allow_dev:
        command.append("--allow-dev")
    if args.exclusive_metadata_cache:
        command.append("--exclusive-metadata-cache")
    details["exclusive_metadata_cache"] = args.exclusive_metadata_cache
    details["mount_argv"] = command
    with (owner["volume"].parent / "scratch-initial-mount.log").open("w") as log:
        owner["process"] = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        details["helper_process"] = process_info(owner["process"].pid)
        progress()
        details["actual_mount"] = wait_ready(owner["process"], owner["volume"], owner["mountpoint"], owner["source"], helper_digest, args.allow_dev, args.exclusive_metadata_cache)
        # The first scratch mount creates the marker and native DB. Upstream's
        # FUSE _scratch_mkfs then uses its own real mount/clear/unmount sequence.
        # Do not leave the initial mount present or pretend a mkfs succeeded.
        unmount = ["umount", "-i", "--", str(owner["mountpoint"])]
        details["initial_unmount_argv"] = unmount
        unmount_process = None
        try:
            unmount_process = subprocess.Popen(unmount, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
            details["initial_unmount_process"] = process_info(unmount_process.pid)
            if unmount_process.wait(timeout=10) != 0:
                raise RuntimeError("scratch initialization ordinary unmount failed")
        finally:
            remaining = stop_check(unmount_process)
            if remaining:
                raise RuntimeError("scratch initialization unmount process remains")
        details["helper_exit_code"] = owner["process"].wait(timeout=10)
        if details["helper_exit_code"] != 0 or owned_mount(owner["mountpoint"], owner["source"]) is not None:
            raise RuntimeError("scratch initialization helper did not drain normally")
        final = owner["volume"] / "helper-report.json"
        if not final.is_file() or not json.loads(final.read_text()).get("completed"):
            raise RuntimeError("scratch initialization helper has no successful final report")
        details["initialized"] = True
        progress()


def test_case(args, root, test, helper_digest, number, adapter, progress):
    case_root = root / test.replace("/", "-") / f"attempt-{number:04d}"
    case_root.parent.mkdir(mode=0o755, exist_ok=True)
    if case_root.parent.is_symlink() or case_root.parent.resolve().parent != root:
        raise RuntimeError("case directory escaped owned run root")
    case_root.mkdir(mode=0o755)
    volume, results = case_root / "volume", case_root / "results"
    mountpoint = volume / "mnt"
    results.mkdir()
    scratch = case_root / "scratch-volume" / "mnt" if args.scratch else case_root / "unused-scratch"
    if not args.scratch:
        scratch.mkdir()
    source = root.name + "-" + test.replace("/", "-") + f"-a{number}"
    scratch_source = source + "-scratch" if args.scratch else ""
    config = case_root / "fstests.config"
    config.write_text("\n".join([
        "export TEST_DEV=" + source, "export TEST_DIR=" + str(mountpoint), "export FSTYP=fuse",
        "export MOUNT_OPTIONS='-o " + ("dev" if args.allow_dev else "nodev") + ",nosuid,noatime'",
        "export RESULT_BASE=" + str(results), "export SCRATCH_DEV=" + (scratch_source or "''"), "export SCRATCH_MNT=" + str(scratch),
        "export SCRATCH_DEV_POOL=''", "export TEST_LOGDEV=''", "export TEST_RTDEV=''",
        "export RECREATE_TEST_DEV=false", "export KEEP_DMESG=yes",
    ]) + "\n")
    registry = pathlib.Path(json.loads(adapter.read_text())["registry_dir"])
    save(registry / (source + ".json"), {"source": source, "volume": str(volume),
         "mountpoint": str(mountpoint), "engine": args.engine, "mount_helper": str(args.mount_helper),
         "helper_sha256": helper_digest, "exclusive_metadata_cache": args.exclusive_metadata_cache})
    scratch_owner = None
    if args.scratch:
        scratch_owner = {"volume": scratch.parent, "mountpoint": scratch, "source": scratch_source, "process": None}
        save(registry / (scratch_source + ".json"), {"source": scratch_source, "volume": str(scratch.parent),
             "mountpoint": str(scratch), "engine": args.engine, "mount_helper": str(args.mount_helper), "helper_sha256": helper_digest,
             "exclusive_metadata_cache": args.exclusive_metadata_cache})
    env = environment(config, adapter)
    command = ["./check", "--fs", "fuse", "-R", "xunit", test]
    mount_command = [str(args.mount_helper), "--root", str(volume), "--source", source, "--engine", args.engine]
    if args.allow_dev:
        mount_command.append("--allow-dev")
    if args.exclusive_metadata_cache:
        mount_command.append("--exclusive-metadata-cache")
    record = {"test": test, "attempt": number, "directory": str(case_root), "finished": False,
              "allow_dev": args.allow_dev, "timeout": args.timeout, "status": "HARNESS_ERROR", "phase": "STARTING",
              "exclusive_metadata_cache": args.exclusive_metadata_cache,
              "argv": command, "mount_argv": mount_command, "results": str(results), "source": source,
              "mountpoint": str(mountpoint), "volume": str(volume), "started_at": time.time(),
              "scratch_enabled": args.scratch,
              "isolation": isolation(args.isolation_label), "source_script_sha256": sha(script_path(args.xfstests, test))}
    if scratch_owner is not None:
        record["scratch"] = {"volume": str(scratch.parent), "mountpoint": str(scratch), "source": scratch_source, "initialized": False}
    mount_process = check_process = None
    progress(record)
    try:
        if args.state_guard:
            record["phase"] = "GUARD_BEFORE"
            progress(record)
            record["guard_before"] = state_guard(args.state_guard, "before", case_root)
            if record["guard_before"]["exit_code"] != 0:
                raise RuntimeError("state guard before failed")
            record["phase"] = "STARTING"
        with (case_root / "mount.log").open("w") as mount_log:
            mount_process = subprocess.Popen(mount_command, stdout=mount_log, stderr=subprocess.STDOUT, start_new_session=True)
            record["helper_process"] = process_info(mount_process.pid)
            progress(record)
            actual = wait_ready(mount_process, volume, mountpoint, source, helper_digest, args.allow_dev, args.exclusive_metadata_cache)
            record["actual_mount"], record["actual_mount_options"] = actual, actual["options"]
            if scratch_owner is not None:
                record["phase"] = "SCRATCH_INITIALIZING"
                initialize_scratch(args, scratch_owner, helper_digest, record["scratch"], lambda: progress(record))
            record["phase"] = "CHECK"
            with (case_root / "check.log").open("w") as log:
                check_process = subprocess.Popen(command, cwd=args.xfstests, env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                record["check_process"] = process_info(check_process.pid)
                progress(record)
                record["check_exit_code"] = check_process.wait(timeout=args.timeout)
            record.update(result_xml(results, test, record["check_exit_code"]))
    except BaseException as err:
        record["guard_before_failed"] = record["phase"] == "GUARD_BEFORE"
        record["status"], record["error"] = "HARNESS_ERROR", f"{type(err).__name__}: {err}"
        record["timed_out"] = isinstance(err, (TimeoutError, subprocess.TimeoutExpired))
        if isinstance(err, (KeyboardInterrupt, SystemExit)):
            raise
    finally:
        record["phase"] = "CLEANUP"
        progress(record)
        try:
            cleanup(mount_process, check_process, mountpoint, source, record, scratch_owner)
        except Exception as err:
            record.update(status="HARNESS_ERROR", cleanup_safe=False, cleanup_exception=f"{type(err).__name__}: {err}")
        try:
            collect_evidence(volume, case_root, record, mount_process is not None)
        except Exception as err:
            record.update(status="HARNESS_ERROR", evidence_error=f"{type(err).__name__}: {err}")
        if scratch_owner is not None:
            try:
                record["scratch"]["cleanup_safe"] = record.get("cleanup_safe", False)
                collect_evidence(scratch_owner["volume"], case_root, record["scratch"], scratch_owner["process"] is not None, "scratch-mount-evidence")
            except Exception as err:
                record.update(status="HARNESS_ERROR", scratch_evidence_error=f"{type(err).__name__}: {err}")
        if args.state_guard:
            try:
                record["guard_after"] = state_guard(args.state_guard, "after", case_root)
                if record["guard_after"]["exit_code"] != 0:
                    raise RuntimeError("state guard after failed")
            except Exception as err:
                record.update(status="HARNESS_ERROR", cleanup_safe=False, guard_error=f"{type(err).__name__}: {err}")
        if args.discard_volumes:
            try:
                discard_volume(volume, case_root, record)
            except Exception as err:
                record.update(status="HARNESS_ERROR", cleanup_safe=False, discard_error=f"{type(err).__name__}: {err}")
            if scratch_owner is not None:
                try:
                    record["scratch"]["cleanup_safe"] = record.get("cleanup_safe", False)
                    discard_volume(scratch_owner["volume"], case_root, record["scratch"])
                except Exception as err:
                    record.update(status="HARNESS_ERROR", cleanup_safe=False, scratch_discard_error=f"{type(err).__name__}: {err}")
        record["safe_to_continue"] = bool(record.get("cleanup_safe")) and not record.get("guard_before_failed", False)
        record["finished"], record["phase"] = True, "FINISHED"
        record["seconds"] = time.time() - record["started_at"]
        save(case_root / "case.json", record)
        progress(record)
    return record


def state_guard(script, phase, case_root):
    command = [sys.executable, str(script), phase, str(case_root)]
    with (case_root / ("state-guard-" + phase + ".log")).open("w") as log:
        process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            code = process.wait(timeout=15)
        except BaseException:
            stop_check(process)
            raise
    remaining = stop_check(process)
    if remaining:
        raise RuntimeError("state guard left running descendants")
    return {"argv": command, "exit_code": code}


def collect_evidence(volume, case_root, record, started, evidence_name="mount-evidence"):
    evidence = case_root / evidence_name
    evidence.mkdir()
    files = []
    candidates = [volume / "ready.json", volume / "helper-report.json"]
    mounts = volume / "mounts"
    if mounts.exists():
        candidates.extend(p for p in mounts.rglob("*") if p.is_file() and p.suffix in (".json", ".log"))
    for path in candidates:
        if path.is_file():
            if path.is_symlink():
                raise RuntimeError("unexpected symlink in mount evidence")
            target = evidence / path.relative_to(volume)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, target)
            files.append({"path": str(target), "sha256": sha(target)})
    record["mount_evidence"] = files
    record["mount_evidence_complete"] = True
    if not started:
        return
    initial = volume / "helper-report.json"
    if not initial.is_file() or not json.loads(initial.read_text()).get("completed"):
        raise RuntimeError("initial mount helper has no successful final report")
    for path in mounts.glob("*.adapter.json") if mounts.exists() else ():
        adapter = json.loads(path.read_text())
        if not adapter.get("completed"):
            raise RuntimeError("remount adapter reported failure: " + str(path))
        directory = pathlib.Path(adapter["report_dir"])
        if directory.parent != mounts or directory.is_symlink():
            raise RuntimeError("remount report directory escaped owned volume")
        final = directory / "helper-report.json"
        if not final.is_file() or not json.loads(final.read_text()).get("completed"):
            raise RuntimeError("remount helper has no successful final report: " + str(path))


def mounts_under(path):
    # Parse targets only; never walk through potentially stuck FUSE dentries.
    targets = []
    prefix = str(path) + "/"
    for line in pathlib.Path("/proc/self/mountinfo").read_text().splitlines():
        fields = line.split(" - ", 1)[0].split()
        if len(fields) > 4:
            target = re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), fields[4])
            if target == str(path) or target.startswith(prefix):
                targets.append(target)
    return targets


def discard_volume(volume, case_root, record):
    if not record.get("cleanup_safe") or not record.get("mount_evidence_complete"):
        raise RuntimeError("refusing payload removal without cleanup and evidence")
    if not volume.exists():
        record["data_discarded"] = False
        return
    if volume.is_symlink() or volume.parent != case_root or mounts_under(volume):
        raise RuntimeError("refusing payload removal with foreign path or child mounts")
    shutil.rmtree(volume)
    record["data_discarded"] = True


def lock_file(path):
    descriptor = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid():
            raise RuntimeError("lock file is not owned by this user: " + str(path))
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BaseException:
        os.close(descriptor)
        raise
    return descriptor


def validate_unfinished(report):
    # After runner SIGKILL, refuse ambiguous old resources rather than signal a
    # recycled PID or enter another namespace. Catchable signals clean in finally.
    for record in report["attempts"]:
        if record.get("finished") and record.get("cleanup_safe"):
            continue
        if record.get("isolation", {}).get("mount_namespace") != os.readlink("/proc/self/ns/mnt"):
            raise RuntimeError("unfinished attempt belongs to another mount namespace; inspect before resume: " + record["directory"])
        if mounts_under(pathlib.Path(record["volume"])):
            raise RuntimeError("unfinished attempt has a mount; inspect before resume: " + record["directory"])
        for key in ("helper_process", "check_process"):
            previous = record.get(key)
            if previous and active_group(previous["pid"]):
                raise RuntimeError("unfinished attempt group remains; inspect before resume: " + record["directory"])
        raise RuntimeError("unfinished attempt has no verified final cleanup; escaped descendants cannot be excluded, inspect manually and start a separate run: " + record["directory"])


def latest_cases(report):
    latest = {}
    for attempt in report["attempts"]:
        latest[attempt["test"]] = attempt
    return [latest[test] for test in report["selection"]["tests"] if test in latest]


def persist(root, report):
    report["cases"] = latest_cases(report)
    report["environment_blocked_count"] = len(report.get("environment_blocked", {}))
    report["counts"] = {status: sum(c["status"] == status for c in report["cases"]) for status in STATUSES}
    save(root / "report.json", report)


def literal_path(path):
    path = path.resolve(strict=True)
    if any(c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_./-" for c in str(path)):
        raise ValueError("configuration paths need letters, digits, _, ., / or -: " + str(path))
    return path


def require_scratch_adapter():
    installed = pathlib.Path("/sbin/mount.fuse")
    expected = pathlib.Path(__file__).with_name("xfstests-mount-adapter.py")
    if not installed.is_file() or not os.access(installed, os.X_OK) or sha(installed) != sha(expected):
        raise ValueError("--scratch requires this repository's mount.fuse adapter visible in the separately prepared private mount namespace")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xfstests", type=pathlib.Path)
    parser.add_argument("--mount-helper", type=pathlib.Path, help="not needed for --list")
    parser.add_argument("--root", type=pathlib.Path, default=pathlib.Path("/data1"))
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--tests", nargs="+", help="explicit regular executable suite/NNN scripts")
    selection.add_argument("--all", action="store_true", help="discover complete numeric script collection")
    selection.add_argument("--resume", type=pathlib.Path, help="owned v2 run directory; preserve all attempts")
    parser.add_argument("--suites", nargs="+", help="literal suites for --all; default generic")
    parser.add_argument("--list", action="store_true", help="read-only JSON manifest; never invokes check")
    parser.add_argument("--retry", nargs="+", choices=STATUSES, default=["HARNESS_ERROR"])
    parser.add_argument("--engine", choices=("bbolt", "pebble", "native"))
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--allow-dev", action="store_true", default=None)
    parser.add_argument("--exclusive-metadata-cache", action=argparse.BooleanOptionalAction, default=None,
                        help="explicitly select local exclusive kernel metadata caching; default off, preserved across resume/remount")
    parser.add_argument("--scratch", action="store_true", default=None, help="one separate owned FUSE scratch volume per attempt; no block device")
    parser.add_argument("--state-guard", type=pathlib.Path, help="fixed Python before/after hook; failures stop the run")
    parser.add_argument("--environment-blocked", type=pathlib.Path, help="JSON suite/NNN to explicit environment reason")
    parser.add_argument("--discard-volumes", action="store_true", help="remove owned payload after verified cleanup, preserving evidence")
    parser.add_argument("--isolation-label", default="", help="description of actual isolation; not proof of containment")
    args = parser.parse_args(argv)
    run_lock = checkout_lock = None
    try:
        if args.timeout < 1 or not (args.tests or args.all or args.resume):
            raise ValueError("need positive timeout and --tests, --all or --resume")
        if args.suites and not args.all:
            raise ValueError("--suites requires --all")
        if args.resume:
            root = literal_path(args.resume)
            report = json.loads((root / "report.json").read_text())
            if report.get("kind") != KIND or report.get("root") != str(root) or not root.name.startswith("cpfs-xfstests-"):
                raise ValueError("resume requires an owned v2 run directory")
            if ((args.engine is not None and args.engine != report["engine"])
                    or (args.allow_dev is not None and args.allow_dev != report["allow_dev"])
                    or (args.scratch is not None and args.scratch != report.get("scratch", False))
                    or (args.exclusive_metadata_cache is not None and args.exclusive_metadata_cache != report.get("exclusive_metadata_cache", False))):
                raise ValueError("resume engine/device/scratch/metadata-cache policy must match original run")
            args.engine, args.allow_dev = report["engine"], report["allow_dev"]
            args.scratch = report.get("scratch", False)
            args.exclusive_metadata_cache = report.get("exclusive_metadata_cache", False)
            args.xfstests = args.xfstests or pathlib.Path(report["xfstests"])
            args.mount_helper = args.mount_helper or pathlib.Path(report["mount_helper"])
            args.isolation_label = args.isolation_label or report.get("isolation_label", "")
            args.state_guard = args.state_guard or (pathlib.Path(report["state_guard"]) if report.get("state_guard") else None)
        else:
            report = None
            args.engine, args.allow_dev = args.engine or "bbolt", bool(args.allow_dev)
            args.scratch = bool(args.scratch)
            args.exclusive_metadata_cache = bool(args.exclusive_metadata_cache)
        if args.xfstests is None:
            raise ValueError("--xfstests is required")
        args.xfstests = literal_path(args.xfstests)
        if args.resume:
            tests = report["selection"]["tests"]
            chosen = manifest(args.xfstests, tests, report["selection"]["mode"], report["selection"]["suites"])
            if chosen != report["selection"]:
                raise ValueError("selected scripts changed; start a separate run")
        elif args.all:
            suites = args.suites or ["generic"]
            tests = discover(args.xfstests, suites)
            chosen = manifest(args.xfstests, tests, "all", suites)
        else:
            tests = args.tests
            if len(tests) != len(set(tests)):
                raise ValueError("--tests requires distinct script names")
            suites = list(dict.fromkeys(test.split("/", 1)[0] for test in tests))
            chosen = manifest(args.xfstests, tests, "explicit", suites)
        if args.list:
            print(json.dumps(chosen, indent=2))
            return 0
        if args.mount_helper is None:
            raise ValueError("--mount-helper is required for execution")
        args.mount_helper, parent = literal_path(args.mount_helper), literal_path(args.root)
        if args.scratch:
            require_scratch_adapter()
        for ancestor in (parent, *parent.parents):
            if not ancestor.stat().st_mode & stat.S_IXOTH:
                raise ValueError("numeric UID helpers need searchable ancestors: " + str(ancestor))
        if args.state_guard:
            args.state_guard = literal_path(args.state_guard)
        blocked = json.loads(args.environment_blocked.read_text()) if args.environment_blocked else (report or {}).get("environment_blocked", {})
        if not isinstance(blocked, dict) or any(t not in tests or not isinstance(reason, str) or not reason for t, reason in blocked.items()):
            raise ValueError("blocked JSON must map selected suite/NNN to nonempty environment reasons")
        guard_digest = sha(args.state_guard) if args.state_guard else None
        if report is not None and (blocked != report.get("environment_blocked", {}) or guard_digest != report.get("state_guard_sha256")):
            raise ValueError("resume environment blocks/state guard must match original run")
        helper_digest = sha(args.mount_helper)
        upstream_head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=args.xfstests, text=True).strip()
        if report is None:
            root = pathlib.Path(tempfile.mkdtemp(prefix="cpfs-xfstests-", dir=parent))
            root.chmod(0o755)
            report = {"kind": KIND, "completed": False, "root": str(root), "xfstests": str(args.xfstests),
                      "xfstests_head": upstream_head, "mount_helper": str(args.mount_helper),
                      "mount_helper_sha256": helper_digest, "engine": args.engine, "allow_dev": args.allow_dev,
                      "scratch": args.scratch,
                      "exclusive_metadata_cache": args.exclusive_metadata_cache,
                      "isolation_label": args.isolation_label, "environment_blocked": blocked,
                      "state_guard": str(args.state_guard) if args.state_guard else None, "state_guard_sha256": guard_digest, "selection": chosen, "attempts": [], "runs": [],
                      "limits": "Fresh owned SDK FUSE TEST volume per attempt; --scratch adds a separate owned FUSE scratch volume initialized and normally unmounted before check. No block devices or raw mkfs. Full enumeration is not full supported capability coverage. Isolation/backing budget must be prepared separately; upstream can use global facilities."}
        elif helper_digest != report["mount_helper_sha256"] or upstream_head != report["xfstests_head"]:
            raise ValueError("helper/upstream revision changed; start a separate run")
        run_lock = lock_file(root / ".runner.lock")
        checkout_lock = lock_file(pathlib.Path("/tmp") / ("compactfs-xfstests-checkout-" + hashlib.sha256(str(args.xfstests).encode()).hexdigest() + ".lock"))
    except (ValueError, RuntimeError, OSError) as err:
        if run_lock is not None:
            os.close(run_lock)
        parser.error(str(err))
    print(root, flush=True)
    try:
        enable_subreaper()
        validate_unfinished(report)
        registry = root / "adapter-registry"
        registry.mkdir(exist_ok=True)
        adapter = root / "adapter.json"
        save(adapter, {"kind": "compactfs-xfstests-mount-adapter-v1",
                      "mount_namespace": os.readlink("/proc/self/ns/mnt"), "registry_dir": str(registry)})
        report["runs"].append({"argv": os.sys.argv if argv is None else argv,
                               "started_at": time.time(), "discard_volumes": args.discard_volumes, "timeout": args.timeout, "isolation": isolation(args.isolation_label)})
        report["completed"], report["interrupted"] = False, False
        report.pop("error", None)
        persist(root, report)
        selected = {c["test"]: c for c in latest_cases(report)}
        for test in tests:
            if test in blocked:
                continue
            previous = selected.get(test)
            if previous and previous.get("finished") and previous["status"] not in args.retry:
                continue
            number = 1 + max((c["attempt"] for c in report["attempts"] if c["test"] == test), default=0)
            def progress(record):
                if not report["attempts"] or report["attempts"][-1] is not record:
                    report["attempts"].append(record)
                persist(root, report)
            result = test_case(args, root, test, helper_digest, number, adapter, progress)
            print(f"{test} attempt {number}: {result['status']}", flush=True)
            if not result.get("safe_to_continue", result.get("cleanup_safe")):
                break
        report["completed"] = len(latest_cases(report)) + len(blocked) == len(tests) and all(
            c.get("finished") and c.get("cleanup_safe") for c in latest_cases(report))
    except BaseException as err:
        report["interrupted"], report["error"] = isinstance(err, KeyboardInterrupt), f"{type(err).__name__}: {err}"
        raise
    finally:
        persist(root, report)
        os.close(checkout_lock)
        os.close(run_lock)
    return 0 if report["completed"] and not report["counts"]["FAIL"] and not report["counts"]["HARNESS_ERROR"] else 1


if __name__ == "__main__":
    def terminate(_signal, _frame):
        raise KeyboardInterrupt("termination requested")
    signal.signal(signal.SIGTERM, terminate)
    raise SystemExit(main())
