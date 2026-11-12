#!/usr/bin/env python3
"""Run an audited, small fstests metadata selection on isolated SDK FUSE mounts.

The upstream checkout must already be built. Each test gets a fresh volume and
unique source; no scratch device, device formatting or production mount access.
"""

import argparse
import hashlib
import json
import os
import pathlib
import signal
import stat
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET


# Reviewed as TEST_DIR-only, bounded metadata/permission tests. New tests require
# reading their scripts and helpers first; never accept globs or group names.
ALLOWED = (
    "002", "005", "006", "023", "024", "025", "035", "080", "088", "126",
    "184", "215", "221", "236", "245", "257", "309", "313", "360", "423", "471",
    "532", "637", "676", "736", "755", "799",
)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def save(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")
    temporary.replace(path)


def mount_record(path):
    result = subprocess.run(["findmnt", "-rn", "-M", str(path), "-o", "SOURCE,FSTYPE,TARGET"], capture_output=True, text=True, check=False)
    return result.stdout.strip()


def stop_check(process):
    if process is not None and process.poll() is None:
        os.killpg(process.pid, signal.SIGTERM)
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()


def test_case(args, root, test, helper_digest):
    case_root = root / test.replace("/", "-")
    case_root.mkdir(mode=0o755)
    volume = case_root / "volume"
    mountpoint = volume / "mnt"
    results = case_root / "results"
    results.mkdir()
    scratch = case_root / "unused-scratch"
    scratch.mkdir()
    source = root.name + "-" + test.replace("/", "-")
    config = case_root / "fstests.config"
    config.write_text("\n".join([
        "export TEST_DEV=" + source,
        "export TEST_DIR=" + str(mountpoint),
        "export FSTYP=fuse",
        "export RESULT_BASE=" + str(results),
        "export SCRATCH_DEV=''",
        "export SCRATCH_MNT=" + str(scratch),
        "export SCRATCH_DEV_POOL=''",
        "export TEST_LOGDEV=''",
        "export TEST_RTDEV=''",
        "export RECREATE_TEST_DEV=false",
        "export KEEP_DMESG=yes",
    ]) + "\n")
    env = os.environ.copy()
    # Do not inherit another test host's devices or mount configuration.
    for key in list(env):
        if key.startswith(("SCRATCH_", "TEST_", "OVL_")) or key in ("HOST_OPTIONS", "FSTYP", "FUSE_SUBTYP", "MOUNT_OPTIONS", "MKFS_OPTIONS", "LOGWRITES_DEV", "RESULT_BASE", "CHECK_OPTIONS"):
            env.pop(key)
    env["HOST_OPTIONS"] = str(config)
    command = ["./check", "--fs", "fuse", "-R", "xunit", test]
    mount_command = [str(args.mount_helper), "--root", str(volume), "--source", source, "--engine", args.engine]
    if args.allow_dev:
        mount_command.append("--allow-dev")
    record = {"test": test, "allow_dev": args.allow_dev, "status": "HARNESS_ERROR", "argv": command, "mount_argv": mount_command, "results": str(results), "source_script_sha256": sha(args.xfstests / "tests" / test)}
    mount_process = check_process = None
    try:
        with (case_root / "mount.log").open("w") as mount_log:
            mount_process = subprocess.Popen(mount_command, stdout=mount_log, stderr=subprocess.STDOUT, start_new_session=True)
            until = time.monotonic() + 30
            while not (volume / "ready.json").exists():
                if mount_process.poll() is not None:
                    raise RuntimeError("mount helper exited before ready")
                if time.monotonic() > until:
                    raise TimeoutError("mount readiness timed out")
                time.sleep(.05)
            ready = json.loads((volume / "ready.json").read_text())
            if ready["binary_sha256"] != helper_digest:
                raise RuntimeError("mounted helper binary differs from recorded binary")
            actual_mount = mount_record(mountpoint)
            record["actual_mount"] = actual_mount
            if actual_mount != f"{source} fuse {mountpoint}":
                raise RuntimeError("wrong source, type or mount target")
            actual_options = subprocess.check_output(["findmnt", "-rn", "-M", str(mountpoint), "-o", "OPTIONS"], text=True).strip()
            record["actual_mount_options"] = actual_options
            if ("nodev" in actual_options.split(",")) == args.allow_dev:
                raise RuntimeError("mounted device policy differs from explicit --allow-dev")
            started = time.monotonic()
            with (case_root / "check.log").open("w") as log:
                check_process = subprocess.Popen(command, cwd=args.xfstests, env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                record["check_exit_code"] = check_process.wait(timeout=args.timeout)
            record["seconds"] = time.monotonic() - started
            xml = results / "result.xml"
            record["xunit"] = str(xml)
            record["xunit_sha256"] = sha(xml)
            testcases = ET.parse(xml).getroot().findall(".//testcase")
            if len(testcases) != 1 or testcases[0].get("name") != test:
                raise RuntimeError("missing or unexpected xunit testcase")
            testcase = testcases[0]
            if testcase.find("error") is not None:
                raise RuntimeError("upstream xunit reports an execution error")
            failed, skipped = testcase.find("failure"), testcase.find("skipped")
            record["status"] = "FAIL" if failed is not None else "NOTRUN" if skipped is not None else "PASS"
            if failed is not None:
                record["failure"] = failed.attrib
            if skipped is not None:
                record["notrun"] = skipped.attrib
            if record["status"] == "PASS" and record["check_exit_code"] != 0:
                raise RuntimeError("check failed despite a passing testcase")
    except Exception as err:
        record["status"] = "HARNESS_ERROR"
        record["error"] = f"{type(err).__name__}: {err}"
    finally:
        stop_check(check_process)
        if mount_process is not None:
            # Upstream may already have unmounted the test filesystem. Let the
            # helper finish draining core (and the race runtime exit delay)
            # instead of signalling a process that is already exiting.
            if mount_process.poll() is None and mount_record(mountpoint):
                mount_process.terminate()
            try:
                record["helper_exit_code"] = mount_process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                # Unmount only if both mountpoint and unique source still match.
                if mount_record(mountpoint) == f"{source} fuse {mountpoint}":
                    subprocess.run(["fusermount3", "-u", str(mountpoint)], check=True, timeout=15)
                record["helper_exit_code"] = mount_process.wait(timeout=30)
            if record["helper_exit_code"] != 0:
                record["status"] = "HARNESS_ERROR"
                record["cleanup_error"] = "mount helper returned failure; inspect mount.log and helper-report.json"
        record["mount_remaining"] = mount_record(mountpoint)
        if record["mount_remaining"]:
            record["status"] = "HARNESS_ERROR"
            record["cleanup_error"] = "owned mount remains; no core or unrelated mount was forcibly closed"
        report = volume / "helper-report.json"
        if report.exists():
            record["helper_report"] = str(report)
            record["helper_report_sha256"] = sha(report)
        save(case_root / "case.json", record)
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xfstests", type=pathlib.Path, required=True, help="built upstream checkout, scripts unchanged")
    parser.add_argument("--mount-helper", type=pathlib.Path, required=True, help="pure Go build of scripts/xfstests-mount.go")
    parser.add_argument("--root", type=pathlib.Path, default=pathlib.Path("/data1"), help="existing parent; creates a fresh evidence child")
    parser.add_argument("--tests", nargs="+", required=True, help="explicit reviewed generic/NNN cases; no patterns")
    parser.add_argument("--engine", choices=("bbolt", "pebble"), default="bbolt")
    parser.add_argument("--timeout", type=int, default=120, help="seconds per case")
    parser.add_argument("--allow-dev", action="store_true", help="explicitly permit host device access in isolated test mounts")
    args = parser.parse_args()
    if args.timeout < 1 or len(set(args.tests)) != len(args.tests) or any(t not in ["generic/" + n for n in ALLOWED] for t in args.tests):
        parser.error("need positive timeout and unique explicitly allowed cases: " + ",".join("generic/" + n for n in ALLOWED))
    args.xfstests = args.xfstests.resolve(strict=True)
    args.mount_helper = args.mount_helper.resolve(strict=True)
    # Paths enter upstream shell configuration; keep that interface literal.
    for path in (args.root.resolve(strict=True), args.xfstests, args.mount_helper):
        if any(c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_./-" for c in str(path)):
            parser.error("paths must contain only letters, digits, _, ., / and -")
    for parent in (args.root.resolve(), *args.root.resolve().parents):
        if not parent.stat().st_mode & stat.S_IXOTH:
            parser.error("numeric UID permission helpers need searchable ancestors: " + str(parent))
    root = pathlib.Path(tempfile.mkdtemp(prefix="cpfs-xfstests-", dir=args.root))
    root.chmod(0o755)  # Permission helpers temporarily run under numeric UIDs.
    helper_digest = sha(args.mount_helper)
    report = {"kind": "compactfs-xfstests-metadata-v1", "completed": False, "argv": os.sys.argv, "root": str(root),
              "mount_helper": str(args.mount_helper), "mount_helper_sha256": helper_digest, "engine": args.engine, "allow_dev": args.allow_dev,
              "xfstests_head": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=args.xfstests, text=True).strip(),
              "limits": "Audited small TEST_DIR-only metadata selection, one fresh volume per case; no scratch device, formatting, recovery/crash tests or performance measurement. Mount helper uses production SDK, not the CLI executable.", "cases": []}
    print(root, flush=True)
    try:
        for test in args.tests:
            result = test_case(args, root, test, helper_digest)
            report["cases"].append(result)
            save(root / "report.json", report)
            print(test + ": " + result["status"], flush=True)
            if result["status"] == "HARNESS_ERROR":
                break
        report["completed"] = len(report["cases"]) == len(args.tests) and all(c["status"] != "HARNESS_ERROR" for c in report["cases"])
    except BaseException as err:
        report["interrupted"] = isinstance(err, KeyboardInterrupt)
        report["error"] = f"{type(err).__name__}: {err}"
        raise
    finally:
        report["counts"] = {status: sum(c["status"] == status for c in report["cases"]) for status in ("PASS", "FAIL", "NOTRUN", "HARNESS_ERROR")}
        save(root / "report.json", report)
    return 0 if report["completed"] and report["counts"]["FAIL"] == 0 else 1


if __name__ == "__main__":
    def terminate(_signal, _frame):
        raise KeyboardInterrupt("termination requested")
    signal.signal(signal.SIGTERM, terminate)
    raise SystemExit(main())
