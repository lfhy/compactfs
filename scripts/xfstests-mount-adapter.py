#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Private-namespace mount.fuse adapter for registered CPFS fstests volumes.

Nothing is installed by this program. The caller supplies a namespace-bound
registry and makes this file visible as mount.fuse only inside that namespace.
"""

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import uuid


CONFIG_KIND = "compactfs-xfstests-mount-adapter-v1"
VOLUME_KIND = "compactfs-xfstests-volume-v1"
CONFIG_ENV = "CPFS_XFSTESTS_ADAPTER_CONFIG"


class HarnessError(RuntimeError):
    pass


def load_json(path):
    with open(path, encoding="utf-8") as stream:
        return json.load(stream)


def canonical(path):
    if not isinstance(path, str) or not os.path.isabs(path):
        raise HarnessError("registry paths must be absolute")
    return str(Path(path).resolve(strict=True))


def namespace():
    return os.readlink("/proc/self/ns/mnt")


def parse_args(args):
    positional = []
    options = []
    index = 0
    while index < len(args):
        arg = args[index]
        if arg in ("-o", "--options"):
            index += 1
            if index == len(args):
                raise HarnessError("missing mount options")
            options.append(args[index])
        elif arg.startswith("-o") and len(arg) > 2:
            options.append(arg[2:])
        elif arg.startswith("--options="):
            options.append(arg.split("=", 1)[1])
        elif arg in ("-t", "--types"):
            index += 1
            if index == len(args) or args[index] != "fuse":
                raise HarnessError("only plain FSTYP=fuse is supported")
        elif arg in ("-n", "--no-mtab", "-v", "--verbose"):
            # We never modify mtab. Verbosity does not alter mount semantics.
            pass
        elif arg.startswith("-"):
            raise HarnessError("unsupported mount helper argument " + repr(arg))
        else:
            positional.append(arg)
        index += 1
    if len(positional) != 2:
        raise HarnessError("expected registered source and mountpoint")
    source, target = positional
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", source) or source in (".", ".."):
        raise HarnessError("source must be a simple registered tag")
    return source, canonical(target), ",".join(options)


def load_entry(source, target):
    config_path = os.environ.get(CONFIG_ENV)
    if not config_path:
        raise HarnessError("explicit " + CONFIG_ENV + " is required")
    config = load_json(canonical(config_path))
    if config.get("kind") != CONFIG_KIND or config.get("mount_namespace") != namespace():
        raise HarnessError("adapter config does not own this mount namespace")
    registry_dir = canonical(config.get("registry_dir"))
    entry = load_json(os.path.join(registry_dir, source + ".json"))
    if entry.get("source") != source or entry.get("engine") not in ("bbolt", "pebble", "native"):
        raise HarnessError("source or engine differs from registry")
    if type(entry.get("exclusive_metadata_cache")) is not bool:
        raise HarnessError("registered metadata cache policy must be a boolean")
    entry = dict(entry)
    for key in ("volume", "mountpoint", "mount_helper"):
        entry[key] = canonical(entry.get(key))
    if entry["mountpoint"] != target:
        raise HarnessError("mountpoint differs from registry")
    marker = load_json(os.path.join(entry["volume"], "volume.json"))
    expected = {"kind": VOLUME_KIND, "root": entry["volume"], "source": source,
                "engine": entry["engine"], "mountpoint": target,
                "exclusive_metadata_cache": entry["exclusive_metadata_cache"]}
    if marker != expected:
        raise HarnessError("volume marker differs from registered identity")
    with open(entry["mount_helper"], "rb") as stream:
        actual_sha = hashlib.file_digest(stream, "sha256").hexdigest() if hasattr(hashlib, "file_digest") else hashlib.sha256(stream.read()).hexdigest()
    if entry.get("helper_sha256") != actual_sha:
        raise HarnessError("mount helper SHA256 differs from registry")
    if not os.access(entry["mount_helper"], os.X_OK):
        raise HarnessError("registered mount helper is not executable")
    return entry


def decode_mount(value):
    return re.sub(r"\\([0-7]{3})", lambda match: chr(int(match.group(1), 8)), value)


def mount_at(target):
    matches = []
    with open("/proc/self/mountinfo", encoding="utf-8") as stream:
        for line in stream:
            before, after = line.rstrip("\n").split(" - ", 1)
            fields, filesystem = before.split(), after.split()
            if decode_mount(fields[4]) == target:
                matches.append({"target": target, "fstype": filesystem[0],
                                "source": decode_mount(filesystem[1]),
                                "options": fields[5]})
    if len(matches) > 1:
        raise HarnessError("stacked mounts at registered target")
    return matches[0] if matches else None


def exact_mount(mount, entry):
    return mount is None or (mount["source"] == entry["source"] and
                             mount["target"] == entry["mountpoint"] and mount["fstype"] == "fuse")


def process_identity(pid):
    with open("/proc/{}/stat".format(pid), encoding="utf-8") as stream:
        stat = stream.read()
    return {"pid": pid, "process_start_ticks": int(stat[stat.rfind(")") + 1:].split()[19]),
            "process_group": os.getpgid(pid)}


def write_record(path, record, first=False):
    encoded = json.dumps(record, indent=2, sort_keys=True) + "\n"
    if first:
        with open(path, "x", encoding="utf-8") as stream:
            stream.write(encoded)
        return
    temporary = str(path) + ".tmp"
    with open(temporary, "x", encoding="utf-8") as stream:
        stream.write(encoded)
    os.replace(temporary, path)


def cleanup_failed(process, entry):
    # Touch only this invocation's child and exact registered mount. The runner
    # owns bounded force-detach/PGID cleanup if ordinary unmount cannot drain.
    try:
        mounted = mount_at(entry["mountpoint"])
        if mounted and exact_mount(mounted, entry):
            subprocess.run(["umount", "--", entry["mountpoint"]], timeout=3,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
    except (OSError, subprocess.TimeoutExpired, HarnessError):
        pass
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=3)


def mount_entry(entry, options, timeout=30):
    if mount_at(entry["mountpoint"]) is not None:
        raise HarnessError("registered mountpoint is already mounted")
    mounts = Path(entry["volume"]) / "mounts"
    mounts.mkdir(mode=0o700, exist_ok=True)
    if str(mounts.resolve(strict=True)) != str(mounts):
        raise HarnessError("volume mounts report directory must not be a symlink")
    generation = "mount-" + uuid.uuid4().hex
    report_dir = mounts / generation
    record_path = mounts / (generation + ".adapter.json")
    log_path = mounts / (generation + ".log")
    argv = [entry["mount_helper"], "--reuse", "--root", entry["volume"],
            "--source", entry["source"], "--engine", entry["engine"],
            "--mountpoint", entry["mountpoint"], "--mount-options", options,
            "--report-dir", str(report_dir)]
    if entry["exclusive_metadata_cache"]:
        argv.append("--exclusive-metadata-cache")
    record = {"kind": CONFIG_KIND, "completed": False, "source": entry["source"],
              "mountpoint": entry["mountpoint"], "mount_namespace": namespace(),
              "argv": argv, "mount_options_requested": options,
              "exclusive_metadata_cache": entry["exclusive_metadata_cache"],
              "report_dir": str(report_dir), "log": str(log_path)}
    write_record(record_path, record, first=True)
    process = None
    try:
        with open(log_path, "x", encoding="utf-8") as log:
            # Inherit check's process group/session so timeout cleanup owns the
            # remount helper too; never daemonize or create a new session here.
            process = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        record.update(process_identity(process.pid))
        write_record(record_path, record)
        deadline = time.monotonic() + timeout
        ready_path = report_dir / "ready.json"
        while not ready_path.exists():
            if process.poll() is not None:
                raise HarnessError("mount helper exited {}: see {}".format(process.returncode, log_path))
            if time.monotonic() >= deadline:
                raise HarnessError("mount helper readiness timed out: see " + str(log_path))
            time.sleep(0.02)
        ready = load_json(ready_path)
        for key in ("pid", "process_start_ticks", "process_group", "mount_namespace", "source", "mountpoint"):
            if ready.get(key) != record[key]:
                raise HarnessError("mount helper ready identity differs for " + key)
        if ready.get("binary_sha256") != entry["helper_sha256"]:
            raise HarnessError("running mount helper SHA256 differs from registry")
        if ready.get("exclusive_metadata_cache") is not entry["exclusive_metadata_cache"]:
            raise HarnessError("mount helper metadata cache policy differs from registry")
        mounted = mount_at(entry["mountpoint"])
        if mounted is None or not exact_mount(mounted, entry):
            raise HarnessError("actual source, type or target differs from registry")
        if process.poll() is not None:
            raise HarnessError("mount helper exited before adapter completed")
        record["completed"] = True
        record["actual_mount"] = mounted
        write_record(record_path, record)
    except BaseException as error:
        record["error"] = str(error)
        write_record(record_path, record)
        if process is not None:
            cleanup_failed(process, entry)
        raise


def main(args=None):
    try:
        source, target, options = parse_args(sys.argv[1:] if args is None else args)
        entry = load_entry(source, target)
        mount_entry(entry, options)
        return 0
    except (OSError, ValueError, HarnessError) as error:
        print("harness: " + str(error), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
