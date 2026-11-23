#!/usr/bin/env python3
"""Real two-mount cache-consistency acceptance harness.

The default invocation is a dry plan.  ``--execute`` requires an explicit
clean Git source root and builds the product in the owned work root, also
checking its ``go version -m`` VCS stamp against HEAD.  It
then creates a fresh /tmp volume, starts one Gateway, one independent Auth,
three Meta Raft voters and three RF3 Data processes, followed by two foreground
strict FUSE mounts.  Two independent helper subprocesses issue the workload,
one per mount.

The workload does not use TTL waits.  A mutation is fsynced by one helper and
the other helper is commanded immediately to fstat/pread the old FD or a fresh
path.  Barrier files coordinate only concurrent append/window operations, and
their evidence requires overlapping helper write syscall intervals.  Full-file
SHA-256 readback with stable before/after stat is the authoritative payload
check.  RF3 root inventory is observational only.

Every spawned process is registered before it is inspected and remains unreaped
until its verified process group is empty, preventing PID/PGID reuse from
directing cleanup at a foreign process. A process that creates a new session
escapes the group check.
"""

from __future__ import annotations

import argparse
import base64
import errno
import hashlib
import json
import mmap
import os
from pathlib import Path
import queue
import re
import secrets
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.error
import urllib.request

SCHEMA = "compactfs-cache-consistency/1"
MIB = 1 << 20
DEFAULT_BARRIER_SECONDS = 120.0
BENCHMARK_MARKERS = (
    "compare-old-singlewriter.py",
    "benchmark-multiwriter.py",
    "cpfs-oldcmp-formal",
    "compactfs-multiwriter-client",
)
FORBIDDEN_WORK_ROOTS = ("/data1", "/srv/compactfs-xfs/disk1")
MOUNT_FSTYPE = "fuse.compactfs"
MOUNT_SOURCE = "compactfs"
TERMINATION_SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
REQUIRED_CHECK_IDS = frozenset({
    "cluster-topology", "mount-mount-a-strict-config", "mount-mount-b-strict-config",
    "strict-mount-count", "helper-mount-a-helper-mount-identity",
    "helper-mount-b-helper-mount-identity", "initial-a-fresh-read",
    "old-fd-initial", "strict-direct-io-mmap-probe",
    "old-fd-fstat-after-external-write", "old-fd-pread-after-external-write",
    "fresh-read-after-external-write", "old-fd-fstat-after-truncate",
    "old-fd-eof-after-truncate", "old-fd-after-truncate", "fresh-read-after-truncate",
    "old-fd-after-extend", "old-fd-fstat-after-extend", "rename-old-name-missing",
    "rename-preserves-inode", "old-fd-after-rename", "renamed-fresh-read",
    "unlink-name-missing", "unlink-old-fd-nlink-zero", "old-fd-after-unlink",
    "recreate-new-inode-read", "recreate-does-not-redirect-old-fd", "old-fd-after-recreate",
    "recreate-b-readback", "append-seed-a", "append-seed-b", "append-old-fd-seed",
    "append-old-fd-fstat-immediate", "append-old-fd-pread-immediate",
    "append-race-overlap", "append-receipts", "append-atomic-record-boundaries",
    "append-old-fd-visible", "append-a-readback", "append-b-readback",
    "windows-seed-b", "distinct-window-overlap", "distinct-window-commit",
    "distinct-window-a-readback", "distinct-window-b-readback", "same-window-seed-b",
    "same-window-overlap", "same-window-outcome", "same-window-no-torn-payload",
})


class HarnessError(RuntimeError):
    pass


class HelperFailure(HarnessError):
    def __init__(self, helper, operation, response):
        self.helper = helper
        self.operation = operation
        self.response = response
        super().__init__(
            f"{helper}: {operation} failed: {response.get('error')} "
            f"(errno={response.get('errno')}, name={response.get('errno_name')})"
        )


def utc_now_nanoseconds():
    nanoseconds = time.time_ns()
    seconds, fraction = divmod(nanoseconds, 1_000_000_000)
    value = time.gmtime(seconds)
    return (
        f"{value.tm_year:04d}-{value.tm_mon:02d}-{value.tm_mday:02d}"
        f"T{value.tm_hour:02d}:{value.tm_min:02d}:{value.tm_sec:02d}"
        f".{fraction:09d}Z"
    )


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(MIB), b""):
            digest.update(block)
    return digest.hexdigest()


def git_text(source_root, *arguments, command_runner=None):
    git_env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    git_env["GIT_NO_REPLACE_OBJECTS"] = "1"
    git_env["GIT_CONFIG_NOSYSTEM"] = "1"
    git_env["GIT_ATTR_NOSYSTEM"] = "1"
    git_env["GIT_TERMINAL_PROMPT"] = "0"
    if command_runner is None:
        raise HarnessError("an owned command runner is required for Git inspection")
    # Git 2.52 can mistake the /dev/null config path for malformed config when
    # its stderr is also /dev/null. Use a real empty regular file so the
    # capture=False process path remains safe and functional.
    with tempfile.NamedTemporaryFile(
            mode="w", prefix="compactfs-empty-gitconfig-", delete=True
    ) as empty_config:
        empty_config.flush()
        git_env["GIT_CONFIG_GLOBAL"] = empty_config.name
        git_env["GIT_CONFIG_SYSTEM"] = empty_config.name
        command = [
            "git", "--no-optional-locks", "-C", str(source_root),
            "-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false",
            "-c", f"core.attributesFile={empty_config.name}", "-c", "gc.auto=0",
            *arguments,
        ]
        result = command_runner(command, timeout=60, env=git_env, check=False)
    if result.returncode:
        # Tool diagnostics may include inherited proxy credentials or URIs.
        raise HarnessError(f"git command failed in {source_root}: rc={result.returncode}")
    return result.stdout


def collect_source_state(source_root, *, command_runner=None):
    root = Path(source_root).resolve()
    if not root.exists() or not root.is_dir():
        raise HarnessError(f"source root does not exist or is not a directory: {root}")
    def git(*arguments):
        if command_runner is None:
            return git_text(root, *arguments)
        return git_text(root, *arguments, command_runner=command_runner)

    top = Path(git("rev-parse", "--show-toplevel").strip()).resolve()
    if top != root:
        raise HarnessError(f"source root must be the exact Git worktree root: {root} != {top}")
    head = git("rev-parse", "HEAD").strip()
    tree = git("rev-parse", "HEAD^{tree}").strip()
    porcelain = git(
        "status", "--porcelain=v1", "--untracked-files=all",
        "--ignore-submodules=none",
    )
    paths = porcelain.splitlines()
    return {
        "root": str(root),
        "head": head,
        "tree": tree,
        "porcelain": paths,
        "clean": not paths,
        "clean_command": "git status --porcelain (all untracked files included)",
    }


def parse_go_version_m(raw):
    lines = [line.rstrip() for line in raw.splitlines() if line.strip()]
    if not lines or " go" not in lines[0] or not lines[0].split(":", 1)[0]:
        raise HarnessError("go version -m returned no executable/version header")
    settings = {}
    for line in lines[1:]:
        stripped = line.strip()
        fields = stripped.split(None, 1)
        if len(fields) != 2 or fields[0] != "build":
            continue
        key, separator, value = fields[1].partition("=")
        if not separator:
            continue
        settings[key] = value
    result = {
        "header": lines[0],
        "build_settings": settings,
        "vcs": settings.get("vcs"),
        "revision": settings.get("vcs.revision"),
        "vcs_time": settings.get("vcs.time"),
        "modified": settings.get("vcs.modified"),
        "build_info_sha256": sha256_bytes(raw.encode()),
    }
    return result


def binary_provenance(binary_sha256, build_info, source):
    errors = []
    if not source.get("clean"):
        errors.append("source worktree is not clean")
    if build_info.get("vcs") != "git":
        errors.append("go build metadata has no Git VCS stamp")
    if build_info.get("revision") != source["head"]:
        errors.append(
            f"built revision {build_info.get('revision')!r} != source HEAD {source['head']!r}"
        )
    if build_info.get("modified") != "false":
        errors.append("go build metadata does not prove vcs.modified=false")
    if not binary_sha256:
        errors.append("binary SHA-256 is empty")
    return {
        "verified": not errors,
        "errors": errors,
        "binary_sha256": binary_sha256,
        "build_info": build_info,
        "binding": {
            "source_head": source["head"],
            "source_tree": source["tree"],
            "source_clean": source["clean"],
            "vcs_revision": build_info.get("revision"),
            "vcs_modified": build_info.get("modified"),
        },
    }


def intervals_overlap(first, second):
    try:
        first_start, first_finish = map(int, first)
        second_start, second_finish = map(int, second)
    except (TypeError, ValueError):
        return False
    return (
        first_start >= 0 and second_start >= 0
        and first_finish > first_start and second_finish > second_start
        and first_start < second_finish and second_start < first_finish
    )


def race_overlap_evidence(first, second, release):
    """Require overlap of actual write syscall envelopes, not fsync/barrier time."""
    evidence = {"release_monotonic_ns": release, "writers": [], "overlap": False}
    try:
        for response in (first, second):
            start = response["started_monotonic_ns"]
            finish = response["finished_monotonic_ns"]
            result = response["result"]
            calls = result["write_intervals_ns"]
            if type(start) is not int or type(finish) is not int or not calls:
                raise ValueError("missing helper or syscall timestamps")
            if not start < release < finish:
                raise ValueError("helper interval does not contain barrier release")
            for call in calls:
                if (len(call) != 2 or any(type(x) is not int for x in call)
                        or not release <= call[0] < call[1] <= finish):
                    raise ValueError("invalid syscall interval or clock order")
            evidence["writers"].append({"helper_interval_ns": [start, finish],
                                        "write_intervals_ns": calls})
        evidence["overlap"] = any(
            intervals_overlap(a, b)
            for a in evidence["writers"][0]["write_intervals_ns"]
            for b in evidence["writers"][1]["write_intervals_ns"]
        )
    except (KeyError, TypeError, ValueError) as error:
        evidence["error"] = str(error)
    return evidence


def mount_identity_mismatches(current, expected, *, require_source=True, require_fstype=True):
    if current is None or expected is None:
        return ["mount entry missing"]
    errors = []
    for key in ("mount_id", "mountpoint", "major_minor", "root"):
        if current.get(key) != expected.get(key):
            errors.append(f"{key}: {current.get(key)!r} != {expected.get(key)!r}")
    if require_source and current.get("source") != expected.get("source"):
        errors.append(f"source: {current.get('source')!r} != {expected.get('source')!r}")
    if require_fstype and current.get("fstype") != expected.get("fstype"):
        errors.append(f"fstype: {current.get('fstype')!r} != {expected.get('fstype')!r}")
    return errors


def verify_mount_owner(process, current, expected):
    errors = mount_identity_mismatches(current, expected)
    if current is None or current.get("fstype") != MOUNT_FSTYPE:
        errors.append("not the exact compactfs FUSE type")
    if current is None or current.get("source") != MOUNT_SOURCE:
        errors.append("not the exact compactfs FUSE source")
    if process is None or process.identity() is None:
        errors.append("recorded mount process is not alive")
    elif proc_argv(process.pid) != process.actual_argv:
        errors.append("recorded mount process argv changed")
    return errors


def deterministic_payload(seed, size):
    """Return repeatable incompressible bytes without relying on random()."""
    if isinstance(seed, str):
        seed = seed.encode()
    if not isinstance(seed, bytes) or not seed:
        raise ValueError("seed must be non-empty bytes or text")
    if not isinstance(size, int) or size < 0:
        raise ValueError("size must be a non-negative integer")
    output = bytearray(size)
    offset = 0
    counter = 0
    while offset < size:
        block = hashlib.sha256(seed + counter.to_bytes(8, "big")).digest()
        take = min(len(block), size - offset)
        output[offset:offset + take] = block[:take]
        offset += take
        counter += 1
    return bytes(output)


def append_record(worker, record, size):
    if not 0 <= worker <= 25 or not 64 <= size <= MIB:
        raise ValueError("invalid append worker or record size")
    body = bytearray([ord("A") + worker]) * size
    marker = f"[{worker}:{record}]".encode()
    if len(marker) > size:
        raise ValueError("append marker exceeds record")
    body[:len(marker)] = marker
    return bytes(body)


def parse_append_tail(tail, workers, records, record_size):
    expected_size = workers * records * record_size
    if len(tail) != expected_size:
        raise ValueError(f"append tail is {len(tail)} bytes, expected {expected_size}")
    seen = set()
    for index in range(workers * records):
        chunk = tail[index * record_size:(index + 1) * record_size]
        marker = re.match(rb"^\[([0-9]+):([0-9]+)\]", chunk)
        if not marker:
            raise ValueError(f"append record {index} has no marker")
        worker, record = int(marker.group(1)), int(marker.group(2))
        if (worker, record) in seen:
            raise ValueError(f"duplicate append record {worker}:{record}")
        if not (0 <= worker < workers and 0 <= record < records):
            raise ValueError(f"out-of-range append record {worker}:{record}")
        if chunk != append_record(worker, record, record_size):
            raise ValueError(f"torn append record {worker}:{record}")
        seen.add((worker, record))
    required = {(worker, record) for worker in range(workers) for record in range(records)}
    if seen != required:
        raise ValueError(f"append record set differs: missing={sorted(required - seen)}")
    return tail


def apply_patch(payload, offset, replacement):
    if offset < 0 or offset + len(replacement) > len(payload):
        raise ValueError("patch is outside payload")
    value = bytearray(payload)
    value[offset:offset + len(replacement)] = replacement
    return bytes(value)


def strict_mount_tokens(argv):
    values = [str(item) for item in argv]
    if values.count("--consistency") != 1 or values.count("--client-metadata-cache-ttl") != 1:
        return False
    if any(value.startswith("--consistency=") or value.startswith("--client-metadata-cache-ttl=")
           for value in values):
        return False
    if [value for value in values if value.startswith("--kernel-metadata-cache")] != [
        "--kernel-metadata-cache=false"
    ]:
        return False
    return (values[values.index("--consistency") + 1:values.index("--consistency") + 2] == ["strict"]
            and values[values.index("--client-metadata-cache-ttl") + 1:
                       values.index("--client-metadata-cache-ttl") + 2] == ["0"])


def missing_required_checks(checks):
    passed = {item.get("id") for item in checks if item.get("verdict") == "pass"}
    return sorted(REQUIRED_CHECK_IDS - passed)


def redact_argv(argv, secrets_to_hide=()):
    values = [str(item) for item in argv]
    hidden = {str(item) for item in secrets_to_hide if str(item)}
    result = []
    hide_next = False
    for value in values:
        if hide_next:
            result.append("<redacted>")
            hide_next = False
            continue
        if value == "--mesh-key":
            result.append(value)
            hide_next = True
            continue
        result.append("<redacted>" if value in hidden else value)
    return result


def parse_proc_stat(raw):
    close = raw.rfind(")")
    if close < 1:
        raise ValueError("invalid /proc stat")
    prefix = raw[:raw.find("(")].strip()
    fields = raw[close + 2:].split()
    if len(fields) <= 21:
        raise ValueError("short /proc stat")
    return {
        "pid": int(prefix),
        "state": fields[0],
        "ppid": int(fields[1]),
        "pgid": int(fields[2]),
        "starttime": int(fields[19]),
        "rss_bytes": int(fields[21]) * os.sysconf("SC_PAGE_SIZE"),
    }


def proc_identity(pid):
    return parse_proc_stat(Path(f"/proc/{pid}/stat").read_text())


def proc_argv(pid):
    body = Path(f"/proc/{pid}/cmdline").read_bytes()
    values = body.split(b"\0")
    if values and values[-1] == b"":
        values.pop()
    return [value.decode(errors="surrogateescape") for value in values]


def process_group_members(pgid):
    result = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            identity = proc_identity(int(entry.name))
        except (FileNotFoundError, ProcessLookupError, ValueError, IndexError):
            continue
        if identity["pgid"] == pgid:
            result.append(identity["pid"])
    return sorted(result)


def ancestor_pids(pid=None):
    current = int(pid or os.getpid())
    result = set()
    while current > 0 and current not in result:
        result.add(current)
        try:
            current = proc_identity(current)["ppid"]
        except (FileNotFoundError, ProcessLookupError, ValueError):
            break
    return result


def active_benchmark_conflicts(process_table, excluded_pids=()):
    excluded = set(int(item) for item in excluded_pids)
    conflicts = []
    for line in process_table.splitlines():
        fields = line.strip().split(None, 1)
        if len(fields) != 2 or not fields[0].isdigit():
            continue
        pid, command = int(fields[0]), fields[1]
        if pid in excluded:
            continue
        matches = [marker for marker in BENCHMARK_MARKERS if marker in command]
        if matches:
            # Never record a live process argv: it may contain credentials.
            conflicts.append({"pid": pid, "matched_markers": matches})
    return conflicts


def validate_protected_path(path, label):
    resolved = Path(path).resolve()
    if resolved == Path("/") or str(resolved) == "":
        raise ValueError(f"{label} cannot be /")
    # Without mountinfo, bind aliases cannot be excluded safely.
    try:
        mounts = mountinfo_entries()
    except OSError as error:
        raise ValueError(f"mountinfo is unavailable; {label} cannot be proven safe") from error

    def backing_location(candidate):
        candidate = Path(os.path.abspath(candidate))
        containing = None
        for entry in mounts:
            mountpoint = Path(entry["mountpoint"])
            if candidate == mountpoint or mountpoint in candidate.parents:
                if containing is None or len(mountpoint.parts) > len(
                        Path(containing["mountpoint"]).parts):
                    containing = entry
        if containing is None:
            return None
        relative = candidate.relative_to(Path(containing["mountpoint"]))
        backing = os.path.normpath(os.path.join(containing["root"], str(relative)))
        return containing["major_minor"], Path(backing)

    for forbidden in FORBIDDEN_WORK_ROOTS:
        denied_paths = [Path(os.path.abspath(forbidden))]
        try:
            denied_paths.append(Path(forbidden).resolve(strict=False))
        except (OSError, RuntimeError):
            pass
        for denied in dict.fromkeys(denied_paths):
            if resolved == denied or denied in resolved.parents:
                raise ValueError(f"{label} is under protected storage: {denied}")
            if denied.exists() and os.path.ismount(denied) and resolved.exists():
                if resolved.stat().st_dev == denied.stat().st_dev:
                    raise ValueError(f"{label} is on protected storage device: {denied}")
            # A bind-mounted alias may have a different pathname but the same
            # backing device. Be conservative when the protected root is itself
            # a mount; never touch any other view of that device.
            denied_backing = backing_location(denied)
            resolved_backing = backing_location(resolved)
            if (denied_backing is not None and resolved_backing is not None
                    and denied_backing[0] == resolved_backing[0]
                    and (denied_backing[1] == resolved_backing[1]
                         or denied_backing[1] in resolved_backing[1].parents)):
                raise ValueError(
                    f"{label} aliases protected storage through a mount: {denied}"
                )
    return resolved


def validate_work_root(path):
    candidate = Path(path)
    if ".." in candidate.parts:
        raise ValueError("work root cannot contain '..' path aliases")
    if not candidate.is_absolute():
        candidate = Path.cwd() / candidate
    candidate = Path(os.path.abspath(candidate))
    mounts = mountinfo_entries()
    mount_counts = {}
    for entry in mounts:
        mount_counts[entry["mountpoint"]] = mount_counts.get(entry["mountpoint"], 0) + 1
    # Before filesystem lookup, reject lexical paths at or below any existing
    # FUSE mount. Reject symlink components as well so path resolution cannot
    # unexpectedly traverse a FUSE alias. mountinfo is only this namespace's
    # snapshot; hidden overlay backing and concurrent remounts are not proven.
    for entry in mounts:
        mountpoint = Path(entry["mountpoint"])
        if (candidate == mountpoint or mountpoint in candidate.parents) \
                and mount_counts[entry["mountpoint"]] > 1:
            raise ValueError(f"work root is under an ambiguous stacked mount: {mountpoint}")
        if (entry["fstype"] == "fuse" or entry["fstype"].startswith("fuse.")) and (
                candidate == mountpoint or mountpoint in candidate.parents):
            raise ValueError(f"work root is on an existing FUSE mount: {mountpoint}")
    for component in reversed((candidate, *candidate.parents)):
        try:
            if stat.S_ISLNK(os.lstat(component).st_mode):
                raise ValueError(f"work root contains symlink component: {component}")
        except FileNotFoundError:
            break
    resolved = validate_protected_path(candidate, "work root")
    if not resolved.exists() or not resolved.is_dir():
        raise ValueError(f"work root does not exist or is not a directory: {resolved}")
    return resolved


def decode_mount_path(value):
    return re.sub(r"\\([0-7]{3})", lambda match: chr(int(match.group(1), 8)), value)


def mountinfo_entries(target=None):
    entries = []
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        fields = line.split()
        if len(fields) < 10 or "-" not in fields:
            continue
        point = decode_mount_path(fields[4])
        separator = fields.index("-")
        if separator + 2 >= len(fields):
            continue
        entry = {
            "mount_id": int(fields[0]),
            "parent_id": int(fields[1]),
            "major_minor": fields[2],
            "root": decode_mount_path(fields[3]),
            "mountpoint": point,
            "options": fields[5],
            "optional": fields[6:separator],
            "fstype": fields[separator + 1],
            "source": fields[separator + 2],
            "super_options": fields[separator + 3:],
            "raw": line,
        }
        if target is None or point == str(Path(target).resolve()):
            entries.append(entry)
    return entries


def exact_mount(target):
    entries = mountinfo_entries(target)
    if len(entries) > 1:
        raise HarnessError(f"multiple mountinfo entries at {target}: {entries}")
    return entries[0] if entries else None


def wait_until(label, predicate, watched=(), timeout=180.0):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        for process in watched:
            if process.poll() is not None:
                raise HarnessError(
                    f"{label}: owned process {getattr(process, 'name', process.pid)} "
                    f"exited rc={process.poll()}"
                )
        try:
            value = predicate()
            if value:
                return value
        except (OSError, ValueError, json.JSONDecodeError, urllib.error.URLError) as error:
            last_error = repr(error)
        time.sleep(0.05)
    raise HarnessError(f"{label}: timeout; last={last_error}")


def read_json_url(url, timeout=2.0, headers=None):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    request = urllib.request.Request(url, headers=headers or {})
    with opener.open(request, timeout=timeout) as response:
        return json.load(response)


def http_ok(url, timeout=2.0):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(url, timeout=timeout) as response:
        return response.status == 200


def free_port(used):
    for _ in range(1000):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            value = sock.getsockname()[1]
        if value not in used:
            used.add(value)
            return value
    raise HarnessError("unable to allocate a unique loopback port")


def write_json_new(path, value):
    path = Path(os.path.abspath(path))
    if not path.name:
        raise HarnessError(f"report path has no file name: {path}")
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        directory_fd = os.open(path.parent, flags)
    except OSError as error:
        raise HarnessError(f"cannot pin report directory {path.parent}: {error}") from error
    temporary_name = f".{path.name}.{os.getpid()}.{secrets.token_hex(4)}.tmp"
    descriptor = None
    try:
        descriptor = os.open(
            temporary_name,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
            0o600,
            dir_fd=directory_fd,
        )
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            descriptor = None
            json.dump(value, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary_name, path.name, src_dir_fd=directory_fd,
                    dst_dir_fd=directory_fd, follow_symlinks=False)
        except FileExistsError as error:
            raise HarnessError(f"refusing to replace existing report: {path}") from error
        os.fsync(directory_fd)
    finally:
        if descriptor is not None:
            os.close(descriptor)
        try:
            os.unlink(temporary_name, dir_fd=directory_fd)
        except FileNotFoundError:
            pass
        os.close(directory_fd)


class OwnedGroup:
    """Keep the leader unreaped until its entire owned process group is gone.

    A live or zombie unreaped child pins its PID/PGID. Never signal a numeric
    group after reaping that anchor, or when its identity cannot be proven.
    Descendants that create a new session are outside this check's scope.
    """
    @staticmethod
    def require_child_ownership():
        if signal.getsignal(signal.SIGCHLD) != signal.SIG_DFL:
            raise HarnessError("SIGCHLD must use the default handler to retain child ownership")

    def adopt(self, process, register):
        self.process = process
        self.pid = process.pid
        self.pgid = self.pid
        self.starttime = None
        self.finished = False
        self.final_members = None
        register(self)  # ownership precedes every /proc/readiness check
        self.identity()

    def identity(self):
        if self.finished:
            return None
        try:
            value = proc_identity(self.pid)
        except (OSError, ValueError, IndexError) as error:
            raise HarnessError(f"{self.name}: leader identity unavailable; refusing group signal") from error
        if value["pid"] != self.pid or value["pgid"] != self.pgid:
            raise HarnessError(f"{self.name}: leader identity changed; refusing group signal")
        if self.starttime is None:
            self.starttime = value["starttime"]
        elif value["starttime"] != self.starttime:
            raise HarnessError(f"{self.name}: leader identity changed; refusing group signal")
        return value

    def poll(self):
        if self.finished:
            return self.process.returncode
        return 0 if self.identity()["state"] in ("Z", "X") else None

    def group_members(self):
        if self.finished:
            return []
        self.identity()
        return process_group_members(self.pgid)

    def wait_for_exit(self, timeout):
        deadline = time.monotonic() + timeout
        while self.poll() is None:
            if time.monotonic() >= deadline:
                raise subprocess.TimeoutExpired(self.name, timeout)
            time.sleep(0.02)

    def finish_group(self, force_kill=False, grace=20.0, kill_grace=3.0):
        """Stop this verified group and reap only after no other member remains."""
        if self.finished:
            return []
        errors = []
        try:
            identity = self.identity()
            members = self.group_members()
            if identity["state"] not in ("Z", "X") or any(p != self.pid for p in members):
                self.identity()
                os.killpg(self.pgid, signal.SIGKILL if force_kill else signal.SIGTERM)
                deadline = time.monotonic() + grace
                while time.monotonic() < deadline:
                    identity = self.identity()
                    members = self.group_members()
                    if identity["state"] in ("Z", "X") and not any(
                            p != self.pid for p in members):
                        break
                    time.sleep(0.02)
                else:
                    self.identity()
                    os.killpg(self.pgid, signal.SIGKILL)
                    deadline = time.monotonic() + kill_grace
                    while time.monotonic() < deadline:
                        identity = self.identity()
                        members = self.group_members()
                        if identity["state"] in ("Z", "X") and not any(
                                p != self.pid for p in members):
                            break
                        time.sleep(0.02)
            identity = self.identity()
            members = self.group_members()
            self.final_members = members
            if identity["state"] not in ("Z", "X") or any(p != self.pid for p in members):
                errors.append(f"{self.name}: owned group remains or cannot be reaped: {members}")
            else:
                self.process.wait(timeout=0.5)
                self.finished = True
        except (Exception, KeyboardInterrupt) as error:
            errors.append(f"{self.name}: group cleanup unproven: {error!r}")
        return errors


class OwnedProcess(OwnedGroup):
    def __init__(self, name, argv, log_path, env, register):
        if not callable(register):
            raise ValueError("owned process registration callback is required")
        self.name = name
        self.argv = [str(item) for item in argv]
        self.log_path = Path(log_path)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self.log = open(self.log_path, "ab", buffering=0)
        try:
            self.require_child_ownership()
            process = subprocess.Popen(
                self.argv,
                stdin=subprocess.DEVNULL,
                stdout=self.log,
                stderr=subprocess.STDOUT,
                env=env,
                start_new_session=True,
            )
        except BaseException:
            self.log.close()
            raise
        self.adopt(process, register)
        self.actual_argv = proc_argv(self.pid)
        if self.actual_argv != self.argv:
            raise HarnessError(f"{name}: actual process argv differs from requested argv")
        self.stopped = False

    def terminate(self, force_kill=False):
        errors = self.finish_group(
            force_kill=force_kill, grace=3.0 if force_kill else 20.0
        )
        self.stopped = self.finished
        if self.finished and not self.log.closed:
            self.log.close()
        return errors


class OwnedCommand(OwnedGroup):
    def __init__(self, argv, cwd, env, temporary_directory, register, capture=True):
        if not callable(register):
            raise ValueError("owned command registration callback is required")
        self.name = "short-command"
        if capture:
            self.stdout = tempfile.TemporaryFile(mode="w+b", dir=temporary_directory)
            try:
                self.stderr = tempfile.TemporaryFile(mode="w+b", dir=temporary_directory)
            except BaseException:
                self.stdout.close()
                raise
            stdout, stderr = self.stdout, self.stderr
        else:
            self.stdout = self.stderr = None
            stdout = stderr = subprocess.DEVNULL
        try:
            self.require_child_ownership()
            process = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                                       stdout=stdout, stderr=stderr,
                                       start_new_session=True)
        except BaseException:
            if self.stdout is not None:
                self.stdout.close()
                self.stderr.close()
            raise
        self.adopt(process, register)

    def output(self):
        if self.stdout is None:
            return "", ""
        self.stdout.seek(0)
        self.stderr.seek(0)
        maximum = 4 * MIB
        stdout = self.stdout.read(maximum + 1)
        stderr = self.stderr.read(maximum + 1)
        return (stdout[:maximum].decode("utf-8", errors="replace")
                + ("\n<truncated>" if len(stdout) > maximum else ""),
                stderr[:maximum].decode("utf-8", errors="replace")
                + ("\n<truncated>" if len(stderr) > maximum else ""))

    def close_streams(self):
        if self.stdout is not None:
            self.stdout.close()
            self.stderr.close()


class HelperProcess(OwnedGroup):
    def __init__(self, name, mount, barrier_root, log_path, env, register):
        if not callable(register):
            raise ValueError("owned helper registration callback is required")
        self.name = name
        self.mount = str(mount)
        self.barrier_root = str(barrier_root)
        self.log = open(log_path, "ab", buffering=0)
        self.argv = [
            sys.executable, "-B", str(Path(__file__).resolve()), "--helper", "--name", name,
            "--mount", self.mount, "--barrier-root", self.barrier_root,
        ]
        try:
            self.require_child_ownership()
            process = subprocess.Popen(
                self.argv,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=self.log,
                text=True,
                bufsize=1,
                env=env,
                start_new_session=True,
            )
        except BaseException:
            self.log.close()
            raise
        self.next_id = 0
        self.ready = None
        self.adopt(process, register)
        self.responses = queue.Queue()
        self.reader = threading.Thread(target=self._read_stdout, daemon=True)
        self.reader.start()
        self.ready = self._receive(10.0)
        if self.ready.get("event") != "ready":
            raise HarnessError(f"{name}: invalid helper ready event: {self.ready}")
        actual_argv = proc_argv(self.pid)
        if actual_argv != self.argv:
            raise HarnessError(f"{name}: actual helper argv differs from requested argv")
        self.ready["pid"] = self.pid
        self.ready["starttime"] = self.starttime
        self.ready["pgid"] = self.pgid
        self.ready["argv"] = redact_argv(actual_argv)
    def _read_stdout(self):
        try:
            for line in self.process.stdout:
                try:
                    self.responses.put(json.loads(line))
                except json.JSONDecodeError as error:
                    self.responses.put({"event": "protocol-error", "error": repr(error), "line": line})
            # Never reap the leader from the reader thread: it pins its PGID.
            self.responses.put({"event": "eof"})
        except Exception as error:
            self.responses.put({"event": "reader-error", "error": repr(error)})

    def _receive(self, timeout):
        try:
            value = self.responses.get(timeout=timeout)
        except queue.Empty as error:
            raise HarnessError(f"{self.name}: helper response timeout") from error
        if value.get("event") in ("eof", "reader-error", "protocol-error"):
            raise HarnessError(f"{self.name}: helper protocol failure: {value}")
        return value

    def send(self, operation, **arguments):
        self.next_id += 1
        request_id = self.next_id
        request = {"id": request_id, "op": operation, **arguments}
        try:
            self.process.stdin.write(json.dumps(request, separators=(",", ":")) + "\n")
            self.process.stdin.flush()
        except (BrokenPipeError, OSError) as error:
            raise HarnessError(f"{self.name}: helper stdin closed: {error}") from error
        return request_id

    def receive(self, request_id, operation, timeout=120.0):
        response = self._receive(timeout)
        if response.get("id") != request_id:
            raise HarnessError(
                f"{self.name}: response id {response.get('id')} != {request_id}: {response}"
            )
        if not response.get("ok"):
            raise HelperFailure(self.name, operation, response)
        return response

    def call(self, operation, timeout=120.0, **arguments):
        request_id = self.send(operation, **arguments)
        return self.receive(request_id, operation, timeout=timeout)

    def close(self):
        errors = []
        try:
            existing_exit = self.poll()
            if existing_exit is not None:
                errors.append(f"{self.name}: exited before owned shutdown rc={existing_exit}")
            elif self.ready is not None:
                try:
                    request_id = self.send("shutdown")
                    self.receive(request_id, "shutdown", timeout=20)
                except Exception as error:
                    errors.append(f"{self.name}: shutdown: {error}")
                try:
                    self.wait_for_exit(timeout=20)
                except subprocess.TimeoutExpired:
                    errors.append(f"{self.name}: did not exit after shutdown")
            errors.extend(self.finish_group(grace=3.0))
        finally:
            if self.finished and self.process.stdin:
                self.process.stdin.close()
            reader = getattr(self, "reader", None)
            if self.finished and reader is not None:
                reader.join(timeout=0.5)
            if self.finished and self.process.stdout:
                if reader is not None and reader.is_alive():
                    errors.append(f"{self.name}: output reader did not finish; possible escaped holder")
                else:
                    self.process.stdout.close()
            if self.finished and not self.log.closed:
                self.log.close()
        return errors


class HelperEngine:
    def __init__(self, name, mount, barrier_root):
        self.name = name
        self.mount = Path(mount).resolve()
        self.barrier_root = Path(barrier_root).resolve()
        self.handles = {}
        self.next_handle = 1

    def _path(self, name):
        value = Path(str(name))
        if value.is_absolute() or len(value.parts) != 1 or value.name in (".", ".."):
            raise ValueError("helper paths must be one relative file name")
        path = (self.mount / value.name).resolve()
        if path.parent != self.mount:
            raise ValueError("helper path escapes owned mount")
        return path

    def _barrier(self, name):
        value = Path(str(name))
        if value.is_absolute() or ".." in value.parts or not value.parts:
            raise ValueError("barrier must be a relative path")
        path = (self.barrier_root / value).resolve()
        if self.barrier_root not in path.parents and path != self.barrier_root:
            raise ValueError("barrier escapes owned root")
        return path

    @staticmethod
    def _stat_fields(info):
        return {
            "dev": int(info.st_dev),
            "ino": int(info.st_ino),
            "size": int(info.st_size),
            "nlink": int(info.st_nlink),
            "mode": oct(info.st_mode),
            "mtime_ns": int(info.st_mtime_ns),
            "ctime_ns": int(info.st_ctime_ns),
        }

    def _fd(self, handle):
        try:
            return self.handles[str(handle)]
        except KeyError as error:
            raise ValueError(f"unknown handle {handle}") from error

    def _pread(self, descriptor, length, offset):
        chunks = []
        remaining = int(length)
        cursor = int(offset)
        while remaining > 0:
            block = os.pread(descriptor, min(remaining, MIB), cursor)
            if not block:
                break
            chunks.append(block)
            cursor += len(block)
            remaining -= len(block)
        return b"".join(chunks)

    def _pwrite(self, descriptor, data, offset, intervals=None):
        written = 0
        while written < len(data):
            started = time.monotonic_ns()
            count = os.pwrite(descriptor, data[written:], int(offset) + written)
            finished = time.monotonic_ns()
            if intervals is not None:
                intervals.append([started, finished])
            if count <= 0:
                raise OSError(errno.EIO, "short pwrite")
            written += count
        return written

    def _open(self, arguments):
        path = self._path(arguments["path"])
        access = arguments.get("access", "read")
        access_flags = {
            "read": os.O_RDONLY,
            "write": os.O_WRONLY,
            "rw": os.O_RDWR,
        }
        if access not in access_flags:
            raise ValueError("access must be read, write or rw")
        flags = access_flags[access]
        if arguments.get("create"):
            flags |= os.O_CREAT
        if arguments.get("exclusive"):
            flags |= os.O_EXCL
        if arguments.get("truncate"):
            flags |= os.O_TRUNC
        if arguments.get("append"):
            flags |= os.O_APPEND
        descriptor = os.open(path, flags, 0o600)
        handle = f"fh-{self.next_handle}"
        self.next_handle += 1
        self.handles[handle] = descriptor
        return {"handle": handle, **self._stat_fields(os.fstat(descriptor))}

    def _wait_file(self, path, timeout=DEFAULT_BARRIER_SECONDS):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if path.exists():
                return
            time.sleep(0.002)
        raise TimeoutError(f"barrier timeout: {path}")

    def dispatch(self, operation, arguments):
        if operation == "open":
            return self._open(arguments)
        if operation == "close":
            handle = str(arguments["handle"])
            descriptor = self.handles.pop(handle)
            os.close(descriptor)
            return {"closed": handle}
        if operation == "fstat":
            return self._stat_fields(os.fstat(self._fd(arguments["handle"])))
        if operation == "stat":
            return self._stat_fields(os.stat(self._path(arguments["path"])))
        if operation == "pread":
            data = self._pread(self._fd(arguments["handle"]), arguments["length"], arguments["offset"])
            return {"bytes": len(data), "data": base64.b64encode(data).decode()}
        if operation == "read_full":
            if "handle" in arguments:
                descriptor = self._fd(arguments["handle"])
                before = os.fstat(descriptor)
                data = self._pread(descriptor, before.st_size, 0)
                after = os.fstat(descriptor)
            else:
                path = self._path(arguments["path"])
                descriptor = os.open(path, os.O_RDONLY)
                try:
                    before = os.fstat(descriptor)
                    data = self._pread(descriptor, before.st_size, 0)
                    after = os.fstat(descriptor)
                finally:
                    os.close(descriptor)
            before_fields = self._stat_fields(before)
            after_fields = self._stat_fields(after)
            return {
                "bytes": len(data),
                "sha256": sha256_bytes(data),
                "stat_before": before_fields,
                "stat_after": after_fields,
                "stable": before_fields == after_fields and len(data) == before.st_size,
            }
        if operation == "read_range":
            descriptor = os.open(self._path(arguments["path"]), os.O_RDONLY)
            try:
                data = self._pread(descriptor, arguments["length"], arguments["offset"])
            finally:
                os.close(descriptor)
            return {"bytes": len(data), "data": base64.b64encode(data).decode()}
        if operation == "write_at":
            data = base64.b64decode(arguments["data"], validate=True)
            descriptor = self._fd(arguments["handle"])
            count = self._pwrite(descriptor, data, arguments["offset"])
            if arguments.get("fsync", True):
                os.fsync(descriptor)
            return {"bytes": count, "sha256": sha256_bytes(data), "size": os.fstat(descriptor).st_size}
        if operation == "append_once":
            data = base64.b64decode(arguments["data"], validate=True)
            descriptor = os.open(self._path(arguments["path"]), os.O_WRONLY | os.O_APPEND)
            try:
                count = os.write(descriptor, data)
                if count != len(data):
                    raise OSError(errno.EIO, f"short append {count}/{len(data)}")
                os.fsync(descriptor)
                info = os.fstat(descriptor)
            finally:
                os.close(descriptor)
            return {"bytes": count, "sha256": sha256_bytes(data),
                    "stat": self._stat_fields(info)}
        if operation == "write_seed":
            payload = deterministic_payload(arguments["seed"], int(arguments["size"]))
            path = self._path(arguments["path"])
            flags = os.O_WRONLY | os.O_CREAT | (os.O_EXCL if arguments.get("exclusive") else 0)
            if arguments.get("truncate", True):
                flags |= os.O_TRUNC
            descriptor = os.open(path, flags, 0o600)
            try:
                self._pwrite(descriptor, payload, 0)
                if arguments.get("fsync", True):
                    os.fsync(descriptor)
                info = os.fstat(descriptor)
            finally:
                os.close(descriptor)
            return {
                "bytes": len(payload),
                "sha256": sha256_bytes(payload),
                "stat": self._stat_fields(info),
            }
        if operation == "truncate":
            size = int(arguments["size"])
            if "handle" in arguments:
                descriptor = self._fd(arguments["handle"])
                os.ftruncate(descriptor, size)
                if arguments.get("fsync", True):
                    os.fsync(descriptor)
                info = os.fstat(descriptor)
            else:
                path = self._path(arguments["path"])
                os.truncate(path, size)
                if arguments.get("fsync", True):
                    descriptor = os.open(path, os.O_RDWR)
                    try:
                        os.fsync(descriptor)
                    finally:
                        os.close(descriptor)
                info = os.stat(path)
            return {"stat": self._stat_fields(info)}
        if operation == "fsync":
            descriptor = self._fd(arguments["handle"])
            os.fsync(descriptor)
            return {"stat": self._stat_fields(os.fstat(descriptor))}
        if operation == "rename":
            source = self._path(arguments["source"])
            target = self._path(arguments["target"])
            os.rename(source, target)
            return {"source": source.name, "target": target.name}
        if operation == "unlink":
            path = self._path(arguments["path"])
            os.unlink(path)
            return {"path": path.name}
        if operation == "mmap_shared_probe":
            descriptor = self._fd(arguments["handle"])
            size = min(max(1, os.fstat(descriptor).st_size), 4096)
            try:
                mapping = mmap.mmap(descriptor, size, flags=mmap.MAP_SHARED,
                                    prot=mmap.PROT_READ | mmap.PROT_WRITE)
            except OSError as error:
                return {
                    "rejected": True,
                    "errno": error.errno,
                    "errno_name": errno.errorcode.get(error.errno),
                    "message": error.strerror or str(error),
                }
            mapping.close()
            return {"rejected": False}
        if operation == "append_race":
            path = self._path(arguments["path"])
            worker = int(arguments["worker"])
            records = int(arguments["records"])
            record_size = int(arguments["record_size"])
            descriptor = os.open(path, os.O_WRONLY | os.O_APPEND)
            try:
                ready = self._barrier(arguments["barrier"]) / f"ready-{worker}"
                ready.parent.mkdir(parents=True, exist_ok=True)
                with open(ready, "xb"):
                    pass
                self._wait_file(ready.parent / "start", float(arguments.get("timeout", DEFAULT_BARRIER_SECONDS)))
                receipts = []
                write_intervals = []
                write_started = time.monotonic_ns()
                for record in range(records):
                    body = append_record(worker, record, record_size)
                    started = time.monotonic_ns()
                    count = os.write(descriptor, body)
                    finished = time.monotonic_ns()
                    write_intervals.append([started, finished])
                    if count != len(body):
                        raise OSError(errno.EIO, f"short atomic append {count}/{len(body)}")
                    # FUSE WRITE replies do not contain the authoritative append
                    # offset; the kernel-local file position can be stale across
                    # mounts. Verify ordering/non-overlap from full readback.
                    receipts.append({"worker": worker, "record": record, "bytes": count})
                fsync_started = time.monotonic_ns()
                os.fsync(descriptor)
                fsync_finished = time.monotonic_ns()
                info = os.fstat(descriptor)
            finally:
                os.close(descriptor)
            return {"receipts": receipts, "stat": self._stat_fields(info),
                    "write_started_ns": write_started, "fsync_started_ns": fsync_started,
                    "fsync_finished_ns": fsync_finished, "write_intervals_ns": write_intervals}
        if operation == "window_race":
            path = self._path(arguments["path"])
            worker = int(arguments["worker"])
            payload = deterministic_payload(arguments["seed"], int(arguments["size"]))
            descriptor = os.open(path, os.O_RDWR)
            try:
                ready = self._barrier(arguments["barrier"]) / f"ready-{worker}"
                ready.parent.mkdir(parents=True, exist_ok=True)
                with open(ready, "xb"):
                    pass
                self._wait_file(ready.parent / "start", float(arguments.get("timeout", DEFAULT_BARRIER_SECONDS)))
                write_started = time.monotonic_ns()
                write_intervals = []
                self._pwrite(descriptor, payload, arguments["offset"], write_intervals)
                fsync_started = time.monotonic_ns()
                os.fsync(descriptor)
                fsync_finished = time.monotonic_ns()
                info = os.fstat(descriptor)
            finally:
                os.close(descriptor)
            return {"bytes": len(payload), "sha256": sha256_bytes(payload),
                    "stat": self._stat_fields(info), "write_started_ns": write_started,
                    "fsync_started_ns": fsync_started, "fsync_finished_ns": fsync_finished,
                    "write_intervals_ns": write_intervals}
        if operation == "shutdown":
            for descriptor in self.handles.values():
                try:
                    os.close(descriptor)
                except OSError:
                    pass
            self.handles.clear()
            return {"shutdown": True}
        raise ValueError(f"unknown helper operation: {operation}")


def helper_main(argv):
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--helper", action="store_true", required=True)
    parser.add_argument("--name", required=True)
    parser.add_argument("--mount", required=True)
    parser.add_argument("--barrier-root", required=True)
    args = parser.parse_args(argv)
    mount = exact_mount(args.mount)
    if mount is None:
        raise SystemExit(f"helper mount is not mounted: {args.mount}")
    engine = HelperEngine(args.name, args.mount, args.barrier_root)
    ready = {
        "event": "ready",
        "name": args.name,
        "mount": str(Path(args.mount).resolve()),
        "mountinfo": mount,
        "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        "exe": os.readlink(f"/proc/{os.getpid()}/exe"),
    }
    print(json.dumps(ready, separators=(",", ":")), flush=True)
    for line in sys.stdin:
        request = {}
        started_ns = time.monotonic_ns()
        try:
            request = json.loads(line)
            if not isinstance(request, dict):
                request = {}
                raise ValueError("helper request must be a JSON object")
            operation = str(request.get("op"))
            arguments = {key: value for key, value in request.items() if key not in ("id", "op")}
            result = engine.dispatch(operation, arguments)
            finished_ns = time.monotonic_ns()
            reply = {"id": request.get("id"), "ok": True, "result": result,
                     "started_monotonic_ns": started_ns,
                     "finished_monotonic_ns": finished_ns,
                     "finished_utc": utc_now_nanoseconds()}
        except OSError as error:
            reply = {"id": request.get("id"), "ok": False, "error": error.strerror or str(error),
                     "errno": error.errno, "errno_name": errno.errorcode.get(error.errno),
                     "started_monotonic_ns": started_ns,
                     "finished_monotonic_ns": time.monotonic_ns()}
        except Exception as error:
            reply = {"id": request.get("id"), "ok": False, "error": str(error),
                     "traceback": traceback.format_exc(),
                     "started_monotonic_ns": started_ns,
                     "finished_monotonic_ns": time.monotonic_ns()}
        print(json.dumps(reply, separators=(",", ":")), flush=True)
        if request.get("op") == "shutdown":
            return 0
    return 0


class ConsistencyRunner:
    def __init__(self, args, report):
        self.args = args
        self.report = report
        self.repo = Path(__file__).resolve().parent.parent
        self.source_root = (
            Path(args.source_root).resolve() if getattr(args, "source_root", None) else None
        )
        self.build_binary = bool(getattr(args, "build_binary", False))
        self.binary = (
            Path(args.binary).resolve() if getattr(args, "binary", None) else None
        )
        self.root = None
        self.env = None
        self.mesh_key = secrets.token_urlsafe(32)
        self.used_ports = set()
        self.processes = []
        self.short_commands = []
        self.short_cleanup_errors = []
        self.helpers = {}
        self.mounts = []
        self.commands = report["commands"]
        self.operations = report["operations"]
        self.checks = report["checks"]
        self.failures = report["failures"]
        self.gateway = None
        self.gateway_process = None
        self.meta_routes = []
        self.meta_ports = []
        self.data_ports = []
        self.meta_processes = []
        self.data_processes = []
        self.auth_process = None
        self.auth_port = None
        self.received_signals = []
        self.cleanup_in_progress = False
        self.ownership_transition = False
        self.before_mounts = mountinfo_entries()
        self.before_cpfs = [entry for entry in self.before_mounts
                            if entry["mountpoint"] == "/cpfs"]

    def handle_termination(self, signum, _frame):
        self.received_signals.append(int(signum))
        # A repeated signal during unwind must not abort the owned cleanup.
        if self.cleanup_in_progress or self.ownership_transition:
            return
        raise KeyboardInterrupt(f"received signal {signum}")

    def step(self, message):
        print(time.strftime("%H:%M:%S"), message, flush=True)

    def record_command(self, argv, cwd=None):
        value = [str(item) for item in argv]
        redacted = redact_argv(value, (self.mesh_key,))
        self.commands.append({
            "utc": utc_now_nanoseconds(),
            "cwd": str(cwd) if cwd is not None else None,
            "argv": redacted,
            "argv_sha256": sha256_bytes("\0".join(value).encode()),
        })
        return value

    def run_command(self, argv, timeout=120, check=True, cwd=None, env=None, capture=True):
        value = self.record_command(argv, cwd=cwd)
        command = None
        completed = False
        self.ownership_transition = True
        try:
            def register(owned):
                nonlocal command
                command = owned
                self.short_commands.append(owned)

            temporary_directory = validate_work_root(self.root if self.root is not None else "/tmp")
            OwnedCommand(value, cwd, env if env is not None else self.env,
                         temporary_directory, register, capture=capture)
            self.ownership_transition = False
            if self.received_signals and not self.cleanup_in_progress:
                raise KeyboardInterrupt(f"received signal {self.received_signals[-1]}")
            command.wait_for_exit(timeout)
            # Permit subprocess helpers to exit naturally, but do not treat a
            # command which left descendants running as a successful command.
            deadline = time.monotonic() + 0.3
            while any(pid != command.pid for pid in command.group_members()):
                if time.monotonic() >= deadline:
                    raise HarnessError("short command left running group descendants")
                time.sleep(0.02)
            completed = True
        finally:
            self.ownership_transition = False
            if command is not None:
                errors = command.finish_group(grace=3.0)
                self.short_cleanup_errors.extend(errors)
                if command.finished:
                    stdout, stderr = command.output()
                    command.close_streams()
                if errors and completed:
                    raise HarnessError("short command cleanup failed: " + "; ".join(errors))
        result = subprocess.CompletedProcess(value, command.process.returncode, stdout, stderr)
        if check and result.returncode:
            raise HarnessError(
                f"command failed: {redact_argv(value, (self.mesh_key,))}: "
                f"rc={result.returncode} (output omitted; may contain credentials)"
            )
        return result

    def start(self, name, argv, role, mount_item=None):
        value = self.record_command([str(self.binary)] + [str(item) for item in argv])
        # Defer catchable termination during the short handoff from Popen to
        # ownership registration. Do not block signals at the OS level: child
        # processes would inherit that mask across exec.
        self.ownership_transition = True
        try:
            def register(process):
                self.processes.append(process)
                if mount_item is not None:
                    mount_item["process"] = process

            process = OwnedProcess(name, value, self.root / f"{name}.log", self.env, register)
            item = {
                "name": name,
                "role": role,
                "pid": process.pid,
                "starttime": process.starttime,
                "pgid": process.pgid,
                "argv": redact_argv(process.actual_argv, (self.mesh_key,)),
                "argv_source": "/proc/<pid>/cmdline checked against Popen argv",
                "log": str(process.log_path),
            }
            self.report["owned_processes"].append(item)
        finally:
            self.ownership_transition = False
            if self.received_signals:
                raise KeyboardInterrupt(f"received signal {self.received_signals[-1]}")
        return process

    def helper_actor(self, helper):
        return {
            "name": helper.name,
            "pid": helper.pid,
            "starttime": helper.starttime,
            "pgid": helper.pgid,
            "mount": helper.mount,
            "argv": helper.ready.get("argv"),
        }

    def add_check(self, identifier, description, predicate, observed, actors=()):
        verdict = "pass" if predicate else "fail"
        value = {
            "id": identifier,
            "description": description,
            "verdict": verdict,
            "observed": observed,
            "actors": [self.helper_actor(actor) for actor in actors if actor is not None],
            "utc": utc_now_nanoseconds(),
        }
        self.checks.append(value)
        if not predicate:
            self.failures.append({"check": identifier, "description": description,
                                  "observed": observed})
            raise HarnessError(f"{identifier}: {description}: {observed}")
        return value

    def add_observation(self, identifier, description, observed):
        value = {
            "id": identifier,
            "description": description,
            "verdict": "observational",
            "required_for_pass": False,
            "observed": observed,
            "actors": [],
            "utc": utc_now_nanoseconds(),
        }
        self.checks.append(value)
        return value

    def sanitized_arguments(self, arguments):
        result = {}
        for key, value in arguments.items():
            if key == "data" and isinstance(value, str):
                try:
                    body = base64.b64decode(value, validate=True)
                    result["data"] = {"base64_bytes": len(body), "sha256": sha256_bytes(body)}
                except ValueError:
                    result["data"] = "<invalid-base64>"
            elif key == "seed" and isinstance(value, str):
                result[key] = {"sha256": sha256_bytes(value.encode())}
            else:
                result[key] = value
        return result

    def sanitized_result(self, result):
        value = dict(result)
        if isinstance(value.get("data"), str):
            body = base64.b64decode(value.pop("data"), validate=True)
            value["data_summary"] = {"bytes": len(body), "sha256": sha256_bytes(body)}
        return value

    def call_helper(self, helper, operation, timeout=120, **arguments):
        started = time.monotonic_ns()
        try:
            response = helper.call(operation, timeout=timeout, **arguments)
        except Exception as error:
            self.operations.append({
                "helper": helper.name, "pid": helper.pid, "starttime": helper.starttime,
                "mount": helper.mount, "operation": operation,
                "arguments": self.sanitized_arguments(arguments),
                "client_started_monotonic_ns": started,
                "client_finished_monotonic_ns": time.monotonic_ns(),
                "error": getattr(error, "response", repr(error)),
            })
            raise
        finished = time.monotonic_ns()
        self.operations.append({
            "helper": helper.name,
            "pid": helper.pid,
            "starttime": helper.starttime,
            "mount": helper.mount,
            "operation": operation,
            "arguments": self.sanitized_arguments(arguments),
            "client_started_monotonic_ns": started,
            "client_finished_monotonic_ns": finished,
            "helper_started_monotonic_ns": response.get("started_monotonic_ns"),
            "helper_finished_monotonic_ns": response.get("finished_monotonic_ns"),
            "result": self.sanitized_result(response["result"]),
            "finished_utc": response.get("finished_utc"),
        })
        return response["result"]

    def read_full(self, helper, *, path=None, handle=None):
        arguments = {}
        if path is not None:
            arguments["path"] = path
        if handle is not None:
            arguments["handle"] = handle
        return self.call_helper(helper, "read_full", **arguments)

    def assert_full(self, identifier, helper, expected, description, *, path=None, handle=None):
        result = self.read_full(helper, path=path, handle=handle)
        expected_sha = sha256_bytes(expected)
        stable = result.get("stable") is True
        passed = stable and result["bytes"] == len(expected) and result["sha256"] == expected_sha
        observed = {
            "source": {"path": path, "handle": handle},
            "expected_bytes": len(expected),
            "expected_sha256": expected_sha,
            "actual_bytes": result["bytes"],
            "actual_sha256": result["sha256"],
            "stat_before": result.get("stat_before"),
            "stat_after": result.get("stat_after"),
            "stable_during_read": stable,
            "authoritative_check": "full-file SHA-256 plus stable stat before/after",
        }
        return self.add_check(identifier, description, passed, observed, (helper,))

    def stat_helper(self, helper, *, path=None, handle=None):
        if path is not None:
            return self.call_helper(helper, "stat", path=path)
        return self.call_helper(helper, "fstat", handle=handle)

    def assert_path_missing(self, identifier, helper, path, description):
        started = time.monotonic_ns()
        try:
            result = helper.call("stat", path=path)
        except HelperFailure as error:
            finished = time.monotonic_ns()
            response = error.response
            self.operations.append({
                "helper": helper.name,
                "pid": helper.pid,
                "starttime": helper.starttime,
                "mount": helper.mount,
                "operation": "stat",
                "arguments": {"path": path},
                "started_monotonic_ns": started,
                "finished_monotonic_ns": finished,
                "error": response,
            })
            return self.add_check(
                identifier,
                description,
                response.get("errno") == errno.ENOENT,
                {"path": path, "errno": response.get("errno"),
                 "errno_name": response.get("errno_name"), "error": response.get("error")},
                (helper,),
            )
        raise HarnessError(
            f"{identifier}: path unexpectedly exists: {path}: {result}"
        )

    def backend_objects(self):
        roots = [self.root / f"data-{index}" / "objects" / "clusterdata" / "v1" / "objects"
                 for index in range(1, 4)]
        result = []
        sets = []
        for root in roots:
            files = [path for path in root.rglob("*") if path.is_file()] if root.exists() else []
            relative = {str(path.relative_to(root)): sha256_file(path) for path in files}
            sets.append(relative)
            result.append({
                "root": str(root),
                "files": len(files),
                "apparent_bytes": sum(path.stat().st_size for path in files),
                "object_inventory_sha256": sha256_bytes(
                    json.dumps(relative, sort_keys=True, separators=(",", ":")).encode()
                ),
            })
        return result, sets

    def observe_initial_rf3(self, expected):
        try:
            objects, sets = self.backend_objects()
        except (OSError, ValueError) as error:
            return self.add_observation(
                "initial-rf3-object-identity", "RF3 inventory unavailable; observational only",
                {"error": repr(error), "payload_correctness_proof": False},
            )
        same = len(sets) == 3 and all(value == sets[0] for value in sets[1:])
        enough = all(item["files"] >= 1 and item["apparent_bytes"] >= len(expected)
                     for item in objects)
        return self.add_observation(
            "initial-rf3-object-identity",
            "observational only: RF3 roots were sampled for identical object names and "
            "per-object SHA-256; this is not mapped to seed chunk bytes and is never "
            "payload-correctness proof. Full-file SHA-256 readback is authoritative.",
            {"data": objects, "identical_object_names_and_sha256": same,
             "nonempty_and_at_least_seed_bytes": enough,
             "payload_correctness_proof": False},
        )

    def receive_race_pair(self, helper_a, helper_b, barrier_name, request_a, request_b,
                          timeout=120):
        barrier = self.root / "barriers" / barrier_name
        if not barrier.is_dir():
            raise HarnessError(f"missing owned barrier directory: {barrier}")

        def ready():
            return ((barrier / "ready-0").exists() and (barrier / "ready-1").exists())

        wait_until(f"{barrier_name} helper ready", ready,
                   (helper_a, helper_b), 60)
        released = time.monotonic_ns()
        with open(barrier / "start", "xb"):
            pass
        response_a = helper_a.receive(request_a, "race-a", timeout=timeout)
        response_b = helper_b.receive(request_b, "race-b", timeout=timeout)
        for response in (response_a, response_b):
            if not isinstance(response.get("started_monotonic_ns"), int) \
                    or not isinstance(response.get("finished_monotonic_ns"), int):
                raise HarnessError("helper did not return monotonic start/finish timestamps")
        return response_a, response_b, released

    def run_append_race(self, helper_a, helper_b):
        seed = deterministic_payload("cache-consistency/append-seed/20261123", 65536)
        self.call_helper(helper_a, "write_seed", path="append.log",
                         seed="cache-consistency/append-seed/20261123",
                         size=len(seed), fsync=True)
        self.assert_full("append-seed-a", helper_a, seed, "A observes the append seed", path="append.log")
        self.assert_full("append-seed-b", helper_b, seed, "B observes the append seed", path="append.log")
        old_fd = self.call_helper(helper_a, "open", path="append.log", access="read")["handle"]
        self.assert_full(
            "append-old-fd-seed", helper_a, seed, "A old read FD observes the append seed",
            handle=old_fd,
        )
        single = deterministic_payload("cache-consistency/append-single/20261123", 32768)
        self.call_helper(helper_b, "append_once", path="append.log",
                         data=base64.b64encode(single).decode())
        seed += single
        single_stat = self.stat_helper(helper_a, handle=old_fd)
        self.add_check(
            "append-old-fd-fstat-immediate",
            "A old-FD fstat immediately observes B's completed O_APPEND extension",
            single_stat["size"] == len(seed),
            {"stat": single_stat, "expected_size": len(seed)}, (helper_a, helper_b),
        )
        self.assert_full("append-old-fd-pread-immediate", helper_a, seed,
                         "A old-FD pread immediately observes B's completed O_APPEND bytes",
                         handle=old_fd)
        workers, records, record_size = 2, 8, 65536
        arguments_a = {"path": "append.log", "worker": 0, "records": records,
                       "record_size": record_size, "barrier": "append-race"}
        arguments_b = {"path": "append.log", "worker": 1, "records": records,
                       "record_size": record_size, "barrier": "append-race"}
        (self.root / "barriers" / "append-race").mkdir(exist_ok=False)
        request_a = helper_a.send("append_race", **arguments_a)
        request_b = helper_b.send("append_race", **arguments_b)
        response_a, response_b, released = self.receive_race_pair(
            helper_a, helper_b, "append-race", request_a, request_b
        )
        result_a, result_b = response_a["result"], response_b["result"]
        overlap = race_overlap_evidence(response_a, response_b, released)
        self.add_check(
            "append-race-overlap",
            "the two independent O_APPEND writers had overlapping write syscall intervals "
            "after common release; a serialized run cannot pass",
            overlap["overlap"], overlap,
            (helper_a, helper_b),
        )
        receipts = result_a["receipts"] + result_b["receipts"]
        receipts.sort(key=lambda item: (item["worker"], item["record"]))
        receipts_ok = (len(receipts) == workers * records
                       and all(item["bytes"] == record_size for item in receipts)
                       and {(item["worker"], item["record"]) for item in receipts}
                       == {(worker, record) for worker in range(workers) for record in range(records)})
        self.add_check(
            "append-receipts",
            "two independent O_APPEND helpers returned 16 full-record writes after one "
            "common release; placement is verified from readback, not kernel-local offsets",
            receipts_ok,
            {"receipts": receipts, "release_monotonic_ns": released,
             "a_write_started_ns": result_a["write_started_ns"],
             "b_write_started_ns": result_b["write_started_ns"],
             "a_fsync_finished_ns": result_a["fsync_finished_ns"],
             "b_fsync_finished_ns": result_b["fsync_finished_ns"]},
            (helper_a, helper_b),
        )
        tail_size = workers * records * record_size
        tail = base64.b64decode(
            self.call_helper(helper_a, "read_range", path="append.log",
                             offset=len(seed), length=tail_size)["data"],
            validate=True,
        )
        try:
            parse_append_tail(tail, workers, records, record_size)
            parsed = True
            parse_error = None
        except ValueError as error:
            parsed = False
            parse_error = str(error)
        self.add_check(
            "append-atomic-record-boundaries",
            "the final append tail contains every complete record exactly once with no torn "
            "or interleaved sub-record bytes",
            parsed,
            {"tail_bytes": len(tail), "tail_sha256": sha256_bytes(tail), "error": parse_error},
            (helper_a, helper_b),
        )
        expected_append = seed + tail
        self.assert_full("append-old-fd-visible", helper_a, expected_append,
                         "A old read FD immediately sees both writers' complete appended bytes",
                         handle=old_fd)
        self.assert_full("append-a-readback", helper_a, expected_append,
                         "A fresh open reads the complete append body", path="append.log")
        self.assert_full("append-b-readback", helper_b, expected_append,
                         "B fresh open reads the complete append body", path="append.log")
        return expected_append

    def run_distinct_window_race(self, helper_a, helper_b):
        seed = deterministic_payload("cache-consistency/window-seed/20261123", 3 * MIB)
        self.call_helper(helper_a, "write_seed", path="windows.bin",
                         seed="cache-consistency/window-seed/20261123", size=len(seed), fsync=True)
        self.assert_full("windows-seed-b", helper_b, seed, "B observes the distinct-window seed",
                         path="windows.bin")
        payload_a = deterministic_payload("cache-consistency/window-a/20261123", MIB)
        payload_b = deterministic_payload("cache-consistency/window-b/20261123", MIB)
        (self.root / "barriers" / "distinct-window-race").mkdir(exist_ok=False)
        request_a = helper_a.send(
            "window_race", path="windows.bin", worker=0, offset=0,
            seed="cache-consistency/window-a/20261123", size=MIB,
            barrier="distinct-window-race",
        )
        request_b = helper_b.send(
            "window_race", path="windows.bin", worker=1, offset=MIB,
            seed="cache-consistency/window-b/20261123", size=MIB,
            barrier="distinct-window-race",
        )
        response_a, response_b, released = self.receive_race_pair(
            helper_a, helper_b, "distinct-window-race", request_a, request_b
        )
        result_a, result_b = response_a["result"], response_b["result"]
        overlap = race_overlap_evidence(response_a, response_b, released)
        self.add_check(
            "distinct-window-overlap",
            "the two distinct-window writers had overlapping pwrite syscall intervals "
            "after common release; a serialized run cannot pass",
            overlap["overlap"], overlap,
            (helper_a, helper_b),
        )
        expected = apply_patch(apply_patch(seed, 0, payload_a), MIB, payload_b)
        self.add_check(
            "distinct-window-commit",
            "two mounts committed different 1 MiB windows of one inode after a shared release "
            "and both fsyncs returned",
            result_a["sha256"] == sha256_bytes(payload_a)
            and result_b["sha256"] == sha256_bytes(payload_b),
            {"release_monotonic_ns": released,
             "a_write_started_ns": result_a["write_started_ns"],
             "b_write_started_ns": result_b["write_started_ns"],
             "a_fsync_finished_ns": result_a["fsync_finished_ns"],
             "b_fsync_finished_ns": result_b["fsync_finished_ns"],
             "a_payload_sha256": result_a["sha256"], "b_payload_sha256": result_b["sha256"]},
            (helper_a, helper_b),
        )
        self.assert_full("distinct-window-a-readback", helper_a, expected,
                         "A fresh full read contains both disjoint windows", path="windows.bin")
        self.assert_full("distinct-window-b-readback", helper_b, expected,
                         "B fresh full read contains both disjoint windows", path="windows.bin")
        return expected

    def run_same_window_race(self, helper_a, helper_b):
        seed = deterministic_payload("cache-consistency/same-window-seed/20261123", 3 * MIB)
        self.call_helper(helper_a, "write_seed", path="same-window.bin",
                         seed="cache-consistency/same-window-seed/20261123",
                         size=len(seed), fsync=True)
        self.assert_full("same-window-seed-b", helper_b, seed,
                         "B observes the same-window seed", path="same-window.bin")
        offset = MIB
        payload_a = deterministic_payload("cache-consistency/same-window-a/20261123", MIB)
        payload_b = deterministic_payload("cache-consistency/same-window-b/20261123", MIB)
        barrier = self.root / "barriers" / "same-window-race"
        barrier.mkdir(exist_ok=False)
        request_a = helper_a.send(
            "window_race", path="same-window.bin", worker=0, offset=offset,
            seed="cache-consistency/same-window-a/20261123", size=MIB,
            barrier="same-window-race",
        )
        request_b = helper_b.send(
            "window_race", path="same-window.bin", worker=1, offset=offset,
            seed="cache-consistency/same-window-b/20261123", size=MIB,
            barrier="same-window-race",
        )
        wait_until(
            "same-window helper ready",
            lambda: (barrier / "ready-0").exists() and (barrier / "ready-1").exists(),
            (helper_a, helper_b), 60,
        )
        released = time.monotonic_ns()
        with open(barrier / "start", "xb"):
            pass
        outcomes = {}
        responses = {}
        for name, helper, request in (("a", helper_a, request_a), ("b", helper_b, request_b)):
            try:
                response = helper.receive(request, "same-window-" + name, timeout=120)
                responses[name] = response
                outcomes[name] = {"success": True, "result": response["result"],
                                  "started_monotonic_ns": response.get("started_monotonic_ns"),
                                  "finished_monotonic_ns": response.get("finished_monotonic_ns")}
            except HelperFailure as error:
                outcomes[name] = {"success": False, "error": error.response}
        self.operations.append({
            "helper": "same-window-race",
            "operation": "concurrent_same_window",
            "arguments": {"path": "same-window.bin", "offset": offset, "size": MIB},
            "release_monotonic_ns": released,
            "outcomes": outcomes,
        })
        both_success = all(value["success"] for value in outcomes.values())
        self.add_check(
            "same-window-outcome",
            "both concurrent same-window writers returned success and fsync",
            both_success,
            {"outcomes": outcomes, "release_monotonic_ns": released},
            (helper_a, helper_b),
        )
        overlap = race_overlap_evidence(responses["a"], responses["b"], released)
        self.add_check(
            "same-window-overlap",
            "the two same-window writers had overlapping pwrite syscall intervals "
            "after common release; a serialized run cannot pass",
            overlap["overlap"], overlap,
            (helper_a, helper_b),
        )
        actual_window_a = base64.b64decode(
            self.call_helper(helper_a, "read_range", path="same-window.bin",
                             offset=offset, length=MIB)["data"],
            validate=True,
        )
        actual_window_b = base64.b64decode(
            self.call_helper(helper_b, "read_range", path="same-window.bin",
                             offset=offset, length=MIB)["data"],
            validate=True,
        )
        full_a = self.read_full(helper_a, path="same-window.bin")
        full_b = self.read_full(helper_b, path="same-window.bin")
        expected_a = apply_patch(seed, offset, payload_a)
        expected_b = apply_patch(seed, offset, payload_b)
        final_is_a = actual_window_a == payload_a and full_a["sha256"] == sha256_bytes(expected_a)
        final_is_b = actual_window_a == payload_b and full_a["sha256"] == sha256_bytes(expected_b)
        full_stable = full_a.get("stable") is True and full_b.get("stable") is True
        both_mounts_equal = (
            full_stable
            and actual_window_a == actual_window_b
            and full_a["bytes"] == full_b["bytes"] == len(seed)
            and full_a["sha256"] == full_b["sha256"]
        )
        complete = (final_is_a or final_is_b) and both_mounts_equal
        self.add_check(
            "same-window-no-torn-payload",
            "the final same-window bytes are exactly one writer's complete 1 MiB payload, "
            "not a torn mixture; both mounts returned the same complete file and each "
            "full read had a stable stat before/after",
            complete,
            {"winner": "a" if final_is_a else "b" if final_is_b else None,
             "actual_window_sha256_a": sha256_bytes(actual_window_a),
             "actual_window_sha256_b": sha256_bytes(actual_window_b),
             "expected_a_sha256": sha256_bytes(expected_a),
             "expected_b_sha256": sha256_bytes(expected_b),
             "full_a": full_a, "full_b": full_b,
             "both_mounts_equal": both_mounts_equal,
             "full_reads_stable": full_stable},
            (helper_a, helper_b),
        )

    def run_matrix(self, helper_a, helper_b):
        main_seed = deterministic_payload("cache-consistency/main/20261123", 3 * MIB)
        self.call_helper(helper_b, "write_seed", path="shared.bin",
                         seed="cache-consistency/main/20261123", size=len(main_seed),
                         fsync=True)
        expected = main_seed
        self.assert_full("initial-a-fresh-read", helper_a, expected,
                         "A fresh open immediately reads B's fsynced initial file",
                         path="shared.bin")
        self.observe_initial_rf3(expected)

        old_fd = self.call_helper(helper_a, "open", path="shared.bin", access="read")["handle"]
        before = self.stat_helper(helper_a, handle=old_fd)
        self.assert_full("old-fd-initial", helper_a, expected,
                         "A's long-lived read FD sees the initial inode", handle=old_fd)
        probe_fd = self.call_helper(helper_a, "open", path="shared.bin", access="rw")["handle"]
        mmap_probe = self.call_helper(helper_a, "mmap_shared_probe", handle=probe_fd)
        self.call_helper(helper_a, "close", handle=probe_fd)
        self.add_check(
            "strict-direct-io-mmap-probe",
            "the strict remote mount rejects MAP_SHARED, the Linux-visible negative control "
            "for remote forced DIRECT_IO",
            mmap_probe.get("rejected") is True and mmap_probe.get("errno") == errno.ENODEV,
            mmap_probe,
            (helper_a,),
        )
        mutator = self.call_helper(helper_b, "open", path="shared.bin", access="rw")["handle"]
        patch = deterministic_payload("cache-consistency/patch/20261123", 65536)
        patch_offset = MIB + 12345
        mutation_started = time.monotonic_ns()
        self.call_helper(helper_b, "write_at", handle=mutator, offset=patch_offset,
                         data=base64.b64encode(patch).decode(), fsync=True)
        mutation_finished = time.monotonic_ns()
        expected = apply_patch(expected, patch_offset, patch)
        observation_started = time.monotonic_ns()
        after = self.stat_helper(helper_a, handle=old_fd)
        metadata_changed = (after["mtime_ns"], after["ctime_ns"]) != (
            before["mtime_ns"], before["ctime_ns"]
        )
        self.add_check(
            "old-fd-fstat-after-external-write",
            "A old-FD fstat immediately observes B's fsynced metadata update",
            after["size"] == len(expected) and after["ino"] == before["ino"] and metadata_changed,
            {"before": before, "after": after, "metadata_changed": metadata_changed,
             "mutation_ns": mutation_finished - mutation_started,
             "mutation_to_fstat_start_ns": observation_started - mutation_finished},
            (helper_a, helper_b),
        )
        self.assert_full("old-fd-pread-after-external-write", helper_a, expected,
                         "A old-FD pread immediately sees B's fsynced patch", handle=old_fd)
        self.assert_full("fresh-read-after-external-write", helper_a, expected,
                         "A fresh open immediately sees B's fsynced patch", path="shared.bin")

        self.call_helper(helper_b, "truncate", handle=mutator, size=12345, fsync=True)
        expected = expected[:12345]
        truncated = self.stat_helper(helper_a, handle=old_fd)
        self.add_check(
            "old-fd-fstat-after-truncate",
            "A old-FD fstat immediately sees B's fsynced truncate size",
            truncated["size"] == 12345,
            {"stat": truncated, "expected_size": 12345},
            (helper_a, helper_b),
        )
        eof = self.call_helper(helper_a, "pread", handle=old_fd, offset=12345, length=4096)
        self.add_check(
            "old-fd-eof-after-truncate",
            "A old-FD pread at the new size immediately returns EOF",
            eof["bytes"] == 0,
            {"offset": 12345, "length": 4096, "bytes": eof["bytes"]},
            (helper_a, helper_b),
        )
        self.assert_full("old-fd-after-truncate", helper_a, expected,
                         "A old-FD full read immediately sees the truncated body", handle=old_fd)
        self.assert_full("fresh-read-after-truncate", helper_a, expected,
                         "A fresh open immediately sees the truncated body", path="shared.bin")

        extended_size = 2 * MIB + 4096
        self.call_helper(helper_b, "truncate", handle=mutator, size=extended_size, fsync=True)
        expected = expected + bytes(extended_size - len(expected))
        self.assert_full("old-fd-after-extend", helper_a, expected,
                         "A old-FD sees zero-filled bytes after B extends the same inode",
                         handle=old_fd)
        extended = self.stat_helper(helper_a, handle=old_fd)
        self.add_check(
            "old-fd-fstat-after-extend",
            "A old-FD fstat sees the extended size immediately",
            extended["size"] == extended_size,
            {"stat": extended, "expected_size": extended_size},
            (helper_a, helper_b),
        )
        self.call_helper(helper_b, "close", handle=mutator)

        self.call_helper(helper_b, "rename", source="shared.bin", target="renamed.bin")
        self.assert_path_missing("rename-old-name-missing", helper_a, "shared.bin",
                                 "A's path lookup immediately returns ENOENT after B rename")
        renamed = self.stat_helper(helper_a, path="renamed.bin")
        old_stat = self.stat_helper(helper_a, handle=old_fd)
        self.add_check(
            "rename-preserves-inode",
            "A fresh lookup of the renamed path returns the same inode held by A's old FD",
            renamed["ino"] == old_stat["ino"],
            {"old_fd": old_stat, "renamed_path": renamed},
            (helper_a, helper_b),
        )
        self.assert_full("old-fd-after-rename", helper_a, expected,
                         "A old FD retains the inode body after B rename", handle=old_fd)
        self.assert_full("renamed-fresh-read", helper_a, expected,
                         "A fresh open of B's new name returns the body", path="renamed.bin")

        self.call_helper(helper_b, "unlink", path="renamed.bin")
        self.assert_path_missing("unlink-name-missing", helper_a, "renamed.bin",
                                 "A's path lookup immediately returns ENOENT after B unlink")
        unlinked = self.stat_helper(helper_a, handle=old_fd)
        self.add_check(
            "unlink-old-fd-nlink-zero",
            "A old-FD fstat reports the unlinked inode with nlink zero",
            unlinked["ino"] == old_stat["ino"] and unlinked["nlink"] == 0,
            {"old_fd_before": old_stat, "old_fd_after": unlinked},
            (helper_a, helper_b),
        )
        self.assert_full("old-fd-after-unlink", helper_a, expected,
                         "A old FD still reads the unlinked inode body", handle=old_fd)

        replacement_seed = "cache-consistency/replacement/20261123"
        replacement = deterministic_payload(replacement_seed, MIB + 321)
        replacement_create = self.call_helper(
            helper_b, "write_seed", path="renamed.bin", seed=replacement_seed,
            size=len(replacement), fsync=True,
        )
        self.assert_full("recreate-new-inode-read", helper_a, replacement,
                         "A fresh open after B recreate reads only the replacement body",
                         path="renamed.bin")
        replacement_stat = self.stat_helper(helper_a, path="renamed.bin")
        old_after_recreate = self.stat_helper(helper_a, handle=old_fd)
        self.add_check(
            "recreate-does-not-redirect-old-fd",
            "same-name recreate publishes a different inode while A's old FD remains bound "
            "to the old unlinked inode",
            replacement_stat["ino"] != old_after_recreate["ino"]
            and replacement_stat["ino"] == replacement_create["stat"]["ino"]
            and old_after_recreate["ino"] == old_stat["ino"]
            and old_after_recreate["nlink"] == 0,
            {"replacement": replacement_stat, "old_fd": old_after_recreate,
             "original_old_fd": old_stat},
            (helper_a, helper_b),
        )
        self.assert_full("old-fd-after-recreate", helper_a, expected,
                         "A old FD still returns the original unlinked body after recreate",
                         handle=old_fd)
        self.assert_full("recreate-b-readback", helper_b, replacement,
                         "B fresh open reads the replacement body", path="renamed.bin")

        self.run_append_race(helper_a, helper_b)
        self.run_distinct_window_race(helper_a, helper_b)
        self.run_same_window_race(helper_a, helper_b)
        self.call_helper(helper_a, "close", handle=old_fd)

    def leader_readiness(self):
        statuses = []
        for index, route in enumerate(self.meta_routes):
            try:
                status = read_json_url(route + "/replicaz", timeout=1)
            except (OSError, ValueError, urllib.error.URLError):
                continue
            status["index"] = index
            statuses.append(status)
        if len(statuses) != 3:
            return None
        leaders = [status for status in statuses
                   if status.get("active") and status.get("role") == "leader"]
        if len(leaders) != 1:
            if len(leaders) > 1:
                raise HarnessError("multiple active Meta leaders")
            return None
        leader = leaders[0]
        if any(not status.get("ready") or not status.get("voting_ready")
               for status in statuses):
            return None
        terms = {status.get("term") for status in statuses}
        leader_ids = {status.get("leader_id") for status in statuses}
        if len(terms) != 1 or len(leader_ids) != 1 or None in terms or "" in leader_ids:
            return None
        if not http_ok(self.meta_routes[leader["index"]] + "/healthz", timeout=1):
            return None
        return {
            "leader_index": leader["index"],
            "term": next(iter(terms)),
            "leader_id": next(iter(leader_ids)),
            "meta": [
                {key: status.get(key) for key in (
                    "node_id", "role", "ready", "voting_ready", "active", "term",
                    "leader_id", "last", "committed", "applied", "head_hash",
                )}
                for status in statuses
            ],
        }

    def discover(self):
        return read_json_url(
            self.gateway + "/v1/gateway/discover",
            headers={"X-Cpfs-Mesh-Key": self.mesh_key},
        )

    def start_cluster(self):
        empty = self.root / "empty.toml"
        empty.write_text("")
        self.gateway = f"http://127.0.0.1:{free_port(self.used_ports)}"
        self.gateway_process = self.start(
            "gateway",
            ["-gw", self.gateway, "gw", "-c", empty, "--host", "127.0.0.1",
             "--port", int(self.gateway.rsplit(":", 1)[1]), "--advertise", self.gateway,
             "--region", "cache-consistency", "--mesh-key", self.mesh_key],
            "Gateway",
        )
        wait_until("gateway health", lambda: http_ok(self.gateway + "/healthz"),
                   (self.gateway_process,), 30)
        credentials = self.root / "credentials"
        members = ",".join(
            f"meta-{index}@{self.gateway}/v1/services/meta/meta-{index}@1@{120 - index * 20}"
            for index in range(1, 4)
        )
        self.run_command([
            str(self.binary), "server", "init", "--directory", credentials,
            "--data-nodes", "3", "--compute-nodes", "0", "--namespace-keys", "2",
            "--meta-server", self.gateway, "--meta-raft-members", members,
        ], timeout=120, capture=False)
        meta_config = json.loads((credentials / "meta-1.json").read_text())
        meta_members = meta_config.get("consensus", {}).get("members", [])
        auth_config = json.loads((credentials / "auth.json").read_text())
        auth_members = auth_config.get("consensus", {}).get("members", [])
        if len(meta_members) != 3:
            raise HarnessError("server init did not create exactly three Meta voters")
        if not (credentials / "client-2.json").is_file():
            raise HarnessError("server init did not create client-2.json")
        self.report["topology"].update({
            "generated_meta_consensus_members": meta_members,
            "generated_auth_consensus_members": auth_members,
            "meta_weights_actual": {member["id"]: member.get("weight") for member in meta_members},
            "meta_election_priorities_actual": {
                member["id"]: member.get("priority") for member in meta_members
            },
        })

        self.auth_port = free_port(self.used_ports)
        self.auth_process = self.start(
            "auth",
            ["-gw", self.gateway, "auth", "-c", empty,
             "--cluster-config", credentials / "auth.json", "--host", "127.0.0.1",
             "--port", self.auth_port, "--advertise", f"http://127.0.0.1:{self.auth_port}",
             "--state", self.root / "auth" / "state.db", "--mesh-key", self.mesh_key],
            "Auth",
        )
        wait_until("auth health", lambda: http_ok(f"http://127.0.0.1:{self.auth_port}/healthz"),
                   (self.auth_process,), 60)

        self.meta_ports = [free_port(self.used_ports) for _ in range(3)]
        self.meta_routes = [
            f"{self.gateway}/v1/services/meta/meta-{index}" for index in range(1, 4)
        ]
        for index in range(3):
            directory = self.root / f"meta-{index + 1}"
            directory.mkdir()
            process = self.start(
                f"meta-{index + 1}",
                ["-gw", self.gateway, "server", "meta", "-c", empty,
                 "--cluster-config", credentials / f"meta-{index + 1}.json",
                 "--listen", f"127.0.0.1:{self.meta_ports[index]}",
                 "--advertise", f"http://127.0.0.1:{self.meta_ports[index]}",
                 "--metadata", directory / "namespace.db",
                 "--cluster-index", directory / "placement.db",
                 "--authority-directory", directory / "authority",
                 "--external-auth", "--auth-server", self.gateway,
                 "--mesh-key", self.mesh_key, "--node-lease", "30s",
                 "--maintenance-interval", "0", "--metadata-engine", "bbolt",
                 "--cache", "", "--writeback=false", "--metadata-backup=false",
                 "--codec", "raw", "--worker-mode", "local", "--chunk-size", "1MiB",
                 "--read-cache-bytes", "0", "--read-ahead", "0", "--sync-mode", "backend",
                 "--data-volume-bytes", "32MiB", "--data-volume-objects", "64",
                 "--data-volume-slots", "64"],
                f"Meta-{index + 1}",
            )
            self.meta_processes.append(process)

        self.data_ports = [free_port(self.used_ports) for _ in range(3)]
        for index in range(3):
            directory = self.root / f"data-{index + 1}"
            directory.mkdir()
            process = self.start(
                f"data-{index + 1}",
                ["-gw", self.gateway, "server", "data", "-c", empty,
                 "--cluster-config", credentials / f"data-{index + 1}.json",
                 "--listen", f"127.0.0.1:{self.data_ports[index]}",
                 "--advertise", f"http://127.0.0.1:{self.data_ports[index]}",
                 "--directory", directory, "--heartbeat", "2s",
                 "--mesh-key", self.mesh_key, "--request-timeout", "2m"],
                f"Data-{index + 1}",
            )
            self.data_processes.append(process)

        watched = self.meta_processes + self.data_processes + [self.auth_process]

        def discovery_ready():
            value = self.discover()
            counts = {
                kind: sum(1 for service in value.get("services", [])
                          if service.get("kind") == kind)
                for kind in ("meta", "data", "auth")
            }
            return value if counts == {"meta": 3, "data": 3, "auth": 1} else None

        discovery = wait_until("service discovery", discovery_ready, watched, 120)
        readiness = wait_until("Meta leader and RF3 readiness", self.leader_readiness,
                               self.meta_processes + self.data_processes, 180)
        self.report["cluster"] = {
            "gateway": self.gateway,
            "auth": f"http://127.0.0.1:{self.auth_port}",
            "meta_routes": self.meta_routes,
            "meta_ports": self.meta_ports,
            "data_ports": self.data_ports,
            "leader": readiness["leader_index"] + 1,
            "readiness": readiness,
            "discovery": discovery,
        }
        self.add_check(
            "cluster-topology",
            "one Gateway, one independent Auth, exactly three Meta voters and exactly three "
            "registered RF3 Data processes are ready",
            len(self.meta_processes) == len(self.data_processes) == 3
            and readiness["leader_index"] in (0, 1, 2),
            self.report["cluster"],
        )

    def start_mount(self, name, point, credentials, route):
        point.mkdir()
        if exact_mount(point) is not None:
            raise HarnessError(f"refusing to mount over existing target: {point}")
        argv = [
            "-gw", self.gateway, "mount", "-c", self.root / "empty.toml", "--foreground",
            "--cluster-credentials", credentials, "--consistency", "strict",
            "--client-metadata-cache-ttl", "0", "--kernel-metadata-cache=false",
            "--data-route", route, point,
        ]
        # Register ownership before the first readiness check: a mount may
        # complete between a timeout/exception and the cleanup path.
        item = {"point": point, "process": None, "entry": None, "record": None}
        self.mounts.append(item)
        process = self.start(name, argv, "FUSE-" + name, mount_item=item)
        wait_until(
            name + " mountinfo",
            lambda: process.poll() is None and exact_mount(point) is not None,
            (process,), 30,
        )
        entry = exact_mount(point)
        errors = verify_mount_owner(process, entry, entry)
        if errors:
            raise HarnessError(f"{name}: mount ownership verification failed: {errors}")
        record = {
            "name": name,
            "mountpoint": str(point),
            "pid": process.pid,
            "starttime": process.starttime,
            "pgid": process.pgid,
            "argv": redact_argv(process.actual_argv, (self.mesh_key,)),
            "argv_source": "/proc/<pid>/cmdline checked against Popen argv",
            "strict_tokens": strict_mount_tokens(process.actual_argv),
            "mountinfo": entry,
        }
        item.update(entry=entry, record=record)
        self.report["mounts"].append(record)
        self.add_check(
            "mount-" + name + "-strict-config",
            f"{name} argv explicitly selects strict consistency, metadata TTL 0 and "
            "kernel metadata cache disabled",
            record["strict_tokens"] and entry["fstype"] == MOUNT_FSTYPE
            and entry["source"] == MOUNT_SOURCE,
            {"argv": record["argv"], "mountinfo": entry},
            (),
        )
        return point

    def start_helpers(self, mount_a, mount_b):
        barrier_root = self.root / "barriers"
        barrier_root.mkdir()
        def start_helper(key, name, mount):
            self.ownership_transition = True
            try:
                def register(helper):
                    self.helpers[key] = helper

                helper = HelperProcess(name, mount, barrier_root,
                                       self.root / f"{name}.log", self.env, register)
                self.report["helpers"].append({
                    "name": helper.name,
                    "pid": helper.pid,
                    "starttime": helper.starttime,
                    "pgid": helper.pgid,
                    "mount": helper.mount,
                    "argv": helper.ready["argv"],
                    "mountinfo": helper.ready["mountinfo"],
                    "boot_id": helper.ready["boot_id"],
                    "exe": helper.ready["exe"],
                })
            finally:
                self.ownership_transition = False
                if self.received_signals:
                    raise KeyboardInterrupt(f"received signal {self.received_signals[-1]}")
            return helper

        helper_a = start_helper("a", "mount-a-helper", mount_a)
        helper_b = start_helper("b", "mount-b-helper", mount_b)
        for helper, mount in ((helper_a, self.mounts[0]), (helper_b, self.mounts[1])):
            entry = helper.ready["mountinfo"]
            self.add_check(
                "helper-" + helper.name + "-mount-identity",
                f"{helper.name} is an independent process using the exact owned mount",
                not mount_identity_mismatches(entry, mount["entry"])
                and helper.ready["mount"] == str(mount["point"].resolve()),
                {"helper": helper.ready, "expected_mount": mount["entry"]},
                (helper,),
            )
        return helper_a, helper_b

    def unmount_owned(self):
        errors = []
        for item in reversed(self.mounts):
            point = item["point"]
            process = item["process"]
            expected = item["entry"]
            if process is None:
                try:
                    if exact_mount(point) is not None:
                        errors.append(f"unattributed mount at {point}; refusing unmount")
                except Exception as error:
                    errors.append(f"unattributed mount check at {point}: {error}")
                continue
            try:
                early_exit = process.poll()
                if early_exit is not None and item["record"] is not None:
                    errors.append(f"{process.name}: exited before unmount rc={early_exit}")
                current = exact_mount(point)
                if current is not None:
                    if expected is None:
                        raise HarnessError(f"unattributed mount at {point}; refusing unmount")
                    errors_before = verify_mount_owner(process, current, expected)
                    # The command unmounts by pathname. Re-read mountinfo and
                    # process identity immediately before invoking it. Linux
                    # provides no atomic mount-ID-conditional pathname unmount;
                    # a replacement after this check remains a TOCTOU risk.
                    immediate = exact_mount(point)
                    errors_before += verify_mount_owner(process, immediate, expected)
                    if errors_before:
                        raise HarnessError(
                            f"owned mount verification failed at {point}: {errors_before}"
                        )
                    result = self.run_command(["fusermount3", "-u", str(point)],
                                              timeout=20, check=False, capture=False)
                    if result.returncode:
                        raise HarnessError(
                            f"fusermount3 failed at owned target {point}: rc={result.returncode}"
                        )
                    immediate_after = exact_mount(point)
                    if immediate_after is not None and mount_identity_mismatches(
                            immediate_after, expected):
                        raise HarnessError(f"mount replaced during unmount at {point}")
                    wait_until(f"unmount {point}", lambda point=point: exact_mount(point) is None,
                               (), 20)
                    # Recheck the target immediately before the mount daemon is
                    # asked to terminate; a successful normal unmount removes
                    # only this exact owned mount.
                    if exact_mount(point) is not None:
                        raise HarnessError(f"mount reappeared at {point}; refusing daemon signal")
                else:
                    current = None
                # Normal unmount should cause the server to exit by itself.
                # Do not signal it gracefully: that could unmount a replacement
                # by pathname. A stuck owned child is killed and the run fails.
                if process.poll() is None:
                    try:
                        process.wait_for_exit(timeout=10)
                    except subprocess.TimeoutExpired:
                        errors.append(f"{process.name}: did not exit after unmount")
                errors.extend(process.terminate(force_kill=True))
                returncode = process.process.returncode
                if returncode not in (0, None):
                    errors.append(f"{process.name}: mount daemon exited rc={returncode}")
            except Exception as error:
                errors.append(f"unmount {point}: {error}")
                try:
                    current = exact_mount(point)
                    # Never request daemon pathname-unmount on this error
                    # path; the target may be foreign or unattributable.
                    errors.extend(process.terminate(force_kill=True))
                except Exception as stop_error:
                    errors.append(f"stop {process.name}: {stop_error}")
        return errors

    def cleanup(self):
        errors = list(self.short_cleanup_errors)
        mount_processes = {item["process"] for item in self.mounts if item["process"] is not None}
        for process in self.processes:
            if process not in mount_processes:
                try:
                    early_exit = process.poll()
                    if early_exit is not None:
                        errors.append(f"{process.name}: exited before cleanup rc={early_exit}")
                except Exception as error:
                    errors.append(f"{process.name}: pre-cleanup poll: {error}")
        for helper in reversed(list(self.helpers.values())):
            try:
                errors.extend(helper.close())
            except Exception as error:
                errors.append(f"{helper.name}: close: {error}")
        try:
            errors.extend(self.unmount_owned())
        except Exception as error:
            errors.append(f"owned mount cleanup failed: {error}")
        for process in reversed(self.processes):
            if process in mount_processes:
                continue  # unmount_owned handled these; never send a second graceful signal
            try:
                errors.extend(process.terminate())
            except Exception as error:
                errors.append(f"{process.name}: terminate: {error}")
        residuals = []
        for process in self.processes:
            try:
                members = process.group_members()
            except Exception as error:
                errors.append(f"{process.name}: residual ownership check: {error}")
                members = []
            if members:
                residuals.append({"name": process.name, "pid": process.pid,
                                  "starttime": process.starttime, "pgid": process.pgid,
                                  "members": members})
        for helper in self.helpers.values():
            try:
                members = helper.group_members()
            except Exception as error:
                errors.append(f"{helper.name}: residual ownership check: {error}")
                members = []
            if members:
                residuals.append({"name": helper.name, "pid": helper.pid,
                                  "starttime": helper.starttime, "pgid": helper.pgid,
                                  "members": members})
        for command in self.short_commands:
            if not command.finished:
                errors.extend(command.finish_group(grace=3.0))
            try:
                members = command.group_members()
            except Exception as error:
                errors.append(f"short command residual ownership check: {error}")
                members = []
            if members:
                residuals.append({"name": command.name, "pid": command.pid,
                                  "starttime": command.starttime, "pgid": command.pgid,
                                  "members": members})
            if command.finished:
                command.close_streams()
        residual_mounts = []
        for item in self.mounts:
            try:
                current = exact_mount(item["point"])
                if current is not None:
                    residual_mounts.append(current)
            except Exception as error:
                errors.append(f"mount residual check {item['point']}: {error}")
        try:
            after_cpfs = [entry for entry in mountinfo_entries() if entry["mountpoint"] == "/cpfs"]
            cpfs_unchanged = after_cpfs == self.before_cpfs
        except Exception as error:
            cpfs_unchanged = False
            errors.append(f"user mount observation failed: {error}")
        cleanup = {
            "status": "clean" if not (errors or residuals or residual_mounts or not cpfs_unchanged)
            else "failed",
            "errors": errors,
            "residual_owned_processes": residuals,
            "residual_owned_mounts": residual_mounts,
            "user_cpfs_unchanged": cpfs_unchanged,
            "owned_mount_count": len(self.mounts),
            "owned_process_count": len(self.processes),
            "owned_helper_count": len(self.helpers),
            "owned_short_command_count": len(self.short_commands),
            "work_root_preserved": str(self.root) if self.root else None,
            "pathname_unmount_toctou": "mount ID/source/type and owner are checked immediately "
                                      "before unmount, but replacement after the check is not "
                                      "prevented by an atomic mount-ID conditional syscall",
            "sigkill_limit": "SIGKILL of the harness cannot run cleanup",
            "session_escape_limit": "descendants that create a new session cannot be attributed "
                                    "or cleaned by the process-group check",
            "mountinfo_limit": "FUSE/alias checks use this mount namespace's snapshot; hidden "
                               "overlay backing and concurrent mount replacement are not excluded",
        }
        self.report["cleanup"] = cleanup
        if cleanup["status"] != "clean":
            self.report["failures"].append({"check": "cleanup", "observed": cleanup})
        return cleanup

    def mark_incomplete(self, check, observed, reason):
        self.report["status"] = "incomplete"
        self.report["verdict"] = "UNPROVEN"
        self.report["reason"] = reason
        self.failures.append({"check": check, "observed": observed, "reason": reason})
        self.report["finished_utc"] = utc_now_nanoseconds()
        return 2

    def go_executable(self):
        executable = shutil.which("go")
        if not executable:
            raise HarnessError("go executable is unavailable; provenance cannot be verified")
        return executable

    def verify_harness_source(self):
        # The helper subprocess executes this file. Bind it to the tracked blob
        # in the same clean source commit as the binary, even when the caller
        # invokes a copy from a separate directory.
        expected = git_text(
            self.source_root, "rev-parse", "--verify",
            "HEAD:scripts/verify-cache-consistency.py", command_runner=self.run_command,
        ).strip()
        path = Path(__file__).resolve()
        actual = git_text(self.source_root, "hash-object", "--no-filters", str(path),
                          command_runner=self.run_command).strip()
        return {"path": str(path), "sha256": sha256_file(path),
                "head_blob": expected, "actual_blob": actual, "verified": expected == actual}

    def inspect_binary_provenance(self, source, mode, *, env=None):
        assert self.binary is not None
        validate_protected_path(self.binary, "product binary")
        if not self.binary.is_file() or not os.access(self.binary, os.X_OK):
            raise HarnessError(f"product binary is not an executable file: {self.binary}")
        result = self.run_command(
            [self.go_executable(), "version", "-m", str(self.binary)],
            timeout=60, check=False, env=env,
        )
        if result.returncode:
            raise HarnessError(
                f"go version -m failed for {self.binary}: rc={result.returncode}"
            )
        info = parse_go_version_m(result.stdout)
        digest = sha256_file(self.binary)
        provenance = binary_provenance(digest, info, source)
        provenance.update({
            "required": True,
            "mode": mode,
            "source_root": str(self.source_root),
            "binary_path": str(self.binary),
            "provenance_command": "go version -m",
        })
        self.report["source"] = source
        self.report["binary"] = {
            "path": str(self.binary),
            "sha256": digest,
            "build_info_sha256": info["build_info_sha256"],
            "source_provenance": "verified" if provenance["verified"] else "unverified",
        }
        self.report["provenance"] = provenance
        return provenance

    def build_in_owned_root(self, source):
        output = self.root / "bin" / "compactfs"
        output.parent.mkdir()
        build_env = self.env.copy()
        empty_attributes = self.root / "empty.gitattributes"
        empty_attributes.write_text("")
        # A clean git status does not include ignored files. Build from a fresh
        # detached clone of HEAD so ignored/untracked .go or embed inputs in
        # the caller's checkout cannot silently enter the acceptance binary.
        snapshot = self.root / "source-snapshot"
        git = shutil.which("git")
        if not git:
            raise HarnessError("git executable is unavailable for source snapshot")
        self.run_command(
            [git, "-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false",
             "-c", f"core.attributesFile={empty_attributes}", "-c", "gc.auto=0",
             "clone", "--shared", "--no-checkout", "--", self.source_root, snapshot],
            timeout=300, cwd=self.root, env=build_env, capture=False,
        )
        self.run_command(
            [git, "-C", snapshot, "-c", "core.hooksPath=/dev/null",
             "-c", "core.fsmonitor=false", "-c", f"core.attributesFile={empty_attributes}",
             "-c", "gc.auto=0", "checkout", "--detach", source["head"]],
            timeout=300, cwd=self.root, env=build_env, capture=False,
        )
        snapshot_state = collect_source_state(snapshot, command_runner=self.run_command)
        self.report["source_snapshot"] = snapshot_state
        if (not snapshot_state["clean"] or snapshot_state["head"] != source["head"]
                or snapshot_state["tree"] != source["tree"]):
            raise HarnessError("isolated snapshot differs from the clean source HEAD/tree")
        result = self.run_command(
            [self.go_executable(), "build", "-mod=readonly", "-trimpath",
             "-buildvcs=true", "-o", output, "."],
            cwd=snapshot, env=build_env, timeout=900, check=False, capture=False,
        )
        if result.returncode:
            raise HarnessError(
                f"in-harness go build failed: rc={result.returncode}"
            )
        after = collect_source_state(self.source_root, command_runner=self.run_command)
        if after["head"] != source["head"] or after["tree"] != source["tree"]:
            raise HarnessError("source HEAD/tree changed during in-harness build")
        if not after["clean"]:
            raise HarnessError(
                f"source worktree became dirty during in-harness build: {after['porcelain']}"
            )
        snapshot_after = collect_source_state(snapshot, command_runner=self.run_command)
        self.report["source_snapshot_after_build"] = snapshot_after
        if (not snapshot_after["clean"] or snapshot_after["head"] != source["head"]
                or snapshot_after["tree"] != source["tree"]):
            raise HarnessError("isolated source snapshot changed during build")
        self.binary = output
        self.report["source_after_build"] = after
        return self.inspect_binary_provenance(
            source, "in-harness-build", env=build_env
        )

    def execute(self):
        code = 1
        try:
            code = self._execute()
        except (Exception, KeyboardInterrupt) as error:
            self.report["status"] = "fail"
            self.report["verdict"] = "FAIL"
            self.failures.append({"check": "runner", "error": repr(error),
                                  "traceback": traceback.format_exc()})
        finally:
            self.cleanup_in_progress = True
            if self.root is not None or self.short_commands or self.processes or self.helpers or self.mounts:
                self.step("cleanup owned helpers, mounts and processes")
                try:
                    cleanup = self.cleanup()
                    if cleanup["status"] != "clean":
                        self.report["status"] = "fail"
                        self.report["verdict"] = "FAIL"
                except Exception as error:
                    self.report["status"] = "fail"
                    self.report["verdict"] = "FAIL"
                    self.failures.append({"check": "cleanup", "error": repr(error)})
            if self.received_signals:
                self.report["status"] = "fail"
                self.report["verdict"] = "FAIL"
            self.report["termination_signals"] = self.received_signals[:]
            self.report["finished_utc"] = utc_now_nanoseconds()
        return 1 if self.report["verdict"] == "FAIL" else code

    def _execute(self):
        self.report["started_utc"] = utc_now_nanoseconds()
        if self.source_root is None:
            return self.mark_incomplete(
                "preflight-source-root",
                {"source_root": None},
                "explicit --source-root is required; an arbitrary binary cannot qualify for PASS",
            )
        try:
            validate_protected_path(self.source_root, "source root")
            source = collect_source_state(self.source_root, command_runner=self.run_command)
        except (OSError, ValueError, HarnessError, subprocess.SubprocessError) as error:
            return self.mark_incomplete(
                "preflight-source-root", {"error": repr(error)},
                "could not prove an explicit clean Git source root",
            )
        self.report["source"] = source
        if not source["clean"]:
            return self.mark_incomplete(
                "preflight-source-clean",
                source,
                "source worktree is dirty; PASS requires git status --porcelain to be empty",
            )
        if self.binary is not None:
            return self.mark_incomplete(
                "preflight-binary-mode",
                {"build_binary": self.build_binary, "binary": str(self.binary)},
                "external binary not accepted; use --build-binary to bind a fresh build to source",
            )
        if not self.build_binary:
            return self.mark_incomplete(
                "preflight-binary-mode",
                {"build_binary": False, "binary": None},
                "--build-binary is required to bind a fresh binary to the clean source",
            )
        conflicts = active_benchmark_conflicts(
            self.run_command(["ps", "-eo", "pid=,args="], timeout=30).stdout,
            ancestor_pids(),
        )
        self.report["preflight"] = {
            "active_benchmark_conflicts": conflicts,
            "active_benchmark_check": "fail closed",
            "source_clean_required": True,
            "provenance_required": True,
        }
        if conflicts:
            return self.mark_incomplete(
                "preflight-active-benchmark", conflicts,
                "an active formal benchmark conflicts with this harness",
            )
        if not Path("/dev/fuse").exists() or shutil.which("fusermount3") is None:
            return self.mark_incomplete(
                "preflight-fuse-unavailable",
                {"dev_fuse": Path("/dev/fuse").exists(),
                 "fusermount3": shutil.which("fusermount3")},
                "real FUSE mount prerequisites are unavailable",
            )
        try:
            harness = self.verify_harness_source()
        except (OSError, HarnessError, subprocess.SubprocessError) as error:
            return self.mark_incomplete(
                "preflight-harness-source", {"error": repr(error)},
                "cannot bind running harness to the clean source commit",
            )
        self.report["harness"] = harness
        if not harness["verified"]:
            return self.mark_incomplete(
                "preflight-harness-source", harness,
                "running harness does not match the tracked source-commit blob",
            )
        try:
            work_root = validate_work_root(self.args.work_root)
        except (OSError, ValueError) as error:
            return self.mark_incomplete(
                "preflight-work-root", {"error": repr(error)},
                "work root is not an allowed existing directory",
            )
        if work_root == self.source_root or self.source_root in work_root.parents:
            return self.mark_incomplete(
                "preflight-work-root", {"work_root": str(work_root)},
                "work root must not be inside the source worktree",
            )
        self.root = Path(tempfile.mkdtemp(prefix="compactfs-cache-consistency-", dir=work_root))
        (self.root / "owner").write_text("scripts/verify-cache-consistency.py\n")
        empty_git_config = self.root / "empty.gitconfig"
        empty_git_config.write_text("")
        home = self.root / "home"
        config_root = home / ".compactfs"
        config_root.mkdir(parents=True)
        for name in ("config.toml", "gateway.toml", "auth.toml"):
            (config_root / name).write_text("")
        self.env = os.environ.copy()
        for key in tuple(self.env):
            if key.startswith("GIT_"):
                self.env.pop(key)
        self.env["GIT_NO_REPLACE_OBJECTS"] = "1"
        self.env["GIT_CONFIG_NOSYSTEM"] = "1"
        self.env["GIT_CONFIG_GLOBAL"] = str(empty_git_config)
        self.env["GIT_CONFIG_SYSTEM"] = str(empty_git_config)
        self.env["GIT_ATTR_NOSYSTEM"] = "1"
        self.env["GIT_TERMINAL_PROMPT"] = "0"
        private_tmp = self.root / "tmp"
        private_tmp.mkdir()
        self.env.update({
            "HOME": str(home),
            "TMPDIR": str(private_tmp),
            "CGO_ENABLED": "0",
            "GOWORK": "off",
            "GOENV": "off",
            "GOFLAGS": "",
            "GOCACHE": str(self.root / "go-build-cache"),
            "GOMODCACHE": str(self.root / "go-mod-cache"),
            "GOPATH": str(self.root / "go-path"),
            "PYTHONDONTWRITEBYTECODE": "1",
        })
        self.report["build_environment"] = {
            key: self.env[key] for key in (
                "CGO_ENABLED", "GOWORK", "GOENV", "GOFLAGS", "GOCACHE",
                "GOMODCACHE", "GOPATH", "TMPDIR",
            )
        }
        self.report["work_root"] = str(self.root)
        self.report["strict_policy"] = {
            "requested": ["--consistency", "strict", "--client-metadata-cache-ttl", "0",
                          "--kernel-metadata-cache=false"],
            "remote_data_cache": "source policy uses FOPEN_DIRECT_IO; the matrix includes "
                                 "an mmap negative probe",
            "cross_client_positive_metadata_lease": False,
        }
        if self.build_binary:
            try:
                provenance = self.build_in_owned_root(source)
                if not provenance["verified"]:
                    return self.mark_incomplete(
                        "preflight-binary-provenance", provenance,
                        "in-harness binary metadata does not bind to the clean source HEAD",
                    )
            except (OSError, HarnessError, subprocess.SubprocessError) as error:
                return self.mark_incomplete(
                    "preflight-binary-build", {"error": repr(error)},
                    "in-harness provenance build failed",
                )
        credentials = self.root / "credentials"
        try:
            self.step("start isolated 3 Meta + 3 Data + Auth + Gateway")
            self.start_cluster()
            self.step("start two strict foreground FUSE mounts")
            mount_a = self.start_mount(
                "mount-a", self.root / "mount-a", credentials / "client.json", "direct"
            )
            mount_b = self.start_mount(
                "mount-b", self.root / "mount-b", credentials / "client-2.json", "proxy"
            )
            self.add_check(
                "strict-mount-count",
                "exactly two independently owned mounts were created with explicit strict TTL0",
                len(self.mounts) == 2 and all(item["record"]["strict_tokens"] for item in self.mounts),
                {"mount_count": len(self.mounts),
                 "mounts": [item["record"] for item in self.mounts],
                 "mountinfo": [entry for entry in mountinfo_entries()
                               if entry["mountpoint"] in (str(mount_a.resolve()),
                                                          str(mount_b.resolve()))]},
            )
            helper_a, helper_b = self.start_helpers(mount_a, mount_b)
            self.step("run immediate strict cross-mount matrix")
            self.run_matrix(helper_a, helper_b)
            missing = missing_required_checks(self.checks)
            if missing:
                raise HarnessError(f"required matrix checks were not completed: {missing}")
            if self.failures:
                raise HarnessError("recorded failures prohibit a PASS verdict")
            final_source = collect_source_state(self.source_root, command_runner=self.run_command)
            final_binary_sha = sha256_file(self.binary)
            final_harness_sha = sha256_file(Path(__file__).resolve())
            self.report["source_after_matrix"] = final_source
            self.report["binary"]["sha256_after_matrix"] = final_binary_sha
            self.report["harness"]["sha256_after_matrix"] = final_harness_sha
            if (not final_source["clean"] or final_source["head"] != source["head"]
                    or final_source["tree"] != source["tree"]
                    or final_binary_sha != self.report["binary"]["sha256"]
                    or final_harness_sha != harness["sha256"]
                    or not self.report.get("provenance", {}).get("verified")):
                self.mark_incomplete(
                    "final-provenance", {"source": final_source,
                                         "binary_sha256": final_binary_sha},
                    "source or built binary changed, or provenance was not verified",
                )
            else:
                self.report["status"] = "pass"
                self.report["verdict"] = "PASS"
        except (Exception, KeyboardInterrupt) as error:
            self.step("failure: " + repr(error))
            self.report["status"] = "fail"
            self.report["verdict"] = "FAIL"
            if not any(item.get("check") == "runtime" for item in self.report["failures"]):
                self.report["failures"].append({
                    "check": "runtime",
                    "error": repr(error),
                    "traceback": traceback.format_exc(),
                })
        return {"PASS": 0, "UNPROVEN": 2}.get(self.report["verdict"], 1)


def plan_report(args):
    matrix = [
        "strict mount count and explicit TTL0 argv",
        "strict remote MAP_SHARED rejection (DIRECT_IO kernel negative control)",
        "A old-FD pread/fstat after B write",
        "B rename: A old name ENOENT, new name same inode, old FD body retained",
        "B unlink: A old FD nlink 0 and old body retained",
        "same-name recreate: fresh path new inode; old FD keeps original inode/body",
        "A old-FD fstat/pread immediately after B truncate and extension",
        "two-process O_APPEND with common release, complete records, old-FD visibility",
        "two mounts write different 1 MiB windows; both complete SHA-256 reads match",
        "two mounts write the same 1 MiB window; final bytes equal one complete writer payload",
        "RF3 root inventories (observational only; not payload correctness proof)",
        "own PID/starttime/PGID and exact mount cleanup",
    ]
    return {
        "schema": SCHEMA,
        "status": "incomplete",
        "verdict": "UNPROVEN",
        "reason": "--execute not supplied; no process, cluster, mount or real I/O was started",
        "matrix": matrix,
        "required_execute_argv": [
            "--execute", "--source-root", "<clean Git worktree root>", "--build-binary",
            "--work-root", "/tmp", "--report", "<new JSON path>",
        ],
        "strict_mount_argv": [
            "<binary>", "-gw", "<gateway>", "mount", "-c", "<empty.toml>", "--foreground",
            "--cluster-credentials", "<client.json>", "--consistency", "strict",
            "--client-metadata-cache-ttl", "0", "--kernel-metadata-cache=false",
            "--data-route", "direct|proxy", "<fresh mountpoint>",
        ],
        "resource_boundary": {
            "fresh_volume_root": "tempfile.mkdtemp(prefix=compactfs-cache-consistency-, dir=work-root)",
            "forbidden_work_roots": list(FORBIDDEN_WORK_ROOTS),
            "external_writes": "none; exact owned mountpoints only",
        },
        "limitations": [
            "strict TTL0, one physical host and loopback only; positive TTL does not have a "
            "claimed single-TTL staleness bound",
            "RF3 inventory is observational, not correlated to file chunk bytes",
            "a pathname unmount cannot be made atomic with mount-ID checks; SIGKILL prevents cleanup",
            "overlapping userspace syscall envelopes can include scheduling delays",
        ],
    }


def build_parser():
    parser = argparse.ArgumentParser(
        description="Real two-mount strict cache-consistency matrix; default is dry plan"
    )
    parser.add_argument("--helper", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--name", help=argparse.SUPPRESS)
    parser.add_argument("--mount", help=argparse.SUPPRESS)
    parser.add_argument("--barrier-root", help=argparse.SUPPRESS)
    parser.add_argument("--execute", action="store_true",
                        help="start the real isolated cluster and both FUSE mounts")
    parser.add_argument("--source-root", help="explicit clean Git source worktree root")
    parser.add_argument("--build-binary", action="store_true",
                        help="build product from the clean source root in the owned work root")
    parser.add_argument("--binary", help="external binaries are unverified and cannot execute")
    parser.add_argument("--work-root", default="/tmp",
                        help="existing parent for the fresh owned volume (default /tmp)")
    parser.add_argument("--report", help="new JSON report path; existing files are not replaced")
    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.helper:
        return helper_main(argv or sys.argv[1:])
    report_path = Path(args.report) if args.report else None
    if report_path is not None:
        try:
            validate_work_root(report_path.parent)
        except ValueError as error:
            print(f"invalid report directory: {error}", file=sys.stderr)
            return 2
    if report_path is not None and os.path.lexists(report_path):
        print(f"refusing to replace existing report: {report_path}", file=sys.stderr)
        return 2
    if report_path is not None and args.source_root:
        source_root = Path(args.source_root).resolve()
        output = report_path.resolve()
        if output == source_root or source_root in output.parents:
            report = {
                "schema": SCHEMA, "status": "incomplete", "verdict": "UNPROVEN",
                "reason": "report path is inside source worktree; refusing to dirty it",
            }
            print(json.dumps(report, ensure_ascii=False, indent=2))
            return 2
    if not args.execute:
        report = plan_report(args)
        if report_path:
            validate_work_root(report_path.parent)
            write_json_new(report_path, report)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 2
    report = {
        "schema": SCHEMA,
        "status": "running",
        "verdict": "UNPROVEN",
        "started_utc": None,
        "finished_utc": None,
        "commands": [],
        "operations": [],
        "checks": [],
        "failures": [],
        "owned_processes": [],
        "helpers": [],
        "mounts": [],
        "topology": {
            "gateway_count": 1,
            "auth_processes": 1,
            "meta_processes": 3,
            "data_processes": 3,
            "replication_factor": 3,
            "fuse_mounts": 2,
            "physical_hosts": 1,
        },
        "scope_limitations": [
            "loopback and one physical host; not a cross-host or network-partition test",
            "no conclusion about positive metadata TTL, local cached FUSE, or multi-host NBD; "
            "a positive user-space TTL may be followed by a kernel lease, so no single-TTL "
            "staleness bound is asserted",
            "in-harness build binds source HEAD/tree and binary SHA, but cannot prove a "
            "hostile concurrent source mutation was not reverted between checks",
            "functional correctness matrix, not a throughput benchmark",
            "RF3 object inventory is observational and not mapped to seed payload chunks",
            "pathname unmount is not atomic with mount-ID checks; SIGKILL prevents cleanup",
            "compactfs source/type and PID/argv corroborate but do not uniquely bind "
            "a FUSE connection to that process",
            "syscall interval timestamps bracket userspace calls and can include scheduling delays",
            "process-group cleanup cannot attribute descendants that create new sessions",
            "mountinfo observes only the current namespace; symlinks are refused but hidden "
            "overlay backing and concurrent mount replacement are not excluded",
        ],
        "cleanup": {"status": "not_run"},
    }
    runner = ConsistencyRunner(args, report)
    old_handlers = {sig: signal.getsignal(sig) for sig in TERMINATION_SIGNALS}
    for sig in TERMINATION_SIGNALS:
        signal.signal(sig, runner.handle_termination)
    try:
        try:
            exit_code = runner.execute()
        except (Exception, KeyboardInterrupt) as error:
            report["status"] = "fail"
            report["verdict"] = "FAIL"
            report["failures"].append({
                "check": "runner",
                "error": repr(error),
                "traceback": traceback.format_exc(),
            })
            exit_code = 1
        # Continue deferring catchable signals while publishing evidence: no
        # owned work remains to interrupt, and an absent report is not evidence.
        runner.cleanup_in_progress = True
        if runner.received_signals:
            report["termination_signals"] = runner.received_signals[:]
            report["status"] = "fail"
            report["verdict"] = "FAIL"
            exit_code = 1
        if report_path is None:
            report_path = Path("/tmp") / (
                "compactfs-cache-consistency-" + time.strftime("%Y%m%dT%H%M%S") + "-"
                + secrets.token_hex(4) + ".json"
            )
        try:
            validate_work_root(report_path.parent)
            write_json_new(report_path, report)
            print(f"report: {report_path}", flush=True)
        except Exception as error:
            print(f"report write failed: {error}", file=sys.stderr)
            exit_code = 1
        return exit_code
    finally:
        for sig, handler in old_handlers.items():
            signal.signal(sig, handler)


if __name__ == "__main__":
    sys.exit(main())
