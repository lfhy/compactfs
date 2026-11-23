#!/usr/bin/env python3
"""Real block-fault verification for strict Authority, Raft WAL and namespace snapshot publication.

The default is a no-side-effect dry run. --execute requires root, a private
mount namespace, an exactly-scoped work root and a clean source tree. The
runner owns one unique backing file, loop device, dm-flakey target, ext4 mount
and one test process at a time. It never uses shell interpolation and refuses
/data1 paths.

The evidence boundary is deliberately narrow: a dm-flakey write fault was
active for the entire public product action window. It does not identify a
particular file fsync or directory fsync inside that window, and drop_writes
is not a physical power-loss model.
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
import secrets
import shutil
import signal
import stat
import subprocess
import sys
import time
import traceback

ALLOWED_ROOT = pathlib.Path("/srv/compactfs-xfs/disk4")
TOKEN_RE = re.compile(r"^[0-9a-f]{32}$")
RUN_NAME_RE = re.compile(r"^cpfs-authority-blockfault-[0-9a-f]{32}$")
DM_NAME_RE = re.compile(r"^cpfs-authority-blockfault-[0-9a-f]{32}$")
LOOP_RE = re.compile(r"^/dev/loop[0-9]+$")
EVENT_RE = re.compile(r"^[a-z][a-z0-9-]*$")
TEST_FORMAT = "compactfs-authority-block-fault-test-v1"
RUNNER_FORMAT = "compactfs-authority-block-fault-runner-v1"
REPORT_FORMAT = "compactfs-authority-block-fault-report-v1"
REPORT_FORMAT_COMPATIBILITY = {
    "base_report": REPORT_FORMAT,
    "drop_reset_proof": "compactfs-authority-drop-reset-proof-v2",
    "legacy_drop_reset_booleans_accepted": False,
    "compatibility_mode": "v1 additive fields with mandatory versioned drop-reset proof",
}
MAX_EVENT_BYTES = 1 << 20
MAX_COMMAND_CAPTURE = 64 << 10
MAX_GO_EVENT_TIMEOUT = 300
EVENT_PUBLISH_GRACE_SECONDS = 15
CONSISTENCY_KEYS = frozenset(
    {
        "authority_prefix_stable",
        "authority_active_ready",
        "namespace_watermark_matches_marker",
        "raft_prefix_stable",
        "raft_ready",
        "snapshot_valid",
        "authority_term_matches_raft",
        "authority_leader_matches_raft",
    }
)
NAMESPACE_DIGEST_COMPONENTS = ("entries", "dentries", "chunks", "xattrs")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
AUTHORITY_HASH_RE = re.compile(r"^[0-9a-f]{32}$")
FILESYSTEM_UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)
EXT4_SUPERBLOCK_OFFSET = 1024
EXT4_SUPERBLOCK_BYTES = 1024
EXT4_MAGIC_OFFSET = 0x38
EXT4_UUID_OFFSET = 0x68
EXT4_UUID_BYTES = 16
# drop_writes is restored only after the owned ext4 mount has completed a
# non-lazy unmount while the fault is still active. That drains writeback
# through the dropping target and releases the superblock's page cache before
# normal writes are enabled. Missing or incomplete proof is a hard failure.
DROP_WRITES_SAFE_RESET_IMPLEMENTED = True
DROP_WRITES_SAFE_RESET_BLOCKER = "drop-writes reset implementation is not enabled"
DROP_WRITES_PROOF_INCOMPLETE = "drop-writes reset proof is missing or incomplete"
DROP_RESET_PROOF_FORMAT = "compactfs-authority-drop-reset-proof-v2"
DROP_SENTINEL_PROOF_FORMAT = "compactfs-authority-drop-sentinel-proof-v1"
DROP_UNMOUNT_EVIDENCE_FORMAT = "compactfs-authority-drop-unmount-evidence-v1"
DROP_RESET_EVIDENCE_FORMAT = "compactfs-authority-drop-reset-evidence-v1"
DROP_SENTINEL_BYTES = 4096
DROP_SENTINEL_PREFIX = ".cpfs-drop-sentinel-"
DROP_RESET_DERIVED_KEYS = frozenset(
    {
        "unmounted_while_drop_writes_active",
        "writeback_drained_before_normal",
        "page_cache_dropped_before_normal",
        "same_backing_dev_inode",
    }
)
ACTIVE_WORKLOAD_MARKERS = (
    "benchmark-multiwriter.py",
    "compare-old-singlewriter.py",
    "compactfs-legacy-singlewriter",
    "compactfs-multiwriter-client",
    "verify-native-block-fsync.py",
    "verify-authority-block-fsync.py",
    "verify-vm-powerloss.py",
    "verify-nbd-e2e.py",
    "verify-arrays-multiwriter.py",
    "verify-gateway-cluster.py",
    "verify-weighted-cluster.py",
    "verify-eventual-cluster.py",
    "verify-cluster-ha.py",
    "verify-crosshost-maintenance.py",
    "verify-xfstests.py",
    "profile-multiwriter.py",
    "profile-cache.py",
    "xfstests/check",
    "cap1m",
)
COMMANDS = []
EVENTS = []
COMMAND_LOG_PATH = None
COMMAND_CHAIN_HEAD = None
COMMAND_CHAIN_COUNT = 0
EVENT_CHAIN_HEAD = None
EVENT_CHAIN_COUNT = 0


class HarnessError(RuntimeError):
    pass


class OwnershipError(HarnessError):
    pass


def utc_now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def canonical_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def sha256_bytes(value):
    if isinstance(value, str):
        value = value.encode()
    return hashlib.sha256(value).hexdigest()


def sha256_file(path):
    digest = hashlib.sha256()
    with pathlib.Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _is_uint(value):
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _is_sha256(value):
    return isinstance(value, str) and SHA256_RE.fullmatch(value) is not None


def _is_filesystem_uuid(value):
    return isinstance(value, str) and FILESYSTEM_UUID_RE.fullmatch(value) is not None


def _is_authority_hash(value):
    return isinstance(value, str) and AUTHORITY_HASH_RE.fullmatch(value) is not None


def _is_positive_uint(value):
    return _is_uint(value) and value > 0


def _is_nonempty_string(value):
    return isinstance(value, str) and bool(value)


def _is_mount_id(value):
    return (
        isinstance(value, str)
        and value.isascii()
        and value.isdigit()
        and int(value) > 0
    )


def _evidence_errors_are_empty(value):
    return isinstance(value, list) and not value


def drop_sentinel_payload(token, phase):
    if not TOKEN_RE.fullmatch(str(token)):
        raise ValueError("invalid drop-writes sentinel token")
    if phase not in ("baseline", "attempted"):
        raise ValueError("invalid drop-writes sentinel phase")
    seed = hashlib.sha256(
        ("compactfs-authority-drop-sentinel-{}-{}".format(phase, token)).encode()
    ).digest()
    return seed * (DROP_SENTINEL_BYTES // len(seed))


def drop_sentinel_path(mountpoint, token):
    if not TOKEN_RE.fullmatch(str(token)):
        raise ValueError("invalid drop-writes sentinel token")
    return pathlib.Path(mountpoint) / (DROP_SENTINEL_PREFIX + token)


def _namespace_digest(value):
    """Validate the strict namespace identity emitted by the Go verifier.

    The digest covers the complete namespace records, not just the names used
    by the visibility probe. Go must emit this exact schema so a matching name
    with damaged size, chunk maps, xattrs, or directory metadata cannot pass.
    """
    required = {
        "bytes",
        "sha256",
        *NAMESPACE_DIGEST_COMPONENTS,
        "next_inode",
        "version",
    }
    if not isinstance(value, dict) or set(value) != required:
        return None
    if not _is_uint(value["bytes"]) or value["bytes"] <= 0:
        return None
    if not _is_sha256(value["sha256"]):
        return None
    for component in NAMESPACE_DIGEST_COMPONENTS:
        item = value[component]
        if not isinstance(item, dict) or set(item) != {"bytes", "sha256"}:
            return None
        if not _is_uint(item["bytes"]) or not _is_sha256(item["sha256"]):
            return None
    if not _is_uint(value["next_inode"]) or value["next_inode"] < 2:
        return None
    if not _is_uint(value["version"]) or value["version"] < 1:
        return None
    return value


def _snapshot_identity(value):
    """Validate the snapshot identity fields used to bind a receipt to state."""
    required = {
        "generation",
        "last_included_index",
        "last_included_term",
        "commit",
        "applied",
        "payload_bytes",
        "payload_sha256",
        "authority_applied",
        "authority_head_hash",
        "journal_entries",
        "journal_bytes",
        "journal_sha256",
        "journal_first_sequence",
        "journal_last_sequence",
        "journal_last_hash",
        "domain_set_sha256",
        "domains",
    }
    if not isinstance(value, dict) or not required.issubset(value):
        return None
    if any(
        not _is_uint(value[name])
        for name in (
            "generation",
            "last_included_index",
            "last_included_term",
            "commit",
            "applied",
            "payload_bytes",
            "authority_applied",
            "journal_entries",
            "journal_bytes",
            "journal_first_sequence",
            "journal_last_sequence",
        )
    ):
        return None
    if value["payload_bytes"] <= 0 or not _is_sha256(value["payload_sha256"]):
        return None
    if not _is_authority_hash(value["authority_head_hash"]):
        return None
    if value["journal_bytes"] <= 0 or not _is_sha256(value["journal_sha256"]):
        return None
    if not _is_authority_hash(value["journal_last_hash"]):
        return None
    if not _is_sha256(value["domain_set_sha256"]):
        return None
    domains = value["domains"]
    if not isinstance(domains, list) or not domains:
        return None
    normalized_domains = []
    names = set()
    for domain in domains:
        if not isinstance(domain, dict) or set(domain) != {
            "version",
            "domain",
            "applied",
            "bytes",
            "sha256",
        }:
            return None
        if (
            not _is_uint(domain["version"])
            or domain["version"] < 1
            or not isinstance(domain["domain"], str)
            or not domain["domain"]
            or not _is_uint(domain["applied"])
            or not _is_uint(domain["bytes"])
            or not _is_sha256(domain["sha256"])
        ):
            return None
        if domain["domain"] in names:
            return None
        names.add(domain["domain"])
        normalized_domains.append(
            (
                domain["domain"],
                domain["version"],
                domain["applied"],
                domain["bytes"],
                domain["sha256"],
            )
        )
    if "namespace" not in names:
        return None
    return {
        "generation": value["generation"],
        "last_included_index": value["last_included_index"],
        "last_included_term": value["last_included_term"],
        "commit": value["commit"],
        "applied": value["applied"],
        "payload_bytes": value["payload_bytes"],
        "payload_sha256": value["payload_sha256"],
        "authority_applied": value["authority_applied"],
        "authority_head_hash": value["authority_head_hash"],
        "journal_entries": value["journal_entries"],
        "journal_bytes": value["journal_bytes"],
        "journal_sha256": value["journal_sha256"],
        "journal_first_sequence": value["journal_first_sequence"],
        "journal_last_sequence": value["journal_last_sequence"],
        "journal_last_hash": value["journal_last_hash"],
        "domain_set_sha256": value["domain_set_sha256"],
        "domains": tuple(sorted(normalized_domains)),
    }


def _snapshot_identities_equal(left, right):
    left = _snapshot_identity(left)
    right = _snapshot_identity(right)
    return left is not None and left == right


def _close_errors_are_empty(value, required=False):
    if not isinstance(value, dict):
        return False
    if "close_errors" not in value:
        return not required
    errors = value["close_errors"]
    return isinstance(errors, list) and all(
        isinstance(error, str) and error == "" for error in errors
    )


def _observation_errors_are_empty(value):
    # The Go fixture uses omitempty, so successful events omit this field.
    # A present field must be an empty JSON array; any reported observation
    # invalidates the event even if the primary action otherwise succeeded.
    if not isinstance(value, dict):
        return False
    if "observation_errors" not in value:
        return True
    errors = value["observation_errors"]
    return isinstance(errors, list) and not errors


def _cold_consistency_ok(cold):
    consistency = cold.get("consistency") if isinstance(cold, dict) else None
    if not isinstance(consistency, dict):
        return False
    if set(consistency) != CONSISTENCY_KEYS:
        return False
    if not all(value is True for value in consistency.values()):
        return False
    return cold.get("snapshot_valid") is True


def reject_data1(path):
    parts = pathlib.PurePath(os.fspath(path)).parts
    if "data1" in parts:
        raise HarnessError("refusing /data1 path: " + str(path))


def reject_symlink_components(path):
    path = pathlib.Path(path)
    for parent in (path, *path.parents):
        if parent == pathlib.Path(parent.anchor):
            break
        try:
            info = os.lstat(parent)
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(info.st_mode):
            raise OwnershipError("refusing symlink path component: " + str(parent))


def path_below(path, parent):
    try:
        pathlib.Path(path).relative_to(pathlib.Path(parent))
        return True
    except ValueError:
        return False


def validate_work_root(raw):
    path = pathlib.Path(raw)
    reject_data1(path)
    reject_symlink_components(path)
    try:
        resolved = path.resolve(strict=True)
    except OSError as error:
        raise HarnessError("work root does not exist: " + str(error)) from error
    allowed = ALLOWED_ROOT.resolve(strict=True)
    if resolved != allowed:
        raise HarnessError("work root must be exactly " + str(allowed) + ", got " + str(resolved))
    if path.is_symlink() or not path.is_dir():
        raise HarnessError("work root must be a real directory")
    reject_data1(resolved)
    return resolved


def sync_directory(path):
    directory = os.open(
        path,
        os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0),
    )
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def write_new(path, value, mode=0o600, sync_parent=True):
    path = pathlib.Path(path)
    reject_data1(path)
    reject_symlink_components(path.parent)
    parent = path.parent.resolve(strict=True)
    if path.parent.is_symlink() or not parent.is_dir():
        raise OwnershipError("parent must be a real directory: " + str(path.parent))
    path = parent / path.name
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags, mode)
    try:
        data = value.encode() if isinstance(value, str) else value
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short write while creating " + str(path))
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)
    if sync_parent:
        sync_directory(parent)


def write_json_new(path, value, mode=0o600):
    path = pathlib.Path(path)
    reject_data1(path)
    reject_symlink_components(path.parent)
    parent = path.parent.resolve(strict=True)
    reject_data1(parent)
    temporary = parent / (".{}.tmp-{}-{}".format(path.name, os.getpid(), secrets.token_hex(8)))
    try:
        write_new(temporary, canonical_json(value) + "\n", mode)
        os.link(temporary, parent / path.name)
        os.unlink(temporary)
        sync_directory(parent)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def read_owned_file(path, limit=MAX_EVENT_BYTES):
    path = pathlib.Path(path)
    flags = os.O_RDONLY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise OwnershipError("owned file is not regular: " + str(path))
        if info.st_size < 0 or info.st_size > limit:
            raise OwnershipError("owned file has unexpected size: " + str(path))
        chunks = []
        remaining = limit + 1
        while remaining:
            chunk = os.read(fd, min(remaining, 64 << 10))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        body = b"".join(chunks)
        if len(body) > limit:
            raise OwnershipError("owned file exceeds limit: " + str(path))
        return body
    finally:
        os.close(fd)


def read_owned_file_info(path, limit):
    """Read one regular inode and return evidence from that same open file."""
    path = pathlib.Path(path)
    flags = os.O_RDONLY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise OwnershipError("owned file is not regular: " + str(path))
        if info.st_size < 0 or info.st_size > limit:
            raise OwnershipError("owned file has unexpected size: " + str(path))
        chunks = []
        remaining = info.st_size + 1
        while remaining:
            chunk = os.read(fd, min(remaining, 64 << 10))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        body = b"".join(chunks)
        if len(body) != info.st_size:
            raise OwnershipError("owned file changed while being read: " + str(path))
        return body, info
    finally:
        os.close(fd)


def publish_or_verify_report_sidecar(path, digest):
    """Publish the digest sidecar once, or require an existing one to match."""
    path = pathlib.Path(path)
    try:
        write_new(path, digest + "\n")
        return
    except FileExistsError:
        pass
    existing = read_owned_file(path, limit=256).decode(errors="strict").strip()
    if existing != digest:
        raise HarnessError(
            "report.sha256 already exists with a different digest: {} != {}".format(
                existing, digest
            )
        )


def append_command_chain(record):
    global COMMAND_CHAIN_HEAD, COMMAND_CHAIN_COUNT
    saved = dict(record)
    saved["previous_sha256"] = COMMAND_CHAIN_HEAD
    digest = sha256_bytes(canonical_json(saved))
    saved["chain_sha256"] = digest
    COMMAND_CHAIN_HEAD = digest
    COMMAND_CHAIN_COUNT += 1
    saved["chain_index"] = COMMAND_CHAIN_COUNT
    COMMANDS.append(saved)
    if COMMAND_LOG_PATH is not None:
        flags = os.O_WRONLY | os.O_APPEND | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(COMMAND_LOG_PATH, flags)
        try:
            body = (canonical_json(saved) + "\n").encode()
            view = memoryview(body)
            while view:
                written = os.write(fd, view)
                if written <= 0:
                    raise OSError("short command-log write")
                view = view[written:]
            os.fsync(fd)
        finally:
            os.close(fd)


def append_event_chain(actor, event, body_sha256):
    global EVENT_CHAIN_HEAD, EVENT_CHAIN_COUNT
    record = {
        "actor": actor,
        "event": event,
        "body_sha256": body_sha256,
        "previous_sha256": EVENT_CHAIN_HEAD,
    }
    digest = sha256_bytes(canonical_json(record))
    record["chain_sha256"] = digest
    record["chain_index"] = EVENT_CHAIN_COUNT + 1
    EVENT_CHAIN_HEAD = digest
    EVENT_CHAIN_COUNT += 1
    EVENTS.append(record)


def run(argv, timeout, cwd=None, env=None, check=True):
    started = time.monotonic()
    process = subprocess.Popen(
        [str(item) for item in argv],
        cwd=None if cwd is None else str(cwd),
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    timed_out = False
    try:
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            stdout, stderr = process.communicate(timeout=5)
    except BaseException:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
        raise
    record = {
        "argv": [str(item) for item in argv],
        "cwd": None if cwd is None else str(cwd),
        "seconds": round(time.monotonic() - started, 6),
        "exit_code": process.returncode,
        "timed_out": timed_out,
        "stdout": stdout.decode(errors="replace")[-MAX_COMMAND_CAPTURE:],
        "stderr": stderr.decode(errors="replace")[-MAX_COMMAND_CAPTURE:],
    }
    append_command_chain(record)
    if timed_out:
        raise HarnessError("command timed out: " + json.dumps(record["argv"]))
    if check and process.returncode != 0:
        raise HarnessError(
            "command failed: " + json.dumps(record["argv"]) + "\n" + record["stderr"]
        )
    return record


def process_info(pid):
    try:
        raw = pathlib.Path("/proc/{}/stat".format(pid)).read_text()
        fields = raw.rsplit(") ", 1)[1].split()
        return {
            "pid": pid,
            "state": fields[0],
            "ppid": int(fields[1]),
            "pgid": int(fields[2]),
            "start_ticks": int(fields[19]),
        }
    except (OSError, IndexError, ValueError):
        return None


def process_argv(pid, limit=4096):
    try:
        raw = pathlib.Path("/proc/{}/cmdline".format(pid)).read_bytes()
    except OSError:
        return None
    if len(raw) > limit:
        return None
    return [part.decode(errors="replace") for part in raw.split(b"\0") if part]


def process_gone(pid, start_ticks):
    current = process_info(pid)
    return current is None or current["start_ticks"] != start_ticks


def ancestor_pids(pid=None):
    """Return this process and its launch ancestry.

    A shell wrapper commonly carries the runner command in its argv.  It is
    not a concurrent workload, so preflight must skip it while still rejecting
    an independently launched second benchmark or block-fault process.
    """
    current = os.getpid() if pid is None else int(pid)
    ancestors = set()
    while current > 1 and current not in ancestors:
        ancestors.add(current)
        info = process_info(current)
        if info is None:
            break
        current = info["ppid"]
    return ancestors


def related_workload(pid, argv, exempt_pids):
    if pid in exempt_pids or not argv:
        return None
    joined = " ".join(argv)
    if "authority-block-fault.test" in joined:
        return joined
    if any(marker in joined for marker in ACTIVE_WORKLOAD_MARKERS):
        return joined
    return None


def stop_owned_process(record, grace=3):
    if record is None or record.get("process") is None:
        return []
    process = record["process"]
    try:
        process.wait(timeout=0)
        return []
    except subprocess.TimeoutExpired:
        pass
    current = process_info(process.pid)
    if current is None:
        try:
            process.wait(timeout=1)
        except subprocess.TimeoutExpired:
            return ["owned child disappeared without being reaped"]
        return []
    if current["start_ticks"] != record["start_ticks"] or current["pgid"] != process.pid:
        return ["refusing to signal a process whose PID/starttime/PGID changed"]
    for signum, wait_seconds in ((signal.SIGTERM, grace), (signal.SIGKILL, grace)):
        try:
            os.killpg(process.pid, signum)
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=wait_seconds)
            break
        except subprocess.TimeoutExpired:
            continue
    if process.poll() is None:
        return ["owned child survived SIGTERM and SIGKILL"]
    return []


def unshare_private_mount_namespace():
    before = os.readlink("/proc/self/ns/mnt")
    libc = ctypes.CDLL(None, use_errno=True)
    libc.unshare.argtypes = [ctypes.c_int]
    libc.mount.argtypes = [
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_ulong,
        ctypes.c_char_p,
    ]
    clone_new_ns = 0x00020000
    if libc.unshare(clone_new_ns) != 0:
        code = ctypes.get_errno()
        raise HarnessError("unshare(CLONE_NEWNS) failed: " + os.strerror(code))
    ms_rec = 16384
    ms_private = 1 << 18
    if libc.mount(None, b"/", None, ms_rec | ms_private, None) != 0:
        code = ctypes.get_errno()
        raise HarnessError("making mount propagation private failed: " + os.strerror(code))
    after = os.readlink("/proc/self/ns/mnt")
    if before == after:
        raise HarnessError("unshare did not produce a new mount namespace")
    return {"before": before, "after": after}


def unescape_mountinfo(value):
    return re.sub(r"\\([0-7]{3})", lambda match: chr(int(match.group(1), 8)), value)


def mount_records(path=None, text=None):
    if text is None:
        text = pathlib.Path("/proc/self/mountinfo").read_text()
    records = []
    for line in text.splitlines():
        before, separator, after = line.partition(" - ")
        if not separator:
            continue
        fields, extra = before.split(), after.split()
        if len(fields) < 6 or len(extra) < 3:
            continue
        target = unescape_mountinfo(fields[4])
        if path is not None and target != str(path):
            continue
        records.append(
            {
                "mount_id": fields[0],
                "source": unescape_mountinfo(extra[1]),
                "fstype": unescape_mountinfo(extra[0]),
                "target": target,
                "options": fields[5],
            }
        )
    return records


def verify_mount(mapper, mountpoint):
    records = mount_records(mountpoint)
    if len(records) != 1:
        raise OwnershipError("expected exactly one owned mount at {}: {}".format(mountpoint, records))
    record = records[0]
    if record["fstype"] != "ext4":
        raise OwnershipError("owned mount is not ext4: " + json.dumps(record))
    if record["source"] not in {str(mapper), os.path.realpath(mapper)}:
        raise OwnershipError("owned mount source mismatch: " + json.dumps(record))
    return record


def filesystem_identity(path):
    info = os.lstat(path)
    if not stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode):
        raise OwnershipError("backing file is not regular: " + str(path))
    return {
        "path": str(path),
        "device": info.st_dev,
        "inode": info.st_ino,
        "uid": info.st_uid,
        "gid": info.st_gid,
        "size": info.st_size,
        "mode": oct(stat.S_IMODE(info.st_mode)),
    }


def directory_identity(path):
    info = os.lstat(path)
    if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
        raise OwnershipError("owned path is not a real directory: " + str(path))
    return {
        "path": str(path),
        "device": info.st_dev,
        "inode": info.st_ino,
        "uid": info.st_uid,
        "gid": info.st_gid,
        "mode": oct(stat.S_IMODE(info.st_mode)),
    }


def verify_backing_identity(path, expected):
    current = filesystem_identity(path)
    for key in ("device", "inode", "uid", "gid", "size"):
        if current[key] != expected[key]:
            raise OwnershipError("backing {} changed: expected {!r}, got {!r}".format(
                key, expected[key], current[key]
            ))
    return current


def ext4_filesystem_uuid(path):
    """Read the ext4 UUID from the runner-owned backing image."""
    path = pathlib.Path(path)
    reject_data1(path)
    flags = os.O_RDONLY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    try:
        superblock = os.pread(fd, EXT4_SUPERBLOCK_BYTES, EXT4_SUPERBLOCK_OFFSET)
        if len(superblock) != EXT4_SUPERBLOCK_BYTES:
            raise OwnershipError("ext4 superblock is truncated: " + str(path))
        if superblock[EXT4_MAGIC_OFFSET:EXT4_MAGIC_OFFSET + 2] != b"\x53\xef":
            raise OwnershipError("owned backing is not ext4: " + str(path))
        raw = superblock[EXT4_UUID_OFFSET:EXT4_UUID_OFFSET + EXT4_UUID_BYTES]
    finally:
        os.close(fd)
    if len(raw) != EXT4_UUID_BYTES or raw == b"\0" * EXT4_UUID_BYTES:
        raise OwnershipError("ext4 filesystem UUID is absent: " + str(path))
    value = raw.hex()
    return "{}-{}-{}-{}-{}".format(
        value[0:8], value[8:12], value[12:16], value[16:20], value[20:32]
    )


def executable_identity(path):
    resolved = pathlib.Path(path).resolve(strict=True)
    identity = filesystem_identity(resolved)
    identity["sha256"] = sha256_file(resolved)
    return identity


def create_backing(path, size):
    path = pathlib.Path(path)
    reject_data1(path)
    flags = os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC | os.O_NOFOLLOW
    fd = os.open(path, flags, 0o600)
    try:
        os.posix_fallocate(fd, 0, size)
        os.fsync(fd)
    finally:
        os.close(fd)
    identity = filesystem_identity(path)
    if identity["size"] != size or identity["uid"] != os.geteuid() or identity["gid"] != os.getegid():
        raise OwnershipError("new backing identity is unexpected: " + json.dumps(identity))
    return identity


def dm_sysfs_optional(name):
    if not DM_NAME_RE.fullmatch(name):
        raise OwnershipError("invalid dm name: " + name)
    matches = []
    for entry in pathlib.Path("/sys/block").iterdir():
        try:
            observed = (entry / "dm" / "name").read_text().strip()
        except OSError:
            continue
        if observed == name:
            matches.append(entry)
    if len(matches) > 1:
        raise OwnershipError("dm ownership lookup returned multiple matches for " + name)
    if not matches:
        return None
    entry = matches[0]
    return {
        "name": name,
        "block_name": entry.name,
        "uuid": (entry / "dm" / "uuid").read_text().strip(),
        "sysfs": str(entry),
    }


def dm_backing_matches(loop, device):
    if device in {str(loop), os.path.realpath(loop)}:
        return True
    match = re.fullmatch(r"([0-9]+):([0-9]+)", device)
    if match is None:
        return False
    info = os.stat(loop)
    return os.major(info.st_rdev) == int(match.group(1)) and os.minor(info.st_rdev) == int(match.group(2))


def dm_owned(name, uuid, loop):
    record = dm_sysfs_optional(name)
    if record is None:
        raise OwnershipError("owned dm is absent: " + name)
    if record["uuid"] != uuid:
        raise OwnershipError("dm UUID mismatch: {} != {}".format(record["uuid"], uuid))
    mapper = pathlib.Path("/dev/mapper") / name
    expected = pathlib.Path("/dev") / record["block_name"]
    if mapper.resolve(strict=True) != expected.resolve(strict=True):
        raise OwnershipError("mapper does not resolve to the owned dm node")
    table = run(["dmsetup", "table", name], timeout=10)["stdout"].strip()
    fields = table.split()
    if len(fields) < 7 or fields[2] != "flakey" or not dm_backing_matches(loop, fields[3]):
        raise OwnershipError("dm table is not the owned flakey target: " + table)
    try:
        up, down = int(fields[5]), int(fields[6])
    except ValueError as error:
        raise OwnershipError("dm intervals are invalid: " + table) from error
    if up > 0 and down == 0:
        mode = "normal"
    elif up == 0 and down > 0:
        if "drop_writes" in fields[7:]:
            mode = "drop-writes"
        elif "error_writes" in fields[7:]:
            mode = "error-writes"
        else:
            raise OwnershipError("dm down state has no recognized write feature: " + table)
    else:
        raise OwnershipError("dm is not in a clearly controlled state: " + table)
    record.update({"mapper": str(mapper), "real": str(mapper.resolve(strict=True)), "table": table, "mode": mode})
    return record


def flakey_table(loop, sectors, mode):
    if not isinstance(sectors, int) or sectors <= 0:
        raise ValueError("sectors must be positive")
    if not LOOP_RE.fullmatch(str(loop)):
        raise ValueError("invalid loop device")
    if mode == "normal":
        return "0 {} flakey {} 0 86400 0 0".format(sectors, loop)
    if mode == "error-writes":
        return "0 {} flakey {} 0 0 86400 1 error_writes".format(sectors, loop)
    if mode == "drop-writes":
        return "0 {} flakey {} 0 0 86400 1 drop_writes".format(sectors, loop)
    raise ValueError("unsupported dm-flakey mode " + str(mode))


def switch_dm(name, uuid, loop, mode):
    owned = dm_owned(name, uuid, loop)
    table = flakey_table(loop, int(owned["table"].split()[1]), mode)
    run(["dmsetup", "load", name, "--table", table], timeout=10)
    run(["dmsetup", "suspend", "--noflush", name], timeout=10)
    run(["dmsetup", "resume", "--noflush", name], timeout=10)
    current = dm_owned(name, uuid, loop)
    if current["mode"] != mode:
        raise OwnershipError("dm did not switch to {}: {}".format(mode, current["table"]))
    return {
        "mode": mode,
        "table": current["table"],
        "status": run(["dmsetup", "status", name], timeout=10)["stdout"].strip(),
    }


def verify_loop(loop, backing, backing_identity):
    if not LOOP_RE.fullmatch(str(loop)):
        raise OwnershipError("invalid loop device: " + str(loop))
    verify_backing_identity(backing, backing_identity)
    sysfs = pathlib.Path("/sys/block") / pathlib.Path(loop).name / "loop" / "backing_file"
    observed = sysfs.read_text().strip()
    if not observed:
        raise OwnershipError("owned loop has no backing file")
    try:
        observed_info = os.stat(observed)
    except OSError as error:
        raise OwnershipError("cannot stat loop backing {}: {}".format(observed, error)) from error
    if (observed_info.st_dev, observed_info.st_ino) != (backing_identity["device"], backing_identity["inode"]):
        raise OwnershipError("loop backing dev/inode mismatch")
    listing = [line for line in run(["losetup", "-j", str(backing)], timeout=10)["stdout"].splitlines() if line.strip()]
    if len(listing) != 1 or listing[0].split()[0].rstrip(":") != loop:
        raise OwnershipError("losetup does not uniquely identify the owned loop: " + repr(listing))
    return {
        "loop": loop,
        "observed_backing": observed,
        "backing_device": observed_info.st_dev,
        "backing_inode": observed_info.st_ino,
        "losetup": listing[0],
    }


def loops_for_backing(backing):
    listing = run(["losetup", "-j", str(backing)], timeout=10)["stdout"].strip()
    loops = []
    for line in listing.splitlines():
        if not line.strip():
            continue
        loop = line.split()[0].rstrip(":")
        if not LOOP_RE.fullmatch(loop):
            raise OwnershipError("losetup returned an invalid loop: " + line)
        if loop not in loops:
            loops.append(loop)
    return loops


def verify_loop_detached(loop, backing):
    sysfs = pathlib.Path("/sys/block") / pathlib.Path(loop).name / "loop" / "backing_file"
    try:
        observed = sysfs.read_text().strip()
    except FileNotFoundError:
        observed = None
    if observed:
        raise OwnershipError("owned loop still reports a backing file")
    loops = loops_for_backing(backing)
    if loops:
        raise OwnershipError("owned backing is still attached: " + json.dumps(loops))
    return {
        "loop": loop,
        "sysfs_backing_file": observed,
        "losetup_backing": loops,
    }


def pwrite_all(fd, data, offset):
    view = memoryview(data)
    while view:
        written = os.pwrite(fd, view, offset)
        if written <= 0:
            raise OSError(errno.EIO, "short block-device write")
        offset += written
        view = view[written:]


def raw_fault_probe(dm, token):
    fd = os.open(dm["real"], os.O_RDWR | os.O_SYNC | os.O_CLOEXEC | os.O_NOFOLLOW)
    normal = hashlib.sha256(("normal-" + token).encode()).digest() * 128
    fault = hashlib.sha256(("fault-" + token).encode()).digest() * 128
    result = {}
    try:
        pwrite_all(fd, normal, 0)
        os.fsync(fd)
        if os.pread(fd, len(normal), 0) != normal:
            raise HarnessError("normal raw probe readback mismatch")
        result["normal_write_fsync"] = "success"
        result["error_table"] = switch_dm(dm["name"], dm["uuid"], dm["loop"], "error-writes")
        fault_error = None
        try:
            pwrite_all(fd, fault, len(normal))
            os.fsync(fd)
        except OSError as error:
            fault_error = error
        if fault_error is None or fault_error.errno != errno.EIO:
            raise HarnessError("error_writes raw probe did not return EIO")
        result["error_write_fsync_errno"] = fault_error.errno
        result["normal_table"] = switch_dm(dm["name"], dm["uuid"], dm["loop"], "normal")
        return result
    finally:
        os.close(fd)


def compact_mount_evidence(record):
    return {
        name: record[name]
        for name in ("mount_id", "source", "fstype", "target", "options")
    }


def compact_dm_evidence(record):
    return {
        name: record[name]
        for name in ("name", "uuid", "loop", "mapper", "real", "table", "mode")
    }


def write_drop_sentinel_baseline(args, report):
    dm = dm_owned(args.dm["name"], args.dm["uuid"], args.dm["loop"])
    if dm["mode"] != "normal":
        raise OwnershipError("drop-writes sentinel baseline must be written before the fault")
    path = drop_sentinel_path(args.mountpoint, args.token)
    payload = drop_sentinel_payload(args.token, "baseline")
    mount = verify_mount(args.dm["mapper"], args.mountpoint)
    backing = filesystem_identity(args.backing)
    filesystem_uuid = ext4_filesystem_uuid(args.backing)
    write_new(path, payload)
    observed, observed_info = read_owned_file_info(path, len(payload))
    if observed != payload or observed_info.st_size != len(payload):
        raise HarnessError("drop-writes sentinel baseline readback mismatch")
    filesystem_device = os.stat(args.mountpoint).st_dev
    if filesystem_device != observed_info.st_dev:
        raise OwnershipError("drop-writes sentinel is not on the guarded ext4 mount")
    evidence = {
        "format": DROP_SENTINEL_PROOF_FORMAT,
        "path": str(path),
        "mountpoint": str(args.mountpoint),
        "baseline": {
            "phase": "before-fault",
            "fault_mode": dm["mode"],
            "mount": compact_mount_evidence(mount),
            "dm": compact_dm_evidence(dm),
            "backing": backing,
            "filesystem_uuid": filesystem_uuid,
            "filesystem_device": filesystem_device,
            "length": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
            "device": observed_info.st_dev,
            "inode": observed_info.st_ino,
            "file_fsync": "success",
            "directory_fsync": "success",
            "readback": "success",
            "errors": [],
        },
        "attempted": None,
        "cold": None,
        "errors": [],
    }
    report["drop_sentinel"] = evidence
    return evidence


def overwrite_drop_sentinel_after_fault(args, report):
    sentinel = report.get("drop_sentinel")
    if not isinstance(sentinel, dict):
        raise HarnessError("drop-writes sentinel baseline evidence is missing")
    path = drop_sentinel_path(args.mountpoint, args.token)
    if sentinel.get("path") != str(path):
        raise OwnershipError("drop-writes sentinel path changed after setup")
    baseline = sentinel.get("baseline")
    if not isinstance(baseline, dict):
        raise HarnessError("drop-writes sentinel baseline payload is missing")
    payload = drop_sentinel_payload(args.token, "attempted")
    if (
        baseline.get("length") != len(payload)
        or baseline.get("sha256") == hashlib.sha256(payload).hexdigest()
    ):
        raise HarnessError("drop-writes sentinel baseline/attempted payloads are invalid")
    dm_before = dm_owned(args.dm["name"], args.dm["uuid"], args.dm["loop"])
    if dm_before["mode"] != "drop-writes":
        raise OwnershipError("refusing sentinel overwrite before drop-writes is active")

    flags = os.O_WRONLY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    try:
        before_info = os.fstat(fd)
        if not stat.S_ISREG(before_info.st_mode):
            raise OwnershipError("drop-writes sentinel is not a regular file")
        if before_info.st_size != len(payload):
            raise OwnershipError("drop-writes sentinel length changed before overwrite")
        pwrite_all(fd, payload, 0)
        os.fsync(fd)
        after_info = os.fstat(fd)
    finally:
        os.close(fd)
    sync_directory(path.parent)
    dm_after = dm_owned(args.dm["name"], args.dm["uuid"], args.dm["loop"])
    if dm_after["mode"] != "drop-writes":
        raise OwnershipError("drop-writes was not active for the sentinel overwrite")
    sentinel["attempted"] = {
        "phase": "drop-writes-before-action",
        "fault_mode_before": dm_before["mode"],
        "fault_mode_after": dm_after["mode"],
        "length": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
        "device": after_info.st_dev,
        "inode": after_info.st_ino,
        "file_fsync": "success",
        "directory_fsync": "success",
        "errors": [],
    }
    report["drop_sentinel"] = sentinel
    return sentinel["attempted"]


def observe_drop_sentinel_after_cold(args, report):
    sentinel = report.get("drop_sentinel")
    if not isinstance(sentinel, dict):
        raise HarnessError("drop-writes sentinel evidence is missing after reset")
    baseline = sentinel.get("baseline")
    attempted = sentinel.get("attempted")
    if not isinstance(baseline, dict) or not isinstance(attempted, dict):
        raise HarnessError("drop-writes sentinel phases are incomplete before cold mount")
    mount = verify_mount(args.dm["mapper"], args.mountpoint)
    path = drop_sentinel_path(args.mountpoint, args.token)
    filesystem_device = os.stat(args.mountpoint).st_dev
    filesystem_uuid = ext4_filesystem_uuid(args.backing)
    cold = {
        "status": "absent",
        "mount_id": mount["mount_id"],
        "filesystem_uuid": filesystem_uuid,
        "filesystem_device": filesystem_device,
        "present": False,
        "regular": False,
        "length": 0,
        "sha256": None,
        "device": None,
        "inode": None,
        "inode_matches_baseline": False,
        "matches_baseline": False,
        "matches_attempted": False,
        "attempted_not_persisted": False,
        "errors": [],
    }
    try:
        payload, info = read_owned_file_info(path, DROP_SENTINEL_BYTES)
        if info.st_dev != filesystem_device:
            raise OwnershipError("cold drop-writes sentinel is not on the guarded ext4 mount")
        cold.update(
            {
                "present": True,
                "regular": True,
                "length": info.st_size,
                "device": info.st_dev,
                "inode": info.st_ino,
            }
        )
        baseline_payload = drop_sentinel_payload(args.token, "baseline")
        attempted_payload = drop_sentinel_payload(args.token, "attempted")
        cold["sha256"] = hashlib.sha256(payload).hexdigest()
        cold["matches_baseline"] = payload == baseline_payload
        cold["matches_attempted"] = payload == attempted_payload
        cold["attempted_not_persisted"] = payload != attempted_payload
        cold["inode_matches_baseline"] = info.st_ino == baseline.get("inode")
        if payload == baseline_payload:
            cold["status"] = "baseline-preserved"
        elif payload == attempted_payload:
            cold["status"] = "attempted-persisted"
        else:
            cold["status"] = "unexpected-payload"
        if cold["inode_matches_baseline"] is not True:
            cold["status"] = "inode-changed"
    except (OSError, OwnershipError) as error:
        if isinstance(error, FileNotFoundError) or getattr(error, "errno", None) == errno.ENOENT:
            cold["status"] = "absent"
        else:
            cold["status"] = "observation-error"
        cold["errors"] = ["{}: {}".format(type(error).__name__, error)]
    sentinel["cold"] = cold
    report["drop_sentinel"] = sentinel
    report["drop_sentinel_after_cold_mount"] = cold
    return cold


def ensure_tools():
    tools = {}
    for name in ("git", "go", "losetup", "dmsetup", "mkfs.ext4", "mount", "umount"):
        path = shutil.which(name)
        if not path:
            raise HarnessError("required executable is missing: " + name)
        tools[name] = path
    return tools


def source_snapshot(source):
    source = pathlib.Path(source)
    reject_data1(source)
    reject_symlink_components(source)
    if source.is_symlink() or not source.is_dir():
        raise HarnessError("source must be a real directory")
    source = source.resolve(strict=True)
    reject_data1(source)
    head = run(["git", "rev-parse", "HEAD"], timeout=10, cwd=source)["stdout"].strip()
    tree = run(["git", "rev-parse", "HEAD^{tree}"], timeout=10, cwd=source)["stdout"].strip()
    status = run(
        ["git", "status", "--short", "--untracked-files=all"], timeout=10, cwd=source
    )["stdout"]
    clean = status == ""
    result = {
        "path": str(source.resolve(strict=True)),
        "head": head,
        "tree": tree,
        "status_short": status,
        "clean": clean,
    }
    if not clean:
        raise HarnessError("source tree is not clean:\n" + status)
    return result


def build_test_binary(tools, source, output, timeout):
    env = clean_test_environment()
    env["CGO_ENABLED"] = "0"
    env["GOWORK"] = "off"
    go_version = run([tools["go"], "version"], timeout=10, cwd=source, env=env)["stdout"].strip()
    run(
        [tools["go"], "test", "-c", "-o", str(output), "./fs/replica"],
        timeout=timeout,
        cwd=source,
        env=env,
    )
    info = os.lstat(output)
    if not stat.S_ISREG(info.st_mode) or info.st_size == 0:
        raise HarnessError("go test -c did not produce a regular test binary")
    return {"path": str(output), "sha256": sha256_file(output), "bytes": info.st_size, "go_version": go_version}


def clean_test_environment():
    env = os.environ.copy()
    for name in list(env):
        if name.startswith("CPFS_AUTHORITY_BLOCK_FAULT_"):
            env.pop(name)
    return env


def event_path(coord, token, event):
    if not TOKEN_RE.fullmatch(token) or not EVENT_RE.fullmatch(event):
        raise ValueError("invalid coordination event identity")
    return pathlib.Path(coord) / "{}.{}".format(token, event)


def publish_event(coord, token, event, value):
    coord = pathlib.Path(coord)
    target = event_path(coord, token, event)
    body = canonical_json(value) + "\n"
    temporary = coord / ".{}.{}.{}.{}.tmp".format(
        token, event, os.getpid(), secrets.token_hex(8)
    )
    try:
        # The test polls these paths. A no-clobber hard link publishes only a
        # fully written and synced body, never an empty or partial event.
        write_new(temporary, body, sync_parent=False)
        os.link(temporary, target)
        sync_directory(coord)
        append_event_chain("runner", event, sha256_bytes(body))
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def event_wait_timeout(args):
    return min(args.timeout, args.event_timeout + EVENT_PUBLISH_GRACE_SECONDS)


def wait_event(coord, token, event, timeout, child=None):
    target = event_path(coord, token, event)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            body = read_owned_file(target)
            payload = json.loads(body)
            append_event_chain("test", event, sha256_bytes(body))
            return payload
        except FileNotFoundError:
            pass
        except (OSError, json.JSONDecodeError) as error:
            raise HarnessError("invalid event {}: {}".format(event, error)) from error
        if child is not None and child["process"].poll() is not None:
            raise HarnessError(
                "test process exited before publishing {}: exit={}".format(
                    event, child["process"].returncode
                )
            )
        time.sleep(0.02)
    raise HarnessError("timed out waiting for test event " + event)


def validate_event(payload, event, token, case, scenario, runner=False):
    expected_format = RUNNER_FORMAT if runner else TEST_FORMAT
    required = {
        "format": expected_format,
        "event": event,
        "token": token,
    }
    if not runner:
        required.update({"case": case, "scenario": scenario})
    if not isinstance(payload, dict):
        raise HarnessError("event {} is not an object".format(event))
    for key, value in required.items():
        if payload.get(key) != value:
            raise HarnessError("event {} identity mismatch at {}".format(event, key))
    if not _observation_errors_are_empty(payload):
        raise HarnessError("event {} contains observation_errors".format(event))
    if "close_errors" in payload and not _close_errors_are_empty(payload):
        raise HarnessError("event {} contains close_errors".format(event))
    return payload


class EventStateMachine:
    """Strict per-run event ordering with exactly one faulted action."""

    def __init__(self, scenario):
        if scenario not in ("fsync-error", "drop-writes-crash-reset"):
            raise ValueError("unsupported scenario")
        self.scenario = scenario
        self.phase = "baseline"
        self.action_count = 0

    def accept(self, actor, event):
        if self.phase == "baseline":
            if (actor, event) != ("test", "baseline-ready"):
                raise HarnessError("baseline-ready must be the first event")
            self.phase = "armed"
            return
        if self.phase == "armed":
            if (actor, event) != ("runner", "armed"):
                raise HarnessError("only the runner may arm after baseline-ready")
            self.phase = "action"
            return
        if self.phase == "action":
            if (actor, event) != ("test", "operation-result"):
                raise HarnessError("the exactly one faulted action result must follow armed")
            self.action_count += 1
            self.phase = "restored" if self.scenario == "fsync-error" else "crashed"
            return
        if self.phase == "restored":
            if (actor, event) == ("runner", "restored"):
                self.phase = "inject-complete"
                return
            if event == "operation-result":
                raise HarnessError("a second faulted action is forbidden")
            raise HarnessError("restored must follow the single action result")
        if self.phase == "inject-complete":
            if (actor, event) != ("test", "inject-complete"):
                raise HarnessError("inject-complete must follow restored")
            self.phase = "cold"
            return
        if self.phase == "crashed":
            if (actor, event) != ("runner", "restored"):
                raise HarnessError("drop-writes requires verified SIGKILL before restore")
            self.phase = "cold"
            return
        if self.phase == "cold":
            if (actor, event) != ("test", "cold-verify-ok"):
                raise HarnessError("only one cold verification event is permitted")
            self.phase = "done"
            return
        raise HarnessError("event after completed run: {} {}".format(actor, event))

    def require_done(self):
        if self.phase != "done" or self.action_count != 1:
            raise HarnessError("event state machine is incomplete: phase={} actions={}".format(
                self.phase, self.action_count
            ))


def validate_event_sequence(sequence, scenario):
    machine = EventStateMachine(scenario)
    for actor, event in sequence:
        machine.accept(actor, event)
    machine.require_done()
    return True


def _lookup_present(lookups, name):
    value = lookups.get(name) if isinstance(lookups, dict) else None
    if not isinstance(value, dict) or value.get("error"):
        return False
    return value.get("present") is True


def _lookup_inode(lookups, name):
    value = lookups.get(name) if isinstance(lookups, dict) else None
    if not isinstance(value, dict) or value.get("present") is not True:
        return None
    return value.get("inode")


def _lookups_have_errors(event):
    lookups = event.get("lookups") if isinstance(event, dict) else None
    if not isinstance(lookups, dict):
        return True
    return any(
        not isinstance(value, dict) or bool(value.get("error"))
        for value in lookups.values()
    )


def _same_baseline_inode(baseline, cold, name, baseline_name=None):
    baseline_name = name if baseline_name is None else baseline_name
    baseline_inode = _lookup_inode(baseline.get("lookups"), baseline_name)
    if baseline_inode is None:
        return False
    return _lookup_inode(cold.get("lookups"), name) == baseline_inode


def _receipt_success(case, operation):
    if not isinstance(operation, dict) or operation.get("action_success") is not True:
        return False
    if case != "snapshot":
        return True
    if operation.get("receipt_valid") is not True:
        return False
    if operation.get("snapshot_inspect_error") or operation.get("snapshot_inspect_eio") is True:
        return False
    return isinstance(operation.get("snapshot_receipt"), dict)


def _cold_consistent(cold):
    return _cold_consistency_ok(cold) and _close_errors_are_empty(cold, required=True)


def _namespace_old_state(baseline, cold):
    baseline_digest = _namespace_digest(baseline.get("namespace_digest"))
    cold_digest = _namespace_digest(cold.get("namespace_digest"))
    if baseline_digest is None or cold_digest is None or baseline_digest != cold_digest:
        return False
    if _lookup_present(baseline.get("lookups"), "before") is not True:
        return False
    if _lookup_present(baseline.get("lookups"), "after") is not False:
        return False
    if _lookup_present(cold.get("lookups"), "before") is not True:
        return False
    if _lookup_present(cold.get("lookups"), "after") is not False:
        return False
    return _same_baseline_inode(baseline, cold, "before")


def _snapshot_old_state(baseline, cold):
    baseline_digest = _namespace_digest(baseline.get("namespace_digest"))
    cold_digest = _namespace_digest(cold.get("namespace_digest"))
    if baseline_digest is None or cold_digest is None or baseline_digest != cold_digest:
        return False
    base_snapshot = _snapshot_identity(baseline.get("snapshot"))
    selected = _snapshot_identity(cold.get("selected_snapshot"))
    if base_snapshot is None or selected is None or base_snapshot != selected:
        return False
    for name in ("snapshot-base-a", "snapshot-base-b", "snapshot-tail"):
        if _lookup_inode(baseline.get("lookups"), name) is None:
            return False
        if not _same_baseline_inode(baseline, cold, name):
            return False
    return True


def _result(
    outcome,
    receipt_success,
    storage_violation=False,
    product_durability=False,
    accepted=True,
    old_state_proven=False,
):
    if outcome == "older_prefix" and product_durability:
        raise AssertionError("older_prefix cannot be product durability success")
    if outcome != "exact" and product_durability:
        raise AssertionError("only exact recovery can be product durability success")
    return {
        "outcome": outcome,
        "accepted_cold_state": accepted,
        "receipt_success": bool(receipt_success),
        "storage_contract_violation": bool(storage_violation),
        "product_durability_success": bool(product_durability),
        "old_state_proven": bool(old_state_proven),
    }


def classify_namespace_cold(scenario, baseline, operation, cold):
    receipt_success = _receipt_success("namespace", operation)
    if cold.get("status") == "refused":
        return _result("refused", receipt_success, accepted=False)
    if not _cold_consistent(cold):
        return _result("partial", receipt_success, accepted=False)
    baseline_digest = _namespace_digest(baseline.get("namespace_digest"))
    cold_digest = _namespace_digest(cold.get("namespace_digest"))
    if baseline_digest is None or cold_digest is None:
        return _result("partial", receipt_success, accepted=False)
    if _lookups_have_errors(baseline) or _lookups_have_errors(cold):
        return _result("partial", receipt_success, accepted=False)
    if _lookup_present(baseline.get("lookups"), "before") is not True:
        return _result("partial", receipt_success, accepted=False)
    if _lookup_present(baseline.get("lookups"), "after") is not False:
        return _result("partial", receipt_success, accepted=False)

    if scenario == "fsync-error":
        if not _namespace_old_state(baseline, cold):
            return _result("partial", receipt_success, accepted=False)
        return _result(
            "older_prefix", receipt_success, accepted=True, old_state_proven=True
        )

    lookups = cold.get("lookups") or {}
    before = _lookup_present(lookups, "before")
    after = _lookup_present(lookups, "after")
    if before == after:
        return _result("partial", receipt_success, accepted=False)
    if before and cold_digest != baseline_digest:
        return _result("partial", receipt_success, accepted=False)
    if after and cold_digest == baseline_digest:
        return _result("partial", receipt_success, accepted=False)
    if before and not _same_baseline_inode(baseline, cold, "before"):
        return _result("partial", receipt_success, accepted=False)
    # A successful rename keeps the baseline inode but changes its link name.
    if after and not _same_baseline_inode(baseline, cold, "after", "before"):
        return _result("partial", receipt_success, accepted=False)
    outcome = "exact" if after else "older_prefix"
    violation = (
        scenario == "drop-writes-crash-reset"
        and receipt_success
        and outcome != "exact"
    )
    product = (
        scenario == "drop-writes-crash-reset"
        and receipt_success
        and outcome == "exact"
    )
    return _result(outcome, receipt_success, violation, product, accepted=True)


def _snapshot_domain_applied(snapshot, domain="namespace"):
    if not isinstance(snapshot, dict):
        return None
    for item in snapshot.get("domains") or []:
        if isinstance(item, dict) and item.get("domain") == domain:
            return item.get("applied")
    return None


def classify_snapshot_cold(scenario, baseline, operation, cold):
    receipt_success = _receipt_success("snapshot", operation)
    if cold.get("status") == "refused":
        # A refusal is safe fail-closed behavior, but it is not proof that the
        # baseline namespace and snapshot are intact after an fsync error.
        return _result("refused", receipt_success, accepted=False)
    if not _cold_consistent(cold):
        return _result("partial", receipt_success, accepted=False)
    baseline_digest = _namespace_digest(baseline.get("namespace_digest"))
    cold_digest = _namespace_digest(cold.get("namespace_digest"))
    if baseline_digest is None or cold_digest is None:
        return _result("partial", receipt_success, accepted=False)
    if _lookups_have_errors(baseline) or _lookups_have_errors(cold):
        return _result("partial", receipt_success, accepted=False)
    baseline = dict(baseline)
    baseline["namespace_digest"] = baseline_digest
    cold = dict(cold)
    cold["namespace_digest"] = cold_digest
    base_snapshot = _snapshot_identity(baseline.get("snapshot"))
    selected = _snapshot_identity(cold.get("selected_snapshot"))
    if base_snapshot is None or selected is None:
        return _result("partial", receipt_success, accepted=False)

    if scenario == "fsync-error":
        if not _snapshot_old_state(baseline, cold):
            return _result("partial", receipt_success, accepted=False)
        return _result(
            "older_prefix", receipt_success, accepted=True, old_state_proven=True
        )

    lookups = cold.get("lookups") or {}
    baseline_a = _lookup_present(lookups, "snapshot-base-a")
    baseline_b = _lookup_present(lookups, "snapshot-base-b")
    tail = _lookup_present(lookups, "snapshot-tail")
    if not baseline_a or not baseline_b:
        return _result("partial", receipt_success, accepted=False)
    for name in ("snapshot-base-a", "snapshot-base-b", "snapshot-tail"):
        if name != "snapshot-tail" or tail:
            if not _same_baseline_inode(baseline, cold, name):
                return _result("partial", receipt_success, accepted=False)
    if not tail:
        return _result("partial", receipt_success, accepted=False)

    base_index = base_snapshot["last_included_index"]
    base_generation = base_snapshot["generation"]
    selected_index = selected["last_included_index"]
    selected_generation = selected["generation"]
    receipt = None
    receipt_matches = False
    if receipt_success:
        receipt = _snapshot_identity(operation.get("snapshot_receipt"))
        if receipt is None:
            return _result("partial", receipt_success, accepted=False)
        receipt_matches = receipt == selected

    if selected_index == base_index:
        if selected != base_snapshot:
            return _result("partial", receipt_success, accepted=False)
        violation = scenario == "drop-writes-crash-reset" and receipt_success and not receipt_matches
        return _result(
            "older_prefix",
            receipt_success,
            storage_violation=violation,
            product_durability=False,
            accepted=True,
        )

    if selected_index < base_index or selected_generation <= base_generation:
        return _result("partial", receipt_success, accepted=False)
    if receipt is not None and selected != receipt:
        return _result("partial", receipt_success, accepted=False)
    if _snapshot_domain_applied(cold.get("selected_snapshot")) != cold.get("namespace_marker"):
        return _result("partial", receipt_success, accepted=False)
    violation = (
        scenario == "drop-writes-crash-reset"
        and receipt_success
        and not receipt_matches
    )
    product = (
        scenario == "drop-writes-crash-reset"
        and receipt_success
        and receipt_matches
    )
    return _result("exact", receipt_success, violation, product, accepted=True)


def _drop_side_effect_bound(case, baseline, operation):
    """Require a successful, unique action effect that the crash test can bind."""
    if not isinstance(operation, dict) or operation.get("action_success") is not True:
        return False
    if _receipt_success(case, operation) is not True:
        return False
    if case == "namespace":
        lookups = operation.get("lookups")
        if not isinstance(lookups, dict) or _lookups_have_errors({"lookups": lookups}):
            return False
        operation_digest = _namespace_digest(operation.get("namespace_digest"))
        baseline_digest = _namespace_digest(baseline.get("namespace_digest"))
        if (
            operation_digest is None
            or baseline_digest is None
            or operation_digest == baseline_digest
        ):
            return False
        if _lookup_inode(lookups, "before") is not None:
            return False
        if _lookup_inode(lookups, "after") is None:
            return False
        if _lookup_inode(lookups, "renamed") is None:
            return False
        baseline_inode = _lookup_inode(baseline.get("lookups"), "before")
        return (
            baseline_inode is not None
            and _lookup_inode(lookups, "after") == baseline_inode
            and _lookup_inode(lookups, "renamed") == baseline_inode
        )
    if case == "snapshot":
        base_snapshot = _snapshot_identity(baseline.get("snapshot"))
        receipt = _snapshot_identity(operation.get("snapshot_receipt"))
        if base_snapshot is None or receipt is None:
            return False
        return (
            receipt["last_included_index"] > base_snapshot["last_included_index"]
            and receipt["generation"] > base_snapshot["generation"]
            and receipt != base_snapshot
        )
    raise ValueError("unsupported drop-writes case")


def _drop_mount_evidence_ok(record, mountpoint, mapper, mapper_real):
    required = {"mount_id", "source", "fstype", "target", "options"}
    if not isinstance(record, dict) or set(record) != required:
        return False
    if not _is_mount_id(record["mount_id"]):
        return False
    if not all(
        _is_nonempty_string(record[name])
        for name in ("source", "fstype", "target", "options")
    ):
        return False
    option_names = set(record["options"].split(","))
    if "rw" not in option_names or "ro" in option_names:
        return False
    return (
        record["fstype"] == "ext4"
        and record["target"] == mountpoint
        and record["source"] in {mapper, mapper_real}
    )


def _drop_dm_evidence_ok(record, expected_mode):
    required = {"name", "uuid", "loop", "mapper", "real", "table", "mode"}
    if not isinstance(record, dict) or set(record) != required:
        return False
    if not all(_is_nonempty_string(record[name]) for name in required):
        return False
    if not DM_NAME_RE.fullmatch(record["name"]) or record["uuid"] != record["name"]:
        return False
    if not LOOP_RE.fullmatch(record["loop"]):
        return False
    if record["mapper"] != str(pathlib.PurePosixPath("/dev/mapper") / record["name"]):
        return False
    if not pathlib.PurePosixPath(record["real"]).is_absolute():
        return False
    fields = record["table"].split()
    if (
        len(fields) < 8
        or fields[0] != "0"
        or fields[2] != "flakey"
        or fields[3] != record["loop"]
    ):
        return False
    try:
        sectors = int(fields[1])
        up = int(fields[5])
        down = int(fields[6])
    except (IndexError, ValueError):
        return False
    if sectors <= 0:
        return False
    if expected_mode == "normal":
        mode_ok = up > 0 and down == 0 and fields[7:] == ["0"]
    elif expected_mode == "drop-writes":
        mode_ok = up == 0 and down > 0 and fields[7:] == ["1", "drop_writes"]
    else:
        return False
    return mode_ok and record["mode"] == expected_mode


def _drop_backing_evidence_ok(record):
    required = {"path", "device", "inode", "uid", "gid", "size", "mode"}
    if not isinstance(record, dict) or set(record) != required:
        return False
    if not _is_nonempty_string(record["path"]):
        return False
    if not pathlib.PurePosixPath(record["path"]).is_absolute():
        return False
    if not all(
        _is_uint(record[name]) for name in ("device", "inode", "uid", "gid")
    ):
        return False
    if not _is_positive_uint(record["inode"]):
        return False
    if not _is_positive_uint(record["size"]):
        return False
    return (
        isinstance(record["mode"], str)
        and re.fullmatch(r"0o[0-7]+", record["mode"]) is not None
    )


def _drop_dm_sectors(record):
    if not isinstance(record, dict) or not isinstance(record.get("table"), str):
        return None
    fields = record["table"].split()
    if len(fields) < 2 or fields[0] != "0":
        return None
    try:
        sectors = int(fields[1])
    except ValueError:
        return None
    return sectors if sectors > 0 else None


def _drop_executable_evidence_ok(record):
    required = {"path", "device", "inode", "uid", "gid", "size", "mode", "sha256"}
    if not isinstance(record, dict) or set(record) != required:
        return False
    if not _drop_backing_evidence_ok(
        {key: record[key] for key in ("path", "device", "inode", "uid", "gid", "size", "mode")}
    ) or not _is_sha256(record["sha256"]):
        return False
    executable = pathlib.PurePosixPath(record["path"])
    if str(executable.parent) not in {"/bin", "/usr/bin", "/sbin", "/usr/sbin"}:
        return False
    if record["uid"] != 0 or (int(record["mode"][2:], 8) & 0o022):
        return False
    return True


def _drop_loop_backing_evidence_ok(record, expected_loop, backing):
    required = {
        "loop",
        "observed_backing",
        "backing_device",
        "backing_inode",
        "losetup",
    }
    if not isinstance(record, dict) or set(record) != required:
        return False
    if (
        record["loop"] != expected_loop
        or not LOOP_RE.fullmatch(record["loop"])
        or not _is_nonempty_string(record["observed_backing"])
        or not pathlib.PurePosixPath(record["observed_backing"]).is_absolute()
        or not _is_uint(record["backing_device"])
        or not _is_positive_uint(record["backing_inode"])
        or not _is_nonempty_string(record["losetup"])
        or record["backing_device"] != backing["device"]
        or record["backing_inode"] != backing["inode"]
    ):
        return False
    losetup = record["losetup"].split()
    return bool(losetup) and losetup[0].rstrip(":") == expected_loop


def _drop_sentinel_evidence_ok(sentinel, unmount, reset):
    if not isinstance(unmount, dict) or not _drop_unmount_evidence_ok(unmount):
        return False
    if not isinstance(reset, dict):
        return False
    required = {"format", "path", "mountpoint", "baseline", "attempted", "cold", "errors"}
    if not isinstance(sentinel, dict) or set(sentinel) != required:
        return False
    if sentinel["format"] != DROP_SENTINEL_PROOF_FORMAT:
        return False
    if not _evidence_errors_are_empty(sentinel["errors"]):
        return False
    if not all(
        _is_nonempty_string(sentinel[name]) for name in ("path", "mountpoint")
    ):
        return False
    sentinel_path = pathlib.PurePosixPath(sentinel["path"])
    mountpoint = pathlib.PurePosixPath(sentinel["mountpoint"])
    if not sentinel_path.is_absolute() or sentinel_path.parent != mountpoint:
        return False
    if not sentinel_path.name.startswith(DROP_SENTINEL_PREFIX) or not TOKEN_RE.fullmatch(
        sentinel_path.name[len(DROP_SENTINEL_PREFIX):]
    ):
        return False
    token = sentinel_path.name[len(DROP_SENTINEL_PREFIX):]
    run_token = unmount["dm_before"]["name"][len("cpfs-authority-blockfault-"):]
    if token != run_token:
        return False
    expected_baseline_sha256 = hashlib.sha256(
        drop_sentinel_payload(token, "baseline")
    ).hexdigest()
    expected_attempted_sha256 = hashlib.sha256(
        drop_sentinel_payload(token, "attempted")
    ).hexdigest()
    if sentinel["mountpoint"] != unmount.get("mountpoint"):
        return False

    baseline = sentinel["baseline"]
    baseline_required = {
        "phase",
        "fault_mode",
        "mount",
        "dm",
        "backing",
        "filesystem_uuid",
        "filesystem_device",
        "length",
        "sha256",
        "device",
        "inode",
        "file_fsync",
        "directory_fsync",
        "readback",
        "errors",
    }
    if not isinstance(baseline, dict) or set(baseline) != baseline_required:
        return False
    if (
        baseline["phase"] != "before-fault"
        or baseline["fault_mode"] != "normal"
        or not _is_filesystem_uuid(baseline["filesystem_uuid"])
        or not _is_uint(baseline["filesystem_device"])
        or baseline["length"] != DROP_SENTINEL_BYTES
        or baseline["sha256"] != expected_baseline_sha256
        or not _is_uint(baseline["device"])
        or not _is_positive_uint(baseline["inode"])
        or baseline["filesystem_device"] != baseline["device"]
        or baseline["file_fsync"] != "success"
        or baseline["directory_fsync"] != "success"
        or baseline["readback"] != "success"
        or not _evidence_errors_are_empty(baseline["errors"])
    ):
        return False
    if not _drop_dm_evidence_ok(baseline["dm"], "normal"):
        return False
    if not _drop_mount_evidence_ok(
        baseline["mount"],
        sentinel["mountpoint"],
        baseline["dm"]["mapper"],
        baseline["dm"]["real"],
    ):
        return False
    if baseline["mount"] != unmount["mount_before"]:
        return False
    if any(
        baseline["dm"][name] != unmount["dm_before"][name]
        for name in ("name", "uuid", "loop", "mapper", "real")
    ):
        return False
    baseline_sectors = _drop_dm_sectors(baseline["dm"])
    if baseline_sectors is None or baseline_sectors != _drop_dm_sectors(
        unmount["dm_before"]
    ):
        return False
    if not _drop_backing_evidence_ok(baseline["backing"]):
        return False
    if (
        baseline["backing"] != reset.get("backing_before")
        or baseline["backing"] != reset.get("backing_after")
        or baseline["filesystem_uuid"] != reset.get("filesystem_uuid")
    ):
        return False

    attempted = sentinel["attempted"]
    attempted_required = {
        "phase",
        "fault_mode_before",
        "fault_mode_after",
        "length",
        "sha256",
        "device",
        "inode",
        "file_fsync",
        "directory_fsync",
        "errors",
    }
    if not isinstance(attempted, dict) or set(attempted) != attempted_required:
        return False
    if (
        attempted["phase"] != "drop-writes-before-action"
        or attempted["fault_mode_before"] != "drop-writes"
        or attempted["fault_mode_after"] != "drop-writes"
        or attempted["length"] != baseline["length"]
        or attempted["sha256"] != expected_attempted_sha256
        or not _is_uint(attempted["device"])
        or not _is_positive_uint(attempted["inode"])
        or attempted["sha256"] == baseline["sha256"]
        or attempted["device"] != baseline["device"]
        or attempted["inode"] != baseline["inode"]
        or attempted["file_fsync"] != "success"
        or attempted["directory_fsync"] != "success"
        or not _evidence_errors_are_empty(attempted["errors"])
    ):
        return False

    cold = sentinel["cold"]
    cold_required = {
        "status",
        "mount_id",
        "filesystem_uuid",
        "filesystem_device",
        "present",
        "regular",
        "length",
        "sha256",
        "device",
        "inode",
        "inode_matches_baseline",
        "matches_baseline",
        "matches_attempted",
        "attempted_not_persisted",
        "errors",
    }
    if not isinstance(cold, dict) or set(cold) != cold_required:
        return False
    if (
        cold["status"] != "baseline-preserved"
        or not _is_mount_id(cold["mount_id"])
        or not _is_filesystem_uuid(cold["filesystem_uuid"])
        or not _is_uint(cold["filesystem_device"])
        or cold["filesystem_uuid"] != baseline["filesystem_uuid"]
        or cold["filesystem_device"] != cold["device"]
        or cold["present"] is not True
        or cold["regular"] is not True
        or cold["length"] != baseline["length"]
        or cold["sha256"] != expected_baseline_sha256
        or not _is_uint(cold["device"])
        or not _is_positive_uint(cold["inode"])
        or cold["inode"] != baseline["inode"]
        or cold["inode_matches_baseline"] is not True
        or cold["matches_baseline"] is not True
        or cold["matches_attempted"] is not False
        or cold["attempted_not_persisted"] is not True
        or not _evidence_errors_are_empty(cold["errors"])
    ):
        return False
    mount_after = reset.get("mount_after")
    return isinstance(mount_after, dict) and cold["mount_id"] == mount_after.get(
        "mount_id"
    )


def _drop_unmount_evidence_ok(unmount):
    required = {
        "format",
        "mountpoint",
        "mapper",
        "mapper_real",
        "plain_umount",
        "mount_before",
        "mount_after_unmount",
        "dm_before",
        "dm_after",
        "errors",
    }
    if not isinstance(unmount, dict) or set(unmount) != required:
        return False
    if unmount["format"] != DROP_UNMOUNT_EVIDENCE_FORMAT:
        return False
    if not all(
        _is_nonempty_string(unmount[name])
        for name in ("mountpoint", "mapper", "mapper_real")
    ):
        return False
    if not (
        pathlib.PurePosixPath(unmount["mountpoint"]).is_absolute()
        and pathlib.PurePosixPath(unmount["mapper"]).is_absolute()
        and pathlib.PurePosixPath(unmount["mapper_real"]).is_absolute()
    ):
        return False
    if not _evidence_errors_are_empty(unmount["errors"]):
        return False

    plain = unmount["plain_umount"]
    plain_required = {"argv", "executable", "exit_code", "timed_out", "errors"}
    if not isinstance(plain, dict) or set(plain) != plain_required:
        return False
    executable = plain["executable"]
    if not _drop_executable_evidence_ok(executable):
        return False
    if pathlib.PurePosixPath(executable["path"]).name != "umount":
        return False
    argv = plain["argv"]
    if (
        not isinstance(argv, list)
        or len(argv) != 2
        or not all(_is_nonempty_string(item) for item in argv)
        or argv[0] != executable["path"]
        or argv[1] != unmount["mountpoint"]
        or not _is_uint(plain["exit_code"])
        or plain["exit_code"] != 0
        or plain["timed_out"] is not False
        or not _evidence_errors_are_empty(plain["errors"])
    ):
        return False
    if not _drop_mount_evidence_ok(
        unmount["mount_before"],
        unmount["mountpoint"],
        unmount["mapper"],
        unmount["mapper_real"],
    ):
        return False
    if unmount["mount_after_unmount"] != []:
        return False
    if not _drop_dm_evidence_ok(unmount["dm_before"], "drop-writes"):
        return False
    if not _drop_dm_evidence_ok(unmount["dm_after"], "drop-writes"):
        return False
    if not (
        unmount["mapper"]
        == unmount["dm_before"]["mapper"]
        == unmount["dm_after"]["mapper"]
        and unmount["mapper_real"]
        == unmount["dm_before"]["real"]
        == unmount["dm_after"]["real"]
    ):
        return False
    mountpoint = pathlib.PurePosixPath(unmount["mountpoint"])
    if (
        mountpoint.name != "mount"
        or mountpoint.parent.name != unmount["dm_before"]["name"]
    ):
        return False
    return all(
        unmount["dm_before"][name] == unmount["dm_after"][name]
        for name in ("name", "uuid", "loop", "mapper", "real", "table", "mode")
    )


def _drop_reset_evidence_ok(reset, unmount):
    if not isinstance(unmount, dict) or not _drop_unmount_evidence_ok(unmount):
        return False
    required = {
        "format",
        "mount_before",
        "mount_after",
        "mounts_before_reset",
        "dm_before_reset",
        "dm_after_reset",
        "backing_before",
        "backing_after",
        "filesystem_uuid",
        "old_loop_backing",
        "old_loop_detached",
        "new_loop_backing",
        "old_loop",
        "new_loop",
        "errors",
    }
    if not isinstance(reset, dict) or set(reset) != required:
        return False
    if reset["format"] != DROP_RESET_EVIDENCE_FORMAT:
        return False
    if not _evidence_errors_are_empty(reset["errors"]):
        return False
    if not _is_filesystem_uuid(reset["filesystem_uuid"]):
        return False
    if reset["mount_before"] != unmount.get("mount_before"):
        return False
    if reset["mounts_before_reset"] != []:
        return False
    if not _drop_dm_evidence_ok(reset["dm_before_reset"], "normal"):
        return False
    if not _drop_dm_evidence_ok(reset["dm_after_reset"], "normal"):
        return False
    if not (
        _is_nonempty_string(reset["old_loop"])
        and _is_nonempty_string(reset["new_loop"])
        and LOOP_RE.fullmatch(reset["old_loop"])
        and LOOP_RE.fullmatch(reset["new_loop"])
        and reset["old_loop"] != reset["new_loop"]
    ):
        return False
    for name in ("name", "uuid", "mapper"):
        if not (
            reset["dm_before_reset"][name]
            == reset["dm_after_reset"][name]
            == unmount["dm_after"][name]
        ):
            return False
    if (
        reset["dm_before_reset"]["loop"] != reset["old_loop"]
        or reset["dm_after_reset"]["loop"] != reset["new_loop"]
        or reset["old_loop"] != unmount["dm_after"]["loop"]
        or reset["dm_before_reset"]["real"] != unmount["dm_after"]["real"]
    ):
        return False
    if not _drop_mount_evidence_ok(
        reset["mount_after"],
        unmount["mountpoint"],
        reset["dm_after_reset"]["mapper"],
        reset["dm_after_reset"]["real"],
    ):
        return False
    if reset["mount_before"]["mount_id"] == reset["mount_after"]["mount_id"]:
        return False
    if not _drop_backing_evidence_ok(reset["backing_before"]):
        return False
    if not _drop_backing_evidence_ok(reset["backing_after"]):
        return False
    if reset["backing_before"] != reset["backing_after"]:
        return False
    backing_path = pathlib.PurePosixPath(reset["backing_before"]["path"])
    if (
        backing_path.name != "backing.img"
        or backing_path.parent.name != unmount["dm_before"]["name"]
    ):
        return False
    sectors = _drop_dm_sectors(reset["dm_before_reset"])
    if (
        sectors is None
        or sectors != _drop_dm_sectors(reset["dm_after_reset"])
        or sectors != _drop_dm_sectors(unmount["dm_before"])
        or sectors != _drop_dm_sectors(unmount["dm_after"])
    ):
        return False
    if not _drop_loop_backing_evidence_ok(
        reset["old_loop_backing"], reset["old_loop"], reset["backing_before"]
    ):
        return False
    if not _drop_loop_backing_evidence_ok(
        reset["new_loop_backing"], reset["new_loop"], reset["backing_after"]
    ):
        return False
    if reset["old_loop_detached"] != {
        "loop": reset["old_loop"],
        "sysfs_backing_file": None,
        "losetup_backing": [],
    }:
        return False
    return True


def _drop_reset_evidence_status(proof):
    required = {"format", "sentinel", "unmount", "reset", "derived", "errors"}
    if not isinstance(proof, dict) or set(proof) != required:
        return None
    if proof["format"] != DROP_RESET_PROOF_FORMAT:
        return None
    if not _evidence_errors_are_empty(proof["errors"]):
        return None
    unmount_ok = _drop_unmount_evidence_ok(proof["unmount"])
    reset_ok = _drop_reset_evidence_ok(proof["reset"], proof["unmount"])
    sentinel_ok = _drop_sentinel_evidence_ok(
        proof["sentinel"], proof["unmount"], proof["reset"]
    )
    unmounted = bool(unmount_ok)
    drained = bool(
        unmounted
        and reset_ok
        and _drop_dm_evidence_ok(
            proof["reset"].get("dm_before_reset"), "normal"
        )
    )
    derived = {
        "unmounted_while_drop_writes_active": unmounted,
        "writeback_drained_before_normal": drained,
        "page_cache_dropped_before_normal": drained,
        "same_backing_dev_inode": bool(reset_ok),
    }
    return derived, bool(sentinel_ok)


def _drop_reset_safety(_fault):
    if DROP_WRITES_SAFE_RESET_IMPLEMENTED is not True:
        return False, DROP_WRITES_SAFE_RESET_BLOCKER
    proof = _fault.get("drop_reset_proof") if isinstance(_fault, dict) else None
    status = _drop_reset_evidence_status(proof)
    if status is None:
        return False, DROP_WRITES_PROOF_INCOMPLETE
    derived, sentinel_ok = status
    recorded = proof.get("derived")
    if (
        not isinstance(recorded, dict)
        or set(recorded) != DROP_RESET_DERIVED_KEYS
        or any(recorded[key] is not derived[key] for key in DROP_RESET_DERIVED_KEYS)
        or sentinel_ok is not True
        or any(derived[key] is not True for key in DROP_RESET_DERIVED_KEYS)
    ):
        return False, DROP_WRITES_PROOF_INCOMPLETE
    return True, ""


def compose_drop_reset_proof(report):
    proof = {
        "format": DROP_RESET_PROOF_FORMAT,
        "sentinel": report.get("drop_sentinel") if isinstance(report, dict) else None,
        "unmount": report.get("drop_reset_unmount") if isinstance(report, dict) else None,
        "reset": report.get("drop_reset_evidence") if isinstance(report, dict) else None,
        "derived": {key: False for key in DROP_RESET_DERIVED_KEYS},
        "errors": [],
    }
    status = _drop_reset_evidence_status(proof)
    if status is not None:
        proof["derived"] = status[0]
    return proof


def require_safe_drop_reset():
    # This is an implementation preflight. The per-run proof cannot exist yet
    # and is evaluated separately by _drop_reset_safety() after the reset while
    # the owned dm target is still under the runner's control.
    if DROP_WRITES_SAFE_RESET_IMPLEMENTED is not True:
        raise HarnessError(DROP_WRITES_SAFE_RESET_BLOCKER)


def evaluate_verdict(scenario, case, baseline, operation, fault, cold, complete=None):
    complete = complete or {}
    observation_errors_empty = all(
        _observation_errors_are_empty(event)
        for event in (baseline, operation, fault, cold, complete)
    )
    if case == "namespace":
        classification = classify_namespace_cold(scenario, baseline, operation, cold)
    elif case == "snapshot":
        classification = classify_snapshot_cold(scenario, baseline, operation, cold)
    else:
        raise ValueError("unsupported case")
    raw_action_success = operation.get("action_success") is True
    receipt_success = _receipt_success(case, operation)
    action_error = not receipt_success
    action_eio = operation.get("action_eio") is True
    cold_accepted = classification["accepted_cold_state"] is True
    cold_close_ok = _close_errors_are_empty(cold, required=True)
    complete_close_ok = _close_errors_are_empty(
        complete, required=scenario == "fsync-error"
    )
    drop_side_effect_bound = False
    drop_reset_safe = False
    drop_reset_blocker = None
    if scenario == "fsync-error":
        table_ok = (
            fault.get("eio_table_before_action") is True
            and fault.get("eio_table_after_action") is True
            and fault.get("raw_probe_eio") is True
        )
        post_fault_closed = fault.get("post_fault_fail_closed") is True
        post_fault_policy_ok = post_fault_closed if case == "namespace" else True
        if case == "snapshot" and not post_fault_closed:
            # A failed snapshot capture is retryable once the device is healthy;
            # a successful retry is not evidence that the failed receipt was
            # durable. It is acceptable only on an explicitly stable, healthy
            # public prefix, with no false success attributed to the faulted
            # action.
            status = complete.get("authority_status") or {}
            raft_status = complete.get("raft_status") or {}
            post_fault_policy_ok = (
                complete.get("post_fault_mutation_error", "") == ""
                and status.get("active") is True
                and status.get("ready") is True
                and status.get("last") == status.get("committed")
                and status.get("applied") == status.get("committed")
                and raft_status.get("ready") is True
                and raft_status.get("commit") == raft_status.get("applied")
            )
        harness_success = (
            table_ok
            and action_error
            and action_eio
            and post_fault_policy_ok
            and cold_accepted
            and cold_close_ok
            and complete_close_ok
            and classification["outcome"] != "partial"
            and classification["old_state_proven"]
        )
        real_eio_scope = table_ok and action_eio
        whole_fault_scope = table_ok
    else:
        crash_ok = fault.get("verified_sigkill") is True
        drop_scope = (
            fault.get("drop_writes_table_before_action") is True
            and fault.get("drop_writes_table_after_action") is True
        )
        drop_side_effect_bound = _drop_side_effect_bound(case, baseline, operation)
        drop_reset_safe, drop_reset_blocker = _drop_reset_safety(fault)
        post_fault_closed = None
        post_fault_policy_ok = None
        harness_success = (
            crash_ok
            and drop_scope
            and raw_action_success
            and receipt_success
            and drop_side_effect_bound
            and cold_close_ok
            and cold_accepted
            and not classification["storage_contract_violation"]
            and classification["outcome"] != "partial"
            and drop_reset_safe
        )
        real_eio_scope = False
        whole_fault_scope = drop_scope
    harness_success = harness_success and observation_errors_empty
    return {
        "case": case,
        "scenario": scenario,
        "action_returned_success": raw_action_success,
        "snapshot_receipt_valid": True if case != "snapshot" else _receipt_success(case, operation),
        "action_returned_error": action_error,
        "action_reported_eio": action_eio,
        "operation_success_receipt": receipt_success,
        "observation_errors_empty": observation_errors_empty,
        "post_fault_fail_closed": post_fault_closed,
        "post_fault_probe_policy_ok": post_fault_policy_ok,
        "real_block_eio_active_for_public_action_window": real_eio_scope,
        "whole_action_window_fault_scope": whole_fault_scope,
        "precise_internal_fsync_window_claimed": False,
        "cold_outcome": classification["outcome"],
        "cold_state_accepted": cold_accepted,
        "old_state_proven": classification["old_state_proven"],
        "storage_contract_violation": classification["storage_contract_violation"],
        "product_durability_success": classification["product_durability_success"],
        "close_errors_empty": cold_close_ok and complete_close_ok,
        "drop_side_effect_bound": drop_side_effect_bound,
        "drop_reset_safe": drop_reset_safe,
        "drop_reset_blocker": drop_reset_blocker,
        "harness_success": harness_success,
    }


def setup_args(args, token=None):
    token = secrets.token_hex(16) if token is None else token
    work_root = pathlib.Path(args.work_root)
    run_root = work_root / ("cpfs-authority-blockfault-" + token)
    if args.output:
        output = pathlib.Path(args.output)
        evidence = output.parent
    else:
        evidence = work_root / ("cpfs-authority-blockfault-evidence-" + token)
        output = evidence / "report.json"
    args.token = token
    args.work_root_path = work_root
    args.run_root = run_root
    args.backing = run_root / "backing.img"
    args.mountpoint = run_root / "mount"
    args.coord = run_root / "coord"
    args.test_root = args.mountpoint / "authority-state"
    args.test_tmp = run_root / "tmp"
    args.evidence = evidence
    args.output_path = output
    args.command_log = evidence / "commands.jsonl"
    args.report_sha = evidence / "report.sha256"
    return args


def validate_layout(args):
    reject_data1(args.work_root_path)
    reject_data1(args.output_path)
    reject_data1(args.run_root)
    work_root = pathlib.Path(args.work_root)
    if not work_root.is_absolute():
        raise HarnessError("--work-root must be absolute")
    if os.path.normpath(os.fspath(work_root)) != os.fspath(ALLOWED_ROOT):
        raise HarnessError("--work-root must be exactly " + str(ALLOWED_ROOT))
    reject_symlink_components(work_root)
    allowed = ALLOWED_ROOT.resolve(strict=False)
    if work_root.resolve(strict=False) != allowed:
        raise HarnessError("--work-root must resolve exactly to " + str(ALLOWED_ROOT))
    if not RUN_NAME_RE.fullmatch(args.run_root.name):
        raise HarnessError("run root is not uniquely named")
    evidence = pathlib.Path(args.evidence)
    output = pathlib.Path(args.output_path)
    if not output.is_absolute():
        raise HarnessError("--output must be absolute")
    resolved_evidence = evidence.resolve(strict=False)
    resolved_run_root = pathlib.Path(args.run_root).resolve(strict=False)
    if evidence == args.run_root or resolved_evidence == resolved_run_root:
        raise HarnessError("evidence must not live inside the removable run root")
    if not path_below(output, work_root) or not path_below(
        output.resolve(strict=False), allowed
    ):
        raise HarnessError("--output must be below --work-root")
    reject_data1(resolved_evidence)
    if path_below(resolved_evidence, resolved_run_root):
        raise HarnessError("evidence must not live inside the removable run root")
    if path_below(output, pathlib.Path(args.source).resolve(strict=False)):
        raise HarnessError("--output must not modify the source tree")
    if args.output:
        reject_symlink_components(evidence)
        if not evidence.is_dir() or evidence.is_symlink():
            raise HarnessError("explicit --output parent must already be a real directory")
    if output.exists():
        raise HarnessError("refusing to overwrite report: " + str(output))
    if pathlib.Path(args.command_log).exists():
        raise HarnessError("evidence destination already contains this runner's log")
    # An existing report.sha256 is deliberately not rejected here:
    # finalize_report must validate it against the newly published report and
    # fail closed on a digest mismatch.
    return args


def layout_plan(args):
    return {
        "token": args.token,
        "source": str(pathlib.Path(args.source).resolve(strict=False)),
        "work_root": str(args.work_root_path),
        "run_root": str(args.run_root),
        "backing": str(args.backing),
        "coord": str(args.coord),
        "mountpoint": str(args.mountpoint),
        "test_root": str(args.test_root),
        "evidence": str(args.evidence),
        "output": str(args.output_path),
        "loop_policy": "one uniquely attached loop device at a time",
        "dm_policy": "one owned dm-flakey target at a time",
        "mount_policy": "one owned ext4 mount in a private mount namespace",
        "process_policy": "one injection test process, then one sequential cold verifier",
    }


def result_scope():
    return {
        "claim": (
            "The whole public Authority/Raft/namespace product action window ran with a "
            "real dm-flakey block write fault active."
        ),
        "not_claimed": [
            "a specific internal directory-fsync or rename-to-directory-sync window",
            "physical power loss, torn writes, controller-cache reordering or a real reboot",
            "a multi-node Raft partition or network fault",
            "durability success when a successful receipt recovered only as an older prefix",
        ],
        "drop_writes_semantics": (
            "A runner-owned ext4-root sentinel is fsynced before the fault, overwritten "
            "under drop_writes, and checked after SIGKILL plus owned loop/dm/ext4 reset "
            "on the same backing file; this is not a machine crash."
        ),
        "drop_reset_proof_format": DROP_RESET_PROOF_FORMAT,
        "drop_sentinel_proof_format": DROP_SENTINEL_PROOF_FORMAT,
        "format_compatibility": dict(REPORT_FORMAT_COMPATIBILITY),
        "drop_reset_proof_compatibility": (
            "report-v1 remains the outer report; the additive nested proof formats are "
            "versioned, and legacy boolean-only drop_reset_proof values are rejected"
        ),
    }


def acquire_singleton_lock(work_root):
    path = pathlib.Path(work_root) / ".cpfs-authority-blockfault.lock"
    flags = os.O_RDWR | os.O_CREAT | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags, 0o600)
    info = os.fstat(fd)
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.geteuid()
        or info.st_gid != os.getegid()
        or info.st_nlink != 1
    ):
        os.close(fd)
        raise OwnershipError("singleton lock is not an owned, singly-linked regular file")
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as error:
        os.close(fd)
        raise HarnessError("another authority block-fault runner holds the singleton lock") from error
    write_new_content(fd, (canonical_json({"pid": os.getpid(), "started_utc": utc_now()}) + "\n").encode())
    return fd


def write_new_content(fd, data):
    os.ftruncate(fd, 0)
    os.lseek(fd, 0, os.SEEK_SET)
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError("short lock write")
        view = view[written:]
    os.fsync(fd)


def preflight_singleton(args):
    errors = []
    exempt_pids = ancestor_pids()
    try:
        for entry in pathlib.Path(args.work_root).iterdir():
            if RUN_NAME_RE.fullmatch(entry.name):
                errors.append("existing owned run root: " + str(entry))
    except OSError as error:
        errors.append("cannot enumerate work root: " + str(error))
    for entry in pathlib.Path("/sys/block").iterdir():
        try:
            name = (entry / "dm" / "name").read_text().strip()
        except OSError:
            continue
        if DM_NAME_RE.fullmatch(name):
            errors.append("existing authority block-fault dm mapping: " + name)
    for record in mount_records():
        if "cpfs-authority-blockfault-" in record["target"]:
            errors.append("existing authority block-fault mount: " + json.dumps(record))
    for process in pathlib.Path("/proc").iterdir():
        if not process.name.isdigit() or int(process.name) == os.getpid():
            continue
        pid = int(process.name)
        joined = related_workload(pid, process_argv(pid), exempt_pids)
        if joined is not None:
            errors.append("active related workload: pid={} argv={}".format(process.name, joined[:512]))
    if errors:
        raise HarnessError("singleton preflight refused execution:\n" + "\n".join(errors))


def setup_resources(args, tools, report, state):
    os.mkdir(args.run_root, 0o700)
    state["run_created"] = True
    state["run_root_identity"] = directory_identity(args.run_root)
    report["run_root_initial"] = state["run_root_identity"]
    os.mkdir(args.coord, 0o700)
    os.mkdir(args.mountpoint, 0o700)
    os.mkdir(args.test_tmp, 0o700)
    state["backing_identity"] = create_backing(args.backing, args.size_bytes)
    state["backing_initial_sha256"] = sha256_file(args.backing)
    loop = run(
        ["losetup", "--find", "--show", "--nooverlap", str(args.backing)], timeout=15
    )["stdout"].strip()
    if not LOOP_RE.fullmatch(loop):
        raise OwnershipError("losetup returned an unexpected device: " + loop)
    args.loop = loop
    state["loop"] = loop
    state["loop_initial"] = verify_loop(loop, args.backing, state["backing_identity"])
    sectors = state["backing_identity"]["size"] // 512
    name = args.run_root.name
    uuid = "cpfs-authority-blockfault-" + args.token
    args.dm = {
        "name": name,
        "uuid": uuid,
        "loop": loop,
        "sectors": sectors,
        "mapper": str(pathlib.Path("/dev/mapper") / name),
    }
    run(
        ["dmsetup", "create", name, "--uuid", uuid, "--table", flakey_table(loop, sectors, "normal")],
        timeout=15,
    )
    state["dm_created"] = True
    dm = dm_owned(name, uuid, loop)
    dm["sectors"] = sectors
    dm["loop"] = loop
    args.dm = dm
    report["dm_initial"] = dm
    report["raw_probe"] = raw_fault_probe(dm, args.token)
    run(
        [
            tools["mkfs.ext4"], "-F", "-q", "-E", "lazy_itable_init=0,lazy_journal_init=0",
            "-m0", dm["real"],
        ],
        timeout=60,
    )
    run(
        [tools["mount"], "-t", "ext4", "-o", "noatime,nodiratime,errors=continue",
         dm["mapper"], str(args.mountpoint)],
        timeout=30,
    )
    report["mount_initial"] = verify_mount(dm["mapper"], args.mountpoint)
    os.mkdir(args.test_root, 0o700)
    state["test_root_identity"] = directory_identity(args.test_root)
    probe = args.mountpoint / (".cpfs-probe-" + args.token)
    write_new(probe, args.token + "\n")
    directory = os.open(args.mountpoint, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    if read_owned_file(probe).decode().strip() != args.token:
        raise HarnessError("normal ext4 probe readback failed")
    report["test_root_initial"] = state["test_root_identity"]
    if args.scenario == "drop-writes-crash-reset":
        write_drop_sentinel_baseline(args, report)


def terminate_and_reap(process, grace=3):
    errors = []
    if process is None:
        return errors
    try:
        process.wait(timeout=0)
        return errors
    except subprocess.TimeoutExpired:
        pass
    for signum in (signal.SIGTERM, signal.SIGKILL):
        try:
            os.killpg(process.pid, signum)
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=grace)
            return errors
        except subprocess.TimeoutExpired:
            continue
    errors.append("test process survived SIGTERM and SIGKILL")
    return errors


def start_test(binary, env, output_path):
    binary = pathlib.Path(binary).resolve(strict=True)
    fd = os.open(
        output_path,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC | os.O_NOFOLLOW,
        0o600,
    )
    try:
        process = subprocess.Popen(
            [
                str(binary),
                "-test.run=^TestAuthorityBlockFaultInjection$",
                "-test.v",
                "-test.count=1",
            ],
            stdin=subprocess.DEVNULL,
            stdout=fd,
            stderr=subprocess.STDOUT,
            env=env,
            start_new_session=True,
        )
    finally:
        os.close(fd)
    deadline = time.monotonic() + 5
    info = None
    argv = None
    while time.monotonic() < deadline:
        info = process_info(process.pid)
        argv = process_argv(process.pid)
        if info is not None and info.get("pgid") == process.pid and argv:
            try:
                if pathlib.Path(argv[0]).resolve(strict=True) == binary:
                    return {
                        "process": process,
                        "pid": process.pid,
                        "start_ticks": info["start_ticks"],
                        "argv": argv,
                        "log": str(output_path),
                    }
            except OSError:
                pass
        if process.poll() is not None:
            break
        time.sleep(0.01)
    errors = terminate_and_reap(process)
    raise HarnessError(
        "test process did not expose its owned executable and group identity: "
        + repr({"pid": process.pid, "info": info, "argv": argv, "cleanup": errors})
    )


def test_environment(args, phase, timeout):
    env = clean_test_environment()
    env.update(
        {
            "CPFS_AUTHORITY_BLOCK_FAULT_MOUNT": str(args.mountpoint),
            "CPFS_AUTHORITY_BLOCK_FAULT_ROOT": str(args.test_root),
            "CPFS_AUTHORITY_BLOCK_FAULT_COORD": str(args.coord),
            "CPFS_AUTHORITY_BLOCK_FAULT_TOKEN": args.token,
            "CPFS_AUTHORITY_BLOCK_FAULT_MAPPER": str(args.dm["mapper"]),
            "CPFS_AUTHORITY_BLOCK_FAULT_CASE": args.case,
            "CPFS_AUTHORITY_BLOCK_FAULT_SCENARIO": args.scenario,
            "CPFS_AUTHORITY_BLOCK_FAULT_PHASE": phase,
            "CPFS_AUTHORITY_BLOCK_FAULT_TIMEOUT": "{}s".format(timeout),
            "TMPDIR": str(args.test_tmp),
        }
    )
    return env


def child_exit(child, timeout):
    try:
        code = child["process"].wait(timeout=timeout)
    except subprocess.TimeoutExpired as error:
        raise HarnessError("test process exceeded its event deadline") from error
    if code != 0:
        raise HarnessError("test process returned {}".format(code))
    return code


def child_sigkill(child, timeout):
    current = process_info(child["pid"])
    if current is None or current["start_ticks"] != child["start_ticks"] or current["pgid"] != child["pid"]:
        raise OwnershipError("refusing SIGKILL because PID/starttime/PGID changed")
    os.killpg(child["pid"], signal.SIGKILL)
    try:
        code = child["process"].wait(timeout=timeout)
    except subprocess.TimeoutExpired as error:
        raise HarnessError("owned process survived SIGKILL") from error
    if code != -signal.SIGKILL:
        raise HarnessError("owned process returned {}, expected SIGKILL".format(code))
    if not process_gone(child["pid"], child["start_ticks"]):
        raise HarnessError("owned process identity remains visible after SIGKILL")
    return {
        "pid": child["pid"],
        "start_ticks": child["start_ticks"],
        "pgid": child["pid"],
        "returncode": code,
        "verified_before_signal": True,
    }


def switch_fault(args, mode):
    return switch_dm(args.dm["name"], args.dm["uuid"], args.dm["loop"], mode)


def simple_armed(token):
    return {"format": RUNNER_FORMAT, "event": "armed", "token": token}


def simple_restored(token):
    return {"format": RUNNER_FORMAT, "event": "restored", "token": token}


def observe_initial_baseline(payload, args, event_machine):
    validate_event(payload, "baseline-ready", args.token, args.case, args.scenario)
    event_machine.accept("test", "baseline-ready")
    status = payload.get("authority_status") or {}
    raft_status = payload.get("raft_status") or {}
    if status.get("last") != status.get("committed") or status.get("applied") != status.get("committed"):
        raise HarnessError("baseline Authority prefix was not stable")
    if raft_status.get("commit") != raft_status.get("applied"):
        raise HarnessError("baseline Raft commit/applied differ")
    return payload


def run_inject_fsync(args, binary, report, state):
    child = start_test(binary, test_environment(args, "inject", args.event_timeout), args.evidence / "inject.log")
    state["child"] = child
    machine = EventStateMachine(args.scenario)
    baseline = observe_initial_baseline(
        wait_event(args.coord, args.token, "baseline-ready", event_wait_timeout(args), child),
        args,
        machine,
    )
    report["baseline"] = baseline
    report["fault_table"] = switch_fault(args, "error-writes")
    machine.accept("runner", "armed")
    publish_event(args.coord, args.token, "armed", simple_armed(args.token))
    operation = wait_event(args.coord, args.token, "operation-result", event_wait_timeout(args), child)
    validate_event(operation, "operation-result", args.token, args.case, args.scenario)
    machine.accept("test", "operation-result")
    report["operation"] = operation
    after_action = dm_owned(args.dm["name"], args.dm["uuid"], args.dm["loop"])
    if after_action["mode"] != "error-writes":
        raise OwnershipError("dm error_writes was not active for the entire action window")
    report["fault_table_after_action"] = after_action
    report["fault_observed"] = {
        "eio_table_before_action": report["fault_table"]["mode"] == "error-writes",
        "eio_table_after_action": after_action["mode"] == "error-writes",
        "raw_probe_eio": report.get("raw_probe", {}).get("error_write_fsync_errno") == errno.EIO,
    }
    report["fault_table"] = switch_fault(args, "normal")
    machine.accept("runner", "restored")
    publish_event(args.coord, args.token, "restored", simple_restored(args.token))
    complete = wait_event(args.coord, args.token, "inject-complete", event_wait_timeout(args), child)
    validate_event(complete, "inject-complete", args.token, args.case, args.scenario)
    if not _close_errors_are_empty(complete, required=True):
        raise HarnessError("inject-complete omitted or reported close errors")
    machine.accept("test", "inject-complete")
    report["inject_complete"] = complete
    report["inject_exit_code"] = child_exit(child, event_wait_timeout(args))
    state["child"] = None
    report["inject_output"] = read_owned_file(args.evidence / "inject.log", limit=1 << 20).decode(errors="replace")
    report["fault_observed"]["post_fault_fail_closed"] = complete.get("fail_closed") is True
    return machine, baseline, operation, complete, {"verified_sigkill": False, **report["fault_observed"]}


def run_inject_drop(args, tools, binary, report, state):
    require_safe_drop_reset()
    child = start_test(binary, test_environment(args, "inject", args.event_timeout), args.evidence / "inject.log")
    state["child"] = child
    machine = EventStateMachine(args.scenario)
    baseline = observe_initial_baseline(
        wait_event(args.coord, args.token, "baseline-ready", event_wait_timeout(args), child),
        args,
        machine,
    )
    report["baseline"] = baseline
    report["fault_table"] = switch_fault(args, "drop-writes")
    overwrite_drop_sentinel_after_fault(args, report)
    machine.accept("runner", "armed")
    publish_event(args.coord, args.token, "armed", simple_armed(args.token))
    operation = wait_event(args.coord, args.token, "operation-result", event_wait_timeout(args), child)
    validate_event(operation, "operation-result", args.token, args.case, args.scenario)
    machine.accept("test", "operation-result")
    report["operation"] = operation
    after_action = dm_owned(args.dm["name"], args.dm["uuid"], args.dm["loop"])
    if after_action["mode"] != "drop-writes":
        raise OwnershipError("dm drop_writes was not active for the entire action window")
    report["fault_table_after_action"] = after_action
    report["crash"] = child_sigkill(child, event_wait_timeout(args))
    state["child"] = None
    drop_window = {
        "drop_writes_table_before_action": report["fault_table"]["mode"] == "drop-writes",
        "drop_writes_table_after_action": after_action["mode"] == "drop-writes",
    }
    drop_reset_unmount = unmount_while_drop_active(args, tools, report, state)
    report["fault_table"] = switch_fault(args, "normal")
    machine.accept("runner", "restored")
    report["inject_output"] = read_owned_file(args.evidence / "inject.log", limit=1 << 20).decode(errors="replace")
    return machine, baseline, operation, None, {
        "verified_sigkill": True,
        **drop_window,
        "drop_reset_unmount": drop_reset_unmount,
    }


def unmount_while_drop_active(args, tools, report, state):
    """Drain the owned ext4 superblock before restoring normal writes."""
    mount_before = verify_mount(args.dm["mapper"], args.mountpoint)
    dm_before = dm_owned(args.dm["name"], args.dm["uuid"], args.dm["loop"])
    if dm_before["mode"] != "drop-writes":
        raise OwnershipError("refusing drop-writes unmount outside the fault window")
    umount_path = pathlib.Path(tools["umount"]).resolve(strict=True)
    umount_identity = executable_identity(umount_path)
    plain_umount = run([umount_path, str(args.mountpoint)], timeout=30)
    mount_after_unmount = mount_records(args.mountpoint)
    if mount_after_unmount:
        raise HarnessError("owned drop-writes mount remains after unmount")
    dm_after = dm_owned(args.dm["name"], args.dm["uuid"], args.dm["loop"])
    if dm_after["mode"] != "drop-writes":
        raise OwnershipError("drop-writes was removed before writeback drain completed")
    state["mount_unmounted_while_drop"] = True
    evidence = {
        "format": DROP_UNMOUNT_EVIDENCE_FORMAT,
        "mountpoint": str(args.mountpoint),
        "mapper": args.dm["mapper"],
        "mapper_real": args.dm["real"],
        "plain_umount": {
            "argv": plain_umount["argv"],
            "executable": umount_identity,
            "exit_code": plain_umount["exit_code"],
            "timed_out": plain_umount["timed_out"],
            "errors": [],
        },
        "mount_before": compact_mount_evidence(mount_before),
        "mount_after_unmount": mount_after_unmount,
        "dm_before": compact_dm_evidence(dm_before),
        "dm_after": compact_dm_evidence(dm_after),
        "errors": [],
    }
    report["drop_reset_unmount"] = evidence
    return evidence


def attach_loop_for_reset(tools, backing, backing_identity, avoid_loop):
    candidates = []
    for entry in pathlib.Path("/sys/block").iterdir():
        match = re.fullmatch(r"loop([0-9]+)", entry.name)
        if match is not None and "/dev/" + entry.name != avoid_loop:
            candidates.append((int(match.group(1)), "/dev/" + entry.name))
    attempts = []
    for _, loop in sorted(candidates, reverse=True):
        if not pathlib.Path(loop).exists():
            continue
        attempt = run(["losetup", "--nooverlap", loop, str(backing)], timeout=15, check=False)
        attempts.append({
            "loop": loop,
            "exit_code": attempt["exit_code"],
            "stderr": attempt["stderr"][:512],
        })
        if attempt["exit_code"] != 0:
            continue
        try:
            identity = verify_loop(loop, backing, backing_identity)
        except BaseException:
            run(["losetup", "--detach", loop], timeout=15, check=False)
            raise
        return loop, identity, attempts
    raise HarnessError("no different loop accepted the owned backing: " + json.dumps(attempts))


def reset_owned_block_stack(args, tools, report, state):
    already_unmounted = state.get("mount_unmounted_while_drop") is True
    unmount_evidence = report.get("drop_reset_unmount")
    if already_unmounted:
        if mount_records(args.mountpoint):
            raise HarnessError("owned mount reappeared before cold reset")
        if not isinstance(unmount_evidence, dict) or not isinstance(
            unmount_evidence.get("mount_before"), dict
        ):
            raise HarnessError("drop-writes unmount evidence is missing before reset")
        mount_before = unmount_evidence["mount_before"]
    else:
        mount_before = verify_mount(args.dm["mapper"], args.mountpoint)
        run([tools["umount"], str(args.mountpoint)], timeout=20)
        if mount_records(args.mountpoint):
            raise HarnessError("owned mount remains before cold reset")
    mounts_before_reset = mount_records(args.mountpoint)
    if mounts_before_reset:
        raise HarnessError("owned mount remains immediately before cold reset")
    dm = dm_owned(args.dm["name"], args.dm["uuid"], args.loop)
    if dm["mode"] != "normal":
        raise OwnershipError("refusing cold reset while dm is not normal")
    dm_before_reset = compact_dm_evidence(dm)
    backing_before = verify_backing_identity(args.backing, state["backing_identity"])
    filesystem_uuid = ext4_filesystem_uuid(args.backing)
    old_loop = args.loop
    name, uuid, sectors = dm["name"], dm["uuid"], int(dm["table"].split()[1])
    run(["dmsetup", "remove", name], timeout=15)
    if dm_sysfs_optional(name) is not None:
        raise HarnessError("owned dm remains during cold reset")
    state["dm_created"] = False
    old_loop_backing = verify_loop(old_loop, args.backing, state["backing_identity"])
    run(["losetup", "--detach", old_loop], timeout=15)
    old_loop_detached = verify_loop_detached(old_loop, args.backing)
    state["loop"] = None
    new_loop, loop_identity, attempts = attach_loop_for_reset(
        tools, args.backing, state["backing_identity"], old_loop
    )
    args.loop = new_loop
    state["loop"] = new_loop
    mapper = str(pathlib.Path("/dev/mapper") / name)
    args.dm = {"name": name, "uuid": uuid, "loop": new_loop, "sectors": sectors, "mapper": mapper}
    run(
        ["dmsetup", "create", name, "--uuid", uuid, "--table", flakey_table(new_loop, sectors, "normal")],
        timeout=15,
    )
    state["dm_created"] = True
    dm = dm_owned(name, uuid, new_loop)
    dm["sectors"] = sectors
    dm["loop"] = new_loop
    args.dm = dm
    run(
        [tools["mount"], "-t", "ext4", "-o", "noatime,nodiratime,errors=continue",
         dm["mapper"], str(args.mountpoint)],
        timeout=30,
    )
    mount_after = verify_mount(dm["mapper"], args.mountpoint)
    dm_after_reset = compact_dm_evidence(dm)
    backing_after = verify_backing_identity(args.backing, state["backing_identity"])
    if ext4_filesystem_uuid(args.backing) != filesystem_uuid:
        raise OwnershipError("ext4 filesystem UUID changed during cold reset")
    evidence = {
        "format": DROP_RESET_EVIDENCE_FORMAT,
        "mount_before": compact_mount_evidence(mount_before),
        "mount_after": compact_mount_evidence(mount_after),
        "mounts_before_reset": mounts_before_reset,
        "dm_before_reset": dm_before_reset,
        "dm_after_reset": dm_after_reset,
        "backing_before": backing_before,
        "backing_after": backing_after,
        "filesystem_uuid": filesystem_uuid,
        "old_loop_backing": old_loop_backing,
        "old_loop_detached": old_loop_detached,
        "new_loop_backing": loop_identity,
        "old_loop": old_loop,
        "new_loop": new_loop,
        "errors": [],
    }
    report["drop_reset_evidence"] = evidence
    report["cold_block_stack_reset"] = {
        "mount_before": mount_before,
        "old_loop": old_loop,
        "new_loop": loop_identity,
        "loop_attempts": attempts,
        "dm": dm,
        "mount_after": mount_after,
        "unmounted_before_reset": already_unmounted,
        "mkfs_repeated": False,
        "same_backing_dev_inode": backing_after,
    }
    return evidence


def run_cold(args, binary, report, state, machine):
    child = start_test(binary, test_environment(args, "verify-cold", args.event_timeout), args.evidence / "cold.log")
    state["child"] = child
    cold = wait_event(args.coord, args.token, "cold-verify-ok", event_wait_timeout(args), child)
    validate_event(cold, "cold-verify-ok", args.token, args.case, args.scenario)
    if not _close_errors_are_empty(cold, required=True):
        raise HarnessError("cold verification omitted or reported close errors")
    machine.accept("test", "cold-verify-ok")
    report["cold"] = cold
    report["cold_exit_code"] = child_exit(child, event_wait_timeout(args))
    state["child"] = None
    report["cold_output"] = read_owned_file(args.evidence / "cold.log", limit=1 << 20).decode(errors="replace")


def safe_rmtree_owned(root, token, expected_identity):
    root = pathlib.Path(root)
    if not RUN_NAME_RE.fullmatch(root.name) or not root.name.endswith(token):
        raise OwnershipError("refusing recursive cleanup of unexpected root: " + str(root))
    if expected_identity is None:
        raise OwnershipError("refusing recursive cleanup without recorded identity")
    current = directory_identity(root)
    for key in ("device", "inode", "uid", "gid"):
        if current[key] != expected_identity[key]:
            raise OwnershipError("owned root identity changed: " + key)
    resolved = root.resolve(strict=True)
    if resolved.parent != ALLOWED_ROOT.resolve(strict=True):
        raise OwnershipError("owned root escaped allowed parent")
    for record in mount_records():
        if path_below(record["target"], resolved):
            raise OwnershipError("refusing cleanup while owned mount remains")
    shutil.rmtree(resolved)


def cleanup(args, state, report):
    errors = []
    report["cleanup_attempts"] = []
    child = state.get("child")
    child_errors = stop_owned_process(child)
    errors.extend(child_errors)
    child_clear = not child_errors
    report["cleanup_attempts"].append({"stop_owned_process": list(errors)})

    backing_identity = state.get("backing_identity")
    run_created = state.get("run_created", False) and args.run_root.exists()
    dm_name = args.run_root.name if run_created else None
    dm_uuid = "cpfs-authority-blockfault-" + args.token
    dm_present = False
    dm_state_known = True
    dm_record = None
    loop_lookup_error = None
    loop_paths = []
    if backing_identity is not None:
        try:
            loop_paths = loops_for_backing(args.backing)
            if len(loop_paths) > 1:
                raise OwnershipError("owned backing is attached more than once")
        except BaseException as error:
            loop_lookup_error = error
            errors.append("inspect loop: {}: {}".format(type(error).__name__, error))
    loop_path = loop_paths[0] if len(loop_paths) == 1 else None
    if dm_name is not None:
        try:
            dm_present = dm_sysfs_optional(dm_name) is not None
        except BaseException as error:
            dm_state_known = False
            errors.append("inspect dm: {}: {}".format(type(error).__name__, error))
    if dm_present:
        try:
            if loop_path is None:
                raise OwnershipError("cannot verify dm without a unique owned loop")
            dm_record = dm_owned(dm_name, dm_uuid, loop_path)
            if dm_record["mode"] != "normal":
                switch_dm(dm_name, dm_uuid, loop_path, "normal")
                dm_record = dm_owned(dm_name, dm_uuid, loop_path)
        except BaseException as error:
            errors.append("restore dm: {}: {}".format(type(error).__name__, error))
    report["cleanup_attempts"].append({"restore_dm": list(errors)})

    mount_clear = False
    try:
        mount_clear = not mount_records(args.mountpoint)
    except BaseException as error:
        errors.append("inspect mount: {}: {}".format(type(error).__name__, error))
    if not mount_clear:
        try:
            mapper = dm_record["mapper"] if dm_record is not None else (args.dm or {}).get("mapper")
            if mapper is None:
                raise OwnershipError("cannot identify remaining mount source")
            verify_mount(mapper, args.mountpoint)
            run(["umount", str(args.mountpoint)], timeout=20)
            if mount_records(args.mountpoint):
                raise HarnessError("owned mount remains after umount")
            mount_clear = True
        except BaseException as error:
            mount_clear = False
            errors.append("unmount owned target: {}: {}".format(type(error).__name__, error))
    report["cleanup_attempts"].append({"unmount": list(errors)})

    dm_removed = dm_state_known and not dm_present
    if dm_present:
        try:
            if mount_records(args.mountpoint):
                raise OwnershipError("refusing dm removal while mount remains")
            if loop_path is None:
                raise OwnershipError("refusing dm removal without unique loop")
            dm_owned(dm_name, dm_uuid, loop_path)
            run(["dmsetup", "remove", dm_name], timeout=15)
            if dm_sysfs_optional(dm_name) is not None:
                raise HarnessError("owned dm remains after removal")
            dm_removed = True
        except BaseException as error:
            errors.append("remove dm: {}: {}".format(type(error).__name__, error))
    report["cleanup_attempts"].append({"remove_dm": list(errors)})

    loop_detached = backing_identity is None
    if backing_identity is not None:
        if loop_lookup_error is not None:
            loop_detached = False
        else:
            try:
                current_loops = loops_for_backing(args.backing)
                if len(current_loops) > 1:
                    raise OwnershipError("owned backing has multiple loops")
                if current_loops:
                    if not dm_removed:
                        raise OwnershipError("refusing loop detach while dm remains")
                    current_loop = current_loops[0]
                    verify_loop(current_loop, args.backing, backing_identity)
                    run(["losetup", "--detach", current_loop], timeout=15)
                    verify_loop_detached(current_loop, args.backing)
                loop_detached = True
            except BaseException as error:
                loop_detached = False
                errors.append("detach loop: {}: {}".format(type(error).__name__, error))
    report["cleanup_attempts"].append({"detach_loop": list(errors)})

    backing_removed = not args.backing.exists()
    if loop_detached and backing_identity is not None and args.backing.exists():
        try:
            verify_backing_identity(args.backing, backing_identity)
            args.backing.unlink()
            backing_removed = True
        except BaseException as error:
            errors.append("remove backing: {}: {}".format(type(error).__name__, error))
    elif args.backing.exists() and backing_identity is None:
        errors.append("refusing backing removal without creation identity")
    report["cleanup_attempts"].append({"remove_backing": list(errors)})

    if run_created:
        if child_clear and dm_removed and mount_clear and loop_detached and backing_removed:
            try:
                safe_rmtree_owned(
                    args.run_root, args.token, state.get("run_root_identity")
                )
            except BaseException as error:
                errors.append("remove run root: {}: {}".format(type(error).__name__, error))
        else:
            errors.append("preserved run root because resource cleanup is incomplete")
    report["cleanup_attempts"].append({"remove_run_root": list(errors)})
    report["cleanup_errors"] = errors
    report["cleanup_safe"] = not errors
    report["cleanup_verified"] = {
        "process_gone": child_clear,
        "mount_absent": mount_clear,
        "dm_absent": dm_removed,
        "loop_absent": loop_detached,
        "backing_absent": backing_removed,
        "run_root_absent": not args.run_root.exists(),
        "no_pending_devices": not errors,
    }
    return errors


def finalize_report(args, report, state, started, execution_error=None):
    try:
        errors = cleanup(args, state, report)
    except BaseException as error:
        errors = ["cleanup crashed: {}: {}".format(type(error).__name__, error)]
        report["cleanup_errors"] = errors
        report["cleanup_safe"] = False
        report["cleanup_verified"] = {"no_pending_devices": False}
    report["finished_utc"] = utc_now()
    report["elapsed_seconds"] = round(time.monotonic() - started, 6)
    report["commands"] = {
        "count": len(COMMANDS),
        "chain_head_sha256": COMMAND_CHAIN_HEAD,
        "path": str(args.command_log),
        "sha256": sha256_file(args.command_log) if args.command_log.exists() else None,
    }
    report["events"] = list(EVENTS)
    report["event_chain"] = {
        "count": EVENT_CHAIN_COUNT,
        "head_sha256": EVENT_CHAIN_HEAD,
    }
    report["cleanup_errors"] = errors
    report["cleanup_safe"] = not errors
    if execution_error is not None and (
        not report["errors"] or report["errors"][-1] != execution_error
    ):
        report["errors"].append(execution_error)
    report["success"] = (
        not report["errors"]
        and report.get("verdict", {}).get("harness_success") is True
        and report["cleanup_safe"]
    )
    write_json_new(args.output_path, report)
    report_digest = sha256_file(args.output_path)
    publish_or_verify_report_sidecar(args.report_sha, report_digest)
    return report_digest


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=("namespace", "snapshot"), default="namespace")
    parser.add_argument(
        "--scenario",
        choices=("fsync-error", "drop-writes-crash-reset"),
        default="fsync-error",
    )
    parser.add_argument("--execute", action="store_true", help="create owned devices and run the test")
    parser.add_argument(
        "--source",
        default=str(pathlib.Path(__file__).resolve().parent.parent),
        help="clean CompactFS source tree",
    )
    parser.add_argument("--work-root", default=str(ALLOWED_ROOT))
    parser.add_argument("--output", help="explicit report.json path; default is a unique no-replace evidence directory")
    parser.add_argument("--size-bytes", type=int, default=256 << 20)
    parser.add_argument("--timeout", type=int, default=600, help="overall execute timeout in seconds")
    parser.add_argument("--event-timeout", type=int, default=120, help="event/action timeout in seconds")
    parser.add_argument("--build-timeout", type=int, default=300, help="go test -c timeout in seconds")
    args = parser.parse_args(argv)
    if args.size_bytes < 64 << 20 or args.size_bytes % 512:
        parser.error("--size-bytes must be a 512-byte multiple of at least 64 MiB")
    if args.timeout < 30 or args.event_timeout < 10 or args.build_timeout < 30:
        parser.error("timeouts are too small")
    if args.event_timeout > MAX_GO_EVENT_TIMEOUT:
        parser.error(
            "--event-timeout must not exceed the Go fixture's {}s maximum".format(
                MAX_GO_EVENT_TIMEOUT
            )
        )
    if args.timeout < args.event_timeout + EVENT_PUBLISH_GRACE_SECONDS:
        parser.error("--timeout must leave an event-publication grace after --event-timeout")
    return args


def alarm_handler(_signum, _frame):
    raise HarnessError("overall authority block-fault execute timeout")


def main(argv=None):
    global COMMAND_LOG_PATH
    args = parse_args(argv)
    setup_args(args)
    try:
        validate_layout(args)
    except BaseException as error:
        print("verify-authority-block-fsync: " + type(error).__name__ + ": " + str(error), file=sys.stderr)
        return 2
    if not args.execute:
        print(json.dumps({
            "mode": "dry-run",
            "execute": False,
            "case": args.case,
            "scenario": args.scenario,
            "layout": layout_plan(args),
            "scope": result_scope(),
            "guards": {
                "requires_execute": True,
                "requires_root": True,
                "requires_private_mount_namespace": True,
                "requires_clean_source": True,
                "refuses_data1": True,
                "one_process_and_device_stack": True,
            },
        }, indent=2, sort_keys=True))
        return 0
    if os.geteuid() != 0:
        print("verify-authority-block-fsync: --execute requires root", file=sys.stderr)
        return 2
    started = time.monotonic()
    report = {
        "format": REPORT_FORMAT,
        "format_compatibility": dict(REPORT_FORMAT_COMPATIBILITY),
        "mode": "real_block_fault",
        "case": args.case,
        "scenario": args.scenario,
        "success": False,
        "scope": result_scope(),
        "started_utc": utc_now(),
        "arguments": {
            key: str(value) if isinstance(value, pathlib.Path) else value
            for key, value in vars(args).items()
        },
        "errors": [],
        "events": [],
        "cleanup_safe": False,
        "cleanup_errors": [],
    }
    state = {
        "run_created": False,
        "run_root_identity": None,
        "backing_identity": None,
        "dm_created": False,
        "loop": None,
        "child": None,
    }
    lock_fd = None
    execution_error = None
    publish_failed = False
    report_digest = None
    old_handler = signal.signal(signal.SIGALRM, alarm_handler)
    signal.alarm(args.timeout)
    try:
        work_root = validate_work_root(args.work_root)
        report["work_root"] = str(work_root)
        if args.output:
            reject_symlink_components(args.evidence)
            if not args.evidence.is_dir() or args.evidence.is_symlink():
                raise OwnershipError("explicit --output parent is not a real directory")
        else:
            os.mkdir(args.evidence, 0o700)
        reject_symlink_components(args.evidence)
        report["evidence"] = directory_identity(args.evidence)
        COMMAND_LOG_PATH = str(args.command_log)
        write_new(args.command_log, b"")
        if args.scenario == "drop-writes-crash-reset":
            require_safe_drop_reset()
        source = source_snapshot(args.source)
        report["source"] = source
        lock_fd = acquire_singleton_lock(work_root)
        preflight_singleton(args)
        report["namespace"] = unshare_private_mount_namespace()
        tools = ensure_tools()
        report["tools"] = tools
        report["environment"] = {
            "kernel": os.uname().release,
            "boot_id": pathlib.Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
            "uid": os.geteuid(),
            "gid": os.getegid(),
        }
        binary = args.evidence / "authority-block-fault.test"
        report["binary"] = build_test_binary(tools, args.source, binary, args.build_timeout)
        source_after_build = source_snapshot(args.source)
        if source_after_build["head"] != source["head"] or source_after_build["tree"] != source["tree"]:
            raise HarnessError("source HEAD/tree changed during build")
        report["source_after_build"] = source_after_build
        setup_resources(args, tools, report, state)
        if args.scenario == "fsync-error":
            machine, baseline, operation, complete, fault = run_inject_fsync(args, binary, report, state)
        else:
            machine, baseline, operation, complete, fault = run_inject_drop(args, tools, binary, report, state)
        reset_owned_block_stack(args, tools, report, state)
        run_cold(args, binary, report, state, machine)
        if args.scenario == "drop-writes-crash-reset":
            observe_drop_sentinel_after_cold(args, report)
            proof = compose_drop_reset_proof(report)
            fault["drop_reset_proof"] = proof
            report["drop_reset_proof"] = proof
            safe, reason = _drop_reset_safety(fault)
            if not safe:
                raise HarnessError(reason)
        machine.require_done()
        cold = report["cold"]
        verdict = evaluate_verdict(
            args.scenario,
            args.case,
            baseline,
            operation,
            fault,
            cold,
            complete,
        )
        report["verdict"] = verdict
        report["success"] = verdict["harness_success"]
    except BaseException as error:
        execution_error = "{}: {}".format(type(error).__name__, error)
        report["errors"].append(execution_error)
        report["traceback"] = traceback.format_exc()[-16000:]
        for log_name in ("inject.log", "cold.log"):
            path = args.evidence / log_name
            if path.exists():
                report[log_name.replace(".", "_") + "_on_error"] = read_owned_file(
                    path, limit=1 << 20
                ).decode(errors="replace")
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, old_handler)
        report["finished_utc"] = utc_now()
        report["elapsed_seconds"] = round(time.monotonic() - started, 6)
        if COMMAND_LOG_PATH is not None and not args.command_log.exists():
            try:
                write_new(args.command_log, b"")
            except BaseException:
                pass
        try:
            report_digest = finalize_report(args, report, state, started, execution_error)
        except BaseException as error:
            print("verify-authority-block-fsync: failed to publish report: {}: {}".format(
                type(error).__name__, error
            ), file=sys.stderr)
            publish_failed = True
        if lock_fd is not None:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            finally:
                os.close(lock_fd)
    if publish_failed:
        return 2
    print(json.dumps({
        "success": report["success"],
        "case": args.case,
        "scenario": args.scenario,
        "cold_outcome": report.get("verdict", {}).get("cold_outcome"),
        "product_durability_success": report.get("verdict", {}).get("product_durability_success", False),
        "storage_contract_violation": report.get("verdict", {}).get("storage_contract_violation", False),
        "cleanup_safe": report["cleanup_safe"],
        "report": str(args.output_path),
        "report_sha256": report_digest,
        "report_sha256_file": str(args.report_sha),
        "errors": report["errors"],
        "cleanup_errors": report["cleanup_errors"],
    }, indent=2, sort_keys=True))
    return 0 if report["success"] else 1


def run_cli(argv=None):
    """Run main without converting a successful SystemExit into a failure."""
    try:
        return main(argv)
    except KeyboardInterrupt:
        raise
    except Exception as error:
        print("verify-authority-block-fsync: {}: {}".format(type(error).__name__, error), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(run_cli())
