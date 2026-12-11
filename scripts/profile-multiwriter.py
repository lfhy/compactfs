#!/usr/bin/env python3
"""Collect bounded Go runtime profiles from an owned multiwriter benchmark.

This is a diagnostic wrapper, not a benchmark. It starts the existing
multi-writer benchmark with its loopback pprof listeners enabled and waits for
the benchmark's real locator lines. Heap, allocation, goroutine, mutex and block
profiles default to readiness. An explicit mixed-only runtime trigger can defer
them until a validated stage-finish marker. CPU capture defaults to readiness
and can instead wait for a structured stage-start marker. For the FUSE and mixed
profiles, ``--mount-pprof-listen`` adds a separate collector that starts only
after the benchmark reports the real post-mount listener. Sampling perturbs
latency; these artifacts are not performance qualification and do not change
the benchmark's success decision.
"""

import argparse
import datetime
import gzip
import hashlib
import ipaddress
import io
import json
import os
from pathlib import Path
import platform
import queue
import re
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
from urllib.parse import urlsplit


ROOT = Path(__file__).resolve().parent.parent
DEFAULT_BENCH_ROOT = "/srv/compactfs-xfs/disk4"
DEFAULT_BENCHMARK = ROOT / "scripts" / "benchmark-multiwriter.py"


def _git_common_root():
    """Return the main checkout for linked-worktree source-tree protection."""
    try:
        common = subprocess.check_output(
            ["git", "rev-parse", "--git-common-dir"],
            cwd=ROOT,
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        return ROOT.resolve()
    path = Path(common)
    if not path.is_absolute():
        path = ROOT / path
    path = path.resolve(strict=False)
    return path.parent if path.name == ".git" else path


MAIN_REPO = _git_common_root()
LOOPBACK_HOSTS = ("127.0.0.1", "::1")
PROFILE_NAMES = ("cpu", "heap", "allocs", "goroutine", "mutex", "block")
DATA_STAGE_ACTIONS = {"seed_data", "write", "write_batch", "random_write", "append", "chunk_write", "sync", "mixed_write"}
KNOWN_EVIDENCE_NAMES = (
    "benchmark.stdout.log",
    "benchmark.stderr.log",
    "benchmark-report.json",
    "benchmark-summary.json",
    "benchmark-summary.json.artifacts.json",
    "manifest.json",
    "README.txt",
    "profiles",
)
LISTENER_RE = re.compile(
    r"^pprof diagnostic listeners:\s+meta=([0-9]+(?:,[0-9]+)*)\s+data=([0-9]+(?:,[0-9]+)*)\s*$"
)
MOUNT_LISTENER_PREFIX = "mount pprof listener: "
MOUNT_LISTENER_RE = re.compile(r"^mount pprof listener:\s+(\S+)\s*$")
READY_RE = re.compile(r"^cluster ready:.*\bleader=meta-([0-9]+)\s*$")
STAGE_START_PREFIX = "stage started: "
STAGE_FINISH_PREFIX = "stage finished: "
STAGE_KEY_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
STAGE_ACTION_RE = re.compile(r"[a-z][a-z0-9_]{0,63}")
STAGE_UTC_RE = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.[0-9]{1,9})?Z"
)
REPORT_RE = re.compile(r"^report:\s+(.+?)\s*$")
SUMMARY_RE = re.compile(r"^summary:\s+(.+?)\s*$")
ARTIFACTS_RE = re.compile(
    r"^artifacts:\s+(.+?)\s+report_sha256=([0-9a-f]{64})\s+summary_sha256=([0-9a-f]{64})\s*$"
)


class WrapperError(Exception):
    pass


class CaptureCancelled(Exception):
    pass


def utc_now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(
        timespec="milliseconds"
    ).replace("+00:00", "Z")


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def artifact_record(path):
    path = Path(path)
    if not path.is_file():
        return {"path": str(path), "exists": False, "bytes": None, "sha256": None}
    return {
        "path": str(path),
        "exists": True,
        "bytes": path.stat().st_size,
        "sha256": sha256_file(path),
    }


def write_json_atomic(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(value, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def _inside(path, root):
    try:
        path.relative_to(root)
        return True
    except ValueError:
        return False


def assert_evidence_path_allowed(path):
    resolved = Path(path).expanduser().resolve(strict=False)
    for root in (ROOT, MAIN_REPO):
        root = root.resolve(strict=False)
        if resolved == root or _inside(resolved, root):
            raise WrapperError(f"evidence directory may not be the source tree or inside it: {resolved}")
    return resolved


def clear_known_evidence(path):
    """Remove only filenames this wrapper owns; retain unrelated user files."""
    path = Path(path)
    for name in KNOWN_EVIDENCE_NAMES:
        target = path / name
        try:
            info = target.lstat()
        except FileNotFoundError:
            continue
        if target.is_symlink() or not target.is_dir():
            target.unlink()
            continue
        if name == "profiles":
            shutil.rmtree(target)
        else:
            raise WrapperError(f"refusing to replace unexpected directory in evidence path: {target}")


def prepare_evidence_directory(evidence_dir, evidence_root, overwrite):
    """Return an owned evidence directory, minted or explicitly replaced."""
    if evidence_dir:
        target = assert_evidence_path_allowed(Path(evidence_dir))
    else:
        root = Path(evidence_root).expanduser().resolve(strict=False)
        if not root.is_dir():
            raise WrapperError(f"evidence root is not a directory: {root}")
        assert_evidence_path_allowed(root)
        # mkdtemp is the no-replace publisher for the default location.
        target = Path(tempfile.mkdtemp(prefix="compactfs-pprof-", dir=root))
        os.chmod(target, 0o700)
        return target

    if not target.exists():
        target.mkdir(parents=True, mode=0o700)
        os.chmod(target, 0o700)
        return target
    if target.is_symlink() or not target.is_dir():
        raise WrapperError(f"evidence destination is not a directory: {target}")
    if not overwrite:
        raise WrapperError(f"evidence directory already exists (pass --overwrite): {target}")
    clear_known_evidence(target)
    os.chmod(target, 0o700)
    return target


def validate_loopback_url(url):
    parsed = urlsplit(url)
    if parsed.scheme != "http":
        raise WrapperError(f"pprof URL must use http: {url}")
    if parsed.username is not None or parsed.password is not None:
        raise WrapperError(f"pprof URL must not contain userinfo: {url}")
    host = parsed.hostname
    if host not in LOOPBACK_HOSTS:
        raise WrapperError(f"pprof URL host must be literal 127.0.0.1 or ::1: {url}")
    try:
        port = parsed.port
    except ValueError as exc:
        raise WrapperError(f"pprof URL has an invalid port: {url}") from exc
    if port is None or port < 1 or port > 65535:
        raise WrapperError(f"pprof URL requires a numeric port: {url}")
    path = parsed.path
    if not path.startswith("/debug/pprof/"):
        raise WrapperError(f"pprof URL path is not a diagnostic profile endpoint: {url}")
    if parsed.fragment:
        raise WrapperError(f"pprof URL must not contain a fragment: {url}")
    return parsed


def loopback_url(host, port, path, query=""):
    if host not in LOOPBACK_HOSTS:
        raise WrapperError(f"refusing non-literal-loopback pprof host: {host}")
    if not isinstance(port, int) or port < 1 or port > 65535:
        raise WrapperError(f"invalid pprof port: {port!r}")
    formatted = f"[{host}]" if ":" in host else host
    url = f"http://{formatted}:{port}{path}"
    if query:
        url += "?" + query
    validate_loopback_url(url)
    return url


def _parse_ports(text, kind):
    ports = [int(item) for item in text.split(",")]
    if not ports:
        raise WrapperError(f"{kind} pprof listener list is empty")
    if any(port < 1 or port > 65535 for port in ports):
        raise WrapperError(f"{kind} pprof listener port is out of range")
    if len(set(ports)) != len(ports):
        raise WrapperError(f"{kind} pprof listener ports are duplicated")
    return ports


def parse_pprof_listener_line(line):
    match = LISTENER_RE.fullmatch(line.rstrip("\r\n"))
    if not match:
        raise WrapperError("malformed pprof diagnostic listeners line")
    meta = _parse_ports(match.group(1), "meta")
    data = _parse_ports(match.group(2), "data")
    if set(meta) & set(data):
        raise WrapperError("Meta and Data pprof listener ports overlap")
    return {"meta": meta, "data": data}


def parse_mount_pprof_listen(raw):
    """Parse the narrow loopback address accepted by the mount listener."""
    value = str(raw).strip()
    if value.startswith("["):
        closing = value.find("]")
        if closing < 0 or value[closing + 1:closing + 2] != ":":
            raise WrapperError("mount pprof listener must be a literal IP:port")
        host = value[1:closing]
        port_text = value[closing + 2:]
    else:
        host, separator, port_text = value.rpartition(":")
        if not separator:
            raise WrapperError("mount pprof listener must be a literal IP:port")
    try:
        address = ipaddress.ip_address(host)
        port = int(port_text)
    except ValueError as exc:
        raise WrapperError(
            "mount pprof listener must be a literal 127.0.0.1 or [::1] IP:port"
        ) from exc
    normalized_host = str(address)
    if not address.is_loopback or normalized_host not in LOOPBACK_HOSTS:
        raise WrapperError("mount pprof listener only accepts 127.0.0.1 or [::1]")
    if port < 1 or port > 65535:
        raise WrapperError("mount pprof listener port must be 1..65535")
    formatted = (
        f"[{normalized_host}]:{port}"
        if address.version == 6 else f"{normalized_host}:{port}"
    )
    return {"host": normalized_host, "port": port, "address": formatted}


def parse_mount_pprof_listener_line(line):
    match = MOUNT_LISTENER_RE.fullmatch(line.rstrip("\r\n"))
    if not match:
        raise WrapperError("malformed mount pprof listener line")
    return parse_mount_pprof_listen(match.group(1))


def parse_cluster_ready_line(line):
    match = READY_RE.fullmatch(line.rstrip("\r\n"))
    if not match:
        raise WrapperError("malformed cluster ready line")
    leader = int(match.group(1))
    if leader < 1:
        raise WrapperError(f"invalid leader index: {leader}")
    return {"leader_index": leader - 1, "leader": f"meta-{leader}"}


def parse_stage_start_line(line):
    """Parse the benchmark-owned, bounded stage-start event.

    The wrapper treats stderr as untrusted evidence. Only a small typed event
    can trigger a request; paths, URLs and free-form text are never promoted
    into a pprof URL.
    """
    text = line.rstrip("\r\n")
    if not text.startswith(STAGE_START_PREFIX):
        raise WrapperError("malformed stage-start marker prefix")
    payload = text[len(STAGE_START_PREFIX):]
    try:
        event = json.loads(payload)
    except ValueError as exc:
        raise WrapperError("stage-start marker is not valid JSON") from exc
    if not isinstance(event, dict) or event.get("event") != "stage-start":
        raise WrapperError("stage-start marker has an unexpected event field")
    expected = {"event", "key", "action", "data_io", "started_utc"}
    if set(event) != expected:
        raise WrapperError("stage-start marker has an unexpected field set")
    key = event.get("key")
    action = event.get("action")
    started_utc = event.get("started_utc")
    data_io = event.get("data_io")
    if not isinstance(key, str) or not STAGE_KEY_RE.fullmatch(key):
        raise WrapperError("stage-start marker has an invalid key")
    if not isinstance(action, str) or not STAGE_ACTION_RE.fullmatch(action):
        raise WrapperError("stage-start marker has an invalid action")
    if not isinstance(started_utc, str) or not STAGE_UTC_RE.fullmatch(started_utc):
        raise WrapperError("stage-start marker has an invalid timestamp")
    if not isinstance(data_io, bool):
        raise WrapperError("stage-start marker has a non-boolean data_io field")
    classified_data_io = action in DATA_STAGE_ACTIONS
    if data_io != classified_data_io:
        raise WrapperError("stage-start marker data_io disagrees with its action")
    return {
        "event": "stage-start",
        "key": key,
        "action": action,
        "data_io": data_io,
        "started_utc": started_utc,
    }


def parse_stage_finish_line(line):
    """Parse the bounded workload-finish marker used for deferred profiles."""
    text = line.rstrip("\r\n")
    if not text.startswith(STAGE_FINISH_PREFIX):
        raise WrapperError("malformed stage-finish marker prefix")
    try:
        event = json.loads(text[len(STAGE_FINISH_PREFIX):])
    except ValueError as exc:
        raise WrapperError("stage-finish marker is not valid JSON") from exc
    if not isinstance(event, dict) or event.get("event") != "stage-finish":
        raise WrapperError("stage-finish marker has an unexpected event field")
    expected = {"event", "key", "action", "data_io", "started_utc", "finished_utc"}
    if set(event) != expected:
        raise WrapperError("stage-finish marker has an unexpected field set")
    key = event.get("key")
    action = event.get("action")
    started_utc = event.get("started_utc")
    finished_utc = event.get("finished_utc")
    data_io = event.get("data_io")
    if not isinstance(key, str) or not STAGE_KEY_RE.fullmatch(key):
        raise WrapperError("stage-finish marker has an invalid key")
    if not isinstance(action, str) or not STAGE_ACTION_RE.fullmatch(action):
        raise WrapperError("stage-finish marker has an invalid action")
    if not isinstance(started_utc, str) or not STAGE_UTC_RE.fullmatch(started_utc):
        raise WrapperError("stage-finish marker has an invalid start timestamp")
    if not isinstance(finished_utc, str) or not STAGE_UTC_RE.fullmatch(finished_utc):
        raise WrapperError("stage-finish marker has an invalid finish timestamp")
    if not isinstance(data_io, bool):
        raise WrapperError("stage-finish marker has a non-boolean data_io field")
    if data_io != (action in DATA_STAGE_ACTIONS):
        raise WrapperError("stage-finish marker data_io disagrees with its action")
    try:
        started = datetime.datetime.fromisoformat(started_utc.replace("Z", "+00:00"))
        finished = datetime.datetime.fromisoformat(finished_utc.replace("Z", "+00:00"))
    except ValueError as exc:
        raise WrapperError("stage-finish marker has an unparseable timestamp") from exc
    if finished < started:
        raise WrapperError("stage-finish marker finishes before it starts")
    return {
        "event": "stage-finish",
        "key": key,
        "action": action,
        "data_io": data_io,
        "started_utc": started_utc,
        "finished_utc": finished_utc,
    }


def select_targets(meta_ports, data_ports, leader_index, mode, host="127.0.0.1"):
    if not meta_ports or not data_ports:
        raise WrapperError("pprof capture requires at least one Meta and one Data listener")
    if leader_index < 0 or leader_index >= len(meta_ports):
        raise WrapperError(f"leader index {leader_index + 1} has no matching Meta pprof listener")
    if mode == "leader":
        meta_indexes = [leader_index]
        data_indexes = [0]
    elif mode == "first":
        meta_indexes = [0]
        data_indexes = [0]
    elif mode == "all":
        meta_indexes = list(range(len(meta_ports)))
        data_indexes = list(range(len(data_ports)))
    else:
        raise WrapperError(f"unknown target mode: {mode}")
    targets = [
        {"role": "meta", "index": index, "name": f"meta-{index + 1}",
         "host": host, "port": meta_ports[index]}
        for index in meta_indexes
    ]
    targets.extend(
        {"role": "data", "index": index, "name": f"data-{index + 1}",
         "host": host, "port": data_ports[index]}
        for index in data_indexes
    )
    return targets


def profile_specs(cpu_seconds):
    return [
        {"name": "cpu", "path": "/debug/pprof/profile",
         "query": f"seconds={cpu_seconds}", "bounded_seconds": cpu_seconds},
        {"name": "heap", "path": "/debug/pprof/heap", "query": "", "bounded_seconds": None},
        {"name": "allocs", "path": "/debug/pprof/allocs", "query": "", "bounded_seconds": None},
        {"name": "goroutine", "path": "/debug/pprof/goroutine", "query": "", "bounded_seconds": None},
        {"name": "mutex", "path": "/debug/pprof/mutex", "query": "", "bounded_seconds": None},
        {"name": "block", "path": "/debug/pprof/block", "query": "", "bounded_seconds": None},
    ]


def _read_varint(body, offset):
    value = 0
    shift = 0
    for _ in range(10):
        if offset >= len(body):
            raise ValueError("truncated varint")
        byte = body[offset]
        offset += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, offset
        shift += 7
    raise ValueError("varint is too long")


def _profile_body(data):
    if data.startswith(b"\x1f\x8b"):
        with gzip.GzipFile(fileobj=io.BytesIO(data)) as handle:
            chunks = []
            total = 0
            limit = 1 << 30
            while True:
                chunk = handle.read(min(1 << 20, limit + 1 - total))
                if not chunk:
                    break
                chunks.append(chunk)
                total += len(chunk)
                if total > limit:
                    raise ValueError("decompressed pprof profile exceeds 1 GiB")
            return b"".join(chunks)
    return data


def summarize_pprof(data):
    """Validate a pprof protobuf and return counts without inventing samples."""
    if not data:
        raise ValueError("empty profile body")
    body = _profile_body(data)
    if not body:
        raise ValueError("empty pprof protobuf")
    offset = 0
    counts = {"sample_type_count": 0, "sample_count": 0, "mapping_count": 0,
              "location_count": 0, "function_count": 0, "string_count": 0}
    time_nanos = None
    duration_nanos = None
    while offset < len(body):
        key, offset = _read_varint(body, offset)
        field = key >> 3
        wire = key & 7
        if wire == 0:
            value, offset = _read_varint(body, offset)
            if field == 9:
                time_nanos = value
            elif field == 10:
                duration_nanos = value
        elif wire == 1:
            if offset + 8 > len(body):
                raise ValueError("truncated fixed64 profile field")
            offset += 8
        elif wire == 2:
            length, offset = _read_varint(body, offset)
            if length > len(body) - offset:
                raise ValueError("truncated length-delimited profile field")
            offset += length
            if field == 1:
                counts["sample_type_count"] += 1
            elif field == 2:
                counts["sample_count"] += 1
            elif field == 3:
                counts["mapping_count"] += 1
            elif field == 4:
                counts["location_count"] += 1
            elif field == 5:
                counts["function_count"] += 1
            elif field == 6:
                counts["string_count"] += 1
        elif wire == 5:
            if offset + 4 > len(body):
                raise ValueError("truncated fixed32 profile field")
            offset += 4
        else:
            raise ValueError(f"unsupported protobuf wire type {wire}")
    if counts["sample_type_count"] == 0:
        raise ValueError("pprof profile has no sample types")
    counts["wire_bytes"] = len(body)
    counts["compressed_bytes"] = len(data)
    counts["time_nanos"] = time_nanos
    counts["duration_nanos"] = duration_nanos
    return counts


def _write_all(descriptor, data):
    view = memoryview(data)
    while view:
        written = os.write(descriptor, view)
        if written <= 0:
            raise OSError("short write")
        view = view[written:]


def _wait_readable(sock, cancel_event, deadline):
    while True:
        if cancel_event.is_set():
            raise CaptureCancelled("canceled while waiting for pprof response")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise WrapperError("pprof HTTP request exceeded its deadline")
        readable, _, _ = select.select([sock], [], [], min(0.1, remaining))
        if readable:
            return


def _read_http_headers(sock, cancel_event, deadline):
    data = b""
    while b"\r\n\r\n" not in data:
        _wait_readable(sock, cancel_event, deadline)
        chunk = sock.recv(4096)
        if not chunk:
            raise WrapperError("pprof server closed before completing HTTP headers")
        data += chunk
        if len(data) > 64 << 10:
            raise WrapperError("pprof HTTP response headers exceed 64 KiB")
    raw_headers, body = data.split(b"\r\n\r\n", 1)
    try:
        lines = raw_headers.decode("iso-8859-1").split("\r\n")
        version, status, reason = lines[0].split(" ", 2)
        status = int(status)
    except (ValueError, IndexError) as exc:
        raise WrapperError("malformed pprof HTTP status line") from exc
    if not version.startswith("HTTP/"):
        raise WrapperError(f"unexpected pprof HTTP version: {version!r}")
    headers = {}
    for line in lines[1:]:
        if not line:
            continue
        if ":" not in line:
            raise WrapperError("malformed pprof HTTP header")
        key, value = line.split(":", 1)
        headers[key.strip().lower()] = value.strip()
    return status, reason, headers, body


class ProfileCollector:
    """Capture real pprof HTTP bodies with bounded threads and cancellation."""

    def __init__(self, evidence_dir, targets, cpu_seconds, http_timeout=30.0,
                 max_profile_bytes=512 << 20, names=PROFILE_NAMES,
                 defer_cpu=False, defer_runtime=False, create_profiles_dir=True):
        self.evidence_dir = Path(evidence_dir)
        self.targets = list(targets)
        self.cpu_seconds = int(cpu_seconds)
        self.http_timeout = float(http_timeout)
        self.max_profile_bytes = int(max_profile_bytes)
        self.names = tuple(names)
        self.defer_cpu = bool(defer_cpu)
        self.defer_runtime = bool(defer_runtime)
        self.create_profiles_dir = bool(create_profiles_dir)
        self.cancel_event = threading.Event()
        self.benchmark_exit_event = threading.Event()
        self.cpu_release_event = threading.Event()
        self.runtime_release_event = threading.Event()
        if not self.defer_cpu:
            self.cpu_release_event.set()
        if not self.defer_runtime:
            self.runtime_release_event.set()
        self.lock = threading.Lock()
        self.connections = []
        self.threads = []
        self.items = []
        self.cpu_trigger_event = None
        self.cpu_triggered_utc = None
        self.runtime_trigger_event = None
        self.runtime_triggered_utc = None
        self.started = False
        self._prepare_items()

    def _prepare_items(self):
        for spec in profile_specs(self.cpu_seconds):
            if spec["name"] not in self.names:
                continue
            for target in self.targets:
                url = loopback_url(target["host"], target["port"], spec["path"], spec["query"])
                relative = f"profiles/{target['name']}-{spec['name']}.pprof"
                self.items.append({
                    "name": spec["name"],
                    "target": target["name"],
                    "role": target["role"],
                    "index": target["index"] + 1,
                    "url": url,
                    "path": str(self.evidence_dir / relative),
                    "relative_path": relative,
                    "part_relative_path": relative + ".part",
                    "http_status": None,
                    "http_reason": None,
                    "content_type": None,
                    "content_length": None,
                    "bytes": 0,
                    "sha256": None,
                    "started_utc": None,
                    "finished_utc": None,
                    "duration_seconds": None,
                    "published": False,
                    "sample_type_count": None,
                    "sample_count": None,
                    "sample_count_zero": None,
                    "profile_time_nanos": None,
                    "profile_duration_nanos": None,
                    "complete": False,
                    "canceled": False,
                    "error": "not started",
                })

    def start(self):
        if self.started:
            raise WrapperError("profile collector already started")
        self.started = True
        profiles = self.evidence_dir / "profiles"
        if self.create_profiles_dir:
            profiles.mkdir(parents=True, exist_ok=False, mode=0o700)
        elif profiles.is_symlink() or not profiles.is_dir():
            raise WrapperError(
                f"shared profile directory is not an owned directory: {profiles}"
            )
        for item in self.items:
            thread = threading.Thread(
                target=self._capture,
                args=(item,),
                name=f"pprof-{item['target']}-{item['name']}",
                daemon=True,
            )
            self.threads.append(thread)
            thread.start()
        return self

    def trigger_cpu(self, stage_event=None):
        """Release deferred CPU requests after a validated Data-stage marker."""
        if not self.defer_cpu:
            return False
        with self.lock:
            if self.cpu_triggered_utc is not None:
                return False
            self.cpu_trigger_event = dict(stage_event) if stage_event is not None else None
            self.cpu_triggered_utc = utc_now()
        self.cpu_release_event.set()
        return True

    def trigger_runtime(self, stage_event=None):
        """Release non-CPU profiles after a validated workload-finish marker."""
        if not self.defer_runtime:
            return False
        with self.lock:
            if self.runtime_triggered_utc is not None:
                return False
            self.runtime_trigger_event = dict(stage_event) if stage_event is not None else None
            self.runtime_triggered_utc = utc_now()
        self.runtime_release_event.set()
        return True

    def benchmark_exited(self):
        """Stop waiting for unobserved triggers without aborting active requests."""
        self.benchmark_exit_event.set()

    def cancel(self):
        self.cancel_event.set()
        self.cpu_release_event.set()
        self.runtime_release_event.set()
        with self.lock:
            connections = list(self.connections)
        for connection in connections:
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                connection.close()
            except OSError:
                pass

    def join(self, timeout=15.0):
        deadline = time.monotonic() + max(0.0, float(timeout))
        for thread in self.threads:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            thread.join(remaining)
        for thread, item in zip(self.threads, self.items):
            if thread.is_alive():
                item["complete"] = False
                item["error"] = item["error"] or "capture thread did not stop before manifest publication"
        return self.items

    def _capture(self, item):
        started_clock = None
        part_path = self.evidence_dir / item["part_relative_path"]
        final_path = Path(item["path"])
        descriptor = None
        connection = None
        digest = hashlib.sha256()
        total = 0
        try:
            if item["name"] == "cpu" and self.defer_cpu:
                item["error"] = "not started: awaiting first Data write stage"
                while not self.cpu_release_event.wait(0.1):
                    if self.cancel_event.is_set():
                        break
                    if self.benchmark_exit_event.is_set():
                        raise CaptureCancelled("benchmark exited before first Data write stage")
                if self.cancel_event.is_set():
                    raise CaptureCancelled("canceled before first Data write stage")
                if not self.cpu_release_event.is_set():
                    raise WrapperError("CPU trigger was not released")
            elif item["name"] != "cpu" and self.defer_runtime:
                item["error"] = "not started: awaiting mixed write stage finish"
                while not self.runtime_release_event.wait(0.1):
                    if self.cancel_event.is_set():
                        break
                    if self.benchmark_exit_event.is_set():
                        raise CaptureCancelled("benchmark exited before mixed write stage finish")
                if self.cancel_event.is_set():
                    raise CaptureCancelled("canceled before mixed write stage finish")
                if not self.runtime_release_event.is_set():
                    raise WrapperError("runtime capture trigger was not released")
            started_clock = time.monotonic()
            item["started_utc"] = utc_now()
            flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_CLOEXEC", 0)
            descriptor = os.open(part_path, flags, 0o600)
            parsed = validate_loopback_url(item["url"])
            timeout = self.http_timeout
            if item["name"] == "cpu":
                timeout = max(timeout, self.cpu_seconds + 15.0)
            deadline = time.monotonic() + timeout
            connection = socket.create_connection(
                (parsed.hostname, parsed.port), timeout=min(timeout, 30.0)
            )
            with self.lock:
                self.connections.append(connection)
            if self.cancel_event.is_set():
                raise CaptureCancelled("canceled before HTTP request")
            request_path = parsed.path
            if parsed.query:
                request_path += "?" + parsed.query
            host_header = f"[{parsed.hostname}]:{parsed.port}" if ":" in parsed.hostname else f"{parsed.hostname}:{parsed.port}"
            # Raw HTTP/1.0 avoids proxy handling and lets select/cancel interrupt
            # an unfinished CPU profile without leaving a curl helper behind.
            request = (
                f"GET {request_path} HTTP/1.0\r\n"
                f"Host: {host_header}\r\n"
                "Accept-Encoding: identity\r\n"
                "Connection: close\r\n"
                "User-Agent: compactfs-profile-multiwriter/2\r\n"
                "\r\n"
            ).encode("ascii")
            connection.sendall(request)
            status, reason, headers, pending = _read_http_headers(
                connection, self.cancel_event, deadline
            )
            item["http_status"] = status
            item["http_reason"] = reason
            item["content_type"] = headers.get("content-type")
            transfer_encoding = headers.get("transfer-encoding")
            if transfer_encoding and transfer_encoding.lower() != "identity":
                raise WrapperError(f"unsupported pprof Transfer-Encoding: {transfer_encoding}")
            content_length_text = headers.get("content-length")
            remaining = None
            if content_length_text is not None:
                try:
                    remaining = int(content_length_text)
                except ValueError as exc:
                    raise WrapperError(f"invalid pprof Content-Length: {content_length_text!r}") from exc
                if remaining < 0:
                    raise WrapperError(f"invalid pprof Content-Length: {content_length_text!r}")
            item["content_length"] = remaining
            status_error = None
            if status != 200:
                status_error = f"HTTP {status} {reason or ''}".strip()
            while True:
                if self.cancel_event.is_set():
                    raise CaptureCancelled("canceled while downloading profile")
                if time.monotonic() > deadline:
                    raise WrapperError(f"profile download exceeded {timeout:g}s request deadline")
                if pending:
                    chunk = pending
                    pending = b""
                else:
                    if remaining is not None and total >= remaining:
                        break
                    _wait_readable(connection, self.cancel_event, deadline)
                    amount = min(1 < 20, self.max_profile_bytes + 1 - total)
                    if remaining is not None:
                        amount = min(amount, remaining - total)
                    if amount <= 0:
                        break
                    chunk = connection.recv(amount)
                    if not chunk:
                        if remaining is not None and total < remaining:
                            raise WrapperError(
                                f"pprof body ended after {total} of {remaining} Content-Length bytes"
                            )
                        break
                if remaining is not None and total + len(chunk) > remaining:
                    raise WrapperError("pprof body exceeds Content-Length")
                total += len(chunk)
                if total > self.max_profile_bytes:
                    raise WrapperError(f"profile exceeds --max-profile-bytes={self.max_profile_bytes}")
                digest.update(chunk)
                _write_all(descriptor, chunk)
            os.fsync(descriptor)
            os.close(descriptor)
            descriptor = None
            item["bytes"] = total
            item["sha256"] = digest.hexdigest()
            if status_error:
                raise WrapperError(status_error)
            if total == 0:
                raise WrapperError("empty profile body")
            with open(part_path, "rb") as handle:
                summary = summarize_pprof(handle.read())
            item.update(summary)
            item["sample_count_zero"] = summary["sample_count"] == 0
            os.replace(part_path, final_path)
            item["published"] = True
            item["complete"] = True
            item["error"] = None
        except BaseException as exc:
            item["complete"] = False
            item["canceled"] = isinstance(exc, CaptureCancelled) or self.cancel_event.is_set()
            item["error"] = f"canceled: {exc}" if item["canceled"] else repr(exc)
        finally:
            if descriptor is not None:
                try:
                    os.close(descriptor)
                except OSError:
                    pass
            if connection is not None:
                try:
                    connection.close()
                except OSError:
                    pass
            item["finished_utc"] = utc_now()
            if started_clock is not None:
                item["duration_seconds"] = round(time.monotonic() - started_clock, 6)
            if not item["complete"] and part_path.exists():
                partial_bytes = part_path.stat().st_size
                if item["sha256"] is None:
                    item["sha256"] = sha256_file(part_path)
                item["bytes"] = max(int(item["bytes"] or 0), partial_bytes)
            if item["sha256"] is None:
                item["sha256"] = hashlib.sha256(b"").hexdigest()


def benchmark_environment():
    env = dict(os.environ)
    env["GOWORK"] = "off"
    env["CGO_ENABLED"] = "0"
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    return env


def benchmark_command(args, evidence_dir):
    report = evidence_dir / "benchmark-report.json"
    summary = evidence_dir / "benchmark-summary.json"
    command = [
        sys.executable, "-B", str(Path(args.benchmark).resolve()),
        "--profile", args.profile,
        "--pprof",
        "--work-root", str(Path(args.work_root).expanduser()),
        "--min-free-gib", str(args.min_free_gib),
        "--max-total-hours", str(args.max_total_hours),
        "--stage-timeout", str(args.stage_timeout),
        "--network-interface", args.network_interface,
        "--report", str(report),
        "--summary-report", str(summary),
    ]
    if args.source_root:
        command.extend(["--source-root", str(Path(args.source_root).expanduser())])
    if args.binary:
        command.extend(["--binary", str(Path(args.binary).expanduser())])
    if args.build_binary:
        command.append("--build-binary")
    if args.pprof_runtime:
        command.append("--pprof-runtime")
    if args.meta_publish_close_coalesce_auto:
        command.append("--meta-publish-close-coalesce-auto")
    if args.mount_pprof_listen:
        command.extend(["--mount-pprof-listen", args.mount_pprof_listen["address"]])
    return command


class BenchmarkOutput:
    def __init__(self, process, evidence_dir):
        self.process = process
        self.evidence_dir = Path(evidence_dir)
        self.lines = queue.Queue()
        self.stdout_path = self.evidence_dir / "benchmark.stdout.log"
        self.stderr_path = self.evidence_dir / "benchmark.stderr.log"
        self.readers = [
            threading.Thread(target=self._reader, args=(process.stdout, self.stdout_path, "stdout"), daemon=True),
            threading.Thread(target=self._reader, args=(process.stderr, self.stderr_path, "stderr"), daemon=True),
        ]

    def _reader(self, stream, path, name):
        try:
            with open(path, "wb") as handle:
                for line in iter(stream.readline, b""):
                    handle.write(line)
                    handle.flush()
                    if name == "stderr":
                        self.lines.put(line.decode("utf-8", errors="replace"))
        finally:
            stream.close()

    def start(self):
        for thread in self.readers:
            thread.start()
        return self

    def join(self, timeout=5.0):
        deadline = time.monotonic() + max(0.0, float(timeout))
        for thread in self.readers:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            thread.join(remaining)


def _go_version(env):
    try:
        result = subprocess.run(
            ["go", "version"], env=env, capture_output=True, text=True, timeout=10
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return {"available": False, "error": repr(exc)}
    if result.returncode != 0:
        return {"available": False, "error": result.stderr.strip() or f"exit {result.returncode}"}
    return {"available": True, "version": result.stdout.strip()}


def _profile_tool_record(env):
    return {
        "wrapper": "profile-multiwriter.py/6",
        "profile_format": "Go net/http/pprof gzip protobuf",
        "python": sys.version.split()[0],
        "go": _go_version(env),
    }


def _stop_benchmark(process, timeout):
    """SIGINT is the benchmark path that runs its own child cleanup."""
    if process.poll() is not None:
        return
    try:
        process.send_signal(signal.SIGINT)
    except ProcessLookupError:
        return
    try:
        process.wait(timeout=timeout)
        return
    except subprocess.TimeoutExpired:
        pass
    try:
        process.terminate()
    except ProcessLookupError:
        return
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        try:
            process.kill()
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass


def _read_benchmark_report(path):
    try:
        value = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return {"success": None, "error": repr(exc)}
    return {"success": value.get("success") if isinstance(value, dict) else None,
            "version": value.get("version") if isinstance(value, dict) else None}


def cpu_trigger_deferred(trigger):
    """Return whether CPU capture waits for a stage marker instead of readiness."""
    return trigger in ("first-data-write", "first-write-stage", "first-mixed-write")


def runtime_trigger_deferred(trigger):
    """Return whether non-CPU profiles wait for a workload-finish marker."""
    return trigger == "first-mixed-write-finish"


def stage_matches_cpu_trigger(trigger, event):
    """Match a validated stage event against the requested CPU trigger."""
    if trigger == "first-data-write":
        return bool(event.get("data_io"))
    if trigger == "first-write-stage":
        return event.get("action") == "write"
    if trigger == "first-mixed-write":
        return event.get("action") == "mixed_write"
    return False


def stage_matches_runtime_trigger(trigger, event):
    """Match a validated stage-finish event against the runtime trigger."""
    return trigger == "first-mixed-write-finish" and event.get("action") == "mixed_write"


def runtime_schedule_record(args, items, runtime_trigger_stage,
                            start_marker_count, finish_marker_count, collector):
    runtime_items = [item for item in items if item.get("name") != "cpu"]
    started = [item for item in runtime_items if item.get("started_utc")]
    deferred = runtime_trigger_deferred(args.runtime_trigger)
    if collector is None:
        state = "collector_not_started"
    elif not deferred:
        state = "released_at_cluster_ready"
    elif runtime_items and len(started) == len(runtime_items):
        state = "released_after_first_mixed_write_finish"
    elif started:
        state = "partially_released_after_first_mixed_write_finish"
    elif runtime_trigger_stage is not None:
        state = "mixed_write_finish_seen_runtime_not_started"
    else:
        state = "not_triggered_before_benchmark_exit"
    return {
        "mode": args.runtime_trigger,
        "deferred_until_first_mixed_write_finish": deferred,
        "state": state,
        "stage_start_markers_observed": int(start_marker_count),
        "stage_finish_markers_observed": int(finish_marker_count),
        "trigger_stage": runtime_trigger_stage,
        "trigger_received_utc": getattr(collector, "runtime_triggered_utc", None),
        "trigger_event": getattr(collector, "runtime_trigger_event", None),
        "runtime_targets_started": len(started),
        "runtime_targets_requested": len(runtime_items),
    }


def cpu_schedule_record(args, items, first_data_stage, trigger_stage,
                        stage_marker_count, collector):
    cpu_items = [item for item in items if item.get("name") == "cpu"]
    started = [item for item in cpu_items if item.get("started_utc")]
    deferred = cpu_trigger_deferred(args.cpu_trigger)
    if args.cpu_trigger == "first-write-stage":
        suffix = "write_stage"
    elif args.cpu_trigger == "first-mixed-write":
        suffix = "mixed_write_stage"
    else:
        suffix = "data_write"
    if collector is None:
        state = "collector_not_started"
    elif not deferred:
        state = "released_at_cluster_ready"
    elif cpu_items and len(started) == len(cpu_items):
        state = f"released_after_first_{suffix}"
    elif started:
        state = f"partially_released_after_first_{suffix}"
    elif trigger_stage is not None:
        state = f"first_{suffix}_seen_cpu_not_started"
    else:
        state = "not_triggered_before_benchmark_exit"
    return {
        "mode": args.cpu_trigger,
        "deferred_until_first_data_write": deferred,
        "state": state,
        "stage_markers_observed": int(stage_marker_count),
        "first_data_stage": first_data_stage,
        "trigger_stage": trigger_stage,
        "trigger_received_utc": getattr(collector, "cpu_triggered_utc", None),
        "trigger_event": getattr(collector, "cpu_trigger_event", None),
        "cpu_targets_started": len(started),
        "cpu_targets_requested": len(cpu_items),
    }


def build_manifest(evidence_dir, args, command, started_utc, finished_utc,
                   process, listeners, mount_listener, leader_index, targets,
                   items, errors, interrupted, cpu_schedule, runtime_schedule):
    report_path = evidence_dir / "benchmark-report.json"
    summary_path = evidence_dir / "benchmark-summary.json"
    benchmark_manifest = evidence_dir / "benchmark-summary.json.artifacts.json"
    report = _read_benchmark_report(report_path)
    benchmark_success = process.returncode == 0 and report.get("success") is True
    all_captures_complete = bool(items) and all(item.get("complete") for item in items)
    capture_started = any(item.get("started_utc") for item in items)
    mount_items = [item for item in items if item.get("role") == "mount"]
    mount_requested = bool(args.mount_pprof_listen)
    mount_capture_complete = (
        not mount_requested
        or (
            mount_listener is not None
            and bool(mount_items)
            and all(item.get("complete") for item in mount_items)
        )
    )
    complete = bool(
        benchmark_success
        and all_captures_complete
        and mount_capture_complete
        and not interrupted
        and not errors
        and listener_records_valid(listeners)
    )
    if not listener_records_valid(listeners) and not errors:
        errors = list(errors) + ["pprof listeners or leader were not parsed"]
    manifest = {
        "version": 4,
        "kind": "compactfs-multiwriter-pprof-diagnostic",
        "complete": complete,
        "started_utc": started_utc,
        "finished_utc": finished_utc,
        "interrupted": interrupted,
        "evidence_directory": str(evidence_dir),
        "benchmark": {
            "command": command,
            "pid": process.pid,
            "exit_code": process.returncode,
            "success_decision_unchanged": True,
            "success": benchmark_success,
            "report_success": report.get("success"),
            "report": artifact_record(report_path),
            "summary": artifact_record(summary_path),
            "artifact_manifest": artifact_record(benchmark_manifest),
            "stdout": artifact_record(evidence_dir / "benchmark.stdout.log"),
            "stderr": artifact_record(evidence_dir / "benchmark.stderr.log"),
        },
        "pprof": {
            "listeners": listeners,
            "mount_listener": mount_listener["address"] if mount_listener is not None else None,
            "leader": f"meta-{leader_index + 1}" if leader_index is not None and leader_index >= 0 else None,
            "leader_index": leader_index + 1 if leader_index is not None and leader_index >= 0 else None,
            "target_mode": args.targets,
            "targets": targets,
            "cpu_seconds": args.cpu_seconds,
            "runtime_block_mutex": bool(args.pprof_runtime),
            "cpu_schedule": cpu_schedule,
            "runtime_schedule": runtime_schedule,
            "capture_started": capture_started,
            "captures": items,
            "capture_complete": all_captures_complete,
            "mount": {
                "requested": args.mount_pprof_listen["address"] if mount_requested else None,
                "observed": mount_listener["address"] if mount_listener is not None else None,
                "capture_started": bool(
                    mount_items and any(item.get("started_utc") for item in mount_items)
                ),
                "capture_complete": mount_capture_complete,
                "capture_count": len(mount_items),
            },
        },
        "profile_tool": _profile_tool_record(benchmark_environment()),
        "boundary": {
            "diagnostic_only": True,
            "performance_qualification": False,
            "benchmark_success_unchanged": True,
            "sampling_perturbs_latency": True,
            "profile_sample_counts_are_reported_not_fabricated": True,
            "zero_sample_profiles_are_not_relabelled": True,
            "mutex_block_runtime_rates_not_changed": True,
            "loopback_only": True,
            "notes": [
                "This wrapper only requests Go runtime pprof endpoints from listeners printed by the owned benchmark.",
                "The benchmark report and summary are hashed by reference; their bytes and success field are not edited.",
                "A profile response with zero bytes, invalid protobuf, non-200 status, or incomplete download is not successful.",
                "Failed or empty response bodies are retained under profiles/*.part and are never renamed to a successful .pprof file.",
                "Sample counts are parsed from the pprof protobuf. A structurally valid profile with zero samples remains zero and is not replaced.",
                "Heap is requested without gc=1; no forced GC is added. allocs is the cumulative allocation profile.",
                "CPU profiling and heap/allocation collection perturb runtime and latency; use this evidence only for diagnosis, not qualification.",
                "Deferred CPU capture waits for the benchmark's structured stage-start marker; no fixed sleep is used to guess workload timing.",
                "Deferred runtime capture waits for a matching stage-finish marker after the real workload and before teardown; missing or mismatched markers fail closed.",
                "Stage markers contain only key, action, data_io and bounded UTC instants; they cannot provide a host, port, credential or workload payload to the wrapper.",
                "The wrapper does not enable block or mutex runtime sampling rates; the server exposes those profiles, so availability depends on the server runtime and workload.",
                "With --pprof-runtime the wrapper forwards the benchmark's opt-in all-event block/mutex sampling; zero samples remain possible and are never fabricated.",
                "Mount captures start only after the benchmark reports the real mount listener after os.path.ismount succeeds; the wrapper rejects unrequested, malformed or mismatched listener lines.",
                "Leader identity is the startup leader from the benchmark's cluster ready line; a later election is not inferred.",
            ],
        },
        "errors": errors,
    }
    return manifest


def listener_records_valid(listeners):
    return isinstance(listeners, dict) and bool(listeners.get("meta")) and bool(listeners.get("data"))


def _write_readme(evidence_dir, manifest):
    captures = manifest["pprof"]["captures"]
    schedule = manifest["pprof"]["cpu_schedule"]
    runtime_schedule = manifest["pprof"]["runtime_schedule"]
    successful = sum(1 for item in captures if item.get("complete"))
    failed = len(captures) - successful
    lines = [
        "CompactFS multiwriter pprof diagnostic evidence",
        "",
        f"complete: {manifest['complete']}",
        f"benchmark exit: {manifest['benchmark']['exit_code']}",
        f"benchmark success (unchanged): {manifest['benchmark']['success']}",
        f"captures: {successful}/{len(captures)} complete, {failed} failed or canceled",
        f"leader: {manifest['pprof']['leader']}",
        f"target mode: {manifest['pprof']['target_mode']}",
        f"mount listener: {manifest['pprof']['mount_listener']}",
        f"CPU trigger: {schedule['mode']} ({schedule['state']})",
        f"runtime capture trigger: {runtime_schedule['mode']} ({runtime_schedule['state']})",
        f"first Data-write stage: {schedule['first_data_stage']}",
        "",
        "Artifacts:",
        "- manifest.json: machine-readable capture and benchmark evidence",
        "- benchmark.stdout.log / benchmark.stderr.log: complete child output",
        "- profiles/: successful .pprof files; .part files are incomplete failures",
        "- benchmark-report.json / benchmark-summary.json: untouched benchmark artifacts",
        "",
        "Boundary: diagnostic only. pprof sampling perturbs latency and is not a",
        "performance qualification. The benchmark's own success decision is unchanged.",
        "Zero-byte, invalid, non-200, or interrupted profile downloads are failures.",
        "Mutex/block sample counts may be zero when runtime sampling is disabled or",
        "there is no contention; zero samples are recorded, never fabricated.",
        "Deferred CPU capture uses the benchmark's structured stage-start marker;",
        "it does not use a fixed sleep or infer a workload phase from elapsed time.",
        "Deferred runtime capture uses a matching stage-finish marker after the",
        "real workload; missing, mismatched or premature markers are failures.",
    ]
    (Path(evidence_dir) / "README.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="Run owned multiwriter benchmark and capture bounded loopback pprof diagnostics.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--benchmark", default=str(DEFAULT_BENCHMARK), help="existing benchmark-multiwriter.py")
    parser.add_argument("--profile", choices=("smoke", "evidence", "cap1m", "full", "mixed", "fuse"), default="smoke")
    parser.add_argument("--work-root", default=DEFAULT_BENCH_ROOT, help="benchmark work parent; forwarded unchanged")
    parser.add_argument("--source-root", help="clean benchmark source root; forwarded if supplied")
    parser.add_argument("--binary", help="existing product binary; forwarded if supplied")
    parser.add_argument("--build-binary", action="store_true", help="forward benchmark binary build")
    parser.add_argument("--pprof-runtime", action="store_true",
                        help="forward benchmark all-event block/mutex runtime sampling")
    parser.add_argument("--meta-publish-close-coalesce-auto", action="store_true",
                        help="mixed only: forward the product's default-off adaptive publish-close scheduler to every Meta")
    parser.add_argument("--mount-pprof-listen",
                        help="fuse/mixed: profile the real mount process at this literal 127.0.0.1 or [::1] IP:port")
    parser.add_argument("--min-free-gib", type=float, default=100.0, help="forward benchmark free-space floor")
    parser.add_argument("--max-total-hours", type=float, default=12.0, help="forward benchmark stage budget")
    parser.add_argument("--stage-timeout", type=int, default=6 * 60 * 60, help="forward benchmark stage timeout")
    parser.add_argument("--network-interface", default="lo", help="forward interface sampler name")
    parser.add_argument("--targets", choices=("leader", "first", "all"), default="leader",
                        help="leader Meta + first Data, first Meta + first Data, or all Meta + all Data")
    parser.add_argument("--cpu-seconds", type=int, default=20, help="finite CPU profile duration")
    parser.add_argument(
        "--cpu-trigger", choices=("ready", "first-data-write", "first-write-stage", "first-mixed-write"), default="ready",
        help=(
            "start CPU at cluster readiness (default, legacy behavior), at the "
            "benchmark's structured first Data-write stage marker, or at the "
            "first stage whose action is the small-file `write` workload, or "
            "the first `mixed_write` stage; runtime profiles are controlled "
            "separately by --runtime-trigger"
        ),
    )
    parser.add_argument(
        "--runtime-trigger", choices=("ready", "first-mixed-write-finish"),
        default="ready",
        help=(
            "capture heap/allocs/goroutine/mutex/block at readiness (default) "
            "or after the first real mixed_write stage finish; deferred mode "
            "requires --profile mixed, --mount-pprof-listen and --pprof-runtime"
        ),
    )
    parser.add_argument("--http-timeout", type=float, default=30.0,
                        help="non-CPU HTTP timeout; CPU waits cpu-seconds+15 at minimum")
    parser.add_argument("--max-profile-bytes", type=int, default=512 << 20,
                        help="per-profile hard byte limit")
    parser.add_argument("--evidence-root", default=DEFAULT_BENCH_ROOT, help="parent for a minted no-replace evidence directory")
    parser.add_argument("--evidence-dir", help="exact evidence directory; must be new unless --overwrite")
    parser.add_argument("--overwrite", action="store_true",
                        help="replace this wrapper's known evidence files in an existing directory")
    parser.add_argument("--stop-timeout", type=float, default=60.0,
                        help="seconds to wait for benchmark cleanup after SIGINT")
    parser.add_argument("--quiet", action="store_true", help="suppress the final console summary")
    args = parser.parse_args(argv)
    if args.cpu_seconds < 1 or args.cpu_seconds > 3600:
        parser.error("--cpu-seconds must be between 1 and 3600")
    if args.http_timeout <= 0 or args.max_profile_bytes <= 0 or args.stop_timeout < 0:
        parser.error("timeouts and profile size must be positive")
    if any(char in args.network_interface for char in ("/", "\\")) or not args.network_interface:
        parser.error("--network-interface must be a simple local interface name")
    if args.mount_pprof_listen:
        if args.profile not in ("fuse", "mixed"):
            parser.error("--mount-pprof-listen is only for fuse/mixed profiles")
        try:
            args.mount_pprof_listen = parse_mount_pprof_listen(args.mount_pprof_listen)
        except WrapperError as exc:
            parser.error(str(exc))
    if args.meta_publish_close_coalesce_auto and args.profile != "mixed":
        parser.error("--meta-publish-close-coalesce-auto is only for the mixed profile")
    if runtime_trigger_deferred(args.runtime_trigger):
        if args.profile != "mixed":
            parser.error("--runtime-trigger first-mixed-write-finish is only for --profile mixed")
        if not args.mount_pprof_listen:
            parser.error("deferred runtime capture requires --mount-pprof-listen")
        if not args.pprof_runtime:
            parser.error("deferred runtime capture requires --pprof-runtime")
    if args.source_root:
        # The benchmark validates that this is the repository root; keep the raw path.
        args.source_root = str(Path(args.source_root).expanduser())
    if args.binary:
        args.binary = str(Path(args.binary).expanduser())
    return args


def main(argv=None):
    args = parse_args(argv)
    evidence_dir = prepare_evidence_directory(args.evidence_dir, args.evidence_root, args.overwrite)
    command = benchmark_command(args, evidence_dir)
    started_utc = utc_now()
    process = None
    output = None
    collector = None
    mount_collector = None
    listeners = None
    mount_listener = None
    leader_index = None
    targets = []
    first_data_stage = None
    trigger_stage = None
    runtime_trigger_stage = None
    started_stage_events = {}
    finished_stage_keys = set()
    stage_marker_count = 0
    stage_finish_count = 0
    errors = []
    interrupted = False
    stop_requested = threading.Event()

    def request_stop(_signum, _frame):
        nonlocal interrupted
        interrupted = True
        stop_requested.set()

    def handle_line(line):
        nonlocal listeners, mount_listener, leader_index, targets
        nonlocal collector, mount_collector
        nonlocal first_data_stage, trigger_stage, stage_marker_count
        nonlocal runtime_trigger_stage, started_stage_events
        nonlocal finished_stage_keys, stage_finish_count
        text = line.rstrip("\r\n")
        if text.startswith("pprof diagnostic listeners:"):
            try:
                parsed = parse_pprof_listener_line(text)
                if listeners is not None and listeners != parsed:
                    errors.append("benchmark printed inconsistent pprof listener lines")
                listeners = parsed
            except WrapperError as exc:
                errors.append(str(exc))
        elif text.startswith(MOUNT_LISTENER_PREFIX):
            try:
                parsed = parse_mount_pprof_listener_line(text)
                if not args.mount_pprof_listen:
                    errors.append("benchmark printed an unrequested mount pprof listener")
                elif mount_listener is not None and mount_listener != parsed:
                    errors.append("benchmark printed inconsistent mount pprof listener lines")
                else:
                    if parsed["address"] != args.mount_pprof_listen["address"]:
                        errors.append(
                            "benchmark mount pprof listener differs from the requested address"
                        )
                    mount_listener = parsed
            except WrapperError as exc:
                errors.append(str(exc))
        elif text.startswith("cluster ready:"):
            try:
                ready = parse_cluster_ready_line(text)
                if leader_index is not None and leader_index != ready["leader_index"]:
                    errors.append("benchmark printed inconsistent leader lines")
                leader_index = ready["leader_index"]
            except WrapperError as exc:
                errors.append(str(exc))
        elif text.startswith(STAGE_START_PREFIX):
            try:
                event = parse_stage_start_line(text)
                stage_marker_count += 1
                if event["key"] in started_stage_events:
                    errors.append(f"duplicate stage-start marker for {event['key']}")
                else:
                    started_stage_events[event["key"]] = event
                if event["data_io"] and first_data_stage is None:
                    first_data_stage = event
                if stage_matches_cpu_trigger(args.cpu_trigger, event):
                    if trigger_stage is None:
                        trigger_stage = event
                    if collector is not None:
                        collector.trigger_cpu(trigger_stage)
                    if mount_collector is not None:
                        mount_collector.trigger_cpu(trigger_stage)
            except WrapperError as exc:
                errors.append(str(exc))
        elif text.startswith(STAGE_FINISH_PREFIX):
            try:
                event = parse_stage_finish_line(text)
                stage_finish_count += 1
                start_event = started_stage_events.get(event["key"])
                correlated = False
                if start_event is None:
                    errors.append(f"stage-finish marker has no matching start for {event['key']}")
                elif any(start_event.get(name) != event.get(name)
                         for name in ("action", "data_io", "started_utc")):
                    errors.append(f"stage-finish marker disagrees with start for {event['key']}")
                elif event["key"] in finished_stage_keys:
                    errors.append(f"duplicate stage-finish marker for {event['key']}")
                else:
                    finished_stage_keys.add(event["key"])
                    correlated = True
                if correlated and stage_matches_runtime_trigger(args.runtime_trigger, event):
                    if runtime_trigger_stage is None:
                        runtime_trigger_stage = event
                    if collector is not None:
                        collector.trigger_runtime(runtime_trigger_stage)
                    if mount_collector is not None:
                        mount_collector.trigger_runtime(runtime_trigger_stage)
            except WrapperError as exc:
                errors.append(str(exc))
        if leader_index is not None and listeners is not None and collector is None:
            if not listener_records_valid(listeners):
                errors.append("pprof listeners are invalid; capture not started")
            elif leader_index < 0 or leader_index >= len(listeners.get("meta", [])):
                errors.append("leader has no matching Meta pprof listener")
            else:
                try:
                    targets = select_targets(
                        listeners["meta"], listeners["data"], leader_index, args.targets
                    )
                    collector = ProfileCollector(
                        evidence_dir, targets, args.cpu_seconds,
                        http_timeout=args.http_timeout,
                        max_profile_bytes=args.max_profile_bytes,
                        defer_cpu=cpu_trigger_deferred(args.cpu_trigger),
                        defer_runtime=runtime_trigger_deferred(args.runtime_trigger),
                        create_profiles_dir=not (evidence_dir / "profiles").exists(),
                    ).start()
                    if cpu_trigger_deferred(args.cpu_trigger) and trigger_stage is not None:
                        collector.trigger_cpu(trigger_stage)
                    if runtime_trigger_deferred(args.runtime_trigger) and runtime_trigger_stage is not None:
                        collector.trigger_runtime(runtime_trigger_stage)
                except (WrapperError, OSError) as exc:
                    errors.append(f"start pprof capture: {exc}")
        if mount_listener is not None and mount_collector is None:
            target = {
                "role": "mount",
                "index": 0,
                "name": "mount-1",
                "host": mount_listener["host"],
                "port": mount_listener["port"],
            }
            try:
                mount_collector = ProfileCollector(
                    evidence_dir, [target], args.cpu_seconds,
                    http_timeout=args.http_timeout,
                    max_profile_bytes=args.max_profile_bytes,
                    defer_cpu=cpu_trigger_deferred(args.cpu_trigger),
                    defer_runtime=runtime_trigger_deferred(args.runtime_trigger),
                    create_profiles_dir=not (evidence_dir / "profiles").exists(),
                ).start()
                if cpu_trigger_deferred(args.cpu_trigger) and trigger_stage is not None:
                    mount_collector.trigger_cpu(trigger_stage)
                if runtime_trigger_deferred(args.runtime_trigger) and runtime_trigger_stage is not None:
                    mount_collector.trigger_runtime(runtime_trigger_stage)
            except (WrapperError, OSError) as exc:
                errors.append(f"start mount pprof capture: {exc}")

    def publish(process_record, items):
        manifest = build_manifest(
            evidence_dir, args, command, started_utc, utc_now(), process_record,
            listeners, mount_listener, leader_index, targets, items, errors, interrupted,
            cpu_schedule_record(
                args, items, first_data_stage, trigger_stage, stage_marker_count,
                collector or mount_collector,
            ),
            runtime_schedule_record(
                args, items, runtime_trigger_stage, stage_marker_count,
                stage_finish_count, collector or mount_collector,
            ),
        )
        manifest_path = evidence_dir / "manifest.json"
        write_json_atomic(manifest_path, manifest)
        _write_readme(evidence_dir, manifest)
        if not args.quiet:
            print(f"evidence: {evidence_dir}")
            print(f"manifest: {manifest_path}")
            print(
                f"benchmark exit: {process_record.returncode}; "
                f"success_unchanged={manifest['benchmark']['success']}"
            )
            successes = sum(1 for item in items if item.get("complete"))
            print(f"pprof captures: {successes}/{len(items)} complete")
            if manifest["pprof"]["mount"]["requested"]:
                print(
                    "mount captures: "
                    f"{manifest['pprof']['mount']['capture_count']} requested; "
                    f"complete={manifest['pprof']['mount']['capture_complete']}"
                )
            schedule = manifest["pprof"]["cpu_schedule"]
            print(f"CPU trigger: {schedule['mode']} ({schedule['state']})")
            runtime_schedule = manifest["pprof"]["runtime_schedule"]
            print(
                f"runtime capture trigger: {runtime_schedule['mode']} "
                f"({runtime_schedule['state']})"
            )
            if schedule["first_data_stage"] is not None:
                stage = schedule["first_data_stage"]
                print(f"first Data stage: {stage['key']} action={stage['action']}")
            print(f"complete: {manifest['complete']}")
            for error in manifest["errors"]:
                print(f"error: {error}", file=sys.stderr)
        return 0 if manifest["complete"] else 1

    old_handlers = {}
    for signum in (signal.SIGINT, signal.SIGTERM):
        try:
            old_handlers[signum] = signal.signal(signum, request_stop)
        except ValueError:
            pass
    try:
        try:
            process = subprocess.Popen(
                command,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=benchmark_environment(),
                start_new_session=True,
            )
        except OSError as exc:
            errors.append(f"start benchmark: {exc!r}")
            (evidence_dir / "benchmark.stdout.log").write_bytes(b"")
            (evidence_dir / "benchmark.stderr.log").write_bytes(b"")
            return publish(SimpleNamespace(pid=None, returncode=None), [])
        output = BenchmarkOutput(process, evidence_dir).start()
        while True:
            if stop_requested.is_set():
                interrupted = True
                _stop_benchmark(process, args.stop_timeout)
            try:
                line = output.lines.get(timeout=0.05)
            except queue.Empty:
                line = None
            if line is not None:
                handle_line(line)
            if process.poll() is not None:
                # Drain lines that were already delivered by reader threads.
                output.join(5.0)
                while True:
                    try:
                        trailing = output.lines.get_nowait()
                    except queue.Empty:
                        break
                    handle_line(trailing)
                break
            if stop_requested.is_set():
                # The loop above requested benchmark cleanup; keep draining until exit.
                time.sleep(0.01)
        active_collectors = [item for item in (collector, mount_collector) if item is not None]
        items = []
        if interrupted:
            for active in active_collectors:
                active.cancel()
            for active in active_collectors:
                items.extend(active.join(timeout=15.0))
        else:
            # A stage-finish marker starts profile HTTP requests immediately before
            # benchmark teardown. Let those requests finish; only wake threads that
            # are still waiting for a trigger that can no longer arrive. Aborting
            # every socket here truncates otherwise valid workload-aligned evidence.
            for active in active_collectors:
                active.benchmark_exited()
            capture_timeout = max(args.http_timeout, args.cpu_seconds + 15.0) + 5.0
            for active in active_collectors:
                items.extend(active.join(timeout=capture_timeout))
            for active in active_collectors:
                if any(thread.is_alive() for thread in active.threads):
                    active.cancel()
                    active.join(timeout=15.0)
        if args.mount_pprof_listen and mount_listener is None:
            errors.append("requested mount pprof listener was not observed")
        elif args.mount_pprof_listen and mount_collector is None:
            errors.append("mount pprof capture did not start after its listener was observed")
        if leader_index is not None and listener_records_valid(listeners) and not items:
            errors.append("pprof capture did not start after cluster ready")
        if (leader_index is not None and listener_records_valid(listeners)
                and collector is None):
            errors.append("cluster pprof capture did not start after listeners were parsed")
        if cpu_trigger_deferred(args.cpu_trigger) and (collector or mount_collector) is not None:
            cpu_items = [item for item in items if item.get("name") == "cpu"]
            missing_cpu = [item for item in cpu_items if not item.get("started_utc")]
            if missing_cpu and trigger_stage is None:
                errors.append(
                    "CPU trigger was not observed before benchmark exit: "
                    f"no structured {args.cpu_trigger} stage marker"
                )
            elif missing_cpu:
                errors.append(
                    "trigger stage was observed but CPU capture did not start "
                    f"for {len(missing_cpu)}/{len(cpu_items)} targets"
                )
        if runtime_trigger_deferred(args.runtime_trigger) and (collector or mount_collector) is not None:
            runtime_items = [item for item in items if item.get("name") != "cpu"]
            missing_runtime = [item for item in runtime_items if not item.get("started_utc")]
            if missing_runtime and runtime_trigger_stage is None:
                errors.append(
                    "runtime trigger was not observed before benchmark exit: "
                    "no matching stage-finish marker"
                )
            elif missing_runtime:
                errors.append(
                    "stage-finish was observed but runtime capture did not start "
                    f"for {len(missing_runtime)}/{len(runtime_items)} targets"
                )
        if process.returncode is None:
            _stop_benchmark(process, args.stop_timeout)
        return publish(process, items)
    finally:
        if collector is not None:
            collector.cancel()
            collector.join(timeout=10.0)
        if mount_collector is not None:
            mount_collector.cancel()
            mount_collector.join(timeout=10.0)
        if process is not None and process.poll() is None:
            _stop_benchmark(process, args.stop_timeout)
        if output is not None:
            output.join(2.0)
        for signum, handler in old_handlers.items():
            try:
                signal.signal(signum, handler)
            except ValueError:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
