#!/usr/bin/env python3
"""Reproducible multi-writer benchmark for a real CompactFS cluster.

The runner owns one Gateway, three independent Meta Raft voters, three RF3 Data
processes and an independent Auth process. Every workload invocation is a
separate Go SDK process. It never talks to or signals an unowned cpfs process.

The evidence profile keeps every dataset below the cap envelope and the
dedicated cap1m profile proves the flat million-file cap, c=32 reads and an
identity-checked c=1 list on a fresh cluster. The two profiles are separate
resources: no cap1m result is inferred from the evidence profile. These are
explicit resource bounds, not omitted-success claims; the emitted plan records
them.
"""
import argparse
from collections import Counter, defaultdict
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import platform
import secrets
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request


ROOT = Path(__file__).resolve().parent.parent
CLIENT_SOURCE = ROOT / "scripts" / "benchmark-multiwriter-client.go"
CLK_TCK = os.sysconf("SC_CLK_TCK")
PAGE_SIZE = os.sysconf("SC_PAGE_SIZE")
MAX_OBJECTS = 1_000_000
WORK_ROOTS = (Path("/srv/compactfs-xfs/disk2"), Path("/srv/compactfs-xfs/disk4"))
MAX_SAMPLED_PROCESSES = 128
PROC_IO_FIELDS = ("read_bytes", "write_bytes", "rchar", "wchar")
DEFAULT_DATA_PAYLOAD_BYTES = 65_536
DEFAULT_APPEND_PAYLOAD_BYTES = 4_096
MAX_DATA_PAYLOAD_BYTES = 8 << 20
DIRECTORY_CREATING_ACTIONS = {"seed_meta", "seed_data", "create", "write", "write_batch", "chunk_write", "sync"}
GROWING_ACTIONS = DIRECTORY_CREATING_ACTIONS
SHRINKING_ACTIONS = {"delete", "cleanup"}
DATA_STAGE_ACTIONS = {"seed_data", "write", "write_batch", "random_write", "append", "chunk_write", "sync", "mixed_write"}
STAGE_START_PREFIX = "stage started: "
STAGE_FINISH_PREFIX = "stage finished: "
NANOSECONDS_PER_SECOND = 1_000_000_000


def validate_work_root(value):
    """Resolve the existing parent before any runner-created path is written."""
    candidate = Path(value).absolute()
    if not any(candidate.is_relative_to(root) for root in WORK_ROOTS):
        raise ValueError("work root must be inside /srv/compactfs-xfs/disk2 or disk4")
    resolved = candidate.resolve(strict=True)
    if not any(resolved.is_relative_to(root) for root in WORK_ROOTS):
        raise ValueError("work root resolves outside the allowed disk2/disk4 trees")
    if not resolved.is_dir():
        raise ValueError("work root must be an existing directory")
    return resolved


def actual_stage_matrix(stages):
    coverage = defaultdict(lambda: defaultdict(list))
    for stage in stages:
        if stage.get("setup_only"):
            continue
        coverage[stage["action"]][(stage["scale"], stage.get("batch_k"))].append(
            int(stage["concurrency"])
        )
    return {
        action: [
            dict({"scale": scale, "concurrency": sorted(set(values))},
                 **({"batch_k": batch_k} if batch_k is not None else {}))
            for (scale, batch_k), values in sorted(
                by_scale.items(), key=lambda item: (
                    isinstance(item[0][0], str), str(item[0][0]), item[0][1] or 0
                )
            )
        ]
        for action, by_scale in sorted(coverage.items())
    }


def aggregate_write_batch(results, batch_k, requested_requests):
    fields = ("requested_requests", "requested_files", "attempted_requests", "attempted_files",
              "successful_requests", "successful_files", "failed_requests", "failed_files",
              "readback_failures")
    total = {name: 0 for name in fields}
    for item in results:
        evidence = item.get("write_batch")
        if not isinstance(evidence, dict) or set(evidence) != set(fields) | {"capability_available", "batch_k"}:
            raise ValueError("missing or invalid write_batch evidence")
        if (evidence["capability_available"] is not True or
                type(evidence["batch_k"]) is not int or evidence["batch_k"] != batch_k):
            raise ValueError("write_batch capability/width mismatch")
        for name in fields:
            value = evidence[name]
            if type(value) is not int or value < 0:
                raise ValueError(f"invalid write_batch {name}")
            total[name] += value
        if any(evidence[f"{phase}_files"] != evidence[f"{phase}_requests"] * batch_k
               for phase in ("requested", "attempted", "successful", "failed")):
            raise ValueError("write_batch per-worker request/file counts disagree")
        if (item.get("full_readback") is not True or
                item.get("requested") != evidence["requested_files"] or
                item.get("operations") != evidence["successful_files"] or
                item.get("verified", 0) != evidence["successful_files"]):
            raise ValueError("write_batch worker file/readback evidence mismatch")
    files = requested_requests * batch_k
    for name, expected in (
        ("requested_requests", requested_requests), ("attempted_requests", requested_requests),
        ("successful_requests", requested_requests), ("requested_files", files),
        ("attempted_files", files), ("successful_files", files),
        ("failed_requests", 0), ("failed_files", 0), ("readback_failures", 0),
    ):
        if total[name] != expected:
            raise ValueError(f"write_batch {name}={total[name]}, expected {expected}")
    return dict(total, capability_available=True, batch_k=batch_k)


def batchcmp_execution_evidence(stages, plan):
    measured = [stage for stage in stages if not stage.get("setup_only")]
    matrix = plan.get("matrix") if isinstance(plan, dict) else None
    files = matrix.get("files_per_stage") if isinstance(matrix, dict) else None
    errors = []
    if type(files) is not int or not 8 <= files <= 10000 or files % 8:
        errors.append("invalid batchcmp file population")
        files = 4000
    expected_plan = {"files_per_stage": files, "batch_k": 8, "payload_bytes": 65536, "concurrency": [1]}
    if matrix != expected_plan:
        errors.append("declared batchcmp matrix differs from the bounded diagnostic matrix")
    expected = [(f"batchcmp-scalar-{files}-c1", "write", None, files),
                (f"batchcmp-k8-{files}-c1", "write_batch", 8, files // 8)]
    order = plan.get("measured_order") if isinstance(plan, dict) else None
    if order == "batch-first":
        expected.reverse()
    elif order != "scalar-first":
        errors.append("missing or invalid batchcmp measured order")
    if len(measured) != len(expected):
        errors.append(f"expected exactly two measured stages, observed {len(measured)}")
    for stage, (key, action, batch_k, requests) in zip(measured, expected):
        wanted = {"key": key, "action": action, "scale": files, "concurrency": 1,
                  "client_payload_bytes_argument": 65536, "operations": files,
                  "requested": files, "verified_operations": files, "full_readback": True,
                  "failures": 0, "success": True}
        if any(stage.get(name) != value for name, value in wanted.items()) or stage.get("errors"):
            errors.append(f"{key}: actual stage/count/readback differs from the plan")
        if stage.get("batch_k") != batch_k or stage.get("requested_requests") != requests:
            errors.append(f"{key}: actual request count/width differs from the plan")
        if action == "write_batch":
            evidence = stage.get("write_batch") or {}
            if (evidence.get("capability_available") is not True or evidence.get("batch_k") != 8 or
                    any(evidence.get(name) != value for name, value in {
                        "requested_requests": files // 8, "attempted_requests": files // 8, "successful_requests": files // 8,
                        "requested_files": files, "attempted_files": files, "successful_files": files,
                        "failed_requests": 0, "failed_files": 0, "readback_failures": 0,
                    }.items())):
                errors.append(f"{key}: actual batch capability/counters do not prove the plan")
    return {"matches_declared_plan": not errors, "measured_stages": len(measured),
            "actual_order": [stage.get("action") for stage in measured], "errors": errors}


def format_utc_nanoseconds(unix_ns):
    """Format an integer Unix-nanosecond instant as RFC3339 UTC with 9 digits.

    The formal old-singlewriter verifier reconstructs cross-process pair order
    from these timestamps. Whole-second values can straddle a boundary and prove
    neither order nor overlap, so report, summary and stage event times retain
    the producer's nanosecond resolution. ``gmtime`` keeps the result independent
    of the host's local timezone.
    """
    seconds, nanoseconds = divmod(int(unix_ns), NANOSECONDS_PER_SECOND)
    value = time.gmtime(seconds)
    return (
        f"{value.tm_year:04d}-{value.tm_mon:02d}-{value.tm_mday:02d}"
        f"T{value.tm_hour:02d}:{value.tm_min:02d}:{value.tm_sec:02d}"
        f".{nanoseconds:09d}Z"
    )


def utc_now_nanoseconds():
    return format_utc_nanoseconds(time.time_ns())


def stage_start_event_line(key, action, started_utc):
    """Return the bounded structured marker consumed by the pprof wrapper.

    The event deliberately contains only stage identity and timing. Work roots,
    endpoints, commands, credentials and dataset contents are not diagnostic
    triggers and must not be copied into a profile orchestration stream.
    """
    event = {
        "event": "stage-start",
        "key": str(key),
        "action": str(action),
        "data_io": str(action) in DATA_STAGE_ACTIONS,
        "started_utc": str(started_utc),
    }
    return STAGE_START_PREFIX + json.dumps(event, sort_keys=True, separators=(",", ":"))


def stage_finish_event_line(key, action, started_utc, finished_utc):
    """Return the bounded completion marker used for workload-aligned capture."""
    event = {
        "event": "stage-finish",
        "key": str(key),
        "action": str(action),
        "data_io": str(action) in DATA_STAGE_ACTIONS,
        "started_utc": str(started_utc),
        "finished_utc": str(finished_utc),
    }
    return STAGE_FINISH_PREFIX + json.dumps(event, sort_keys=True, separators=(",", ":"))


def project_namespace(action, count, directory_delta, files_live, directories_live):
    """Return a projected namespace and reject an invalid cap-domain update."""
    file_delta = count if action in GROWING_ACTIONS else -count if action in SHRINKING_ACTIONS else 0
    files_after = files_live + file_delta
    directories_after = directories_live + directory_delta
    entries_after = files_after + directories_after
    if files_after < 0 or directories_after < 0:
        raise RuntimeError(
            f"namespace object accounting underflow: files={files_after} dirs={directories_after}"
        )
    if files_after > MAX_OBJECTS or directories_after > MAX_OBJECTS or entries_after > MAX_OBJECTS:
        raise RuntimeError(
            "benchmark namespace cap exceeded: "
            f"files={files_after} dirs={directories_after} entries={entries_after}"
        )
    return files_after, directories_after, entries_after


def unaccepted_plan(profile, data_payload_bytes, append_payload_bytes):
    """Describe a stopped run without presenting a planned input as observed work."""
    return {
        "name": profile,
        "status": "execution stopped before the profile plan was accepted",
        "data_payload_bytes": data_payload_bytes,
        "append_payload_bytes": append_payload_bytes,
    }


def global_measurement_window(start_ns, finish_ns, fallback_seconds):
    """Use the union of every worker's timed operations, never a max worker span."""
    starts = [int(value) for value in start_ns if int(value) > 0]
    finishes = [int(value) for value in finish_ns if int(value) > 0]
    if not starts or not finishes:
        return None, None, float(fallback_seconds), (
            "stage wall fallback because no timed operation was recorded"
        )
    first, last = min(starts), max(finishes)
    if last < first:
        raise RuntimeError(f"invalid global measurement window: {first} > {last}")
    return first, last, (last - first) / 1e9, (
        "global first timed-operation start to last timed-operation finish across all workers"
    )


def setup_or_untimed_bytes(action, bytes_done, timed_bytes):
    """Separate setup coverage from timed Sync(true) coverage.

    Sync workers report ``bytes`` for the pre-barrier Create/Write/Sync(false)
    setup and report their timed Sync(true) coverage separately. Other actions
    report total coverage in ``bytes`` and their timed subset in ``timed_bytes``.
    """
    if action == "sync":
        return int(bytes_done)
    return max(0, int(bytes_done) - int(timed_bytes))

WHOLE_FILE_CLOSE_PATHS = ("combined", "ordinary_fallback", "create_lease_fallback", "scalar_no_api", "unknown")
WHOLE_FILE_CLOSE_OUTCOMES = ("durable_closed", "mapping_committed_close_pending", "rejected", "unknown")


def aggregate_whole_file_close(results, requested):
    """Validate and sum actual whole-file path/outcome evidence."""
    if not results:
        raise ValueError("whole-file close requires worker results")
    api_values = []
    try:
        attempts = 0
        paths = {name: 0 for name in WHOLE_FILE_CLOSE_PATHS}
        outcomes = {name: 0 for name in WHOLE_FILE_CLOSE_OUTCOMES}
        for result in results:
            evidence = result.get("whole_file_close")
            if not isinstance(evidence, dict):
                raise ValueError("whole-file close worker evidence missing")
            available = evidence.get("api_available")
            if type(available) is not bool:
                raise ValueError("whole-file close api_available is not boolean")
            api_values.append(available)
            value = evidence.get("attempts")
            if type(value) is not int or value < 0:
                raise ValueError("whole-file close attempts are invalid")
            attempts += value
            for field, keys, summed in (("paths", WHOLE_FILE_CLOSE_PATHS, paths),
                                         ("outcomes", WHOLE_FILE_CLOSE_OUTCOMES, outcomes)):
                values = evidence.get(field)
                if not isinstance(values, dict) or set(values) != set(keys):
                    raise ValueError(f"whole-file close {field} keys are invalid")
                for key in keys:
                    count = values[key]
                    if type(count) is not int or count < 0:
                        raise ValueError(f"whole-file close {field}.{key} is invalid")
                    summed[key] += count
    except (AttributeError, TypeError) as exc:
        raise ValueError("whole-file close worker evidence is malformed") from exc
    if len(set(api_values)) != 1:
        raise ValueError("whole-file close api_available differs across workers")
    if attempts != requested:
        raise ValueError(f"whole-file close attempts={attempts}, requested={requested}")
    if sum(paths.values()) != attempts or sum(outcomes.values()) != attempts:
        raise ValueError("whole-file close path/outcome totals do not match attempts")
    if outcomes["durable_closed"] != attempts:
        raise ValueError("whole-file close did not durably close every attempt")
    if paths["unknown"] or outcomes["unknown"]:
        raise ValueError("whole-file close contains unknown path or outcome")
    if paths["scalar_no_api"] and api_values[0]:
        raise ValueError("whole-file close reports scalar_no_api with API available")
    return {"api_available": api_values[0], "attempts": attempts, "paths": paths, "outcomes": outcomes}


def read_inode_sidecars(worker_directory, workers, result_counts):
    """Read sorted per-worker uint64 sidecars and prove a global unique inode union."""
    errors = []
    inodes = set()
    files = 0
    total_bytes = 0
    transcript = hashlib.sha256()
    worker_directory = Path(worker_directory)
    for worker in range(workers):
        path = worker_directory / f"worker-{worker}.inodes.bin"
        try:
            body = path.read_bytes()
        except OSError as exc:
            errors.append(f"missing inode sidecar worker-{worker}: {exc}")
            continue
        if len(body) % 8:
            errors.append(f"malformed inode sidecar worker-{worker} bytes={len(body)}")
            continue
        values = [value[0] for value in struct.iter_unpack("<Q", body)]
        if len(values) != result_counts.get(worker, -1):
            errors.append(
                f"sidecar/result inode count mismatch worker-{worker} "
                f"sidecar={len(values)} result={result_counts.get(worker)}"
            )
            continue
        if any(value == 0 for value in values):
            errors.append(f"zero inode in sidecar worker-{worker}")
            continue
        if any(left >= right for left, right in zip(values, values[1:])):
            errors.append(f"sidecar worker-{worker} is not strictly sorted with unique inodes")
            continue
        inodes.update(values)
        files += 1
        total_bytes += len(body)
        transcript.update(body)
    return {
        "global_unique_inodes": len(inodes),
        "files": files,
        "bytes": total_bytes,
        "sha256_of_concatenated_worker_sidecars": transcript.hexdigest(),
        "errors": errors,
    }


def resolve_artifact_paths(report, summary, work):
    """Resolve three distinct report artifacts; manifest is derived from summary."""
    report_path = Path(report).resolve() if report else (Path(work) / "report.json").resolve()
    if summary:
        summary_path = Path(summary).resolve()
    else:
        summary_path = report_path.with_name(report_path.stem + "-summary" + report_path.suffix)
    manifest_path = summary_path.with_name(summary_path.name + ".artifacts.json")
    paths = [report_path, summary_path, manifest_path]
    if len(set(paths)) != len(paths):
        raise ValueError("--report, --summary-report, and derived artifact manifest must be distinct paths")
    return report_path, summary_path, manifest_path


def ensure_artifact_destinations_available(paths, overwrite):
    """Refuse accidental replacement before a long benchmark starts."""
    existing = [str(path) for path in paths if Path(path).exists()]
    if existing and not overwrite:
        raise ValueError(
            "refusing to overwrite existing report artifacts (pass --overwrite-artifacts to replace): "
            + ", ".join(existing)
        )
    return existing

FULL_MATRIX = {
    "all_concurrency": [1, 2, 4, 8, 16, 32],
    "metadata_scales": [1_000, 10_000, 100_000, 1_000_000],
    "metadata_1m_concurrency": [1, 32],
    "mutation_scales": [1_000, 10_000],
    "large_mutation_concurrency": [32],
    "large_mutation_scale": 100_000,
    "one_million_mutation": [32],
    "data_scales": [1_000, 10_000],
    "large_data_scale": 100_000,
    "chunk_scale": 1_048_576,
}
SMOKE_MATRIX = {
    "all_concurrency": [1, 2],
    "metadata_scales": [1_000],
    "metadata_1m_concurrency": [],
    "mutation_scales": [1_000],
    "large_mutation_concurrency": [],
    "large_mutation_scale": 0,
    "one_million_mutation": [],
    "data_scales": [1_000],
    "large_data_scale": 0,
    "chunk_scale": 1_048_576,
}
COALESCE_MATRIX = {
    "files_per_cell": 1_000,
    "threads": [1, 2, 4, 8],
    "payload_bytes": 4_096,
    "full_readback": True,
}
WRITEPATH_MATRIX = {
    "files_per_cell": 10_000,
    "writers": [1, 8],
    "payload_bytes": 4_096,
    "full_readback": True,
}
FUSE_MATRIX = {
    "files_per_cell": 1_000,
    "processes": [1, 2, 4, 8],
    "payload_bytes": 4_096,
}
MIXED_MATRIX = {
    "files_per_cell": 10_000,
    "direct_writers": 24,
    "fuse_writers": 8,
    "payload_bytes": 4_096,
}
PUBLISH_CLOSE_PROFILES = ("writepath", "mixed")
EVIDENCE_MATRIX = {
    "all_concurrency": [1, 2, 4, 8, 16, 32],
    "metadata_scales_all_concurrency": [1_000, 10_000],
    "metadata_100k_concurrency": [1, 32],
    "mutation_scales_all_concurrency": [1_000, 10_000],
    "mutation_large_scale": 100_000,
    "mutation_large_concurrency": [32],
    "data_scales_all_concurrency": [1_000, 10_000],
    "data_large_read_scale": 100_000,
    "cas_scale_all_concurrency": 1_000,
    "cas_10k_concurrency": [1, 32],
    "chunk_scale": 1_048_576,
    "chunk_cells": {
        1_000: [1, 2, 4, 8, 16, 32],
        10_000: [1, 32],
        100_000: [32],
    },
    "chunk_operation_cap": 128,
    "sync_operation_cap": 256,
    "sync_cells": {1_000: [1, 2, 4, 8, 16, 32], 10_000: [1, 32]},
}
CAP_1M_MATRIX = {
    "file_count": 1_000_000,
    "seed_concurrency": 32,
    "actions": {
        "lookup": [32],
        "stat": [32],
        "list": [1],
    },
}
COMPARE_C1_SCALES = (1_000, 10_000, 100_000, 1_000_000)


def eprint(*args):
    print(*args, file=sys.stderr, flush=True)


def wait_until(label, predicate, watched=(), timeout=180.0):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        for process in watched:
            if process.poll() is not None:
                raise RuntimeError(f"{label}: owned process {process.name} exited rc={process.poll()}")
        try:
            value = predicate()
            if value:
                return value
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            last = repr(exc)
        time.sleep(0.1)
    raise RuntimeError(f"{label}: timeout; last={last}")


def read_json_url(url, timeout=2.0, headers=None):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    request = urllib.request.Request(url, headers=headers or {})
    with opener.open(request, timeout=timeout) as response:
        return json.load(response)


def http_ok(url, timeout=2.0):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(url, timeout=timeout) as response:
        return response.status == 200


def proc_identity(pid):
    raw = Path(f"/proc/{pid}/stat").read_text()
    close = raw.rfind(")")
    fields = raw[close + 2 :].split()
    return {
        "pid": pid,
        "state": fields[0],
        "ppid": int(fields[1]),
        "pgrp": int(fields[2]),
        "starttime": int(fields[19]),
        "utime": int(fields[11]),
        "stime": int(fields[12]),
        "rss_bytes": int(fields[21]) * PAGE_SIZE,
    }


def proc_cmdline(pid):
    body = Path(f"/proc/{pid}/cmdline").read_bytes()
    return body.replace(b"\0", b" ").decode(errors="replace")


def proc_io_counters(pid):
    values = {}
    for line in Path(f"/proc/{pid}/io").read_text().splitlines():
        key, value = line.split(":", 1)
        if key in PROC_IO_FIELDS:
            if key in values:
                raise ValueError("duplicate process I/O counter")
            values[key] = int(value)
    if set(values) != set(PROC_IO_FIELDS) or any(value < 0 for value in values.values()):
        raise ValueError("missing or negative process I/O counter")
    return values


def process_group_members(pgid):
    members = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            identity = proc_identity(int(entry.name))
        except (FileNotFoundError, ProcessLookupError, ValueError, IndexError):
            continue
        if identity["pgrp"] == pgid:
            members.append(identity["pid"])
    return members


NETWORK_STAT_FIELDS = (
    "rx_bytes",
    "tx_bytes",
    "rx_packets",
    "tx_packets",
    "rx_dropped",
    "tx_dropped",
    "rx_errors",
    "tx_errors",
)


def interface_counters(name, statistics_root=Path("/sys/class/net")):
    """Read one interface's host-wide counters without invoking a shell."""
    if not name or "/" in name or name in (".", ".."):
        raise ValueError("network interface must be a simple local interface name")
    root = Path(statistics_root) / name / "statistics"
    return {field: int((root / field).read_text().strip()) for field in NETWORK_STAT_FIELDS}


class InterfaceSampler:
    """Measure a host interface only; counters are not per process or payload."""
    def __init__(self, name, statistics_root=Path("/sys/class/net")):
        self.name = name
        self.statistics_root = statistics_root
        self.started = time.monotonic()
        self.before = None
        self.error = None
        try:
            self.before = interface_counters(name, statistics_root)
        except (OSError, ValueError) as exc:
            self.error = repr(exc)

    def finish(self):
        elapsed = time.monotonic() - self.started
        result = {
            "status": "observed" if self.before is not None and self.error is None else "unavailable",
            "interface": self.name,
            "scope": (
                "host-wide /sys/class/net counters; includes unrelated traffic, and loopback "
                "counts each packet in both rx and tx. This is not application payload throughput."
            ),
            "elapsed_seconds": round(elapsed, 6),
        }
        if self.error is not None:
            result["error"] = self.error
            return result
        try:
            after = interface_counters(self.name, self.statistics_root)
        except (OSError, ValueError) as exc:
            result.update(status="unavailable", error=repr(exc))
            return result
        for field in NETWORK_STAT_FIELDS:
            result[field] = max(0, int(after[field]) - int(self.before[field]))
        result["rx_plus_tx_bytes"] = result["rx_bytes"] + result["tx_bytes"]
        if elapsed > 0:
            result["rx_MiB_per_second"] = round(result["rx_bytes"] / (1 << 20) / elapsed, 6)
            result["tx_MiB_per_second"] = round(result["tx_bytes"] / (1 << 20) / elapsed, 6)
            result["rx_plus_tx_MiB_per_second"] = round(
                result["rx_plus_tx_bytes"] / (1 << 20) / elapsed, 6
            )
        return result


class OwnedProcess:
    def __init__(self, name, argv, root, env, record_command=None, role="other"):
        self.name = name
        self.role = role
        self.root = Path(root)
        self.log_path = self.root / f"{name}.log"
        self.log = open(self.log_path, "ab", buffering=0)
        self.recorded_argv = list(record_command or argv)
        self.process = subprocess.Popen(
            [str(value) for value in argv],
            stdin=subprocess.DEVNULL,
            stdout=self.log,
            stderr=subprocess.STDOUT,
            env=env,
            start_new_session=True,
        )
        identity = proc_identity(self.process.pid)
        if identity["pgrp"] != self.process.pid:
            raise RuntimeError(f"{name}: process group was not established")
        self.pid = self.process.pid
        self.pgid = identity["pgrp"]
        self.starttime = identity["starttime"]

    def poll(self):
        return self.process.poll()

    def verify_owned(self):
        try:
            identity = proc_identity(self.pid)
        except FileNotFoundError:
            return False
        if identity["starttime"] != self.starttime or identity["pgrp"] != self.pgid:
            raise RuntimeError(f"{self.name}: PID identity changed; refusing signal")
        if str(self.root) not in proc_cmdline(self.pid) and str(self.root) not in self.recorded_argv:
            raise RuntimeError(f"{self.name}: cmdline no longer belongs to this runner")
        return True

    def terminate(self):
        try:
            if self.poll() is None:
                if self.verify_owned():
                    os.killpg(self.pgid, signal.SIGTERM)
                try:
                    self.process.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    if self.verify_owned():
                        os.killpg(self.pgid, signal.SIGKILL)
                    self.process.wait(timeout=10)
        finally:
            if not self.log.closed:
                self.log.close()
        return self.process.returncode

    def still_alive_owned(self):
        try:
            identity = proc_identity(self.pid)
        except FileNotFoundError:
            return False
        return identity["starttime"] == self.starttime and identity["pgrp"] == self.pgid

    def owned_group_members(self):
        return process_group_members(self.pgid)


class ProcSampler:
    """Bounded first/last observations, bound to runner-owned process identities.

    This is neither a full process-lifetime counter nor an exact workload
    window: a worker reaped before the final sample can lose its tail. RSS is
    the sum of per-process peaks, not a simultaneous aggregate peak.
    """
    def __init__(self, processes):
        self.processes = list(processes)
        if len(self.processes) > MAX_SAMPLED_PROCESSES:
            raise ValueError("process sampling budget exceeded")
        self.pids = [p.pid for p in self.processes]
        if len(set(self.pids)) != len(self.pids):
            raise ValueError("duplicate sampled PID")
        self.rows = {}
        self.quarantined = set()
        for process in self.processes:
            if any(type(value) is not int or value <= 0
                   for value in (process.pid, process.pgid, process.starttime)):
                raise ValueError("invalid owned process identity")
            self.rows[process.pid] = {
                "name": str(process.name), "role": str(process.role),
                "pid": process.pid, "pgid": process.pgid,
                "starttime_ticks": process.starttime,
                "status": "unavailable", "samples": 0, "errors": {},
                "cpu": {"status": "unavailable", "samples": 0,
                        "first_ticks": None, "last_ticks": None,
                        "first_observation": None, "last_observation": None,
                        "delta_ticks": None, "seconds": None},
                "rss_peak_bytes": 0,
                "io": {"status": "unavailable", "samples": 0,
                       "first": None, "last": None, "delta": None},
            }
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)
        now = time.monotonic()
        for pid in self.pids:
            self._sample(pid, now)

    def _sample(self, pid, now):
        if pid in self.quarantined:
            return
        row = self.rows[pid]

        def error(reason):
            row["errors"][reason] = row["errors"].get(reason, 0) + 1
            row["status"] = "partial"

        def matches(item):
            if (item["starttime"] == row["starttime_ticks"]
                    and item["pgrp"] == row["pgid"] and item["pid"] == pid):
                return True
            error("identity_changed")
            self.quarantined.add(pid)
            return False

        stat_from = time.monotonic_ns()
        try:
            item = proc_identity(pid)
        except (OSError, ValueError, IndexError):
            error("stat_unavailable")
            return
        if not matches(item):
            return
        stat_to = time.monotonic_ns()
        observed_from = time.monotonic_ns()
        current_io = None
        try:
            current_io = proc_io_counters(pid)
        except (OSError, ValueError):
            error("io_unavailable")
        observed_to = time.monotonic_ns()
        try:
            after = proc_identity(pid)
        except (OSError, ValueError, IndexError):
            error("stat_after_io_unavailable")
            return
        if not matches(after):
            return
        # Publish only after both identity checks; no counter from a reused
        # PID can be attached to an earlier process's baseline.
        row["samples"] += 1
        if not row["errors"]:
            row["status"] = "observed"
        cpu = row["cpu"]
        ticks = item["utime"] + item["stime"]
        cpu["samples"] += 1
        if cpu["first_ticks"] is None:
            cpu["first_ticks"] = ticks
            cpu["first_observation"] = {"observed_from_ns": stat_from, "observed_to_ns": stat_to}
        elif ticks < cpu["last_ticks"]:
            cpu["status"] = "counter_regression"
            error("cpu_counter_regression")
        cpu["last_ticks"] = ticks
        cpu["last_observation"] = {"observed_from_ns": stat_from, "observed_to_ns": stat_to}
        if cpu["status"] != "counter_regression":
            cpu["status"] = "single_sample" if cpu["samples"] == 1 else "observed"
            cpu["delta_ticks"] = ticks - cpu["first_ticks"]
            cpu["seconds"] = cpu["delta_ticks"] / CLK_TCK
        else:
            cpu["delta_ticks"] = cpu["seconds"] = None
        row["rss_peak_bytes"] = max(row["rss_peak_bytes"], item["rss_bytes"])
        if current_io is not None:
            io = row["io"]
            snapshot = {"observed_from_ns": observed_from, "observed_to_ns": observed_to,
                        "counters": current_io}
            io["samples"] += 1
            if io["first"] is None:
                io["first"] = snapshot
            elif any(current_io[key] < io["last"]["counters"][key] for key in PROC_IO_FIELDS):
                io["status"] = "counter_regression"
                error("io_counter_regression")
            io["last"] = snapshot
            if io["status"] != "counter_regression":
                io["status"] = "single_sample" if io["samples"] == 1 else "observed"
                io["delta"] = {key: current_io[key] - io["first"]["counters"][key]
                               for key in PROC_IO_FIELDS}
            else:
                io["delta"] = None

    def _run(self):
        while not self.stop_event.wait(0.2):
            now = time.monotonic()
            for pid in self.pids:
                self._sample(pid, now)

    def start(self):
        self.thread.start()
        return self

    def finish(self):
        self.stop_event.set()
        self.thread.join(timeout=2)
        if self.thread.is_alive():
            raise RuntimeError("process sampler did not stop; refusing concurrent summary")
        now = time.monotonic()
        for pid in self.pids:
            self._sample(pid, now)
        rows = list(self.rows.values())
        observed_io = [row["io"]["delta"] for row in rows if row["io"]["delta"] is not None]
        return {
            "cpu_seconds": sum(row["cpu"]["delta_ticks"] or 0 for row in rows) / CLK_TCK,
            "rss_peak_sum_bytes": sum(row["rss_peak_bytes"] for row in rows),
            "sampled_processes": sum(row["samples"] > 0 for row in rows),
            "sample_interval_ms": 200,
            **{key: sum(delta[key] for delta in observed_io) for key in PROC_IO_FIELDS},
            "processes_version": 1,
            "clock_ticks_per_second": CLK_TCK,
            "processes": rows,
            "io_observed_processes": len(observed_io),
            "io_unavailable_processes": sum(row["io"]["samples"] == 0 for row in rows),
            "io_regressed_processes": sum(row["io"]["status"] == "counter_regression" for row in rows),
            "cpu_regressed_processes": sum(row["cpu"]["status"] == "counter_regression" for row in rows),
            "io_coverage": "sampled_observations_only",
            "processes_scope": (
                "Explicit owned identities only; per-process first/last observations, not exact stage or "
                "lifetime bounds. Reaped workers may lose their tail. Missing/regressed counters are "
                "excluded from numeric totals; see rows. RSS sums individual peaks. Linux /proc io "
                "counters are not physical-device traffic; rchar/wchar include non-storage I/O."
            ),
        }


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def publish_process_resources(resources, path):
    """Keep fixed-size stage references instead of duplicating all PID rows.

    The runner retains its owned work/results directories after stopping the
    cluster. Report consumers can hash and reopen this sidecar independently.
    """
    result = dict(resources)
    processes = result.pop("processes")
    body = (json.dumps({"version": 1,
                       "clock_ticks_per_second": result["clock_ticks_per_second"],
                       "processes": processes}, sort_keys=True, indent=2) + "\n").encode()
    path = Path(path).absolute()
    write_bytes_atomic(path, body)
    result["processes_file"] = {
        "version": 1, "path": str(path), "bytes": len(body),
        "sha256": hashlib.sha256(body).hexdigest(), "rows": len(processes),
    }
    return result


def write_bytes_atomic(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def finalize_artifacts(report, report_path, summary_path, manifest_path, compact):
    """Write report, summary and manifest with deterministic byte-level links."""
    report_bytes = (json.dumps(report, indent=2, sort_keys=True) + "\n").encode()
    write_bytes_atomic(report_path, report_bytes)
    summary = compact(report)
    summary["report_artifact"] = {
        "path": str(report_path),
        "bytes": len(report_bytes),
        "sha256": hashlib.sha256(report_bytes).hexdigest(),
    }
    summary["artifact_manifest_path"] = str(manifest_path)
    summary_bytes = (json.dumps(summary, indent=2, sort_keys=True) + "\n").encode()
    write_bytes_atomic(summary_path, summary_bytes)
    manifest = {
        "version": 1,
        "report": {
            "path": str(report_path), "bytes": len(report_bytes),
            "sha256": hashlib.sha256(report_bytes).hexdigest(),
        },
        "summary": {
            "path": str(summary_path), "bytes": len(summary_bytes),
            "sha256": hashlib.sha256(summary_bytes).hexdigest(),
        },
    }
    manifest_bytes = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
    write_bytes_atomic(manifest_path, manifest_bytes)
    return manifest


def read_mem_total():
    values = {}
    for line in Path("/proc/meminfo").read_text().splitlines():
        key, rest = line.split(":", 1)
        values[key] = rest.strip()
    return values.get("MemTotal", "unknown")


def cpu_description():
    models = []
    sockets = 0
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.startswith("model name"):
            value = line.split(":", 1)[1].strip()
            if value not in models:
                models.append(value)
        if line.startswith("physical id"):
            sockets = max(sockets, int(line.split(":", 1)[1]) + 1)
    return {"models": models, "logical_cpus": os.cpu_count(), "physical_sockets_seen": sockets}


def directory_usage(path):
    files = 0
    apparent = 0
    allocated = 0
    path = Path(path)
    if not path.exists():
        return {"files": 0, "apparent_bytes": 0, "allocated_bytes": 0}
    for base, _, names in os.walk(path):
        for name in names:
            try:
                info = os.lstat(Path(base) / name)
            except FileNotFoundError:
                continue
            if not os.path.isfile(Path(base) / name):
                continue
            files += 1
            apparent += info.st_size
            allocated += info.st_blocks * 512
    return {"files": files, "apparent_bytes": apparent, "allocated_bytes": allocated}


def backend_relative_files(root):
    root = Path(root)
    if not root.exists():
        return set()
    return {str(path.relative_to(root)) for path in root.rglob("*") if path.is_file()}


def hash_replicated_file(root, relative, cache):
    key = (str(root), relative)
    if key not in cache:
        cache[key] = sha256_file(Path(root) / relative)
    return cache[key]


def percentile_from_buckets(histogram, percent):
    counts = {int(key): int(value) for key, value in histogram.items()}
    total = sum(counts.values())
    if total == 0:
        return None
    rank = max(1, (total * percent + 99) // 100)
    seen = 0
    for upper in sorted(counts):
        seen += counts[upper]
        if seen >= rank:
            return upper
    return max(counts)


def exact_percentile(values, percent):
    ordered = sorted(int(value) for value in values)
    if not ordered:
        return None
    rank = max(1, (len(ordered) * percent + 99) // 100)
    return ordered[min(rank, len(ordered)) - 1]


def measurement_semantics(action, effective_seconds, pages, entries):
    is_list = action == "list"
    return {
        "throughput_unit": "entries_per_second" if is_list else "operations_per_second",
        "latency_unit": "directory_page" if is_list else "operation",
        "pages_per_second": round(pages / effective_seconds, 3) if is_list and effective_seconds > 0 else None,
        "entries_per_page": round(entries / pages, 3) if is_list and pages else None,
        "comparison_class": "ordered_observed_only",
        "dataset_reuse": action in {"random_write", "append", "rename", "cas_rename"},
        "setup_barrier": (
            "all writers publish setup-ready after every Create/Write/Sync(false) and wait for the "
            "worker-0 go marker before the first timed Sync(true)"
            if action == "sync" else None
        ),
    }


def object_limit_resolution(files_high_water, directories_high_water, entries_high_water):
    reached = files_high_water == MAX_OBJECTS and directories_high_water == 0 and entries_high_water == MAX_OBJECTS
    return (
        "Regular files, benchmark-created directories, total namespace entries, and measured operation "
        "records are separately enforced at <=1,000,000. The volume-root inode is excluded from these "
        "named-entry counters. Physical RF3 object files and cumulative RPCs are diagnostics, not cap "
        "domains. This run observed "
        f"files_high_water={files_high_water}, directories_high_water={directories_high_water}, "
        f"namespace_entries_high_water={entries_high_water}. "
        + ("The flat 1,000,000-file cap-scale condition was reached."
           if reached else "This profile did not reach the flat 1M cap-scale condition.")
    )


class Stage:
    def __init__(self, key, result):
        self.key = key
        self.result = result


class Benchmark:
    def __init__(self, args):
        self.args = args
        self.repo = Path(args.source_root).resolve()
        self.binary = Path(args.binary).resolve()
        self.work_root = validate_work_root(args.work_root)
        self.work = Path(tempfile.mkdtemp(prefix="cpfs-multiwriter-benchmark-", dir=self.work_root))
        self.home = self.work / "home"
        self.config_root = self.home / ".compactfs"
        self.credentials = self.work / "credentials"
        self.empty = self.work / "empty.toml"
        self.client = self.work / "compactfs-multiwriter-client"
        self.fuse_writer = self.work / "compactfs-fuse-writer"
        self.env = os.environ.copy()
        self.env.update({"HOME": str(self.home), "GOWORK": "off", "CGO_ENABLED": "0"})
        # HOME/GOCACHE isolation must not force every run to repopulate the
        # module cache from the network. Resolve the parent module cache before
        # replacing HOME and reuse that existing content read-only.
        self.module_cache = self.env.get("GOMODCACHE")
        if not self.module_cache:
            result = subprocess.run(
                ["go", "env", "GOMODCACHE"], cwd=self.repo,
                env=os.environ.copy(), capture_output=True, text=True, timeout=30,
            )
            if result.returncode == 0:
                self.module_cache = result.stdout.strip()
        if self.module_cache and Path(self.module_cache).is_dir():
            self.env["GOMODCACHE"] = self.module_cache
        self.owned = []
        self.ports = set()
        self.roles = {}
        self.stages = []
        self.plan = []
        self.plan_accepted = False
        self.checks = []
        self.rf3_verified = []
        self.skips = []
        self.usage_snapshots = []
        self.logical_written_bytes = 0
        self.data_payload_bytes_written = 0
        self.namespace_files_live = 0
        self.namespace_directories_live = 0
        self.namespace_entries_live = 0
        self.namespace_files_high_water = 0
        self.namespace_directories_high_water = 0
        self.namespace_entries_high_water = 0
        self.backend_object_files_peak = 0
        self.max_measured_operations_per_stage = 0
        self.max_requested_operations_per_stage = 0
        self.total_measured_operations = 0
        self.total_setup_operations = 0
        self.startup_commands = []
        self.one_shot_commands = []
        self.startup_processes = []
        self.writer_process_count = 0
        self.configuration = {}
        self.discovery = None
        self.raft_readiness = None
        self.cleanup = None
        self.storage_usage = None
        self.mesh_key = secrets.token_hex(24)
        self.args_stage_timeout = args.stage_timeout

    def port(self):
        while True:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                value = sock.getsockname()[1]
            if value not in self.ports:
                self.ports.add(value)
                return value

    def command(self, argv):
        return [str(self.binary)] + [str(value) for value in argv]

    def remaining_budget(self):
        if not hasattr(self, "deadline"):
            return self.args_stage_timeout
        return self.deadline - time.monotonic()

    def resource_estimate(self):
        if self.args.profile == "oldcmp":
            scale = int(self.args.compare_scale)
            payload = int(self.args.compare_payload_bytes)
            appended = int(self.args.compare_append_bytes)
            # The metadata seed, mutable create/rename/delete set, data seed,
            # overwrite version, append extension and new-write set coexist until
            # final setup cleanup.
            logical = scale * (payload + appended + payload + payload)
            metadata = max(64 << 20, scale * 768)
        elif self.args.profile == "smoke":
            logical = 512 << 20
            metadata = 1 << 30
        elif self.args.profile == "cap1m":
            # One flat million-file namespace plus replicated Raft metadata.
            # A small shared-range correctness workload is created and removed
            # before the cap seed; its physical objects are not namespace files.
            logical = 1 << 30
            metadata = 32 << 30
        elif self.args.profile == "evidence":
            # Preserve the existing baseline reserve. Larger configured payloads
            # must also reserve their additional logical bytes across every
            # seeded/rewritten/new file, append, and sync setup operation.
            logical = 5 << 30
            matrix = EVIDENCE_MATRIX
            data_ops = sum(matrix["data_scales_all_concurrency"]) * (1 + 2 * len(matrix["all_concurrency"]))
            data_ops += matrix["data_large_read_scale"]
            data_ops += sum(min(scale, matrix["sync_operation_cap"]) * len(concurrencies)
                            for scale, concurrencies in matrix["sync_cells"].items())
            append_ops = sum(matrix["data_scales_all_concurrency"]) * len(matrix["all_concurrency"])
            logical += max(0, self.args.data_payload_bytes - DEFAULT_DATA_PAYLOAD_BYTES) * data_ops
            logical += max(0, self.args.append_payload_bytes - DEFAULT_APPEND_PAYLOAD_BYTES) * append_ops
            metadata = 6 << 30
        elif self.args.profile == "batchcmp":
            # Diagnostic same-host A/B: two 4 KiB classes plus full readback.
            # The bounded matrix scales to 10,000 files per branch; a new work
            # root is allocated for every invocation and /data1 is never used.
            logical = 2 << 30
            metadata = 2 << 30
        elif self.args.profile == "coalesce":
            # Four generations of 4 KiB bodies plus readback on one fresh RF3
            # cluster; the 100 GiB floor still bounds the work root.
            logical = max(64 << 20, 2 * 4 * self.coalesce_file_count() << 12)
            metadata = 256 << 20
        elif self.args.profile == "writepath":
            # Two generations of 4 KiB bodies (c=1 and c=8) plus full readback.
            logical = max(64 << 20, 2 * self.writepath_file_count() << 12)
            metadata = 512 << 20
        elif self.args.profile == "fuse":
            # Four 1,000-file generations of 4 KiB bodies written by independent
            # POSIX processes through one kernel FUSE mount, plus readback.
            logical = 64 << 20
            metadata = 256 << 20
        elif self.args.profile == "mixed":
            # One mixed-generation of independent SDK and kernel-FUSE writers,
            # followed by full readback through both client shapes.
            logical = max(64 << 20, self.mixed_file_count() << 12)
            metadata = 512 << 20
        else:
            # The broader full matrix retains larger mutable/96k chunk data and
            # adds 1M create/delete workloads; reserve for >4x RF3/object overhead.
            logical = 40 << 30
            matrix = FULL_MATRIX
            data_scales = list(matrix["data_scales"])
            if matrix["large_data_scale"]:
                data_scales.append(matrix["large_data_scale"])
            data_ops = 0
            append_ops = 0
            for scale in data_scales:
                cells = 1 if scale == matrix["large_data_scale"] else len(matrix["all_concurrency"])
                data_ops += scale * (1 + 2 * cells)
                append_ops += scale * cells
            data_ops += 128 * (len(matrix["all_concurrency"]) + 2 + 1)
            logical += max(0, self.args.data_payload_bytes - DEFAULT_DATA_PAYLOAD_BYTES) * data_ops
            logical += max(0, self.args.append_payload_bytes - DEFAULT_APPEND_PAYLOAD_BYTES) * append_ops
            metadata = 30 << 30
        backend_reserve = logical * 4
        required = metadata + backend_reserve + (10 << 30)
        required_gib = max(self.args.min_free_gib, required / (1 << 30))
        free = shutil.disk_usage(self.work_root).free
        return {
            "profile": self.args.profile,
            "estimated_logical_data_bytes": logical,
            "estimated_metadata_bytes": metadata,
            "estimate_scope": "heuristic baseline plus positive configured-payload growth; not a physical-space guarantee",
            "backend_multiplier": 4,
            "headroom_bytes": 10 << 30,
            "required_free_bytes": int(required_gib * (1 << 30)),
            "free_bytes_before": free,
            "accepted": free >= required_gib * (1 << 30),
        }

    def recorded(self, argv):
        redacted = ["<mesh-key>" if str(value) == self.mesh_key else str(value) for value in argv]
        return redacted

    def start(self, name, argv, cwd=None, env=None, role="other"):
        process = OwnedProcess(
            name,
            self.command(argv),
            self.work,
            env or self.env,
            record_command=self.recorded(self.command(argv)),
            role=role,
        )
        self.owned.append(process)
        self.startup_processes.append(process)
        self.startup_commands.append(process.recorded_argv)
        return process

    def run_command(self, argv, timeout=180, env=None):
        recorded = self.recorded(self.command(argv))
        self.one_shot_commands.append(recorded)
        result = subprocess.run(
            self.command(argv),
            cwd=self.repo,
            env=env or self.env,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        if result.returncode:
            raise RuntimeError(f"owned command failed {recorded}: {result.stderr[-4000:]}")
        return result

    def run_go(self, argv, timeout=180):
        result = subprocess.run(
            ["go", *[str(value) for value in argv]], cwd=self.repo, env=self.env,
            capture_output=True, text=True, timeout=timeout,
        )
        if result.returncode:
            raise RuntimeError(f"go command failed: {argv}: {result.stderr[-4000:]}")
        return result

    def assert_clean_source(self):
        top = subprocess.run(
            ["git", "rev-parse", "--show-toplevel"], cwd=self.repo, capture_output=True, text=True, check=True
        ).stdout.strip()
        if Path(top).resolve() != self.repo:
            raise RuntimeError(f"--source-root must be the repository root: {self.repo} != {top}")
        if not self.args.allow_dirty_source:
            status = subprocess.run(
                ["git", "status", "--porcelain"], cwd=self.repo, capture_output=True, text=True, check=True
            ).stdout.strip()
            if status:
                raise RuntimeError("benchmark binary source tree is dirty; use a clean detached worktree")
        self.git_commit = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=self.repo, capture_output=True, text=True, check=True
        ).stdout.strip()
        self.git_status = subprocess.run(
            ["git", "status", "--porcelain"], cwd=self.repo, capture_output=True, text=True, check=True
        ).stdout.strip().splitlines()
        self.git_parent_commit = subprocess.run(
            ["git", "rev-parse", "HEAD^"], cwd=self.repo, capture_output=True, text=True, check=True
        ).stdout.strip()
        tracked = subprocess.run(
            ["git", "ls-files", "--error-unmatch", "scripts/benchmark-multiwriter.py",
             "scripts/benchmark-multiwriter-client.go", "scripts/fuse-writer.go"], cwd=self.repo, capture_output=True, text=True
        )
        self.harness_tracked = tracked.returncode == 0
        if not self.args.allow_dirty_source and not self.harness_tracked:
            raise RuntimeError("benchmark harness is not committed in the source tree")
        tracked_harness = self.repo / "scripts" / "benchmark-multiwriter.py"
        executing_harness = Path(__file__).resolve()
        self.harness_sha256 = sha256_file(executing_harness)
        self.tracked_harness_sha256 = sha256_file(tracked_harness)
        if not self.args.allow_dirty_source and self.harness_sha256 != self.tracked_harness_sha256:
            raise RuntimeError("executing harness differs from the clean tracked source tree")

    def build(self):
        if self.args.profile in ("evidence", "full", "cap1m", "oldcmp", "coalesce", "writepath", "fuse", "mixed") and not self.args.build_binary:
            raise RuntimeError("evidence/full/cap1m/oldcmp/coalesce/writepath/fuse/mixed runs require --build-binary from the clean source tree")
        self.binary_built_by_runner = bool(self.args.build_binary)
        if self.args.build_binary:
            self.binary.parent.mkdir(parents=True, exist_ok=True)
            self.run_go(["build", "-trimpath", "-o", str(self.binary), "."], timeout=300)
        if not self.binary.is_file():
            raise RuntimeError(f"binary does not exist: {self.binary}")
        source = self.repo / "scripts" / "benchmark-multiwriter-client.go"
        self.run_go(["build", "-trimpath", "-o", str(self.client), str(source)], timeout=180)
        self.run_go(["build", "-trimpath", "-o", str(self.fuse_writer), str(self.repo / "scripts" / "fuse-writer.go")], timeout=180)

    def initialise_files(self):
        self.home.mkdir(parents=True, exist_ok=True)
        self.config_root.mkdir(parents=True, exist_ok=True)
        for name in ("config.toml", "gateway.toml", "auth.toml", "meta.toml", "data.toml"):
            (self.config_root / name).write_text("")
        self.empty.write_text("")
        (self.work / "owner").write_text("benchmark-multiwriter.py\n")

    def environment_report(self):
        disk = shutil.disk_usage(self.work_root)
        load_average = Path("/proc/loadavg").read_text().strip()
        return {
            "hostname": socket.gethostname(),
            "os": platform.platform(),
            "kernel": platform.release(),
            "cpu": cpu_description(),
            "memory_total": read_mem_total(),
            "work_root": str(self.work_root),
            "work_root_free_bytes": disk.free,
            "python": sys.version,
            "go": self.run_go(["version"], timeout=30).stdout.strip(),
            "gomodcache": self.module_cache,
            "git_commit": self.git_commit,
            "git_parent_commit": self.git_parent_commit,
            "git_status_clean": not self.git_status,
            "harness_tracked": self.harness_tracked,
            "harness_sha256": self.harness_sha256,
            "tracked_harness_sha256": self.tracked_harness_sha256,
            "source_root": str(self.repo),
            "binary": str(self.binary),
            "binary_sha256": sha256_file(self.binary),
            "binary_built_by_runner": self.binary_built_by_runner,
            "client": str(self.client),
            "client_sha256": sha256_file(self.client),
            "client_source_sha256": sha256_file(self.repo / "scripts" / "benchmark-multiwriter-client.go"),
            "fuse_writer": str(self.fuse_writer),
            "fuse_writer_sha256": sha256_file(self.fuse_writer),
            "fuse_writer_source_sha256": sha256_file(self.repo / "scripts" / "fuse-writer.go"),
            "binary_module": self.run_go(["version", "-m", str(self.binary)], timeout=30).stdout,
            "build": "CGO_ENABLED=0 GOWORK=off go build -trimpath",
            "load_average_start": load_average,
            "topology": (
                "single shared host, loopback TCP, one Gateway + independent Auth + 3 Meta Raft voters + "
                "3 independent RF3 Data processes + one kernel FUSE mount process + independent POSIX writers"
                if self.args.profile == "fuse" else
                "single shared host, loopback TCP, one Gateway + independent Auth + 3 Meta Raft voters + "
                "3 independent RF3 Data processes + one kernel FUSE mount and simultaneous independent SDK/FUSE writers"
                if self.args.profile == "mixed" else
                "single shared host, loopback TCP, one Gateway + independent Auth + 3 Meta Raft voters + "
                "3 independent RF3 Data processes + independent writer processes"
            ),
            "codec": (
                "raw SDK/FUSE bodies; no codec flag is set on the product processes"
                if self.args.profile == "mixed" else
                "product default configuration (no codec flag set)" if self.args.profile == "fuse" else "raw"
            ),
            "sync": (
                "simultaneous lanes: independent SDK processes use CreateDataWriteClose with RF3 backend commit, "
                "explicit File.Sync(true), durable_closed and full SDK readback; separate POSIX processes use "
                "O_EXCL/Write/fsync/close through one kernel FUSE mount with full FUSE readback. Both lanes are "
                "released by one shared start marker and the measured window must overlap."
                if self.args.profile == "mixed" else
                "separated POSIX O_EXCL create / Write / fsync / close through one mount daemon; every file "
                "is explicitly fsynced before close, ordinary POSIX errors are reported, and full readback "
                "follows the measured window; no SDK whole-file or durable_closed claim"
                if self.args.profile == "fuse" else
                "strict metadata reads; data route proxy; Write uses RF3 backend commit plus explicit File.Sync(true)"
            ),
            "pprof": {
                "enabled": bool(self.args.pprof),
                "runtime_block_mutex": bool(getattr(self.args, "pprof_runtime", False)),
                "scope": (
                    "loopback-only Go runtime profiles on every Meta and Data process plus the real FUSE mount"
                    if self.args.mount_pprof_listen else
                    "loopback-only Go runtime profiles on every Meta and Data process"
                ),
                "warning": (
                    "diagnostic only: sampling perturbs measured latency; not a performance qualification"
                    if self.args.pprof or self.args.mount_pprof_listen else "disabled; no profiling listener opened"
                ),
            },
            "mount_pprof_listen": self.args.mount_pprof_listen,
        }

    def start_cluster(self):
        gw_port = self.port()
        self.gateway = f"http://127.0.0.1:{gw_port}"
        gateway = self.start(
            "gateway",
            ["-gw", self.gateway, "gw", "-c", self.empty, "--host", "127.0.0.1", "--port", gw_port,
             "--advertise", self.gateway, "--region", "benchmark", "--mesh-key", self.mesh_key],
            role="gateway",
        )
        wait_until("gateway health", lambda: http_ok(self.gateway + "/healthz"), (gateway,), 30)
        members = ",".join(
            f"meta-{i}@{self.gateway}/v1/services/meta/meta-{i}@1@{120 - i * 20}" for i in range(1, 4)
        )
        self.run_command(
            ["server", "init", "-c", self.empty, "--directory", self.credentials, "--data-nodes", "3",
             "--compute-nodes", "0", "--meta-server", self.gateway, "--meta-raft-members", members],
            timeout=120,
        )
        auth_cfg = json.loads((self.credentials / "auth.json").read_text())
        meta_cfg = json.loads((self.credentials / "meta-1.json").read_text())
        meta_members = meta_cfg.get("consensus", {}).get("members", [])
        if len(meta_members) != 3:
            raise RuntimeError("server init did not create exactly three Meta voters")
        self.auth_port = self.port()
        auth = self.start(
            "auth",
            ["-gw", self.gateway, "auth", "-c", self.empty, "--cluster-config", self.credentials / "auth.json",
             "--host", "127.0.0.1", "--port", self.auth_port, "--advertise", f"http://127.0.0.1:{self.auth_port}",
             "--state", self.work / "auth" / "state.db", "--mesh-key", self.mesh_key],
            role="auth",
        )
        wait_until("auth health", lambda: http_ok(f"http://127.0.0.1:{self.auth_port}/healthz"), (auth,), 60)
        self.meta_ports = [self.port() for _ in range(3)]
        self.meta_pprof_ports = []
        self.meta_routes = [f"{self.gateway}/v1/services/meta/meta-{i}" for i in range(1, 4)]
        self.metas = []
        for i in range(3):
            directory = self.work / f"meta-{i+1}"
            directory.mkdir()
            argv = [
                "-gw", self.gateway, "server", "meta", "-c", self.empty,
                "--cluster-config", self.credentials / f"meta-{i+1}.json",
                "--listen", f"127.0.0.1:{self.meta_ports[i]}",
                "--advertise", f"http://127.0.0.1:{self.meta_ports[i]}",
                "--metadata", directory / "namespace.db", "--cluster-index", directory / "placement.db",
                "--authority-directory", directory / "authority", "--external-auth", "--auth-server", self.gateway,
                "--mesh-key", self.mesh_key, "--node-lease", "30s", "--maintenance-interval", "0",
                "--metadata-engine", "bbolt", "--cache", "", "--writeback=false", "--metadata-backup=false",
                "--codec", "raw", "--worker-mode", "local", "--chunk-size", "1MiB",
                "--read-cache-bytes", "0", "--read-ahead", "0", "--sync-mode", "backend",
                "--data-volume-bytes", "32MiB", "--data-volume-objects", "64", "--data-volume-slots", "64",
            ]
            if self.args.pprof:
                port = self.port()
                self.meta_pprof_ports.append(port)
                argv.extend(["--pprof-listen", f"127.0.0.1:{port}"])
                if self.args.pprof_runtime:
                    argv.extend(["--pprof-block", "--pprof-mutex"])
            if self.args.profile == "writepath":
                argv.extend(self.writepath_meta_group_commit_args())
                argv.extend(self.writepath_meta_deferred_native_wal_args())
            if self.args.profile in PUBLISH_CLOSE_PROFILES:
                argv.extend(self.meta_publish_close_coalesce_args())
            process = self.start(f"meta-{i+1}", argv, role="meta")
            self.metas.append(process)
        self.data_ports = [self.port() for _ in range(3)]
        self.data_pprof_ports = []
        self.datas = []
        for i in range(3):
            directory = self.work / f"data-{i+1}"
            directory.mkdir()
            argv = [
                "-gw", self.gateway, "server", "data", "-c", self.empty,
                "--cluster-config", self.credentials / f"data-{i+1}.json",
                "--listen", f"127.0.0.1:{self.data_ports[i]}",
                "--advertise", f"http://127.0.0.1:{self.data_ports[i]}",
                "--directory", directory, "--heartbeat", "2s", "--mesh-key", self.mesh_key,
                "--request-timeout", "2m",
            ]
            if self.args.pprof:
                port = self.port()
                self.data_pprof_ports.append(port)
                argv.extend(["--pprof-listen", f"127.0.0.1:{port}"])
                if self.args.pprof_runtime:
                    argv.extend(["--pprof-block", "--pprof-mutex"])
            process = self.start(f"data-{i+1}", argv, role="data")
            self.datas.append(process)
        if self.args.pprof:
            eprint(
                "pprof diagnostic listeners: "
                f"meta={','.join(str(port) for port in self.meta_pprof_ports)} "
                f"data={','.join(str(port) for port in self.data_pprof_ports)}"
            )

        def discover():
            return read_json_url(
                self.gateway + "/v1/gateway/discover",
                headers={"X-Cpfs-Mesh-Key": self.mesh_key},
            )

        wait_until(
            "service discovery",
            lambda: all(
                sum(1 for service in discover()["services"] if service.get("kind") == kind) == count
                for kind, count in (("meta", 3), ("data", 3), ("auth", 1))
            ),
            self.metas + self.datas + [auth], 120,
        )
        wait_until(
            "Meta quorum leader and RF3 readiness",
            lambda: self.leader_ready(),
            self.metas + self.datas, 180,
        )
        self.discovery = discover()
        self.roles = {
            "gateway": self.gateway,
            "auth": f"http://127.0.0.1:{self.auth_port}",
            "meta_listen": self.meta_ports,
            "meta_routes": self.meta_routes,
            "data_listen": self.data_ports,
            "leader": self.leader_index + 1,
        }
        self.configuration = {
            "gateway": {"count": 1, "listen": f"127.0.0.1:{gw_port}", "region": "benchmark"},
            "auth": {
                "count": 1, "independent_process": True, "listen": f"127.0.0.1:{self.auth_port}",
                "raft_members_seen_in_generated_config": len(auth_cfg.get("consensus", {}).get("members", [])),
            },
            "meta": {
                "count": 3,
                "raft_voters": sum(member["weight"] > 0 for member in meta_members),
                "voter_weights": [member["weight"] for member in meta_members],
                "election_priorities": [member["priority"] for member in meta_members],
                "listen": [f"127.0.0.1:{port}" for port in self.meta_ports],
                "metadata_engine": "bbolt",
                "authority_directory": "independent per Meta",
                "maintenance_interval": "0",
            },
            "data": {
                "count": 3,
                "replication_factor": 3,
                "backend": "independent Local object directories",
                "listen": [f"127.0.0.1:{port}" for port in self.data_ports],
                "heartbeat": "2s",
            },
            "network_observation": {
                "interface": self.args.network_interface,
                "source": "/sys/class/net/<interface>/statistics",
                "scope": "host-wide counters; not per-process and not application payload",
                "loopback_accounting": "each packet is counted once as tx and once as rx",
            },
            "storage": {
                "codec": "raw",
                "chunk_size": "1MiB",
                "writeback": False,
                "metadata_backup": False,
                "read_cache_bytes": 0,
                "read_ahead": 0,
                "sync_mode": "backend",
                "data_volume_bytes": "32MiB",
                "data_volume_objects": 64,
                "data_volume_slots": 64,
            },
            "workload_route": "Gateway proxy",
            "writer_processes_per_stage": "one independent Go SDK process per concurrency slot",
            "go_gc_metrics": "writer runtime.MemStats; server Go GC has no benchmark-facing runtime endpoint",
        }
        self.checks.append("three independent Meta processes form an active Raft quorum; all three Data processes are registered and the leader file service is healthy")
        self.usage("after-startup")

    def leader_ready(self):
        statuses = []
        for index, route in enumerate(self.meta_routes):
            try:
                status = read_json_url(route + "/replicaz", timeout=1)
            except (OSError, ValueError):
                continue
            status["benchmark_index"] = index
            statuses.append(status)
        if len(statuses) != 3:
            return False
        leaders = [status for status in statuses if status.get("active") and status.get("role") == "leader"]
        if len(leaders) != 1:
            if len(leaders) > 1:
                raise RuntimeError("multiple active Meta leaders")
            return False
        leader_status = leaders[0]
        leader = int(leader_status["benchmark_index"])
        terms = {status.get("term") for status in statuses}
        leader_ids = {status.get("leader_id") for status in statuses}
        if len(terms) != 1 or len(leader_ids) != 1 or None in terms or "" in leader_ids:
            return False
        if any(not status.get("ready") or not status.get("voting_ready") for status in statuses):
            return False
        if any(int(status.get("benchmark_index", -1)) in (None, -1) for status in statuses):
            return False
        try:
            if not http_ok(self.meta_routes[leader] + "/healthz", timeout=1):
                return False
        except OSError:
            return False
        self.leader_index = leader
        self.raft_readiness = {
            "term": next(iter(terms)),
            "leader_id": next(iter(leader_ids)),
            "meta": [
                {key: status.get(key) for key in (
                    "node_id", "role", "ready", "voting_ready", "active", "term", "leader_id",
                    "last", "committed", "applied", "head_hash",
                )}
                for status in statuses
            ],
        }
        return True

    def usage(self, label):
        roots = [self.work / f"data-{i}" / "objects" for i in range(1, 4)]
        items = [directory_usage(root) for root in roots]
        item = {
            "label": label,
            "time_unix": time.time(),
            "data_backends": items,
            "objects": sum(value["files"] for value in items),
            "apparent_bytes": sum(value["apparent_bytes"] for value in items),
            "allocated_bytes": sum(value["allocated_bytes"] for value in items),
            "logical_write_bytes_at_checkpoint": self.logical_written_bytes,
        }
        self.backend_object_files_peak = max(self.backend_object_files_peak, item["objects"])
        self.usage_snapshots.append(item)
        return item

    def backend_roots(self):
        return [self.work / f"data-{i}" / "objects" for i in range(1, 4)]

    def assert_rf3_replication(self, before, after, label):
        roots = self.backend_roots()
        after_sets = [backend_relative_files(root) for root in after]
        new_sets = [current - prior for prior, current in zip(before, after_sets)]
        if any(not items for items in new_sets) or len(set(map(frozenset, new_sets))) != 1:
            raise RuntimeError(
                f"{label}: RF3 object identities differ across Data backends: "
                f"new_counts={[len(items) for items in new_sets]}"
            )
        cache = {}
        for relative in sorted(new_sets[0]):
            digests = [hash_replicated_file(root, relative, cache) for root in roots]
            if len(set(digests)) != 1:
                raise RuntimeError(f"{label}: replicated object bytes differ for {relative}: {digests}")
        self.checks.append(
            f"{label}: {len(new_sets[0])} new backend object paths and every SHA-256 digest were identical "
            "across three independent Data backends (RF3 object/byte correlation)"
        )
        self.rf3_verified.append({
            "label": label,
            "new_object_count": len(new_sets[0]),
            "method": "set difference across three Data roots, then per-path raw SHA-256 correlation",
        })
        return len(new_sets[0])

    def split(self, total, workers):
        base, remainder = divmod(total, workers)
        pieces = []
        start = 0
        for worker in range(workers):
            count = base + (1 if worker < remainder else 0)
            pieces.append((start, count))
            start += count
        return pieces

    def account_objects(self, action, count, directories=0):
        files_after, directories_after, entries_after = project_namespace(
            action, count, directories, self.namespace_files_live, self.namespace_directories_live
        )
        self.namespace_files_live = files_after
        self.namespace_directories_live = directories_after
        self.namespace_entries_live = entries_after
        self.namespace_files_high_water = max(self.namespace_files_high_water, self.namespace_files_live)
        self.namespace_directories_high_water = max(
            self.namespace_directories_high_water, self.namespace_directories_live
        )
        self.namespace_entries_high_water = max(self.namespace_entries_high_water, self.namespace_entries_live)

    def run_workers(self, key, action, count, workers, dataset=None, prefix=None, payload_bytes=65536, salt=1,
                    sample_every=0, rename_from="f", rename_to="r", path=None, shared_bytes=None,
                    route="proxy", requested=None, setup=False, randomize=False, population=None,
                    flat=False, scale_label=None, batch_k=None, full_readback=False, threads=1):
        if hasattr(self, "deadline") and time.monotonic() >= self.deadline:
            raise RuntimeError(f"{key}: max total wall-time budget exhausted before new stage")
        if action == "write_batch" and batch_k is None:
            raise RuntimeError(f"{key}: write_batch requires an explicit batch_k")
        if batch_k is not None and (action != "write_batch" or type(batch_k) is not int or batch_k < 1 or batch_k > 8):
            raise RuntimeError(f"{key}: batch_k is only valid for write_batch in 1..8")
        if action == "write_batch" and not flat:
            raise RuntimeError(f"{key}: write_batch requires flat placement so one batch shares a parent")
        if full_readback and action != "write":
            raise RuntimeError(f"{key}: full_readback is only valid for write")
        if threads < 1 or threads > 64 or (threads > 1 and action != "write"):
            raise RuntimeError(f"{key}: threads must be 1..64 and only above 1 for write")
        files_count = int(count) * int(batch_k or 1)
        requested_value = int(requested if requested is not None else files_count)
        if count < 0 or files_count > MAX_OBJECTS or int(population or 0) > MAX_OBJECTS:
            raise RuntimeError(f"{key}: count/population exceeds strict {MAX_OBJECTS} object limit")
        if requested_value < 0 or requested_value > MAX_OBJECTS:
            raise RuntimeError(f"{key}: requested operations exceeds strict {MAX_OBJECTS} limit")
        if action == "list" and population is None:
            population = count
        if action == "list" and int(population or 0) < 1:
            raise RuntimeError(f"{key}: list requires its true dataset population")
        directory_delta = 0
        if action in DIRECTORY_CREATING_ACTIONS and not flat:
            directory_delta = min(files_count, 32)
        elif action == "remove_dirs":
            directory_delta = -count
        project_namespace(
            action, files_count, directory_delta, self.namespace_files_live, self.namespace_directories_live
        )
        stage_dir = self.work / "results" / key
        stage_dir.mkdir(parents=True)
        barrier = stage_dir / "barrier"
        barrier.mkdir()
        pieces = self.split(count, workers)
        runs = []
        writer_argv = []
        for worker, (start, worker_count) in enumerate(pieces):
            argv = [
                str(self.client), "-server", self.gateway, "-credentials", str(self.credentials / "client.json"),
                "-route", route, "-action", action, "-worker", str(worker), "-workers", str(workers),
                "-start", str(start), "-count", str(worker_count), "-payload-bytes", str(payload_bytes),
                "-salt", str(salt), "-sample-every", str(sample_every), "-barrier", str(barrier),
                "-result", str(stage_dir / f"worker-{worker}.json"), "-timeout", f"{self.args_stage_timeout}s",
                "-rename-from", rename_from, "-rename-to", rename_to,
            ]
            if dataset is not None:
                argv += ["-dataset", str(dataset), "-dataset-writers", "32"]
            if prefix is not None:
                argv += ["-prefix", str(prefix)]
            if path is not None:
                argv += ["-path", path]
            if shared_bytes is not None:
                argv += ["-shared-bytes", str(shared_bytes)]
            if randomize:
                argv += ["-randomize", "-population", str(population or count)]
            elif population is not None:
                argv += ["-population", str(population)]
            if flat:
                argv += ["-flat"]
            if action == "list":
                argv += ["-inode-list", str(stage_dir / f"worker-{worker}.inodes.bin")]
            if full_readback:
                argv += ["-full-readback"]
            if batch_k is not None:
                argv += ["-batch-k", str(batch_k)]
            if action == "write":
                argv += ["-concurrency", str(threads)]
            if action == "write" and self.args.whole_file_coalesce_window_us > 0:
                argv += ["-whole-file-coalesce-window-us", str(self.args.whole_file_coalesce_window_us),
                         "-whole-file-coalesce-max", str(self.args.whole_file_coalesce_max)]
            writer_argv.append(self.recorded(argv))
            process = OwnedProcess(
                f"{key}-writer-{worker}", argv, stage_dir, self.env,
                record_command=self.recorded(argv), role="writer",
            )
            self.owned.append(process)
            self.writer_process_count += 1
            runs.append((process, stage_dir / f"worker-{worker}.json"))
        try:
            wait_until(
                f"{key}: all writers connected",
                lambda: all((barrier / f"ready-{i}").exists() for i in range(workers)),
                [process for process, _ in runs], min(120, max(1, self.remaining_budget())),
            )
        except Exception:
            for process, _ in runs:
                process.terminate()
            raise
        sampler = ProcSampler([process for process in self.owned if process.poll() is None]).start()
        try:
            interface_sampler = InterfaceSampler(self.args.network_interface)
            started = time.monotonic()
            (barrier / "start").write_text("")
            stage_started_utc = utc_now_nanoseconds()
            if self.args.pprof:
                eprint(stage_start_event_line(key, action, stage_started_utc))
            deadline = started + self.args_stage_timeout
            for process, _ in runs:
                remaining = min(max(1.0, deadline - time.monotonic()), self.remaining_budget())
                if remaining <= 0:
                    for owned, _ in runs:
                        owned.terminate()
                    raise RuntimeError(f"{key}: total wall-time budget exhausted during stage")
                try:
                    process.process.wait(timeout=remaining)
                except subprocess.TimeoutExpired:
                    process.terminate()
                    raise RuntimeError(f"{key}: writer timeout")
            wall = time.monotonic() - started
        finally:
            resources = sampler.finish()
        resources = publish_process_resources(resources, stage_dir / "process-resources.json")
        resources["network_interface"] = interface_sampler.finish()
        results = []
        errors = []
        for process, result_path in runs:
            process.log.close()
            if result_path.exists():
                try:
                    item = json.loads(result_path.read_text())
                except ValueError as exc:
                    errors.append(f"{process.name}: invalid result: {exc}")
                    continue
                results.append(item)
                if item.get("error"):
                    errors.append(f"{process.name}: {item['error']}")
            else:
                errors.append(f"{process.name}: no result (rc={process.poll()})")
            if process.poll() not in (None, 0):
                errors.append(f"{process.name}: rc={process.poll()}")
        histogram = Counter()
        operations = failures = bytes_done = pages = entries = verified = checksum_bytes = 0
        go_num_gc = go_pause_ns = writer_cpu_ns = 0
        go_heap_alloc_bytes = go_heap_sys_bytes = 0
        measurement_seconds_max = exec_seconds_max = 0.0
        measure_start_ns = []
        measure_finish_ns = []
        timed_bytes = 0
        checksums = []
        checks = {}
        whole_file_close = None
        write_batch = None
        cas_race_outcomes = []
        for item in results:
            operations += int(item.get("operations", 0))
            failures += int(item.get("failures", 0))
            bytes_done += int(item.get("bytes", 0))
            pages += int(item.get("pages", 0))
            entries += int(item.get("entries", 0))
            verified += int(item.get("verified", 0))
            checksum_bytes += int(item.get("checksum_bytes", 0))
            go_num_gc += int(item.get("go_num_gc", 0))
            go_pause_ns += int(item.get("go_gc_pause_ns", 0))
            go_heap_alloc_bytes += int(item.get("go_heap_alloc_bytes", 0))
            go_heap_sys_bytes += int(item.get("go_heap_sys_bytes", 0))
            writer_cpu_ns += int(item.get("cpu_user_ns", 0)) + int(item.get("cpu_system_ns", 0))
            measurement_seconds_max = max(measurement_seconds_max, float(item.get("measurement_seconds", 0)))
            exec_seconds_max = max(exec_seconds_max, float(item.get("exec_seconds", 0)))
            timed_bytes += int(item.get("timed_bytes", 0))
            if int(item.get("measure_start_unix_ns", 0)) > 0:
                measure_start_ns.append(int(item["measure_start_unix_ns"]))
            if int(item.get("measure_finish_unix_ns", 0)) > 0:
                measure_finish_ns.append(int(item["measure_finish_unix_ns"]))
            if item.get("checksum_sha256"):
                checksums.append(item["checksum_sha256"])
            for name, value in (item.get("checks") or {}).items():
                checks[name] = value
            if action == "cas_race":
                cas_race_outcomes.append({
                    "worker": int(item.get("worker", -1)),
                    "outcome": (item.get("checks") or {}).get("cas_race_outcome"),
                    "target_checksum": (item.get("checks") or {}).get("cas_race_target_checksum"),
                    "source_checksum": (item.get("checks") or {}).get("cas_race_source_checksum"),
                })
            for bucket in item.get("latency_buckets") or []:
                if isinstance(bucket, dict):
                    upper, amount = bucket.get("upper_us", 0), bucket.get("count", 0)
                else:
                    upper, amount = bucket
                histogram[str(int(upper))] += int(amount)
        requested = int(requested if requested is not None else requested_value)
        if action in ("write", "write_batch"):
            try:
                whole_file_close = aggregate_whole_file_close(results, requested)
            except ValueError as exc:
                errors.append(f"{key}: {exc}")
        if action == "write_batch":
            try:
                write_batch = aggregate_write_batch(results, batch_k, count)
            except ValueError as exc:
                errors.append(f"{key}: {exc}")
        if full_readback and (len(results) != workers or any(
                item.get("full_readback") is not True or
                int(item.get("verified", 0)) != int(item.get("operations", 0))
                for item in results)):
            errors.append(f"{key}: incomplete post-write full readback")
        measured = entries if action == "list" else operations
        expected = requested if action != "list" else requested
        list_expected = sum(int(item.get("list_expected", 0)) for item in results)
        list_unique = sum(int(item.get("list_unique", 0)) for item in results)
        list_unique_inodes_per_worker = sum(int(item.get("list_unique_inodes", 0)) for item in results)
        inode_sidecars = {
            "global_unique_inodes": 0,
            "files": 0,
            "bytes": 0,
            "sha256_of_concatenated_worker_sidecars": None,
            "errors": [],
        }
        if action == "list":
            result_inodes = {
                int(item.get("worker", -1)): int(item.get("list_unique_inodes", 0))
                for item in results
            }
            inode_sidecars = read_inode_sidecars(stage_dir, workers, result_inodes)
            errors.extend(f"{key}: {message}" for message in inode_sidecars["errors"])
        list_global_unique_inodes = int(inode_sidecars["global_unique_inodes"])
        if action == "list":
            success = (not errors and measured == expected and list_expected == expected and
                       list_unique == expected and
                       list_unique_inodes_per_worker == expected and
                       list_global_unique_inodes == expected and
                       int(inode_sidecars["files"]) == workers and
                       all(item.get("checks", {}).get(
                               "list_exact_name_and_per_worker_inode_uniqueness") == "true"
                           for item in results))
        elif action == "cas_race":
            success = (not errors and measured == 2 and
                       sorted(outcome.get("outcome") for outcome in cas_race_outcomes) == ["loser", "winner"] and
                       all(item.get("checks", {}).get("cas_race_verified") == "true" for item in results))
        elif action == "sync":
            success = (not errors and measured == expected and
                       all(item.get("checks", {}).get("sync_setup_barrier") ==
                           "all workers completed Create/Write/Sync(false) setup before timed Sync(true)"
                           for item in results))
        elif action == "write_batch":
            success = (not errors and measured == expected and
                       len(results) == workers and
                       all(item.get("checks", {}).get("write_batch_k") == str(batch_k) and
                           int(item.get("verified", 0)) == int(item.get("operations", 0))
                           for item in results))
        else:
            success = not errors and measured == expected
        first_start_ns, last_finish_ns, effective_seconds, window_quality = global_measurement_window(
            measure_start_ns, measure_finish_ns, wall
        )
        ops_per_second = measured / effective_seconds if effective_seconds > 0 else None
        mib_per_second = timed_bytes / (1 << 20) / effective_seconds if effective_seconds > 1e-9 else None
        scale_value = scale_label if scale_label is not None else self.current_scale
        stage = {
            "key": key,
            "action": action,
            "scale": scale_value,
            "scale_kind": "operations" if scale_label is not None else "namespace-population",
            "seeded_dataset_population": 0 if scale_label is not None else int(population or 0),
            "concurrency": workers,
            "client_payload_bytes_argument": int(payload_bytes),
            "client_payload_scope": (
                "argument passed to the client; actual byte transfer depends on the action, "
                "and sync uses it for untimed file setup"
            ),
            "operations": measured,
            "requested": expected,
            **({"requested_requests": int(count), "batch_k": batch_k,
                "full_readback": bool(full_readback or action == "write_batch")}
               if full_readback or action == "write_batch" else {}),
            "operation_record_domain": (
                "successful files; one latency sample is one K-file request, with separate request/file counters"
                if action == "write_batch" else
                "measured client workload operations; one record may contain multiple RPCs"
            ),
            "setup_only": setup,
            "pages": pages,
            "entries": entries,
            "successes": operations if action != "list" else entries,
            "failures": failures,
            "errors": errors,
            "bytes": bytes_done,
            "timed_bytes": timed_bytes,
            "setup_or_untimed_bytes": setup_or_untimed_bytes(action, bytes_done, timed_bytes),
            "MiB": round(bytes_done / (1 << 20), 6),
            "timed_MiB": round(timed_bytes / (1 << 20), 6),
            "wall_seconds": round(wall, 6),
            "measurement_seconds_max": round(measurement_seconds_max, 6),
            "global_measurement_seconds": round(effective_seconds, 9),
            "global_first_start_unix_ns": first_start_ns,
            "global_last_finish_unix_ns": last_finish_ns,
            "worker_exec_seconds_max": round(exec_seconds_max, 6),
            "stage_ops_per_second": round(measured / wall, 3) if wall > 0 else None,
            "ops_per_second": round(ops_per_second, 3) if ops_per_second is not None else None,
            "MiB_per_second": round(mib_per_second, 6) if mib_per_second is not None else None,
            "p50_us": percentile_from_buckets(histogram, 50),
            "p95_us": percentile_from_buckets(histogram, 95),
            "p99_us": percentile_from_buckets(histogram, 99),
            "percentile_method": "aggregated sparse histogram, roughly 2% width above 20us; reported value is bucket upper bound",
            "latency_sample_count": sum(histogram.values()),
            "throughput_window": window_quality,
            "throughput_byte_basis": (
                "coverage bytes of explicit Sync(true) calls across distinct files; server --sync-mode backend "
                "means setup Writes/Sync(false) and later Close are backend durable, so this is an idempotent "
                "barrier cost, not first-time upload throughput. Setup bytes are excluded, all workers complete "
                "setup before worker 0 releases timed Sync(true), and the union window therefore starts after "
                "every worker's setup barrier"
                if action == "sync" else
                "bytes moved or durably covered inside timed operations; excludes setup bytes"
            ),
            "checksum_sha256": hashlib.sha256("".join(checksums).encode()).hexdigest() if checksums else None,
            "checksum_bytes": checksum_bytes,
            "verified_operations": verified,
            "list_expected_entries": list_expected if action == "list" else None,
            "list_unique_entries": list_unique if action == "list" else None,
            "list_unique_inodes_per_worker_sum": list_unique_inodes_per_worker if action == "list" else None,
            "list_global_unique_inodes": list_global_unique_inodes if action == "list" else None,
            "list_global_inode_uniqueness_verified": (
                list_global_unique_inodes == expected if action == "list" else None
            ),
            "list_inode_sidecars": {
                "files": inode_sidecars["files"],
                "bytes": inode_sidecars["bytes"],
                "sha256_of_concatenated_worker_sidecars": (
                    inode_sidecars["sha256_of_concatenated_worker_sidecars"]
                ),
                "encoding": "per-worker strictly sorted little-endian uint64 inode arrays under the isolated stage directory",
            } if action == "list" else None,
            "checks": checks,
            "whole_file_close": whole_file_close,
            **({"write_batch": write_batch} if action == "write_batch" else {}),
            "cas_race_outcomes": cas_race_outcomes if action == "cas_race" else None,
            "confirmation_boundary": self.boundary_for(action),
            "query_pattern": "random affine permutation" if randomize else "deterministic sequential partition",
            "started_utc": stage_started_utc,
            "resources": resources,
            "writer_go": {
                "num_gc": go_num_gc,
                "gc_pause_ns": go_pause_ns,
                "cpu_seconds": writer_cpu_ns / 1e9,
                "max_rss_bytes_sum": sum(int(item.get("max_rss_bytes", 0)) for item in results),
                "heap_alloc_bytes_sum": go_heap_alloc_bytes,
                "heap_sys_bytes_sum": go_heap_sys_bytes,
            },
            "results_directory": str(stage_dir),
            "worker_command_template": writer_argv[0] if writer_argv else None,
        }
        if full_readback or action == "write_batch":
            stage["success"] = success
        stage.update(measurement_semantics(action, effective_seconds, pages, entries))
        self.stages.append(stage)
        self.max_measured_operations_per_stage = max(self.max_measured_operations_per_stage, measured)
        self.max_requested_operations_per_stage = max(self.max_requested_operations_per_stage, expected)
        if setup:
            self.total_setup_operations += measured
        else:
            self.total_measured_operations += measured
        if action == "remove_dirs":
            self.account_objects(action, 0, directories=-count)
        else:
            self.account_objects(action, files_count, directories=directory_delta if action in GROWING_ACTIONS else 0)
        if action in {"write", "write_batch", "chunk_write", "random_write", "sync", "seed_data", "append"}:
            self.logical_written_bytes += bytes_done
            self.data_payload_bytes_written += bytes_done
        eprint(
            f"{key}: ops={measured} c={workers} wall={wall:.3f}s "
            f"p50={stage['p50_us']}us p95={stage['p95_us']}us p99={stage['p99_us']}us bytes={bytes_done}"
        )
        if errors:
            raise RuntimeError(f"{key}: writer failures: {errors[:8]}")
        if not success:
            raise RuntimeError(f"{key}: expected {expected}, got {measured}")
        return Stage(key, stage)

    def boundary_for(self, action):
        values = {
            "lookup": "authoritative strict Lookup RPC through Gateway; no metadata cache",
            "stat": "authoritative Lookup plus inode GetAttr RPC through Gateway",
            "open": "authoritative Lookup, OpenData and Close RPCs through Gateway",
            "list": "authoritative paginated ReadDirectory through Gateway; entries are counted, latency is per page",
            "create": "authoritative strict metadata Create RPC; RF3 data is not involved",
            "rename": "authoritative strict metadata RenameEntry RPC",
            "cas_rename": (
                "public SDK EntryVersion observation is setup outside the timed operation; the reported "
                "operation is RenameEntryCAS to an absent destination with source and destination version "
                "preconditions committed through authoritative Meta"
            ),
            "cas_race": (
                "two independent SDK processes observe distinct sources and then race RenameEntryCAS into "
                "the same absent destination; exactly one Meta version conflict is expected, followed by "
                "full target and surviving-source payload verification"
            ),
            "delete": "authoritative strict metadata Unlink; successful op verified by sampled absence lookup",
            "write": "CreateDataWriteClose; actual combined/fallback path is recorded, with RF3 object receipts and durable Meta mapping plus Close complete before success",
            "write_batch": "HasWholeFileCloseBatch required before mutation; each K-file CreateDataWriteCloseBatch must return combined durable_closed for every file; full readback follows all timed requests",
            "chunk_write": "same as write with one full 1MiB chunk payload per object; not a direct Data-object API",
            "random_write": "Lookup + OpenData + full overwrite + File.Sync(true) + Close",
            "sync": "create/write/Sync(false) setup completed before the measured Sync(true) calls; with server --sync-mode backend the setup is already backend durable, so timed MiB/s is an explicit barrier workload, not first-upload throughput; stage wall includes setup and final close",
            "sync_reopen": "Lookup + OpenData + File.Sync(true) + Close inside each timed operation on an already durable dataset; adapter-normalized against the legacy Afero open+Sync+close stage",
            "random_read": "authoritative Lookup + OpenData + full read + byte comparison + Close",
            "append": "AtomicAppender.Append returns Meta-assigned offset after RF3 + inode CAS; explicit File.Sync(true); sampled readback",
        }
        return values.get(action, "see action semantics")

    def seed_dataset(self, dataset, count, payload_bytes, salt, empty=False, flat=False, workers=32):
        key = f"seed-{dataset}"
        eprint(f"seed {dataset}: {count} files, {payload_bytes} bytes, workers={workers}")
        action = "seed_meta" if empty else "seed_data"
        return self.run_workers(
            key, action, count, workers, prefix=dataset, payload_bytes=payload_bytes, salt=salt,
            sample_every=0 if empty else max(1, count // 64), requested=count, setup=True, flat=flat,
        )

    def remove_dataset_directories(self, dataset, count):
        """Remove only the empty directory containers owned by one generated dataset."""
        if count <= 0:
            return None
        directory_count = min(count, 32)
        return self.run_workers(
            f"cleanup-dirs-{dataset}", "remove_dirs", directory_count,
            min(32, directory_count), dataset=dataset, requested=directory_count, setup=True,
        )

    def delete_dataset(self, dataset, count, rename_from="f", flat=False):
        result = self.run_workers(
            f"cleanup-{dataset}", "delete", count, 32, dataset=dataset, rename_from=rename_from, setup=True,
            flat=flat,
        )
        if not flat:
            self.remove_dataset_directories(dataset, count)
        return result

    def delete_mutation_cell(self, scale, concurrency, prefix):
        """Keep the measured file delete separate from setup-only directory cleanup."""
        result = self.run_workers(
            f"delete-n{scale}-c{concurrency}", "delete", scale, concurrency,
            dataset=prefix, rename_from="f",
        )
        self.remove_dataset_directories(prefix, scale)
        return result

    def delete_shared_file(self, barrier, path):
        result = self.run_child_direct(
            ["-server", self.gateway, "-credentials", str(self.credentials / "client.json"), "-route", "proxy",
             "-action", "delete_shared", "-worker", "0", "-workers", "1", "-path", path,
             "-barrier", str(barrier), "-result", str(self.work / "delete-shared.json"),
             "-timeout", f"{self.args_stage_timeout}s"],
            str(self.work / "delete-shared.json"),
        )
        if result.get("error") or result.get("checks", {}).get("deleted") != "true":
            raise RuntimeError(f"shared file cleanup failed: {result}")
        self.account_objects("delete", 1)

    def run_metadata_reads(self, scale, concurrency_values, dataset, flat=False):
        for action in ("lookup", "stat", "open", "list"):
            for concurrency in concurrency_values:
                self.current_scale = scale
                self.run_workers(f"{action}-n{scale}-c{concurrency}", action, scale, concurrency,
                                 dataset=dataset, population=scale, flat=flat)

    def run_mutation_scale(self, scale, concurrency_values):
        self.current_scale = scale
        rename_dataset = f"rename{scale}"
        self.seed_dataset(rename_dataset, scale, 0, 1, empty=True)
        generation = "f"
        for concurrency in concurrency_values:
            target = "r" if generation == "f" else "f"
            self.run_workers(f"rename-n{scale}-c{concurrency}", "rename", scale, concurrency,
                             dataset=rename_dataset, rename_from=generation, rename_to=target)
            generation = target
        self.delete_dataset(rename_dataset, scale, rename_from=generation)

        for concurrency in concurrency_values:
            prefix = f"mut{scale}c{concurrency}"
            self.run_workers(f"create-n{scale}-c{concurrency}", "create", scale, concurrency, prefix=prefix)
            self.delete_mutation_cell(scale, concurrency, prefix)


    def snapshot(self, label):
        if hasattr(self, "deadline") and time.monotonic() >= self.deadline:
            raise RuntimeError(f"{label}: max total wall-time budget exhausted before snapshot")
        eprint(f"snapshot {label}")
        started = time.monotonic()
        result = self.run_command(
            ["-gw", self.gateway, "server", "snapshot", "create", "-c", self.empty,
             "--cluster-config", self.credentials / "admin.json", "--server", self.gateway],
            timeout=max(1, min(max(120, self.args_stage_timeout), self.remaining_budget())),
        )
        elapsed = time.monotonic() - started
        data = json.loads(result.stdout)
        snapshot_bytes = int(data.get("bytes", 0))
        elapsed_us = max(1, int(elapsed * 1_000_000))
        stage = {
            "key": label,
            "action": "snapshot_create",
            "scale": self.current_scale,
            "scale_kind": "namespace-population",
            "concurrency": 1,
            "operations": 1,
            "setup_only": False,
            "operation_record_domain": "one admin snapshot-create operation (internally multiple Authority writes)",
            "requested": 1,
            "successes": 1,
            "failures": 0,
            "errors": [],
            "bytes": snapshot_bytes,
            "timed_bytes": snapshot_bytes,
            "MiB": round(snapshot_bytes / (1 << 20), 6),
            "wall_seconds": round(elapsed, 6),
            "global_measurement_seconds": round(elapsed, 9),
            "ops_per_second": round(1 / elapsed, 6),
            "MiB_per_second": round(snapshot_bytes / (1 << 20) / elapsed, 6) if elapsed > 0 else None,
            "p50_us": elapsed_us,
            "p95_us": elapsed_us,
            "p99_us": elapsed_us,
            "percentile_method": "single synchronous admin operation; all percentiles equal its wall duration",
            "throughput_window": "single admin command start to completion",
            "throughput_byte_basis": "CPFSAUS1 snapshot bytes returned by the command",
            "confirmation_boundary": "admin-only authority.snapshot.create through Gateway; local active applied CPFSAUS1 checkpoint on the current Meta leader; no remote install or WAL compaction",
            "snapshot": data,
        }
        self.stages.append(stage)
        self.max_measured_operations_per_stage = max(self.max_measured_operations_per_stage, 1)
        self.max_requested_operations_per_stage = max(self.max_requested_operations_per_stage, 1)
        self.total_measured_operations += 1
        return data

    def correctness_ranges(self):
        eprint("correctness: two independent writers, same file, disjoint 1MiB ranges")
        self.current_scale = 32
        path = "bench-shared-ranges.bin"
        run = self.run_workers(
            "correctness-prepare", "prepare_shared", 0, 1, path=path, shared_bytes=32 << 20,
            payload_bytes=1 << 20, requested=0, setup=True,
        )
        self.account_objects("create", 1)
        started = time.monotonic()
        barrier = self.work / "correctness-range-barrier"
        barrier.mkdir()
        result_paths = []
        procs = []
        argv_record = []
        histogram = Counter()
        measurement_seconds_max = 0.0
        measure_start_ns = []
        measure_finish_ns = []
        timed_bytes = 0
        for worker in range(2):
            result_path = self.work / f"correctness-range-{worker}.json"
            result_paths.append(result_path)
            argv = [
                str(self.client), "-server", self.gateway, "-credentials", str(self.credentials / "client.json"),
                "-route", "proxy", "-action", "range_write", "-worker", str(worker), "-workers", "2",
                "-payload-bytes", str(1 << 20), "-salt", str(0x5A17), "-path", path,
                "-shared-bytes", str(32 << 20), "-barrier", str(barrier), "-result", str(result_path),
                "-timeout", f"{self.args_stage_timeout}s",
            ]
            argv_record.append(self.recorded(argv))
            process = OwnedProcess(f"correctness-range-{worker}", argv, self.work, self.env, role="writer")
            self.owned.append(process)
            self.writer_process_count += 1
            procs.append(process)
        wait_until(
            "correctness writers connected",
            lambda: all((barrier / f"ready-{i}").exists() for i in range(2)),
            procs, 60,
        )
        sampler = ProcSampler(procs).start()
        try:
            interface_sampler = InterfaceSampler(self.args.network_interface)
            (barrier / "start").write_text("")
            range_results = []
            go_num_gc = go_pause_ns = writer_cpu_ns = 0
            for process, result_path in zip(procs, result_paths):
                process.process.wait(timeout=max(1, min(self.args_stage_timeout, self.remaining_budget())))
                process.log.close()
                if process.poll() != 0 or not result_path.exists():
                    raise RuntimeError(f"correctness range writer failed: {process.name} rc={process.poll()}")
                item = json.loads(result_path.read_text())
                if item.get("error") or int(item.get("failures", 0)) != 0 or int(item.get("bytes", 0)) != 16 << 20:
                    raise RuntimeError(f"correctness range writer mismatch: {item}")
                range_results.append(item)
                go_num_gc += int(item.get("go_num_gc", 0))
                go_pause_ns += int(item.get("go_gc_pause_ns", 0))
                writer_cpu_ns += int(item.get("cpu_user_ns", 0)) + int(item.get("cpu_system_ns", 0))
                measurement_seconds_max = max(measurement_seconds_max, float(item.get("measurement_seconds", 0)))
                timed_bytes += int(item.get("timed_bytes", 0))
                if int(item.get("measure_start_unix_ns", 0)) > 0:
                    measure_start_ns.append(int(item["measure_start_unix_ns"]))
                if int(item.get("measure_finish_unix_ns", 0)) > 0:
                    measure_finish_ns.append(int(item["measure_finish_unix_ns"]))
                for bucket in item.get("latency_buckets") or []:
                    histogram[str(int(bucket.get("upper_us", 0)))] += int(bucket.get("count", 0))
        finally:
            resources = sampler.finish()
        resources = publish_process_resources(
            resources, self.work / "results" / "correctness-disjoint-ranges" / "process-resources.json"
        )
        resources["network_interface"] = interface_sampler.finish()
        writers_finished = time.monotonic()
        verify = self.work / "correctness-verify.json"
        verify_result = self.run_child_direct(
            ["-server", self.gateway, "-credentials", str(self.credentials / "client.json"), "-route", "proxy",
             "-action", "verify_shared", "-worker", "0", "-workers", "1", "-payload-bytes", str(1 << 20),
             "-salt", str(0x5A17), "-path", path, "-shared-bytes", str(32 << 20),
             "-barrier", str(barrier), "-result", str(verify), "-timeout", f"{self.args_stage_timeout}s"],
            str(verify),
        )
        if verify_result.get("error") or int(verify_result.get("verified", 0)) != 32:
            raise RuntimeError(f"shared range verification failed: {verify_result}")
        verified_at = time.monotonic()
        writer_wall = writers_finished - started
        verify_wall = verified_at - writers_finished
        total_bytes = 32 << 20
        range_operations = sum(int(item.get("operations", 0)) for item in range_results)
        first_start_ns, last_finish_ns, measurement_seconds, window_quality = global_measurement_window(
            measure_start_ns, measure_finish_ns, writer_wall
        )
        if first_start_ns is None:
            raise RuntimeError("shared range writers recorded no timed operations")
        stage = {
            "key": "correctness-disjoint-ranges",
            "action": "multi_writer_disjoint_ranges",
            "scale": 32,
            "concurrency": 2,
            "operations": range_operations,
            "setup_only": False,
            "requested": range_operations,
            "successes": range_operations,
            "failures": 0,
            "bytes": total_bytes,
            "timed_bytes": timed_bytes,
            "MiB": 32.0,
            "wall_seconds": round(verified_at - started, 6),
            "writer_wall_seconds": round(writer_wall, 6),
            "measurement_seconds_max": round(measurement_seconds_max, 6),
            "global_measurement_seconds": round(measurement_seconds, 9),
            "global_first_start_unix_ns": first_start_ns,
            "global_last_finish_unix_ns": last_finish_ns,
            "throughput_window": window_quality,
            "throughput_byte_basis": "32 MiB written and explicitly backend-synced inside timed operations; verification is after the reported durable window",
            "verification_wall_seconds": round(verify_wall, 6),
            "ops_per_second": round(range_operations / measurement_seconds, 3) if measurement_seconds > 0 else None,
            "MiB_per_second": round(timed_bytes / (1 << 20) / measurement_seconds, 6) if measurement_seconds > 0 else None,
            "p50_us": percentile_from_buckets(histogram, 50),
            "p95_us": percentile_from_buckets(histogram, 95),
            "p99_us": percentile_from_buckets(histogram, 99),
            "percentile_method": "two-writer sparse histogram; reported value is bucket upper bound",
            "errors": [],
            "confirmation_boundary": "real separate SDK processes; 32 MiB shared inode, each 1 MiB window includes File.Sync(true) inside the timed operation, then full SHA-256 readback by a third process",
            "details": verify_result.get("checks", {}),
            "worker_results": [str(path) for path in result_paths],
            "checks": {"prepare_wall_seconds": run.result["wall_seconds"]},
            "worker_commands": argv_record,
            "range_writer_operations": sum(int(item.get("operations", 0)) for item in range_results),
            "query_pattern": "alternating 1MiB windows; each writer is a separate SDK process",
            "resources": resources,
            "writer_go": {
                "num_gc": go_num_gc,
                "gc_pause_ns": go_pause_ns,
                "cpu_seconds": writer_cpu_ns / 1e9,
                "max_rss_bytes_sum": sum(int(item.get("max_rss_bytes", 0)) for item in range_results),
            },
        }
        self.stages.append(stage)
        self.max_measured_operations_per_stage = max(
            self.max_measured_operations_per_stage, range_operations
        )
        self.max_requested_operations_per_stage = max(
            self.max_requested_operations_per_stage, range_operations
        )
        self.total_measured_operations += range_operations
        self.checks.append("two independent writers updated disjoint ranges of one inode and a third process verified the complete 32 MiB SHA-256 payload")
        self.delete_shared_file(barrier, path)
        return stage

    def run_cas_scale(self, scale, concurrency_values):
        """Measure public-SDK conditional rename without pretending it is plain rename."""
        self.current_scale = scale
        for concurrency in concurrency_values:
            dataset = f"cas{scale}c{concurrency}"
            self.seed_dataset(dataset, scale, 0, 1, empty=True)
            self.run_workers(
                f"cas-rename-n{scale}-c{concurrency}", "cas_rename", scale, concurrency,
                dataset=dataset, rename_from="f", rename_to="r",
            )
            self.delete_dataset(dataset, scale, rename_from="r")

    def run_cas_race(self):
        """Race two independent SDK sessions into one absent CAS destination."""
        eprint("correctness: two independent writers race one public-SDK CAS destination")
        count = 2
        payload_bytes = 65536
        salt = 0xCA5
        dataset = "casrace"
        target = "bench-cas-race-target"
        self.current_scale = count
        self.seed_dataset(dataset, count, payload_bytes, salt, empty=False, flat=True, workers=count)
        stage = self.run_workers(
            "correctness-cas-one-winner", "cas_race", count, count,
            dataset=dataset, payload_bytes=payload_bytes, salt=salt, flat=True,
            population=count, requested=count,
        ).result
        outcomes = stage.get("cas_race_outcomes") or []
        winners = [item for item in outcomes if item.get("outcome") == "winner"]
        losers = [item for item in outcomes if item.get("outcome") == "loser"]
        if len(winners) != 1 or len(losers) != 1:
            raise RuntimeError(f"CAS race did not produce one winner and one loser: {outcomes}")
        stage["performance_claim"] = False
        stage["verification"] = (
            "both processes verified the target payload against the two deterministic source "
            "payloads; winner source is absent, loser source and payload remain intact"
        )
        self.checks.append(
            "two independent SDK processes observed distinct sources, then RenameEntryCAS into the same "
            "absent destination produced exactly one winner, one ErrVersionConflict, intact loser source, "
            "and full target payload verification"
        )
        barrier = self.work / "cas-race-delete-barrier"
        barrier.mkdir()
        (barrier / "start").write_text("")
        self.delete_shared_file(barrier, target)
        loser_source = f"{dataset}-f{int(losers[0]['worker']):010d}"
        self.delete_shared_file(barrier, loser_source)
        return stage

    def run_child_direct(self, argv, result_path, barrier=None):
        process = OwnedProcess("direct-" + Path(result_path).stem, [str(self.client)] + argv,
                               self.work, self.env, role="writer")
        self.owned.append(process)
        try:
            process.process.wait(timeout=max(1, min(self.args_stage_timeout, self.remaining_budget())))
        except subprocess.TimeoutExpired:
            process.terminate()
            raise
        process.log.close()
        if process.poll() != 0 or not Path(result_path).exists():
            raise RuntimeError(f"direct client failed: {argv}: rc={process.poll()}")
        return json.loads(Path(result_path).read_text())

    def plan_full(self):
        return {
            "name": "full",
            "matrix": FULL_MATRIX,
            "data_payload_bytes": self.args.data_payload_bytes,
            "append_payload_bytes": self.args.append_payload_bytes,
            "payload_scope": (
                "Data bytes are per file for seed/read/write/verify and the untimed sync setup; "
                "append bytes are per file per append operation, so reused append files grow across cells. "
                "Chunk writes and correctness cases retain their own fixed sizes. Different payload sizes "
                "are different workloads and require explicit qualification before comparison. "
                "These are planned inputs, not evidence of execution; actual stages record the client payload argument."
            ),
            "metadata_reads": "lookup/stat/open/list at 1k/10k/100k for all concurrency, and at 1M for c=1 and c=32",
            "metadata_mutations": "create+delete at 1k/10k all concurrency, 100k c=32 and 1M c=32; rename at 1k/10k all concurrency and 100k c=32",
            "data": ("write/read/write-overwrite/append at 1k/10k all concurrency and 100k c=32; "
                     f"data payload {self.args.data_payload_bytes} bytes per file; "
                     f"append {self.args.append_payload_bytes} bytes per file per operation"),
            "chunk_and_sync": "operation-only cells: 1MiB writes and explicit backend sync at representative concurrency, capped per cell; no larger namespace population is seeded for these cells",
            "omitted_reason": "1M data mutations are outside this profile; RF3 payloads and retained immutable history need separate space/time validation even at smaller sizes; RAID/EC are separate layouts not configured on this RF3 cluster",
        }

    def plan_fuse(self):
        writers = [int(part) for part in str(self.args.fuse_writers).split(",")]
        return {
            "name": "fuse",
            "matrix": {
                "files_per_cell": int(self.args.fuse_files),
                "processes": writers,
                "payload_bytes": FUSE_MATRIX["payload_bytes"],
            },
            "mount_processes": 1,
            "whole_file_coalescing": "not applicable to separated FUSE Create->Write->Sync->Close",
            "purpose": (
                "Same-host kernel-FUSE mount baseline: one product mount process owns one remote "
                f"Client, and c={','.join(str(item) for item in writers)} independent POSIX writer processes create "
                f"{int(self.args.fuse_files)} new 4 KiB "
                "files through that mount with O_EXCL + Write + Sync + Close, then read them back."
            ),
            "scope": (
                "Diagnostic mount-shape evidence only: one host, loopback TCP, no crash or power loss, "
                "no RAID/EC layout, not the formal old/current matrix or a cross-host qualification. "
                "Coalescing stays off because separated FUSE writes use the core chunked WriteAt path, "
                "not the SDK scalar CreateDataWriteClose lane; no on/off claim is made. Readback runs "
                "after the measured window; ordinary POSIX close/sync semantics are the confirmation "
                "boundary."
            ),
        }

    def plan_evidence(self):
        return {
            "name": "evidence",
            "matrix": EVIDENCE_MATRIX,
            "data_payload_bytes": self.args.data_payload_bytes,
            "append_payload_bytes": self.args.append_payload_bytes,
            "payload_scope": (
                "Data bytes are per file for seed/read/write/verify and the untimed sync setup; "
                "append bytes are per file per append operation, so reused append files grow across cells. "
                "Chunk writes and correctness cases retain their own fixed sizes. Different payload sizes "
                "are different workloads and require explicit qualification before comparison. "
                "These are planned inputs, not evidence of execution; actual stages record the client payload argument."
            ),
            "metadata_reads": "lookup/stat/open/list at 1k and 10k for c=1,2,4,8,16,32; 100k for c=1 and 32",
            "metadata_mutations": "create+delete and rename at 1k/10k for all six concurrency values and at 100k/c=32",
            "cas": "public-SDK RenameEntryCAS at 1k for all six concurrency values and 10k at c=1/32; one two-process same-destination one-winner race with full payload/source verification",
            "data": ("random read/write, append and new write at 1k/10k for all six concurrency values; "
                     "100k random read at c=32; "
                     f"data payload {self.args.data_payload_bytes} bytes per file; "
                     f"append {self.args.append_payload_bytes} bytes per file per operation"),
            "cap_scale": "not part of this profile: the separate cap1m report owns the flat 1,000,000-file seed, c=32 lookup/stat and identity-checked c=1 list; no 1M result is inferred or copied into this evidence matrix",
            "chunk_and_sync": "operation-only cells: 1MiB chunk writes and explicit backend Sync at representative concurrency; operations per cell capped at 128/256, with seeded_dataset_population=0 and scale labels that are operation counts, not namespace populations",
            "snapshot": "one real Authority CPFSAUS1 snapshot at a live 100k-file namespace before that dataset is deleted; 1M snapshot create is not attempted because the documented Authority payload ceiling is 1 GiB",
            "omitted_reason": "This profile bounds retained RF3 history and wall time by stopping data mutations at 100k. Cap-scale metadata is a separate fresh-cluster cap1m run. actual_matrix, not_run, and skips are the only coverage authority, and missing cells must not be inferred from another scale or concurrency.",
        }

    def plan_cap_1m(self):
        return {
            "name": "cap1m",
            "matrix": CAP_1M_MATRIX,
            "purpose": (
                "Dedicated strict-cap proof on a fresh owned cluster: create exactly 1,000,000 "
                "flat regular files with 32 independent SDK processes, then test lookup/stat at "
                "c=32 and an exact-name, unique-inode, regular-file-only list at c=1. The seed is "
                "setup-only, not timed Create throughput."
            ),
            "data": (
                "no data-performance matrix; a fixed 32 MiB shared-range correctness file is created, "
                "verified and removed before the flat cap seed"
            ),
            "snapshot": "not run: snapshot create is covered by the separate evidence profile at 100k files",
        }

    def plan_smoke(self):
        return {
            "name": "smoke",
            "matrix": SMOKE_MATRIX,
            "purpose": "real cluster lifecycle, SDK sessions, data checksums, API and resource plumbing; not a performance conclusion",
        }

    def coalesce_file_count(self):
        files = int(getattr(self.args, "coalesce_files", COALESCE_MATRIX["files_per_cell"]))
        if not 100 <= files <= 100_000:
            raise RuntimeError("coalesce file count must be 100..100000")
        return files

    def plan_coalesce(self):
        files = self.coalesce_file_count()
        return {
            "name": "coalesce",
            "matrix": dict(COALESCE_MATRIX, files_per_cell=files),
            "client_processes": 1,
            "threads": COALESCE_MATRIX["threads"],
            "whole_file_coalescing": {
                "window_us": int(self.args.whole_file_coalesce_window_us),
                "max_items": int(self.args.whole_file_coalesce_max),
            },
            "purpose": (
                "Same-host loopback A/B of the product SDK scalar CreateDataWriteClose lane with "
                "per-client whole-file aggregation off (window_us=0) versus on, using the same product "
                f"ELF, three Meta voters, three RF3 Data processes and {files:,} new files at c=1,2,4,8. "
                "Each cell is one SDK process whose concurrent goroutines share one Client, which is the "
                "shape a FUSE/Afero mount presents; files are created under one shared parent because the "
                "server batch method takes a single parent, bodies are 4 KiB and every file is read back."
            ),
            "scope": (
                "Diagnostic product-wiring and throughput evidence only: one host, loopback TCP, no crash "
                "or power loss, no RAID/EC layout, and not the formal old/current matrix or a cross-host "
                "qualification. Runs with different window_us values are separate invocations and must not "
                "be pooled; each invocation owns a fresh cluster and work root."
            ),
        }

    def mixed_file_count(self):
        files = int(getattr(self.args, "mixed_files", MIXED_MATRIX["files_per_cell"]))
        if not 100 <= files <= 100_000:
            raise RuntimeError("mixed file count must be 100..100000")
        return files

    def mixed_writer_counts(self):
        direct = int(getattr(self.args, "mixed_direct_writers", MIXED_MATRIX["direct_writers"]))
        fuse = int(getattr(self.args, "mixed_fuse_writers", MIXED_MATRIX["fuse_writers"]))
        if not 1 <= direct <= 63 or not 1 <= fuse <= 63:
            raise RuntimeError("mixed direct/fuse writer counts must each be 1..63")
        total = direct + fuse
        if not 2 <= total <= 64:
            raise RuntimeError("mixed total writer count must be 2..64")
        if self.mixed_file_count() < total:
            raise RuntimeError("mixed file count must cover every direct and fuse writer")
        return direct, fuse

    def mixed_lane_split(self, files, direct, fuse):
        total = direct + fuse
        direct_files = max(direct, min(files - fuse, files * direct // total))
        return direct_files, files - direct_files

    def plan_mixed(self):
        files = self.mixed_file_count()
        direct, fuse = self.mixed_writer_counts()
        direct_files, fuse_files = self.mixed_lane_split(files, direct, fuse)
        publish_close_coalesce = self.meta_publish_close_coalesce()
        return {
            "name": "mixed",
            "matrix": dict(MIXED_MATRIX, files_per_cell=files,
                           direct_writers=direct, fuse_writers=fuse, total_writers=direct + fuse),
            "lane_file_allocation": {"direct": direct_files, "fuse": fuse_files},
            "mount_processes": 1,
            "direct_client_processes": direct,
            "fuse_application_processes": fuse,
            "shared_start": "one marker aliased into both lane barrier directories",
            "whole_file_coalescing": "off; direct and FUSE clients retain their separate write paths",
            "meta_publish_close_coalesce": publish_close_coalesce,
            "latency": (
                "exact per-file completion samples from every direct SDK and FUSE POSIX worker; lane percentiles "
                "remain separate and the combined value is a heterogeneous cross-lane file-tail diagnostic"
            ),
            "purpose": (
                "Same-host loopback mixed-client matrix: independent SDK CreateDataWriteClose writers and "
                "independent POSIX writer processes through one kernel FUSE mount run in the same measured "
                "window over disjoint prefixes, then both lanes perform full readback."
            ),
            "scope": (
                "Diagnostic product-wiring and tail-shape evidence only: one host, loopback TCP, no crash, "
                "power loss, RAID/EC layout, cross-host qualification or formal performance claim. The two "
                "lanes have different client paths, so their latency values are reported separately and the "
                "combined percentile is only a cross-lane completion-tail diagnostic."
            ),
        }

    def writepath_file_count(self):
        files = int(getattr(self.args, "writepath_files", WRITEPATH_MATRIX["files_per_cell"]))
        if not 100 <= files <= 100_000:
            raise RuntimeError("writepath file count must be 100..100000")
        return files

    def writepath_writer_counts(self):
        raw = str(getattr(self.args, "writepath_writers", "1,8"))
        values = []
        for part in raw.split(","):
            part = part.strip()
            if not part or not part.isdigit():
                raise RuntimeError("writepath writers must be comma-separated integers")
            value = int(part)
            if not 1 <= value <= 64:
                raise RuntimeError("writepath writers must be 1..64")
            if value in values:
                raise RuntimeError("writepath writers must be unique")
            values.append(value)
        if not values:
            raise RuntimeError("writepath writers must not be empty")
        return values

    def writepath_group_commit(self):
        window_us = int(getattr(self.args, "meta_group_commit_window_us", 0))
        callers = int(getattr(self.args, "meta_group_commit_callers", 8))
        if not 0 <= window_us <= 100_000:
            raise RuntimeError("meta group-commit window must be 0..100000 microseconds")
        if not 2 <= callers <= 32:
            raise RuntimeError("meta group-commit callers must be 2..32")
        return {
            "enabled": window_us > 0,
            "window_us": window_us,
            "callers": callers,
            "scope": "weighted Authority cross-caller proposal coalescing; per-command journal/Apply/Sync unchanged",
        }

    def writepath_meta_group_commit_args(self):
        group_commit = self.writepath_group_commit()
        if not group_commit["enabled"]:
            return []
        return [
            "--authority-group-commit-window", f"{group_commit['window_us']}us",
            "--authority-group-commit-callers", str(group_commit["callers"]),
        ]

    def writepath_deferred_native_wal(self):
        return bool(getattr(self.args, "meta_deferred_native_wal", False))

    def writepath_meta_deferred_native_wal_args(self):
        if not self.writepath_deferred_native_wal():
            return []
        return ["--authority-deferred-native-wal"]

    def meta_publish_close_coalesce(self):
        window_us = int(getattr(self.args, "meta_publish_close_coalesce_window_us", 0))
        auto = bool(getattr(self.args, "meta_publish_close_coalesce_auto", False))
        if not 0 <= window_us <= 5_000:
            raise RuntimeError("Meta publish-close coalesce window must be 0..5000 microseconds")
        if auto and window_us:
            raise RuntimeError("Meta publish-close explicit window and auto mode are mutually exclusive")
        return {
            "enabled": window_us > 0 or auto,
            "mode": "off" if window_us == 0 and not auto else ("auto" if auto else "window"),
            "auto": auto,
            "window_us": window_us,
            "auto_window_us": 5_000 if auto else 0,
            "max_items": 8,
            "scope": (
                "server-side scheduling of independently authenticated scalar whole-file finals into "
                "the existing K=8 publication range; per-item identity, lease/fence/CAS, RF3 and Sync "
                "boundaries are unchanged"
            ),
        }

    def meta_publish_close_coalesce_args(self):
        coalesce = self.meta_publish_close_coalesce()
        if not coalesce["enabled"]:
            return []
        if coalesce["auto"]:
            return ["--publish-close-coalesce-auto"]
        return ["--publish-close-coalesce-window", f"{coalesce['window_us']}us"]

    def plan_writepath(self):
        files = self.writepath_file_count()
        writers = self.writepath_writer_counts()
        group_commit = self.writepath_group_commit()
        publish_close_coalesce = self.meta_publish_close_coalesce()
        return {
            "name": "writepath",
            "matrix": dict(WRITEPATH_MATRIX, files_per_cell=files, writers=writers),
            "client_processes": "one independent SDK process per writer within each cell",
            "whole_file_coalescing": "off",
            "meta_authority_group_commit": group_commit,
            "meta_authority_deferred_native_wal": self.writepath_deferred_native_wal(),
            "meta_publish_close_coalesce": publish_close_coalesce,
            "purpose": (
                "Same-host loopback write-path matrix: 10,000 new flat files per cell at 4 KiB, "
                "c=1 and c=8 independent SDK writer processes, each process driving the scalar "
                "CreateDataWriteClose lane over a disjoint slice and every file read back."
            ),
            "scope": (
                "Diagnostic product-wiring and throughput evidence only: one host, loopback TCP, "
                "no crash or power loss, no RAID/EC layout, and not the formal old/current matrix "
                "or a cross-host qualification. One fresh cluster and work root per invocation; "
                "cells are not pooled with different populations."
            ),
        }

    def plan_batchcmp(self):
        return {
            "name": "batchcmp",
            "measured_order": getattr(self.args, "batchcmp_order", "scalar-first"),
            "matrix": {
                "files_per_stage": getattr(self.args, "batchcmp_files", 4000),
                "batch_k": 8,
                "payload_bytes": 65536,
                "concurrency": [1],
            },
            "purpose": (
                "Diagnostic same-host loopback A/B of one K=8 CreateDataWriteCloseBatch against eight "
                "scalar CreateDataWriteClose calls at c=1. Both use the same product ELF, three weighted "
                "Meta and three RF3 Data processes, flat parent, 64 KiB bodies and full post-write readback."
            ),
            "scope": (
                "This is an optimization comparison, not cross-host, power-loss, formal old/current or "
                "throughput qualification. Ops/s counts files; batch latency is one eight-file request."
            ),
        }

    def plan_compare_c1(self):
        scale = int(self.args.compare_scale)
        return {
            "name": "oldcmp-c1",
            "matrix": {
                "scale": scale,
                "concurrency": [1],
                "operations": [
                    "lookup", "stat", "open", "list", "create", "rename", "delete",
                    "random_read", "random_write", "append", "write", "sync_reopen",
                ],
                "payload_bytes": int(self.args.compare_payload_bytes),
                "append_bytes": int(self.args.compare_append_bytes),
            },
            "purpose": (
                "One fresh real distributed cluster and one c=1 SDK process per stage for "
                "same-host comparison with the pre-distributed native Afero adapter. "
                "Each stage process is short-lived; server processes remain live within this round."
            ),
            "adapter": (
                "The legacy side is an in-process Afero adapter from the exact pre-distributed commit. "
                "This distributed side keeps three Meta Raft voters and three RF3 Data processes even "
                "with one writer. Path parsing, SDK RPCs, process count and confirmation boundaries "
                "are recorded and are not claimed to be byte-identical."
            ),
        }

    def run_plan(self):
        if self.args.profile == "oldcmp":
            return self.run_compare_c1()
        if self.args.profile == "smoke":
            return self.run_smoke()
        if self.args.profile == "mixed":
            return self.run_mixed()
        if self.args.profile == "fuse":
            return self.run_fuse()
        if self.args.profile == "coalesce":
            return self.run_coalesce()
        if self.args.profile == "writepath":
            return self.run_writepath()
        if self.args.profile == "batchcmp":
            return self.run_batchcmp()
        if self.args.profile == "evidence":
            return self.run_evidence()
        if self.args.profile == "batchcmp":
            return [{
                "actions": ["formal performance matrix", "old/current comparison", "cross-host", "power loss"],
                "scales": [1000, 10000, 100000],
                "reason": (
                    "batchcmp is a diagnostic same-host K=8 vs eight-scalar comparison at one scale; "
                    "it is not the formal acceptance matrix or a cross-host/power-loss qualification"
                ),
            }]
        if self.args.profile == "cap1m":
            return self.run_cap_1m()
        return self.run_full()

    def run_compare_c1(self):
        scale = int(self.args.compare_scale)
        payload_bytes = int(self.args.compare_payload_bytes)
        append_bytes = int(self.args.compare_append_bytes)
        self.current_scale = scale
        metadata_prefix = f"meta{scale}"
        mutable_prefix = f"mut{scale}"
        data_prefix = f"data{scale}"
        written_prefix = f"written{scale}"

        if self.args.compare_warmup:
            warm = min(scale, 64)
            self.seed_dataset("warmup-meta", warm, 0, 1, empty=True, flat=True, workers=1)
            for action in ("lookup", "stat", "open", "list"):
                self.run_workers(
                    f"warmup-{action}", action, warm, 1, dataset="warmup-meta",
                    population=warm, setup=True, flat=True,
                )
            self.run_workers(
                "cleanup-warmup-meta", "delete", warm, 1, dataset="warmup-meta",
                rename_from="", setup=True, flat=True,
            )
            self.seed_dataset(
                "warmup-data", warm, payload_bytes, 0x5100 + scale,
                flat=True, workers=1,
            )
            self.run_workers(
                "warmup-randomread", "random_read", warm, 1,
                dataset="warmup-data", payload_bytes=payload_bytes,
                salt=0x5100 + scale, sample_every=warm, population=warm,
                setup=True, flat=True,
            )
            self.run_workers(
                "warmup-randomwrite", "random_write", warm, 1,
                dataset="warmup-data", payload_bytes=payload_bytes,
                salt=0x5200 + scale, sample_every=warm, randomize=True,
                population=warm, setup=True, flat=True,
            )
            self.run_workers(
                "cleanup-warmup-data", "delete", warm, 1, dataset="warmup-data",
                rename_from="", setup=True, flat=True,
            )

        self.seed_dataset(metadata_prefix, scale, 0, 1, empty=True, flat=True, workers=1)
        for action in ("lookup", "stat", "open", "list"):
            self.run_workers(
                f"{action}-n{scale}-c1", action, scale, 1,
                dataset=metadata_prefix, population=scale, flat=True,
            )

        self.run_workers(
            f"create-n{scale}-c1", "create", scale, 1,
            prefix=mutable_prefix, flat=True,
        )
        self.run_workers(
            f"rename-n{scale}-c1", "rename", scale, 1,
            dataset=mutable_prefix, flat=True, rename_from="f", rename_to="r",
        )
        self.run_workers(
            f"delete-n{scale}-c1", "delete", scale, 1,
            dataset=mutable_prefix, flat=True, rename_from="r",
        )

        self.seed_dataset(
            data_prefix, scale, payload_bytes, 0x4100 + scale,
            flat=True, workers=1,
        )
        self.run_workers(
            f"randomread-n{scale}-c1", "random_read", scale, 1,
            dataset=data_prefix, payload_bytes=payload_bytes,
            salt=0x4100 + scale, sample_every=min(scale, 64),
            randomize=True, population=scale, flat=True,
        )
        self.run_workers(
            f"randomwrite-n{scale}-c1", "random_write", scale, 1,
            dataset=data_prefix, payload_bytes=payload_bytes,
            salt=0x4200 + scale, sample_every=min(scale, 64),
            randomize=True, population=scale, flat=True,
        )
        self.run_workers(
            f"append-n{scale}-c1", "append", scale, 1,
            dataset=data_prefix, payload_bytes=append_bytes,
            salt=0x4300 + scale, sample_every=min(scale, 64),
            population=scale, flat=True,
        )
        self.run_workers(
            f"sync-reopen-n{scale}-c1", "sync_reopen", scale, 1,
            dataset=data_prefix, sample_every=min(scale, 64),
            population=scale, flat=True,
        )
        self.run_workers(
            f"write-n{scale}-c1", "write", scale, 1,
            prefix=written_prefix, payload_bytes=payload_bytes,
            salt=0x4400 + scale, sample_every=min(scale, 64), flat=True,
        )

        # The legacy helper removes its metadata generation but leaves the data
        # and newly written generations in place when it snapshots disk usage.
        # Capture the same namespace state here before deleting the retained
        # payload generations; cleanup never targets the already-removed
        # mutable dataset.
        self.run_workers(
            f"cleanup-{metadata_prefix}", "delete", scale, 1,
            dataset=metadata_prefix, rename_from="", setup=True, flat=True,
        )
        self.usage(f"oldcmp-c1-n{scale}-legacy-equivalent")
        for dataset in (data_prefix, written_prefix):
            self.run_workers(
                f"cleanup-{dataset}", "delete", scale, 1,
                dataset=dataset, rename_from="", setup=True, flat=True,
            )
        self.usage(f"oldcmp-c1-n{scale}-final")

    def run_smoke(self):
        self.current_scale = 1000
        self.correctness_ranges()
        self.seed_dataset("smoke-meta", 1000, 0, 1, empty=True)
        for action in ("lookup", "stat", "open", "list"):
            for concurrency in (1, 2):
                self.current_scale = 1000
                self.run_workers(f"smoke-{action}-c{concurrency}", action, 1000, concurrency, dataset="smoke-meta")
        self.current_scale = 1000
        before_seed = self.usage_snapshots[-1]
        before_backends = [backend_relative_files(root) for root in self.backend_roots()]
        self.seed_dataset("smoke-data", 1000, 65536, 0x1111, empty=False)
        after_seed = self.usage("smoke-rf3-check")
        self.assert_rf3_replication(before_backends, self.backend_roots(), "RF3 smoke-data")
        for concurrency in (1, 2):
            self.run_workers(f"smoke-read-c{concurrency}", "random_read", 1000, concurrency,
                             dataset="smoke-data", payload_bytes=65536, salt=0x1111)
        self.run_workers("smoke-randomwrite-c2", "random_write", 1000, 2,
                         dataset="smoke-data", payload_bytes=65536, salt=0x4444,
                         sample_every=64, randomize=True, population=1000)
        self.run_workers("smoke-verify-randomwrite", "verify_dataset", 64, 2,
                         dataset="smoke-data", payload_bytes=65536, salt=0x4444, requested=64,
                         randomize=True, population=1000)
        for concurrency in (1, 2):
            self.run_workers(f"smoke-write-c{concurrency}", "write", 1000, concurrency,
                             prefix=f"smoke-new-{concurrency}", payload_bytes=65536, salt=0x2222 + concurrency,
                             sample_every=100)
        self.seed_dataset("smoke-append", 1000, 0, 1, empty=True)
        for concurrency in (1, 2):
            self.run_workers(f"smoke-append-c{concurrency}", "append", 1000, concurrency,
                             dataset="smoke-append", payload_bytes=4096, salt=0x3333 + concurrency,
                             sample_every=100)
        self.run_workers("smoke-create-c2", "create", 256, 2, prefix="smoke-mutable")
        self.run_workers("smoke-rename-c2", "rename", 256, 2, dataset="smoke-mutable",
                         rename_from="f", rename_to="r")
        self.run_workers("smoke-delete-c2", "delete", 256, 2, dataset="smoke-mutable", rename_from="r")
        self.run_workers("smoke-chunkwrite-c2", "chunk_write", 8, 2, prefix="smoke-chunk",
                         payload_bytes=1 << 20, salt=0x5555, sample_every=2)
        self.run_workers("smoke-sync-c2", "sync", 8, 2, prefix="smoke-sync", payload_bytes=65536,
                         salt=0x6666, sample_every=2)
        self.run_cas_scale(64, (2,))
        self.run_cas_race()
        self.snapshot("smoke-snapshot")
        self.usage("smoke-final")

    def start_fuse_mount(self, mountpoint):
        config = self.work / "fuse-empty.toml"
        config.write_text("")
        argv = [str(self.binary), "mount", "--foreground", "--config", str(config),
                "--server", self.gateway,
                "--cluster-credentials", str(self.credentials / "client.json")]
        if self.args.mount_pprof_listen:
            argv.extend(["--pprof-listen", self.args.mount_pprof_listen])
            if self.args.pprof_runtime:
                argv.extend(["--pprof-block", "--pprof-mutex"])
        argv.append(str(mountpoint))
        process = OwnedProcess("fuse-mount", argv, self.work, self.env, role="mount")
        self.owned.append(process)
        deadline = time.monotonic() + min(120, max(1, self.remaining_budget()))
        while not os.path.ismount(str(mountpoint)):
            if process.poll() is not None:
                raise RuntimeError(
                    f"fuse mount exited rc={process.poll()}; see {process.log_path}"
                )
            if time.monotonic() > deadline:
                raise RuntimeError("fuse mount readiness timeout")
            time.sleep(0.05)
        if self.args.mount_pprof_listen:
            eprint(f"mount pprof listener: {self.args.mount_pprof_listen}")
        return process

    @staticmethod
    def stop_fuse_mount(mountpoint, process):
        if process is None:
            return None
        if os.path.ismount(str(mountpoint)):
            subprocess.run(["fusermount3", "-u", str(mountpoint)], timeout=60, check=False,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            process.process.wait(timeout=60)
        except subprocess.TimeoutExpired:
            process.terminate()
        if os.path.ismount(str(mountpoint)):
            subprocess.run(["fusermount3", "-uz", str(mountpoint)], timeout=60, check=False,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if os.path.ismount(str(mountpoint)):
            return f"fuse mountpoint is still mounted: {mountpoint}"
        if process.poll() not in (0, None):
            return f"fuse mount exited rc={process.poll()} after unmount; see {process.log_path}"
        return None

    def run_mixed(self):
        files = self.mixed_file_count()
        direct, fuse = self.mixed_writer_counts()
        mountpoint = self.work / "fuse-mount"
        mountpoint.mkdir(parents=True, exist_ok=True)
        process = None
        stop_error = None
        before_backends = [backend_relative_files(root) for root in self.backend_roots()]
        try:
            process = self.start_fuse_mount(mountpoint)
            self.run_mixed_cell(
                f"mixed-write-n{files}-d{direct}-f{fuse}", mountpoint, files, direct, fuse,
            )
        finally:
            stop_error = self.stop_fuse_mount(mountpoint, process)
        if stop_error:
            raise RuntimeError(stop_error)
        self.usage("mixed-final")
        self.assert_rf3_replication(before_backends, self.backend_roots(), "mixed RF3")

    def run_mixed_cell(self, key, mountpoint, count, direct_writers, fuse_writers):
        if time.monotonic() >= self.deadline:
            raise RuntimeError(f"{key}: max total wall-time budget exhausted before new stage")
        if count < direct_writers + fuse_writers or count > MAX_OBJECTS:
            raise RuntimeError(f"{key}: invalid mixed write matrix")
        direct_files, fuse_files = self.mixed_lane_split(count, direct_writers, fuse_writers)
        self.account_objects("write", count)
        stage_dir = self.work / "results" / key
        stage_dir.mkdir(parents=True)
        direct_barrier = stage_dir / "direct-barrier"
        fuse_barrier = stage_dir / "fuse-barrier"
        direct_barrier.mkdir()
        fuse_barrier.mkdir()
        shared_start = stage_dir / "shared-start"
        (direct_barrier / "start").symlink_to("../shared-start")
        (fuse_barrier / "start").symlink_to("../shared-start")

        direct_runs = []
        direct_commands = []
        for worker, (start, worker_count) in enumerate(self.split(direct_files, direct_writers)):
            argv = [
                str(self.client), "-server", self.gateway, "-credentials", str(self.credentials / "client.json"),
                "-route", "proxy", "-action", "write", "-worker", str(worker), "-workers", str(direct_writers),
                "-start", str(start), "-count", str(worker_count), "-payload-bytes", str(MIXED_MATRIX["payload_bytes"]),
                "-salt", str(0xA100 + worker), "-sample-every", "0", "-barrier", str(direct_barrier),
                "-result", str(stage_dir / f"direct-worker-{worker}.json"),
                "-timeout", f"{self.args_stage_timeout}s", "-prefix", f"mixd{count}d{direct_writers}f{fuse_writers}",
                "-flat", "-full-readback", "-latency-samples",
            ]
            recorded = self.recorded(argv)
            direct_commands.append(recorded)
            process = OwnedProcess(
                f"{key}-direct-{worker}", argv, stage_dir, self.env,
                record_command=recorded, role="writer",
            )
            self.owned.append(process)
            self.writer_process_count += 1
            direct_runs.append((process, stage_dir / f"direct-worker-{worker}.json"))

        fuse_runs = []
        fuse_commands = []
        for worker, (start, worker_count) in enumerate(self.split(fuse_files, fuse_writers)):
            argv = [
                str(self.fuse_writer), "-root", str(mountpoint),
                "-prefix", f"mixf{count}d{direct_writers}f{fuse_writers}",
                "-worker", str(worker), "-workers", str(fuse_writers), "-start", str(start),
                "-count", str(worker_count), "-payload-bytes", str(MIXED_MATRIX["payload_bytes"]),
                "-salt", str(0xA200 + worker), "-barrier", str(fuse_barrier),
                "-result", str(stage_dir / f"fuse-worker-{worker}.json"),
                "-timeout", f"{self.args_stage_timeout}s",
            ]
            recorded = self.recorded(argv)
            fuse_commands.append(recorded)
            process = OwnedProcess(
                f"{key}-fuse-{worker}", argv, stage_dir, self.env,
                record_command=recorded, role="writer",
            )
            self.owned.append(process)
            self.writer_process_count += 1
            fuse_runs.append((process, stage_dir / f"fuse-worker-{worker}.json"))

        all_runs = direct_runs + fuse_runs
        try:
            wait_until(
                f"{key}: direct and fuse writers ready",
                lambda: (all((direct_barrier / f"ready-{i}").exists() for i in range(direct_writers)) and
                         all((fuse_barrier / f"ready-{i}").exists() for i in range(fuse_writers))),
                [process for process, _ in all_runs], min(120, max(1, self.remaining_budget())),
            )
        except Exception:
            for process, _ in all_runs:
                process.terminate()
            raise

        sampler = ProcSampler([process for process in self.owned if process.poll() is None]).start()
        interface_sampler = InterfaceSampler(self.args.network_interface)
        try:
            started = time.monotonic()
            stage_started_utc = utc_now_nanoseconds()
            if self.args.pprof:
                eprint(stage_start_event_line(key, "mixed_write", stage_started_utc))
            shared_start.write_text("")
            deadline = started + self.args_stage_timeout
            for process, _ in all_runs:
                remaining = min(max(1.0, deadline - time.monotonic()), self.remaining_budget())
                if remaining <= 0:
                    for owned, _ in all_runs:
                        owned.terminate()
                    raise RuntimeError(f"{key}: total wall-time budget exhausted during stage")
                try:
                    process.process.wait(timeout=remaining)
                except subprocess.TimeoutExpired:
                    process.terminate()
                    raise RuntimeError(f"{key}: mixed writer timeout")
            wall = time.monotonic() - started
            stage_finished_utc = utc_now_nanoseconds()
        finally:
            resources = sampler.finish()
            resources["network_interface"] = interface_sampler.finish()
        resources = publish_process_resources(resources, stage_dir / "process-resources.json")
        if self.args.pprof:
            eprint(stage_finish_event_line(
                key, "mixed_write", stage_started_utc, stage_finished_utc,
            ))

        errors = []

        def load_results(label, runs):
            loaded = []
            for process, result_path in runs:
                if result_path.exists():
                    try:
                        item = json.loads(result_path.read_text())
                    except ValueError as exc:
                        errors.append(f"{process.name}: invalid result: {exc}")
                        continue
                    loaded.append(item)
                    if item.get("error"):
                        errors.append(f"{process.name}: {item['error']}")
                else:
                    errors.append(f"{process.name}: no result (rc={process.poll()})")
                if process.poll() not in (None, 0):
                    errors.append(f"{process.name}: rc={process.poll()}")
            if len(loaded) != len(runs):
                errors.append(f"{key}: {label} results={len(loaded)}, workers={len(runs)}")
            return loaded

        def lane_summary(items, exact):
            latencies = sorted(
                int(value) for item in items for value in (item.get("latencies_us") or [])
            )
            operations = sum(int(item.get("operations", 0)) for item in items)
            starts = [int(item.get("measure_start_unix_ns", 0)) for item in items
                      if int(item.get("measure_start_unix_ns", 0)) > 0]
            finishes = [int(item.get("measure_finish_unix_ns", 0)) for item in items
                        if int(item.get("measure_finish_unix_ns", 0)) > 0]
            return {
                "operations": operations,
                "requested": sum(int(item.get("requested", 0)) for item in items),
                "failures": sum(int(item.get("failures", 0)) for item in items),
                "verified": sum(int(item.get("verified", 0)) for item in items),
                "bytes": sum(int(item.get("bytes", 0)) for item in items),
                "close_eintr": sum(int(item.get("close_eintr", 0)) for item in items),
                "latency_samples": len(latencies),
                "p50_us": exact_percentile(latencies, 50),
                "p95_us": exact_percentile(latencies, 95),
                "p99_us": exact_percentile(latencies, 99),
                "max_us": latencies[-1] if latencies else None,
                "measured_start_unix_ns": min(starts) if starts else None,
                "measured_finish_unix_ns": max(finishes) if finishes else None,
                "exact_samples_required": exact,
                "latencies": latencies,
                "measure_start_ns": starts,
                "measure_finish_ns": finishes,
            }

        direct_results = load_results("direct", direct_runs)
        fuse_results = load_results("fuse", fuse_runs)
        direct_lane = lane_summary(direct_results, True)
        fuse_lane = lane_summary(fuse_results, True)
        direct_whole_file_close = None
        try:
            direct_whole_file_close = aggregate_whole_file_close(direct_results, direct_files)
        except ValueError as exc:
            errors.append(f"{key}: direct whole-file close: {exc}")

        direct_checks = {}
        for item in direct_results:
            for name, value in (item.get("checks") or {}).items():
                direct_checks[name] = value
        fuse_checks = {}
        for item in fuse_results:
            for name, value in (item.get("checks") or {}).items():
                fuse_checks[name] = value
        if any(item.get("full_readback") is not True for item in direct_results):
            errors.append(f"{key}: direct lane omitted declared full readback")
        if any(not item.get("checks", {}).get("fuse_readback") for item in fuse_results):
            errors.append(f"{key}: fuse lane omitted declared full readback")
        if direct_lane["latency_samples"] != direct_lane["operations"]:
            errors.append(f"{key}: direct exact latency samples do not cover every operation")
        if fuse_lane["latency_samples"] != fuse_lane["operations"]:
            errors.append(f"{key}: fuse exact latency samples do not cover every operation")

        direct_start = direct_lane["measured_start_unix_ns"]
        direct_finish = direct_lane["measured_finish_unix_ns"]
        fuse_start = fuse_lane["measured_start_unix_ns"]
        fuse_finish = fuse_lane["measured_finish_unix_ns"]
        lane_overlap = bool(
            direct_start and direct_finish and fuse_start and fuse_finish and
            max(direct_start, fuse_start) < min(direct_finish, fuse_finish)
        )
        if not lane_overlap:
            errors.append(f"{key}: direct and fuse measured windows did not overlap")

        operations = direct_lane["operations"] + fuse_lane["operations"]
        failures = direct_lane["failures"] + fuse_lane["failures"]
        verified = direct_lane["verified"] + fuse_lane["verified"]
        bytes_done = direct_lane["bytes"] + fuse_lane["bytes"]
        latencies = sorted(direct_lane["latencies"] + fuse_lane["latencies"])
        direct_lane.pop("latencies")
        fuse_lane.pop("latencies")
        first_start_ns, last_finish_ns, effective_seconds, window_quality = global_measurement_window(
            direct_lane.pop("measure_start_ns") + fuse_lane.pop("measure_start_ns"),
            direct_lane.pop("measure_finish_ns") + fuse_lane.pop("measure_finish_ns"),
            wall,
        )
        success = (
            not errors and operations == count and failures == 0 and verified == count and
            direct_lane["requested"] == direct_files and fuse_lane["requested"] == fuse_files and
            direct_lane["operations"] == direct_files and fuse_lane["operations"] == fuse_files and
            direct_lane["verified"] == direct_files and fuse_lane["verified"] == fuse_files and
            len(latencies) == count and lane_overlap and direct_whole_file_close is not None
        )
        if not success and not errors:
            errors.append(f"{key}: incomplete mixed write or readback")
        checks = {
            "mixed_shared_start": "one shared marker released both independently ready lane barriers",
            "mixed_lane_overlap": str(lane_overlap).lower(),
            "mixed_direct_durable_closed": str(direct_whole_file_close is not None).lower(),
            "mixed_fuse_readback": str(bool(fuse_results) and all(
                item.get("checks", {}).get("fuse_readback") for item in fuse_results
            )).lower(),
        }
        self.stages.append({
            "key": key,
            "action": "mixed_write",
            "scale": count,
            "scale_kind": "namespace-population",
            "seeded_dataset_population": 0,
            "concurrency": direct_writers + fuse_writers,
            "direct_writer_processes": direct_writers,
            "fuse_application_processes": fuse_writers,
            "client_processes": direct_writers + fuse_writers,
            "mount_processes": 1,
            "client_payload_bytes_argument": int(MIXED_MATRIX["payload_bytes"]),
            "operations": operations,
            "requested": count,
            "full_readback": True,
            "successes": operations,
            "failures": failures,
            "errors": errors,
            "bytes": bytes_done,
            "timed_bytes": bytes_done,
            "verified_operations": verified,
            "p50_us": exact_percentile(latencies, 50),
            "p95_us": exact_percentile(latencies, 95),
            "p99_us": exact_percentile(latencies, 99),
            "max_us": latencies[-1] if latencies else None,
            "latency_sample_count": len(latencies),
            "percentile_method": (
                "exact nearest-rank over every file's per-operation wall time; lane percentiles stay separate "
                "and combined percentiles diagnose the heterogeneous cross-lane completion tail"
            ),
            "wall_seconds": round(wall, 6),
            "global_measurement_seconds": round(effective_seconds, 9),
            "global_first_start_unix_ns": first_start_ns,
            "global_last_finish_unix_ns": last_finish_ns,
            "throughput_window": window_quality,
            "stage_ops_per_second": round(operations / wall, 3) if wall > 0 else None,
            "ops_per_second": round(operations / effective_seconds, 3) if effective_seconds > 0 else None,
            "MiB_per_second": round(bytes_done / (1 << 20) / effective_seconds, 6)
            if effective_seconds > 0 else None,
            "operation_record_domain": (
                "successful files; direct and FUSE operations are both file completions but use different client paths"
            ),
            "direct_lane": direct_lane,
            "fuse_lane": fuse_lane,
            "whole_file_close": direct_whole_file_close,
            "direct_checks": direct_checks,
            "fuse_checks": fuse_checks,
            "observed_mount": {
                "mount_processes": 1,
                "kernel_fuse": True,
                "whole_file_coalescing": "disabled",
            },
            "checks": checks,
            "confirmation_boundary": (
                "SDK direct: RF3 backend commit + explicit File.Sync(true) + durable_closed before success; "
                "FUSE: O_EXCL/Write/fsync/close through one product mount; readback for both lanes follows the "
                "shared measured window"
            ),
            "worker_commands": {"direct": direct_commands, "fuse": fuse_commands},
            "worker_command_template": direct_commands[0] if direct_commands else None,
            "setup_only": False,
            "started_utc": stage_started_utc,
            "resources": resources,
            "success": success,
        })
        self.max_measured_operations_per_stage = max(self.max_measured_operations_per_stage, operations)
        self.max_requested_operations_per_stage = max(self.max_requested_operations_per_stage, count)
        self.total_measured_operations += operations
        self.logical_written_bytes += bytes_done
        self.data_payload_bytes_written += bytes_done
        eprint(
            f"{key}: ops={operations}/{count} direct={direct_writers} fuse={fuse_writers} "
            f"wall={wall:.3f}s effective={effective_seconds:.3f}s overlap={lane_overlap}"
        )
        if errors:
            raise RuntimeError(f"{key}: mixed writer failures: {errors[:8]}")
        if not success:
            raise RuntimeError(f"{key}: expected {count}, got {operations}")

    def run_fuse(self):
        if self.args.whole_file_coalesce_window_us or self.args.whole_file_coalesce_max != 8:
            raise RuntimeError("fuse profile does not exercise whole-file coalescing; keep the window at 0")
        files = int(self.args.fuse_files)
        writers = [int(part) for part in str(self.args.fuse_writers).split(",")]
        mountpoint = self.work / "fuse-mount"
        mountpoint.mkdir(parents=True, exist_ok=True)
        process = None
        stop_error = None
        try:
            process = self.start_fuse_mount(mountpoint)
            for processes in writers:
                self.run_fuse_cell(
                    f"fuse-write-c{processes}", mountpoint, files,
                    processes, prefix=f"fusew{processes}",
                )
            self.usage("fuse-final")
        finally:
            stop_error = self.stop_fuse_mount(mountpoint, process)
        if stop_error:
            raise RuntimeError(stop_error)

    def run_fuse_cell(self, key, mountpoint, count, workers, prefix):
        if time.monotonic() >= self.deadline:
            raise RuntimeError(f"{key}: max total wall-time budget exhausted before new stage")
        if count < 1 or count > MAX_OBJECTS or count < workers:
            raise RuntimeError(f"{key}: invalid fuse write matrix")
        self.account_objects("write", count)
        stage_dir = self.work / "results" / key
        stage_dir.mkdir(parents=True)
        barrier = stage_dir / "barrier"
        barrier.mkdir()
        pieces = self.split(count, workers)
        runs = []
        for worker, (start, worker_count) in enumerate(pieces):
            argv = [
                str(self.fuse_writer), "-root", str(mountpoint), "-prefix", prefix,
                "-worker", str(worker), "-workers", str(workers), "-start", str(start),
                "-count", str(worker_count), "-payload-bytes", str(FUSE_MATRIX["payload_bytes"]),
                "-salt", "153", "-barrier", str(barrier),
                "-result", str(stage_dir / f"worker-{worker}.json"),
                "-timeout", f"{self.args_stage_timeout}s",
            ]
            process = OwnedProcess(f"{key}-app-{worker}", argv, stage_dir, self.env, role="writer")
            self.owned.append(process)
            runs.append((process, stage_dir / f"worker-{worker}.json"))
        try:
            wait_until(
                f"{key}: all application writers ready",
                lambda: all((barrier / f"ready-{i}").exists() for i in range(workers)),
                [process for process, _ in runs], min(120, max(1, self.remaining_budget())),
            )
        except Exception:
            for process, _ in runs:
                process.terminate()
            raise
        started = time.monotonic()
        (barrier / "start").write_text("")
        for process, _ in runs:
            remaining = min(max(1.0, self.remaining_budget()), self.args_stage_timeout)
            try:
                process.process.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                process.terminate()
                raise RuntimeError(f"{key}: application writer timeout")
        wall = time.monotonic() - started
        results, errors = [], []
        for process, result_path in runs:
            if result_path.exists():
                try:
                    item = json.loads(result_path.read_text())
                except ValueError as exc:
                    errors.append(f"{process.name}: invalid result: {exc}")
                    continue
                results.append(item)
                if item.get("error"):
                    errors.append(f"{process.name}: {item['error']}")
            else:
                errors.append(f"{process.name}: no result (rc={process.poll()})")
            if process.poll() not in (None, 0):
                errors.append(f"{process.name}: rc={process.poll()}")
        operations = sum(int(item.get("operations", 0)) for item in results)
        failures = sum(int(item.get("failures", 0)) for item in results)
        bytes_done = sum(int(item.get("bytes", 0)) for item in results)
        verified = sum(int(item.get("verified", 0)) for item in results)
        close_eintr = sum(int(item.get("close_eintr", 0)) for item in results)
        latencies = [int(value) for item in results for value in (item.get("latencies_us") or [])]
        measurement = max((float(item.get("measurement_seconds", 0)) for item in results), default=0.0)
        checks = {}
        for item in results:
            for name, value in (item.get("checks") or {}).items():
                checks[name] = value
        success = (not errors and len(results) == workers and operations == count and
                   failures == 0 and verified == count and len(latencies) == count)
        if not success and not errors:
            errors.append(f"{key}: incomplete fuse write or readback")
        self.stages.append({
            "key": key,
            "action": "fuse_write",
            "scale": count,
            "scale_kind": "namespace-population",
            "seeded_dataset_population": 0,
            "concurrency": workers,
            "client_payload_bytes_argument": int(FUSE_MATRIX["payload_bytes"]),
            "operations": operations,
            "requested": count,
            "setup_only": False,
            "successes": operations,
            "failures": failures,
            "errors": errors,
            "bytes": bytes_done,
            "timed_bytes": bytes_done,
            "verified_operations": verified,
            "close_eintr": close_eintr,
            "p50_us": exact_percentile(latencies, 50),
            "p95_us": exact_percentile(latencies, 95),
            "p99_us": exact_percentile(latencies, 99),
            "max_us": max(latencies) if latencies else None,
            "percentile_method": (
                "exact nearest-rank over every file's O_EXCL+Write+Sync+Close wall time "
                "across all writers in the cell"
            ),
            "wall_seconds": round(wall, 6),
            "measurement_seconds_max": round(measurement, 6),
            "stage_ops_per_second": round(operations / wall, 3) if wall > 0 else None,
            "ops_per_second": round(operations / measurement, 3) if measurement > 0 else None,
            "MiB_per_second": round(bytes_done / (1 << 20) / measurement, 6) if measurement > 0 else None,
            "operation_record_domain": (
                "successful files created by ordinary POSIX O_EXCL/Write/Sync/Close through "
                "one product FUSE mount process; one record is one file"
            ),
            "checks": checks,
            "success": success,
            "observed_mount": {
                "mount_processes": 1,
                "kernel_fuse": True,
                "whole_file_coalescing": "disabled; separated FUSE writes use core chunked WriteAt",
            },
        })
        self.max_measured_operations_per_stage = max(self.max_measured_operations_per_stage, operations)
        self.max_requested_operations_per_stage = max(self.max_requested_operations_per_stage, count)
        self.total_measured_operations += operations
        self.logical_written_bytes += bytes_done
        self.data_payload_bytes_written += bytes_done
        eprint(f"{key}: ops={operations} c={workers} wall={wall:.3f}s measured={measurement:.3f}s")
        if errors:
            raise RuntimeError(f"{key}: fuse writer failures: {errors[:8]}")
        if not success:
            raise RuntimeError(f"{key}: expected {count}, got {operations}")

    def run_coalesce(self):
        files = self.coalesce_file_count()
        payload_bytes = COALESCE_MATRIX["payload_bytes"]
        for concurrency in COALESCE_MATRIX["threads"]:
            self.current_scale = files
            self.run_workers(
                f"coalesce-write-c{concurrency}", "write", files, 1,
                threads=concurrency, flat=True,
                prefix=f"coal-w{concurrency}", payload_bytes=payload_bytes,
                salt=0x7770 + concurrency, sample_every=0, full_readback=True,
            )
        self.usage("coalesce-final")

    def run_writepath(self):
        files = self.writepath_file_count()
        payload_bytes = WRITEPATH_MATRIX["payload_bytes"]
        before_backends = [backend_relative_files(root) for root in self.backend_roots()]
        for concurrency in self.writepath_writer_counts():
            self.current_scale = files
            self.run_workers(
                f"writepath-write-n{files}-c{concurrency}", "write", files, concurrency,
                prefix=f"wp{files}c{concurrency}", payload_bytes=payload_bytes,
                salt=0x8800 + concurrency, sample_every=0, flat=True, full_readback=True,
            )
        self.usage("writepath-final")
        self.assert_rf3_replication(before_backends, self.backend_roots(), "writepath RF3")

    def run_batchcmp(self):
        files = self.args.batchcmp_files
        batch_k = 8
        batches = files // batch_k
        payload_bytes = 65536
        self.current_scale = files
        # Warm both branches before timing; setup-only stages are excluded from
        # the measured matrix. Names are distinct from the measured prefixes.
        self.run_workers(
            "batchcmp-warm-scalar", "write", 64, 1,
            prefix="batchcmp-warm-scalar", payload_bytes=payload_bytes, salt=0x7101,
            setup=True, sample_every=0, flat=True, full_readback=True,
        )
        self.run_workers(
            "batchcmp-warm-batch", "write_batch", 8, 1,
            prefix="batchcmp-warm-batch", payload_bytes=payload_bytes, salt=0x7102,
            setup=True, sample_every=0, flat=True, batch_k=batch_k,
        )
        before_backends = [backend_relative_files(root) for root in self.backend_roots()]
        branches = [
            (f"batchcmp-scalar-{files}-c1", "write", files, dict(
                prefix="batchcmp-scalar", payload_bytes=payload_bytes, salt=0x7201,
                sample_every=0, flat=True, full_readback=True)),
            (f"batchcmp-k8-{files}-c1", "write_batch", batches, dict(
                prefix="batchcmp-k8", payload_bytes=payload_bytes, salt=0x7202,
                sample_every=0, flat=True, batch_k=batch_k, requested=files)),
        ]
        if self.args.batchcmp_order == "batch-first":
            branches.reverse()
        for key, action, count, options in branches:
            self.run_workers(key, action, count, 1, **options)
        self.usage("batchcmp-final")
        self.assert_rf3_replication(before_backends, self.backend_roots(), "batchcmp RF3")

    def run_cap_1m(self):
        matrix = CAP_1M_MATRIX
        self.correctness_ranges()
        if self.namespace_entries_live != 0:
            raise RuntimeError(
                "1M flat seed requires an empty namespace, "
                f"files={self.namespace_files_live} dirs={self.namespace_directories_live}"
            )
        scale = int(matrix["file_count"])
        dataset = "meta1000000"
        self.current_scale = scale
        self.seed_dataset(
            dataset, scale, 0, 1, empty=True, flat=True,
        )
        for action, concurrency_values in matrix["actions"].items():
            for concurrency in concurrency_values:
                self.run_workers(
                    f"{action}-n{scale}-c{concurrency}", action, scale, concurrency,
                    dataset=dataset, population=scale, flat=True,
                )
        self.usage("final")

    def run_evidence(self):
        matrix = EVIDENCE_MATRIX
        all_c = matrix["all_concurrency"]
        data_payload = self.args.data_payload_bytes
        append_payload = self.args.append_payload_bytes
        self.correctness_ranges()

        # Start with immutable namespace-read datasets. Each is removed before
        # the next large allocation so the runner never holds more than the
        # strict 1,000,000-file cap at once.
        for scale in matrix["metadata_scales_all_concurrency"]:
            dataset = f"meta{scale}"
            self.current_scale = scale
            self.seed_dataset(dataset, scale, 0, 1, empty=True)
            self.run_metadata_reads(scale, all_c, dataset)
            self.delete_dataset(dataset, scale)
        scale = 100_000
        dataset = f"meta{scale}"
        self.current_scale = scale
        self.seed_dataset(dataset, scale, 0, 1, empty=True)
        # Take the snapshot while the namespace is bounded and the retained
        # journal is still small. Authority limits one CPFSAUS1 payload to
        # 1 GiB; attempting this after the 1M-file seed would turn a bounded
        # benchmark into an unsupported over-limit snapshot test.
        self.snapshot(f"snapshot-before-1m-n{scale}")
        self.run_metadata_reads(scale, matrix["metadata_100k_concurrency"], dataset)
        self.delete_dataset(dataset, scale)

        for scale in matrix["mutation_scales_all_concurrency"]:
            self.run_mutation_scale(scale, all_c)
        self.run_mutation_scale(matrix["mutation_large_scale"], matrix["mutation_large_concurrency"])
        self.run_cas_scale(matrix["cas_scale_all_concurrency"], all_c)
        self.run_cas_scale(10_000, matrix["cas_10k_concurrency"])
        self.run_cas_race()

        rf3_checked = False
        for scale in matrix["data_scales_all_concurrency"]:
            self.current_scale = scale
            read_dataset = f"readdata{scale}"
            append_dataset = f"appenddata{scale}"
            before_seed = self.usage_snapshots[-1]
            before_backends = [backend_relative_files(root) for root in self.backend_roots()]
            self.seed_dataset(read_dataset, scale, data_payload, 0x1111, empty=False)
            if not rf3_checked:
                after_seed = self.usage(f"rf3-check-{scale}")
                self.assert_rf3_replication(before_backends, self.backend_roots(), f"RF3 seed-{scale}")
                rf3_checked = True
            self.seed_dataset(append_dataset, scale, 0, 1, empty=True)
            for concurrency in all_c:
                self.run_workers(f"randomread-n{scale}-c{concurrency}", "random_read", scale, concurrency,
                                 dataset=read_dataset, payload_bytes=data_payload, salt=0x1111,
                                 randomize=True, population=scale)
            write_prefixes = []
            for concurrency in all_c:
                salt = 0x2000 + concurrency + scale
                self.run_workers(f"randomwrite-n{scale}-c{concurrency}", "random_write", scale, concurrency,
                                 dataset=read_dataset, payload_bytes=data_payload, salt=salt,
                                 sample_every=max(1, scale // 64), randomize=True, population=scale)
                self.run_workers(f"verify-randomwrite-n{scale}-c{concurrency}", "verify_dataset",
                                 min(scale, 64), 1, dataset=read_dataset, payload_bytes=data_payload, salt=salt,
                                 requested=min(scale, 64), randomize=True, population=scale)
            for concurrency in all_c:
                salt = 0x3000 + concurrency + scale
                self.run_workers(f"append-n{scale}-c{concurrency}", "append", scale, concurrency,
                                 dataset=append_dataset, payload_bytes=append_payload, salt=salt,
                                 sample_every=max(1, scale // 64))
            for concurrency in all_c:
                prefix = f"writedata{scale}c{concurrency}"
                write_prefixes.append(prefix)
                salt = 0x4000 + concurrency + scale
                self.run_workers(f"write-n{scale}-c{concurrency}", "write", scale, concurrency,
                                 prefix=prefix, payload_bytes=data_payload, salt=salt,
                                 sample_every=max(1, scale // 64))
                self.run_workers(f"verify-write-n{scale}-c{concurrency}", "verify_dataset",
                                 min(scale, 64), 1, dataset=prefix, payload_bytes=data_payload, salt=salt,
                                 requested=min(scale, 64), randomize=True, population=scale)
            for prefix in write_prefixes:
                self.delete_dataset(prefix, scale)
            self.delete_dataset(read_dataset, scale)
            self.delete_dataset(append_dataset, scale)

        large_read_scale = matrix["data_large_read_scale"]
        self.current_scale = large_read_scale
        large_read = f"readdata{large_read_scale}"
        self.seed_dataset(large_read, large_read_scale, data_payload, 0x1111, empty=False)
        self.usage("data-peak-100000")
        self.run_workers(f"randomread-n{large_read_scale}-c32", "random_read", large_read_scale, 32,
                         dataset=large_read, payload_bytes=data_payload, salt=0x1111,
                         randomize=True, population=large_read_scale)
        self.delete_dataset(large_read, large_read_scale)

        for scale, concurrency_values in matrix["chunk_cells"].items():
            cap = min(scale, matrix["chunk_operation_cap"])
            for concurrency in concurrency_values:
                self.current_scale = scale
                prefix = f"chunk{scale}c{concurrency}"
                self.run_workers(f"chunkwrite-n{scale}-c{concurrency}", "chunk_write", cap, concurrency,
                                 prefix=prefix, payload_bytes=matrix["chunk_scale"],
                                 salt=0x5000 + concurrency + scale, sample_every=32,
                                 scale_label=f"operations={cap}")
                self.delete_dataset(prefix, cap)
        for scale, concurrency_values in matrix["sync_cells"].items():
            cap = min(scale, matrix["sync_operation_cap"])
            for concurrency in concurrency_values:
                self.current_scale = scale
                prefix = f"sync{scale}c{concurrency}"
                self.run_workers(f"sync-n{scale}-c{concurrency}", "sync", cap, concurrency,
                                 prefix=prefix, payload_bytes=data_payload,
                                 salt=0x6000 + concurrency + scale, sample_every=64,
                                 scale_label=f"operations={cap}")
                self.delete_dataset(prefix, cap)

        self.usage("final")

    def run_full(self):
        matrix = FULL_MATRIX
        all_c = matrix["all_concurrency"]
        data_payload = self.args.data_payload_bytes
        append_payload = self.args.append_payload_bytes
        self.correctness_ranges()

        # Metadata read datasets stay immutable while the matrix is measured.
        for scale in matrix["metadata_scales"]:
            self.current_scale = scale
            dataset = f"meta{scale}"
            flat = scale == 1_000_000
            self.seed_dataset(dataset, scale, 0, 1, empty=True, flat=flat)
            if scale == 100_000:
                self.snapshot("snapshot-before-1m-n100000")
            concurrency_values = matrix["metadata_1m_concurrency"] if scale == 1_000_000 else all_c
            for action in ("lookup", "stat", "open", "list"):
                values = [1] if flat and action == "list" else concurrency_values
                for concurrency in values:
                    self.run_workers(f"{action}-n{scale}-c{concurrency}", action, scale, concurrency,
                                     dataset=dataset, population=scale, flat=flat)
            self.delete_dataset(dataset, scale, flat=flat)

        # Rename mutates only dedicated datasets and keeps one generation marker.
        for scale in matrix["metadata_scales"][:3]:
            self.current_scale = scale
            dataset = f"rename{scale}"
            self.seed_dataset(dataset, scale, 0, 1, empty=True)
            generation = "f"
            concurrency_values = [32] if scale == matrix["large_mutation_scale"] else all_c
            for concurrency in concurrency_values:
                target = "r" if generation == "f" else "f"
                self.run_workers(f"rename-n{scale}-c{concurrency}", "rename", scale, concurrency,
                                 dataset=dataset, rename_from=generation, rename_to=target)
                generation = target
            self.delete_dataset(dataset, scale, rename_from=generation)

        # Create and delete share each dataset; deletion is an independently
        # measured stage and also prevents namespace cardinality from growing.
        for scale in matrix["metadata_scales"]:
            values = all_c
            if scale == matrix["large_mutation_scale"]:
                values = matrix["large_mutation_concurrency"]
            elif scale == 1_000_000:
                values = matrix["one_million_mutation"]
            for concurrency in values:
                self.current_scale = scale
                prefix = f"mut{scale}c{concurrency}"
                flat = scale == 1_000_000
                self.run_workers(f"create-n{scale}-c{concurrency}", "create", scale, concurrency,
                                 prefix=prefix, flat=flat)
                self.delete_dataset(prefix, scale, flat=flat)
                self.usage(f"after-create-delete-{scale}-c{concurrency}")

        # Data datasets and data-side workloads.
        data_scales = list(matrix["data_scales"])
        if matrix["large_data_scale"]:
            data_scales.append(matrix["large_data_scale"])
        rf3_checked = False
        for scale in data_scales:
            self.current_scale = scale
            read_dataset = f"readdata{scale}"
            append_dataset = f"appenddata{scale}"
            before_seed = self.usage_snapshots[-1]
            before_backends = [backend_relative_files(root) for root in self.backend_roots()]
            self.seed_dataset(read_dataset, scale, data_payload, 0x1111, empty=False)
            if not rf3_checked:
                after_seed = self.usage(f"rf3-check-{scale}")
                self.assert_rf3_replication(before_backends, self.backend_roots(), f"RF3 seed-{scale}")
                rf3_checked = True
            self.seed_dataset(append_dataset, scale, 0, 1, empty=True)
            values = [32] if scale == matrix["large_data_scale"] else all_c
            for concurrency in values:
                self.run_workers(f"randomread-n{scale}-c{concurrency}", "random_read", scale, concurrency,
                                 dataset=read_dataset, payload_bytes=data_payload, salt=0x1111,
                                 randomize=True, population=scale)
            write_prefixes = []
            for concurrency in values:
                salt = 0x2000 + concurrency + scale
                self.run_workers(f"randomwrite-n{scale}-c{concurrency}", "random_write", scale, concurrency,
                                 dataset=read_dataset, payload_bytes=data_payload, salt=salt,
                                 sample_every=max(1, scale // 64), randomize=True, population=scale)
                self.run_workers(f"verify-randomwrite-n{scale}-c{concurrency}", "verify_dataset",
                                 min(scale, 64), 1, dataset=read_dataset,
                                 payload_bytes=data_payload, salt=salt, requested=min(scale, 64),
                                 randomize=True, population=scale)
            for concurrency in values:
                salt = 0x3000 + concurrency + scale
                self.run_workers(f"append-n{scale}-c{concurrency}", "append", scale, concurrency,
                                 dataset=append_dataset, payload_bytes=append_payload, salt=salt,
                                 sample_every=max(1, scale // 64))
            for concurrency in values:
                prefix = f"writedata{scale}c{concurrency}"
                write_prefixes.append(prefix)
                salt = 0x4000 + concurrency + scale
                self.run_workers(f"write-n{scale}-c{concurrency}", "write", scale, concurrency,
                                 prefix=prefix, payload_bytes=data_payload, salt=salt,
                                 sample_every=max(1, scale // 64))
                self.run_workers(f"verify-write-n{scale}-c{concurrency}", "verify_dataset",
                                 min(scale, 64), 1, dataset=prefix,
                                 payload_bytes=data_payload, salt=salt, requested=min(scale, 64),
                                 randomize=True, population=scale)
            for prefix in write_prefixes:
                self.delete_dataset(prefix, scale)
            self.delete_dataset(read_dataset, scale)
            self.delete_dataset(append_dataset, scale)

        # Full chunk writes and explicit backend-sync-only operations are capped
        # to 128 files per cell to keep retained immutable history bounded.
        for scale in (1000, 10_000, 100_000):
            if scale == 100_000:
                values = [32]
            elif scale == 10_000:
                values = [1, 32]
            else:
                values = all_c
            cap = min(scale, 128)
            for concurrency in values:
                self.current_scale = scale
                chunk_prefix = f"chunk{scale}c{concurrency}"
                self.run_workers(f"chunkwrite-n{scale}-c{concurrency}", "chunk_write", cap, concurrency,
                                 prefix=chunk_prefix, payload_bytes=matrix["chunk_scale"],
                                 salt=0x5000 + concurrency + scale, sample_every=64,
                                 scale_label=f"operations={cap}")
                sync_prefix = f"sync{scale}c{concurrency}"
                self.run_workers(f"sync-n{scale}-c{concurrency}", "sync", cap, concurrency,
                                 prefix=sync_prefix, payload_bytes=data_payload,
                                 salt=0x6000 + concurrency + scale, sample_every=128,
                                 scale_label=f"operations={cap}")
                self.delete_dataset(chunk_prefix, cap)
                self.delete_dataset(sync_prefix, cap)

        self.usage("final")

    def report(self, success, error=None):
        final_usage = self.usage_snapshots[-1] if self.usage_snapshots else None
        peak_usage = max(
            (item for item in self.usage_snapshots if int(item.get("apparent_bytes", 0)) >= 0),
            key=lambda item: int(item.get("apparent_bytes", 0)), default=None,
        )
        logical = self.logical_written_bytes
        if final_usage:
            final_usage["logical_write_bytes_recorded"] = logical
            final_usage["data_payload_bytes_written"] = self.data_payload_bytes_written
            final_usage["namespace_files_live"] = self.namespace_files_live
            final_usage["namespace_directories_live"] = self.namespace_directories_live
            final_usage["namespace_entries_live"] = self.namespace_entries_live
            final_usage["namespace_files_high_water"] = self.namespace_files_high_water
            final_usage["namespace_entries_high_water"] = self.namespace_entries_high_water
            try:
                final_usage["work_directory_usage"] = directory_usage(self.work)
                disk = shutil.disk_usage(self.work_root)
                final_usage["work_filesystem"] = {
                    "total_bytes": disk.total, "used_bytes": disk.used, "free_bytes": disk.free,
                }
            except OSError as exc:
                final_usage["usage_error"] = repr(exc)
        if peak_usage:
            peak_logical = int(peak_usage.get("logical_write_bytes_at_checkpoint", 0))
            self.storage_usage = {
                "checkpoint_label": peak_usage["label"],
                "objects": peak_usage["objects"],
                "apparent_bytes": peak_usage["apparent_bytes"],
                "allocated_bytes": peak_usage["allocated_bytes"],
                "logical_write_bytes_at_peak_checkpoint": peak_logical,
                "backend_to_logical_ratio": round(peak_usage["apparent_bytes"] / peak_logical, 6) if peak_logical else None,
                "allocated_to_logical_ratio": round(peak_usage["allocated_bytes"] / peak_logical, 6) if peak_logical else None,
                "codec": "raw",
                "payload_compression_ratio": 1.0 if logical else None,
                "deduplication": "not separately claimed; deterministic payloads vary by file index and salt",
                "ratio_scope": (
                    "same-checkpoint observed backend RF3 bytes divided by logical API write bytes recorded "
                    "at that checkpoint; includes replication and object/inventory overhead; not a codec ratio"
                ),
            }
        else:
            self.storage_usage = None
        actual_matrix = actual_stage_matrix(self.stages)
        batchcmp_evidence = None
        if self.args.profile == "batchcmp":
            batchcmp_evidence = batchcmp_execution_evidence(self.stages, self.plan)
            if not batchcmp_evidence["matches_declared_plan"]:
                success = False
                error = error or "; ".join(batchcmp_evidence["errors"])
        grouped = defaultdict(list)
        for stage in self.stages:
            if stage.get("setup_only") or not stage.get("ops_per_second"):
                continue
            grouped[(stage["action"], stage["scale"])].append(stage)
        scaling = []
        for (action, scale), rows in sorted(grouped.items(), key=lambda item: (item[0][0], isinstance(item[0][1], str), str(item[0][1]))):
            baseline = next((row for row in rows if int(row["concurrency"]) == 1), None)
            if not baseline:
                continue
            points = []
            for row in sorted(rows, key=lambda item: int(item["concurrency"])):
                points.append({
                    "concurrency": int(row["concurrency"]),
                    "ops_per_second": row.get("ops_per_second"),
                    "MiB_per_second": row.get("MiB_per_second"),
                    "p99_us": row.get("p99_us"),
                    "observed_ratio_vs_first_cell": round(
                        float(row["ops_per_second"]) / float(baseline["ops_per_second"]), 6
                    ) if baseline.get("ops_per_second") else None,
                })
            confounders = [
                "each cell executes once in ascending concurrency order",
                "there is no repeated or interleaved c=1 confirmation",
            ]
            if action in {"random_write", "append"}:
                confounders.extend([
                    "later cells reuse a warm mutable dataset",
                    "random_write retains another immutable version per cell",
                    "append permanently enlarges every file in the dataset",
                ])
            scaling.append({
                "action": action,
                "scale": scale,
                "comparison_class": "ordered_observed_only",
                "causal_concurrency_effect_supported": False,
                "confounders": confounders,
                "points": points,
            })
        matrix_reasons = {
            "chunk_sync": "operation-only cells: 128 chunk-write and 256 backend-sync caps; scale is an operation-count label, not a seeded namespace population",
            "raid_ec": "SKIP: this run uses three independent Local RF3 Data backends, not RAID/EC layouts",
        }
        if self.args.profile == "evidence":
            matrix_reasons.update({
                "1m_metadata_reads": "not in evidence: the separate cap1m profile proves flat 1M lookup/stat at c=32 and identity-checked list at c=1",
                "1m_mutations": "timed create/delete/rename stop at 100k; no 1M mutation is inferred from cap1m",
                "1m_data": "not run in this profile; RF3 payloads and retained immutable history require a separately measured device/time envelope",
                "100k_data": "random read at c=32 only; mutable 100k data workloads were omitted to bound retained RF3 history",
                "cas": "public EntryVersion + RenameEntryCAS; CAS cell latencies time only the RenameEntryCAS RPC, while the version observation is setup; the two-process create-if-absent race requires one version-conflict loser",
            })
        elif self.args.profile == "cap1m":
            matrix_reasons.update({
                "1m_setup_create": "exactly 1,000,000 flat regular files created by 32 independent SDK processes; setup-only, not timed Create throughput",
                "1m_metadata_reads": "lookup/stat at c=32 and exact-name+unique-inode identity-checked list at c=1 after the cap-scale seed",
                "other_actions": "not run in this dedicated cap profile; actual_matrix and not_run are authoritative",
            })
        else:
            matrix_reasons.update({
                "1m_metadata_reads": "lookup/stat/open at c=1/32 and identity-checked list at c=1 for the flat 1M namespace; other cells use 1k/10k/100k",
                "1m_data": "not run in this profile; RF3 payloads and retained immutable history require a separately measured device/time envelope",
            })
        result = {
            "version": 1,
            "success": success,
            "error": error,
            "started_utc": getattr(self, "started_utc", None),
            "finished_utc": utc_now_nanoseconds(),
            "profile": self.args.profile,
            **({"batchcmp_execution": batchcmp_evidence} if batchcmp_evidence is not None else {}),
            "plan": self.plan if getattr(self, "plan_accepted", False) else unaccepted_plan(
                self.args.profile,
                getattr(self.args, "data_payload_bytes", None),
                getattr(self.args, "append_payload_bytes", None),
            ),
            "execution_progress": {
                "plan_accepted": getattr(self, "plan_accepted", False),
                "cluster_started": bool(self.startup_processes),
                "stages_recorded": len(self.stages),
                "stages_scope": (
                    "completed observations; the top-level success and error fields remain the qualification "
                    "gate and are emitted even when startup or cleanup fails"
                ),
            },
            "artifact_contract": {
                "report": str(self.artifact_paths[0]),
                "summary": str(self.artifact_paths[1]),
                "size_sha256_manifest": str(self.artifact_paths[2]),
                "manifest": str(self.artifact_paths[2]),
                "paths_distinct": True,
                "overwrite_requires_explicit_flag": True,
                "note": (
                    "the summary embeds final report bytes/SHA256; the manifest embeds final report "
                    "and summary bytes/SHA256; report bytes cannot contain their own final digest"
                ),
            },
            "object_limit": {
                "maximum_per_domain": MAX_OBJECTS,
                "hard_cap_domains": [
                    "regular_file_objects_live_and_high_water",
                    "benchmark_created_directories_live_and_high_water",
                    "namespace_entries_live_and_high_water",
                    "measured_operation_records_per_stage",
                ],
                "cap_domain_details": {
                    "regular_files": {
                        "enforced": True,
                        "scope": "live and high-water named regular files created by this runner",
                    },
                    "directories": {
                        "enforced": True,
                        "scope": ("live and high-water benchmark-created directories; cap1m additionally "
                                  "uses an exact root ReadDirectory that rejects every unexpected kind/name"),
                    },
                    "namespace_entries": {
                        "enforced": True,
                        "scope": "regular files plus benchmark-created directories, excluding the volume root",
                    },
                    "operation_records": {
                        "enforced": True,
                        "scope": "logical workload records per stage; not cumulative and not RPC count",
                    },
                    "backend_object_files": {
                        "enforced": False,
                        "scope": "observed checkpoint-only RF3 physical files; replication is reported separately",
                    },
                },
                "root_directory_inode_counted": False,
                "cap_scope_note": (
                    "The 1,000,000 limit is enforced independently for live/high-water regular files, "
                    "benchmark-created directories, total namespace entries, and logical operation records "
                    "within one stage. It is not a cumulative all-stage operation cap, an RPC cap, or a "
                    "physical RF3 backend-object cap; those values are reported separately and are not claimed "
                    "to remain below 1,000,000. The volume root inode is not included."
                ),
                "operation_cap_scope": "per_stage_logical_workload_records",
                "cumulative_operation_cap_enforced": False,
                "physical_rf3_object_cap_enforced": False,
                "resolution": object_limit_resolution(
                    self.namespace_files_high_water,
                    self.namespace_directories_high_water,
                    self.namespace_entries_high_water,
                ),
                "regular_files_live": self.namespace_files_live,
                "directories_live": self.namespace_directories_live,
                "namespace_entries_live": self.namespace_entries_live,
                "regular_files_high_water": self.namespace_files_high_water,
                "directories_high_water": self.namespace_directories_high_water,
                "namespace_entries_high_water": self.namespace_entries_high_water,
                "max_measured_operations_per_stage": self.max_measured_operations_per_stage,
                "max_requested_operations_per_stage": self.max_requested_operations_per_stage,
                "cumulative_measured_operations_all_stages": self.total_measured_operations,
                "cumulative_setup_only_operations_all_stages": self.total_setup_operations,
                "operation_record_definition": (
                    "one client workload operation; a data operation may execute several RPCs and a list "
                    "entry is counted as one record while pagination is not counted as thousands of records"
                ),
                "backend_object_files_observed_peak": self.backend_object_files_peak,
                "backend_object_files_observation_scope": "checkpoint samples only; transient peaks can be missed",
                "backend_object_files_cap": {
                    "enforced_against_1m": False,
                    "reason": (
                        "RF3 physically replicates storage objects across independent Data backends; this is "
                        "reported as storage amplification, not silently mixed into client-visible namespace "
                        "object or operation caps"
                    ),
                },
            },
            "matrix_reasons": matrix_reasons,
            "skips": self.skips,
            "unsupported": self.skips,
            "measurement_domains": {
                "network_throughput": {
                    "status": "observed_host_interface_not_application_payload",
                    "interface": self.args.network_interface,
                    "reason": (
                        "per-stage /sys/class/net counters include unrelated host traffic; loopback "
                        "counts both tx and rx. They are not per-request or per-writer attribution."
                    ),
                },
                "raft_commit_latency": {"status": "unsupported", "reason": "no per-commit tracing"},
                "fencing_latency": {"status": "unsupported", "reason": "not exercised by this workload"},
                "server_go_gc": {"status": "unsupported", "reason": "writer Go GC is reported; server process Go GC is not"},
                "original_single_writer_comparison": (
                    {
                        "status": "paired_by_external_legacy_coordinator",
                        "reason": (
                            "this report is only the current distributed c=1 side; the legacy native Afero "
                            "side and round medians are produced by scripts/compare-old-singlewriter.py"
                        ),
                    }
                    if self.args.profile == "oldcmp"
                    else {
                        "status": "unsupported",
                        "reason": "the c=1 cell is this distributed product with one writer, not an older single-writer binary",
                    }
                ),
                "shared_host_loopback": {"status": "observed", "reason": "results are not isolated peak-capacity measurements"},
            },
            "rf3_verification": {
                "status": "spot_check_content_correlation_only" if self.rf3_verified else "not_run",
                "verified_checkpoints": self.rf3_verified,
                "verified_checkpoint_count": len(self.rf3_verified),
                "dataset_coverage_complete": False,
                "durability_receipt_correlation_supported": False,
                "method": "filesystem path-set difference and per-object raw SHA-256 correlation across three Data roots",
                "receipt_semantics": "content correlation only; no API receipt transcript or per-success write-object mapping",
                "coverage_note": (
                    "Only the explicit RF3 seed checkpoint(s) recorded in verified_checkpoints are covered. "
                    "This does not prove RF3 durability for every successful write. No later random_write, "
                    "append, new write, chunk_write, or sync object set is inferred to be verified."
                ),
                "not_verified": [
                    "later read/append dataset seed checkpoints",
                    "objects produced by random_write cells",
                    "immutable versions produced by append cells",
                    "new write cells",
                    "chunk_write cells",
                    "sync cells",
                ],
            },
            "not_run": self.not_run(),
            "checks": self.checks,
            "environment": getattr(self, "environment", None),
            "configuration": self.configuration,
            "resource_budget": getattr(self, "resource_budget", None),
            "discovery": self.discovery,
            "raft_readiness": self.raft_readiness,
            "roles": self.roles,
            "ports": {
                "gateway": int(self.gateway.rsplit(":", 1)[1]) if hasattr(self, "gateway") else None,
                "auth": getattr(self, "auth_port", None),
                "meta": getattr(self, "meta_ports", []),
                "data": getattr(self, "data_ports", []),
            },
            "work_directory": str(self.work),
            "commands": {
                "runner": getattr(self, "runner_command", None),
                "process_startup": self.startup_commands,
                "one_shot": self.one_shot_commands,
                "writer_command_template": next(
                    (stage.get("worker_command_template") for stage in self.stages
                     if stage.get("worker_command_template")), None
                ),
            },
            "actual_matrix": actual_matrix,
            "observed_concurrency_cells": scaling,
            "writer_processes_started": self.writer_process_count,
            "stages": self.stages,
            "stage_payload_arguments": [
                {
                    # Older special-stage shapes omitted this field. Match the
                    # coverage/scaling logic above: omission means measured.
                    "key": stage["key"], "action": stage["action"], "setup_only": stage.get("setup_only", False),
                    "client_payload_bytes_argument": stage.get("client_payload_bytes_argument"),
                }
                for stage in self.stages
            ],
            "usage_checkpoints": self.usage_snapshots,
            "storage_usage": self.storage_usage,
            "server_processes": [
                {
                    "name": process.name,
                    "role": process.role,
                    "pid": process.pid,
                    "pgid": process.pgid,
                    "starttime": process.starttime,
                    "log": str(process.log_path),
                }
                for process in self.startup_processes
            ],
            "cleanup": self.cleanup,
        }
        return result

    def not_run(self):
        if self.args.profile == "smoke":
            return [{
                "actions": ["full matrix"],
                "scales": [],
                "reason": "smoke validates lifecycle, SDK processes and checksum plumbing; it is not a performance matrix",
            }]
        if self.args.profile == "cap1m":
            return [
                {
                    "actions": ["create", "delete", "rename"],
                    "scales": [1_000_000],
                    "reason": "strict-cap profiles create the 1M namespace as setup-only evidence and do not allocate headroom for a second 1M mutation generation",
                },
                {
                    "actions": ["write", "random_read", "random_write", "append", "chunk_write", "sync", "snapshot_create"],
                    "scales": [1_000_000],
                    "reason": "not run in the dedicated cap profile; the separate evidence profile covers those action classes at smaller/representative scales",
                },
                {
                    "actions": ["open"],
                    "scales": [1_000_000],
                    "reason": "lookup and stat are the representative cap-scale read cells at c=32; 1M open is not claimed",
                },
            ]
        if self.args.profile == "coalesce":
            return [
                {
                    "actions": ["formal performance matrix", "old/current comparison", "cross-host", "power loss"],
                    "scales": [1_000, 10_000, 100_000, 1_000_000],
                    "reason": (
                        "coalesce is a one-scale, same-host product-wiring A/B of the scalar whole-file "
                        "write lane; it is not the formal performance matrix, an old/current comparison, "
                        "a cross-host or a power-loss qualification"
                    ),
                },
            ]
        if self.args.profile == "fuse":
            return [
                {
                    "actions": ["formal performance matrix", "old/current comparison", "cross-host", "power loss"],
                    "scales": [1_000, 10_000, 100_000, 1_000_000],
                    "reason": (
                        "fuse is a one-scale, same-host kernel-mount baseline of separated POSIX "
                        "create/write/sync/close; it does not exercise the SDK scalar whole-file lane, "
                        "and is not the formal performance matrix, an old/current comparison, a "
                        "cross-host or a power-loss qualification"
                    ),
                },
                {
                    "actions": ["RAID/EC layout"],
                    "scales": [],
                    "reason": (
                        "the profile mounts one RF3 cluster; it does not exercise RAID/EC layouts and "
                        "adds no cross-host or device-failure evidence"
                    ),
                },
            ]
        if self.args.profile == "mixed":
            plan = self.plan_mixed()
            matrix = plan["matrix"]
            return [
                {
                    "actions": ["formal performance matrix", "old/current comparison", "cross-host", "power loss"],
                    "scales": [100_000, 1_000_000],
                    "reason": (
                        "mixed is one simultaneous same-host cell at "
                        f"{matrix['files_per_cell']:,} files with {matrix['direct_writers']} direct-SDK and "
                        f"{matrix['fuse_writers']} kernel-FUSE writer processes; it is not a repeated or "
                        "interleaved A/B, a 100k/1M qualification, a formal old/current comparison, a "
                        "cross-host run or a power-loss test"
                    ),
                },
                {
                    "actions": ["crash prefix", "RAID/EC layout"],
                    "scales": [],
                    "reason": (
                        "mixed measures normal-operation completion and post-window readback through two "
                        "client paths on three independent Local RF3 backends; it does not exercise crash "
                        "recovery, physical devices, RAID/EC layouts or torn writes"
                    ),
                },
            ]
        if self.args.profile == "writepath":
            matrix = self.plan_writepath()["matrix"]
            concurrency = ", ".join(f"c={value}" for value in matrix["writers"])
            return [
                {
                    "actions": ["formal performance matrix", "old/current comparison", "cross-host", "power loss"],
                    "scales": [100_000, 1_000_000],
                    "reason": (
                        "writepath is a bounded same-host product write matrix at one declared "
                        f"population ({matrix['files_per_cell']:,} files) with {concurrency} "
                        "independent SDK processes; it is not a 100k/1M qualification, a formal "
                        "old/current comparison, a cross-host run or a power-loss test"
                    ),
                },
                {
                    "actions": ["RAID/EC layout"],
                    "scales": [],
                    "reason": "the reproducible RF3 topology uses three Local backend directories and does not exercise RAID/EC layouts",
                },
            ]
        if self.args.profile == "full":
            return [
                {
                    "actions": ["random_write", "write", "append"],
                    "scales": [1_000_000],
                    "reason": "1M mutable RF3 data was omitted; full profile performs the 1M metadata race instead",
                },
                {
                    "actions": ["rename"],
                    "scales": [1_000_000],
                    "reason": "full profiles rename through 100k only; create/delete cover the 1M mutation cell",
                },
                {
                    "actions": ["chunk_write"],
                    "scales": [1_000, 10_000, 100_000],
                    "reason": "operation-only cells are capped at 128 writes; their labels are operation counts, not seeded namespace populations",
                },
            ]
        return [
            {
                "actions": ["create", "delete", "rename", "lookup", "stat", "list"],
                "scales": [1_000_000],
                "reason": "the evidence profile intentionally stops at 100k; cap-scale metadata is owned by the separate fresh-cluster cap1m report and is never inferred from evidence",
            },
            {
                "actions": ["random_write", "write", "append"],
                "scales": [100_000, 1_000_000],
                "reason": "100k read is measured at c=32; larger mutable data matrices were omitted to keep RF3 immutable history and runtime bounded",
            },
            {
                "actions": ["open"],
                "scales": [1_000_000],
                "reason": "cap1m measures lookup/stat at c=32 and an identity-checked list at c=1; 1M open is not measured",
            },
            {
                "actions": ["chunk_write", "sync"],
                "scales": [1_000, 10_000, 100_000],
                "reason": "these are operation-only cells with seeded_dataset_population=0; labels are operation counts, not seeded namespace populations or 100% chunk coverage",
            },
            {
                "actions": ["snapshot_create"],
                "scales": [1_000_000],
                "reason": "a successful snapshot is measured at 100k files; the Authority CPFSAUS1 payload limit is 1 GiB and no 1M snapshot was attempted beyond that documented bound",
            },
        ]

    def compact_report(self, report):
        environment = dict(report.get("environment") or {})
        environment.pop("binary_module", None)
        stages = []
        for stage in report.get("stages") or []:
            item = dict(stage)
            item.pop("results_directory", None)
            item.pop("worker_results", None)
            item.pop("worker_commands", None)
            item.pop("worker_command_template", None)
            stages.append(item)
        return {
            "version": report["version"],
            "success": report["success"],
            "error": report["error"],
            "started_utc": report["started_utc"],
            "finished_utc": report["finished_utc"],
            "profile": report["profile"],
            **({"batchcmp_execution": report["batchcmp_execution"]} if "batchcmp_execution" in report else {}),
            "plan": report["plan"],
            "execution_progress": report.get("execution_progress"),
            "artifact_contract": report.get("artifact_contract"),
            "object_limit": report["object_limit"],
            "matrix_reasons": report["matrix_reasons"],
            "not_run": report["not_run"],
            "unsupported": report["unsupported"],
            "checks": report["checks"],
            "environment": environment,
            "configuration": report["configuration"],
            "resource_budget": report.get("resource_budget"),
            "discovery": report["discovery"],
            "raft_readiness": report["raft_readiness"],
            "roles": report["roles"],
            "ports": report["ports"],
            "work_directory": report["work_directory"],
            "commands": report["commands"],
            "actual_matrix": report["actual_matrix"],
            "observed_concurrency_cells": report["observed_concurrency_cells"],
            "measurement_domains": report.get("measurement_domains"),
            "rf3_verification": report.get("rf3_verification"),
            "writer_processes_started": report["writer_processes_started"],
            "stages": stages,
            "stage_payload_arguments": report.get("stage_payload_arguments"),
            "usage_checkpoints": report["usage_checkpoints"],
            "storage_usage": report.get("storage_usage"),
            "server_processes": report["server_processes"],
            "cleanup": report["cleanup"],
            "cleanup_errors": report.get("cleanup_errors"),
        }

    def close(self):
        errors = []
        for process in reversed(self.owned):
            try:
                process.terminate()
            except Exception as exc:  # cleanup continues, original error retained
                errors.append(f"{process.name}: {exc}")
        alive = []
        for process in self.owned:
            try:
                members = process.owned_group_members()
                if members:
                    alive.append({
                        "name": process.name, "pid": process.pid, "starttime": process.starttime,
                        "pgid": process.pgid, "group_members": members,
                    })
            except Exception as exc:
                errors.append(f"{process.name}: ownership check after cleanup: {exc}")
        self.cleanup = {
            "owned_processes": len(self.owned),
            "startup_processes": len(self.startup_processes),
            "writer_processes": self.writer_process_count,
            "still_running_owned": alive,
        }
        if alive:
            errors.append(f"owned processes still alive after cleanup: {alive}")
        return errors

    def execute(self):
        self.started_utc = utc_now_nanoseconds()
        try:
            self.artifact_paths = resolve_artifact_paths(
                self.args.report, self.args.summary_report, self.work
            )
            ensure_artifact_destinations_available(
                self.artifact_paths, self.args.overwrite_artifacts
            )
        except ValueError as exc:
            raise SystemExit(str(exc)) from exc
        report_path, summary_path, manifest_path = self.artifact_paths
        self.runner_command = self.recorded([sys.executable, str(Path(__file__).resolve()), *sys.argv[1:]])
        self.deadline = time.monotonic() + self.args.max_total_hours * 3600
        report = None
        try:
            self.assert_clean_source()
            self.initialise_files()
            self.build()
            self.environment = self.environment_report()
            self.resource_budget = self.resource_estimate()
            if not self.resource_budget["accepted"]:
                raise RuntimeError(
                    f"insufficient free space: {self.resource_budget['free_bytes_before']} < "
                    f"{self.resource_budget['required_free_bytes']}"
                )
            if self.args.profile == "oldcmp":
                self.plan = self.plan_compare_c1()
            elif self.args.profile == "smoke":
                self.plan = self.plan_smoke()
            elif self.args.profile == "mixed":
                self.plan = self.plan_mixed()
            elif self.args.profile == "fuse":
                self.plan = self.plan_fuse()
            elif self.args.profile == "coalesce":
                self.plan = self.plan_coalesce()
            elif self.args.profile == "writepath":
                self.plan = self.plan_writepath()
            elif self.args.profile == "evidence":
                self.plan = self.plan_evidence()
            elif self.args.profile == "cap1m":
                self.plan = self.plan_cap_1m()
            elif self.args.profile == "batchcmp":
                self.plan = self.plan_batchcmp()
            else:
                self.plan = self.plan_full()
            self.plan_accepted = True
            self.skips.extend([
                {"action": "RAID/EC", "reason": "the reproducible RF3 topology uses three independent Local backend directories; safe RAID/EC integration is a separate layout"},
                {"action": "SIGKILL/power loss", "reason": "this benchmark measures normal process and durability boundaries; crash/power-loss recovery is covered by separate regressions and is not claimed here"},
                {"action": "cross-physical-host scaling", "reason": "all processes share one host and loopback TCP"},
            ])
            self.start_cluster()
            eprint(f"cluster ready: work={self.work} gateway={self.gateway} leader=meta-{self.leader_index+1}")
            self.run_plan()
            report = self.report(True)
        except BaseException as exc:
            eprint(f"benchmark failed: {exc}")
            report = self.report(False, repr(exc))
        finally:
            cleanup_errors = self.close()
            if report is None:
                report = self.report(False, "interrupted before report construction")
            if cleanup_errors:
                report["cleanup_errors"] = cleanup_errors
                if report.get("success"):
                    report["success"] = False
            report["cleanup"] = self.cleanup
            manifest = finalize_artifacts(
                report, report_path, summary_path, manifest_path, self.compact_report
            )
            eprint(f"report: {report_path}")
            eprint(f"summary: {summary_path}")
            eprint(
                f"artifacts: {manifest_path} report_sha256={manifest['report']['sha256']} "
                f"summary_sha256={manifest['summary']['sha256']}"
            )
            eprint(f"raw work directory retained: {self.work}")
        return 0 if report.get("success") else 1


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="Owned real-cluster CompactFS multi-writer benchmark. Writer concurrency means independent SDK processes.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--source-root", default=str(ROOT), help="clean source tree used to check/build binaries")
    parser.add_argument("--binary", default=str(ROOT / "bin" / "compactfs"), help="existing product binary or output path with --build-binary")
    parser.add_argument("--build-binary", action="store_true", help="build the product binary from the clean source root")
    parser.add_argument("--allow-dirty-source", action="store_true", help="allow a dirty source tree (not used for reported evidence)")
    parser.add_argument("--work-root", default=str(WORK_ROOTS[0]),
                        help="existing disk2/disk4 parent for a newly created isolated directory")
    parser.add_argument("--report", help="report JSON; default is inside the isolated work directory")
    parser.add_argument("--summary-report", help="compact JSON; default is <report>-summary.json")
    parser.add_argument("--overwrite-artifacts", action="store_true",
                        help="allow explicit replacement of existing report/summary/manifest destinations")
    parser.add_argument("--profile", choices=("smoke", "evidence", "cap1m", "oldcmp", "full", "batchcmp", "coalesce", "writepath", "fuse", "mixed"), default="full")
    parser.add_argument("--batchcmp-files", type=int, default=4000,
                        help="files per batchcmp measured branch (8..10000, divisible by 8)")
    parser.add_argument("--batchcmp-order", choices=("scalar-first", "batch-first"),
                        default="scalar-first", help="order of the two measured batchcmp branches")
    parser.add_argument("--data-payload-bytes", type=int, default=argparse.SUPPRESS,
                        help="bytes per data file for evidence/full (1..8388608; default: 65536)")
    parser.add_argument("--append-payload-bytes", type=int, default=argparse.SUPPRESS,
                        help="bytes per file per append for evidence/full (1..8388608; default: 4096)")
    parser.add_argument("--compare-scale", type=int, choices=COMPARE_C1_SCALES,
                        help="exactly one population for --profile oldcmp")
    parser.add_argument("--compare-payload-bytes", type=int, default=4096,
                        help="payload per data file for --profile oldcmp")
    parser.add_argument("--compare-append-bytes", type=int, default=1024,
                        help="append bytes per data file for --profile oldcmp")
    parser.add_argument("--compare-warmup", action=argparse.BooleanOptionalAction, default=True,
                        help="perform setup-only server/client warmup for --profile oldcmp")
    parser.add_argument("--pprof", action="store_true",
                        help="open loopback-only Go pprof listeners on all Meta/Data processes; diagnostic runs, not performance qualification")
    parser.add_argument("--pprof-runtime", action="store_true",
                        help="with --pprof, enable all-event Go block and mutex sampling for a bounded diagnostic run")
    parser.add_argument("--mount-pprof-listen", default="",
                        help="fuse/mixed profile: pass this literal loopback IP:port to the real mount process for bounded diagnostics")
    parser.add_argument("--whole-file-coalesce-window-us", type=int, default=0,
                        help="coalesce profile: opt-in per-client scalar whole-file aggregation window in microseconds (0 keeps the scalar lane)")
    parser.add_argument("--whole-file-coalesce-max", type=int, default=8,
                        help="coalesce profile: whole-file aggregation group cap (2..8)")
    parser.add_argument("--coalesce-files", type=int, default=1_000,
                        help="coalesce profile: files per cell (100..100000)")
    parser.add_argument("--writepath-files", type=int, default=10_000,
                        help="writepath profile: files per cell (100..100000)")
    parser.add_argument("--writepath-writers", default="1,8",
                        help="writepath profile: comma-separated independent writer counts (1..64, unique)")
    parser.add_argument("--mixed-files", type=int, default=10_000,
                        help="mixed profile: files in the one simultaneous direct+FUSE cell (100..100000)")
    parser.add_argument("--mixed-direct-writers", type=int, default=24,
                        help="mixed profile: independent SDK writer processes (1..63)")
    parser.add_argument("--mixed-fuse-writers", type=int, default=8,
                        help="mixed profile: independent POSIX writer processes through one FUSE mount (1..63)")
    parser.add_argument("--fuse-files", type=int, default=1_000,
                        help="fuse profile: files per cell (100..100000)")
    parser.add_argument("--fuse-writers", default="1,2,4,8",
                        help="fuse profile: comma-separated independent POSIX writer counts (1..64, unique)")
    parser.add_argument("--meta-deferred-native-wal", action="store_true",
                        help="writepath profile: opt in to Authority deferred native/WAL journal (default off)")
    parser.add_argument("--meta-group-commit-window-us", type=int, default=0,
                        help="writepath profile: opt-in weighted Authority group-commit window in microseconds (0 keeps scalar scheduling)")
    parser.add_argument("--meta-group-commit-callers", type=int, default=8,
                        help="writepath profile: group-commit caller cap (2..32); only used when the window is nonzero")
    parser.add_argument("--meta-publish-close-coalesce-window-us", type=int, default=0,
                        help="writepath/mixed profile: server-side scalar whole-file final coalescing window in microseconds (0..5000)")
    parser.add_argument("--meta-publish-close-coalesce-auto", action="store_true",
                        help="writepath/mixed profile: adaptive scalar whole-file final scheduling; isolated callers do not wait")
    parser.add_argument("--stage-timeout", type=int, default=6 * 60 * 60, help="seconds per writer stage / snapshot command")
    parser.add_argument("--max-total-hours", type=float, default=12.0,
                        help="stop before a new stage after this wall-time budget")
    parser.add_argument("--min-free-gib", type=float, default=100.0,
                        help="refuse to start below this free space on --work-root")
    parser.add_argument("--network-interface", default="lo",
                        help="host interface sampled from /sys/class/net for per-stage network counters")
    args = parser.parse_args(argv)
    if not 8 <= args.batchcmp_files <= 10000 or args.batchcmp_files % 8:
        parser.error("--batchcmp-files must be 8..10000 and divisible by 8")
    payload_options_given = hasattr(args, "data_payload_bytes") or hasattr(args, "append_payload_bytes")
    if args.profile not in ("evidence", "full") and payload_options_given:
        parser.error("--data-payload-bytes and --append-payload-bytes are only for evidence/full profiles")
    args.data_payload_bytes = getattr(args, "data_payload_bytes", DEFAULT_DATA_PAYLOAD_BYTES)
    args.append_payload_bytes = getattr(args, "append_payload_bytes", DEFAULT_APPEND_PAYLOAD_BYTES)
    if not 1 <= args.data_payload_bytes <= MAX_DATA_PAYLOAD_BYTES:
        parser.error("--data-payload-bytes must be between 1 and 8388608 bytes")
    if not 1 <= args.append_payload_bytes <= MAX_DATA_PAYLOAD_BYTES:
        parser.error("--append-payload-bytes must be between 1 and 8388608 bytes")
    if not args.network_interface or "/" in args.network_interface or args.network_interface in (".", ".."):
        parser.error("--network-interface must be a simple local interface name")
    if args.mount_pprof_listen:
        if args.profile not in ("fuse", "mixed"):
            parser.error("--mount-pprof-listen is only for fuse/mixed profiles")
        host, separator, port = args.mount_pprof_listen.rpartition(":")
        try:
            address = ipaddress.ip_address(host.strip("[]"))
            port_number = int(port)
        except ValueError:
            address = None
            port_number = 0
        if not separator or address is None or not address.is_loopback or not 1 <= port_number <= 65535:
            parser.error("--mount-pprof-listen must be a literal loopback IP:port")
    if args.pprof_runtime and not (args.pprof or args.mount_pprof_listen):
        parser.error("--pprof-runtime requires --pprof or --mount-pprof-listen")
    if not 0 <= args.whole_file_coalesce_window_us <= 25_000:
        parser.error("--whole-file-coalesce-window-us must be 0..25000")
    if not 2 <= args.whole_file_coalesce_max <= 8:
        parser.error("--whole-file-coalesce-max must be 2..8")
    if not 100 <= args.coalesce_files <= 100_000:
        parser.error("--coalesce-files must be 100..100000")
    if args.profile != "coalesce" and (args.whole_file_coalesce_window_us or args.whole_file_coalesce_max != 8):
        parser.error("whole-file coalescing options are only for the coalesce profile")
    if args.profile != "coalesce" and args.coalesce_files != 1_000:
        parser.error("--coalesce-files is only for the coalesce profile")
    if not 100 <= args.writepath_files <= 100_000:
        parser.error("--writepath-files must be 100..100000")
    writepath_writers = []
    for part in str(args.writepath_writers).split(","):
        part = part.strip()
        if not part or not part.isdigit() or not 1 <= int(part) <= 64 or int(part) in writepath_writers:
            parser.error("--writepath-writers must be unique comma-separated integers in 1..64")
        writepath_writers.append(int(part))
    if args.profile != "writepath" and (args.writepath_files != 10_000 or args.writepath_writers != "1,8"):
        parser.error("--writepath-files and --writepath-writers are only for the writepath profile")
    if not 100 <= args.mixed_files <= 100_000:
        parser.error("--mixed-files must be 100..100000")
    if not 1 <= args.mixed_direct_writers <= 63 or not 1 <= args.mixed_fuse_writers <= 63:
        parser.error("--mixed-direct-writers and --mixed-fuse-writers must each be 1..63")
    mixed_total = args.mixed_direct_writers + args.mixed_fuse_writers
    if not 2 <= mixed_total <= 64:
        parser.error("--mixed direct+fuse writer total must be 2..64")
    if args.mixed_files < mixed_total:
        parser.error("--mixed-files must cover every direct and fuse writer")
    if args.profile != "mixed" and (
        args.mixed_files != 10_000 or args.mixed_direct_writers != 24 or args.mixed_fuse_writers != 8
    ):
        parser.error("--mixed-* options are only for the mixed profile")
    if not 100 <= args.fuse_files <= 100_000:
        parser.error("--fuse-files must be 100..100000")
    fuse_writers = []
    for part in str(args.fuse_writers).split(","):
        part = part.strip()
        if not part or not part.isdigit() or not 1 <= int(part) <= 64 or int(part) in fuse_writers:
            parser.error("--fuse-writers must be unique comma-separated integers in 1..64")
        fuse_writers.append(int(part))
    if args.fuse_files < max(fuse_writers):
        parser.error("--fuse-files must cover every FUSE writer")
    if args.profile != "fuse" and (args.fuse_files != 1_000 or args.fuse_writers != "1,2,4,8"):
        parser.error("--fuse-files and --fuse-writers are only for the fuse profile")
    if not 0 <= args.meta_group_commit_window_us <= 100_000:
        parser.error("--meta-group-commit-window-us must be 0..100000")
    if not 2 <= args.meta_group_commit_callers <= 32:
        parser.error("--meta-group-commit-callers must be 2..32")
    if args.profile != "writepath" and (args.meta_group_commit_window_us != 0 or args.meta_group_commit_callers != 8):
        parser.error("meta group-commit options are only for the writepath profile")
    if args.profile != "writepath" and args.meta_deferred_native_wal:
        parser.error("--meta-deferred-native-wal is only for the writepath profile")
    if not 0 <= args.meta_publish_close_coalesce_window_us <= 5_000:
        parser.error("--meta-publish-close-coalesce-window-us must be 0..5000")
    if args.profile not in PUBLISH_CLOSE_PROFILES and args.meta_publish_close_coalesce_window_us:
        parser.error("--meta-publish-close-coalesce-window-us is only for the writepath/mixed profiles")
    if args.profile not in PUBLISH_CLOSE_PROFILES and args.meta_publish_close_coalesce_auto:
        parser.error("--meta-publish-close-coalesce-auto is only for the writepath/mixed profiles")
    if args.meta_publish_close_coalesce_auto and args.meta_publish_close_coalesce_window_us:
        parser.error("--meta-publish-close-coalesce-auto and --meta-publish-close-coalesce-window-us are mutually exclusive")
    if args.profile == "oldcmp":
        if args.compare_scale is None:
            parser.error("--profile oldcmp requires one explicit --compare-scale")
        if args.compare_payload_bytes < 1 or args.compare_append_bytes < 1:
            parser.error("--compare-payload-bytes and --compare-append-bytes must be positive")
    return args


def main(argv=None):
    args = parse_args(argv)
    try:
        args.work_root = str(validate_work_root(args.work_root))
    except (ValueError, OSError, RuntimeError) as exc:
        raise SystemExit(f"unsafe work root: {exc}") from exc
    free = shutil.disk_usage(args.work_root).free
    if free < args.min_free_gib * (1 << 30):
        raise SystemExit(
            f"work root has {free / (1 << 30):.1f} GiB free; require {args.min_free_gib:.1f} GiB"
        )
    benchmark = Benchmark(args)
    return benchmark.execute()


if __name__ == "__main__":
    raise SystemExit(main())
