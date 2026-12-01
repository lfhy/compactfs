#!/usr/bin/env python3
"""Read-only, deliberately incomplete verifier for retained evidence artifacts.

This tool never starts the benchmark, products, or an external command, and it
does not import the benchmark runner.  It checks the report/summary/manifest
chain and reconstructs selected stage metrics from retained worker JSON.  Raw
workers are not bound by the producer's artifact manifest; therefore even a
clean run of these checks is INCOMPLETE, not a performance qualification.
Optional process-resource sidecars are bound to report SHA-256 references;
their arithmetic is checked without asserting independent /proc provenance.

All inputs must be explicitly supplied and must be non-secret evidence chosen
by the operator. Paths are opened component by component without following
symlinks; scanned directories and input files use O_NOATIME. Known sensitive
pathname components, literal /data1 paths, and non-regular inputs are rejected.
These pathname checks cannot
identify credential contents or a bind-mounted alias of /data1. No report, log
line, command, or worker JSON is echoed. Output is sanitized JSON on stdout.
"""

import argparse
from collections import Counter, defaultdict
import hashlib
import json
import math
import os
from pathlib import PurePosixPath
import re
import stat
import struct
import sys


MAX_RECORDS = 1_000_000
MAX_STAGES = 2_000
MAX_WORKERS = 32
MAX_FAILURES = 10_000
MAX_JSON_BYTES = 16 * 1024 * 1024
MAX_JSON_STRUCTURAL_TOKENS = 300_000
MAX_STAGE_JSON_STRUCTURAL_TOKENS = 300_000
MAX_WORKER_JSON_BYTES = 1 * 1024 * 1024
MAX_STAGE_WORKER_JSON_BYTES = 16 * 1024 * 1024
MAX_WORKER_BUCKETS = 4096
MAX_STAGE_BUCKETS = MAX_WORKERS * MAX_WORKER_BUCKETS
MAX_SIDECAR_BYTES = 8 * MAX_RECORDS
MAX_STAGE_DIRECTORY_ENTRIES = 512
MAX_RESOURCE_PROCESSES = 128
PROCESS_IO_FIELDS = ("read_bytes", "write_bytes", "rchar", "wchar")
# `not_run` describes matrix cells, not per-file records. Bound both its
# input size and its expanded action/scale pairs, including duplicates.
MAX_NOT_RUN_ROWS = MAX_STAGES
MAX_NOT_RUN_ITEMS = 16_000
MAX_NOT_RUN_PAIRS = 64_000
MAX_FLOAT_TOKEN_BYTES = 128
MAX_INT_TOKEN_BYTES = 40
MAX_JSON_INTEGER = (1 << 128) - 1
KEY_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,159}\Z")
SHA_RE = re.compile(r"[0-9a-f]{64}\Z")
STAGE_LINE = re.compile(
    r"([A-Za-z0-9][A-Za-z0-9_-]{0,159}): ops=(\d{1,7}) c=(\d{1,2}) "
    r"wall=(\d{1,12}\.\d{3})s p50=(None|\d{1,20})us p95=(None|\d{1,20})us "
    r"p99=(None|\d{1,20})us bytes=(\d{1,20})\Z"
)
DENIED_COMPONENTS = {"data1", "credential", "credentials", ".ssh", ".aws", ".env", ".git-credentials",
                     "secret", "secrets", "token", "tokens", "password", "passwords", "id_rsa", "id_ed25519",
                     "auth.json", "admin.json", "client.json"}
KNOWN_ACTIONS = {"prepare_shared", "multi_writer_disjoint_ranges", "seed_meta", "seed_data", "lookup", "stat",
                 "open", "list", "rename", "create", "delete", "remove_dirs", "cas_rename", "cas_race",
                 "random_read", "random_write", "verify_dataset", "append", "write", "chunk_write", "sync",
                 "snapshot_create"}
REQUIRED_NOT_RUN = {
    *((action, 1_000_000) for action in
      ("create", "delete", "rename", "lookup", "stat", "list", "open", "snapshot_create")),
    *((action, scale) for action in ("random_write", "write", "append")
      for scale in (100_000, 1_000_000)),
    *((action, scale) for action in ("chunk_write", "sync")
      for scale in (1_000, 10_000, 100_000)),
}


def evidence_spec():
    """Expected evidence cells, independent of the report's own plan/matrix."""
    expected = {}
    all_c = (1, 2, 4, 8, 16, 32)

    def add(key, action, scale, concurrency, operations):
        if key in expected:
            raise AssertionError("duplicate fixed evidence key")
        expected[key] = (action, scale, concurrency, operations)

    add("correctness-disjoint-ranges", "multi_writer_disjoint_ranges", 32, 2, 32)
    add("snapshot-before-1m-n100000", "snapshot_create", 100_000, 1, 1)
    for scale in (1_000, 10_000, 100_000):
        read_c = all_c if scale < 100_000 else (1, 32)
        mut_c = all_c if scale < 100_000 else (32,)
        for action in ("lookup", "stat", "open", "list"):
            for concurrency in read_c:
                add(f"{action}-n{scale}-c{concurrency}", action, scale, concurrency, scale)
        for action in ("create", "rename", "delete"):
            for concurrency in mut_c:
                add(f"{action}-n{scale}-c{concurrency}", action, scale, concurrency, scale)
    for scale, values in ((1_000, all_c), (10_000, (1, 32))):
        for concurrency in values:
            add(f"cas-rename-n{scale}-c{concurrency}", "cas_rename", scale, concurrency, scale)
    add("correctness-cas-one-winner", "cas_race", 2, 2, 2)
    for scale in (1_000, 10_000):
        for concurrency in all_c:
            for prefix, action in (("randomread", "random_read"), ("randomwrite", "random_write"),
                                   ("append", "append"), ("write", "write")):
                add(f"{prefix}-n{scale}-c{concurrency}", action, scale, concurrency, scale)
            for prefix in ("randomwrite", "write"):
                add(f"verify-{prefix}-n{scale}-c{concurrency}", "verify_dataset", scale, 1, 64)
    add("randomread-n100000-c32", "random_read", 100_000, 32, 100_000)
    for scale, values in ((1_000, all_c), (10_000, (1, 32)), (100_000, (32,))):
        for concurrency in values:
            add(f"chunkwrite-n{scale}-c{concurrency}", "chunk_write", "operations=128", concurrency, 128)
    for scale, values in ((1_000, all_c), (10_000, (1, 32))):
        for concurrency in values:
            add(f"sync-n{scale}-c{concurrency}", "sync", "operations=256", concurrency, 256)
    return expected


class Refused(Exception):
    pass


class Pending(Exception):
    pass


def input_parts(path):
    """Reject ambiguous paths and known sensitive names before filesystem access."""
    if not isinstance(path, str) or not path.startswith("/") or "\x00" in path:
        raise Refused("input path is not absolute")
    parts = path.split("/")
    if any(part in {".", ".."} for part in parts):
        raise Refused("input path contains dot component")
    parts = [part for part in parts if part]
    if not parts or any(part.lower() in DENIED_COMPONENTS for part in parts):
        raise Refused("input path is forbidden")
    if any(part.lower().startswith(".env.") or part.lower().endswith((".pem", ".key", ".p12", ".pfx"))
           for part in parts):
        raise Refused("input path is forbidden")
    if parts[0] in {"proc", "sys", "dev"}:
        raise Refused("input path is a virtual filesystem")
    return parts


def canonical(path):
    return "/" + "/".join(input_parts(path))


def _directory(parts, scan=False):
    if not hasattr(os, "O_NOATIME") or not hasattr(os, "O_NOFOLLOW"):
        raise Refused("required safe open flags unavailable")
    # Ancestor components are opened only for traversal, never enumerated.
    # O_NOATIME there would require owning / and other unrelated ancestors.
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW
    fd = os.open("/", flags | (os.O_NOATIME if scan and not parts else 0))
    try:
        for index, part in enumerate(parts):
            final_flags = flags | (os.O_NOATIME if scan and index == len(parts) - 1 else 0)
            next_fd = os.open(part, final_flags, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        return fd
    except BaseException:
        os.close(fd)
        raise


def _open_pinned_regular(path, limit, limit_error):
    """Pin and check the inode before any ordinary open can invoke device code."""
    if not hasattr(os, "O_PATH"):
        raise Refused("required safe pinned open unavailable")
    parts = input_parts(path)
    directory = _directory(parts[:-1])
    try:
        pinned = os.open(parts[-1], os.O_PATH | os.O_CLOEXEC | os.O_NOFOLLOW, dir_fd=directory)
    finally:
        os.close(directory)
    try:
        before = os.fstat(pinned)
        if stat.S_ISLNK(before.st_mode):
            raise OSError("refusing symlink")
        if not stat.S_ISREG(before.st_mode):
            raise Refused("input is not a bounded regular file")
        if before.st_size > limit:
            raise Refused(limit_error)
        # A second hard link could alias a sensitive file.  A single link
        # does not identify content; operators must supply non-secret files.
        if before.st_nlink != 1:
            raise Refused("multiply linked input refused")
        flags = os.O_RDONLY | os.O_CLOEXEC | os.O_NOATIME | os.O_NONBLOCK
        try:
            fd = os.open(f"/proc/self/fd/{pinned}", flags)
        except FileNotFoundError as exc:
            raise Refused("pinned input cannot be reopened") from exc
        try:
            reopened = os.fstat(fd)
            if (reopened.st_dev, reopened.st_ino, reopened.st_mode) != (before.st_dev, before.st_ino, before.st_mode):
                raise Pending("pinned input identity changed")
            return fd, before
        except BaseException:
            os.close(fd)
            raise
    finally:
        os.close(pinned)


def read_regular(path, limit=MAX_JSON_BYTES, limit_error="input is not a bounded regular file"):
    """Open a bounded regular file without following any path component."""
    try:
        fd, before = _open_pinned_regular(path, limit, limit_error)
        try:
            chunks = []
            remaining = limit + 1
            while remaining:
                chunk = os.read(fd, min(remaining, 256 * 1024))
                if not chunk:
                    break
                chunks.append(chunk)
                remaining -= len(chunk)
            body = b"".join(chunks)
            after = os.fstat(fd)
            signature = lambda s: (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)
            if signature(before) != signature(after) or len(body) != before.st_size:
                raise Pending("input changed during read")
            return body
        finally:
            os.close(fd)
    except FileNotFoundError as exc:
        raise Pending("required input absent") from exc
    except OSError as exc:
        raise Refused("input cannot be safely opened") from exc


def hash_regular(path, limit=512 * 1024 * 1024):
    """Hash one explicitly supplied regular file without retaining its content."""
    try:
        fd, before = _open_pinned_regular(path, limit, "hash input is not a bounded regular file")
        try:
            h = hashlib.sha256()
            total = 0
            while True:
                chunk = os.read(fd, 256 * 1024)
                if not chunk:
                    break
                total += len(chunk)
                if total > limit:
                    raise Refused("hash input grew beyond limit")
                h.update(chunk)
            after = os.fstat(fd)
            signature = lambda s: (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)
            if signature(before) != signature(after) or total != before.st_size:
                raise Pending("hash input changed during read")
            return h.hexdigest()
        finally:
            os.close(fd)
    except FileNotFoundError as exc:
        raise Pending("hash input absent") from exc
    except OSError as exc:
        raise Refused("hash input cannot be safely opened") from exc


def directory_names(path):
    try:
        fd = _directory(input_parts(path), scan=True)
        try:
            names = []
            with os.scandir(fd) as entries:
                for entry in entries:
                    if len(names) >= MAX_STAGE_DIRECTORY_ENTRIES:
                        raise Refused("stage directory entry limit exceeded")
                    names.append(entry.name)
            return names
        finally:
            os.close(fd)
    except FileNotFoundError as exc:
        raise Pending("required stage directory absent") from exc
    except OSError as exc:
        raise Refused("stage directory cannot be safely opened") from exc


def _no_duplicates(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _finite_json_float(token):
    # Reject exponent overflow and nonzero values rounded all the way to zero.
    # Bound the literal before float conversion, even for otherwise valid JSON.
    if len(token) > MAX_FLOAT_TOKEN_BYTES:
        raise ValueError("float literal too long")
    value = float(token)
    significand = token.lower().split("e", 1)[0]
    if not math.isfinite(value) or (value == 0.0 and any(c in "123456789" for c in significand)):
        raise ValueError("unrepresentable float")
    return value


def _bounded_json_int(token):
    # Do not rely on an interpreter-configured decimal conversion limit.
    if len(token) > MAX_INT_TOKEN_BYTES:
        raise ValueError("integer literal too long")
    value = int(token)
    if abs(value) > MAX_JSON_INTEGER:
        raise ValueError("integer literal out of range")
    return value


def json_structural_tokens(body):
    # Count an upper-bound proxy for JSON nodes without decoding or allocating
    # containers. Structural characters inside strings do not count.
    tokens = 1
    in_string = escaped = False
    for byte in body:
        if in_string:
            if escaped:
                escaped = False
            elif byte == 0x5C:
                escaped = True
            elif byte == 0x22:
                in_string = False
        elif byte == 0x22:
            in_string = True
        elif byte in (0x7B, 0x5B, 0x2C, 0x3A):
            tokens += 1
            if tokens > MAX_JSON_STRUCTURAL_TOKENS:
                raise Refused("JSON structural token limit exceeded")
    return tokens


def parse_json(body, budget=None):
    tokens = json_structural_tokens(body)
    if budget is not None and budget.get("json_tokens", 0) + tokens > MAX_STAGE_JSON_STRUCTURAL_TOKENS:
        raise Refused("stage JSON structural token limit exceeded")
    try:
        value = json.loads(body, object_pairs_hook=_no_duplicates,
                           parse_constant=lambda _: (_ for _ in ()).throw(ValueError()),
                           parse_float=_finite_json_float, parse_int=_bounded_json_int)
    except (ValueError, UnicodeDecodeError, RecursionError) as exc:
        raise Refused("invalid JSON") from exc
    if not isinstance(value, dict):
        raise Refused("JSON root is not an object")
    if budget is not None:
        budget["json_tokens"] = budget.get("json_tokens", 0) + tokens
    return value


def integer(value, maximum=MAX_RECORDS):
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= maximum:
        raise Refused("invalid nonnegative integer")
    return value


def number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise Refused("invalid finite number")
    try:
        converted = float(value)
    except (OverflowError, ValueError) as exc:
        raise Refused("invalid finite number") from exc
    if not math.isfinite(converted):
        raise Refused("invalid finite number")
    return converted


def nonnegative_number(value):
    converted = number(value)
    if converted < 0:
        raise Refused("negative physical measurement")
    return converted


def validate_stage_measurements(stage):
    # Optional/null rates are meaningful for work with no timed coverage.
    # Duration and throughput values that are present must never be negative,
    # even by an amount smaller than a later rounding tolerance.
    nonnegative_number(stage.get("wall_seconds"))
    for field in ("measurement_seconds_max", "global_measurement_seconds",
                  "worker_exec_seconds_max", "MiB", "timed_MiB", "MiB_per_second", "ops_per_second",
                  "stage_ops_per_second", "pages_per_second", "entries_per_page",
                  "verification_wall_seconds", "writer_wall_seconds"):
        if field in stage and stage[field] is not None:
            nonnegative_number(stage[field])
    checks = stage.get("checks")
    if isinstance(checks, dict) and checks.get("prepare_wall_seconds") is not None:
        nonnegative_number(checks["prepare_wall_seconds"])
    for name, count_fields, value_fields in (
        ("resources", ("rchar", "wchar", "read_bytes", "write_bytes", "rss_peak_sum_bytes",
                       "sample_interval_ms", "sampled_processes"), ("cpu_seconds",)),
        ("writer_go", ("num_gc", "gc_pause_ns", "heap_alloc_bytes_sum", "heap_sys_bytes_sum",
                       "max_rss_bytes_sum"), ("cpu_seconds",)),
    ):
        value = stage.get(name)
        if value is None:
            continue
        if not isinstance(value, dict):
            raise Refused("invalid stage resource metadata")
        for field in count_fields:
            if value.get(field) is not None:
                integer(value[field], MAX_JSON_INTEGER)
        for field in value_fields:
            if value.get(field) is not None:
                nonnegative_number(value[field])
        if name == "resources" and value.get("network_interface") is not None:
            network = value["network_interface"]
            if not isinstance(network, dict):
                raise Refused("invalid interface resource metadata")
            for field in ("rx_bytes", "tx_bytes", "rx_plus_tx_bytes", "rx_packets", "tx_packets",
                          "rx_errors", "tx_errors", "rx_dropped", "tx_dropped"):
                if network.get(field) is not None:
                    integer(network[field], MAX_JSON_INTEGER)
            for field in ("elapsed_seconds", "rx_MiB_per_second", "tx_MiB_per_second",
                          "rx_plus_tx_MiB_per_second"):
                if network.get(field) is not None:
                    nonnegative_number(network[field])


def validate_process_resources(resources, payload):
    """Check sampled counter arithmetic, never actual /proc or lifetime coverage."""
    def require(condition):
        if not condition:
            raise Refused("inconsistent process resource observations")

    def count(value):
        return integer(value, MAX_JSON_INTEGER)

    def observation(value):
        require(isinstance(value, dict))
        start = count(value.get("observed_from_ns"))
        finish = count(value.get("observed_to_ns"))
        require(start <= finish)
        return start, finish

    def bounds(first, last, samples):
        first_bounds, last_bounds = observation(first), observation(last)
        require(first_bounds[0] <= last_bounds[0] and first_bounds[1] <= last_bounds[1])
        require(samples == 1 or first_bounds[1] <= last_bounds[0])
        require(samples != 1 or same_json_value(first, last))

    def counters(value):
        require(isinstance(value, dict) and set(value) == set(PROCESS_IO_FIELDS))
        return {key: count(value[key]) for key in PROCESS_IO_FIELDS}

    require(type(payload.get("version")) is int and payload["version"] == 1)
    require(type(resources.get("processes_version")) is int and resources["processes_version"] == 1)
    clock = count(payload.get("clock_ticks_per_second"))
    require(clock > 0 and type(resources.get("clock_ticks_per_second")) is int
            and resources["clock_ticks_per_second"] == clock)
    rows = payload.get("processes")
    require(isinstance(rows, list) and len(rows) <= MAX_RESOURCE_PROCESSES)
    identities = set()
    totals = Counter()
    error_names = {"stat_unavailable", "io_unavailable", "stat_after_io_unavailable",
                   "identity_changed", "cpu_counter_regression", "io_counter_regression"}
    for row in rows:
        require(isinstance(row, dict))
        for key in ("name", "role"):
            require(isinstance(row.get(key), str) and 0 < len(row[key]) <= 256)
        identity = tuple(count(row.get(key)) for key in ("pid", "pgid", "starttime_ticks"))
        require(all(identity) and identity[0] not in identities)
        identities.add(identity[0])
        samples = count(row.get("samples"))
        errors = row.get("errors")
        require(isinstance(errors, dict) and set(errors) <= error_names)
        require(all(count(value) > 0 for value in errors.values()))
        require(row.get("status") == ("partial" if errors else
                                      "observed" if samples else "unavailable"))
        rss = count(row.get("rss_peak_bytes"))
        require(samples > 0 or rss == 0)
        totals["rss_peak_sum_bytes"] += rss
        totals["sampled_processes"] += samples > 0
        cpu = row.get("cpu")
        require(isinstance(cpu, dict) and count(cpu.get("samples")) == samples)
        if not samples:
            require(cpu.get("status") == "unavailable" and all(cpu.get(key) is None for key in
                    ("first_ticks", "last_ticks", "first_observation", "last_observation",
                     "delta_ticks", "seconds")))
            require("cpu_counter_regression" not in errors)
        else:
            first, last = count(cpu.get("first_ticks")), count(cpu.get("last_ticks"))
            bounds(cpu.get("first_observation"), cpu.get("last_observation"), samples)
            require(samples != 1 or first == last)
            if cpu.get("status") == "counter_regression":
                require(samples > 1 and "cpu_counter_regression" in errors
                        and cpu.get("delta_ticks") is None and cpu.get("seconds") is None)
                require(samples != 2 or last < first)
                totals["cpu_regressed_processes"] += 1
            else:
                require(cpu.get("status") == ("single_sample" if samples == 1 else "observed"))
                require("cpu_counter_regression" not in errors and last >= first
                        and count(cpu.get("delta_ticks")) == last - first)
                require(math.isclose(nonnegative_number(cpu.get("seconds")), (last - first) / clock,
                                     rel_tol=1e-12, abs_tol=1e-12))
                totals["cpu_ticks"] += last - first
        io = row.get("io")
        require(isinstance(io, dict))
        io_samples = count(io.get("samples"))
        require(io_samples <= samples)
        if not io_samples:
            require(io.get("status") == "unavailable" and all(io.get(key) is None
                    for key in ("first", "last", "delta")))
            require("io_counter_regression" not in errors)
            totals["io_unavailable_processes"] += 1
        else:
            bounds(io.get("first"), io.get("last"), io_samples)
            first, last = counters(io["first"].get("counters")), counters(io["last"].get("counters"))
            require(io["first"]["observed_from_ns"] >= cpu["first_observation"]["observed_to_ns"])
            if io.get("status") == "counter_regression":
                require(io_samples > 1 and "io_counter_regression" in errors and io.get("delta") is None)
                require(io_samples != 2 or any(last[key] < first[key] for key in PROCESS_IO_FIELDS))
                totals["io_regressed_processes"] += 1
            else:
                require(io.get("status") == ("single_sample" if io_samples == 1 else "observed"))
                require("io_counter_regression" not in errors)
                delta = counters(io.get("delta"))
                require(all(last[key] >= first[key] and delta[key] == last[key] - first[key]
                            for key in PROCESS_IO_FIELDS))
                totals.update(delta)
                totals["io_observed_processes"] += 1
    for key in (*PROCESS_IO_FIELDS, "rss_peak_sum_bytes", "sampled_processes", "io_observed_processes",
                "io_unavailable_processes", "io_regressed_processes", "cpu_regressed_processes"):
        require(count(resources.get(key)) == totals[key])
    require(math.isclose(nonnegative_number(resources.get("cpu_seconds")), totals["cpu_ticks"] / clock,
                         rel_tol=1e-12, abs_tol=1e-12))
    require(type(resources.get("sample_interval_ms")) is int and resources["sample_interval_ms"] == 200)
    require(resources.get("io_coverage") == "sampled_observations_only")
    require(isinstance(resources.get("processes_scope"), str) and bool(resources["processes_scope"]))


def digest(body):
    return hashlib.sha256(body).hexdigest()


def percentile(histogram, percentile_value):
    total = sum(histogram.values())
    if not total:
        return None
    rank = (total * percentile_value + 99) // 100
    seen = 0
    for upper, count in sorted(histogram.items()):
        seen += count
        if seen >= rank:
            return upper
    raise Refused("invalid histogram")


def expected_verified_count(stage, worker):
    """Known evidence-profile SDK readback/sample rule for one worker."""
    action = stage["action"]
    operations = worker["operations"]
    if action in {"random_read", "verify_dataset", "cas_race"}:
        return operations
    if action in {"rename", "cas_rename", "delete"}:
        interval = 1024
    elif action == "chunk_write":
        interval = 32
    elif action == "seed_data":
        interval = max(1, integer(stage.get("requested")) // 64)
    elif action in {"write", "random_write", "append"}:
        interval = max(1, integer(stage.get("scale")) // 64)
    else:
        return None
    return (operations + interval - 1) // interval


def same_rounded(actual, expected, places):
    if actual is None or expected is None:
        if actual is not None:
            nonnegative_number(actual)
        if expected is not None:
            nonnegative_number(expected)
        return actual is None and expected is None
    return abs(nonnegative_number(actual) - nonnegative_number(expected)) <= (
        0.50001 * 10 ** -places + abs(expected) * 1e-13
    )


def same_json_value(left, right):
    """Compare JSON values without coercing booleans, integers, or floats."""
    def dictionary_pairs(first, second):
        for key in first:
            yield first[key], second[key]

    pending = [iter(((left, right),))]
    while pending:
        try:
            first, second = next(pending[-1])
        except StopIteration:
            pending.pop()
            continue
        if isinstance(first, bool) or isinstance(second, bool):
            if type(first) is not type(second) or first != second:
                return False
        elif isinstance(first, (int, float)) or isinstance(second, (int, float)):
            if type(first) is not type(second) or first != second:
                return False
        elif isinstance(first, dict) and isinstance(second, dict):
            if first.keys() != second.keys():
                return False
            pending.append(dictionary_pairs(first, second))
        elif isinstance(first, list) and isinstance(second, list):
            if len(first) != len(second):
                return False
            pending.append(iter(zip(first, second)))
        elif first != second:
            return False
    return True


class Verifier:
    def __init__(self, paths, limit_stages=None, provenance=None):
        self.paths = {name: canonical(value) for name, value in paths.items()}
        self.provenance = {name: canonical(value) for name, value in (provenance or {}).items()
                           if value is not None}
        self.limit_stages = limit_stages
        self.failures = []
        self._failure_keys = set()
        self._failures_truncated = False
        self.degraded = set()
        self.counts = Counter()
        self.hashes = {}
        self.payload_observations = defaultdict(set)
        self.plan_data_payload = None
        self.plan_append_payload = None

    def fail(self, check, stage=None):
        entry = {"check": check}
        stage_hash = None
        if stage is not None:
            # Do not echo untrusted labels: a forged key may contain a secret.
            stage_hash = digest(str(stage).encode())[:12]
            entry["stage_id_sha256_12"] = stage_hash
        identity = (check, stage_hash)
        if identity in self._failure_keys:
            return
        if len(self._failure_keys) < MAX_FAILURES:
            self._failure_keys.add(identity)
            self.failures.append(entry)
        elif not self._failures_truncated:
            self.failures.append({"check": "additional failures omitted due to output limit"})
            self._failures_truncated = True

    def require(self, condition, check, stage=None):
        if not condition:
            self.fail(check, stage)

    def degrade(self, description):
        self.degraded.add(description)

    def result(self):
        # This first verifier intentionally cannot claim complete provenance,
        # raw-artifact integrity, or a runtime/cleanup proof.
        self.degrade("complete independent performance qualification is not implemented")
        status = "FAIL" if self.failures else "INCOMPLETE"
        return {"status": status, "success": status == "PASS", "failures": self.failures,
                "degraded": sorted(self.degraded), "counts": dict(sorted(self.counts.items())),
                "sha256": dict(sorted(self.hashes.items())),
                "raw_aggregate_bytes_per_operation": {
                    action: sorted(values) for action, values in sorted(self.payload_observations.items())
                }}

    def artifact(self, name):
        body = read_regular(self.paths[name])
        self.hashes[name] = digest(body)
        return body

    def check_manifest_item(self, item, name, body):
        if not isinstance(item, dict):
            self.fail("artifact manifest item missing")
            return
        self.require(item.get("path") == self.paths[name], "artifact path binding")
        self.require(type(item.get("bytes")) is int and item["bytes"] == len(body), "artifact byte length")
        self.require(item.get("sha256") == digest(body), "artifact SHA-256")

    def verify_artifacts(self, report, summary, manifest, report_body, summary_body, log):
        self.require(type(manifest.get("version")) is int and manifest["version"] == 1, "manifest version")
        self.require(type(report.get("version")) is int and report["version"] == 1, "report version")
        self.check_manifest_item(manifest.get("report"), "report", report_body)
        self.check_manifest_item(manifest.get("summary"), "summary", summary_body)
        self.check_manifest_item(summary.get("report_artifact"), "report", report_body)
        self.require(summary.get("artifact_manifest_path") == self.paths["manifest"],
                     "summary manifest path binding")
        contract = report.get("artifact_contract")
        if isinstance(contract, dict):
            for name in ("report", "summary", "manifest"):
                self.require(contract.get(name) == self.paths[name], "report artifact path binding")
        else:
            self.degrade("report artifact contract absent")
        lines = log.splitlines()

        def completion(prefix, expected, check):
            candidates = [line for line in lines if line.startswith(prefix)]
            if not candidates:
                self.degrade("final log completion marker absent; publication may still be pending")
            else:
                self.require(len(candidates) == 1 and candidates[0] == expected, check)

        completion("report: ", f"report: {self.paths['report']}", "log report completion marker")
        completion("summary: ", f"summary: {self.paths['summary']}", "log summary completion marker")
        artifact_line = (f"artifacts: {self.paths['manifest']} report_sha256={digest(report_body)} "
                         f"summary_sha256={digest(summary_body)}")
        completion("artifacts: ", artifact_line, "log artifact SHA marker")
        completion("raw work directory retained: ", f"raw work directory retained: {self.paths['work']}",
                   "log retained-work marker")

    def verify_summary(self, report, summary):
        for key in ("version", "success", "error", "started_utc", "finished_utc", "profile",
                    "plan", "object_limit", "not_run", "unsupported", "configuration",
                    "work_directory", "actual_matrix", "rf3_verification", "measurement_domains",
                    "stage_payload_arguments", "cleanup", "execution_progress", "artifact_contract",
                    "matrix_reasons", "checks", "resource_budget", "discovery", "raft_readiness", "roles",
                    "ports", "commands", "observed_concurrency_cells", "writer_processes_started",
                    "usage_checkpoints", "storage_usage", "server_processes", "cleanup_errors"):
            self.require(same_json_value(summary.get(key), report.get(key)), "summary field differs: " + key)
        environment = report.get("environment")
        if isinstance(environment, dict):
            expected_environment = {key: value for key, value in environment.items() if key != "binary_module"}
            self.require(same_json_value(summary.get("environment"), expected_environment), "summary environment differs")
        report_stages = report.get("stages")
        summary_stages = summary.get("stages")
        if not isinstance(report_stages, list) or not isinstance(summary_stages, list):
            raise Refused("stage arrays absent")
        if len(report_stages) > MAX_STAGES or len(summary_stages) > MAX_STAGES:
            raise Refused("stage array limit exceeded")
        self.require(len(report_stages) == len(summary_stages), "summary stage count")
        for i, (stage, compact) in enumerate(zip(report_stages, summary_stages)):
            if not isinstance(stage, dict) or not isinstance(compact, dict):
                raise Refused("stage is not an object")
            filtered = {k: v for k, v in stage.items() if k not in
                        {"results_directory", "worker_results", "worker_commands", "worker_command_template"}}
            self.require(same_json_value(filtered, compact), "summary stage differs", str(i))

    def verify_provenance_files(self, report):
        """Compare retained bytes to recorded hashes, without asserting run-time provenance."""
        environment = report.get("environment")
        if not isinstance(environment, dict):
            self.degrade("environment needed for retained-file SHA comparisons is absent")
            return
        source = self.provenance.get("source_root")
        if source:
            self.require(environment.get("source_root") == source, "retained source path binding")
            for label, filename, fields in (
                ("retained_harness", "benchmark-multiwriter.py", ("harness_sha256", "tracked_harness_sha256")),
                ("retained_client_source", "benchmark-multiwriter-client.go", ("client_source_sha256",)),
            ):
                observed = hash_regular(f"{source}/scripts/{filename}", MAX_JSON_BYTES)
                self.hashes[label] = observed
                for field in fields:
                    self.require(environment.get(field) == observed, "retained source SHA: " + field)
        else:
            self.degrade("retained harness and client source files not rehashed")
        for option, label, path_field, sha_field in (
            ("binary", "retained_product_binary", "binary", "binary_sha256"),
            ("client", "retained_client_binary", "client", "client_sha256"),
        ):
            path = self.provenance.get(option)
            if path:
                self.require(environment.get(path_field) == path, "retained binary path: " + option)
                observed = hash_regular(path)
                self.hashes[label] = observed
                self.require(environment.get(sha_field) == observed, "retained binary SHA: " + option)
            else:
                self.degrade("retained " + ("product" if option == "binary" else "client") + " binary not rehashed")

    def verify_log(self, stages, log):
        observed = []

        def add_marker(item):
            if len(observed) >= MAX_STAGES:
                raise Refused("stage log marker limit exceeded")
            observed.append(item)

        for line in log.splitlines():
            if line.startswith("benchmark failed:"):
                self.fail("producer log reports benchmark failure")
            match = STAGE_LINE.fullmatch(line)
            if match:
                key, ops, concurrency, wall, p50, p95, p99, count_bytes = match.groups()
                add_marker((key, int(ops), int(concurrency), float(wall),
                            tuple(None if x == "None" else int(x) for x in (p50, p95, p99)),
                            int(count_bytes)))
            elif line.startswith("snapshot "):
                key = line[len("snapshot "):]
                if KEY_RE.fullmatch(key):
                    add_marker((key,))
        expected = [s for s in stages if s.get("action") != "multi_writer_disjoint_ranges"]
        self.require([v[0] for v in observed] == [s.get("key") for s in expected], "log stage order")
        by_key = {v[0]: v for v in observed}
        self.require(len(by_key) == len(observed), "duplicate stage log marker")
        for stage in expected:
            key = stage.get("key")
            item = by_key.get(key)
            if not item:
                continue
            snapshot_marker = len(item) == 1
            self.require(snapshot_marker == (stage.get("action") == "snapshot_create"),
                         "log marker action type", key)
            if snapshot_marker:
                continue
            self.require(item[1] == stage.get("operations"), "log operations", key)
            self.require(item[2] == stage.get("concurrency"), "log concurrency", key)
            self.require(same_rounded(item[3], nonnegative_number(stage.get("wall_seconds")), 3), "log wall", key)
            self.require(item[4] == tuple(stage.get(f"p{x}_us") for x in (50, 95, 99)),
                         "log percentiles", key)
            self.require(item[5] == stage.get("bytes"), "log bytes", key)

    def read_stage_json(self, path, budget):
        # Range readback is produced by a third SDK process. It shares the
        # same stage budget as the two range writers rather than obtaining an
        # independent 16 MiB / structural-token allowance.
        remaining = MAX_STAGE_WORKER_JSON_BYTES - budget["json_bytes"]
        if remaining <= 0:
            raise Refused("stage worker JSON byte limit exceeded")
        limit = min(MAX_WORKER_JSON_BYTES, remaining)
        reason = ("stage worker JSON byte limit exceeded" if remaining < MAX_WORKER_JSON_BYTES
                  else "worker JSON byte limit exceeded")
        body = read_regular(path, limit, reason)
        budget["json_bytes"] += len(body)
        return parse_json(body, budget)

    def verify_process_resources(self, stage, budget):
        resources = stage.get("resources")
        if not isinstance(resources, dict) or "processes_file" not in resources:
            self.degrade("some stages lack bound per-process resource evidence")
            return
        reference = resources["processes_file"]
        if (not isinstance(reference, dict) or type(reference.get("version")) is not int
                or reference["version"] != 1 or "processes" in resources):
            raise Refused("invalid process resource sidecar reference")
        expected = f"{self.paths['work']}/results/{stage['key']}/process-resources.json"
        if reference.get("path") != expected:
            raise Refused("process resource sidecar path binding")
        size = integer(reference.get("bytes"), MAX_WORKER_JSON_BYTES)
        rows = integer(reference.get("rows"), MAX_RESOURCE_PROCESSES)
        sha = reference.get("sha256")
        if size == 0 or not isinstance(sha, str) or SHA_RE.fullmatch(sha) is None:
            raise Refused("invalid process resource sidecar reference")
        remaining = MAX_STAGE_WORKER_JSON_BYTES - budget["json_bytes"]
        if remaining <= 0:
            raise Refused("stage worker JSON byte limit exceeded")
        body = read_regular(expected, min(MAX_WORKER_JSON_BYTES, remaining))
        budget["json_bytes"] += len(body)
        if len(body) != size or digest(body) != sha:
            raise Refused("process resource sidecar bytes or SHA-256")
        payload = parse_json(body, budget)
        validate_process_resources(resources, payload)
        if len(payload["processes"]) != rows:
            raise Refused("process resource sidecar row count")
        self.counts["process_resource_sidecars_read"] += 1
        self.counts["process_resource_rows_checked"] += rows
        self.degrade("process resources are sampled observations, not independently measured process lifetimes")

    def read_worker(self, path, worker, workers, action, stage, budget):
        result = self.read_stage_json(path, budget)
        self.counts["worker_json_read"] += 1
        worker_error = result.get("error", "")
        if not isinstance(worker_error, str):
            raise Refused("invalid worker error")
        for key in ("worker", "workers"):
            integer(result.get(key), MAX_WORKERS)
        self.require(result.get("worker") == worker and result.get("workers") == workers,
                     "worker identity", stage)
        self.require(result.get("action") == action, "worker action", stage)
        self.require(result.get("failures") == 0 and worker_error == "", "worker error", stage)
        if "checks" in result and not isinstance(result["checks"], dict):
            raise Refused("invalid worker checks")
        for key in ("requested", "operations", "failures", "bytes"):
            integer(result.get(key), maximum=(1 << 63) - 1 if key == "bytes" else MAX_RECORDS)
        for key in ("timed_bytes", "pages", "entries", "verified", "list_expected", "list_unique",
                    "list_unique_inodes", "checksum_bytes"):
            integer(result.get(key, 0), maximum=(1 << 63) - 1 if key in {"timed_bytes", "checksum_bytes"}
                    else MAX_RECORDS)
        for key in ("cpu_user_ns", "cpu_system_ns", "max_rss_bytes", "go_num_gc", "go_gc_pause_ns",
                    "go_heap_alloc_bytes", "go_heap_sys_bytes", "max_latency_us"):
            if key in result:
                integer(result[key], MAX_JSON_INTEGER)
        for key in ("exec_seconds", "measurement_seconds"):
            if key in result:
                nonnegative_number(result[key])
        self.require(result.get("timed_bytes", 0) <= result["bytes"],
                     "worker timed bytes exceed bytes", stage)
        if action == "write":
            self.verify_whole_file_close_worker(result, stage)
        buckets = result.get("latency_buckets", [])
        if not isinstance(buckets, list) or len(buckets) > MAX_WORKER_BUCKETS:
            raise Refused("worker histogram bucket limit exceeded")
        if budget["buckets"] + len(buckets) > MAX_STAGE_BUCKETS:
            raise Refused("stage histogram bucket limit exceeded")
        samples = 0
        last_upper = 0
        for bucket in buckets:
            if isinstance(bucket, dict):
                upper, count = bucket.get("upper_us"), bucket.get("count")
            elif isinstance(bucket, list) and len(bucket) == 2:
                upper, count = bucket
            else:
                raise Refused("invalid worker histogram bucket")
            upper = integer(upper, (1 << 63) - 1)
            count = integer(count)
            if upper <= last_upper or count == 0:
                raise Refused("invalid worker histogram bucket")
            last_upper = upper
            samples += count
            if samples > result["operations"]:
                raise Refused("worker histogram count mismatch")
        if samples != result["operations"]:
            raise Refused("worker histogram count mismatch")
        if budget["samples"] + samples > MAX_RECORDS:
            raise Refused("stage histogram sample limit exceeded")
        budget["buckets"] += len(buckets)
        budget["samples"] += samples
        return result

    def verify_whole_file_close_worker(self, result, stage):
        evidence = result.get("whole_file_close")
        if evidence is None:
            self.degrade("raw worker whole-file path evidence absent")
            return
        if not isinstance(evidence, dict) or set(evidence) != {"api_available", "attempts", "paths", "outcomes"}:
            raise Refused("invalid worker whole-file close evidence")
        if type(evidence["api_available"]) is not bool:
            raise Refused("invalid worker whole-file API availability")
        attempts = integer(evidence["attempts"])
        expected_paths = {"combined", "ordinary_fallback", "create_lease_fallback", "scalar_no_api", "unknown"}
        expected_outcomes = {"durable_closed", "mapping_committed_close_pending", "rejected", "unknown"}
        for field, keys in (("paths", expected_paths), ("outcomes", expected_outcomes)):
            values = evidence.get(field)
            if not isinstance(values, dict) or set(values) != keys:
                raise Refused("invalid worker whole-file close " + field)
            for key in keys:
                integer(values[key])
            self.require(sum(values.values()) == attempts, "worker whole-file close " + field + " total", stage)
        self.require(evidence["outcomes"]["durable_closed"] == attempts,
                     "worker whole-file close did not durably close every attempt", stage)
        self.require(evidence["paths"]["unknown"] == 0 and evidence["outcomes"]["unknown"] == 0,
                     "worker whole-file close unknown result", stage)
        if evidence["api_available"]:
            self.require(evidence["paths"]["scalar_no_api"] == 0,
                         "worker scalar whole-file path with API available", stage)
        else:
            self.require(evidence["paths"]["scalar_no_api"] == attempts,
                         "worker whole-file API absent without scalar accounting", stage)

    def verify_sidecars(self, directory, workers, results, stage):
        seen = set()
        transcript = hashlib.sha256()
        size = 0
        if sum(r.get("list_unique_inodes", 0) for r in results) > MAX_RECORDS:
            raise Refused("list sidecar count exceeds cap")
        for i in range(workers):
            body = read_regular(f"{directory}/worker-{i}.inodes.bin", MAX_SIDECAR_BYTES)
            if len(body) % 8:
                raise Refused("malformed inode sidecar")
            if (size + len(body)) // 8 > MAX_RECORDS:
                raise Refused("actual list sidecar count exceeds cap")
            values = [v[0] for v in struct.iter_unpack("<Q", body)]
            self.require(len(values) == results[i].get("list_unique_inodes", 0), "sidecar count", stage)
            self.require(all(v > 0 for v in values) and all(a < b for a, b in zip(values, values[1:])),
                         "sidecar ordering", stage)
            seen.update(values)
            transcript.update(body)
            size += len(body)
        self.require(len(seen) == sum(int(r.get("list_unique_inodes", 0)) for r in results),
                     "global inode uniqueness", stage)
        return len(seen), size, transcript.hexdigest()

    def verify_raw(self, stage, special=False):
        validate_stage_measurements(stage)
        key = stage["key"]
        workers = integer(stage.get("concurrency"), MAX_WORKERS)
        if workers < 1:
            raise Refused("zero workers")
        budget = {"json_bytes": 0, "buckets": 0, "samples": 0}
        self.verify_process_resources(stage, budget)
        if special:
            self.require(workers == 2, "range concurrency", key)
            results = [self.read_worker(f"{self.paths['work']}/correctness-range-{i}.json", i, workers,
                                        "range_write", key, budget) for i in range(workers)]
            for name in ("start", "ready-0", "ready-1"):
                read_regular(f"{self.paths['work']}/correctness-range-barrier/{name}", 4096)
        else:
            directory = f"{self.paths['work']}/results/{key}"
            self.require(stage.get("results_directory") == directory, "stage directory binding", key)
            names = directory_names(directory)
            actual = {n for n in names if re.fullmatch(r"worker-\d+\.json", n)}
            self.require(actual == {f"worker-{i}.json" for i in range(workers)}, "worker file set", key)
            results = [self.read_worker(f"{directory}/worker-{i}.json", i, workers, stage.get("action"), key, budget)
                       for i in range(workers)]
            for name in ["start", *(f"ready-{i}" for i in range(workers))]:
                read_regular(f"{directory}/barrier/{name}", 4096)

        sums = {name: sum(r.get(name, 0) for r in results)
                for name in ("requested", "operations", "failures", "bytes", "timed_bytes", "pages", "entries")}
        if not special:
            total = integer(stage.get("requested"))
            base, remainder = divmod(total, workers)
            list_geometry = False
            if stage.get("action") == "list":
                # The evidence producer uses 32 dataset directories without
                # --flat. Its supported writer counts divide 32, so each
                # worker's directory subset has the same divmod population
                # as its requested partition. Do not infer this for other
                # producer profiles or missing geometry declarations.
                scale = stage.get("scale")
                allowed = (1, 32) if scale == 100_000 else (1, 2, 4, 8, 16, 32)
                known_cell = (type(scale) is int and scale in (1_000, 10_000, 100_000) and
                              workers in allowed and key == f"list-n{scale}-c{workers}" and total == scale)
                if known_cell and stage.get("scale_kind") is not None and stage.get("seeded_dataset_population") is not None:
                    list_geometry = (stage.get("scale_kind") == "namespace-population" and
                                     type(stage.get("seeded_dataset_population")) is int and
                                     stage["seeded_dataset_population"] == scale)
                    self.require(list_geometry, "evidence list declared population geometry", key)
                if list_geometry:
                    self.degrade("evidence list worker geometry relies on unverified producer input arguments")
                else:
                    self.degrade("list worker population geometry is not independently established")
            for index, result in enumerate(results):
                expected = base + (1 if index < remainder else 0)
                self.require(result["requested"] == expected, "worker requested partition", key)
                if stage.get("action") == "list":
                    self.require(result.get("entries", 0) == result.get("list_expected", 0),
                                 "list worker entries versus expected", key)
                    if list_geometry:
                        self.require(result.get("list_expected", 0) == expected,
                                     "evidence list worker population partition", key)
                else:
                    self.require(result["operations"] == result["requested"], "worker completed partition", key)
        measured = sums["entries"] if stage.get("action") == "list" else sums["operations"]
        for name, value in (("operations", measured), ("successes", measured), ("failures", sums["failures"]),
                            ("bytes", sums["bytes"]), ("timed_bytes", sums["timed_bytes"])):
            self.require(stage.get(name) == value, "raw sum: " + name, key)
        self.require(stage.get("requested") == (measured if special else sums["requested"]),
                     "raw requested", key)
        self.require(measured == stage.get("requested"), "stage incomplete operations", key)
        self.require(stage.get("errors") == [], "stage errors", key)
        for name in ("pages", "entries"):
            if not special:
                self.require(stage.get(name) == sums[name], "raw sum: " + name, key)
        if not special:
            untimed = sums["bytes"] if stage.get("action") == "sync" else max(0, sums["bytes"] - sums["timed_bytes"])
            self.require(stage.get("setup_or_untimed_bytes") == untimed, "untimed byte accounting", key)
            self.require(same_rounded(stage.get("timed_MiB"), sums["timed_bytes"] / (1 << 20), 6),
                         "timed MiB", key)
        action = stage.get("action")
        if action == "write":
            evidence = [r.get("whole_file_close") for r in results]
            if any(item is None for item in evidence):
                self.require(stage.get("whole_file_close") is None,
                             "partial raw whole-file evidence", key)
            else:
                aggregated = {
                    "api_available": evidence[0]["api_available"],
                    "attempts": sum(item["attempts"] for item in evidence),
                    "paths": {name: sum(item["paths"][name] for item in evidence)
                              for name in evidence[0]["paths"]},
                    "outcomes": {name: sum(item["outcomes"][name] for item in evidence)
                                 for name in evidence[0]["outcomes"]},
                }
                self.require(all(item["api_available"] == aggregated["api_available"] for item in evidence),
                             "raw whole-file API availability differs", key)
                self.require(same_json_value(stage.get("whole_file_close"), aggregated),
                             "raw whole-file close aggregate", key)
            self.require(sums["timed_bytes"] == sums["bytes"],
                         "measured write timed bytes differ from total", key)
        self.require(same_rounded(stage.get("MiB"), sums["bytes"] / (1 << 20), 6), "MiB", key)
        action = stage.get("action")
        payload_action = action in {"random_read", "random_write", "append", "write", "chunk_write",
                                    "sync", "verify_dataset"} or (action == "seed_data" and
                                                                  key.startswith("seed-readdata"))
        if payload_action and measured:
            divisible = sums["bytes"] % measured == 0
            self.require(divisible, "raw aggregate payload divisibility", key)
            if divisible:
                observed_payload = sums["bytes"] // measured
                self.payload_observations[action].add(observed_payload)
                argument = stage.get("client_payload_bytes_argument")
                if argument is not None:
                    self.require(argument == observed_payload, "payload argument versus raw aggregate", key)
                expected_payload = (self.plan_append_payload if action == "append" else
                                    1 << 20 if action == "chunk_write" else self.plan_data_payload)
                if expected_payload is not None:
                    self.require(expected_payload == observed_payload, "plan payload versus raw aggregate", key)
            if action == "sync":
                self.degrade("sync payload is coverage of an idempotent barrier, not first-upload bytes")

        hist = Counter()
        starts, finishes = [], []
        for result in results:
            buckets = result.get("latency_buckets", [])
            if not isinstance(buckets, list) or len(buckets) > MAX_RECORDS:
                raise Refused("invalid latency buckets")
            worker_samples = 0
            for bucket in buckets:
                if isinstance(bucket, dict):
                    upper, count = bucket.get("upper_us"), bucket.get("count")
                elif isinstance(bucket, list) and len(bucket) == 2:
                    upper, count = bucket
                else:
                    raise Refused("invalid latency bucket")
                count = integer(count)
                hist[integer(upper, (1 << 63) - 1)] += count
                worker_samples += count
            self.require(worker_samples == result["operations"], "worker histogram count", key)
            start = integer(result.get("measure_start_unix_ns", 0), (1 << 63) - 1)
            finish = integer(result.get("measure_finish_unix_ns", 0), (1 << 63) - 1)
            if bool(start) != bool(finish) or (start and finish < start):
                raise Refused("invalid raw timing window")
            self.require(bool(start) or result["operations"] == 0, "missing worker timing", key)
            if start:
                starts.append(start)
                finishes.append(finish)
        for p in (50, 95, 99):
            self.require(stage.get(f"p{p}_us") == percentile(hist, p), "raw percentile", key)
        if not special:
            self.require(stage.get("latency_sample_count") == sum(hist.values()), "histogram sample count", key)
        if starts:
            first, last = min(starts), max(finishes)
            elapsed = (last - first) / 1e9
            if measured and elapsed == 0:
                self.degrade("raw timing interval for completed operations is zero; throughput is not independently measurable")
            self.require(stage.get("global_first_start_unix_ns") == first and
                         stage.get("global_last_finish_unix_ns") == last, "raw timing bounds", key)
            self.require(same_rounded(stage.get("global_measurement_seconds"), elapsed, 9), "raw duration", key)
            self.require(same_rounded(stage.get("ops_per_second"), measured / elapsed if elapsed else None, 3),
                         "raw operations throughput", key)
            self.require(same_rounded(stage.get("MiB_per_second"),
                                      sums["timed_bytes"] / (1 << 20) / elapsed if elapsed > 1e-9 else None, 6),
                         "raw byte throughput", key)
        else:
            self.require(stage.get("global_first_start_unix_ns") is None and
                         stage.get("global_last_finish_unix_ns") is None, "empty timing bounds", key)
            self.degrade("wall fallback duration is producer-observed, not independently timed")
            wall = nonnegative_number(stage.get("wall_seconds"))
            elapsed = nonnegative_number(stage.get("global_measurement_seconds"))
            self.require(abs(wall - elapsed) <= 0.000000501 + abs(elapsed) * 1e-13,
                         "fallback duration versus wall", key)
            for name, numerator, places, minimum in (
                ("ops_per_second", measured, 3, 0.0),
                ("MiB_per_second", sums["timed_bytes"] / (1 << 20), 6, 1e-9),
            ):
                value = stage.get(name)
                if value is None:
                    if elapsed > minimum + 0.5e-9:
                        self.fail("fallback missing throughput: " + name, key)
                    continue
                rate = nonnegative_number(value)
                if numerator == 0:
                    self.require(rate == 0, "fallback zero throughput: " + name, key)
                elif elapsed > 0.5e-9:
                    lower = numerator / (elapsed + 0.5e-9)
                    upper = numerator / (elapsed - 0.5e-9)
                    epsilon = 0.50001 * 10 ** -places
                    self.require(lower - epsilon <= rate <= upper + epsilon,
                                 "fallback throughput: " + name, key)
                else:
                    self.degrade("rounded fallback duration cannot bound a nonzero throughput")
        if "measurement_seconds_max" in stage:
            observed = max(number(r.get("measurement_seconds", 0)) for r in results)
            self.require(same_rounded(stage.get("measurement_seconds_max"), observed, 6),
                         "worker maximum measurement duration", key)
        if not special and "worker_exec_seconds_max" in stage:
            observed = max(number(r.get("exec_seconds", 0)) for r in results)
            self.require(same_rounded(stage.get("worker_exec_seconds_max"), observed, 6),
                         "worker maximum execution duration", key)
        if not special and "verified_operations" in stage:
            self.require(stage.get("verified_operations") == sum(r.get("verified", 0) for r in results),
                         "raw verified count", key)
        if not special:
            checksums = []
            for result in results:
                verified = expected_verified_count(stage, result)
                if verified is not None:
                    self.require(result.get("verified", 0) == verified, "worker expected readback count", key)
                if stage.get("action") == "sync":
                    self.require((result.get("checks") or {}).get("sync_setup_barrier") ==
                                 "all workers completed Create/Write/Sync(false) setup before timed Sync(true)",
                                 "sync setup barrier", key)
                checksum = result.get("checksum_sha256")
                if checksum is not None and not isinstance(checksum, str):
                    raise Refused("invalid worker checksum")
                if checksum:
                    if SHA_RE.fullmatch(checksum) is None:
                        raise Refused("invalid worker checksum")
                    checksums.append(checksum)
                if stage.get("action") in {"seed_data", "write", "chunk_write", "random_read", "verify_dataset"}:
                    self.require(result.get("checksum_bytes", 0) == result["bytes"],
                                 "worker checksum byte coverage", key)
                    self.require(result["operations"] == 0 or bool(checksum), "worker checksum missing", key)
            if "checksum_bytes" in stage:
                self.require(stage["checksum_bytes"] == sum(r.get("checksum_bytes", 0) for r in results),
                             "raw checksum byte coverage", key)
            if "checksum_sha256" in stage:
                combined = hashlib.sha256("".join(checksums).encode()).hexdigest() if checksums else None
                self.require(stage["checksum_sha256"] == combined, "raw checksum aggregation", key)
        if not special and "stage_ops_per_second" in stage:
            wall = number(stage.get("wall_seconds"))
            actual = stage.get("stage_ops_per_second")
            if wall <= 0.0000005:
                self.require(actual is None, "stage wall throughput", key)
            else:
                # Producer records wall rounded to 6 decimals but computes
                # this rate before rounding, so compare against the interval.
                lower = measured / (wall + 0.0000005)
                upper = measured / (wall - 0.0000005)
                rate = number(actual)
                self.require(lower - 0.000501 <= rate <= upper + 0.000501,
                             "stage wall throughput", key)
        if stage.get("action") == "list":
            unique, size, sidecar_sha = self.verify_sidecars(directory, workers, results, key)
            sidecars = stage.get("list_inode_sidecars") or {}
            if not isinstance(sidecars, dict):
                raise Refused("invalid list sidecar metadata")
            for name in ("files", "bytes"):
                integer(sidecars.get(name), MAX_JSON_INTEGER)
            self.require(unique == measured == stage.get("list_global_unique_inodes"), "list inode coverage", key)
            self.require(sidecars.get("files") == workers and sidecars.get("bytes") == size and
                         sidecars.get("sha256_of_concatenated_worker_sidecars") == sidecar_sha,
                         "list sidecar digest", key)
            for name in ("list_expected", "list_unique", "list_unique_inodes"):
                self.require(sum(r.get(name, 0) for r in results) == measured, "list raw coverage: " + name, key)
            for reported, raw in (("list_expected_entries", "list_expected"),
                                  ("list_unique_entries", "list_unique"),
                                  ("list_unique_inodes_per_worker_sum", "list_unique_inodes")):
                if stage.get(reported) is None:
                    self.degrade("some list identity projections are absent from the report")
                else:
                    integer(stage[reported], MAX_RECORDS)
                    self.require(stage[reported] == sum(r.get(raw, 0) for r in results),
                                 "list raw projection: " + reported, key)
            uniqueness = stage.get("list_global_inode_uniqueness_verified")
            if uniqueness is None:
                self.degrade("some list identity projections are absent from the report")
            elif not isinstance(uniqueness, bool):
                raise Refused("invalid list uniqueness flag")
            else:
                self.require(uniqueness == (unique == stage.get("requested")), "list uniqueness projection", key)
            if "entries_per_page" in stage:
                expected_ratio = sums["entries"] / sums["pages"] if sums["pages"] else None
                self.require(same_rounded(stage["entries_per_page"], expected_ratio, 3), "list entries per page", key)
            else:
                self.degrade("some list rate projections are absent from the report")
            if "pages_per_second" in stage and starts:
                expected_rate = sums["pages"] / elapsed if elapsed else None
                self.require(same_rounded(stage["pages_per_second"], expected_rate, 3), "list pages per second", key)
            else:
                self.degrade("some list page rates cannot be independently reconstructed")
            self.require(all((r.get("checks") or {}).get("list_exact_name_and_per_worker_inode_uniqueness")
                             == "true" for r in results), "list raw name checks", key)
        if stage.get("action") == "cas_race":
            outcomes = [(r.get("checks") or {}).get("cas_race_outcome") for r in results]
            self.require(sorted(str(v) for v in outcomes) == ["loser", "winner"], "CAS one winner", key)
            self.require(all((r.get("checks") or {}).get("cas_race_verified") == "true" for r in results),
                         "CAS raw verification", key)
            projection = []
            targets = []
            for result in results:
                checks = result.get("checks") or {}
                outcome = checks.get("cas_race_outcome")
                target = checks.get("cas_race_target_checksum")
                source = checks.get("cas_race_source_checksum")
                target_valid = isinstance(target, str) and SHA_RE.fullmatch(target) is not None
                source_valid = (source == "absent" if outcome == "winner" else
                                isinstance(source, str) and SHA_RE.fullmatch(source) is not None)
                self.require(target_valid and source_valid, "CAS raw checksum format", key)
                if target_valid:
                    targets.append(target)
                projection.append({"worker": result["worker"], "outcome": outcome,
                                   "target_checksum": target, "source_checksum": source})
            self.require(len(targets) == 2 and targets[0] == targets[1], "CAS raw target checksum agreement", key)
            if stage.get("cas_race_outcomes") is None:
                self.degrade("CAS outcome projection is absent from the report")
            else:
                self.require(same_json_value(stage["cas_race_outcomes"], projection), "CAS outcome projection", key)
        if special:
            verify = self.read_stage_json(f"{self.paths['work']}/correctness-verify.json", budget)
            verify_error = verify.get("error", "")
            if not isinstance(verify_error, str):
                raise Refused("invalid range verification error")
            self.require(verify_error == "", "range verification error", key)
            checks = verify.get("checks")
            if not isinstance(checks, dict):
                raise Refused("invalid range verification checks")
            for name in ("failures", "verified", "checksum_bytes"):
                integer(verify.get(name), MAX_JSON_INTEGER)
            content_sha = checks.get("shared_sha256")
            self.require(verify.get("action") == "verify_shared" and verify.get("failures") == 0 and
                         verify.get("verified") == 32 and verify.get("checksum_bytes") == 32 << 20 and
                         isinstance(content_sha, str) and SHA_RE.fullmatch(content_sha) is not None and
                         same_json_value(stage.get("details"), checks), "range verification", key)
            self.require(measured == 32 and sums["bytes"] == 32 << 20 and
                         all(r["operations"] == 16 and r["bytes"] == 16 << 20 and
                             r.get("timed_bytes", 0) == 16 << 20 for r in results),
                         "range workload geometry", key)
            if stage.get("range_writer_operations") is None:
                self.degrade("range writer operation projection is absent from the report")
            else:
                integer(stage["range_writer_operations"], MAX_RECORDS)
                self.require(stage["range_writer_operations"] == sum(r["operations"] for r in results),
                             "range writer operations projection", key)
            self.degrade("range wall time and post-read checksum are not independently reconstructed")
        self.counts["raw_stages_checked"] += 1

    def verify_snapshot(self, stage):
        validate_stage_measurements(stage)
        self.verify_process_resources(stage, {"json_bytes": 0})
        key = stage["key"]
        snapshot = stage.get("snapshot")
        if not isinstance(snapshot, dict):
            raise Refused("invalid snapshot metadata")
        integer(snapshot.get("bytes"), MAX_JSON_INTEGER)
        size = integer(stage.get("bytes"), (1 << 63) - 1)
        elapsed = number(stage.get("global_measurement_seconds"))
        wall = number(stage.get("wall_seconds"))
        sha = snapshot.get("sha256")
        self.require(stage.get("requested") == 1 and stage.get("operations") == 1 and
                     stage.get("successes") == 1 and stage.get("failures") == 0 and stage.get("errors") == [],
                     "snapshot operation accounting", key)
        self.require(size > 0 and snapshot.get("bytes") == size and stage.get("timed_bytes") == size and
                     isinstance(sha, str) and SHA_RE.fullmatch(sha) is not None,
                     "snapshot reported bytes and SHA", key)
        self.require(elapsed > 0 and same_rounded(wall, elapsed, 6), "snapshot reported duration", key)
        self.require(same_rounded(stage.get("MiB"), size / (1 << 20), 6), "snapshot reported MiB", key)
        if elapsed > 0.0000000005:
            for name, numerator in (("ops_per_second", 1), ("MiB_per_second", size / (1 << 20))):
                lower = numerator / (elapsed + 0.0000000005)
                upper = numerator / (elapsed - 0.0000000005)
                rate = number(stage.get(name))
                self.require(lower - 0.000000501 <= rate <= upper + 0.000000501,
                             "snapshot reported rate", key)
            micros = elapsed * 1_000_000
            if not math.isfinite(micros):
                raise Refused("snapshot duration exceeds supported range")
            us = max(1, int(micros))
            self.require(all(isinstance(stage.get(f"p{p}_us"), int) and
                             abs(stage[f"p{p}_us"] - us) <= 1 for p in (50, 95, 99)),
                         "snapshot reported percentile", key)
        self.degrade("snapshot command result and wall duration lack independent raw output")
        self.counts["snapshot_stages_unverifiable"] += 1

    def verify_stages(self, report, log):
        stages = report.get("stages")
        if not isinstance(stages, list) or len(stages) > MAX_STAGES:
            raise Refused("invalid number of stages")
        keys = []
        matrix = defaultdict(lambda: defaultdict(set))
        setup = measured = 0
        max_ops = max_requested = 0
        for stage in stages:
            if not isinstance(stage, dict):
                raise Refused("invalid stage")
            validate_stage_measurements(stage)
            key = stage.get("key")
            if not isinstance(key, str) or not KEY_RE.fullmatch(key):
                raise Refused("invalid stage key")
            keys.append(key)
            action = stage.get("action")
            if not isinstance(action, str) or action not in KNOWN_ACTIONS:
                raise Refused("invalid stage action")
            ops = integer(stage.get("operations"))
            requested = integer(stage.get("requested"))
            concurrency = integer(stage.get("concurrency"), MAX_WORKERS)
            for field in ("successes", "failures", "bytes", "timed_bytes", "setup_or_untimed_bytes",
                          "pages", "entries", "latency_sample_count", "checksum_bytes", "verified_operations",
                          "list_expected_entries", "list_global_unique_inodes", "list_unique_entries",
                          "list_unique_inodes_per_worker_sum", "global_first_start_unix_ns",
                          "global_last_finish_unix_ns", "p50_us", "p95_us", "p99_us",
                          "range_writer_operations", "seeded_dataset_population", "client_payload_bytes_argument"):
                if stage.get(field) is not None:
                    integer(stage[field], MAX_RECORDS if field == "seeded_dataset_population" else MAX_JSON_INTEGER)
            if stage.get("seeded_dataset_population") is None and action not in {
                "multi_writer_disjoint_ranges", "snapshot_create"
            }:
                self.degrade("some seeded dataset populations are absent; the namespace cap is not independently established")
            if concurrency == 0:
                raise Refused("zero concurrency")
            if not isinstance(stage.get("setup_only", False), bool):
                raise Refused("invalid setup flag")
            if stage.get("setup_only", False):
                setup += ops
            else:
                measured += ops
                scale = stage.get("scale")
                if isinstance(scale, bool) or not isinstance(scale, (int, str)):
                    raise Refused("invalid stage scale")
                matrix[action][scale].add(concurrency)
            max_ops, max_requested = max(max_ops, ops), max(max_requested, requested)
        self.require(len(set(keys)) == len(keys), "duplicate stage key")
        payload_arguments = report.get("stage_payload_arguments")
        if payload_arguments is None:
            self.degrade("historical report has no stage payload-argument index")
        else:
            expected_arguments = [
                {"key": stage["key"], "action": stage["action"],
                 "setup_only": stage.get("setup_only", False),
                 "client_payload_bytes_argument": stage.get("client_payload_bytes_argument")}
                for stage in stages
            ]
            self.require(same_json_value(payload_arguments, expected_arguments), "stage payload-argument index")
        measured_stages = {stage["key"]: stage for stage in stages if not stage.get("setup_only", False)}
        expected = evidence_spec()
        self.require(set(measured_stages) == set(expected), "evidence measured stage key coverage")
        for key in measured_stages.keys() & expected.keys():
            stage = measured_stages[key]
            actual = (stage.get("action"), stage.get("scale"), stage.get("concurrency"), stage.get("requested"))
            self.require(actual == expected[key], "evidence measured cell semantics", key)
        for stage in stages:
            key = stage["key"]
            expected_setup = key == "correctness-prepare" or key.startswith(("seed-", "cleanup-"))
            self.require(stage.get("setup_only", False) == expected_setup, "stage setup classification", key)
        self.verify_log(stages, log)
        reconstructed = {action: [{"scale": scale, "concurrency": sorted(values)}
                                  for scale, values in sorted(scales.items(),
                                                              key=lambda item: (isinstance(item[0], str), str(item[0])))]
                         for action, scales in sorted(matrix.items())}
        self.require(same_json_value(report.get("actual_matrix"), reconstructed), "actual matrix from stages")
        limits = report.get("object_limit")
        if not isinstance(limits, dict):
            raise Refused("invalid object limit metadata")
        namespace_fields = tuple(f"{kind}_{suffix}" for kind in
                                 ("regular_files", "directories", "namespace_entries")
                                 for suffix in ("live", "high_water"))
        for field in namespace_fields:
            if limits.get(field) is None:
                self.degrade("namespace live/high-water metadata is incomplete; the cap cannot be checked")
            else:
                integer(limits[field], MAX_RECORDS)
        for kind in ("regular_files", "directories", "namespace_entries"):
            live, high = limits.get(f"{kind}_live"), limits.get(f"{kind}_high_water")
            if live is not None and high is not None:
                self.require(live <= high, "namespace live exceeds high water")
        files, directories, entries = (limits.get(f"{kind}_live") for kind in
                                       ("regular_files", "directories", "namespace_entries"))
        if all(value is not None for value in (files, directories, entries)):
            self.require(entries == files + directories, "namespace live accounting")
        files_high, directories_high, entries_high = (limits.get(f"{kind}_high_water") for kind in
                                                       ("regular_files", "directories", "namespace_entries"))
        if all(value is not None for value in (files_high, directories_high, entries_high)):
            self.require(max(files_high, directories_high) <= entries_high <= files_high + directories_high,
                         "namespace high-water bounds")
        for key, value in (("cumulative_measured_operations_all_stages", measured),
                           ("cumulative_setup_only_operations_all_stages", setup),
                           ("max_measured_operations_per_stage", max_ops),
                           ("max_requested_operations_per_stage", max_requested)):
            if limits.get(key) is not None:
                integer(limits[key], MAX_JSON_INTEGER)
            self.require(limits.get(key) == value, "stage accounting: " + key)
        self.counts.update({"stages_reported": len(stages), "measured_operations_reported": measured,
                            "setup_operations_reported": setup})
        self.degrade("namespace cap and high-water values are producer-reported, not independently measured")
        self.degrade("raw worker results do not independently prove setup classification or namespace population")
        selected = stages if self.limit_stages is None else stages[:self.limit_stages]
        if len(selected) != len(stages):
            self.degrade("stage limit prevented complete raw-stage inspection")
        for stage in selected:
            if stage.get("action") == "snapshot_create":
                self.verify_snapshot(stage)
            else:
                self.verify_raw(stage, stage.get("action") == "multi_writer_disjoint_ranges")

    def verify_boundaries(self, report):
        not_run = report.get("not_run")
        if not isinstance(not_run, list):
            raise Refused("invalid not_run declaration")
        if len(not_run) > MAX_NOT_RUN_ROWS:
            raise Refused("not_run row limit exceeded")
        declared = set()
        total_items = 0
        total_pairs = 0
        for row in not_run:
            if not isinstance(row, dict) or not isinstance(row.get("actions"), list) or not isinstance(row.get("scales"), list):
                raise Refused("invalid not_run row")
            if not isinstance(row.get("reason"), str) or not row["reason"]:
                raise Refused("missing not_run reason")
            total_items += len(row["actions"]) + len(row["scales"])
            total_pairs += len(row["actions"]) * len(row["scales"])
            if total_items > MAX_NOT_RUN_ITEMS:
                raise Refused("not_run item limit exceeded")
            if total_pairs > MAX_NOT_RUN_PAIRS:
                raise Refused("not_run pair limit exceeded")
            scales = [integer(scale) for scale in row["scales"]]
            for action in row["actions"]:
                if not isinstance(action, str) or not KEY_RE.fullmatch(action):
                    raise Refused("invalid not_run action")
                for scale in scales:
                    declared.add((action, scale))
        self.require(REQUIRED_NOT_RUN <= declared, "evidence omitted-cell declarations")
        measured_pairs = {(stage.get("action"), stage.get("scale")) for stage in report["stages"]
                          if not stage.get("setup_only", False)}
        self.require(not declared.intersection(measured_pairs), "not_run contradicts measured stage")
        unsupported = report.get("unsupported")
        if not isinstance(unsupported, list) or any(not isinstance(row, dict) for row in unsupported):
            raise Refused("invalid unsupported declaration")
        for row in unsupported:
            if not isinstance(row.get("action"), str) or not isinstance(row.get("reason"), str) or not row["reason"]:
                raise Refused("invalid unsupported row")
        actions = {row["action"] for row in unsupported}
        self.require({"RAID/EC", "SIGKILL/power loss", "cross-physical-host scaling"} <= actions,
                     "evidence unsupported boundaries")
        domains = report.get("measurement_domains")
        if not isinstance(domains, dict):
            raise Refused("invalid measurement domains")
        for name in ("raft_commit_latency", "fencing_latency", "server_go_gc", "original_single_writer_comparison"):
            item = domains.get(name)
            self.require(isinstance(item, dict) and item.get("status") == "unsupported",
                         "unsupported measurement domain: " + name)
        rf3 = report.get("rf3_verification")
        if not isinstance(rf3, dict) or not isinstance(rf3.get("verified_checkpoints"), list):
            raise Refused("invalid RF3 spot-check metadata")
        checkpoints = rf3["verified_checkpoints"]
        if rf3.get("verified_checkpoint_count") is not None:
            integer(rf3["verified_checkpoint_count"], MAX_JSON_INTEGER)
        self.require(rf3.get("status") == "spot_check_content_correlation_only" and bool(checkpoints) and
                     rf3.get("verified_checkpoint_count") == len(checkpoints) and
                     rf3.get("dataset_coverage_complete") is False and
                     rf3.get("durability_receipt_correlation_supported") is False,
                     "RF3 spot-check boundary")
        for row in checkpoints:
            self.require(isinstance(row, dict) and isinstance(row.get("new_object_count"), int) and
                         not isinstance(row.get("new_object_count"), bool) and row["new_object_count"] > 0,
                         "RF3 checkpoint count")

    def verify(self):
        self.degrade("raw worker files and run log have no producer-published SHA-256 chain")
        self.degrade("source Git commit/tree, run-time source cleanliness and actual build/process linkage not independently proven")
        self.degrade("RF3 spot-check has no retained per-object baseline transcript or durability receipt mapping")
        self.degrade("cleanup is producer-reported only; runtime processes, ports and mounts not independently checked")
        self.degrade("worker process exit codes are not independently bound to retained worker JSON")
        self.degrade("worker readback counts and checksums are client-reported; individual readback bytes are not retained")
        self.degrade("known path-name and hard-link checks do not identify secret content; operator must select non-secret inputs")
        self.degrade("literal /data1 paths and symlinks are rejected but bind-mounted aliases are not identified")
        self.degrade("JSON byte and structural-token limits are not a measured Python heap ceiling")
        self.degrade("declared omissions and expected matrix do not prove unrecorded operations never ran")
        self.degrade("stage wall duration, snapshot output, resource metrics and workload semantics not independently established")
        self.degrade("raw aggregate bytes per operation do not prove identical per-file sizes")
        try:
            if len({self.paths[name] for name in ("report", "summary", "manifest", "log")}) != 4:
                raise Refused("artifact paths are not distinct")
            report_body, summary_body = self.artifact("report"), self.artifact("summary")
            manifest_body, log_body = self.artifact("manifest"), self.artifact("log")
            report, summary, manifest = map(parse_json, (report_body, summary_body, manifest_body))
            try:
                log = log_body.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise Refused("invalid log encoding") from exc
            self.verify_artifacts(report, summary, manifest, report_body, summary_body, log)
            self.verify_summary(report, summary)
            self.verify_provenance_files(report)
            self.require(report.get("success") is True and report.get("error") is None, "producer reported failure")
            self.require(report.get("profile") == "evidence", "unsupported profile")
            self.require(report.get("work_directory") == self.paths["work"], "work directory binding")
            plan = report.get("plan")
            if not isinstance(plan, dict):
                raise Refused("invalid plan")
            for field, attribute in (("data_payload_bytes", "plan_data_payload"),
                                     ("append_payload_bytes", "plan_append_payload")):
                value = plan.get(field)
                if value is None:
                    self.degrade("historical plan does not bind configured per-file payload sizes")
                else:
                    value = integer(value, 8 << 20)
                    if value < 1:
                        raise Refused("invalid configured payload")
                    setattr(self, attribute, value)
            cleanup = report.get("cleanup")
            self.require(isinstance(cleanup, dict) and cleanup.get("still_running_owned") == [] and
                         report.get("cleanup_errors") in (None, []), "producer cleanup state")
            self.verify_stages(report, log)
            self.verify_boundaries(report)
        except Pending as exc:
            self.degrade(str(exc))
        except Refused as exc:
            self.fail(str(exc))
        return self.result()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("report", "summary", "manifest", "log", "work"):
        parser.add_argument("--" + name, required=True,
                            help="absolute non-secret evidence path; known sensitive names and symlinks rejected")
    parser.add_argument("--source-root", help="optional explicit retained source root; hashes only two known source files")
    parser.add_argument("--binary", help="optional explicit retained product binary to rehash")
    parser.add_argument("--client", help="optional explicit retained SDK client binary to rehash")
    parser.add_argument("--limit-stages", type=int, help="inspect only this many raw stages; always incomplete")
    args = parser.parse_args(argv)
    if args.limit_stages is not None and not 0 <= args.limit_stages <= MAX_STAGES:
        parser.error("--limit-stages must be between 0 and 2000")
    try:
        verifier = Verifier({name: getattr(args, name) for name in
                             ("report", "summary", "manifest", "log", "work")}, args.limit_stages,
                            {name: getattr(args, name) for name in ("source_root", "binary", "client")})
        result = verifier.verify()
    except Refused as exc:
        result = {"status": "FAIL", "success": False, "failures": [{"check": str(exc)}],
                  "degraded": [], "counts": {}, "sha256": {}}
    print(json.dumps(result, indent=2, sort_keys=True))
    return {"PASS": 0, "FAIL": 1, "INCOMPLETE": 2}[result["status"]]


if __name__ == "__main__":
    sys.exit(main())
