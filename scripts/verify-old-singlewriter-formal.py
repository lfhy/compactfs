#!/usr/bin/env python3
"""Independently verify the formal legacy-versus-distributed c=1 report.

The comparison producer is deliberately not imported.  This verifier starts
from the final report and re-opens every raw report, summary and artifact
manifest.  It rejects a superficially successful top-level report when action
coverage, sampled readback, resource/network observations, SHA chains, process
or port cleanup, mount cleanup, or the configured round/scale matrix is incomplete.

The result is a deterministic JSON summary.  The command is read-only and may
therefore run after a benchmark without starting another workload.
"""

from __future__ import annotations

import argparse
import calendar
import datetime
import hashlib
import json
import math
import os
import pathlib
import re
import statistics
import subprocess
import sys
import tempfile
from typing import Any

DEFAULT_SCALES = (1000, 10000, 100000)
DEFAULT_ROUNDS = tuple(range(1, 4))
# These aliases are retained for helper callers and tests.  A verification
# run temporarily binds them to the matrix declared by its final report.
SCALES = DEFAULT_SCALES
ROUNDS = DEFAULT_ROUNDS
ACTIONS = (
    "create",
    "stat",
    "open",
    "list",
    "random_read",
    "random_write",
    "append",
    "sync",
    "write",
    "rename",
    "delete",
)
CURRENT_STAGE_ACTIONS = (
    "lookup",
    "stat",
    "open",
    "list",
    "create",
    "rename",
    "delete",
    "random_read",
    "random_write",
    "append",
    "sync_reopen",
    "write",
)
# plan_compare_c1 publishes its requested operation list in a different order
# from run_compare_c1's measured stages.  Keep both producer facts explicit.
CURRENT_PLAN_ACTIONS = (
    "lookup",
    "stat",
    "open",
    "list",
    "create",
    "rename",
    "delete",
    "random_read",
    "random_write",
    "append",
    "write",
    "sync_reopen",
)
MUTATION_VERIFY_INTERVAL = 1024
LEGACY_ACTIONS = (
    "create",
    "stat",
    "open",
    "list",
    "random_read",
    "random_write",
    "append",
    "sync",
    "write",
    "rename",
    "delete",
)
LEGACY_ROUND_COMMIT = "f761ef6e81df0251e7d88975bea052b35d62916c"
LEGACY_ROUND_TREE = "12c5a669cb345c45d94996a6805a4b35e434297f"
CURRENT_FORMAL_COMMIT = "8f8c9b640e485e0e8f61f8cc2b49e60716503cd9"
CURRENT_FORMAL_TREE = "884870c40e37309c66e70c03e61486016b9e80e4"
CURRENT_HARNESS_PATH = "scripts/benchmark-multiwriter.py"
CURRENT_CLIENT_SOURCE_PATH = "scripts/benchmark-multiwriter-client.go"
LEGACY_HARNESS_PATH = "scripts/benchmark-singlewriter.go"
COORDINATOR_SOURCE_PATH = "scripts/compare-old-singlewriter.py"
CURRENT_WARMUP_OPERATIONS = 64
CURRENT_STAGE_PLAN = (
    ("seed-warmup-meta", "seed_meta", True, "warmup"),
    ("warmup-lookup", "lookup", True, "warmup"),
    ("warmup-stat", "stat", True, "warmup"),
    ("warmup-open", "open", True, "warmup"),
    ("warmup-list", "list", True, "warmup"),
    ("cleanup-warmup-meta", "delete", True, "warmup"),
    ("seed-warmup-data", "seed_data", True, "warmup"),
    ("warmup-randomread", "random_read", True, "warmup"),
    ("warmup-randomwrite", "random_write", True, "warmup"),
    ("cleanup-warmup-data", "delete", True, "warmup"),
    ("seed-meta{scale}", "seed_meta", True, "scale"),
    ("lookup-n{scale}-c1", "lookup", False, "scale"),
    ("stat-n{scale}-c1", "stat", False, "scale"),
    ("open-n{scale}-c1", "open", False, "scale"),
    ("list-n{scale}-c1", "list", False, "scale"),
    ("create-n{scale}-c1", "create", False, "scale"),
    ("rename-n{scale}-c1", "rename", False, "scale"),
    ("delete-n{scale}-c1", "delete", False, "scale"),
    ("seed-data{scale}", "seed_data", True, "scale"),
    ("randomread-n{scale}-c1", "random_read", False, "scale"),
    ("randomwrite-n{scale}-c1", "random_write", False, "scale"),
    ("append-n{scale}-c1", "append", False, "scale"),
    ("sync-reopen-n{scale}-c1", "sync_reopen", False, "scale"),
    ("write-n{scale}-c1", "write", False, "scale"),
    ("cleanup-meta{scale}", "delete", True, "scale"),
    ("cleanup-data{scale}", "delete", True, "scale"),
    ("cleanup-written{scale}", "delete", True, "scale"),
)
CURRENT_SETUP_STAGES = sum(1 for item in CURRENT_STAGE_PLAN if item[2])
CURRENT_MEASURED_STAGES = len(CURRENT_STAGE_PLAN) - CURRENT_SETUP_STAGES
FINAL_KIND = "compactfs-legacy-singlewriter-vs-distributed-c1"
VERIFY_FORMAT = "compactfs-old-singlewriter-formal-verification-v1"
MAX_JSON_BYTES = 256 << 20
SHA_RE = re.compile(r"^[0-9a-f]{64}$")
COMMIT_RE = re.compile(r"^[0-9a-f]{40}$")
PORT_RE = re.compile(r"^[0-9]+$")
UTC_RE = re.compile(
    r"^(?P<year>[0-9]{4})-(?P<month>[0-9]{2})-(?P<day>[0-9]{2})"
    r"T(?P<hour>[0-9]{2}):(?P<minute>[0-9]{2}):(?P<second>[0-9]{2})"
    r"(?:\.(?P<fraction>[0-9]{1,9}))?Z$"
)


class FormalVerificationError(RuntimeError):
    pass


def matrix_from_configuration(configuration: dict[str, Any]) -> tuple[tuple[int, ...], tuple[int, ...]]:
    """Validate and return the producer-declared round/scale matrix."""
    rounds_value = configuration.get("rounds")
    require(isinstance(rounds_value, int) and not isinstance(rounds_value, bool),
            "configuration rounds must be an integer")
    require(1 <= rounds_value <= 10,
            "configuration rounds must be in 1..10")
    scales_value = configuration.get("scales")
    require(isinstance(scales_value, list) and scales_value,
            "configuration scales must be a non-empty list")
    scales: list[int] = []
    for scale in scales_value:
        require(isinstance(scale, int) and not isinstance(scale, bool),
                "configuration scales must contain integers")
        require(1 <= scale <= 1_000_000,
                "configuration scales must be in 1..1,000,000")
        require(scale not in scales,
                "configuration scales must not contain duplicates")
        scales.append(scale)
    return tuple(range(1, rounds_value + 1)), tuple(scales)


def fail(message: str) -> None:
    raise FormalVerificationError(message)


def require(condition: Any, message: str) -> None:
    if not condition:
        fail(message)


def sha256_file(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def record_artifact(records: dict[tuple[str, str], dict[str, Any]], path_value: Any,
                    kind: str, *, status: str = "rehashed",
                    sha256: str | None = None) -> None:
    """Record a deterministic inventory entry without treating SHA binding as a rehash."""
    path = pathlib.Path(os.fspath(path_value))
    key = (kind, str(path))
    size = None
    if status != "not_rehashable" and path.is_file() and not path.is_symlink():
        size = path.stat().st_size
    entry = {
        "kind": kind,
        "path": str(path),
        "status": status,
        "sha256": sha256,
        "bytes": size,
    }
    previous = records.get(key)
    if previous is not None:
        require(previous == entry, f"artifact record changed during verification: {path}")
        return
    records[key] = entry


def reject_data1(value: Any, label: str) -> None:
    if isinstance(value, pathlib.PurePath):
        value = os.fspath(value)
    if isinstance(value, str):
        parts = pathlib.PurePath(value).parts
        if "data1" in parts or value == "/data1" or value.startswith("/data1/"):
            fail(f"{label} must not reference /data1: {value}")


def regular_file(path_value: Any, label: str) -> pathlib.Path:
    require(isinstance(path_value, str) and path_value, f"{label} is missing")
    path = pathlib.Path(path_value)
    # Historical evidence may refer to /data1 through the disk1 migration; reads are
    # permitted.  CLI run-root output and JSON writes are rejected separately.
    require(path.is_absolute(), f"{label} must be absolute: {path}")
    require(not path.is_symlink(), f"{label} must not be a symlink: {path}")
    require(path.is_file(), f"{label} is not a regular file: {path}")
    return path


def load_json(path: pathlib.Path, label: str) -> tuple[dict[str, Any], bytes, str]:
    info = path.stat()
    require(0 < info.st_size <= MAX_JSON_BYTES, f"{label} has invalid size {info.st_size}")
    body = path.read_bytes()
    try:
        value = json.loads(body)
    except json.JSONDecodeError as error:
        fail(f"{label} is not valid JSON: {error}")
    require(isinstance(value, dict), f"{label} root is not an object")
    return value, body, hashlib.sha256(body).hexdigest()


def expect_sha(value: Any, label: str) -> str:
    require(isinstance(value, str) and SHA_RE.fullmatch(value) is not None,
            f"{label} is not a lowercase SHA-256")
    return value


def expect_number(value: Any, label: str, *, positive: bool = False) -> float:
    require(isinstance(value, (int, float)) and not isinstance(value, bool),
            f"{label} is not numeric")
    number = float(value)
    require(math.isfinite(number), f"{label} is not finite")
    require(number >= 0, f"{label} is negative")
    if positive:
        require(number > 0, f"{label} must be positive")
    return number


def expect_int(value: Any, label: str, *, minimum: int = 0) -> int:
    require(isinstance(value, int) and not isinstance(value, bool),
            f"{label} is not an integer")
    require(value >= minimum, f"{label} is below {minimum}")
    return value


def expect_list(value: Any, label: str, length: int | None = None) -> list[Any]:
    require(isinstance(value, list), f"{label} is not a list")
    if length is not None:
        require(len(value) == length, f"{label} must contain {length} items")
    return value


def expect_object(value: Any, label: str) -> dict[str, Any]:
    require(isinstance(value, dict), f"{label} is not an object")
    return value


def exact_keys(value: dict[str, Any], expected: set[str], label: str) -> None:
    missing = sorted(expected - set(value))
    extra = sorted(set(value) - expected)
    require(not missing and not extra,
            f"{label} keys differ: missing={missing} extra={extra}")


def median(values: list[float]) -> float:
    require(bool(values), "cannot compute a median of an empty list")
    return float(statistics.median(values))


def expected_order(round_number: int, scale_index: int) -> list[str]:
    return (["legacy", "current"] if (round_number - 1 + scale_index) % 2 == 0
            else ["current", "legacy"])


def expect_commit(value: Any, label: str) -> str:
    require(isinstance(value, str) and COMMIT_RE.fullmatch(value) is not None,
            f"{label} is not a lowercase 40-character commit")
    return value


def parse_utc_timestamp(value: Any) -> tuple[int, int] | None:
    """Return (epoch nanoseconds, source precision) for a trusted producer UTC value.

    The current benchmark emits whole seconds while the legacy helper emits
    nanoseconds.  Precision is returned separately so boundary comparisons do
    not mistake timestamp truncation for a real sub-second overlap.
    """
    if not isinstance(value, str):
        return None
    match = UTC_RE.fullmatch(value)
    if match is None:
        return None
    fields = {name: int(match.group(name)) for name in
              ("year", "month", "day", "hour", "minute", "second")}
    try:
        datetime.datetime(
            fields["year"], fields["month"], fields["day"],
            fields["hour"], fields["minute"], fields["second"],
            tzinfo=datetime.timezone.utc,
        )
        seconds = calendar.timegm((
            fields["year"], fields["month"], fields["day"],
            fields["hour"], fields["minute"], fields["second"],
        ))
    except (OverflowError, ValueError):
        return None
    fraction = match.group("fraction") or ""
    nanoseconds = int((fraction + "000000000")[:9])
    precision = 1_000_000_000 if not fraction else 10 ** (9 - len(fraction))
    return seconds * 1_000_000_000 + nanoseconds, precision


def git_read(repo: pathlib.Path, *args: str) -> subprocess.CompletedProcess[bytes]:
    environment = dict(os.environ)
    environment["GIT_OPTIONAL_LOCKS"] = "0"
    environment["GIT_NO_REPLACE_OBJECTS"] = "1"
    environment["LC_ALL"] = "C"
    try:
        return subprocess.run(
            ["git", "-C", str(repo), "--no-optional-locks", *args],
            check=False, capture_output=True, timeout=30, env=environment,
        )
    except FileNotFoundError:
        fail("git is unavailable; refusing to trust self-declared source provenance")
    except subprocess.TimeoutExpired:
        fail(f"git timed out while reading source provenance from {repo}")


def git_text(repo: pathlib.Path, *args: str, label: str) -> str:
    completed = git_read(repo, *args)
    require(completed.returncode == 0,
            f"{label} failed: {completed.stderr.decode(errors='replace').strip()}")
    return completed.stdout.decode("utf-8", errors="replace").strip()


def validate_fixed_source(source: dict[str, Any], expected_commit: str,
                          expected_tree: str, label: str) -> dict[str, Any]:
    """Bind a source record to one exact commit/tree and the checkout's Git object."""
    require(source.get("commit") == expected_commit,
            f"{label} source commit is not the fixed formal commit")
    require(source.get("tree") == expected_tree,
            f"{label} source tree is not the fixed formal tree")
    require(source.get("detached") is True, f"{label} source must be detached")
    require(source.get("status_clean") is True, f"{label} source must be clean")
    path_value = source.get("path")
    require(isinstance(path_value, str) and path_value,
            f"{label} source path is missing")
    repo = pathlib.Path(path_value)
    require(repo.is_absolute() and repo.is_dir() and not repo.is_symlink(),
            f"{label} source path must be an existing absolute directory")
    top = pathlib.Path(git_text(repo, "rev-parse", "--show-toplevel",
                                label=f"{label} source top-level"))
    require(top.resolve() == repo.resolve(),
            f"{label} source path is not the repository root: {top} != {repo}")
    require(git_text(repo, "rev-parse", "HEAD", label=f"{label} source HEAD")
            == expected_commit,
            f"{label} checkout HEAD does not match its source record")
    object_type = git_text(repo, "cat-file", "-t", expected_commit,
                           label=f"{label} commit object")
    require(object_type == "commit", f"{label} fixed object is not a commit")
    object_tree = git_text(repo, "rev-parse", f"{expected_commit}^{{tree}}",
                           label=f"{label} fixed tree object")
    require(object_tree == expected_tree,
            f"{label} commit object does not map to the fixed tree")
    commit_body = git_text(repo, "cat-file", "-p", expected_commit,
                           label=f"{label} commit body")
    header_tree = commit_body.splitlines()[0] if commit_body else ""
    require(header_tree == f"tree {expected_tree}",
            f"{label} commit header does not bind the fixed tree")
    symbolic = git_read(repo, "symbolic-ref", "-q", "HEAD")
    require(symbolic.returncode == 1,
            f"{label} source checkout is not detached")
    worktree_status = git_read(
        repo, "status", "--porcelain=v1", "--untracked-files=all"
    )
    require(worktree_status.returncode == 0,
            f"{label} source worktree status failed")
    dirty = worktree_status.stdout.decode("utf-8", errors="replace").strip()
    require(not dirty,
            f"{label} source worktree is not clean: {dirty.splitlines()[:10]}")
    return {
        "commit": expected_commit,
        "tree": expected_tree,
        "path": str(repo.resolve()),
        "git_object_verified": True,
        "git_status_clean_verified": True,
    }


def source_blob(source: dict[str, Any], relative_path: str,
                label: str) -> dict[str, Any]:
    """Hash one committed blob, never the potentially replaced working file."""
    repo = pathlib.Path(source["path"])
    commit = source["commit"]
    revision = f"{commit}:{relative_path}"
    require(git_text(repo, "cat-file", "-t", revision,
                     label=f"{label} Git object") == "blob",
            f"{label} is not a committed blob at {commit}")
    completed = git_read(repo, "cat-file", "blob", revision)
    require(completed.returncode == 0,
            f"could not read {label} blob at {commit}")
    body = completed.stdout
    return {
        "commit": commit,
        "path": relative_path,
        "git_blob": git_text(repo, "rev-parse", revision,
                             label=f"{label} Git blob id"),
        "bytes": len(body),
        "sha256": hashlib.sha256(body).hexdigest(),
    }


def require_within(path: pathlib.Path, root: pathlib.Path, label: str) -> None:
    resolved = path.resolve()
    root = root.resolve()
    require(resolved.is_relative_to(root), f"{label} is outside {root}: {resolved}")


def expected_current_stage_key(template: str, scale: int) -> str:
    return template.format(scale=scale)


def classify_time_order(left_start: int, left_finish: int,
                        left_start_upper: int, left_finish_upper: int,
                        right_start: int, right_finish: int,
                        right_start_upper: int,
                        right_finish_upper: int) -> str:
    """Classify raw intervals without turning timestamp truncation into overlap.

    Every recorded start/finish is a lower bound, while start+precision and
    finish+precision are conservative exclusive upper bounds.  A proven order
    needs one interval's finish upper bound to precede the other's start lower
    bound.  Definite overlap needs each start upper bound to precede the other
    finish lower bound.  Anything else is indeterminate and must degrade proof.
    """
    left_before = left_finish_upper <= right_start
    right_before = right_finish_upper <= left_start
    require(not (left_before and right_before),
            "raw intervals have contradictory recorded order")
    if left_before:
        return "left_before"
    if right_before:
        return "right_before"
    if (left_start_upper <= right_finish and
            right_start_upper <= left_finish):
        return "overlap"
    return "indeterminate"


def classify_interval_order(left: dict[str, Any],
                            right: dict[str, Any]) -> str:
    return classify_time_order(
        left["started_ns"], left["finished_ns"],
        left["started_ns"] + left["started_precision_ns"],
        left["finished_ns"] + left["finished_precision_ns"],
        right["started_ns"], right["finished_ns"],
        right["started_ns"] + right["started_precision_ns"],
        right["finished_ns"] + right["finished_precision_ns"],
    )


def raw_report_interval(raw: dict[str, Any], label: str) -> dict[str, Any]:
    started_value = raw.get("started_utc")
    finished_value = raw.get("finished_utc")
    started = parse_utc_timestamp(started_value)
    finished = parse_utc_timestamp(finished_value)
    result: dict[str, Any] = {
        "label": label,
        "started_utc": started_value,
        "finished_utc": finished_value,
        "started_ns": started[0] if started else None,
        "started_precision_ns": started[1] if started else None,
        "finished_ns": finished[0] if finished else None,
        "finished_precision_ns": finished[1] if finished else None,
    }
    return result




def expected_bytes(action: str, scale: int) -> int:
    if action in ("random_read", "random_write", "write"):
        return scale * 4096
    if action == "append":
        return scale * 1024
    return 0


def sample_count(scale: int) -> int:
    return (scale + 63) // 64


def expected_current_verified(action: str, scale: int) -> int:
    if action == "random_read":
        return scale
    if action in ("random_write", "append", "write"):
        return sample_count(scale)
    if action in ("rename", "delete", "sync"):
        return (scale + MUTATION_VERIFY_INTERVAL - 1) // MUTATION_VERIFY_INTERVAL
    return 0


def expected_legacy_verified(action: str, scale: int) -> int:
    return scale if action == "random_read" else 0


def normalize_current_action(action: str) -> str:
    return "sync" if action == "sync_reopen" else action


METRIC_FIELDS = ("ops_per_second", "MiB_per_second", "p50_us", "p95_us", "p99_us")
SIDE_LIST_FIELDS = ("operations", "successes", "bytes", "entries",
                    "verified_operations", "pages")


def numeric_metric_block(stage: dict[str, Any], label: str) -> dict[str, float]:
    for key in METRIC_FIELDS:
        expect_number(stage.get(key), f"{label}.{key}")
    return {key: float(stage[key]) for key in METRIC_FIELDS}


def raw_latency_us(stage: dict[str, Any], metric: str, label: str) -> float:
    """Match the producer's explicit us-first, integer-ns fallback semantics."""
    require(metric.endswith("_us"), f"unsupported latency metric {metric}")
    ns_metric = metric[:-3] + "_ns"
    microseconds = stage.get(metric)
    nanoseconds = stage.get(ns_metric)
    if microseconds is not None:
        value = expect_number(microseconds, f"{label}.{metric}")
        if nanoseconds is not None:
            converted = expect_number(nanoseconds, f"{label}.{ns_metric}") / 1000.0
            require(math.isclose(value, converted, rel_tol=1e-12, abs_tol=1e-9),
                    f"{label}.{metric} conflicts with {ns_metric}")
        return value
    require(nanoseconds is not None, f"{label}.{metric} is missing")
    return expect_number(nanoseconds, f"{label}.{ns_metric}") / 1000.0


def raw_metric_block(stage: dict[str, Any], label: str) -> dict[str, float]:
    return {
        "ops_per_second": expect_number(stage.get("ops_per_second"),
                                        f"{label}.ops_per_second"),
        "MiB_per_second": expect_number(stage.get("MiB_per_second"),
                                        f"{label}.MiB_per_second"),
        "p50_us": raw_latency_us(stage, "p50_us", label),
        "p95_us": raw_latency_us(stage, "p95_us", label),
        "p99_us": raw_latency_us(stage, "p99_us", label),
    }


def round_stage_from_raw(stage: dict[str, Any], label: str) -> dict[str, Any]:
    """Rebuild the stage summary emitted by the producer without importing it."""
    metrics = raw_metric_block(stage, label)
    entries = expect_int(stage.get("entries", stage.get("list_entries", 0)) or 0,
                         f"{label}.entries")
    pages = expect_int(stage.get("pages", stage.get("list_pages", 0)) or 0,
                       f"{label}.pages")
    return {
        "operations": expect_int(stage.get("operations"), f"{label}.operations"),
        "successes": expect_int(stage.get("successes"), f"{label}.successes"),
        "failures": expect_int(stage.get("failures"), f"{label}.failures"),
        "errors": expect_list(stage.get("errors"), f"{label}.errors"),
        "verified_operations": expect_int(stage.get("verified_operations", 0) or 0,
                                          f"{label}.verified_operations"),
        "verification": stage.get("verification"),
        "bytes": expect_int(stage.get("bytes", 0), f"{label}.bytes"),
        **metrics,
        "entries": entries,
        "pages": pages,
        "confirmation_boundary": stage.get("confirmation_boundary"),
        "percentile_method": stage.get("percentile_method"),
        "writer_go": stage.get("writer_go"),
        "resources": stage.get("resources"),
    }


def legacy_disk_usage_from_raw(raw: dict[str, Any]) -> dict[str, Any]:
    disk = expect_object(raw.get("disk_usage"), "legacy raw disk_usage")
    for key in ("allocated_bytes", "apparent_bytes", "directories", "regular_files"):
        expect_number(disk.get(key), f"legacy raw disk_usage.{key}")
    extra = expect_object(dict(disk), "legacy raw disk_usage")
    for key, value in extra.items():
        if key in {"allocated_bytes", "apparent_bytes", "directories", "regular_files",
                   "symlinks"}:
            expect_number(value, f"legacy raw disk_usage.{key}")
    return extra


def current_disk_usage_from_raw(raw: dict[str, Any], scale: int) -> dict[str, Any]:
    label = f"oldcmp-c1-n{scale}-legacy-equivalent"
    matches = [
        item for item in raw.get("usage_checkpoints") or []
        if isinstance(item, dict) and item.get("label") == label
    ]
    require(len(matches) == 1,
            f"current raw must contain exactly one {label} usage checkpoint; "
            f"got {len(matches)}")
    observed = matches[0]
    for key in ("objects", "apparent_bytes", "allocated_bytes",
                "logical_write_bytes_at_checkpoint"):
        expect_number(observed.get(key), f"current usage checkpoint {label}.{key}")
    return {
        "checkpoint_label": label,
        "objects": observed.get("objects"),
        "apparent_bytes": observed.get("apparent_bytes"),
        "allocated_bytes": observed.get("allocated_bytes"),
        "logical_write_bytes_at_checkpoint": observed.get(
            "logical_write_bytes_at_checkpoint"
        ),
        "scope": (
            "sum of three RF3 Data object roots after metadata and mutable-name "
            "removal, while the data and newly-written generations and retained "
            "immutable versions remain; does not include Meta bbolt/WAL or "
            "backend inventory files"
        ),
    }


def current_ports(raw: dict[str, Any]) -> tuple[dict[str, Any], list[int]]:
    ports = expect_object(raw.get("ports"), "current raw ports")
    all_ports: list[int] = []
    for name in ("gateway", "auth"):
        all_ports.append(expect_int(ports.get(name), f"current ports.{name}", minimum=1))
    for name in ("meta", "data"):
        values = expect_list(ports.get(name), f"current ports.{name}", 3)
        for value in values:
            all_ports.append(expect_int(value, f"current ports.{name}", minimum=1))
    require(len(all_ports) == len(set(all_ports)), "current raw ports are not unique")
    return ports, all_ports


def loopback_listen(value: Any, expected_port: int, label: str) -> None:
    require(isinstance(value, str), f"{label} is missing")
    match = re.fullmatch(r"127\.0\.0\.1:([0-9]+)", value)
    require(match is not None, f"{label} is not a loopback TCP address")
    require(int(match.group(1)) == expected_port,
            f"{label} does not match the recorded port {expected_port}")


def validate_current_topology(configuration_value: Any,
                              ports: dict[str, Any]) -> dict[str, Any]:
    configuration = expect_object(configuration_value, "current raw configuration")
    exact_keys(
        configuration,
        {"gateway", "auth", "meta", "data", "network_observation", "storage",
         "workload_route", "writer_processes_per_stage", "go_gc_metrics"},
        "current raw configuration",
    )
    gateway = expect_object(configuration.get("gateway"),
                            "current raw configuration.gateway")
    exact_keys(gateway, {"count", "listen", "region"},
               "current raw configuration.gateway")
    require(gateway.get("count") == 1, "current raw Gateway count must be 1")
    loopback_listen(gateway.get("listen"), int(ports["gateway"]),
                    "current raw Gateway listen")
    require(gateway.get("region") == "benchmark",
            "current raw Gateway region must be benchmark")

    auth = expect_object(configuration.get("auth"), "current raw configuration.auth")
    exact_keys(auth, {"count", "independent_process", "listen",
                      "raft_members_seen_in_generated_config"},
               "current raw configuration.auth")
    require(auth.get("count") == 1, "current raw Auth count must be 1")
    require(auth.get("independent_process") is True,
            "current raw Auth must be an independent process")
    loopback_listen(auth.get("listen"), int(ports["auth"]),
                    "current raw Auth listen")
    require(auth.get("raft_members_seen_in_generated_config") == 1,
            "current raw Auth generated membership count must be 1")

    meta = expect_object(configuration.get("meta"), "current raw configuration.meta")
    exact_keys(meta, {"count", "raft_voters", "voter_weights", "election_priorities", "listen",
                      "metadata_engine", "authority_directory",
                      "maintenance_interval"},
               "current raw configuration.meta")
    require(meta.get("count") == 3, "current raw Meta count must be 3")
    require(meta.get("raft_voters") == 3, "current raw Meta Raft voter count must be 3")
    for field, expected, label in (
        ("voter_weights", [1, 1, 1], "voter weights"),
        ("election_priorities", [100, 80, 60], "election priorities"),
    ):
        values = expect_list(meta.get(field), f"current raw Meta {label}", 3)
        for index, value in enumerate(values):
            expect_int(value, f"current raw Meta {label}[{index}]")
        require(values == expected, f"current raw Meta {label} must be {expected}")
    meta_listen = expect_list(meta.get("listen"), "current raw Meta listen", 3)
    for index, (value, port) in enumerate(zip(meta_listen, ports["meta"])):
        loopback_listen(value, int(port), f"current raw Meta listen[{index}]")
    require(meta.get("metadata_engine") == "bbolt",
            "current raw Meta metadata engine must be bbolt")
    require(meta.get("authority_directory") == "independent per Meta",
            "current raw Meta authority directories must be independent")
    require(meta.get("maintenance_interval") == "0",
            "current raw Meta maintenance interval must be 0")

    data = expect_object(configuration.get("data"), "current raw configuration.data")
    exact_keys(data, {"count", "replication_factor", "backend", "listen", "heartbeat"},
               "current raw configuration.data")
    require(data.get("count") == 3, "current raw Data count must be 3")
    require(data.get("replication_factor") == 3,
            "current raw Data replication factor must be 3")
    require(data.get("backend") == "independent Local object directories",
            "current raw Data backend must be independent Local object directories")
    data_listen = expect_list(data.get("listen"), "current raw Data listen", 3)
    for index, (value, port) in enumerate(zip(data_listen, ports["data"])):
        loopback_listen(value, int(port), f"current raw Data listen[{index}]")
    require(data.get("heartbeat") == "2s", "current raw Data heartbeat must be 2s")

    network = expect_object(configuration.get("network_observation"),
                            "current raw network_observation")
    exact_keys(network, {"interface", "source", "scope", "loopback_accounting"},
               "current raw network_observation")
    require(network.get("interface") == "lo",
            "current raw network observation must use loopback")
    require(network.get("source") == "/sys/class/net/<interface>/statistics",
            "current raw network observation source mismatch")
    require(network.get("scope") ==
            "host-wide counters; not per-process and not application payload",
            "current raw network observation scope mismatch")
    require(network.get("loopback_accounting") ==
            "each packet is counted once as tx and once as rx",
            "current raw network loopback accounting mismatch")

    storage = expect_object(configuration.get("storage"),
                            "current raw configuration.storage")
    exact_keys(storage, {"codec", "chunk_size", "writeback", "metadata_backup",
                         "read_cache_bytes", "read_ahead", "sync_mode",
                         "data_volume_bytes", "data_volume_objects",
                         "data_volume_slots"},
               "current raw configuration.storage")
    expected_storage = {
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
    }
    for key, expected in expected_storage.items():
        require(storage.get(key) == expected,
                f"current raw storage.{key} mismatch: {storage.get(key)!r}")
    require(configuration.get("workload_route") == "Gateway proxy",
            "current raw workload route must be Gateway proxy")
    require(configuration.get("writer_processes_per_stage") ==
            "one independent Go SDK process per concurrency slot",
            "current raw writer process topology mismatch")
    require(configuration.get("go_gc_metrics") ==
            "writer runtime.MemStats; server Go GC has no benchmark-facing "
            "runtime endpoint",
            "current raw Go GC metric scope mismatch")
    return configuration


def validate_current_stage_sequence(raw: dict[str, Any],
                                    scale: int) -> tuple[list[dict[str, Any]],
                                                         dict[str, dict[str, Any]]]:
    stages = expect_list(raw.get("stages"), "current raw stages",
                         len(CURRENT_STAGE_PLAN))
    ordered = [expect_object(stage, "current raw stage") for stage in stages]
    expected_keys = [expected_current_stage_key(item[0], scale)
                     for item in CURRENT_STAGE_PLAN]
    observed_keys = [stage.get("key") for stage in ordered]
    require(observed_keys == expected_keys,
            f"current raw stage key sequence mismatch: {observed_keys}")
    setup_count = 0
    measured: dict[str, dict[str, Any]] = {}
    for index, (stage, plan) in enumerate(zip(ordered, CURRENT_STAGE_PLAN)):
        key_template, action, setup_only, operation_scale = plan
        label = f"current raw stage {stage.get('key')}"
        require(stage.get("action") == action,
                f"{label} action order mismatch: {stage.get('action')!r}")
        require(stage.get("setup_only") is setup_only,
                f"{label} setup_only flag mismatch")
        # The producer records the outer plan scale for every stage, including
        # warmup stages whose operation count is min(scale, 64).
        require(stage.get("scale") == scale,
                f"{label} scale mismatch: {stage.get('scale')!r} != {scale}")
        expected_operations = (CURRENT_WARMUP_OPERATIONS
                               if operation_scale == "warmup" else scale)
        require(stage.get("concurrency") == 1, f"{label} concurrency is not 1")
        operations = expect_int(stage.get("operations"), f"{label}.operations")
        successes = expect_int(stage.get("successes"), f"{label}.successes")
        require(operations == expected_operations,
                f"{label} operations mismatch: {operations} != {expected_operations}")
        require(successes == operations, f"{label} success count mismatch")
        require(stage.get("failures") == 0, f"{label} failures are nonzero")
        require(stage.get("errors") == [], f"{label} contains errors")
        if setup_only:
            setup_count += 1
        else:
            require(str(action) in CURRENT_STAGE_ACTIONS,
                    f"{label} is not a measured action")
            measured[normalize_current_action(str(action))] = stage
    require(setup_count == CURRENT_SETUP_STAGES,
            f"current raw setup stage count is {setup_count}, expected "
            f"{CURRENT_SETUP_STAGES}")
    require(len(measured) == CURRENT_MEASURED_STAGES,
            "current raw measured stage count mismatch")
    require([normalize_current_action(str(stage.get("action")))
             for stage in ordered if not stage.get("setup_only")] ==
            [normalize_current_action(action) for action in CURRENT_STAGE_ACTIONS],
            "current raw measured action order mismatch")
    return ordered, measured


def legacy_sample_verification_from_raw(raw: dict[str, Any]) -> dict[str, Any]:
    stages = [
        expect_object(stage, "legacy sample verification stage")
        for stage in raw.get("stages") or []
        if isinstance(stage, dict) and stage.get("setup_only") is True and
        stage.get("action") == "verify_samples"
    ]
    require(len(stages) == 3,
            "legacy raw must contain exactly three sample verification stages")
    return {
        "stage_count": len(stages),
        "operations": sum(expect_int(stage.get("operations"),
                                     "legacy sample operations") for stage in stages),
        "successes": sum(expect_int(stage.get("successes"),
                                    "legacy sample successes") for stage in stages),
        "verified_operations": sum(
            expect_int(stage.get("verified_operations"),
                       "legacy sample verified_operations") for stage in stages
        ),
        "verification": [stage.get("verification") for stage in stages],
    }


def validate_final_header(report: dict[str, Any]) -> dict[str, Any]:
    require(report.get("version") == 1, "final report version is not 1")
    require(report.get("kind") == FINAL_KIND, "final report kind mismatch")
    require(report.get("success") is True, "final report success is not true")
    require(report.get("status") == "pass", "final report status is not pass")
    require(report.get("errors") == [], "final report contains errors")
    require(isinstance(report.get("started_utc"), str) and report["started_utc"],
            "final report started_utc is missing")
    require(isinstance(report.get("finished_utc"), str) and report["finished_utc"],
            "final report finished_utc is missing")
    expect_number(report.get("wall_seconds"), "final report wall_seconds", positive=True)

    configuration = expect_object(report.get("configuration"), "configuration")
    exact_keys(
        configuration,
        {"rounds", "scales", "payload_bytes", "append_bytes", "verify_every",
         "directory_page_size", "legacy_engine", "current_engine", "alternation"},
        "configuration",
    )
    rounds, scales = matrix_from_configuration(configuration)
    require(configuration.get("payload_bytes") == 4096, "payload_bytes must be 4096")
    require(configuration.get("append_bytes") == 1024, "append_bytes must be 1024")
    require(configuration.get("verify_every") == 64, "verify_every must be 64")
    require(configuration.get("directory_page_size") == 256,
            "directory_page_size must be 256")
    require(configuration.get("alternation") ==
            "variant order flips by round and scale; each variant uses a fresh "
            "volume and current cluster",
            "configuration alternation text mismatch")
    current_engine = expect_object(configuration.get("current_engine"),
                                   "configuration.current_engine")
    exact_keys(
        current_engine,
        {"metadata", "codec", "chunk_bytes", "meta_processes", "data_processes",
         "writer_processes_per_stage", "sync_mode", "read_cache_bytes",
         "writeback"},
        "configuration.current_engine",
    )
    require(current_engine.get("meta_processes") == 3,
            "current Meta process count must be 3")
    require(current_engine.get("data_processes") == 3,
            "current Data process count must be 3")
    require(current_engine.get("writer_processes_per_stage") == 1,
            "current writer process count must be 1")
    require(current_engine.get("metadata") == "bbolt", "current metadata is not bbolt")
    require(current_engine.get("codec") == "raw", "current codec is not raw")
    require(current_engine.get("chunk_bytes") == 1 << 20,
            "current chunk size is not 1 MiB")
    require(current_engine.get("sync_mode") == "backend", "current sync_mode is not backend")
    require(current_engine.get("read_cache_bytes") == 0,
            "current read cache must be zero")
    require(current_engine.get("writeback") is False, "current writeback must be disabled")
    legacy_engine = expect_object(configuration.get("legacy_engine"),
                                  "configuration.legacy_engine")
    exact_keys(
        legacy_engine,
        {"metadata", "codec", "chunk_bytes", "workers", "write_queue",
         "sync_backend", "read_cache_bytes"},
        "configuration.legacy_engine",
    )
    require(legacy_engine.get("workers") == 1, "legacy worker count must be 1")
    require(legacy_engine.get("metadata") == "bbolt", "legacy metadata is not bbolt")
    require(legacy_engine.get("codec") == "raw", "legacy codec is not raw")
    require(legacy_engine.get("chunk_bytes") == 1 << 20,
            "legacy chunk size is not 1 MiB")
    require(legacy_engine.get("write_queue") == 64, "legacy write queue must be 64")
    require(legacy_engine.get("sync_backend") is True, "legacy backend sync must be enabled")
    require(legacy_engine.get("read_cache_bytes") == 0,
            "legacy read cache must be zero")

    environment = expect_object(report.get("environment"), "environment")
    require(environment.get("gomaxprocs") == 2, "environment GOMAXPROCS must be 2")
    require(environment.get("gogc") == 200, "environment GOGC must be 200")
    require(environment.get("work_root_filesystem") == "xfs",
            "formal work root must be XFS")

    legacy_source = expect_object(report.get("legacy_source"), "legacy_source")
    current_source = expect_object(report.get("current_source"), "current_source")
    require(legacy_source.get("commit") == LEGACY_ROUND_COMMIT,
            "legacy source commit mismatch")
    require(legacy_source.get("tree") == LEGACY_ROUND_TREE,
            "legacy source tree mismatch")
    require(current_source.get("commit") == CURRENT_FORMAL_COMMIT,
            "current source commit is not the fixed formal commit")
    require(current_source.get("tree") == CURRENT_FORMAL_TREE,
            "current source tree is not the fixed formal tree")
    for variant, source in (("legacy", legacy_source), ("current", current_source)):
        require(source.get("detached") is True, f"{variant} source must be detached")
        require(source.get("status_clean") is True, f"{variant} source must be clean")
        expect_commit(source.get("commit"), f"{variant} source commit")
        expect_commit(source.get("tree"), f"{variant} source tree")
    require(current_source.get("commit") != LEGACY_ROUND_COMMIT,
            "current source cannot be the legacy commit")

    provenance = expect_object(report.get("provenance"), "provenance")
    require(provenance.get("legacy_is_ancestor") is True,
            "legacy source is not an ancestor")
    require(provenance.get("legacy_has_fs_cluster") is False,
            "legacy source unexpectedly contains fs/cluster")
    expect_sha(provenance.get("harness_go_sha256"), "provenance.harness_go_sha256")
    expect_sha(report.get("current_product_binary_sha256"),
               "current_product_binary_sha256")
    expect_sha(report.get("current_client_binary_sha256"),
               "current_client_binary_sha256")
    return {
        "configuration": configuration,
        "rounds": rounds,
        "scales": scales,
        "environment": environment,
        "legacy_source": legacy_source,
        "current_source": current_source,
    }


def validate_pair_order(report: dict[str, Any]) -> None:
    pairs = expect_list(report.get("pair_order"), "pair_order",
                        len(ROUNDS) * len(SCALES))
    expected = []
    for round_number in ROUNDS:
        for scale_index, scale in enumerate(SCALES):
            expected.append({
                "round": round_number,
                "scale": scale,
                "order": expected_order(round_number, scale_index),
            })
    require(pairs == expected,
            f"pair_order does not match the alternating "
            f"{len(ROUNDS)}x{len(SCALES)} matrix")


def reconstruct_pair_order(
        report: dict[str, Any],
        raw_rounds: dict[tuple[str, int, int], dict[str, Any]]) -> dict[str, Any]:
    """Rebuild pair order and non-overlap from raw report start/finish times."""
    pairs = expect_list(report.get("pair_order"), "pair_order",
                        len(ROUNDS) * len(SCALES))
    degraded: list[str] = []
    for (variant, round_number, scale), raw_round in raw_rounds.items():
        interval = raw_round.get("interval") or {}
        label = f"{variant} r{round_number} n{scale}"
        for field in ("started_ns", "finished_ns",
                      "started_precision_ns", "finished_precision_ns"):
            if interval.get(field) is None:
                degraded.append(f"{label}.{field} is not reconstructible from raw")
            elif field.endswith("precision_ns") and interval[field] <= 0:
                degraded.append(f"{label}.{field} is not a positive precision")
        if (interval.get("started_ns") is not None and
                interval.get("finished_ns") is not None and
                interval["finished_ns"] < interval["started_ns"]):
            degraded.append(f"{label} finishes before it starts")
    if degraded:
        return {
            "status": "degraded",
            "reconstructed_from_raw": False,
            "declared_matrix_verified": True,
            "degraded_fields": sorted(set(degraded)),
        }

    variant_orders: list[dict[str, Any]] = []
    pair_blocks: dict[int, list[dict[str, Any]]] = {}
    for pair in pairs:
        round_number = int(pair["round"])
        scale = int(pair["scale"])
        legacy = raw_rounds[("legacy", round_number, scale)]["interval"]
        current = raw_rounds[("current", round_number, scale)]["interval"]
        relation = classify_interval_order(legacy, current)
        label = f"legacy/current r{round_number} n{scale}"
        if relation == "overlap":
            fail(f"{label} raw intervals overlap")
        if relation == "indeterminate":
            degraded.append(
                f"{label} raw interval order cannot be proven at recorded precision"
            )
            observed = None
        else:
            observed = (["legacy", "current"] if relation == "left_before"
                        else ["current", "legacy"])
            require(observed == pair["order"],
                    f"r{round_number} n{scale} raw interval order {observed} "
                    f"contradicts pair_order {pair['order']}")
        variant_orders.append({
            "round": round_number,
            "scale": scale,
            "order": observed,
            "started_utc": {"legacy": legacy["started_utc"],
                            "current": current["started_utc"]},
            "finished_utc": {"legacy": legacy["finished_utc"],
                             "current": current["finished_utc"]},
        })
        pair_blocks.setdefault(round_number, []).append({
            "scale": scale,
            "started_ns": min(legacy["started_ns"], current["started_ns"]),
            "started_upper_ns": min(
                legacy["started_ns"] + legacy["started_precision_ns"],
                current["started_ns"] + current["started_precision_ns"],
            ),
            "finished_ns": max(legacy["finished_ns"], current["finished_ns"]),
            "finished_upper_ns": max(
                legacy["finished_ns"] + legacy["finished_precision_ns"],
                current["finished_ns"] + current["finished_precision_ns"],
            ),
        })

    for round_number in ROUNDS:
        blocks = sorted(pair_blocks[round_number], key=lambda item: item["scale"])
        require([item["scale"] for item in blocks] == list(SCALES),
                f"round {round_number} raw scale set does not match {SCALES}")
        for left, right in zip(blocks, blocks[1:]):
            relation = classify_time_order(
                left["started_ns"], left["finished_ns"],
                left["started_upper_ns"], left["finished_upper_ns"],
                right["started_ns"], right["finished_ns"],
                right["started_upper_ns"], right["finished_upper_ns"],
            )
            if relation == "overlap":
                fail(f"round {round_number} n{left['scale']} and "
                     f"n{right['scale']} overlap")
            if relation == "right_before":
                fail(f"round {round_number} raw scale order does not match {SCALES}")
            if relation == "indeterminate":
                degraded.append(
                    f"round {round_number} n{left['scale']} before "
                    f"n{right['scale']} cannot be proven at recorded precision"
                )

    round_blocks: dict[int, dict[str, int]] = {}
    for round_number in ROUNDS:
        blocks = pair_blocks[round_number]
        round_blocks[round_number] = {
            "started_ns": min(item["started_ns"] for item in blocks),
            "started_upper_ns": min(item["started_upper_ns"] for item in blocks),
            "finished_ns": max(item["finished_ns"] for item in blocks),
            "finished_upper_ns": max(item["finished_upper_ns"] for item in blocks),
        }
    for round_number in ROUNDS[:-1]:
        left = round_blocks[round_number]
        right = round_blocks[round_number + 1]
        relation = classify_time_order(
            left["started_ns"], left["finished_ns"],
            left["started_upper_ns"], left["finished_upper_ns"],
            right["started_ns"], right["finished_ns"],
            right["started_upper_ns"], right["finished_upper_ns"],
        )
        if relation == "overlap":
            fail(f"raw rounds {round_number} and {round_number + 1} overlap")
        if relation == "right_before":
            fail(f"raw rounds {round_number} and {round_number + 1} are reversed")
        if relation == "indeterminate":
            degraded.append(
                f"raw round {round_number} before {round_number + 1} cannot "
                "be proven at recorded precision"
            )

    precisions = {
        raw_round["interval"]["started_precision_ns"]
        for raw_round in raw_rounds.values()
    } | {
        raw_round["interval"]["finished_precision_ns"]
        for raw_round in raw_rounds.values()
    }
    quantization_note = (
        "The verifier classifies intervals using the precision actually "
        "recorded by each raw producer. Current producers emit nanoseconds, "
        "while historical reports may contain whole-second UTC. An order is "
        "accepted only when one finish upper bound precedes the other recorded "
        "start; definite overlap fails, while quantization that proves neither "
        "order nor overlap degrades the proof instead of accepting the declared "
        "pair_order."
    )
    if degraded:
        return {
            "status": "degraded",
            "reconstructed_from_raw": False,
            "declared_matrix_verified": True,
            "variant_orders": variant_orders,
            "degraded_fields": sorted(set(degraded)),
            "pairs_non_overlapping_with_quantization": False,
            "rounds_non_overlapping_with_quantization": False,
            "timestamp_precision_ns": sorted(precisions),
            "quantization_note": quantization_note,
        }
    return {
        "status": "verified",
        "reconstructed_from_raw": True,
        "declared_matrix_verified": True,
        "variant_orders": variant_orders,
        "pairs_non_overlapping_with_quantization": True,
        "rounds_non_overlapping_with_quantization": True,
        "timestamp_precision_ns": sorted(precisions),
        "quantization_note": quantization_note,
    }



COORDINATOR_VALUE_ARGUMENTS = {
    "--legacy-source", "--current-source", "--legacy-commit", "--work-root",
    "--output", "--rounds", "--scales", "--payload-bytes", "--append-bytes",
    "--verify-every", "--gomaxprocs", "--gogc", "--cpu-list",
    "--min-free-gib", "--stage-timeout", "--max-total-hours",
}
COORDINATOR_FLAG_ARGUMENTS = {
    "--execute", "--allow-nondetached", "--allow-any-work-root",
    "--keep-current-work",
}


def parse_coordinator_argv(argv: list[str]) -> dict[str, Any]:
    parsed: dict[str, Any] = {}
    index = 1
    while index < len(argv):
        token = argv[index]
        require(isinstance(token, str) and token.startswith("--"),
                "provenance.coordinator_argv contains a non-option token")
        name, separator, inline_value = token.partition("=")
        if name in COORDINATOR_FLAG_ARGUMENTS:
            require(not separator, f"flag argument takes no value: {name}")
        elif name in COORDINATOR_VALUE_ARGUMENTS:
            if not separator:
                index += 1
                require(index < len(argv), f"coordinator argument lacks a value: {name}")
                inline_value = argv[index]
        else:
            fail(f"unexpected coordinator argument: {name}")
        require(name not in parsed, f"duplicate coordinator argument: {name}")
        parsed[name] = True if name in COORDINATOR_FLAG_ARGUMENTS else inline_value
        index += 1
    return parsed


def resolve_coordinator_path(value: Any, cwd: pathlib.Path, label: str) -> pathlib.Path:
    require(isinstance(value, str) and value, f"coordinator {label} is missing")
    path = pathlib.Path(value)
    return (path if path.is_absolute() else cwd / path).resolve()


def bind_coordinator_argv(provenance: dict[str, Any], report: dict[str, Any],
                          metadata: dict[str, Any], report_path: pathlib.Path) -> set[str]:
    argv = provenance.get("coordinator_argv")
    require(isinstance(argv, list) and argv,
            "provenance.coordinator_argv is missing or empty")
    require(all(isinstance(item, str) for item in argv),
            "provenance.coordinator_argv contains a non-string")
    cwd_value = provenance.get("coordinator_cwd")
    require(isinstance(cwd_value, str) and cwd_value,
            "provenance.coordinator_cwd is missing")
    cwd = pathlib.Path(cwd_value)
    require(cwd.is_absolute(),
            "provenance.coordinator_cwd must be absolute")
    parsed = parse_coordinator_argv(argv)
    require(parsed.get("--execute") is True,
            "provenance.coordinator_argv does not contain --execute")

    configuration = report["configuration"]
    environment = report["environment"]
    expected_paths = {
        "--legacy-source": metadata["legacy_source"]["path"],
        "--current-source": metadata["current_source"]["path"],
        "--work-root": environment["work_root"],
        "--output": str(report_path),
    }
    for key, expected in expected_paths.items():
        observed = resolve_coordinator_path(parsed.get(key), cwd, key)
        require(observed == pathlib.Path(expected).resolve(),
                f"coordinator {key} does not match the final report")

    expected_values = {
        "--legacy-commit": LEGACY_ROUND_COMMIT,
        "--rounds": str(configuration["rounds"]),
        "--scales": ",".join(str(value) for value in configuration["scales"]),
        "--payload-bytes": str(configuration["payload_bytes"]),
        "--append-bytes": str(configuration["append_bytes"]),
        "--verify-every": str(configuration["verify_every"]),
        "--gomaxprocs": str(environment["gomaxprocs"]),
        "--gogc": str(environment["gogc"]),
    }
    defaults = {
        "--legacy-commit": LEGACY_ROUND_COMMIT,
        "--rounds": "3",
        "--scales": "1000,10000,100000",
        "--payload-bytes": "4096",
        "--append-bytes": "1024",
        "--verify-every": "64",
        "--gomaxprocs": "2",
        "--gogc": "200",
    }
    for key, expected in expected_values.items():
        require(parsed.get(key, defaults[key]) == expected,
                f"coordinator {key} does not match the final report")
    return set(expected_paths) | set(expected_values) | {"--execute"}


def validate_source_provenance(report: dict[str, Any],
                               metadata: dict[str, Any],
                               report_path: pathlib.Path) -> dict[str, Any]:
    legacy_source = metadata["legacy_source"]
    current_source = metadata["current_source"]
    require(pathlib.Path(legacy_source["path"]).resolve() !=
            pathlib.Path(current_source["path"]).resolve(),
            "legacy and current sources must be distinct checkouts")
    legacy_proof = validate_fixed_source(
        legacy_source, LEGACY_ROUND_COMMIT, LEGACY_ROUND_TREE, "legacy"
    )
    current_proof = validate_fixed_source(
        current_source, CURRENT_FORMAL_COMMIT, CURRENT_FORMAL_TREE, "current"
    )
    current_repo = pathlib.Path(current_source["path"])
    legacy_repo = pathlib.Path(legacy_source["path"])

    legacy_cluster = git_text(
        legacy_repo, "ls-tree", "-r", "--name-only", LEGACY_ROUND_COMMIT,
        "fs/cluster", label="legacy fs/cluster tree"
    )
    require(not legacy_cluster, "legacy fixed tree contains fs/cluster")
    ancestor = git_read(current_repo, "merge-base", "--is-ancestor",
                        LEGACY_ROUND_COMMIT, CURRENT_FORMAL_COMMIT)
    require(ancestor.returncode == 0,
            "fixed legacy commit is not an ancestor of the fixed current commit")
    descendants = git_text(
        current_repo, "rev-list", "--reverse", "--ancestry-path",
        f"{LEGACY_ROUND_COMMIT}..{CURRENT_FORMAL_COMMIT}",
        label="legacy-to-current ancestry path",
    ).splitlines()
    require(bool(descendants), "fixed current has no descendant of fixed legacy")
    observed_first_child = descendants[0]
    observed_first_parent = git_text(
        current_repo, "rev-parse", f"{observed_first_child}^",
        label="first structural child parent",
    )
    require(observed_first_parent == LEGACY_ROUND_COMMIT,
            "first fixed descendant is not the direct child of legacy")
    first_child_changes = git_text(
        current_repo, "diff-tree", "--no-commit-id", "--name-only", "-r",
        observed_first_child, label="first structural child diff",
    ).splitlines()
    observed_first_introduces_cluster = any(
        path == "fs/cluster" or path.startswith("fs/cluster/")
        for path in first_child_changes
    )
    require(observed_first_introduces_cluster,
            "first fixed descendant does not introduce fs/cluster")

    current_harness = source_blob(current_source, CURRENT_HARNESS_PATH,
                                  "current harness source")
    current_client_source = source_blob(current_source, CURRENT_CLIENT_SOURCE_PATH,
                                        "current client source")
    legacy_harness = source_blob(current_source, LEGACY_HARNESS_PATH,
                                 "legacy helper harness source")
    coordinator_source = source_blob(current_source, COORDINATOR_SOURCE_PATH,
                                     "coordination source")

    provenance = expect_object(report.get("provenance"), "provenance")
    require(provenance.get("current_benchmark_sha256") == current_harness["sha256"],
            "provenance.current_benchmark_sha256 does not match its Git blob")
    require(provenance.get("current_client_sha256") == current_client_source["sha256"],
            "provenance.current_client_sha256 does not match its Git blob")
    require(provenance.get("harness_go_sha256") == legacy_harness["sha256"],
            "provenance.harness_go_sha256 does not match its Git blob")
    harness_path = provenance.get("harness_go_path")
    require(isinstance(harness_path, str) and harness_path,
            "provenance.harness_go_path is missing")
    require(pathlib.Path(harness_path).resolve() ==
            (current_repo / LEGACY_HARNESS_PATH).resolve(),
            "provenance.harness_go_path is not the fixed current source harness")
    require(provenance.get("first_child_parent") == observed_first_parent,
            "reported first distributed child parent does not match Git objects")
    require(provenance.get("first_structural_child") == observed_first_child,
            "reported first distributed child does not match Git objects")
    require(provenance.get("first_child_introduces_fs_cluster") is
            observed_first_introduces_cluster,
            "reported first-child fs/cluster fact does not match Git objects")

    coordinator_degraded_fields: set[str] = set()
    coordinator_sha = provenance.get("coordinator_sha256")
    if coordinator_sha is None:
        coordinator_sha_status = "unproven"
        coordinator_sha_detail = (
            "producer report does not publish provenance.coordinator_sha256; "
            "the verifier does not invent it"
        )
        coordinator_degraded_fields.add(
            "producer did not publish a coordinator SHA-256"
        )
    else:
        require(coordinator_sha == coordinator_source["sha256"],
                "provenance.coordinator_sha256 does not match its Git blob")
        coordinator_sha_status = "verified_from_git_blob"
        coordinator_sha_detail = "coordinator source bytes were hashed from Git"
    coordinator_argv = provenance.get("coordinator_argv")
    coordinator_argv_bound_fields: set[str] = set()
    if coordinator_argv is None:
        coordinator_argv_status = "unproven"
        coordinator_argv_detail = (
            "producer report does not publish provenance.coordinator_argv; "
            "the verifier does not reconstruct the invoking command"
        )
        coordinator_degraded_fields.add(
            "producer did not publish coordinator argv"
        )
    else:
        coordinator_argv_bound_fields = bind_coordinator_argv(
            provenance, report, metadata, report_path
        )
        coordinator_argv_status = "bound_to_final_report"
        coordinator_argv_detail = (
            "published argv agrees with the final report's source, work root, "
            "output, execution matrix and fixed environment; it is not an "
            "independent kernel process audit"
        )

    return {
        "sources": {"legacy": legacy_proof, "current": current_proof},
        "blobs": {
            "current_harness": current_harness,
            "current_client_source": current_client_source,
            "legacy_harness": legacy_harness,
            "coordinator": coordinator_source,
        },
        "current_harness_sha256": current_harness["sha256"],
        "current_client_source_sha256": current_client_source["sha256"],
        "legacy_harness_sha256": legacy_harness["sha256"],
        "legacy_ancestor_of_current": True,
        "legacy_tree_contains_fs_cluster": False,
        "first_structural_child": {
            "commit": observed_first_child,
            "parent": observed_first_parent,
            "introduces_fs_cluster": observed_first_introduces_cluster,
        },
        "coordinator": {
            "sha256": {
                "status": coordinator_sha_status,
                "detail": coordinator_sha_detail,
                "reported": coordinator_sha,
                "git_blob_sha256": coordinator_source["sha256"],
            },
            "argv": {
                "status": coordinator_argv_status,
                "detail": coordinator_argv_detail,
                "reported": coordinator_argv,
                "bound_fields": sorted(coordinator_argv_bound_fields),
            },
        },
        "degraded_fields": sorted(coordinator_degraded_fields),
    }

def validate_public_round_row(row: Any, variant: str, round_number: int, scale: int,
                              source: dict[str, Any]) -> dict[str, Any]:
    row = expect_object(row, f"{variant} round={round_number} scale={scale}")
    require(row.get("variant") == variant, "public round variant mismatch")
    require(row.get("round") == round_number, "public round number mismatch")
    require(row.get("scale") == scale, "public round scale mismatch")
    require(row.get("success") is True, "public round is not successful")
    require(row.get("binary_source_commit") == source.get("commit"),
            "public round source commit mismatch")
    require(row.get("binary_source_tree") == source.get("tree"),
            "public round source tree mismatch")
    expect_sha(row.get("binary_sha256"), "public round binary_sha256")
    expect_sha(row.get("harness_source_sha256"), "public round harness_source_sha256")
    regular_file(row.get("report_path"), f"{variant} raw report")
    expect_sha(row.get("report_sha256"), "public round report_sha256")
    if variant == "legacy":
        require(row.get("client_binary_sha256") is None,
                "legacy public round unexpectedly has a client binary")
        require(row.get("client_binary_path") is None and
                row.get("client_binary_retained_sha256") is None,
                "legacy public round unexpectedly has a retained client")
        expect_number(row.get("process_cpu_seconds"), "legacy process_cpu_seconds")
        expect_number(row.get("process_max_rss_bytes"), "legacy process_max_rss_bytes")
        expect_object(row.get("process_gc"), "legacy process_gc")
        samples = expect_object(row.get("sample_verification"),
                                "legacy sample_verification")
        count = sample_count(scale)
        require(samples.get("stage_count") == 3, "legacy sample stage_count is not 3")
        require(samples.get("operations") == 3 * count,
                "legacy sample operations mismatch")
        require(samples.get("successes") == 3 * count,
                "legacy sample successes mismatch")
        require(samples.get("verified_operations") == 3 * count,
                "legacy verified_operations mismatch")
        verification = expect_list(samples.get("verification"),
                                   "legacy sample verification", 3)
        require(verification == [f"{count} sampled payloads"] * 3,
                "legacy sample verification text mismatch")
    else:
        expect_sha(row.get("client_binary_sha256"), "current client_binary_sha256")
        retained_path = row.get("client_binary_path")
        if retained_path is not None:
            require(isinstance(retained_path, str) and retained_path,
                    "current retained client path is not a non-empty string")
            require(row.get("client_binary_retained_sha256") ==
                    row.get("client_binary_sha256"),
                    "current retained client SHA does not match the bound client SHA")
        regular_file(row.get("manifest_path"), "current raw artifact manifest")
        regular_file(row.get("summary_path"), "current raw summary")
        expect_sha(row.get("manifest_sha256"), "current manifest_sha256")
        expect_sha(row.get("summary_sha256"), "current summary_sha256")
        require(row.get("sample_verification") is None,
                "current public round unexpectedly has legacy samples")
    stages = expect_list(row.get("stages"), "public round stages", len(ACTIONS))
    actions = [expect_object(stage, "public round stage").get("action") for stage in stages]
    require(set(actions) == set(ACTIONS) and len(set(actions)) == len(ACTIONS),
            f"public round action coverage mismatch: {actions}")
    for stage in stages:
        require(stage.get("scale") == scale, "public round contains a foreign-scale stage")
        expect_number(stage.get("ops_per_second"), "public round ops_per_second")
        expect_number(stage.get("MiB_per_second"), "public round MiB_per_second")
        for percentile in ("p50_us", "p95_us", "p99_us"):
            expect_number(stage.get(percentile), f"public round {percentile}")
        require(stage.get("operations") == scale, "public round operations mismatch")
        require(stage.get("successes") == scale, "public round successes mismatch")
        require(stage.get("bytes") == expected_bytes(stage["action"], scale),
                "public round byte count mismatch")
    return row


def validate_legacy_raw(row: dict[str, Any], round_number: int, scale: int,
                        expected_harness: str, legacy_source: dict[str, Any],
                        legacy_binary: dict[str, Any],
                        artifacts: dict[tuple[str, str], dict[str, Any]]) -> dict[str, Any]:
    raw_path = regular_file(row.get("report_path"), "legacy raw report")
    raw, _, digest = load_json(raw_path, "legacy raw report")
    require(digest == row.get("report_sha256"), "legacy raw report SHA mismatch")
    record_artifact(artifacts, raw_path, "legacy_raw_report", sha256=digest)
    require(raw.get("success") is True, "legacy raw report is not successful")
    require(raw.get("errors") == [], "legacy raw report contains errors")
    require(raw.get("variant", "").startswith(
                f"legacy-{LEGACY_ROUND_COMMIT[:12]}"),
            "legacy raw variant mismatch")
    require(raw.get("source_commit") == LEGACY_ROUND_COMMIT,
            "legacy raw source commit mismatch")
    require(raw.get("build_source_commit") == LEGACY_ROUND_COMMIT,
            "legacy raw build source commit mismatch")
    require(raw.get("build_source_tree") == LEGACY_ROUND_TREE,
            "legacy raw build source tree mismatch")
    require(raw.get("harness_sha256") == expected_harness,
            "legacy raw harness SHA mismatch")
    require(raw.get("build_harness_sha256") == expected_harness,
            "legacy raw build harness SHA mismatch")
    require(raw.get("verify_every") == 64, "legacy raw verify_every mismatch")
    require(raw.get("files") == scale, "legacy raw file count mismatch")
    require(raw.get("payload_bytes") == 4096, "legacy raw payload mismatch")
    require(raw.get("append_bytes") == 1024, "legacy raw append size mismatch")
    require(raw.get("chunk_size") == 1 << 20, "legacy raw chunk size mismatch")
    require(raw.get("directory_page_size") == 256,
            "legacy raw directory page size mismatch")
    require(raw.get("workers") == 1, "legacy raw worker count mismatch")
    require(raw.get("sync_backend") is True, "legacy raw backend sync is disabled")
    require(raw.get("codec") == "raw", "legacy raw codec mismatch")
    require(raw.get("metadata_engine") == "bbolt", "legacy raw metadata engine mismatch")

    command = expect_list(raw.get("command_line"), "legacy command_line")
    require(f"-files\x00{scale}" in "\x00".join(str(item) for item in command),
            "legacy command line does not bind the configured scale")
    root = raw.get("root")
    require(isinstance(root, str) and root.endswith(f"legacy-n{scale}/volume"),
            "legacy raw root shape mismatch")
    require(not pathlib.Path(root).exists() or pathlib.Path(root).is_dir(),
            "legacy raw root has an invalid type")

    stages = expect_list(raw.get("stages"), "legacy raw stages", 16)
    stages = [expect_object(stage, "legacy raw stage") for stage in stages]
    measured = [stage for stage in stages if not stage.get("setup_only")]
    measured_keys = [stage.get("key") for stage in measured]
    require(len(set(measured_keys)) == len(measured_keys),
            "legacy raw measured stage keys are not unique")
    actions = [stage.get("action") for stage in measured]
    require(set(actions) == set(LEGACY_ACTIONS) and len(actions) == len(LEGACY_ACTIONS),
            f"legacy raw measured action coverage mismatch: {actions}")
    summarized_stages: dict[str, dict[str, Any]] = {}
    for stage in measured:
        action = stage["action"]
        require(stage.get("scale") == scale, "legacy raw stage scale mismatch")
        require(stage.get("concurrency") == 1, "legacy raw concurrency is not 1")
        require(stage.get("operations") == scale, "legacy raw operations mismatch")
        require(stage.get("successes") == scale, "legacy raw successes mismatch")
        require(stage.get("failures") == 0, "legacy raw failures are nonzero")
        require(stage.get("errors") == [], "legacy raw stage contains errors")
        require(stage.get("bytes") == expected_bytes(action, scale),
                f"legacy raw {action} bytes mismatch")
        raw_metric_block(stage, f"legacy raw {action}")
        if action == "list":
            require(stage.get("list_entries") == scale,
                    "legacy raw list entry count mismatch")
            pages = expect_int(stage.get("list_pages"),
                               "legacy raw list_pages", minimum=1)
            require(pages >= 1, "legacy raw list page count is invalid")
        if action == "random_read":
            require(stage.get("verified_operations") == scale,
                    "legacy raw random-read comparison count mismatch")
            require(stage.get("verification") ==
                    f"{scale}/{scale} full-payload byte comparisons",
                    "legacy raw random-read verification text mismatch")
        summarized_stages[str(action)] = round_stage_from_raw(
            stage, f"legacy raw {action}"
        )
    sample_stages = [stage for stage in stages if stage.get("action") == "verify_samples"]
    require(len(sample_stages) == 3, "legacy raw must contain three sample verifiers")
    count = sample_count(scale)
    for stage in sample_stages:
        require(stage.get("key") == f"verifysamples-setup-n{scale}",
                "legacy raw sample verifier key mismatch")
        require(stage.get("setup_only") is True, "sample verifier must be setup-only")
        require(stage.get("operations") == count,
                "legacy sample verifier operations mismatch")
        require(stage.get("successes") == count,
                "legacy sample verifier successes mismatch")
        require(stage.get("verified_operations") == count,
                "legacy sample verifier verified_operations mismatch")
        require(stage.get("failures") == 0, "legacy sample verifier failed")
        require(stage.get("errors") == [], "legacy sample verifier contains errors")
        require(stage.get("verification") == f"{count} sampled payloads",
                "legacy sample verifier text mismatch")
    empty = [stage for stage in stages if stage.get("action") == "verify_empty"]
    require(len(empty) == 1 and empty[0].get("successes") == 1,
            "legacy raw empty-directory verifier is missing")
    disk = expect_object(raw.get("disk_usage"), "legacy raw disk_usage")
    for key in ("allocated_bytes", "apparent_bytes", "directories", "regular_files"):
        expect_number(disk.get(key), f"legacy raw disk_usage.{key}")
    require(row.get("binary_sha256") == legacy_binary.get("sha256"),
            "legacy public binary SHA does not match helper")
    require(isinstance(raw.get("build_provenance"), str) and
            raw.get("build_provenance"),
            "legacy raw build provenance text is missing")
    require(raw.get("build_variant", "").startswith(
                f"legacy-{LEGACY_ROUND_COMMIT[:12]}"),
            "legacy raw build variant mismatch")
    require(round_number in ROUNDS and scale in SCALES, "legacy raw matrix coordinates")
    return {
        "variant": "legacy",
        "round": round_number,
        "scale": scale,
        "stages": summarized_stages,
        "sample_verification": legacy_sample_verification_from_raw(raw),
        "disk_usage": legacy_disk_usage_from_raw(raw),
        "interval": raw_report_interval(raw, f"legacy r{round_number} n{scale}"),
    }


def validate_current_raw(row: dict[str, Any], round_number: int, scale: int,
                         expected_harness: str, expected_client_source: str,
                         current_source: dict[str, Any],
                         current_product_sha: str, current_client_sha: str,
                         runtime_probe: bool, runtime_state: dict[str, Any],
                         artifacts: dict[tuple[str, str], dict[str, Any]],
                         slot: pathlib.Path, *, keep_current_work: bool) -> dict[str, Any]:
    report_path = regular_file(row.get("report_path"), "current raw report")
    summary_path = regular_file(row.get("summary_path"), "current raw summary")
    manifest_path = regular_file(row.get("manifest_path"), "current raw manifest")
    require(report_path.resolve() == (slot / "report.json").resolve(),
            f"current raw report is not the producer's fixed slot path: {report_path}")
    require(summary_path.resolve() == (slot / "summary.json").resolve(),
            f"current raw summary is not the producer's fixed slot path: {summary_path}")
    require(manifest_path.resolve() ==
            (slot / "summary.json.artifacts.json").resolve(),
            f"current raw manifest is not the producer's fixed slot path: {manifest_path}")
    for label, path in (("report", report_path), ("summary", summary_path),
                        ("manifest", manifest_path)):
        require_within(path, slot, f"current raw {label}")
        require(path.parent.resolve() == slot.resolve(),
                f"current raw {label} is not directly in its current-n slot: {path}")
    require(len({report_path.resolve(), summary_path.resolve(),
                 manifest_path.resolve()}) == 3,
            "current raw report, summary and manifest paths are not distinct")
    raw, _, report_digest = load_json(report_path, "current raw report")
    summary, summary_bytes, summary_digest = load_json(summary_path,
                                                       "current raw summary")
    manifest, _, manifest_digest = load_json(manifest_path, "current raw manifest")
    require(report_digest == row.get("report_sha256"), "current raw report SHA mismatch")
    require(summary_digest == row.get("summary_sha256"), "current raw summary SHA mismatch")
    require(manifest_digest == row.get("manifest_sha256"), "current raw manifest SHA mismatch")
    record_artifact(artifacts, report_path, "current_raw_report", sha256=report_digest)
    record_artifact(artifacts, summary_path, "current_raw_summary", sha256=summary_digest)
    record_artifact(artifacts, manifest_path, "current_raw_manifest", sha256=manifest_digest)

    artifact = expect_object(raw.get("artifact_contract"), "current artifact_contract")
    require(pathlib.Path(artifact.get("report", "")).resolve() == report_path.resolve(),
            "current artifact report path mismatch")
    require(pathlib.Path(artifact.get("summary", "")).resolve() == summary_path.resolve(),
            "current artifact summary path mismatch")
    require(pathlib.Path(artifact.get("size_sha256_manifest", "")).resolve() ==
            manifest_path.resolve(), "current artifact manifest path mismatch")
    if artifact.get("manifest") is not None:
        require(pathlib.Path(artifact["manifest"]).resolve() == manifest_path.resolve(),
                "current artifact manifest alias mismatch")
    require(artifact.get("paths_distinct") is True,
            "current artifact contract does not assert distinct paths")
    require(artifact.get("overwrite_requires_explicit_flag") is True,
            "current artifact contract does not forbid replacement")
    require(raw.get("success") is True and raw.get("error") in (None, ""),
            "current raw report is not successful")
    require(raw.get("profile") == "oldcmp", "current raw profile mismatch")
    require(summary.get("success") is True and summary.get("profile") == "oldcmp",
            "current raw summary is not a successful oldcmp report")
    object_limit = expect_object(raw.get("object_limit"), "current object_limit")
    require(object_limit.get("maximum_per_domain") == 1_000_000,
            "current object limit is not 1,000,000")
    require(expect_int(object_limit.get("max_measured_operations_per_stage"),
                       "current max_measured_operations_per_stage", minimum=1)
            <= 1_000_000,
            "current per-stage measured operation limit was exceeded")
    require(expect_int(object_limit.get("max_requested_operations_per_stage"),
                       "current max_requested_operations_per_stage", minimum=1)
            <= 1_000_000,
            "current per-stage requested operation limit was exceeded")
    require(raw.get("writer_processes_started", 0) >= 0,
            "current raw writer process count is invalid")

    artifact_summary = summary.get("report_artifact") or {}
    require(pathlib.Path(artifact_summary.get("path", "")).resolve() == report_path.resolve(),
            "current summary report path mismatch")
    require(artifact_summary.get("bytes") == report_path.stat().st_size,
            "current summary report byte count mismatch")
    require(artifact_summary.get("sha256") == report_digest,
            "current summary report SHA mismatch")
    require(pathlib.Path(summary.get("artifact_manifest_path", "")).resolve() ==
            manifest_path.resolve(), "current summary manifest path mismatch")
    if summary.get("summary_artifact") is not None:
        embedded = summary.get("summary_artifact") or {}
        require(embedded.get("bytes") == len(summary_bytes),
                "current summary self byte count mismatch")
        require(embedded.get("sha256") == summary_digest,
                "current summary self SHA mismatch")

    require(manifest.get("version") == 1, "current artifact manifest version mismatch")
    references = {
        "report": (report_path, report_path.stat().st_size, report_digest),
        "summary": (summary_path, len(summary_bytes), summary_digest),
    }
    for label, (path, size, digest_value) in references.items():
        reference = expect_object(manifest.get(label), f"manifest.{label}")
        require(pathlib.Path(reference.get("path", "")).resolve() == path.resolve(),
                f"manifest {label} path mismatch")
        require(reference.get("bytes") == size, f"manifest {label} byte count mismatch")
        require(reference.get("sha256") == digest_value,
                f"manifest {label} SHA mismatch")

    environment = expect_object(raw.get("environment"), "current raw environment")
    require(environment.get("git_commit") == CURRENT_FORMAL_COMMIT,
            "current raw source commit mismatch")
    require(environment.get("git_status_clean") is True,
            "current raw source was not clean")
    require(environment.get("source_root") == current_source.get("path"),
            "current raw source_root does not match the fixed current source")
    require(pathlib.Path(environment.get("source_root", "")).resolve() ==
            pathlib.Path(current_source.get("path", "")).resolve(),
            "current raw source_root is not the fixed source checkout")
    require(environment.get("binary_built_by_runner") is True,
            "current raw product was not built by the runner")
    require(environment.get("client_source_sha256") == expected_client_source,
            "current raw client source SHA does not match the fixed Git blob")
    require(environment.get("binary_sha256") == current_product_sha,
            "current raw product ELF SHA mismatch")
    require(environment.get("client_sha256") == current_client_sha,
            "current raw client ELF SHA mismatch")
    require(row.get("client_binary_sha256") == current_client_sha,
            "current public client SHA does not match the raw report")
    require(row.get("binary_sha256") == current_product_sha,
            "current public product SHA does not match the raw report")
    require(environment.get("harness_sha256") == expected_harness,
            "current raw harness SHA mismatch")
    require(environment.get("tracked_harness_sha256") == expected_harness,
            "current raw tracked harness SHA mismatch")
    require(environment.get("harness_tracked") is True,
            "current raw harness is not tracked")
    require(environment.get("codec") == "raw", "current raw codec mismatch")
    require(environment.get("pprof", {}).get("enabled") is False,
            "formal current run unexpectedly enabled pprof")
    product_path = regular_file(environment.get("binary"), "current product ELF")
    require(product_path.resolve() == (slot / "bin" / "compactfs").resolve(),
            "current product ELF is not the runner-built artifact in its round slot")
    require(sha256_file(product_path) == current_product_sha,
            "current product ELF bytes do not match the final report")
    record_artifact(artifacts, product_path, "current_product_elf",
                    sha256=current_product_sha)

    work_value = raw.get("work_directory")
    require(isinstance(work_value, str) and work_value,
            "current raw work directory is missing")
    work = pathlib.Path(work_value)
    require(work.is_absolute() and not work.is_symlink(),
            "current raw work directory must be an absolute non-symlink path")
    slot_work_root = slot / "work"
    require(slot_work_root.exists() and slot_work_root.is_dir() and
            not slot_work_root.is_symlink(),
            f"current raw slot work root must be a real directory: {slot_work_root}")
    expected_work_root = slot_work_root.resolve()
    require(work.parent == slot_work_root and
            work.parent.resolve() == expected_work_root,
            f"current raw work directory is not directly below {slot_work_root}: {work}")
    require(work.name.startswith("cpfs-multiwriter-benchmark-"),
            f"current raw work directory has an unexpected name: {work.name}")
    require(pathlib.Path(environment.get("work_root", "")).resolve() ==
            expected_work_root,
            "current raw environment.work_root is not this slot's work directory")
    work_exists = work.exists()
    if work_exists:
        require(work.is_dir(), f"current raw work directory is not a directory: {work}")
    if keep_current_work:
        require(work_exists,
                f"current raw work directory is absent despite --keep-current-work: {work}")
    else:
        require(not work_exists,
                f"current raw work directory was not removed: {work}")
    raw_work = row.get("raw_work_directory")
    raw_work_published = raw_work is not None
    if raw_work_published:
        require(isinstance(raw_work, str) and raw_work,
                "current public round raw_work_directory is not a path")
        raw_work_path = pathlib.Path(raw_work)
        require(raw_work_path.resolve() == work.resolve(),
                "current public round raw_work_directory is not the recorded work directory")
    else:
        # summarize_round() in the fixed coordinator drops the entry-level
        # raw_work_directory.  The raw producer still publishes the same
        # runner-created directory as work_directory; use that schema fact and
        # report the publication gap instead of requiring the final report to
        # be changed.
        raw_work_path = work
    require((keep_current_work and raw_work_path.is_dir()) or
            (not keep_current_work and not raw_work_path.exists()),
            "raw work directory does not obey the work retention contract")

    client_path = pathlib.Path(environment.get("client", ""))
    require(isinstance(environment.get("client"), str) and
            client_path.is_absolute(),
            "current client ELF path is missing or not absolute")
    require(client_path.resolve() ==
            (work / "compactfs-multiwriter-client").resolve(),
            "current client ELF is not the runner-built artifact in this work directory")
    work_client_retained = client_path.is_file() and not client_path.is_symlink()
    if keep_current_work:
        require(work_client_retained,
                "--keep-current-work requires the retained current client ELF "
                "to be a regular non-symlink file")
    else:
        require(not client_path.exists(),
                "current client ELF remains even though its work directory was removed")
    retained_value = row.get("client_binary_path")
    if retained_value is not None:
        retained_path = regular_file(retained_value, "retained current client ELF")
        expected_retained = (slot / "bin" / "compactfs-multiwriter-client").resolve()
        require(retained_path.resolve() == expected_retained,
                "retained current client ELF is not the expected round-slot artifact")
        require(sha256_file(retained_path) == current_client_sha,
                "retained current client ELF bytes do not match the final report")
        client_state = "rehashed"
        client_retained = True
        record_artifact(artifacts, retained_path, "current_client_elf",
                        sha256=current_client_sha)
    elif work_client_retained:
        client_state = "rehashed"
        client_retained = True
        require(sha256_file(client_path) == current_client_sha,
                "current client ELF bytes do not match the final report")
        record_artifact(artifacts, client_path, "current_client_elf",
                        sha256=current_client_sha)
    else:
        client_state = "not_rehashable"
        client_retained = False
        record_artifact(artifacts, client_path, "current_client_elf",
                        status="not_rehashable", sha256=current_client_sha)
    runtime_state.setdefault("client_binary_states", set()).add(client_state)
    runtime_state.setdefault("client_binary_retained", set()).add(client_retained)
    has_keep_flag = "keep_current_work" in raw
    if has_keep_flag:
        require(isinstance(raw.get("keep_current_work"), bool),
                "current raw keep_current_work is not a boolean")
        require(raw.get("keep_current_work") is keep_current_work,
                "current raw keep_current_work contradicts verifier expectation")
    work_contract = {
        "path": str(work),
        "expected_state": "retained" if keep_current_work else "removed",
        "observed_state": "retained" if work_exists else "removed",
        "verifier_keep_current_work": bool(keep_current_work),
        "report_publishes_keep_flag": has_keep_flag,
        "producer_flag_published": has_keep_flag,
        "report_publishes_raw_work_field": raw_work_published,
        "work_source": (
            "rounds.current.raw_work_directory"
            if raw_work_published else
            "raw current report work_directory; fixed coordinator summarize_round "
            "does not publish the entry-level raw_work_directory"
        ),
        "qualification": (
            "verified from the report's keep_current_work field"
            if has_keep_flag else
            "accepted by explicit verifier --keep-current-work; the producer "
            "schema does not publish its keep flag in this report"
            if keep_current_work else
            "default producer removed the work directory; this report has no "
            "producer keep flag"
        ),
    }
    runtime_state.setdefault("work_contracts", []).append(work_contract)


    plan = expect_object(raw.get("plan"), "current raw plan")
    require(plan.get("name") == "oldcmp-c1", "current raw plan name mismatch")
    matrix = expect_object(plan.get("matrix"), "current raw plan matrix")
    require(matrix.get("scale") == scale, "current raw plan scale mismatch")
    require(matrix.get("concurrency") == [1], "current raw plan concurrency mismatch")
    require(matrix.get("payload_bytes") == 4096, "current raw plan payload mismatch")
    require(matrix.get("append_bytes") == 1024, "current raw plan append mismatch")
    require(matrix.get("operations") == list(CURRENT_PLAN_ACTIONS),
            "current raw plan action order does not match the producer sequence")

    ordered_stages, measured_by_action = validate_current_stage_sequence(raw, scale)
    for stage in ordered_stages:
        label = f"current raw stage {stage.get('key')}"
        resources = expect_object(stage.get("resources"), f"{label}.resources")
        for key in ("cpu_seconds", "read_bytes", "rss_peak_sum_bytes", "write_bytes",
                    "rchar", "wchar", "sampled_processes", "sample_interval_ms"):
            expect_number(resources.get(key), f"{label}.resources.{key}")
        network = expect_object(resources.get("network_interface"),
                                f"{label}.network_interface")
        require(network.get("status") == "observed",
                f"{label} network observation is missing")
        require(network.get("interface") == "lo",
                f"{label} network interface is not loopback")
        for key in ("rx_bytes", "tx_bytes", "rx_packets", "tx_packets",
                    "rx_MiB_per_second", "tx_MiB_per_second", "elapsed_seconds"):
            expect_number(network.get(key), f"{label}.network.{key}")
        writer_go = expect_object(stage.get("writer_go"), f"{label}.writer_go")
        for key in ("cpu_seconds", "gc_pause_ns", "num_gc",
                    "max_rss_bytes_sum", "heap_alloc_bytes_sum", "heap_sys_bytes_sum"):
            expect_number(writer_go.get(key), f"{label}.writer_go.{key}")

    summarized_stages: dict[str, dict[str, Any]] = {}
    for action in CURRENT_STAGE_ACTIONS:
        normalized = normalize_current_action(action)
        stage = measured_by_action[normalized]
        require(stage.get("scale") == scale, "current raw stage scale mismatch")
        require(stage.get("operations") == scale, "current raw operations mismatch")
        require(stage.get("successes") == scale, "current raw successes mismatch")
        require(stage.get("failures") == 0, "current raw failures are nonzero")
        require(stage.get("errors") == [], "current raw stage contains errors")
        require(stage.get("bytes") == expected_bytes(normalized, scale),
                f"current raw {normalized} bytes mismatch")
        raw_metric_block(stage, f"current raw {normalized}")
        require(stage.get("verified_operations") ==
                expected_current_verified(normalized, scale),
                f"current raw {normalized} verified_operations mismatch")
        if normalized == "list":
            require(stage.get("entries") == scale,
                    "current raw list entry count mismatch")
            expect_int(stage.get("pages"), f"current raw {normalized}.pages", minimum=1)
        if normalized in ACTIONS:
            summarized_stages[normalized] = round_stage_from_raw(
                stage, f"current raw {normalized}"
            )

    cleanup = expect_object(raw.get("cleanup"), "current raw cleanup")
    require(cleanup.get("still_running_owned") == [],
            "current raw run left owned processes")
    # The producer omits cleanup_errors on success and stores a list only on failure.
    require(raw.get("cleanup_errors") in (None, []),
            "current raw run reported cleanup errors")
    for key in ("owned_processes", "startup_processes", "writer_processes"):
        expect_int(cleanup.get(key), f"current cleanup.{key}", minimum=1)
    require(cleanup.get("owned_processes") ==
            cleanup.get("startup_processes") + cleanup.get("writer_processes"),
            "current cleanup process accounting does not add up")
    require(raw.get("writer_processes_started") == cleanup.get("writer_processes"),
            "current writer process accounting does not add up")
    ports, all_ports = current_ports(raw)
    validate_current_topology(raw.get("configuration"), ports)
    runtime_state.setdefault("ports", set()).update(all_ports)

    servers = expect_list(raw.get("server_processes"), "current server_processes", 8)
    names = set()
    for server in servers:
        server = expect_object(server, "current server process")
        name = server.get("name")
        require(isinstance(name, str) and name and name not in names,
                "current server process name is missing or duplicate")
        names.add(name)
        for key in ("pid", "pgid", "starttime"):
            expect_int(server.get(key), f"current server {name}.{key}", minimum=1)
        runtime_state.setdefault("processes", []).append(
            (int(server["pid"]), int(server["starttime"]), name)
        )
    require(names == {"gateway", "auth", "meta-1", "meta-2", "meta-3",
                      "data-1", "data-2", "data-3"},
            f"current server process set mismatch: {sorted(names)}")

    rf3 = expect_object(raw.get("rf3_verification"), "current raw rf3_verification")
    require(rf3.get("status") == "not_run",
            "oldcmp RF3 seed checkpoint expectation changed; verify verifier semantics")
    require(rf3.get("dataset_coverage_complete") is False,
            "oldcmp must not claim complete RF3 dataset coverage")
    require(round_number in ROUNDS and scale in SCALES, "current raw matrix coordinates")
    return {
        "variant": "current",
        "round": round_number,
        "scale": scale,
        "stages": summarized_stages,
        "sample_verification": None,
        "disk_usage": current_disk_usage_from_raw(raw, scale),
        "interval": raw_report_interval(raw, f"current r{round_number} n{scale}"),
        "work_contract": work_contract,
    }


def require_number_close(observed: Any, expected: Any, label: str) -> None:
    if expected is None:
        require(observed is None, f"{label} must be null")
        return
    value = expect_number(observed, label)
    require(math.isclose(value, float(expected), rel_tol=1e-12, abs_tol=1e-9),
            f"{label} does not match raw-derived value {expected!r}")


def validate_public_round_chain(row: dict[str, Any],
                                raw_round: dict[str, Any]) -> set[str]:
    """Compare every numeric round-stage fact against the independently parsed raw report."""
    degraded: set[str] = set()
    label = (f"{row['variant']} round={row['round']} "
             f"scale={row['scale']}")
    expected_stages = raw_round["stages"]
    observed_stages = {
        str(stage.get("action")): stage
        for stage in expect_list(row.get("stages"), f"{label}.stages")
    }
    require(set(observed_stages) == set(expected_stages),
            f"{label} stage actions do not match raw")
    for action in ACTIONS:
        observed = expect_object(observed_stages.get(action),
                                 f"{label} stage {action}")
        expected = expected_stages[action]
        for field in ("operations", "successes", "bytes", "entries",
                      "verified_operations", "pages"):
            require(field in observed, f"{label} {action}.{field} is missing")
            require(observed[field] == expected[field],
                    f"{label} {action}.{field} does not match raw")
        for field in ("failures", "errors"):
            if field in observed:
                require(observed[field] == expected[field],
                        f"{label} {action}.{field} does not match raw")
            else:
                degraded.add(
                    f"rounds.*.stages[].{field} is not published by the producer; "
                    "raw measured stages were independently required to have "
                    "zero failures and no errors"
                )
        for field in METRIC_FIELDS:
            require_number_close(observed.get(field), expected[field],
                                 f"{label} {action}.{field}")
        for field in ("verification", "confirmation_boundary", "percentile_method"):
            require(field in observed,
                    f"{label} {action}.{field} is missing")
            require(observed[field] == expected[field],
                    f"{label} {action}.{field} does not match raw")
        for field in ("resources", "writer_go"):
            require(field in observed,
                    f"{label} {action}.{field} is missing")
            require(observed[field] == expected[field],
                    f"{label} {action}.{field} does not match raw")
    require(row.get("sample_verification") == raw_round["sample_verification"],
            f"{label} sample verification does not match raw")
    require(row.get("disk_usage") == raw_round["disk_usage"],
            f"{label} disk_usage does not match raw")
    degraded.add(
        "rounds.*.disk_usage_scope and current disk_usage.scope are producer "
        "scope annotations, not raw numeric observations"
    )
    return degraded


def metric_median(rows: list[dict[str, Any]]) -> dict[str, float]:
    require(len(rows) == len(ROUNDS),
            f"raw aggregate input must contain exactly {len(ROUNDS)} rounds")
    return {
        field: median([float(row[field]) for row in rows])
        for field in METRIC_FIELDS
    }


def raw_numeric_median(rows: list[dict[str, Any]], section: str,
                       field: str) -> float | None:
    values: list[float] = []
    for row in rows:
        container = row.get(section)
        if not isinstance(container, dict):
            continue
        value = container.get(field)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            values.append(float(value))
    return median(values) if values else None


def aggregate_from_raw(raw_rounds: dict[tuple[str, int, int], dict[str, Any]]
                       ) -> dict[tuple[str, int], dict[str, Any]]:
    """Rebuild the producer's aggregate rows entirely from the 18 raw reports."""
    result: dict[tuple[str, int], dict[str, Any]] = {}
    for action in ACTIONS:
        for scale in SCALES:
            legacy_rows = [
                raw_rounds[("legacy", round_number, scale)]["stages"][action]
                for round_number in ROUNDS
            ]
            current_rows = [
                raw_rounds[("current", round_number, scale)]["stages"][action]
                for round_number in ROUNDS
            ]
            legacy_median = metric_median(legacy_rows)
            current_median = metric_median(current_rows)
            legacy = {
                "median": legacy_median,
                "round_values": [
                    {field: row[field] for field in METRIC_FIELDS}
                    for row in legacy_rows
                ],
                "operations": [row["operations"] for row in legacy_rows],
                "successes": [row["successes"] for row in legacy_rows],
                "verified_operations": [
                    row["verified_operations"] for row in legacy_rows
                ],
                "bytes": [row["bytes"] for row in legacy_rows],
                "entries": [row["entries"] for row in legacy_rows],
                "pages": [row["pages"] for row in legacy_rows],
                "confirmation_boundary": legacy_rows[0].get(
                    "confirmation_boundary"
                ),
                "percentile_method": legacy_rows[0].get("percentile_method"),
            }
            current_resource = {
                "live_process_cpu_seconds": raw_numeric_median(
                    current_rows, "resources", "cpu_seconds"
                ),
                "live_process_rss_peak_sum_bytes": raw_numeric_median(
                    current_rows, "resources", "rss_peak_sum_bytes"
                ),
                "live_process_read_bytes": raw_numeric_median(
                    current_rows, "resources", "read_bytes"
                ),
                "live_process_write_bytes": raw_numeric_median(
                    current_rows, "resources", "write_bytes"
                ),
                "writer_go_num_gc": raw_numeric_median(
                    current_rows, "writer_go", "num_gc"
                ),
                "writer_go_gc_pause_ns": raw_numeric_median(
                    current_rows, "writer_go", "gc_pause_ns"
                ),
                "writer_go_cpu_seconds": raw_numeric_median(
                    current_rows, "writer_go", "cpu_seconds"
                ),
                "writer_go_rss_peak_sum_bytes": raw_numeric_median(
                    current_rows, "writer_go", "max_rss_bytes_sum"
                ),
            }
            current = {
                "median": current_median,
                "round_values": [
                    {field: row[field] for field in METRIC_FIELDS}
                    for row in current_rows
                ],
                "operations": [row["operations"] for row in current_rows],
                "successes": [row["successes"] for row in current_rows],
                "verified_operations": [
                    row["verified_operations"] for row in current_rows
                ],
                "bytes": [row["bytes"] for row in current_rows],
                "entries": [row["entries"] for row in current_rows],
                "pages": [row["pages"] for row in current_rows],
                "confirmation_boundary": current_rows[0].get(
                    "confirmation_boundary"
                ),
                "percentile_method": current_rows[0].get("percentile_method"),
                "resource_observation": current_resource,
            }
            comparison = {
                "ops_per_second": (
                    current_median["ops_per_second"] /
                    legacy_median["ops_per_second"]
                    if legacy_median["ops_per_second"] else None
                ),
                "MiB_per_second": (
                    current_median["MiB_per_second"] /
                    legacy_median["MiB_per_second"]
                    if legacy_median["MiB_per_second"] else None
                ),
                "p50_latency": (
                    current_median["p50_us"] / legacy_median["p50_us"]
                    if legacy_median["p50_us"] else None
                ),
                "p95_latency": (
                    current_median["p95_us"] / legacy_median["p95_us"]
                    if legacy_median["p95_us"] else None
                ),
                "p99_latency": (
                    current_median["p99_us"] / legacy_median["p99_us"]
                    if legacy_median["p99_us"] else None
                ),
            }
            result[(action, scale)] = {
                "legacy": legacy,
                "current": current,
                "current_over_legacy": comparison,
            }
    return result


def storage_from_raw(raw_rounds: dict[tuple[str, int, int], dict[str, Any]]
                     ) -> dict[int, dict[str, Any]]:
    result: dict[int, dict[str, Any]] = {}
    for scale in SCALES:
        legacy = [
            raw_rounds[("legacy", round_number, scale)]["disk_usage"]
            for round_number in ROUNDS
        ]
        current = [
            raw_rounds[("current", round_number, scale)]["disk_usage"]
            for round_number in ROUNDS
        ]
        result[scale] = {
            "legacy_full_volume": {
                "apparent_bytes": median([
                    float(row["apparent_bytes"]) for row in legacy
                ]),
                "allocated_bytes": median([
                    float(row["allocated_bytes"]) for row in legacy
                ]),
                "regular_files": median([
                    float(row["regular_files"]) for row in legacy
                ]),
                "directories": median([
                    float(row["directories"]) for row in legacy
                ]),
            },
            "current_data_backends": {
                "apparent_bytes": median([
                    float(row["apparent_bytes"]) for row in current
                ]),
                "allocated_bytes": median([
                    float(row["allocated_bytes"]) for row in current
                ]),
                "objects": median([float(row["objects"]) for row in current]),
            },
        }
    return result


def listening_tcp_ports() -> set[int]:
    try:
        completed = subprocess.run(
            ["ss", "-ltnH"], check=False, capture_output=True, text=True,
            timeout=10,
        )
    except FileNotFoundError:
        fail("ss is unavailable; refusing to assume benchmark listeners are closed")
    except subprocess.TimeoutExpired:
        fail("ss timed out while checking formal benchmark listeners")
    require(completed.returncode == 0,
            f"ss failed while checking formal benchmark listeners: {completed.returncode}")
    ports: set[int] = set()
    for line in completed.stdout.splitlines():
        fields = line.split()
        if len(fields) < 4:
            continue
        port_text = fields[3].rsplit(":", 1)[-1]
        try:
            ports.add(int(port_text))
        except ValueError:
            continue
    return ports


def process_alive(pid: int, starttime: int) -> bool:
    path = pathlib.Path("/proc") / str(pid) / "stat"
    try:
        body = path.read_text(errors="replace")
    except (FileNotFoundError, ProcessLookupError):
        return False
    close = body.rfind(")")
    if close < 0:
        return False
    fields = body[close + 2:].split()
    # fields[0] is process state (field 3); starttime is field 22.
    if len(fields) < 20:
        return False
    try:
        return int(fields[19]) == starttime
    except ValueError:
        return False


def process_ancestors(pid: int | None = None) -> set[int]:
    """Return the verifier and its launching shell ancestry."""
    current = os.getpid() if pid is None else int(pid)
    ancestors: set[int] = set()
    while current > 1 and current not in ancestors:
        ancestors.add(current)
        try:
            body = (pathlib.Path("/proc") / str(current) / "stat").read_text(
                errors="replace"
            )
            fields = body[body.rfind(")") + 2:].split()
            current = int(fields[1])
        except (FileNotFoundError, PermissionError, ProcessLookupError,
                IndexError, ValueError):
            break
    return ancestors


def residual_process_args(run_root: pathlib.Path,
                          exempt_pids: set[int] | None = None,
                          proc_root: pathlib.Path = pathlib.Path("/proc")) -> list[int]:
    target = os.fspath(run_root).encode()
    matches: list[int] = []
    if exempt_pids is None:
        exempt_pids = process_ancestors()
    if not proc_root.is_dir():
        return matches
    for entry in proc_root.iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        if pid in exempt_pids:
            continue
        try:
            arguments = (entry / "cmdline").read_bytes().split(b"\0")
        except (FileNotFoundError, PermissionError, ProcessLookupError):
            continue
        if any(target in argument for argument in arguments if argument):
            matches.append(pid)
    return sorted(matches)


def mount_contains(path_value: str) -> bool:
    target = pathlib.Path(path_value)
    mountinfo = pathlib.Path("/proc/self/mountinfo")
    if not mountinfo.exists():
        return False
    for line in mountinfo.read_text(errors="replace").splitlines():
        fields = line.split()
        if len(fields) < 5:
            continue
        mountpoint = pathlib.Path(fields[4].replace("\\040", " "))
        try:
            mountpoint.relative_to(target)
            return True
        except ValueError:
            continue
    return False


def validate_runtime(runtime_state: dict[str, Any], report: dict[str, Any]) -> dict[str, Any]:
    ports = sorted(runtime_state.get("ports", set()))
    listening = sorted(set(ports) & listening_tcp_ports())
    require(not listening, f"benchmark ports are still listening: {listening}")
    alive = []
    for pid, starttime, name in sorted(runtime_state.get("processes", [])):
        if process_alive(pid, starttime):
            alive.append({"name": name, "pid": pid, "starttime": starttime})
    require(not alive, f"owning benchmark processes are still alive: {alive}")

    run_root = report.get("run_root")
    reject_data1(run_root, "run_root")
    require(isinstance(run_root, str) and pathlib.Path(run_root).is_dir(),
            "final run_root is missing")
    residual_arguments = residual_process_args(pathlib.Path(run_root))
    require(not residual_arguments,
            f"benchmark process arguments still reference the run root: {residual_arguments}")
    require(not mount_contains(run_root), "a mount remains below the benchmark run root")
    for variant in ("legacy", "current"):
        for row in report["rounds"][variant]:
            raw_path = pathlib.Path(row["report_path"])
            require(not mount_contains(str(raw_path.parent)),
                    f"a mount remains below {raw_path.parent}")
    return {
        "ports_checked": len(ports),
        "ports_still_listening": listening,
        "processes_checked": len(runtime_state.get("processes", [])),
        "processes_still_alive": alive,
        "processes_referencing_run_root": residual_arguments,
        "mounts_clean": True,
    }


def validate_aggregated_stages(
        report: dict[str, Any],
        raw_rounds: dict[tuple[str, int, int], dict[str, Any]]
        ) -> tuple[list[dict[str, Any]], set[str]]:
    expected_by_key = aggregate_from_raw(raw_rounds)
    stages = expect_list(report.get("stages"), "aggregated stages",
                         len(ACTIONS) * len(SCALES))
    seen: set[tuple[str, int]] = set()
    for stage in stages:
        stage = expect_object(stage, "aggregated stage")
        action = stage.get("action")
        scale = stage.get("scale")
        require(action in ACTIONS, f"aggregated stage has unknown action {action!r}")
        require(scale in SCALES, f"aggregated stage has unknown scale {scale!r}")
        key = (str(action), int(scale))
        require(key not in seen, f"duplicate aggregated stage {key}")
        seen.add(key)
        expected_stage = expected_by_key[key]
        require(stage.get("rounds") == len(ROUNDS),
                f"aggregated stage {key} lacks {len(ROUNDS)} rounds")
        legacy = expect_object(stage.get("legacy"), f"aggregated {key}.legacy")
        current = expect_object(stage.get("current"), f"aggregated {key}.current")
        for name, side in (("legacy", legacy), ("current", current)):
            expected_side = expected_stage[name]
            for list_key in SIDE_LIST_FIELDS:
                values = expect_list(side.get(list_key),
                                     f"{key}.{name}.{list_key}", len(ROUNDS))
                for index, value in enumerate(values):
                    expect_number(value, f"{key}.{name}.{list_key}[{index}]")
                require(values == expected_side[list_key],
                        f"{key}.{name}.{list_key} does not match raw rounds")
            for text_key in ("confirmation_boundary", "percentile_method"):
                require(text_key in side, f"{key}.{name}.{text_key} is missing")
                require(side[text_key] == expected_side[text_key],
                        f"{key}.{name}.{text_key} does not match raw rounds")
            median_values = expect_object(side.get("median"),
                                          f"{key}.{name}.median")
            median_values = numeric_metric_block(median_values,
                                                  f"{key}.{name}.median")
            for metric in METRIC_FIELDS:
                require_number_close(median_values[metric],
                                     expected_side["median"][metric],
                                     f"{key}.{name}.median.{metric}")
            round_values = expect_list(side.get("round_values"),
                                       f"{key}.{name}.round_values", len(ROUNDS))
            derived_round_values = []
            for index, round_value in enumerate(round_values):
                round_value = numeric_metric_block(
                    round_value, f"{key}.{name}.round_values[{index}]"
                )
                for metric in METRIC_FIELDS:
                    require_number_close(
                        round_value[metric],
                        expected_side["round_values"][index][metric],
                        f"{key}.{name}.round_values[{index}].{metric}",
                    )
                derived_round_values.append(round_value)
            recomputed = {
                metric: median([item[metric] for item in derived_round_values])
                for metric in METRIC_FIELDS
            }
            for metric, expected_median in recomputed.items():
                require(math.isclose(float(median_values[metric]), expected_median,
                                     rel_tol=1e-12, abs_tol=1e-9),
                        f"{key}.{name} {metric} median does not match round values")
        resource = expect_object(current.get("resource_observation"),
                                 f"{key}.current.resource_observation")
        for field, expected_value in expected_stage["current"][
                "resource_observation"].items():
            require_number_close(resource.get(field), expected_value,
                                 f"{key}.resource_observation.{field}")
        comparison = expect_object(stage.get("current_over_legacy"),
                                   f"{key}.current_over_legacy")
        for metric, expected_ratio in expected_stage[
                "current_over_legacy"].items():
            require_number_close(comparison.get(metric), expected_ratio,
                                 f"{key}.current_over_legacy.{metric}")
    require(seen == {(action, scale) for action in ACTIONS for scale in SCALES},
            "aggregated stage matrix is incomplete")
    return stages, {
        "aggregate side failures/errors are not published by the producer; "
        "the corresponding raw measured stages were independently required to "
        "have zero failures and no errors",
        "aggregate resource_observation.scope and comparison_scope are producer "
        "scope annotations, not raw numeric observations",
    }


def validate_storage(
        report: dict[str, Any],
        raw_rounds: dict[tuple[str, int, int], dict[str, Any]]
        ) -> tuple[list[dict[str, Any]], set[str]]:
    expected_by_scale = storage_from_raw(raw_rounds)
    observations = expect_list(report.get("storage_observation"),
                               "storage_observation", len(SCALES))
    seen = set()
    for observation in observations:
        observation = expect_object(observation, "storage observation")
        scale = observation.get("scale")
        require(scale in SCALES and scale not in seen,
                f"storage observation scale mismatch: {scale!r}")
        seen.add(scale)
        require(observation.get("ratio_suppressed") is True,
                f"storage scale {scale} must suppress cross-scope ratio")
        require(observation.get("rounds") == len(ROUNDS),
                f"storage scale {scale} lacks {len(ROUNDS)} rounds")
        require("ratio" not in observation,
                f"storage scale {scale} publishes an invalid cross-scope ratio")
        expected = expected_by_scale[int(scale)]
        legacy = expect_object(observation.get("legacy_full_volume"),
                               f"storage scale {scale} legacy")
        current = expect_object(observation.get("current_data_backends"),
                                f"storage scale {scale} current")
        for label, side, expected_side in (
            ("legacy", legacy, expected["legacy_full_volume"]),
            ("current", current, expected["current_data_backends"]),
        ):
            for key, expected_value in expected_side.items():
                require_number_close(side.get(key), expected_value,
                                     f"storage scale {scale} {label}.{key}")
    require(seen == set(SCALES), "storage observation matrix is incomplete")
    return observations, {
        "storage_observation.reason and cross-scope ratio_suppressed policy are "
        "constant producer annotations; the numeric disk-usage medians are "
        "rebuilt from raw disk_usage/legacy-equivalent checkpoints"
    }


def gather_metrics(stages: list[dict[str, Any]],
                   storage: list[dict[str, Any]]) -> dict[str, Any]:
    actions: dict[str, Any] = {}
    for stage in stages:
        action = stage["action"]
        scale = str(stage["scale"])
        legacy = stage["legacy"]
        current = stage["current"]
        action_row = actions.setdefault(action, {})
        action_row[scale] = {
            "rounds": stage["rounds"],
            "legacy_median": legacy["median"],
            "current_median": current["median"],
            "current_over_legacy": stage["current_over_legacy"],
            "current_resources": current["resource_observation"],
            "legacy_verified_operations": legacy["verified_operations"],
            "current_verified_operations": current["verified_operations"],
        }
    storage_metrics = []
    for observation in sorted(storage, key=lambda item: item["scale"]):
        storage_metrics.append({
            "scale": observation["scale"],
            "ratio_suppressed": observation["ratio_suppressed"],
            "legacy_full_volume": observation["legacy_full_volume"],
            "current_data_backends": observation["current_data_backends"],
        })
    return {"actions": actions, "storage": storage_metrics}


def verify(report_path: pathlib.Path, *, runtime_probe: bool = True,
           run_root_override: pathlib.Path | None = None,
           keep_current_work: bool = False) -> dict[str, Any]:
    """Verify one report using the matrix declared in its configuration."""
    global ROUNDS, SCALES
    report_file = regular_file(str(report_path), "final report")
    report, _, _ = load_json(report_file, "final report")
    configuration = expect_object(report.get("configuration"), "configuration")
    rounds, scales = matrix_from_configuration(configuration)
    previous_rounds, previous_scales = ROUNDS, SCALES
    ROUNDS, SCALES = rounds, scales
    try:
        return _verify_with_matrix(
            report_path,
            runtime_probe=runtime_probe,
            run_root_override=run_root_override,
            keep_current_work=keep_current_work,
        )
    finally:
        ROUNDS, SCALES = previous_rounds, previous_scales


def _verify_with_matrix(report_path: pathlib.Path, *, runtime_probe: bool = True,
                        run_root_override: pathlib.Path | None = None,
                        keep_current_work: bool = False) -> dict[str, Any]:
    report_file = regular_file(str(report_path), "final report")
    report, report_body, report_digest = load_json(report_file, "final report")
    artifacts: dict[tuple[str, str], dict[str, Any]] = {}
    record_artifact(artifacts, report_file, "final_report", sha256=report_digest)
    metadata = validate_final_header(report)
    source_provenance = validate_source_provenance(report, metadata, report_file)
    validate_pair_order(report)
    run_root_value = report.get("run_root")
    reject_data1(run_root_value, "run_root")
    require(isinstance(run_root_value, str) and run_root_value,
            "run_root is missing")
    run_root = pathlib.Path(run_root_value)
    require(run_root.is_absolute() and run_root.is_dir(),
            "run_root must be an existing absolute directory")
    if run_root_override is not None:
        reject_data1(run_root_override, "--run-root")
        require(run_root_override.is_absolute() and run_root_override.is_dir(),
                "--run-root must be an existing absolute directory")
        require(run_root.resolve() == run_root_override.resolve(),
                "--run-root does not match the final report run_root")
        run_root = run_root_override
    require(pathlib.Path(metadata["environment"]["work_root"]).resolve() in
            run_root.resolve().parents,
            "work root is not a parent of the formal run root")
    source_map = {
        "legacy": metadata["legacy_source"],
        "current": metadata["current_source"],
    }
    legacy_binary = expect_object(report.get("legacy_binary"), "legacy_binary")
    expect_sha(legacy_binary.get("sha256"), "legacy_binary.sha256")
    require(legacy_binary.get("source_commit") == LEGACY_ROUND_COMMIT,
            "legacy binary source commit mismatch")
    require(legacy_binary.get("source_tree") == LEGACY_ROUND_TREE,
            "legacy binary source tree mismatch")
    legacy_binary_path = regular_file(legacy_binary.get("path"), "legacy helper ELF")
    require(sha256_file(legacy_binary_path) == legacy_binary["sha256"],
            "legacy helper ELF bytes do not match the final report")
    record_artifact(artifacts, legacy_binary_path, "legacy_helper_elf",
                    sha256=legacy_binary["sha256"])
    provenance = expect_object(report.get("provenance"), "provenance")
    legacy_harness = source_provenance["legacy_harness_sha256"]
    current_harness = source_provenance["current_harness_sha256"]
    current_client_source = source_provenance["current_client_source_sha256"]
    embedded = expect_object(legacy_binary.get("embedded_provenance"),
                             "legacy embedded provenance")
    require(embedded.get("source_commit") == LEGACY_ROUND_COMMIT and
            embedded.get("source_tree") == LEGACY_ROUND_TREE and
            embedded.get("harness_sha256") == legacy_harness,
            "legacy helper embedded provenance mismatch")
    require(provenance.get("legacy_is_ancestor") is True,
            "legacy ancestry proof is false")
    require(source_provenance["legacy_ancestor_of_current"] is True,
            "fixed Git objects do not establish legacy ancestry")

    rounds = expect_object(report.get("rounds"), "rounds")
    require(set(rounds) == {"legacy", "current"}, "rounds must contain legacy/current")
    expected_coordinates = {(round_number, scale)
                            for round_number in ROUNDS for scale in SCALES}
    rows_by_variant: dict[str, dict[tuple[int, int], dict[str, Any]]] = {}
    runtime_state: dict[str, Any] = {}
    raw_paths: set[pathlib.Path] = set()
    for variant in ("legacy", "current"):
        rows = expect_list(rounds.get(variant), f"rounds.{variant}",
                           len(ROUNDS) * len(SCALES))
        indexed: dict[tuple[int, int], dict[str, Any]] = {}
        for row in rows:
            round_number = expect_int(row.get("round"), "public round number", minimum=1)
            scale = expect_int(row.get("scale"), "public round scale", minimum=1)
            key = (round_number, scale)
            require(key in expected_coordinates and key not in indexed,
                    f"unexpected/duplicate {variant} coordinate {key}")
            report_path = pathlib.Path(row["report_path"]).resolve()
            require(report_path not in raw_paths,
                    f"raw report path is reused: {report_path}")
            raw_paths.add(report_path)
            require(report_path.is_relative_to(run_root.resolve()),
                    f"raw report is outside the formal run root: {report_path}")
            expected_parent = (run_root / "rounds" / f"r{round_number}" /
                               f"{variant}-n{scale}").resolve()
            require(report_path.parent == expected_parent,
                    f"raw report directory mismatch: {report_path}")
            indexed[key] = validate_public_round_row(
                row, variant, round_number, scale, source_map[variant]
            )
        require(set(indexed) == expected_coordinates,
                f"{variant} configured matrix is incomplete")
        rows_by_variant[variant] = indexed

    harness_by_variant = {}
    for variant, rows in rows_by_variant.items():
        values = {row["harness_source_sha256"] for row in rows.values()}
        require(len(values) == 1, f"{variant} harness SHA is not stable")
        harness_by_variant[variant] = next(iter(values))
    require(harness_by_variant["legacy"] == legacy_harness,
            "legacy public harness SHA does not match the fixed Git blob")
    require(harness_by_variant["current"] == current_harness,
            "current public harness SHA does not match the fixed Git blob")

    raw_rounds: dict[tuple[str, int, int], dict[str, Any]] = {}
    for round_number in ROUNDS:
        for scale in SCALES:
            raw_rounds[("legacy", round_number, scale)] = validate_legacy_raw(
                rows_by_variant["legacy"][(round_number, scale)],
                round_number,
                scale,
                legacy_harness,
                metadata["legacy_source"],
                legacy_binary,
                artifacts,
            )
            raw_rounds[("current", round_number, scale)] = validate_current_raw(
                rows_by_variant["current"][(round_number, scale)],
                round_number,
                scale,
                current_harness,
                current_client_source,
                metadata["current_source"],
                report["current_product_binary_sha256"],
                report["current_client_binary_sha256"],
                runtime_probe,
                runtime_state,
                artifacts,
                run_root / "rounds" / f"r{round_number}" / f"current-n{scale}",
                keep_current_work=keep_current_work,
            )

    pair_proof = reconstruct_pair_order(report, raw_rounds)
    proof_degraded_fields: set[str] = set(pair_proof.get("degraded_fields", []))
    proof_degraded_fields.update(source_provenance.get("degraded_fields", []))

    degraded_fields: set[str] = set()
    for round_number in ROUNDS:
        for scale in SCALES:
            for variant in ("legacy", "current"):
                degraded_fields.update(validate_public_round_chain(
                    rows_by_variant[variant][(round_number, scale)],
                    raw_rounds[(variant, round_number, scale)],
                ))
    stages, aggregate_degraded = validate_aggregated_stages(report, raw_rounds)
    storage, storage_degraded = validate_storage(report, raw_rounds)
    degraded_fields.update(aggregate_degraded)
    degraded_fields.update(storage_degraded)
    declared_correctness = expect_list(report.get("correctness"),
                                        "declared correctness")
    require(len(declared_correctness) >= 10 and
            all(isinstance(item, str) and item for item in declared_correctness),
            "declared correctness list is incomplete")

    runtime = {
        "probe_enabled": runtime_probe,
        "ports_checked": 0,
        "processes_checked": 0,
        "mounts_clean": True,
    }
    if runtime_probe:
        runtime = validate_runtime(runtime_state, report)
    client_states = sorted(runtime_state.get("client_binary_states", []))
    require(client_states and set(client_states) <= {"rehashed", "not_rehashable"},
            "current client ELF rehash state is missing")
    client_retained_states = runtime_state.get("client_binary_retained", set())
    require(len(client_retained_states) == 1,
            "current client ELF retention state is inconsistent")
    client_retained = next(iter(client_retained_states))
    client_status = "rehashed" if client_states == ["rehashed"] else "not_rehashable"
    if client_status != "rehashed":
        proof_degraded_fields.add(
            "current client ELF was not retained as a rehashable artifact"
        )
    binary_verification = {
        "legacy_helper": {"status": "rehashed", "sha256": legacy_binary["sha256"]},
        "current_product": {
            "status": "rehashed",
            "sha256": report["current_product_binary_sha256"],
        },
        "current_client": {
            "status": client_status,
            "sha256": report["current_client_binary_sha256"],
            "retained": client_retained,
            "not_rehashable": client_status == "not_rehashable",
            "not_rehashable_retained": (client_status == "not_rehashable" and
                                        client_retained),
            "reason": (
                "client lived below the intentionally removed per-round work "
                "directory; the bound SHA is retained but cannot be re-derived"
                if client_status == "not_rehashable" else
                "client ELF was retained and its bytes were rehashed"
            ),
        },
    }
    metrics = gather_metrics(stages, storage)
    runtime_qualified = bool(runtime_probe)
    proof_qualified = not proof_degraded_fields
    qualified = runtime_qualified and proof_qualified
    work_contracts = runtime_state.get("work_contracts", [])
    require(len(work_contracts) == len(ROUNDS) * len(SCALES),
            "current work-directory contract is missing a round/scale slot")
    require({item["expected_state"] for item in work_contracts} ==
            {"retained" if keep_current_work else "removed"},
            "current work-directory retention state is inconsistent")
    return {
        "format": VERIFY_FORMAT,
        "status": "pass" if qualified else "incomplete",
        "success": qualified,
        "failures": [],
        "report_path": str(report_file),
        "report_sha256": report_digest,
        "report_bytes": len(report_body),
        "run_root": str(run_root),
        "provenance": {
            "legacy_source": metadata["legacy_source"],
            "current_source": metadata["current_source"],
            "comparison": provenance,
            "git_objects": source_provenance,
        },
        "matrix": {
            "rounds": list(ROUNDS),
            "scales": list(SCALES),
            "legacy_raw_reports": len(ROUNDS) * len(SCALES),
            "current_raw_reports": len(ROUNDS) * len(SCALES),
            "aggregated_stages": len(stages),
            "storage_observations": len(storage),
            "current_stages_per_raw_report": len(CURRENT_STAGE_PLAN),
            "current_setup_stages": CURRENT_SETUP_STAGES,
            "current_measured_stages": CURRENT_MEASURED_STAGES,
        },
        "checks": {
            "runtime_probe_qualified": runtime_qualified,
            "proof_qualified": proof_qualified,
            "source_provenance": {
                "fixed_current_commit": CURRENT_FORMAL_COMMIT,
                "fixed_current_tree": CURRENT_FORMAL_TREE,
                "fixed_legacy_commit": LEGACY_ROUND_COMMIT,
                "fixed_legacy_tree": LEGACY_ROUND_TREE,
                "current_and_legacy_git_objects_verified": True,
                "harness_client_source_blob_bindings_verified": True,
                "git_blob_bindings_verified": (
                    source_provenance["coordinator"]["sha256"]["status"] ==
                    "verified_from_git_blob" and
                    source_provenance["coordinator"]["argv"]["status"] ==
                    "bound_to_final_report"
                ),
                "git_blob_binding_scope": (
                    "current/legacy harness and current client source blobs are "
                    "Git-object verified; coordinator report binding is "
                    "tracked separately and is not implied by the blob hash"
                ),
                "coordinator": source_provenance["coordinator"],
            },
            "current_topology": {
                "configuration_fields_bound": True,
                "gateway_count": 1,
                "auth_count": 1,
                "meta_processes": 3,
                "data_processes": 3,
                "writer_processes_per_stage": 1,
                "replication_factor": 3,
            },
            "current_stage_sequence": {
                "ordered_key_sequence": True,
                "stage_count": len(CURRENT_STAGE_PLAN),
                "setup_stage_count": CURRENT_SETUP_STAGES,
                "measured_stage_count": CURRENT_MEASURED_STAGES,
                "setup_zero_errors_and_full_success": True,
            },
            "final_and_raw_success": True,
            "alternating_pair_order": pair_proof["reconstructed_from_raw"],
            "pair_order_from_raw": pair_proof,
            "action_operation_success_failure_error_bytes_verified_exact": True,
            "sampled_readback_exact": True,
            "resource_and_loopback_observation_present": True,
            "raw_artifact_hash_chain_exact": True,
            "current_artifacts_contained_in_round_slot": True,
            "current_work_directory": work_contracts,
            "binary_identity_chain": binary_verification,
            "raw_cleanup_and_runtime": runtime,
            "storage_ratio_suppressed": True,
            "raw_to_final_numeric_chain": {
                "raw_round_records": len(raw_rounds),
                "public_stage_metrics_counts_entries_pages": True,
                "public_stage_resources_writer_go": True,
                "public_round_disk_usage": True,
                "aggregate_round_values_median_ratios": True,
                "aggregate_resource_observation": True,
                "storage_medians": True,
                "degraded_fields": sorted(degraded_fields),
                "proof_degraded_fields": sorted(proof_degraded_fields),
            },
        },
        "checked_artifacts": sorted(
            artifacts.values(),
            key=lambda item: (item["kind"], item["path"]),
        ),
        "metrics": metrics,
        "limitations": [
            "This verifier does not rerun the workload or recreate an ELF that the producer failed to retain.",
            "A current client ELF is rehashed only when the producer retained it at the expected per-round slot path; otherwise qualification is degraded.",
            "Coordinator SHA/argv fields absent from the producer report, or argv not bound to the final report configuration, degrade qualification and are never inferred from the verifier's own invocation.",
            "Pair and round ordering uses each raw report's recorded timestamp precision; historical whole-second values can degrade even when the workload completed.",
            "Loopback network observations are host-wide counters, not application payload throughput.",
            "The legacy full-volume and current three-Data-root disk scopes are incomparable.",
            "Producer output does not publish per-round or aggregate failures/errors fields; "
            "the verifier validates zero failures and empty errors in every raw measured stage, "
            "and compares those public fields only when present.",
            "Numeric values, round_values, medians, ratios, resources and storage medians are "
            "rebuilt from the 18 raw reports; descriptive scope/reason strings are not data.",
            "Configured old/current results do not establish RAID/EC, power-loss, cross-host or causal scaling claims.",
        ],
    }


def validate_output_target(path_value: pathlib.Path | None,
                           force: bool) -> pathlib.Path | None:
    if path_value is None:
        return None
    reject_data1(path_value, "--json-output")
    path = pathlib.Path(path_value)
    require(bool(path.name), "--json-output must name a file")
    parent = path.parent
    require(parent.is_dir(), f"--json-output parent is not a directory: {parent}")
    reject_data1(parent.resolve(), "--json-output parent")
    require(not path.exists() or force,
            f"refusing to overwrite verification output: {path}")
    return path


def write_output_atomic(path: pathlib.Path, body: str, force: bool) -> None:
    parent = path.parent
    descriptor, temporary_name = tempfile.mkstemp(
        dir=parent, prefix=f".{path.name}.", suffix=".tmp"
    )
    temporary = pathlib.Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(body)
            stream.flush()
            os.fsync(stream.fileno())
        if force:
            os.replace(temporary, path)
        else:
            try:
                os.link(temporary, path)
            except FileExistsError:
                fail(f"refusing to overwrite verification output: {path}")
        directory = os.open(parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Independently verify a formal CompactFS old/current comparison report"
    )
    parser.add_argument("--report", required=True, type=pathlib.Path,
                        help="final comparison report JSON")
    parser.add_argument(
        "--expected-current-commit",
        default=CURRENT_FORMAL_COMMIT,
        help=(
            "expected current source commit; defaults to the historical formal "
            f"binding {CURRENT_FORMAL_COMMIT}"
        ),
    )
    parser.add_argument(
        "--expected-current-tree",
        default=CURRENT_FORMAL_TREE,
        help=(
            "expected current source tree; defaults to the historical formal "
            f"binding {CURRENT_FORMAL_TREE}"
        ),
    )
    parser.add_argument("--run-root", type=pathlib.Path,
                        help="require this existing evidence root to match report.run_root")
    parser.add_argument("--json-output", "--output", dest="json_output",
                        type=pathlib.Path,
                        help="atomically write deterministic verification JSON to a new file")
    parser.add_argument("--force", action="store_true",
                        help="atomically replace an existing --json-output file")
    parser.add_argument("--skip-runtime-probe", action="store_true",
                        help="skip live PID/port/mount checks (unit tests only)")
    parser.add_argument("--keep-current-work", action="store_true",
                        help="require each raw current work directory to be retained "
                             "(the producer report does not publish this flag)")
    args = parser.parse_args(argv)
    if COMMIT_RE.fullmatch(args.expected_current_commit) is None:
        parser.error("--expected-current-commit must be a 40-character lowercase Git SHA")
    if COMMIT_RE.fullmatch(args.expected_current_tree) is None:
        parser.error("--expected-current-tree must be a 40-character lowercase Git SHA")
    return args


def main(argv: list[str] | None = None) -> int:
    global CURRENT_FORMAL_COMMIT, CURRENT_FORMAL_TREE
    args = parse_args(argv)
    output_path: pathlib.Path | None = None
    output_ready = False
    exit_code = 0
    previous_current_binding = CURRENT_FORMAL_COMMIT, CURRENT_FORMAL_TREE
    CURRENT_FORMAL_COMMIT = args.expected_current_commit
    CURRENT_FORMAL_TREE = args.expected_current_tree
    try:
        try:
            output_path = validate_output_target(args.json_output, args.force)
            output_ready = True
            result = verify(
                args.report,
                runtime_probe=not args.skip_runtime_probe,
                run_root_override=args.run_root,
                keep_current_work=args.keep_current_work,
            )
        except (FormalVerificationError, FileNotFoundError, OSError,
                json.JSONDecodeError, TypeError, ValueError) as error:
            result = {
                "format": VERIFY_FORMAT,
                "status": "fail",
                "success": False,
                "failures": [f"{type(error).__name__}: {error}"],
                "report_path": str(args.report),
                "checked_artifacts": [],
            }
            exit_code = 1
    finally:
        CURRENT_FORMAL_COMMIT, CURRENT_FORMAL_TREE = previous_current_binding
    body = json.dumps(result, indent=2, sort_keys=True) + "\n"
    if output_path is not None and output_ready:
        try:
            write_output_atomic(output_path, body, args.force)
        except (FormalVerificationError, FileNotFoundError, OSError,
                TypeError, ValueError) as error:
            result = {
                "format": VERIFY_FORMAT,
                "status": "fail",
                "success": False,
                "failures": [f"{type(error).__name__}: {error}"],
                "report_path": str(args.report),
                "checked_artifacts": [],
            }
            body = json.dumps(result, indent=2, sort_keys=True) + "\n"
            exit_code = 1
    sys.stdout.write(body)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
