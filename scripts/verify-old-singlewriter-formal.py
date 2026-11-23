#!/usr/bin/env python3
"""Independently verify the formal legacy-versus-distributed c=1 report.

The comparison producer is deliberately not imported.  This verifier starts
from the final report and re-opens every raw report, summary and artifact
manifest.  It rejects a superficially successful top-level report when action
coverage, sampled readback, resource/network observations, SHA chains, process
or port cleanup, mount cleanup, or the configured 3x3 matrix is incomplete.

The result is a deterministic JSON summary.  The command is read-only and may
therefore run after a benchmark without starting another workload.
"""

from __future__ import annotations

import argparse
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

SCALES = (1000, 10000, 100000)
ROUNDS = tuple(range(1, 4))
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
CURRENT_RAW_ACTIONS = (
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
FINAL_KIND = "compactfs-legacy-singlewriter-vs-distributed-c1"
VERIFY_FORMAT = "compactfs-old-singlewriter-formal-verification-v1"
MAX_JSON_BYTES = 256 << 20
SHA_RE = re.compile(r"^[0-9a-f]{64}$")
COMMIT_RE = re.compile(r"^[0-9a-f]{40}$")
PORT_RE = re.compile(r"^[0-9]+$")


class FormalVerificationError(RuntimeError):
    pass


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
    require(configuration.get("rounds") == 3, "configuration rounds must be 3")
    require(configuration.get("scales") == list(SCALES), "configuration scales mismatch")
    require(configuration.get("payload_bytes") == 4096, "payload_bytes must be 4096")
    require(configuration.get("append_bytes") == 1024, "append_bytes must be 1024")
    require(configuration.get("verify_every") == 64, "verify_every must be 64")
    require(configuration.get("directory_page_size") == 256,
            "directory_page_size must be 256")
    current_engine = expect_object(configuration.get("current_engine"),
                                   "configuration.current_engine")
    require(current_engine.get("meta_processes") == 3,
            "current Meta process count must be 3")
    require(current_engine.get("data_processes") == 3,
            "current Data process count must be 3")
    require(current_engine.get("writer_processes_per_stage") == 1,
            "current writer process count must be 1")
    require(current_engine.get("metadata") == "bbolt", "current metadata is not bbolt")
    require(current_engine.get("sync_mode") == "backend", "current sync_mode is not backend")
    require(current_engine.get("writeback") is False, "current writeback must be disabled")
    legacy_engine = expect_object(configuration.get("legacy_engine"),
                                  "configuration.legacy_engine")
    require(legacy_engine.get("workers") == 1, "legacy worker count must be 1")
    require(legacy_engine.get("sync_backend") is True, "legacy backend sync must be enabled")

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
    for variant, source in (("legacy", legacy_source), ("current", current_source)):
        require(source.get("detached") is True, f"{variant} source must be detached")
        require(source.get("status_clean") is True, f"{variant} source must be clean")
        require(isinstance(source.get("commit"), str) and COMMIT_RE.fullmatch(source["commit"]),
                f"{variant} source commit is malformed")
        require(isinstance(source.get("tree"), str) and COMMIT_RE.fullmatch(source["tree"]),
                f"{variant} source tree is malformed")
    require(current_source.get("commit") != LEGACY_ROUND_COMMIT,
            "current source cannot be the legacy commit")

    provenance = expect_object(report.get("provenance"), "provenance")
    require(provenance.get("legacy_is_ancestor") is True,
            "legacy source is not an ancestor")
    require(provenance.get("legacy_has_fs_cluster") is False,
            "legacy source unexpectedly contains fs/cluster")
    require(provenance.get("first_child_parent") == LEGACY_ROUND_COMMIT,
            "first distributed child parent mismatch")
    require(str(provenance.get("first_structural_child", "")).startswith("0213c49"),
            "first distributed child commit mismatch")
    require(provenance.get("first_child_introduces_fs_cluster") is True,
            "first distributed child does not introduce fs/cluster")
    expect_sha(provenance.get("harness_go_sha256"), "provenance.harness_go_sha256")
    expect_sha(report.get("current_product_binary_sha256"),
               "current_product_binary_sha256")
    expect_sha(report.get("current_client_binary_sha256"),
               "current_client_binary_sha256")
    return {
        "configuration": configuration,
        "environment": environment,
        "legacy_source": legacy_source,
        "current_source": current_source,
    }


def validate_pair_order(report: dict[str, Any]) -> None:
    pairs = expect_list(report.get("pair_order"), "pair_order", 9)
    expected = []
    for round_number in ROUNDS:
        for scale_index, scale in enumerate(SCALES):
            expected.append({
                "round": round_number,
                "scale": scale,
                "order": expected_order(round_number, scale_index),
            })
    require(pairs == expected, "pair_order does not match the alternating 3x3 matrix")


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
    require(raw.get("variant", "").startswith("legacy-f761ef6e81df"),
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
    require(raw.get("build_variant", "").startswith("legacy-f761ef6e81df"),
            "legacy raw build variant mismatch")
    require(round_number in ROUNDS and scale in SCALES, "legacy raw matrix coordinates")
    return {
        "variant": "legacy",
        "round": round_number,
        "scale": scale,
        "stages": summarized_stages,
        "sample_verification": legacy_sample_verification_from_raw(raw),
        "disk_usage": legacy_disk_usage_from_raw(raw),
    }


def validate_current_raw(row: dict[str, Any], round_number: int, scale: int,
                         expected_harness: str, current_source: dict[str, Any],
                         current_product_sha: str, current_client_sha: str,
                         runtime_probe: bool, runtime_state: dict[str, Any],
                         artifacts: dict[tuple[str, str], dict[str, Any]]) -> dict[str, Any]:
    report_path = regular_file(row.get("report_path"), "current raw report")
    summary_path = regular_file(row.get("summary_path"), "current raw summary")
    manifest_path = regular_file(row.get("manifest_path"), "current raw manifest")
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
    require(environment.get("git_commit") == current_source.get("commit"),
            "current raw source commit mismatch")
    require(environment.get("git_status_clean") is True,
            "current raw source was not clean")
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
    require(environment.get("codec") == "raw", "current raw codec mismatch")
    require(environment.get("pprof", {}).get("enabled") is False,
            "formal current run unexpectedly enabled pprof")
    product_path = regular_file(environment.get("binary"), "current product ELF")
    require(sha256_file(product_path) == current_product_sha,
            "current product ELF bytes do not match the final report")
    record_artifact(artifacts, product_path, "current_product_elf",
                    sha256=current_product_sha)
    client_path = pathlib.Path(environment.get("client", ""))
    require(isinstance(environment.get("client"), str) and
            client_path.is_absolute(),
            "current client ELF path is missing or not absolute")
    client_state = "not_rehashable"
    client_retained = client_path.is_file() and not client_path.is_symlink()
    if client_retained:
        client_state = "rehashed"
        require(sha256_file(client_path) == current_client_sha,
                "current client ELF bytes do not match the final report")
        record_artifact(artifacts, client_path, "current_client_elf",
                        sha256=current_client_sha)
    else:
        record_artifact(artifacts, client_path, "current_client_elf",
                        status="not_rehashable", sha256=current_client_sha)
    runtime_state.setdefault("client_binary_states", set()).add(client_state)
    runtime_state.setdefault("client_binary_retained", set()).add(client_retained)

    plan = expect_object(raw.get("plan"), "current raw plan")
    require(plan.get("name") == "oldcmp-c1", "current raw plan name mismatch")
    matrix = expect_object(plan.get("matrix"), "current raw plan matrix")
    require(matrix.get("scale") == scale, "current raw plan scale mismatch")
    require(matrix.get("concurrency") == [1], "current raw plan concurrency mismatch")
    require(matrix.get("payload_bytes") == 4096, "current raw plan payload mismatch")
    require(matrix.get("append_bytes") == 1024, "current raw plan append mismatch")
    require(set(matrix.get("operations") or []) == set(CURRENT_RAW_ACTIONS) and
            len(matrix.get("operations") or []) == len(CURRENT_RAW_ACTIONS),
            "current raw plan action coverage mismatch")

    stages = expect_list(raw.get("stages"), "current raw stages", 27)
    keys = [expect_object(stage, "current raw stage").get("key") for stage in stages]
    require(len(set(keys)) == len(keys), "current raw stage keys are not unique")
    measured = [stage for stage in stages if not stage.get("setup_only")]
    raw_actions = [str(stage.get("action")) for stage in measured]
    require(set(raw_actions) == set(CURRENT_RAW_ACTIONS) and
            len(raw_actions) == len(CURRENT_RAW_ACTIONS),
            f"current raw action coverage mismatch: {raw_actions}")
    for stage in stages:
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
    for stage in measured:
        action = normalize_current_action(str(stage.get("action")))
        require(stage.get("scale") == scale, "current raw stage scale mismatch")
        require(stage.get("operations") == scale, "current raw operations mismatch")
        require(stage.get("successes") == scale, "current raw successes mismatch")
        require(stage.get("failures") == 0, "current raw failures are nonzero")
        require(stage.get("errors") == [], "current raw stage contains errors")
        require(stage.get("bytes") == expected_bytes(action, scale),
                f"current raw {action} bytes mismatch")
        raw_metric_block(stage, f"current raw {action}")
        require(stage.get("verified_operations") ==
                expected_current_verified(action, scale),
                f"current raw {action} verified_operations mismatch")
        if action == "list":
            require(stage.get("entries") == scale,
                    "current raw list entry count mismatch")
            expect_int(stage.get("pages"), f"current raw {action}.pages", minimum=1)
        if action in ACTIONS:
            summarized_stages[action] = round_stage_from_raw(
                stage, f"current raw {action}"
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
    ports = expect_object(raw.get("ports"), "current raw ports")
    all_ports: list[int] = []
    for name in ("gateway", "auth"):
        all_ports.append(expect_int(ports.get(name), f"current ports.{name}", minimum=1))
    for name in ("meta", "data"):
        values = expect_list(ports.get(name), f"current ports.{name}", 3)
        for value in values:
            all_ports.append(expect_int(value, f"current ports.{name}", minimum=1))
    require(len(all_ports) == len(set(all_ports)), "current raw ports are not unique")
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

    work_value = raw.get("work_directory")
    require(isinstance(work_value, str) and work_value,
            "current raw work directory is missing")
    work = pathlib.Path(work_value)
    require(not work.exists(), f"current raw work directory was not removed: {work}")
    raw_work = raw.get("raw_work_directory")
    if raw_work:
        require(not pathlib.Path(raw_work).exists(),
                "current raw_work_directory was not removed")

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
            "raw aggregate input must contain exactly three rounds")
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
        require(stage.get("rounds") == 3,
                f"aggregated stage {key} lacks three rounds")
        legacy = expect_object(stage.get("legacy"), f"aggregated {key}.legacy")
        current = expect_object(stage.get("current"), f"aggregated {key}.current")
        for name, side in (("legacy", legacy), ("current", current)):
            expected_side = expected_stage[name]
            for list_key in SIDE_LIST_FIELDS:
                values = expect_list(side.get(list_key),
                                     f"{key}.{name}.{list_key}", 3)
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
                                       f"{key}.{name}.round_values", 3)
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
        require(observation.get("rounds") == 3,
                f"storage scale {scale} lacks three rounds")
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
           run_root_override: pathlib.Path | None = None) -> dict[str, Any]:
    report_file = regular_file(str(report_path), "final report")
    report, report_body, report_digest = load_json(report_file, "final report")
    artifacts: dict[tuple[str, str], dict[str, Any]] = {}
    record_artifact(artifacts, report_file, "final_report", sha256=report_digest)
    metadata = validate_final_header(report)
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
    legacy_harness = expect_sha(provenance.get("harness_go_sha256"),
                                "legacy harness SHA")
    embedded = expect_object(legacy_binary.get("embedded_provenance"),
                             "legacy embedded provenance")
    require(embedded.get("source_commit") == LEGACY_ROUND_COMMIT and
            embedded.get("source_tree") == LEGACY_ROUND_TREE and
            embedded.get("harness_sha256") == legacy_harness,
            "legacy helper embedded provenance mismatch")
    harness_path = provenance.get("harness_go_path")
    if isinstance(harness_path, str) and pathlib.Path(harness_path).is_file():
        require(sha256_file(pathlib.Path(harness_path)) == legacy_harness,
                "legacy harness source bytes do not match provenance")
        record_artifact(artifacts, pathlib.Path(harness_path),
                        "legacy_harness_source", sha256=legacy_harness)

    rounds = expect_object(report.get("rounds"), "rounds")
    require(set(rounds) == {"legacy", "current"}, "rounds must contain legacy/current")
    expected_coordinates = {(round_number, scale)
                            for round_number in ROUNDS for scale in SCALES}
    rows_by_variant: dict[str, dict[tuple[int, int], dict[str, Any]]] = {}
    runtime_state: dict[str, Any] = {}
    raw_paths: set[pathlib.Path] = set()
    for variant in ("legacy", "current"):
        rows = expect_list(rounds.get(variant), f"rounds.{variant}", 9)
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
                f"{variant} 3x3 matrix is incomplete")
        rows_by_variant[variant] = indexed

    harness_by_variant = {}
    for variant, rows in rows_by_variant.items():
        values = {row["harness_source_sha256"] for row in rows.values()}
        require(len(values) == 1, f"{variant} harness SHA is not stable")
        harness_by_variant[variant] = next(iter(values))
    require(harness_by_variant["legacy"] == legacy_harness,
            "legacy public harness SHA does not match provenance")
    current_harness = harness_by_variant["current"]
    expect_sha(current_harness, "current harness SHA")
    current_harness_path = pathlib.Path(metadata["current_source"].get("path", "")) / \
        "scripts" / "benchmark-multiwriter.py"
    if current_harness_path.is_file():
        require(sha256_file(current_harness_path) == current_harness,
                "current harness source bytes do not match the report")
        record_artifact(artifacts, current_harness_path,
                        "current_harness_source", sha256=current_harness)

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
                metadata["current_source"],
                report["current_product_binary_sha256"],
                report["current_client_binary_sha256"],
                runtime_probe,
                runtime_state,
                artifacts,
            )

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
    qualified = bool(runtime_probe)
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
        },
        "matrix": {
            "rounds": list(ROUNDS),
            "scales": list(SCALES),
            "legacy_raw_reports": 9,
            "current_raw_reports": 9,
            "aggregated_stages": len(stages),
            "storage_observations": len(storage),
        },
        "checks": {
            "runtime_probe_qualified": qualified,
            "final_and_raw_success": True,
            "alternating_pair_order": True,
            "action_operation_success_failure_error_bytes_verified_exact": True,
            "sampled_readback_exact": True,
            "resource_and_loopback_observation_present": True,
            "raw_artifact_hash_chain_exact": True,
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
            },
        },
        "checked_artifacts": sorted(
            artifacts.values(),
            key=lambda item: (item["kind"], item["path"]),
        ),
        "metrics": metrics,
        "limitations": [
            "This verifier does not rerun the workload and cannot recreate a deleted client ELF.",
            "Loopback network observations are host-wide counters, not application payload throughput.",
            "The legacy full-volume and current three-Data-root disk scopes are incomparable.",
            "Producer output does not publish per-round or aggregate failures/errors fields; "
            "the verifier validates zero failures and empty errors in every raw measured stage, "
            "and compares those public fields only when present.",
            "Numeric values, round_values, medians, ratios, resources and storage medians are "
            "rebuilt from the 18 raw reports; descriptive scope/reason strings are not data.",
            "Formal 3x3 results do not establish RAID/EC, power-loss, cross-host or causal scaling claims.",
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
        description="Independently verify the formal CompactFS 3x3 comparison report"
    )
    parser.add_argument("--report", required=True, type=pathlib.Path,
                        help="final compare-formal-3x3.json")
    parser.add_argument("--run-root", type=pathlib.Path,
                        help="require this existing evidence root to match report.run_root")
    parser.add_argument("--json-output", "--output", dest="json_output",
                        type=pathlib.Path,
                        help="atomically write deterministic verification JSON to a new file")
    parser.add_argument("--force", action="store_true",
                        help="atomically replace an existing --json-output file")
    parser.add_argument("--skip-runtime-probe", action="store_true",
                        help="skip live PID/port/mount checks (unit tests only)")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    output_path: pathlib.Path | None = None
    output_ready = False
    exit_code = 0
    try:
        output_path = validate_output_target(args.json_output, args.force)
        output_ready = True
        result = verify(
            args.report,
            runtime_probe=not args.skip_runtime_probe,
            run_root_override=args.run_root,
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
