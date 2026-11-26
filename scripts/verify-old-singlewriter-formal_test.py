#!/usr/bin/env python3
"""No-cluster tests for the independent formal comparison verifier."""

import copy
import contextlib
import datetime
import hashlib
import importlib.util
import io
import json
import os
import pathlib
import subprocess
import tempfile
import unittest

MODULE_PATH = pathlib.Path(__file__).with_name("verify-old-singlewriter-formal.py")
SPEC = importlib.util.spec_from_file_location("formal_verifier", MODULE_PATH)
VERIFIER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(VERIFIER)

CURRENT_COMMIT = "a" * 40
CURRENT_TREE = "b" * 40
FAKE_HARNESS = "c" * 64
LEGACY_HARNESS = "d" * 64
CLIENT_FIXTURE_BODY = b"current client fixture ELF\n"
CLIENT_SHA = hashlib.sha256(CLIENT_FIXTURE_BODY).hexdigest()
CURRENT_SOURCE_PATH = ""
LEGACY_SOURCE_PATH = ""
CURRENT_CLIENT_SOURCE_SHA = "f" * 64
PAIR_TIMESTAMPS = {}
FIRST_STRUCTURAL_CHILD = "0" * 40
# Independent fixture expectation.  Do not derive this from the verifier's
# production constant: a stale verifier plan must make this fixture fail.
FORMAL_STAGE_SEQUENCE = (
    ("seed-warmup-meta", "seed_meta", True, 64),
    ("warmup-lookup", "lookup", True, 64),
    ("warmup-stat", "stat", True, 64),
    ("warmup-open", "open", True, 64),
    ("warmup-list", "list", True, 64),
    ("cleanup-warmup-meta", "delete", True, 64),
    ("seed-warmup-data", "seed_data", True, 64),
    ("warmup-randomread", "random_read", True, 64),
    ("warmup-randomwrite", "random_write", True, 64),
    ("cleanup-warmup-data", "delete", True, 64),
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


def write_bytes(path, body):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(body)
    return path


def write_json(path, value):
    body = (json.dumps(value, indent=2, sort_keys=True) + "\n").encode()
    write_bytes(path, body)
    return hashlib.sha256(body).hexdigest()


def run_git(repo, *args):
    environment = dict(os.environ)
    environment.update({
        "GIT_AUTHOR_NAME": "fixture",
        "GIT_AUTHOR_EMAIL": "fixture@example.invalid",
        "GIT_COMMITTER_NAME": "fixture",
        "GIT_COMMITTER_EMAIL": "fixture@example.invalid",
    })
    return subprocess.run(
        ["git", "-C", str(repo), "--no-optional-locks", *args],
        check=True, capture_output=True, text=True, env=environment,
    ).stdout.strip()


def set_nested(value, path, replacement):
    target = value
    for part in path[:-1]:
        target = target[part]
    target[path[-1]] = replacement


def delete_nested(value, path):
    target = value
    for part in path[:-1]:
        target = target[part]
    del target[path[-1]]


def leaf_paths(value, prefix=()):
    if isinstance(value, dict):
        for key, child in value.items():
            yield from leaf_paths(child, prefix + (key,))
    elif isinstance(value, list):
        for index, child in enumerate(value):
            yield from leaf_paths(child, prefix + (index,))
    else:
        yield prefix


def container_paths(value, prefix=()):
    if isinstance(value, dict):
        if prefix:
            yield prefix
        for key, child in value.items():
            yield from container_paths(child, prefix + (key,))
    elif isinstance(value, list):
        if prefix:
            yield prefix
        for index, child in enumerate(value):
            yield from container_paths(child, prefix + (index,))


def iso_ns(value):
    seconds, nanoseconds = divmod(value, 1_000_000_000)
    prefix = datetime.datetime.fromtimestamp(
        seconds, tz=datetime.timezone.utc
    ).strftime("%Y-%m-%dT%H:%M:%S")
    return f"{prefix}.{nanoseconds:09d}Z"


def prepare_git_sources(root):
    """Create one git repository, then a detached worktree for legacy."""
    global CURRENT_COMMIT, CURRENT_TREE, FAKE_HARNESS, LEGACY_HARNESS
    global CURRENT_SOURCE_PATH, LEGACY_SOURCE_PATH, CURRENT_CLIENT_SOURCE_SHA
    global PAIR_TIMESTAMPS, FIRST_STRUCTURAL_CHILD

    repo = root / "current-source"
    repo.mkdir(parents=True)
    run_git(repo, "init", "-q")
    write_bytes(repo / "README.md", b"legacy fixture\n")
    run_git(repo, "add", "README.md")
    run_git(repo, "commit", "-q", "-m", "legacy fixture")
    legacy_commit = run_git(repo, "rev-parse", "HEAD")
    legacy_tree = run_git(repo, "rev-parse", "HEAD^{tree}")

    write_bytes(
        repo / "fs" / "cluster" / "AGENTS.md",
        b"# cluster fixture\n",
    )
    run_git(repo, "add", "fs/cluster/AGENTS.md")
    run_git(repo, "commit", "-q", "-m", "first distributed shell fixture")
    first_structural_child = run_git(repo, "rev-parse", "HEAD")

    harness = write_bytes(
        repo / "scripts" / "benchmark-multiwriter.py",
        b"#!/usr/bin/env python3\n# oldcmp current harness fixture\n",
    )
    client_source = write_bytes(
        repo / "scripts" / "benchmark-multiwriter-client.go",
        b"package main\n// sync_reopen fixture\n",
    )
    legacy_harness = write_bytes(
        repo / "scripts" / "benchmark-singlewriter.go",
        b"package main\n// legacy harness fixture\n",
    )
    write_bytes(
        repo / "scripts" / "compare-old-singlewriter.py",
        b"#!/usr/bin/env python3\n# coordinator fixture\n",
    )
    run_git(repo, "add", "scripts")
    run_git(repo, "commit", "-q", "-m", "current fixture")
    current_commit = run_git(repo, "rev-parse", "HEAD")
    current_tree = run_git(repo, "rev-parse", "HEAD^{tree}")
    run_git(repo, "checkout", "-q", "--detach", current_commit)

    legacy_path = root / "legacy-source"
    run_git(repo, "worktree", "add", "-q", "--detach",
            str(legacy_path), legacy_commit)

    CURRENT_COMMIT = current_commit
    CURRENT_TREE = current_tree
    FAKE_HARNESS = hashlib.sha256(harness.read_bytes()).hexdigest()
    LEGACY_HARNESS = hashlib.sha256(legacy_harness.read_bytes()).hexdigest()
    CURRENT_CLIENT_SOURCE_SHA = hashlib.sha256(client_source.read_bytes()).hexdigest()
    CURRENT_SOURCE_PATH = str(repo)
    LEGACY_SOURCE_PATH = str(legacy_path)
    FIRST_STRUCTURAL_CHILD = first_structural_child

    base = 1_770_000_000 * 1_000_000_000
    PAIR_TIMESTAMPS = {}
    for round_number in VERIFIER.ROUNDS:
        round_base = base + (round_number - 1) * 10 * 3600 * 1_000_000_000
        for scale_index, scale in enumerate(VERIFIER.SCALES):
            order = VERIFIER.expected_order(round_number, scale_index)
            for position, variant in enumerate(order):
                slot = scale_index * 2 + position
                start = round_base + slot * 3600 * 1_000_000_000
                finish = start + 30 * 60 * 1_000_000_000
                PAIR_TIMESTAMPS[(variant, round_number, scale)] = (
                    iso_ns(start), iso_ns(finish)
                )
    return {
        "repo": repo,
        "legacy_path": legacy_path,
        "legacy_commit": legacy_commit,
        "legacy_tree": legacy_tree,
        "current_commit": current_commit,
        "current_tree": current_tree,
    }



def side_metrics(actions, scale, variant):
    if variant == "legacy":
        return {
            "ops_per_second": 10.0,
            "MiB_per_second": 1.0 if VERIFIER.expected_bytes(actions, scale) else 0.0,
            "p50_us": 10.0,
            "p95_us": 20.0,
            "p99_us": 30.0,
        }
    return {
        "ops_per_second": 20.0,
        "MiB_per_second": 0.5 if VERIFIER.expected_bytes(actions, scale) else 0.0,
        "p50_us": 20.0,
        "p95_us": 40.0,
        "p99_us": 60.0,
    }


def public_stage(action, scale):
    legacy = side_metrics(action, scale, "legacy")
    current = side_metrics(action, scale, "current")
    return {
        "action": action,
        "scale": scale,
        "operations": scale,
        "successes": scale,
        "bytes": VERIFIER.expected_bytes(action, scale),
        "ops_per_second": legacy["ops_per_second"],
        "MiB_per_second": legacy["MiB_per_second"],
        "p50_us": legacy["p50_us"],
        "p95_us": legacy["p95_us"],
        "p99_us": legacy["p99_us"],
        "_current": current,
    }


def current_resource():
    network = {
        "status": "observed",
        "interface": "lo",
        "rx_bytes": 100,
        "tx_bytes": 100,
        "rx_packets": 2,
        "tx_packets": 2,
        "rx_MiB_per_second": 0.1,
        "tx_MiB_per_second": 0.1,
        "elapsed_seconds": 1.0,
    }
    return {
        "cpu_seconds": 1.0,
        "read_bytes": 1,
        "rss_peak_sum_bytes": 1024,
        "write_bytes": 1,
        "rchar": 1,
        "wchar": 1,
        "sampled_processes": 9,
        "sample_interval_ms": 200,
        "network_interface": network,
    }


def writer_go():
    return {
        "cpu_seconds": 0.1,
        "gc_pause_ns": 0,
        "num_gc": 0,
        "max_rss_bytes_sum": 1024,
        "heap_alloc_bytes_sum": 1024,
        "heap_sys_bytes_sum": 2048,
    }


def metrics(action, scale, variant):
    value = side_metrics(action, scale, variant)
    if variant == "legacy":
        for metric in ("p50", "p95", "p99"):
            value[f"{metric}_ns"] = int(value.pop(f"{metric}_us") * 1000)
    value.update({
        "action": action,
        "scale": scale,
        "operations": scale,
        "successes": scale,
        "concurrency": 1,
        "failures": 0,
        "errors": [],
        "bytes": VERIFIER.expected_bytes(action, scale),
        "confirmation_boundary": "fixture",
        "percentile_method": "fixture",
    })
    if variant == "current":
        value["verified_operations"] = VERIFIER.expected_current_verified(action, scale)
        value["resources"] = current_resource()
        value["writer_go"] = writer_go()
    else:
        value["verified_operations"] = VERIFIER.expected_legacy_verified(action, scale)
        value["resources"] = None
        value["writer_go"] = None
    if action == "list":
        value["list_entries"] = scale
        if variant == "legacy":
            value["list_pages"] = 4
        else:
            value["entries"] = scale
            value["pages"] = 4
    if action == "random_read" and variant == "legacy":
        value["verification"] = f"{scale}/{scale} full-payload byte comparisons"
    return value


def current_raw(scale, round_number, report_path, summary_path, manifest_path,
                product_path):
    stages = []
    for key_template, action, setup_only, stage_scale in FORMAL_STAGE_SEQUENCE:
        scale_value = scale if stage_scale == "scale" else stage_scale
        metric_action = ("create" if action == "seed_meta" else
                         "write" if action == "seed_data" else
                         VERIFIER.normalize_current_action(action))
        stage = metrics(metric_action, scale_value, "current")
        stage.update({
            "key": key_template.format(scale=scale),
            "action": action,
            # All stages in one raw report record the outer plan scale; warmup
            # stages differ only in their operation count.
            "scale": scale,
            "setup_only": setup_only,
        })
        if action == "seed_meta":
            stage["bytes"] = 0
            stage["verified_operations"] = 0
        if action == "delete" and setup_only:
            stage["bytes"] = 0
        stages.append(stage)
    ports = {
        "gateway": 41000 + scale % 1000,
        "auth": 42000 + scale % 1000,
        "meta": [43000 + scale % 1000 + i for i in range(3)],
        "data": [44000 + scale % 1000 + i for i in range(3)],
    }
    configuration = {
        "gateway": {
            "count": 1,
            "listen": f"127.0.0.1:{ports['gateway']}",
            "region": "benchmark",
        },
        "auth": {
            "count": 1,
            "independent_process": True,
            "listen": f"127.0.0.1:{ports['auth']}",
            "raft_members_seen_in_generated_config": 1,
        },
        "meta": {
            "count": 3,
            "raft_voters": 3,
            "voter_weights": [1, 1, 1],
            "election_priorities": [100, 80, 60],
            "listen": [f"127.0.0.1:{port}" for port in ports["meta"]],
            "metadata_engine": "bbolt",
            "authority_directory": "independent per Meta",
            "maintenance_interval": "0",
        },
        "data": {
            "count": 3,
            "replication_factor": 3,
            "backend": "independent Local object directories",
            "listen": [f"127.0.0.1:{port}" for port in ports["data"]],
            "heartbeat": "2s",
        },
        "network_observation": {
            "interface": "lo",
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
        "go_gc_metrics": (
            "writer runtime.MemStats; server Go GC has no benchmark-facing "
            "runtime endpoint"
        ),
    }
    work_root = report_path.parent / "work"
    work_root.mkdir(parents=True, exist_ok=True)
    work = work_root / "cpfs-multiwriter-benchmark-fixture"
    started_utc, finished_utc = PAIR_TIMESTAMPS[("current", round_number, scale)]
    servers = []
    for index, name in enumerate(("gateway", "auth", "meta-1", "meta-2", "meta-3",
                                  "data-1", "data-2", "data-3")):
        servers.append({"name": name, "pid": 10000 + index,
                        "pgid": 10000 + index, "starttime": 20000 + index})
    report = {
        "success": True,
        "error": None,
        "profile": "oldcmp",
        "started_utc": started_utc,
        "finished_utc": finished_utc,
        "object_limit": {
            "maximum_per_domain": 1_000_000,
            "max_measured_operations_per_stage": scale,
            "max_requested_operations_per_stage": scale,
        },
        "writer_processes_started": 27,
        "artifact_contract": {
            "report": str(report_path),
            "summary": str(summary_path),
            "size_sha256_manifest": str(manifest_path),
            "manifest": str(manifest_path),
            "paths_distinct": True,
            "overwrite_requires_explicit_flag": True,
            "note": "fixture artifact chain",
        },
        "configuration": configuration,
        "environment": {
            "git_commit": CURRENT_COMMIT,
            "git_status_clean": True,
            "source_root": CURRENT_SOURCE_PATH,
            "binary_built_by_runner": True,
            "binary_sha256": hashlib.sha256(product_path.read_bytes()).hexdigest(),
            "client_sha256": CLIENT_SHA,
            "client_source_sha256": CURRENT_CLIENT_SOURCE_SHA,
            "harness_sha256": FAKE_HARNESS,
            "tracked_harness_sha256": FAKE_HARNESS,
            "harness_tracked": True,
            "binary": str(product_path),
            "client": str(work / "compactfs-multiwriter-client"),
            "work_root": str(work_root),
            "codec": "raw",
            "pprof": {"enabled": False},
        },
        "plan": {
            "name": "oldcmp-c1",
            "matrix": {
                "scale": scale,
                "concurrency": [1],
                "operations": list(VERIFIER.CURRENT_PLAN_ACTIONS),
                "payload_bytes": 4096,
                "append_bytes": 1024,
            },
        },
        "stages": stages,
        "usage_checkpoints": [{
            "label": f"oldcmp-c1-n{scale}-legacy-equivalent",
            "objects": 1,
            "apparent_bytes": 1,
            "allocated_bytes": 1,
            "logical_write_bytes_at_checkpoint": 4096,
        }],
        "ports": ports,
        "server_processes": servers,
        "cleanup": {
            "owned_processes": 35,
            "startup_processes": 8,
            "writer_processes": 27,
            "still_running_owned": [],
        },
        "cleanup_errors": [],
        "work_directory": str(work),
        "rf3_verification": {
            "status": "not_run",
            "dataset_coverage_complete": False,
        },
    }
    report_digest = write_json(report_path, report)
    summary = {
        "success": True,
        "profile": "oldcmp",
        "report_artifact": {
            "path": str(report_path),
            "bytes": report_path.stat().st_size,
            "sha256": report_digest,
        },
        "artifact_manifest_path": str(manifest_path),
    }
    summary_digest = write_json(summary_path, summary)
    manifest = {
        "version": 1,
        "report": {
            "path": str(report_path),
            "bytes": report_path.stat().st_size,
            "sha256": report_digest,
        },
        "summary": {
            "path": str(summary_path),
            "bytes": summary_path.stat().st_size,
            "sha256": summary_digest,
        },
    }
    manifest_digest = write_json(manifest_path, manifest)
    return {
        "report_path": report_path,
        "report_sha256": report_digest,
        "summary_path": summary_path,
        "summary_sha256": summary_digest,
        "manifest_path": manifest_path,
        "manifest_sha256": manifest_digest,
        "environment": report["environment"],
    }


def legacy_raw(scale, round_number, report_path, helper_path):
    stages = []
    for action in VERIFIER.LEGACY_ACTIONS:
        stage = metrics(action, scale, "legacy")
        stage["key"] = f"{action}-n{scale}-c1"
        stages.append(stage)
    verify_empty = metrics("create", 1, "legacy")
    verify_empty.update({"key": "verifyempty-setup-n1", "action": "verify_empty",
                         "scale": 1, "operations": 1, "successes": 1,
                         "setup_only": True, "bytes": 0})
    stages.append(verify_empty)
    seed = metrics("write", scale, "legacy")
    seed.update({"key": f"seeddata-setup-n{scale}", "action": "seed_data",
                 "setup_only": True})
    stages.append(seed)
    count = VERIFIER.sample_count(scale)
    for _ in range(3):
        sample = copy.deepcopy(seed)
        sample.update({"key": f"verifysamples-setup-n{scale}",
                       "action": "verify_samples", "operations": count,
                       "successes": count, "verified_operations": count, "bytes": 0,
                       "verification": f"{count} sampled payloads"})
        stages.append(sample)
    report = {
        "success": True,
        "errors": [],
        "started_utc": PAIR_TIMESTAMPS[("legacy", round_number, scale)][0],
        "finished_utc": PAIR_TIMESTAMPS[("legacy", round_number, scale)][1],
        "variant": f"legacy-{VERIFIER.LEGACY_ROUND_COMMIT[:12]}",
        "source_commit": VERIFIER.LEGACY_ROUND_COMMIT,
        "build_source_commit": VERIFIER.LEGACY_ROUND_COMMIT,
        "build_source_tree": VERIFIER.LEGACY_ROUND_TREE,
        "build_variant": f"legacy-{VERIFIER.LEGACY_ROUND_COMMIT[:12]}",
        "build_provenance": "fixture linker injection",
        "harness_sha256": LEGACY_HARNESS,
        "build_harness_sha256": LEGACY_HARNESS,
        "verify_every": 64,
        "files": scale,
        "payload_bytes": 4096,
        "append_bytes": 1024,
        "chunk_size": 1 << 20,
        "directory_page_size": 256,
        "workers": 1,
        "sync_backend": True,
        "codec": "raw",
        "metadata_engine": "bbolt",
        "command_line": [str(helper_path), "-root",
                         str(report_path.parent / "volume"),
                         "-files", str(scale)],
        "root": str(report_path.parent / "volume"),
        "stages": stages,
        "disk_usage": {
            "allocated_bytes": 4096,
            "apparent_bytes": 4096,
            "directories": 1,
            "regular_files": scale,
        },
    }
    digest = write_json(report_path, report)
    return {"report_path": report_path, "report_sha256": digest}


def aggregate_stage(action, scale):
    round_count = len(VERIFIER.ROUNDS)
    legacy_median = side_metrics(action, scale, "legacy")
    current_median = side_metrics(action, scale, "current")
    legacy = {
        "operations": [scale] * round_count,
        "successes": [scale] * round_count,
        "bytes": [VERIFIER.expected_bytes(action, scale)] * round_count,
        "entries": [scale if action == "list" else 0] * round_count,
        "verified_operations": [VERIFIER.expected_legacy_verified(action, scale)] * round_count,
        "median": legacy_median,
        "round_values": [copy.deepcopy(legacy_median) for _ in range(round_count)],
        "pages": [4 if action == "list" else 0] * round_count,
        "confirmation_boundary": "fixture",
        "percentile_method": "fixture",
    }
    current = {
        "operations": [scale] * round_count,
        "successes": [scale] * round_count,
        "bytes": [VERIFIER.expected_bytes(action, scale)] * round_count,
        "entries": [scale if action == "list" else 0] * round_count,
        "verified_operations": [VERIFIER.expected_current_verified(action, scale)] * round_count,
        "median": current_median,
        "round_values": [copy.deepcopy(current_median) for _ in range(round_count)],
        "pages": [4 if action == "list" else 0] * round_count,
        "confirmation_boundary": "fixture",
        "percentile_method": "fixture",
        "resource_observation": {
            "live_process_cpu_seconds": 1.0,
            "live_process_read_bytes": 1.0,
            "live_process_rss_peak_sum_bytes": 1024.0,
            "live_process_write_bytes": 1.0,
            "writer_go_cpu_seconds": 0.1,
            "writer_go_gc_pause_ns": 0.0,
            "writer_go_num_gc": 0.0,
            "writer_go_rss_peak_sum_bytes": 1024.0,
        },
    }
    if action == "list":
        legacy["pages"] = [4] * round_count
        current["pages"] = [4] * round_count
    comparison = {}
    for metric, numerator, denominator in (
        ("ops_per_second", "ops_per_second", "ops_per_second"),
        ("MiB_per_second", "MiB_per_second", "MiB_per_second"),
        ("p50_latency", "p50_us", "p50_us"),
        ("p95_latency", "p95_us", "p95_us"),
        ("p99_latency", "p99_us", "p99_us"),
    ):
        denominator_value = legacy_median[denominator]
        comparison[metric] = (current_median[numerator] / denominator_value
                              if denominator_value else None)
    return {
        "action": action,
        "scale": scale,
        "rounds": round_count,
        "legacy": legacy,
        "current": current,
        "current_over_legacy": comparison,
    }


def public_stage_from_raw(raw, action):
    matches = []
    for stage in raw["stages"]:
        if stage.get("setup_only"):
            continue
        normalized = (VERIFIER.normalize_current_action(str(stage.get("action")))
                      if raw.get("profile") == "oldcmp" else stage.get("action"))
        if normalized == action:
            matches.append(stage)
    assert len(matches) == 1, (action, len(matches))
    stage = matches[0]
    latencies = {}
    for metric in ("p50", "p95", "p99"):
        value = stage.get(f"{metric}_us")
        if value is None:
            value = float(stage[f"{metric}_ns"]) / 1000.0
        latencies[f"{metric}_us"] = value
    return {
        "operations": stage["operations"],
        "successes": stage["successes"],
        "bytes": stage["bytes"],
        "ops_per_second": stage["ops_per_second"],
        "MiB_per_second": stage["MiB_per_second"],
        **latencies,
        "entries": stage.get("entries", stage.get("list_entries", 0)) or 0,
        "pages": stage.get("pages", stage.get("list_pages", 0)) or 0,
        "verified_operations": stage.get("verified_operations", 0) or 0,
        "verification": stage.get("verification"),
        "confirmation_boundary": stage.get("confirmation_boundary"),
        "percentile_method": stage.get("percentile_method"),
        "resources": stage.get("resources"),
        "writer_go": stage.get("writer_go"),
    }


def public_row(variant, round_number, scale, source, raw,
               helper_sha, product_sha):
    raw_report = json.loads(pathlib.Path(raw["report_path"]).read_text())
    stages = [
        {
            "action": action,
            "scale": scale,
            **public_stage_from_raw(raw_report, action),
        }
        for action in VERIFIER.ACTIONS
    ]
    row = {
        "variant": variant,
        "round": round_number,
        "scale": scale,
        "success": True,
        "binary_source_commit": source["commit"],
        "binary_source_tree": source["tree"],
        "harness_source_sha256": helper_sha,
        "report_path": str(raw["report_path"]),
        "report_sha256": raw["report_sha256"],
        "stages": stages,
    }
    if variant == "legacy":
        count = VERIFIER.sample_count(scale)
        row.update({
            "binary_sha256": product_sha,
            "client_binary_sha256": None,
            "process_cpu_seconds": 1.0,
            "process_max_rss_bytes": 4096,
            "process_gc": {"num_gc": 1, "pause_total_ns": 1},
            "sample_verification": {
                "stage_count": 3,
                "operations": 3 * count,
                "successes": 3 * count,
                "verified_operations": 3 * count,
                "verification": [f"{count} sampled payloads"] * 3,
            },
            "disk_usage": copy.deepcopy(raw_report["disk_usage"]),
        })
    else:
        checkpoint = next(
            item for item in raw_report["usage_checkpoints"]
            if item["label"] == f"oldcmp-c1-n{scale}-legacy-equivalent"
        )
        retained_client = (pathlib.Path(raw["report_path"]).parent /
                           "bin" / "compactfs-multiwriter-client")
        row.update({
            "binary_sha256": product_sha,
            "client_binary_sha256": CLIENT_SHA,
            "client_binary_path": str(retained_client),
            "client_binary_retained_sha256": CLIENT_SHA,
            "summary_path": str(raw["summary_path"]),
            "summary_sha256": raw["summary_sha256"],
            "manifest_path": str(raw["manifest_path"]),
            "manifest_sha256": raw["manifest_sha256"],
            "sample_verification": None,
            "disk_usage": {
                "checkpoint_label": checkpoint["label"],
                "objects": checkpoint["objects"],
                "apparent_bytes": checkpoint["apparent_bytes"],
                "allocated_bytes": checkpoint["allocated_bytes"],
                "logical_write_bytes_at_checkpoint":
                    checkpoint["logical_write_bytes_at_checkpoint"],
                "scope": (
                    "sum of three RF3 Data object roots after metadata and mutable-name "
                    "removal, while the data and newly-written generations and retained "
                    "immutable versions remain; does not include Meta bbolt/WAL or "
                    "backend inventory files"
                ),
            },
        })
    return row


def build_fixture(root):
    run_root = root / "run"
    run_root.mkdir()
    helper = write_bytes(root / "compactfs-legacy-singlewriter", b"legacy-elf")
    helper_sha = hashlib.sha256(helper.read_bytes()).hexdigest()
    product = write_bytes(root / "compactfs-current", b"product-fixture-elf\n")
    product_sha = hashlib.sha256(product.read_bytes()).hexdigest()
    legacy_source = {
        "commit": VERIFIER.LEGACY_ROUND_COMMIT,
        "tree": VERIFIER.LEGACY_ROUND_TREE,
        "detached": True,
        "status_clean": True,
        "path": LEGACY_SOURCE_PATH,
    }
    current_source = {
        "commit": CURRENT_COMMIT,
        "tree": CURRENT_TREE,
        "detached": True,
        "status_clean": True,
        "path": CURRENT_SOURCE_PATH,
    }
    raw_by_variant = {"legacy": {}, "current": {}}
    for round_number in VERIFIER.ROUNDS:
        for scale in VERIFIER.SCALES:
            legacy_dir = run_root / "rounds" / f"r{round_number}" / f"legacy-n{scale}"
            legacy_dir.mkdir(parents=True)
            raw_by_variant["legacy"][(round_number, scale)] = legacy_raw(
                scale, round_number, legacy_dir / "report.json", helper
            )
            current_dir = run_root / "rounds" / f"r{round_number}" / f"current-n{scale}"
            current_dir.mkdir(parents=True)
            slot_product = write_bytes(current_dir / "bin" / "compactfs",
                                       product.read_bytes())
            write_bytes(current_dir / "bin" / "compactfs-multiwriter-client",
                        CLIENT_FIXTURE_BODY)
            raw_by_variant["current"][(round_number, scale)] = current_raw(
                scale,
                round_number,
                current_dir / "report.json",
                current_dir / "summary.json",
                current_dir / "summary.json.artifacts.json",
                slot_product,
            )
    aggregated = {
        (action, scale): aggregate_stage(action, scale)
        for action in VERIFIER.ACTIONS for scale in VERIFIER.SCALES
    }
    pair_order = []
    for round_number in VERIFIER.ROUNDS:
        for index, scale in enumerate(VERIFIER.SCALES):
            pair_order.append({
                "round": round_number,
                "scale": scale,
                "order": VERIFIER.expected_order(round_number, index),
            })
    rows = {"legacy": [], "current": []}
    for round_number in VERIFIER.ROUNDS:
        for scale in VERIFIER.SCALES:
            rows["legacy"].append(public_row(
                "legacy", round_number, scale, legacy_source,
                raw_by_variant["legacy"][(round_number, scale)],
                LEGACY_HARNESS, helper_sha,
            ))
            rows["current"].append(public_row(
                "current", round_number, scale, current_source,
                raw_by_variant["current"][(round_number, scale)],
                FAKE_HARNESS, product_sha,
            ))
    storage = []
    for scale in VERIFIER.SCALES:
        storage.append({
            "scale": scale,
            "rounds": len(VERIFIER.ROUNDS),
            "ratio_suppressed": True,
            "legacy_full_volume": {
                "allocated_bytes": 4096, "apparent_bytes": 4096,
                "directories": 1, "regular_files": scale,
            },
            "current_data_backends": {
                "allocated_bytes": 1, "apparent_bytes": 1, "objects": 1,
            },
        })
    final_path = root / "compare.json"
    coordinator_path = (pathlib.Path(CURRENT_SOURCE_PATH) / "scripts" /
                        "compare-old-singlewriter.py")
    coordinator_argv = [
        str(coordinator_path),
        "--legacy-source", LEGACY_SOURCE_PATH,
        "--current-source", CURRENT_SOURCE_PATH,
        "--legacy-commit", VERIFIER.LEGACY_ROUND_COMMIT,
        "--work-root", str(root),
        "--output", str(final_path),
        "--rounds", str(len(VERIFIER.ROUNDS)),
        "--scales", ",".join(str(value) for value in VERIFIER.SCALES),
        "--payload-bytes", "4096",
        "--append-bytes", "1024",
        "--verify-every", "64",
        "--gomaxprocs", "2",
        "--gogc", "200",
        "--execute",
    ]
    final = {
        "version": 1,
        "kind": VERIFIER.FINAL_KIND,
        "success": True,
        "status": "pass",
        "errors": [],
        "started_utc": "2026-01-01T00:00:00Z",
        "finished_utc": "2026-01-01T00:00:01Z",
        "wall_seconds": 1.0,
        "run_root": str(run_root),
        "configuration": {
            "rounds": len(VERIFIER.ROUNDS),
            "scales": list(VERIFIER.SCALES),
            "payload_bytes": 4096,
            "append_bytes": 1024,
            "verify_every": 64,
            "directory_page_size": 256,
            "current_engine": {
                "metadata": "bbolt",
                "codec": "raw",
                "chunk_bytes": 1 << 20,
                "meta_processes": 3,
                "data_processes": 3,
                "writer_processes_per_stage": 1,
                "sync_mode": "backend",
                "read_cache_bytes": 0,
                "writeback": False,
            },
            "legacy_engine": {
                "metadata": "bbolt",
                "codec": "raw",
                "chunk_bytes": 1 << 20,
                "workers": 1,
                "write_queue": 64,
                "sync_backend": True,
                "read_cache_bytes": 0,
            },
            "alternation": (
                "variant order flips by round and scale; each variant uses a fresh "
                "volume and current cluster"
            ),
        },
        "environment": {
            "gomaxprocs": 2,
            "gogc": 200,
            "work_root": str(root),
            "work_root_filesystem": "xfs",
        },
        "legacy_source": legacy_source,
        "current_source": current_source,
        "provenance": {
            "legacy_is_ancestor": True,
            "legacy_has_fs_cluster": False,
            "first_child_parent": VERIFIER.LEGACY_ROUND_COMMIT,
            "first_structural_child": FIRST_STRUCTURAL_CHILD,
            "first_child_introduces_fs_cluster": True,
            "harness_go_sha256": LEGACY_HARNESS,
            "harness_go_path": str(pathlib.Path(CURRENT_SOURCE_PATH) /
                                   "scripts" / "benchmark-singlewriter.go"),
            "current_benchmark_sha256": FAKE_HARNESS,
            "current_client_sha256": CURRENT_CLIENT_SOURCE_SHA,
            "coordinator_path": str(coordinator_path),
            "coordinator_sha256": hashlib.sha256(
                coordinator_path.read_bytes()
            ).hexdigest(),
            "coordinator_cwd": str(root),
            "coordinator_argv": coordinator_argv,
        },
        "legacy_binary": {
            "path": str(helper),
            "sha256": helper_sha,
            "source_commit": VERIFIER.LEGACY_ROUND_COMMIT,
            "source_tree": VERIFIER.LEGACY_ROUND_TREE,
            "embedded_provenance": {
                "source_commit": VERIFIER.LEGACY_ROUND_COMMIT,
                "source_tree": VERIFIER.LEGACY_ROUND_TREE,
                "harness_sha256": LEGACY_HARNESS,
            },
        },
        "current_product_binary_sha256": product_sha,
        "current_client_binary_sha256": CLIENT_SHA,
        "pair_order": pair_order,
        "rounds": rows,
        "stages": [aggregated[(action, scale)]
                   for action in VERIFIER.ACTIONS for scale in VERIFIER.SCALES],
        "storage_observation": storage,
        "correctness": [f"fixture correctness {index}" for index in range(10)],
    }
    write_json(final_path, final)
    return final_path, final


class FixtureTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self.temporary.name)
        self.sources = prepare_git_sources(self.root / "sources")
        self.original_constants = (
            VERIFIER.CURRENT_FORMAL_COMMIT,
            VERIFIER.CURRENT_FORMAL_TREE,
            VERIFIER.LEGACY_ROUND_COMMIT,
            VERIFIER.LEGACY_ROUND_TREE,
        )
        VERIFIER.CURRENT_FORMAL_COMMIT = CURRENT_COMMIT
        VERIFIER.CURRENT_FORMAL_TREE = CURRENT_TREE
        VERIFIER.LEGACY_ROUND_COMMIT = self.sources["legacy_commit"]
        VERIFIER.LEGACY_ROUND_TREE = self.sources["legacy_tree"]
        self.final_path, self.report = build_fixture(self.root)

    def tearDown(self):
        (VERIFIER.CURRENT_FORMAL_COMMIT,
         VERIFIER.CURRENT_FORMAL_TREE,
         VERIFIER.LEGACY_ROUND_COMMIT,
         VERIFIER.LEGACY_ROUND_TREE) = self.original_constants
        self.temporary.cleanup()

    def verify(self, *, keep_current_work=False, report_path=None):
        originals = (VERIFIER.listening_tcp_ports, VERIFIER.process_alive,
                     VERIFIER.residual_process_args, VERIFIER.mount_contains)
        try:
            VERIFIER.listening_tcp_ports = lambda: set()
            VERIFIER.process_alive = lambda pid, starttime: False
            VERIFIER.residual_process_args = lambda run_root: []
            VERIFIER.mount_contains = lambda path: False
            return VERIFIER.verify(
                report_path or self.final_path,
                runtime_probe=True,
                keep_current_work=keep_current_work,
            )
        finally:
            (VERIFIER.listening_tcp_ports, VERIFIER.process_alive,
             VERIFIER.residual_process_args, VERIFIER.mount_contains) = originals

    def write_final(self, report):
        path = self.root / "mutated.json"
        argv = report.get("provenance", {}).get("coordinator_argv")
        if isinstance(argv, list) and "--output" in argv:
            argv[argv.index("--output") + 1] = str(path)
        write_json(path, report)

    def write_current_raw_chain(self, row, raw):
        raw_path = pathlib.Path(row["report_path"])
        digest = write_json(raw_path, raw)
        summary_path = pathlib.Path(row["summary_path"])
        summary = json.loads(summary_path.read_text())
        summary["report_artifact"].update({"bytes": raw_path.stat().st_size,
                                           "sha256": digest})
        summary_digest = write_json(summary_path, summary)
        manifest_path = pathlib.Path(row["manifest_path"])
        manifest = json.loads(manifest_path.read_text())
        manifest["report"].update({"bytes": raw_path.stat().st_size, "sha256": digest})
        manifest["summary"].update({"bytes": summary_path.stat().st_size,
                                    "sha256": summary_digest})
        manifest_digest = write_json(manifest_path, manifest)
        row.update({"report_sha256": digest, "summary_sha256": summary_digest,
                    "manifest_sha256": manifest_digest})
        return raw_path, digest, summary_path, summary_digest, \
            manifest_path, manifest_digest

    def mutate_current_raw(self, index, mutator):
        report = copy.deepcopy(self.report)
        row = report["rounds"]["current"][index]
        raw_path = pathlib.Path(row["report_path"])
        raw = json.loads(raw_path.read_text())
        mutator(raw)
        self.write_current_raw_chain(row, raw)
        self.write_final(report)
        return self.root / "mutated.json"

    def test_complete_three_by_three_fixture_passes(self):
        result = self.verify()
        self.assertTrue(result["success"])
        self.assertEqual(result["status"], "pass")
        self.assertEqual(result["matrix"]["aggregated_stages"], 33)
        self.assertEqual(result["matrix"]["legacy_raw_reports"], 9)
        self.assertEqual(result["matrix"]["current_raw_reports"], 9)
        self.assertEqual(result["matrix"]["current_stages_per_raw_report"], 27)
        self.assertEqual(result["matrix"]["current_setup_stages"], 15)
        self.assertEqual(result["matrix"]["current_measured_stages"], 12)
        self.assertTrue(result["checks"]["pair_order_from_raw"]
                        ["reconstructed_from_raw"])

        self.assertEqual(
            result["checks"]["source_provenance"]["coordinator"]["sha256"]["status"],
            "verified_from_git_blob",
        )
        self.assertEqual(
            result["checks"]["source_provenance"]["coordinator"]["argv"]["status"],
            "bound_to_final_report",
        )
        self.assertTrue(
            result["checks"]["source_provenance"]["git_blob_bindings_verified"]
        )
        self.assertTrue(
            result["checks"]["source_provenance"]
            ["harness_client_source_blob_bindings_verified"]
        )
        work_contracts = result["checks"]["current_work_directory"]
        self.assertEqual(len(work_contracts), 9)
        self.assertTrue(all(item["observed_state"] == "removed"
                            for item in work_contracts))
        self.assertTrue(all(not item["report_publishes_raw_work_field"]
                            for item in work_contracts))
        self.assertTrue(all("work_directory" in item["work_source"]
                            for item in work_contracts))
        self.assertEqual(result["checks"]["binary_identity_chain"]
                         ["current_client"]["status"], "rehashed")
        self.assertTrue(result["checks"]["binary_identity_chain"]
                         ["current_client"]["retained"])
        self.assertFalse(result["checks"]["binary_identity_chain"]
                         ["current_client"]["not_rehashable_retained"])
        chain = result["checks"]["raw_to_final_numeric_chain"]
        self.assertEqual(chain["raw_round_records"], 18)
        self.assertTrue(chain["aggregate_round_values_median_ratios"])
        self.assertTrue(chain["storage_medians"])
        self.assertTrue(any("failures" in item for item in chain["degraded_fields"]))
        self.assertIn("append", result["metrics"]["actions"])
        product_hashes = {
            row["binary_sha256"] for row in self.report["rounds"]["current"]
        }
        self.assertEqual(product_hashes, {self.report["current_product_binary_sha256"]})

    def test_declared_two_by_two_matrix_is_verified_dynamically(self):
        original = (
            VERIFIER.ROUNDS,
            VERIFIER.SCALES,
            VERIFIER.CURRENT_FORMAL_COMMIT,
            VERIFIER.CURRENT_FORMAL_TREE,
            VERIFIER.LEGACY_ROUND_COMMIT,
            VERIFIER.LEGACY_ROUND_TREE,
        )
        test_globals = {
            name: globals()[name]
            for name in (
                "CURRENT_COMMIT", "CURRENT_TREE", "FAKE_HARNESS", "LEGACY_HARNESS",
                "CURRENT_SOURCE_PATH", "LEGACY_SOURCE_PATH", "CURRENT_CLIENT_SOURCE_SHA",
                "PAIR_TIMESTAMPS", "FIRST_STRUCTURAL_CHILD",
            )
        }
        try:
            VERIFIER.ROUNDS = (1, 2)
            VERIFIER.SCALES = (1000, 10000)
            dynamic_root = self.root / "dynamic-2x2"
            dynamic_sources = prepare_git_sources(dynamic_root / "sources")
            VERIFIER.CURRENT_FORMAL_COMMIT = dynamic_sources["current_commit"]
            VERIFIER.CURRENT_FORMAL_TREE = dynamic_sources["current_tree"]
            VERIFIER.LEGACY_ROUND_COMMIT = dynamic_sources["legacy_commit"]
            VERIFIER.LEGACY_ROUND_TREE = dynamic_sources["legacy_tree"]
            final_path, _ = build_fixture(dynamic_root)
            # Build the fixture from a non-default declaration, then restore
            # the verifier's default globals before checking it.  This proves
            # verify() binds its matrix from report.configuration rather than
            # passing only because the test preconfigured its module globals.
            VERIFIER.ROUNDS, VERIFIER.SCALES = original[:2]
            originals = (VERIFIER.listening_tcp_ports, VERIFIER.process_alive,
                         VERIFIER.residual_process_args, VERIFIER.mount_contains)
            try:
                VERIFIER.listening_tcp_ports = lambda: set()
                VERIFIER.process_alive = lambda pid, starttime: False
                VERIFIER.residual_process_args = lambda run_root: []
                VERIFIER.mount_contains = lambda path: False
                result = VERIFIER.verify(final_path, runtime_probe=True)
            finally:
                (VERIFIER.listening_tcp_ports, VERIFIER.process_alive,
                 VERIFIER.residual_process_args, VERIFIER.mount_contains) = originals
            self.assertTrue(result["success"])
            self.assertEqual(result["matrix"]["rounds"], [1, 2])
            self.assertEqual(result["matrix"]["scales"], [1000, 10000])
            self.assertEqual(result["matrix"]["legacy_raw_reports"], 4)
            self.assertEqual(result["matrix"]["current_raw_reports"], 4)
            self.assertEqual(result["matrix"]["aggregated_stages"], 22)
            self.assertEqual(len(result["checks"]["current_work_directory"]), 4)
            self.assertEqual((VERIFIER.ROUNDS, VERIFIER.SCALES), original[:2])
        finally:
            (VERIFIER.ROUNDS,
             VERIFIER.SCALES,
             VERIFIER.CURRENT_FORMAL_COMMIT,
             VERIFIER.CURRENT_FORMAL_TREE,
             VERIFIER.LEGACY_ROUND_COMMIT,
             VERIFIER.LEGACY_ROUND_TREE) = original
            globals().update(test_globals)

    def test_current_stage_sequence_binds_plan_scale_and_action_order(self):
        raw = json.loads(
            pathlib.Path(self.report["rounds"]["current"][0]["report_path"]).read_text()
        )
        ordered, measured = VERIFIER.validate_current_stage_sequence(raw, 1000)
        expected_keys = [
            template.format(scale=1000)
            for template, _action, _setup, _operations in FORMAL_STAGE_SEQUENCE
        ]
        self.assertEqual([stage["key"] for stage in ordered], expected_keys)
        self.assertEqual(sum(bool(stage["setup_only"]) for stage in ordered), 15)
        self.assertEqual(len(measured), 12)
        self.assertEqual(ordered[0]["scale"], 1000)
        self.assertEqual(ordered[0]["operations"], 64)
        self.assertEqual(ordered[10]["operations"], 1000)
        self.assertEqual(ordered[18]["key"], "seed-data1000")
        self.assertEqual(raw["plan"]["matrix"]["operations"],
                         list(VERIFIER.CURRENT_PLAN_ACTIONS))
        self.assertEqual(
            [VERIFIER.normalize_current_action(stage["action"])
             for stage in ordered if not stage["setup_only"]],
            [VERIFIER.normalize_current_action(action)
             for action in VERIFIER.CURRENT_STAGE_ACTIONS],
        )
        self.assertNotEqual(VERIFIER.CURRENT_PLAN_ACTIONS,
                            VERIFIER.CURRENT_STAGE_ACTIONS)

        cases = (
            ("scale", lambda stages: stages[0].__setitem__("scale", 64),
             "scale mismatch"),
            ("operations", lambda stages: stages[0].__setitem__("operations", 63),
             "operations mismatch"),
            ("successes", lambda stages: stages[1].__setitem__("successes", 63),
             "success count mismatch"),
            ("failures", lambda stages: stages[2].__setitem__("failures", 1),
             "failures are nonzero"),
            ("errors", lambda stages: stages[3].__setitem__("errors", ["bad"]),
             "contains errors"),
            ("action", lambda stages: stages[19].__setitem__("action", "append"),
             "action order mismatch"),
            ("order", lambda stages: stages.__setitem__(
                slice(18, 20), [stages[19], stages[18]]), "stage key sequence"),
        )
        for label, mutator, message in cases:
            with self.subTest(label=label):
                changed = copy.deepcopy(raw)
                mutator(changed["stages"])
                with self.assertRaisesRegex(
                        VERIFIER.FormalVerificationError, message):
                    VERIFIER.validate_current_stage_sequence(changed, 1000)

    def test_every_current_configuration_field_is_bound(self):
        raw = json.loads(
            pathlib.Path(self.report["rounds"]["current"][0]["report_path"]).read_text()
        )
        ports, _ = VERIFIER.current_ports(raw)
        configuration = copy.deepcopy(raw["configuration"])
        VERIFIER.validate_current_topology(configuration, ports)

        for path in list(leaf_paths(configuration)):
            with self.subTest(leaf=path):
                changed = copy.deepcopy(configuration)
                target = changed
                for part in path[:-1]:
                    target = target[part]
                value = target[path[-1]]
                if isinstance(value, bool):
                    replacement = not value
                elif isinstance(value, int):
                    replacement = value + 1
                else:
                    replacement = "tampered"
                set_nested(changed, path, replacement)
                with self.assertRaises(VERIFIER.FormalVerificationError):
                    VERIFIER.validate_current_topology(changed, ports)

        for path in list(container_paths(configuration)):
            with self.subTest(removed=path):
                changed = copy.deepcopy(configuration)
                delete_nested(changed, path)
                with self.assertRaisesRegex(
                        VERIFIER.FormalVerificationError, "keys differ|must contain"):
                    VERIFIER.validate_current_topology(changed, ports)

        extra = copy.deepcopy(configuration)
        extra["extra_topology"] = True
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError, "keys differ"):
            VERIFIER.validate_current_topology(extra, ports)

    def test_current_topology_rejects_historical_weight_misreport(self):
        raw = json.loads(
            pathlib.Path(self.report["rounds"]["current"][0]["report_path"]).read_text()
        )
        ports, _ = VERIFIER.current_ports(raw)
        configuration = copy.deepcopy(raw["configuration"])
        configuration["meta"]["voter_weights"] = [120, 100, 80]
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError, "voter weights"):
            VERIFIER.validate_current_topology(configuration, ports)

    def test_current_topology_requires_election_priorities(self):
        raw = json.loads(
            pathlib.Path(self.report["rounds"]["current"][0]["report_path"]).read_text()
        )
        ports, _ = VERIFIER.current_ports(raw)
        configuration = copy.deepcopy(raw["configuration"])
        del configuration["meta"]["election_priorities"]
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError, "keys differ"):
            VERIFIER.validate_current_topology(configuration, ports)

    def test_current_topology_rejects_incorrect_election_priorities(self):
        raw = json.loads(
            pathlib.Path(self.report["rounds"]["current"][0]["report_path"]).read_text()
        )
        ports, _ = VERIFIER.current_ports(raw)
        for priorities in ([120, 100, 80], [100, 80, 61], [60, 80, 100],
                           [100, 80], [100.0, 80, 60]):
            with self.subTest(priorities=priorities):
                configuration = copy.deepcopy(raw["configuration"])
                configuration["meta"]["election_priorities"] = priorities
                with self.assertRaisesRegex(VERIFIER.FormalVerificationError, "election priorities"):
                    VERIFIER.validate_current_topology(configuration, ports)

    def test_current_topology_rejects_noninteger_voter_weights(self):
        raw = json.loads(
            pathlib.Path(self.report["rounds"]["current"][0]["report_path"]).read_text()
        )
        ports, _ = VERIFIER.current_ports(raw)
        for weights in ([True, 1, 1], [1.0, 1, 1]):
            with self.subTest(weights=weights):
                configuration = copy.deepcopy(raw["configuration"])
                configuration["meta"]["voter_weights"] = weights
                with self.assertRaisesRegex(VERIFIER.FormalVerificationError, "voter weights"):
                    VERIFIER.validate_current_topology(configuration, ports)

    def test_current_raw_source_bindings_are_exact(self):
        raw_path = pathlib.Path(
            self.report["rounds"]["current"][0]["report_path"]
        )
        original = raw_path.read_bytes()
        cases = (
            ("commit", lambda raw: raw["environment"].__setitem__(
                "git_commit", "9" * 40), "source commit mismatch"),
            ("source_root", lambda raw: raw["environment"].__setitem__(
                "source_root", LEGACY_SOURCE_PATH), "source_root does not match"),
            ("client_source", lambda raw: raw["environment"].__setitem__(
                "client_source_sha256", "0" * 64),
             "client source SHA does not match"),
            ("built_by_runner", lambda raw: raw["environment"].__setitem__(
                "binary_built_by_runner", False), "was not built by the runner"),
            ("harness", lambda raw: raw["environment"].__setitem__(
                "harness_sha256", "0" * 64), "harness SHA mismatch"),
        )
        for label, mutator, message in cases:
            with self.subTest(label=label):
                raw_path.write_bytes(original)
                final_path = self.mutate_current_raw(0, mutator)
                with self.assertRaisesRegex(
                        VERIFIER.FormalVerificationError, message):
                    VERIFIER.verify(final_path, runtime_probe=False)

    def test_fixed_source_blobs_and_other_self_consistent_trees_are_rejected(self):
        # The public provenance hash is the source-blob binding consumed by the
        # verifier; changing it cannot be justified by another raw report.
        report = copy.deepcopy(self.report)
        report["provenance"]["current_benchmark_sha256"] = "0" * 64
        self.write_final(report)
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError, "does not match its Git blob"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

        for label in ("current", "legacy"):
            with self.subTest(fixed_source=label):
                other = copy.deepcopy(self.report)
                other[f"{label}_source"]["commit"] = "9" * 40
                other[f"{label}_source"]["tree"] = "8" * 40
                self.write_final(other)
                with self.assertRaisesRegex(
                        VERIFIER.FormalVerificationError,
                        f"{label} source (commit|tree)"):
                    VERIFIER.verify(self.root / "mutated.json",
                                    runtime_probe=False)

    def test_current_artifact_paths_cannot_escape_the_round_slot(self):
        cases = (
            ("report_path", "report.json", "outside the formal run root"),
            ("summary_path", "summary.json", "fixed slot path"),
            ("manifest_path", "summary.json.artifacts.json", "fixed slot path"),
        )
        for field, filename, message in cases:
            with self.subTest(field=field):
                report = copy.deepcopy(self.report)
                row = report["rounds"]["current"][0]
                original = pathlib.Path(row[field])
                external = self.root / f"outside-current-slot-{filename}"
                external.write_bytes(original.read_bytes())
                row[field] = str(external)
                self.write_final(report)
                with self.assertRaisesRegex(
                        VERIFIER.FormalVerificationError, message):
                    VERIFIER.verify(self.root / "mutated.json",
                                    runtime_probe=False)

    def test_current_product_and_client_paths_are_runner_owned(self):
        row = self.report["rounds"]["current"][0]
        raw = json.loads(pathlib.Path(row["report_path"]).read_text())
        product = pathlib.Path(raw["environment"]["binary"])
        external_product = self.root / "outside-compactfs"
        external_product.write_bytes(product.read_bytes())

        def mutate(changed):
            changed["environment"]["binary"] = str(external_product)

        final_path = self.mutate_current_raw(0, mutate)
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError, "runner-built artifact"):
            VERIFIER.verify(final_path, runtime_probe=False)

    def test_missing_tmp_artifact_path_cannot_satisfy_containment(self):
        report = copy.deepcopy(self.report)
        report["rounds"]["current"][0]["summary_path"] = (
            "/tmp/cpfs-oldcmp-does-not-exist/current-n1000/summary.json"
        )
        self.write_final(report)
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError, "not a regular file"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_keep_current_work_contract_requires_real_retained_parent(self):
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError, "absent despite"):
            self.verify(keep_current_work=True)

        raw = json.loads(
            pathlib.Path(self.report["rounds"]["current"][0]["report_path"]).read_text()
        )
        pathlib.Path(raw["work_directory"]).mkdir()
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError, "was not removed"):
            self.verify()

    def test_keep_current_work_requires_and_rehashes_retained_client(self):
        report = copy.deepcopy(self.report)
        client_body = b"retained current client fixture\n"
        client_sha = hashlib.sha256(client_body).hexdigest()
        for row in report["rounds"]["current"]:
            raw_path = pathlib.Path(row["report_path"])
            raw = json.loads(raw_path.read_text())
            work = pathlib.Path(raw["work_directory"])
            work.mkdir()
            write_bytes(work / "compactfs-multiwriter-client", client_body)
            write_bytes(pathlib.Path(row["client_binary_path"]), client_body)
            raw["environment"]["client_sha256"] = client_sha
            row["client_binary_sha256"] = client_sha
            row["client_binary_retained_sha256"] = client_sha
            self.write_current_raw_chain(row, raw)
        report["current_client_binary_sha256"] = client_sha
        self.write_final(report)
        result = self.verify(keep_current_work=True,
                             report_path=self.root / "mutated.json")
        self.assertTrue(result["success"])
        client = result["checks"]["binary_identity_chain"]["current_client"]
        self.assertEqual(client["status"], "rehashed")
        self.assertTrue(client["retained"])
        self.assertFalse(client["not_rehashable"])
        self.assertTrue(all(item["observed_state"] == "retained"
                            for item in result["checks"]["current_work_directory"]))

    def test_keep_current_work_cannot_hide_a_missing_client(self):
        report = copy.deepcopy(self.report)
        for row in report["rounds"]["current"]:
            raw = json.loads(pathlib.Path(row["report_path"]).read_text())
            pathlib.Path(raw["work_directory"]).mkdir()
        self.write_final(report)
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError,
                "requires the retained current client ELF"):
            self.verify(keep_current_work=True,
                        report_path=self.root / "mutated.json")

    def test_missing_retained_client_cannot_qualify(self):
        report = copy.deepcopy(self.report)
        for row in report["rounds"]["current"]:
            row["client_binary_path"] = None
            row["client_binary_retained_sha256"] = None
        self.write_final(report)
        result = self.verify(report_path=self.root / "mutated.json")
        self.assertFalse(result["success"])
        self.assertEqual(result["status"], "incomplete")
        self.assertTrue(any(
            "client ELF was not retained" in field
            for field in result["checks"]["raw_to_final_numeric_chain"][
                "proof_degraded_fields"
            ]
        ))

    def test_retained_client_path_must_stay_in_round_slot(self):
        report = copy.deepcopy(self.report)
        row = report["rounds"]["current"][0]
        outside_client = (pathlib.Path(row["report_path"]).parent /
                          "outside-client")
        write_bytes(outside_client, CLIENT_FIXTURE_BODY)
        row["client_binary_path"] = str(outside_client)
        self.write_final(report)
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError,
                "expected round-slot artifact"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_raw_work_directory_cannot_escape_its_slot_work_root(self):
        report = copy.deepcopy(self.report)
        row = report["rounds"]["current"][0]
        raw = json.loads(pathlib.Path(row["report_path"]).read_text())
        slot_work = pathlib.Path(row["report_path"]).parent / "work"
        raw["work_directory"] = str(slot_work.parent / "outside-current-work")
        self.write_current_raw_chain(row, raw)
        self.write_final(report)
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError, "not directly below"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_current_slot_work_parent_must_not_be_a_symlink(self):
        row = self.report["rounds"]["current"][0]
        slot_work = pathlib.Path(row["report_path"]).parent / "work"
        outside = self.root / "outside-work-root"
        outside.mkdir()
        slot_work.rmdir()
        os.symlink(outside, slot_work)
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError, "must be a real directory"):
            self.verify()

    def test_pair_order_and_non_overlap_are_reconstructed_from_raw(self):
        raw_rounds = {}
        for variant in ("legacy", "current"):
            for row in self.report["rounds"][variant]:
                raw_path = pathlib.Path(row["report_path"])
                raw = json.loads(raw_path.read_text())
                raw_rounds[(variant, row["round"], row["scale"])] = {
                    "interval": VERIFIER.raw_report_interval(raw, "fixture")
                }
        proof = VERIFIER.reconstruct_pair_order(self.report, raw_rounds)
        self.assertTrue(proof["reconstructed_from_raw"])

        missing = copy.deepcopy(raw_rounds)
        missing[("current", 1, 1000)]["interval"]["started_utc"] = None
        missing[("current", 1, 1000)]["interval"]["started_ns"] = None
        missing[("current", 1, 1000)]["interval"]["started_precision_ns"] = None
        degraded = VERIFIER.reconstruct_pair_order(self.report, missing)
        self.assertFalse(degraded["reconstructed_from_raw"])
        self.assertEqual(degraded["status"], "degraded")

        reversed_order = copy.deepcopy(raw_rounds)
        left = reversed_order[("legacy", 1, 1000)]["interval"]
        right = reversed_order[("current", 1, 1000)]["interval"]
        for field in ("started_utc", "finished_utc", "started_ns", "finished_ns",
                      "started_precision_ns", "finished_precision_ns"):
            left[field], right[field] = right[field], left[field]
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError, "contradicts pair_order"):
            VERIFIER.reconstruct_pair_order(self.report, reversed_order)

        overlap = copy.deepcopy(raw_rounds)
        current_interval = overlap[("current", 1, 1000)]["interval"]
        legacy_interval = overlap[("legacy", 1, 1000)]["interval"]
        for field in ("started_utc", "finished_utc", "started_ns", "finished_ns",
                      "started_precision_ns", "finished_precision_ns"):
            current_interval[field] = legacy_interval[field]
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError, "raw intervals overlap"):
            VERIFIER.reconstruct_pair_order(self.report, overlap)

    def test_missing_raw_timestamp_degrades_proof_instead_of_passing(self):
        final_path = self.mutate_current_raw(
            1, lambda raw: raw.__setitem__("started_utc", None)
        )
        originals = (VERIFIER.listening_tcp_ports, VERIFIER.process_alive,
                     VERIFIER.residual_process_args, VERIFIER.mount_contains)
        try:
            VERIFIER.listening_tcp_ports = lambda: set()
            VERIFIER.process_alive = lambda pid, starttime: False
            VERIFIER.residual_process_args = lambda run_root: []
            VERIFIER.mount_contains = lambda path: False
            result = VERIFIER.verify(final_path, runtime_probe=True)
        finally:
            (VERIFIER.listening_tcp_ports, VERIFIER.process_alive,
             VERIFIER.residual_process_args, VERIFIER.mount_contains) = originals
        self.assertFalse(result["success"])
        self.assertEqual(result["status"], "incomplete")
        self.assertFalse(result["checks"]["proof_qualified"])
        self.assertFalse(result["checks"]["pair_order_from_raw"]
                         ["reconstructed_from_raw"])
        self.assertTrue(any("started_ns" in item for item in
                            result["checks"]["raw_to_final_numeric_chain"]
                            ["proof_degraded_fields"]))

    def test_second_quantized_boundary_degrades_without_false_overlap(self):
        raw_rounds = {}
        for variant in ("legacy", "current"):
            for row in self.report["rounds"][variant]:
                raw_path = pathlib.Path(row["report_path"])
                raw = json.loads(raw_path.read_text())
                raw_rounds[(variant, row["round"], row["scale"])] = {
                    "interval": VERIFIER.raw_report_interval(raw, "fixture")
                }

        legacy = raw_rounds[("legacy", 1, 1000)]["interval"]
        current = raw_rounds[("current", 1, 1000)]["interval"]
        quarter = 123_456_789
        legacy["finished_ns"] = legacy["started_ns"] + 30 * 60 * 1_000_000_000 + quarter
        legacy["finished_utc"] = iso_ns(legacy["finished_ns"])
        current_start = legacy["finished_ns"] - quarter
        current_finish = current_start + 30 * 60 * 1_000_000_000
        current.update({
            "started_ns": current_start,
            "finished_ns": current_finish,
            "started_precision_ns": 1_000_000_000,
            "finished_precision_ns": 1_000_000_000,
            "started_utc": iso_ns(current_start).split(".")[0] + "Z",
            "finished_utc": iso_ns(current_finish).split(".")[0] + "Z",
        })

        proof = VERIFIER.reconstruct_pair_order(self.report, raw_rounds)
        self.assertFalse(proof["reconstructed_from_raw"])
        self.assertEqual(proof["status"], "degraded")
        self.assertTrue(any("cannot be proven at recorded precision" in item
                            for item in proof["degraded_fields"]))

    def test_coordinator_provenance_is_bound_to_the_final_report(self):
        report = copy.deepcopy(self.report)
        report["provenance"]["coordinator_sha256"] = "0" * 64
        self.write_final(report)
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError,
                "coordinator_sha256 does not match"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

        mismatched = copy.deepcopy(self.report)
        mismatched["provenance"]["coordinator_argv"][
            mismatched["provenance"]["coordinator_argv"].index("--scales") + 1
        ] = "1000,10000"
        self.write_final(mismatched)
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError,
                "coordinator --scales does not match"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

        result = self.verify()
        coordinator = result["checks"]["source_provenance"]["coordinator"]
        self.assertEqual(coordinator["sha256"]["status"],
                         "verified_from_git_blob")
        self.assertEqual(coordinator["argv"]["status"],
                         "bound_to_final_report")
        self.assertIn("--current-source", coordinator["argv"]["bound_fields"])
        self.assertTrue(
            result["checks"]["source_provenance"]["git_blob_bindings_verified"]
        )

    def test_missing_coordinator_provenance_cannot_qualify(self):
        report = copy.deepcopy(self.report)
        del report["provenance"]["coordinator_sha256"]
        del report["provenance"]["coordinator_argv"]
        del report["provenance"]["coordinator_cwd"]
        self.write_final(report)
        result = self.verify(report_path=self.root / "mutated.json")
        self.assertFalse(result["success"])
        self.assertEqual(result["status"], "incomplete")
        degraded = result["checks"]["raw_to_final_numeric_chain"][
            "proof_degraded_fields"
        ]
        self.assertTrue(any("coordinator SHA-256" in field
                            for field in degraded))
        self.assertTrue(any("coordinator argv" in field
                            for field in degraded))

    def test_fixed_source_checkout_head_cannot_diverge(self):
        run_git(pathlib.Path(CURRENT_SOURCE_PATH), "checkout", "-q", "--detach",
                self.sources["legacy_commit"])
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError,
                "checkout HEAD does not match"):
            VERIFIER.verify(self.final_path, runtime_probe=False)

    def test_source_worktree_cleanliness_is_verified_from_git(self):
        write_bytes(pathlib.Path(CURRENT_SOURCE_PATH) / "README.md",
                    b"uncommitted source change\n")
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError,
                "source worktree is not clean"):
            self.verify()

    def test_first_structural_child_is_rebuilt_from_git(self):
        report = copy.deepcopy(self.report)
        report["provenance"]["first_structural_child"] = "0213c49" + "0" * 33
        self.write_final(report)
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError,
                "first distributed child does not match Git objects"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_cli_json_output_is_no_clobber_unless_forced(self):
        output = self.root / "verification.json"
        command = [
            "--report", str(self.final_path),
            "--run-root", str(self.root / "run"),
            "--json-output", str(output),
            "--skip-runtime-probe",
        ]
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(VERIFIER.main(command), 0)
        first = output.read_bytes()
        self.assertEqual(json.loads(first)["status"], "incomplete")
        self.assertFalse(json.loads(first)["success"])
        self.assertFalse(json.loads(first)["checks"]["runtime_probe_qualified"])
        with contextlib.redirect_stdout(io.StringIO()) as refused:
            self.assertEqual(VERIFIER.main(command), 1)
        self.assertIn("refusing to overwrite", refused.getvalue())
        self.assertEqual(output.read_bytes(), first)
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(VERIFIER.main(command + ["--force"]), 0)
        self.assertEqual(json.loads(output.read_bytes())["status"], "incomplete")

    def test_cli_expected_current_binding_is_explicit_and_restored(self):
        expected_commit = "e" * 40
        expected_tree = "f" * 40
        parsed = VERIFIER.parse_args([
            "--report", str(self.final_path),
            "--expected-current-commit", expected_commit,
            "--expected-current-tree", expected_tree,
        ])
        self.assertEqual(parsed.expected_current_commit, expected_commit)
        self.assertEqual(parsed.expected_current_tree, expected_tree)
        original = (VERIFIER.CURRENT_FORMAL_COMMIT, VERIFIER.CURRENT_FORMAL_TREE)
        command = [
            "--report", str(self.final_path),
            "--expected-current-commit", CURRENT_COMMIT,
            "--expected-current-tree", CURRENT_TREE,
            "--skip-runtime-probe",
        ]
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(VERIFIER.main(command), 0)
        self.assertEqual(
            (VERIFIER.CURRENT_FORMAL_COMMIT, VERIFIER.CURRENT_FORMAL_TREE),
            original,
        )

    def test_runtime_probe_excludes_verifier_and_its_launch_ancestry(self):
        temporary = tempfile.TemporaryDirectory()
        try:
            proc_root = pathlib.Path(temporary.name)
            run_root = proc_root / "run"
            run_root.mkdir()
            for pid, body in ((10, "self"), (11, "parent"), (12, "benchmark")):
                entry = proc_root / str(pid)
                entry.mkdir()
                (entry / "cmdline").write_bytes(
                    ("\0".join((body, str(run_root)))).encode() + b"\0"
                )
            self.assertEqual(
                VERIFIER.residual_process_args(run_root, {10, 11}, proc_root),
                [12],
            )
            self.assertEqual(
                VERIFIER.residual_process_args(run_root, set(), proc_root),
                [10, 11, 12],
            )
        finally:
            temporary.cleanup()

    def test_pair_order_rejects_a_stale_full_matrix(self):
        report = copy.deepcopy(self.report)
        report["pair_order"][0]["order"] = ["current", "legacy"]
        self.write_final(report)
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "alternating 3x3"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_duplicate_pair_coordinate_is_rejected(self):
        report = copy.deepcopy(self.report)
        report["pair_order"][1] = copy.deepcopy(report["pair_order"][0])
        self.write_final(report)
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "alternating 3x3"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_missing_round_row_is_rejected(self):
        report = copy.deepcopy(self.report)
        report["rounds"]["legacy"].pop()
        self.write_final(report)
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "must contain 9 items"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_wrong_public_action_is_rejected(self):
        report = copy.deepcopy(self.report)
        report["rounds"]["legacy"][0]["stages"][0]["action"] = "invented"
        self.write_final(report)
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "action coverage"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_wrong_sample_verification_text_is_rejected(self):
        report = copy.deepcopy(self.report)
        report["rounds"]["legacy"][0]["sample_verification"]["verification"][0] = \
            "not a sampled payload count"
        self.write_final(report)
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "sample verification text"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_missing_raw_report_is_rejected(self):
        raw = pathlib.Path(self.report["rounds"]["current"][0]["report_path"])
        raw.unlink()
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "not a regular file"):
            self.verify()

    def test_raw_sha_tamper_is_rejected(self):
        raw = pathlib.Path(self.report["rounds"]["current"][0]["report_path"])
        raw.write_bytes(raw.read_bytes() + b" ")
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "current raw report SHA"):
            self.verify()

    def test_missing_network_observation_is_rejected(self):
        report = copy.deepcopy(self.report)
        raw_path = pathlib.Path(report["rounds"]["current"][0]["report_path"])
        raw = json.loads(raw_path.read_text())
        raw["stages"][0]["resources"]["network_interface"].pop("status")
        digest = write_json(raw_path, raw)
        summary_path = pathlib.Path(report["rounds"]["current"][0]["summary_path"])
        summary = json.loads(summary_path.read_text())
        summary["report_artifact"]["bytes"] = raw_path.stat().st_size
        summary["report_artifact"]["sha256"] = digest
        summary_digest = write_json(summary_path, summary)
        manifest_path = pathlib.Path(report["rounds"]["current"][0]["manifest_path"])
        manifest = json.loads(manifest_path.read_text())
        manifest["report"].update({"bytes": raw_path.stat().st_size, "sha256": digest})
        manifest["summary"].update({"bytes": summary_path.stat().st_size,
                                    "sha256": summary_digest})
        manifest_digest = write_json(manifest_path, manifest)
        row = report["rounds"]["current"][0]
        row["report_sha256"] = digest
        row["summary_sha256"] = summary_digest
        row["manifest_sha256"] = manifest_digest
        self.write_final(report)
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "network observation"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_storage_ratio_suppression_cannot_be_dropped(self):
        report = copy.deepcopy(self.report)
        report["storage_observation"][0]["ratio_suppressed"] = False
        self.write_final(report)
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "suppress cross-scope"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_zero_byte_scope_may_not_publish_a_ratio(self):
        report = copy.deepcopy(self.report)
        report["storage_observation"][0]["ratio"] = 1.0
        self.write_final(report)
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "invalid cross-scope ratio"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_missing_writer_gc_is_rejected(self):
        report = copy.deepcopy(self.report)
        raw_path = pathlib.Path(report["rounds"]["current"][1]["report_path"])
        raw = json.loads(raw_path.read_text())
        raw["stages"][10]["writer_go"] = None
        digest = write_json(raw_path, raw)
        summary_path = pathlib.Path(report["rounds"]["current"][1]["summary_path"])
        summary = json.loads(summary_path.read_text())
        summary["report_artifact"].update({"bytes": raw_path.stat().st_size,
                                            "sha256": digest})
        summary_digest = write_json(summary_path, summary)
        manifest_path = pathlib.Path(report["rounds"]["current"][1]["manifest_path"])
        manifest = json.loads(manifest_path.read_text())
        manifest["report"].update({"bytes": raw_path.stat().st_size, "sha256": digest})
        manifest["summary"].update({"bytes": summary_path.stat().st_size,
                                    "sha256": summary_digest})
        manifest_digest = write_json(manifest_path, manifest)
        row = report["rounds"]["current"][1]
        row["report_sha256"] = digest
        row["summary_sha256"] = summary_digest
        row["manifest_sha256"] = manifest_digest
        self.write_final(report)
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "writer_go"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_null_current_resources_are_rejected(self):
        final_path = self.mutate_current_raw(
            1, lambda raw: raw["stages"][11].__setitem__("resources", None)
        )
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "resources is not an object"):
            VERIFIER.verify(final_path, runtime_probe=False)

    def test_current_cleanup_errors_are_rejected(self):
        final_path = self.mutate_current_raw(
            2, lambda raw: raw.__setitem__("cleanup_errors", ["stop failed"])
        )
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "cleanup errors"):
            VERIFIER.verify(final_path, runtime_probe=False)

    def test_sampled_readback_count_is_exact(self):
        report = copy.deepcopy(self.report)
        report["rounds"]["legacy"][0]["sample_verification"]["verified_operations"] -= 1
        self.write_final(report)
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "verified_operations"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_data1_paths_are_refused(self):
        report = copy.deepcopy(self.report)
        report["run_root"] = "/data1/run"
        self.write_final(report)
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "must not reference /data1"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_declared_success_does_not_replace_independent_checks(self):
        report = copy.deepcopy(self.report)
        report["stages"][0]["legacy"]["median"]["ops_per_second"] += 1
        self.write_final(report)
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "median.*does not match raw"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_public_p99_must_match_raw(self):
        report = copy.deepcopy(self.report)
        stage = report["rounds"]["current"][0]["stages"][0]
        stage["p99_us"] += 1.0
        self.write_final(report)
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "p99_us.*does not match raw"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_public_resources_and_writer_go_must_match_raw(self):
        for field in ("resources", "writer_go"):
            with self.subTest(field=field):
                report = copy.deepcopy(self.report)
                stage = report["rounds"]["current"][1]["stages"][0]
                if field == "resources":
                    stage[field]["cpu_seconds"] += 1.0
                else:
                    stage[field]["num_gc"] += 1
                self.write_final(report)
                with self.assertRaisesRegex(
                        VERIFIER.FormalVerificationError,
                        f"{field} does not match raw"):
                    VERIFIER.verify(self.root / "mutated.json",
                                    runtime_probe=False)

    def test_storage_medians_must_match_raw_usage_checkpoints(self):
        report = copy.deepcopy(self.report)
        report["storage_observation"][0]["current_data_backends"]["objects"] += 1
        self.write_final(report)
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError,
                "storage scale 1000 current.objects.*does not match raw"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_round_values_median_and_ratio_cannot_be_changed_together(self):
        report = copy.deepcopy(self.report)
        stage = next(
            item for item in report["stages"]
            if item["action"] == "append" and item["scale"] == 1000
        )
        for round_value in stage["current"]["round_values"]:
            round_value["p99_us"] += 25.0
        stage["current"]["median"]["p99_us"] += 25.0
        stage["current_over_legacy"]["p99_latency"] = (
            stage["current"]["median"]["p99_us"] /
            stage["legacy"]["median"]["p99_us"]
        )
        self.write_final(report)
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError,
                "p99_us.*does not match raw"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_one_round_value_tamper_cannot_hide_behind_unchanged_median(self):
        report = copy.deepcopy(self.report)
        stage = next(
            item for item in report["stages"]
            if item["action"] == "append" and item["scale"] == 1000
        )
        stage["current"]["round_values"][2]["p99_us"] += 50.0
        self.write_final(report)
        with self.assertRaisesRegex(
                VERIFIER.FormalVerificationError,
                "round_values\\[2\\].p99_us.*does not match raw"):
            VERIFIER.verify(self.root / "mutated.json", runtime_probe=False)

    def test_raw_change_without_regenerating_final_report_fails(self):
        def mutate(raw):
            current = next(
                stage for stage in raw["stages"]
                if stage.get("action") == "append" and not stage.get("setup_only")
            )
            current["p99_us"] += 5.0
        final_path = self.mutate_current_raw(0, mutate)
        with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                    "p99_us.*does not match raw"):
            VERIFIER.verify(final_path, runtime_probe=False)

    def test_runtime_probe_rejects_a_listening_port(self):
        original_ports = VERIFIER.listening_tcp_ports
        try:
            VERIFIER.listening_tcp_ports = lambda: {
                self.report["rounds"]["current"][0]["stages"][0] and 41000
            }
            with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                        "ports are still listening"):
                VERIFIER.verify(self.final_path, runtime_probe=True)
        finally:
            VERIFIER.listening_tcp_ports = original_ports

    def test_runtime_probe_rejects_an_alive_owned_process(self):
        original_process = VERIFIER.process_alive
        try:
            VERIFIER.process_alive = lambda pid, starttime: pid == 10000
            with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                        "processes are still alive"):
                VERIFIER.verify(self.final_path, runtime_probe=True)
        finally:
            VERIFIER.process_alive = original_process

    def test_runtime_probe_rejects_a_residual_mount(self):
        originals = (VERIFIER.listening_tcp_ports, VERIFIER.process_alive,
                     VERIFIER.residual_process_args, VERIFIER.mount_contains)
        try:
            VERIFIER.listening_tcp_ports = lambda: set()
            VERIFIER.process_alive = lambda pid, starttime: False
            VERIFIER.residual_process_args = lambda run_root: []
            VERIFIER.mount_contains = lambda path: True
            with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                        "mount remains"):
                VERIFIER.verify(self.final_path, runtime_probe=True)
        finally:
            (VERIFIER.listening_tcp_ports, VERIFIER.process_alive,
             VERIFIER.residual_process_args, VERIFIER.mount_contains) = originals

    def test_runtime_probe_rejects_residual_run_root_arguments(self):
        originals = (VERIFIER.listening_tcp_ports, VERIFIER.process_alive,
                     VERIFIER.residual_process_args, VERIFIER.mount_contains)
        try:
            VERIFIER.listening_tcp_ports = lambda: set()
            VERIFIER.process_alive = lambda pid, starttime: False
            VERIFIER.residual_process_args = lambda run_root: [4242]
            VERIFIER.mount_contains = lambda path: False
            with self.assertRaisesRegex(VERIFIER.FormalVerificationError,
                                        "arguments still reference"):
                VERIFIER.verify(self.final_path, runtime_probe=True)
        finally:
            (VERIFIER.listening_tcp_ports, VERIFIER.process_alive,
             VERIFIER.residual_process_args, VERIFIER.mount_contains) = originals


class HelperTest(unittest.TestCase):
    def test_matrix_configuration_accepts_declared_shape_and_rejects_invalid(self):
        self.assertEqual(
            VERIFIER.matrix_from_configuration({"rounds": 2, "scales": [1000, 10000]}),
            ((1, 2), (1000, 10000)),
        )
        for configuration, message in (
            ({"rounds": 0, "scales": [1000]}, "rounds"),
            ({"rounds": True, "scales": [1000]}, "rounds"),
            ({"rounds": 1, "scales": []}, "scales"),
            ({"rounds": 1, "scales": [1000, 1000]}, "duplicates"),
            ({"rounds": 1, "scales": [1_000_001]}, "scales"),
        ):
            with self.subTest(configuration=configuration):
                with self.assertRaisesRegex(VERIFIER.FormalVerificationError, message):
                    VERIFIER.matrix_from_configuration(configuration)

    def test_expected_sample_counts_use_ceiling_division(self):
        self.assertEqual(VERIFIER.sample_count(1000), 16)
        self.assertEqual(VERIFIER.sample_count(10000), 157)
        self.assertEqual(VERIFIER.sample_count(100000), 1563)

    def test_mutation_verified_counts_match_client_interval(self):
        expected = {1000: 1, 10000: 10, 100000: 98}
        for scale, count in expected.items():
            for action in ("rename", "delete", "sync"):
                self.assertEqual(VERIFIER.expected_current_verified(action, scale),
                                 count)

    def test_current_sync_alias_does_not_enter_final_action_set(self):
        self.assertEqual(VERIFIER.normalize_current_action("sync_reopen"), "sync")
        self.assertNotIn("lookup", VERIFIER.ACTIONS)
        self.assertIn("lookup", VERIFIER.CURRENT_STAGE_ACTIONS)
        self.assertNotEqual(VERIFIER.CURRENT_STAGE_ACTIONS,
                            VERIFIER.CURRENT_PLAN_ACTIONS)

    def test_mount_containment_checks_mounts_below_a_target(self):
        # The host's "/" mount must not make every absolute path appear nested.
        self.assertFalse(VERIFIER.mount_contains("/this/path/is/not/mounted/here"))

    def test_utc_parser_rejects_calendar_and_clock_normalization(self):
        for value in (
            "2026-02-30T00:00:00Z",
            "2026-02-29T00:00:00Z",
            "2026-13-01T00:00:00Z",
            "2026-01-01T25:00:00Z",
            "2026-01-01T00:60:00Z",
            "2026-01-01T00:00:60Z",
        ):
            with self.subTest(value=value):
                self.assertIsNone(VERIFIER.parse_utc_timestamp(value))
        self.assertIsNotNone(VERIFIER.parse_utc_timestamp(
            "2024-02-29T23:59:59.123456789Z"
        ))

    def test_git_blob_verification_disables_replace_objects(self):
        with tempfile.TemporaryDirectory() as temporary:
            repo = pathlib.Path(temporary)
            run_git(repo, "init", "-q")
            body = b"original verifier blob\n"
            write_bytes(repo / "scripts" / "source.py", body)
            run_git(repo, "add", "scripts/source.py")
            run_git(repo, "commit", "-q", "-m", "fixture")
            commit = run_git(repo, "rev-parse", "HEAD")
            original_blob = run_git(repo, "rev-parse", "HEAD:scripts/source.py")
            forged = subprocess.run(
                ["git", "-C", str(repo), "--no-optional-locks",
                 "hash-object", "-w", "--stdin"],
                input=b"forged replacement blob\n",
                check=True, capture_output=True,
            ).stdout.decode().strip()
            run_git(repo, "replace", original_blob, forged)
            proof = VERIFIER.source_blob(
                {"path": str(repo), "commit": commit},
                "scripts/source.py",
                "replace-ref fixture",
            )
            self.assertEqual(proof["git_blob"], original_blob)
            self.assertEqual(proof["sha256"], hashlib.sha256(body).hexdigest())

    def test_formal_source_constants_match_repository_git_objects(self):
        repo = MODULE_PATH.parent.parent
        current_tree = run_git(
            repo, "rev-parse", f"{VERIFIER.CURRENT_FORMAL_COMMIT}^{{tree}}"
        )
        legacy_tree = run_git(
            repo, "rev-parse", f"{VERIFIER.LEGACY_ROUND_COMMIT}^{{tree}}"
        )
        self.assertEqual(current_tree, VERIFIER.CURRENT_FORMAL_TREE)
        self.assertEqual(legacy_tree, VERIFIER.LEGACY_ROUND_TREE)


if __name__ == "__main__":
    unittest.main()
