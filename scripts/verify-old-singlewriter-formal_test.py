#!/usr/bin/env python3
"""No-cluster tests for the independent formal comparison verifier."""

import copy
import contextlib
import hashlib
import importlib.util
import io
import json
import pathlib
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
CLIENT_SHA = "e" * 64


def write_bytes(path, body):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(body)
    return path


def write_json(path, value):
    body = (json.dumps(value, indent=2, sort_keys=True) + "\n").encode()
    write_bytes(path, body)
    return hashlib.sha256(body).hexdigest()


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


def current_raw(scale, report_path, summary_path, manifest_path, product_path):
    stages = []
    for key, action in (
        ("seed-warmup-meta", "seed_meta"),
        ("warmup-lookup", "lookup"),
        ("warmup-stat", "stat"),
        ("warmup-open", "open"),
        ("warmup-list", "list"),
        ("cleanup-warmup-meta", "delete"),
        ("seed-warmup-data", "seed_data"),
        ("warmup-randomread", "random_read"),
        ("warmup-randomwrite", "random_write"),
        ("cleanup-warmup-data", "delete"),
    ):
        stage = metrics("create", 64, "current") if action == "seed_meta" else \
            metrics(VERIFIER.normalize_current_action(action), 64, "current")
        stage.update({"key": key, "action": action, "scale": 64, "setup_only": True})
        if action == "delete":
            stage["bytes"] = 0
            stage["verified_operations"] = 0
        stages.append(stage)
    seed_meta = metrics("create", scale, "current")
    seed_meta.update({"key": f"seed-meta{scale}", "action": "seed_meta",
                      "setup_only": True, "bytes": 0, "verified_operations": 0})
    stages.append(seed_meta)
    for action in VERIFIER.CURRENT_RAW_ACTIONS:
        stage = metrics(VERIFIER.normalize_current_action(action), scale, "current")
        stage.update({
            "key": f"{action.replace('_', '-')}-n{scale}-c1",
            "action": action,
            "setup_only": False,
        })
        stages.append(stage)
    seed_data = metrics("write", scale, "current")
    seed_data.update({"key": f"seed-data{scale}", "action": "seed_data",
                      "setup_only": True})
    stages.append(seed_data)
    for name in ("meta", "data", "written"):
        cleanup = metrics("delete", scale, "current")
        cleanup.update({"key": f"cleanup-{name}{scale}", "action": "delete",
                        "setup_only": True, "bytes": 0, "verified_operations": 1})
        stages.append(cleanup)
    ports = {
        "gateway": 41000 + scale % 1000,
        "auth": 42000 + scale % 1000,
        "meta": [43000 + scale % 1000 + i for i in range(3)],
        "data": [44000 + scale % 1000 + i for i in range(3)],
    }
    servers = []
    for index, name in enumerate(("gateway", "auth", "meta-1", "meta-2", "meta-3",
                                  "data-1", "data-2", "data-3")):
        servers.append({"name": name, "pid": 10000 + index,
                        "pgid": 10000 + index, "starttime": 20000 + index})
    report = {
        "success": True,
        "error": None,
        "profile": "oldcmp",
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
        },
        "environment": {
            "git_commit": CURRENT_COMMIT,
            "git_status_clean": True,
            "binary_sha256": hashlib.sha256(product_path.read_bytes()).hexdigest(),
            "client_sha256": CLIENT_SHA,
            "harness_sha256": FAKE_HARNESS,
            "tracked_harness_sha256": FAKE_HARNESS,
            "binary": str(product_path),
            "client": str(report_path.parent / "removed-work" / "client"),
            "work_root": str(report_path.parent / "work"),
            "codec": "raw",
            "pprof": {"enabled": False},
        },
        "plan": {
            "name": "oldcmp-c1",
            "matrix": {
                "scale": scale,
                "concurrency": [1],
                "operations": list(VERIFIER.CURRENT_RAW_ACTIONS),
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
        "work_directory": str(report_path.parent / "work" / "round"),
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


def legacy_raw(scale, report_path, helper_path):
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
        "variant": "legacy-f761ef6e81df",
        "source_commit": VERIFIER.LEGACY_ROUND_COMMIT,
        "build_source_commit": VERIFIER.LEGACY_ROUND_COMMIT,
        "build_source_tree": VERIFIER.LEGACY_ROUND_TREE,
        "build_variant": "legacy-f761ef6e81df",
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
    legacy_median = side_metrics(action, scale, "legacy")
    current_median = side_metrics(action, scale, "current")
    legacy = {
        "operations": [scale] * 3,
        "successes": [scale] * 3,
        "bytes": [VERIFIER.expected_bytes(action, scale)] * 3,
        "entries": [scale if action == "list" else 0] * 3,
        "verified_operations": [VERIFIER.expected_legacy_verified(action, scale)] * 3,
        "median": legacy_median,
        "round_values": [copy.deepcopy(legacy_median) for _ in range(3)],
        "pages": [4 if action == "list" else 0] * 3,
        "confirmation_boundary": "fixture",
        "percentile_method": "fixture",
    }
    current = {
        "operations": [scale] * 3,
        "successes": [scale] * 3,
        "bytes": [VERIFIER.expected_bytes(action, scale)] * 3,
        "entries": [scale if action == "list" else 0] * 3,
        "verified_operations": [VERIFIER.expected_current_verified(action, scale)] * 3,
        "median": current_median,
        "round_values": [copy.deepcopy(current_median) for _ in range(3)],
        "pages": [4 if action == "list" else 0] * 3,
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
        legacy["pages"] = [4, 4, 4]
        current["pages"] = [4, 4, 4]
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
        "rounds": 3,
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
        row.update({
            "binary_sha256": product_sha,
            "client_binary_sha256": CLIENT_SHA,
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
        "path": str(root / "legacy-source"),
    }
    current_source = {
        "commit": CURRENT_COMMIT,
        "tree": CURRENT_TREE,
        "detached": True,
        "status_clean": True,
        "path": str(root / "current-source"),
    }
    raw_by_variant = {"legacy": {}, "current": {}}
    for round_number in VERIFIER.ROUNDS:
        for scale in VERIFIER.SCALES:
            legacy_dir = run_root / "rounds" / f"r{round_number}" / f"legacy-n{scale}"
            legacy_dir.mkdir(parents=True)
            raw_by_variant["legacy"][(round_number, scale)] = legacy_raw(
                scale, legacy_dir / "report.json", helper
            )
            current_dir = run_root / "rounds" / f"r{round_number}" / f"current-n{scale}"
            current_dir.mkdir(parents=True)
            raw_by_variant["current"][(round_number, scale)] = current_raw(
                scale,
                current_dir / "report.json",
                current_dir / "summary.json",
                current_dir / "summary.json.artifacts.json",
                product,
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
            "rounds": 3,
            "ratio_suppressed": True,
            "legacy_full_volume": {
                "allocated_bytes": 4096, "apparent_bytes": 4096,
                "directories": 1, "regular_files": scale,
            },
            "current_data_backends": {
                "allocated_bytes": 1, "apparent_bytes": 1, "objects": 1,
            },
        })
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
            "rounds": 3,
            "scales": list(VERIFIER.SCALES),
            "payload_bytes": 4096,
            "append_bytes": 1024,
            "verify_every": 64,
            "directory_page_size": 256,
            "current_engine": {
                "meta_processes": 3,
                "data_processes": 3,
                "writer_processes_per_stage": 1,
                "metadata": "bbolt",
                "sync_mode": "backend",
                "writeback": False,
            },
            "legacy_engine": {"workers": 1, "sync_backend": True},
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
            "first_structural_child": "0213c4937e59f96449be7f6cc24e30b852e2617c",
            "first_child_introduces_fs_cluster": True,
            "harness_go_sha256": LEGACY_HARNESS,
            "harness_go_path": str(root / "missing-legacy-harness.go"),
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
    final_path = root / "compare.json"
    write_json(final_path, final)
    return final_path, final


class FixtureTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self.temporary.name)
        self.final_path, self.report = build_fixture(self.root)

    def tearDown(self):
        self.temporary.cleanup()

    def verify(self):
        originals = (VERIFIER.listening_tcp_ports, VERIFIER.process_alive,
                     VERIFIER.residual_process_args, VERIFIER.mount_contains)
        try:
            VERIFIER.listening_tcp_ports = lambda: set()
            VERIFIER.process_alive = lambda pid, starttime: False
            VERIFIER.residual_process_args = lambda run_root: []
            VERIFIER.mount_contains = lambda path: False
            return VERIFIER.verify(self.final_path, runtime_probe=True)
        finally:
            (VERIFIER.listening_tcp_ports, VERIFIER.process_alive,
             VERIFIER.residual_process_args, VERIFIER.mount_contains) = originals

    def write_final(self, report):
        path = self.root / "mutated.json"
        write_json(path, report)

    def mutate_current_raw(self, index, mutator):
        report = copy.deepcopy(self.report)
        row = report["rounds"]["current"][index]
        raw_path = pathlib.Path(row["report_path"])
        raw = json.loads(raw_path.read_text())
        mutator(raw)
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
        self.write_final(report)
        return self.root / "mutated.json"

    def test_complete_three_by_three_fixture_passes(self):
        result = self.verify()
        self.assertTrue(result["success"])
        self.assertEqual(result["status"], "pass")
        self.assertEqual(result["matrix"]["aggregated_stages"], 33)
        self.assertEqual(result["matrix"]["legacy_raw_reports"], 9)
        self.assertEqual(result["matrix"]["current_raw_reports"], 9)
        self.assertEqual(result["checks"]["binary_identity_chain"]
                         ["current_client"]["status"], "not_rehashable")
        self.assertFalse(result["checks"]["binary_identity_chain"]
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
        self.assertIn("lookup", VERIFIER.CURRENT_RAW_ACTIONS)

    def test_mount_containment_checks_mounts_below_a_target(self):
        # The host's "/" mount must not make every absolute path appear nested.
        self.assertFalse(VERIFIER.mount_contains("/this/path/is/not/mounted/here"))


if __name__ == "__main__":
    unittest.main()
