#!/usr/bin/env python3
"""Small tempfile-only tests; these do not start a product or benchmark."""

import contextlib
import copy
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import stat
import struct
import subprocess
import sys
import tempfile
import unittest
from unittest import mock


SCRIPT = Path(__file__).with_name("verify-multiwriter-evidence.py")
spec = importlib.util.spec_from_file_location("verify_multiwriter_evidence", SCRIPT)
verify = importlib.util.module_from_spec(spec)
spec.loader.exec_module(verify)


def body(value):
    return (json.dumps(value, indent=2, sort_keys=True) + "\n").encode()


def sha(value):
    return hashlib.sha256(value).hexdigest()


class Fixture(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="verify-evidence-test-")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.work = self.root / "work"
        self.work.mkdir()
        self.paths = {name: str(self.root / filename) for name, filename in (
            ("report", "report.json"), ("summary", "summary.json"),
            ("manifest", "summary.json.artifacts.json"), ("log", "run.log"))}
        self.paths["work"] = str(self.work)
        self.report = {
            "version": 1, "success": True, "error": None, "profile": "evidence",
            "started_utc": "2026-01-01T00:00:00Z", "finished_utc": "2026-01-01T00:00:03Z",
            "plan": {},
            "not_run": [{"actions": [action], "scales": [scale], "reason": "not measured"}
                        for action, scale in sorted(verify.REQUIRED_NOT_RUN)],
            "unsupported": [{"action": action, "reason": "not measured"} for action in
                            ("RAID/EC", "SIGKILL/power loss", "cross-physical-host scaling")],
            "configuration": {}, "work_directory": str(self.work),
            "rf3_verification": {"status": "spot_check_content_correlation_only",
                                 "verified_checkpoints": [{"new_object_count": 1}],
                                 "verified_checkpoint_count": 1,
                                 "dataset_coverage_complete": False,
                                 "durability_receipt_correlation_supported": False},
            "measurement_domains": {name: {"status": "unsupported"} for name in
                                    ("raft_commit_latency", "fencing_latency", "server_go_gc",
                                     "original_single_writer_comparison")},
            "cleanup": {"still_running_owned": []},
            "artifact_contract": {name: self.paths[name] for name in ("report", "summary", "manifest")},
            "object_limit": {"cumulative_measured_operations_all_stages": 2,
                             "cumulative_setup_only_operations_all_stages": 2,
                             "max_measured_operations_per_stage": 2,
                             "max_requested_operations_per_stage": 2},
            "actual_matrix": {"lookup": [{"scale": 2, "concurrency": [1]}]},
            "stages": [],
        }
        self.make_stage("seed-meta2", "seed_meta", True)
        self.make_stage("lookup-n2-c1", "lookup", False)
        self.publish()

    def make_stage(self, key, action, setup):
        directory = self.work / "results" / key
        (directory / "barrier").mkdir(parents=True)
        (directory / "barrier" / "start").write_bytes(b"")
        (directory / "barrier" / "ready-0").write_bytes(b"")
        worker = {"action": action, "worker": 0, "workers": 1, "requested": 2,
                  "operations": 2, "failures": 0, "bytes": 0,
                  "measure_start_unix_ns": 1_000_000_000,
                  "measure_finish_unix_ns": 2_000_000_000,
                  "latency_buckets": [{"upper_us": 10, "count": 1},
                                      {"upper_us": 20, "count": 1}]}
        (directory / "worker-0.json").write_bytes(body(worker))
        self.report["stages"].append({
            "key": key, "action": action, "scale": 2, "concurrency": 1, "setup_only": setup,
            "requested": 2, "operations": 2, "successes": 2, "failures": 0, "errors": [],
            "pages": 0, "entries": 0, "bytes": 0, "timed_bytes": 0, "setup_or_untimed_bytes": 0,
            "MiB": 0.0, "timed_MiB": 0.0, "wall_seconds": 1.125,
            "global_measurement_seconds": 1.0, "global_first_start_unix_ns": 1_000_000_000,
            "global_last_finish_unix_ns": 2_000_000_000,
            "ops_per_second": 2.0, "MiB_per_second": 0.0,
            "p50_us": 10, "p95_us": 20, "p99_us": 20, "latency_sample_count": 2,
            "results_directory": str(directory),
        })

    def publish(self):
        report_body = body(self.report)
        Path(self.paths["report"]).write_bytes(report_body)
        summary = {key: self.report.get(key) for key in (
            "version", "success", "error", "started_utc", "finished_utc", "profile", "plan",
            "object_limit", "not_run", "unsupported", "configuration", "work_directory",
            "actual_matrix", "rf3_verification", "measurement_domains", "stage_payload_arguments", "cleanup",
            "execution_progress", "artifact_contract", "matrix_reasons", "checks", "resource_budget", "discovery",
            "raft_readiness", "roles", "ports", "commands", "observed_concurrency_cells", "writer_processes_started",
            "usage_checkpoints", "storage_usage", "server_processes", "cleanup_errors")}
        summary["stages"] = [{k: v for k, v in s.items() if k != "results_directory"}
                             for s in self.report["stages"]]
        if isinstance(self.report.get("environment"), dict):
            summary["environment"] = {k: v for k, v in self.report["environment"].items()
                                      if k != "binary_module"}
        summary["report_artifact"] = {"path": self.paths["report"], "bytes": len(report_body),
                                      "sha256": sha(report_body)}
        summary["artifact_manifest_path"] = self.paths["manifest"]
        summary_body = body(summary)
        Path(self.paths["summary"]).write_bytes(summary_body)
        manifest = {"version": 1, "report": summary["report_artifact"],
                    "summary": {"path": self.paths["summary"], "bytes": len(summary_body),
                                "sha256": sha(summary_body)}}
        Path(self.paths["manifest"]).write_bytes(body(manifest))
        lines = []
        for stage in self.report["stages"]:
            if stage["action"] == "multi_writer_disjoint_ranges":
                continue
            if stage["action"] == "snapshot_create":
                lines.append("snapshot " + stage["key"])
                continue
            lines.append(f"{stage['key']}: ops={stage['operations']} c={stage['concurrency']} "
                         f"wall={stage['wall_seconds']:.3f}s p50={stage['p50_us']}us p95={stage['p95_us']}us "
                         f"p99={stage['p99_us']}us bytes={stage['bytes']}")
        lines.extend([f"report: {self.paths['report']}", f"summary: {self.paths['summary']}",
                      f"artifacts: {self.paths['manifest']} report_sha256={sha(report_body)} "
                      f"summary_sha256={sha(summary_body)}",
                      f"raw work directory retained: {self.work}"])
        Path(self.paths["log"]).write_text("\n".join(lines) + "\n")

    def fixture_spec(self):
        # Focus these small fixtures on each individual validation; the fixed
        # production matrix is separately exercised below without patching it.
        return {s["key"]: (s["action"], s["scale"], s["concurrency"], s["requested"])
                for s in self.report["stages"] if not s.get("setup_only", False)}

    def result(self, limit=None, provenance=None):
        with mock.patch.object(verify, "evidence_spec", return_value=self.fixture_spec()):
            return verify.Verifier(self.paths, limit, provenance).verify()

    def checks(self, result):
        return {failure["check"] for failure in result["failures"]}

    def edit_worker(self, index, edit):
        key = self.report["stages"][index]["key"]
        path = self.work / "results" / key / "worker-0.json"
        worker = json.loads(path.read_bytes())
        edit(worker)
        path.write_bytes(body(worker))

    def process_row(self, pid=123):
        fields = verify.PROCESS_IO_FIELDS
        return {
            "name": "meta-1", "role": "meta", "pid": pid, "pgid": pid,
            "starttime_ticks": 1234, "status": "observed", "samples": 2, "errors": {},
            "rss_peak_bytes": 4096,
            "cpu": {"status": "observed", "samples": 2, "first_ticks": 1, "last_ticks": 3,
                    "delta_ticks": 2, "seconds": 0.02,
                    "first_observation": {"observed_from_ns": 10, "observed_to_ns": 11},
                    "last_observation": {"observed_from_ns": 100, "observed_to_ns": 101}},
            "io": {"status": "observed", "samples": 2,
                   "first": {"observed_from_ns": 12, "observed_to_ns": 13,
                             "counters": {key: 10 + i for i, key in enumerate(fields)}},
                   "last": {"observed_from_ns": 102, "observed_to_ns": 103,
                            "counters": {key: 20 + i for i, key in enumerate(fields)}},
                   "delta": {key: 10 for key in fields}},
        }

    def rewrite_process_sidecar(self, payload, index=1):
        stage = self.report["stages"][index]
        path = self.work / "results" / stage["key"] / "process-resources.json"
        raw = body(payload)
        path.write_bytes(raw)
        stage["resources"]["processes_file"] = {
            "version": 1, "path": str(path), "bytes": len(raw), "sha256": sha(raw),
            "rows": len(payload["processes"]),
        }
        self.publish()
        return path

    def attach_process_resources(self, rows=None, index=1):
        rows = [self.process_row()] if rows is None else rows
        io = [row["io"]["delta"] for row in rows if row["io"]["delta"] is not None]
        resources = {
            "cpu_seconds": sum(row["cpu"]["delta_ticks"] or 0 for row in rows) / 100,
            "rss_peak_sum_bytes": sum(row["rss_peak_bytes"] for row in rows),
            "sampled_processes": sum(row["samples"] > 0 for row in rows),
            "sample_interval_ms": 200, "clock_ticks_per_second": 100, "processes_version": 1,
            "io_observed_processes": len(io),
            "io_unavailable_processes": sum(row["io"]["samples"] == 0 for row in rows),
            "io_regressed_processes": sum(row["io"]["status"] == "counter_regression" for row in rows),
            "cpu_regressed_processes": sum(row["cpu"]["status"] == "counter_regression" for row in rows),
            "io_coverage": "sampled_observations_only", "processes_scope": "fixture observations only",
            **{key: sum(delta[key] for delta in io) for key in verify.PROCESS_IO_FIELDS},
        }
        self.report["stages"][index]["resources"] = resources
        payload = {"version": 1, "clock_ticks_per_second": 100, "processes": rows}
        self.rewrite_process_sidecar(payload, index)
        return resources, payload

    def test_process_sidecar_hash_bound_observations_remain_incomplete(self):
        self.attach_process_resources()
        result = self.result()
        self.assertEqual(result["status"], "INCOMPLETE")
        self.assertEqual(result["failures"], [])
        self.assertEqual(result["counts"]["process_resource_sidecars_read"], 1)
        self.assertEqual(result["counts"]["process_resource_rows_checked"], 1)

    def test_process_sidecar_missing_io_regressions_and_single_samples_are_explicit(self):
        normal, missing, regressed_io, regressed_cpu, absent, single = [
            self.process_row(pid) for pid in range(101, 107)]
        # A later identity mismatch preserves the earlier valid prefix.
        normal.update(status="partial", errors={"identity_changed": 1})
        missing["status"] = "partial"
        missing["errors"] = {"io_unavailable": 2}
        missing["io"] = {"status": "unavailable", "samples": 0,
                         "first": None, "last": None, "delta": None}
        regressed_io["status"] = "partial"
        regressed_io["errors"] = {"io_counter_regression": 1}
        regressed_io["io"]["status"] = "counter_regression"
        regressed_io["io"]["delta"] = None
        regressed_io["io"]["last"]["counters"] = {key: 5 for key in verify.PROCESS_IO_FIELDS}
        regressed_cpu["status"] = "partial"
        regressed_cpu["errors"] = {"cpu_counter_regression": 1}
        regressed_cpu["cpu"].update(status="counter_regression", last_ticks=0,
                                     delta_ticks=None, seconds=None)
        absent.update(status="partial", samples=0, errors={"stat_unavailable": 2}, rss_peak_bytes=0)
        absent["cpu"] = {"status": "unavailable", "samples": 0, "first_ticks": None,
                         "last_ticks": None, "delta_ticks": None, "seconds": None,
                         "first_observation": None, "last_observation": None}
        absent["io"] = copy.deepcopy(missing["io"])
        single["samples"] = 1
        single["cpu"].update(status="single_sample", samples=1, last_ticks=1,
                              delta_ticks=0, seconds=0.0)
        single["cpu"]["last_observation"] = copy.deepcopy(single["cpu"]["first_observation"])
        single["io"].update(status="single_sample", samples=1,
                             delta={key: 0 for key in verify.PROCESS_IO_FIELDS})
        single["io"]["last"] = copy.deepcopy(single["io"]["first"])
        self.attach_process_resources([normal, missing, regressed_io, regressed_cpu, absent, single])
        result = self.result()
        self.assertEqual(result["failures"], [])
        self.assertEqual(result["counts"]["process_resource_rows_checked"], 6)

    def test_process_sidecar_accepts_128_rows_but_refuses_129(self):
        self.attach_process_resources([self.process_row(pid) for pid in range(1, 129)])
        self.assertEqual(self.result()["failures"], [])
        resources, _ = self.attach_process_resources([self.process_row(pid) for pid in range(1, 130)])
        self.assertIn("invalid nonnegative integer", self.checks(self.result()))
        resources["processes_file"]["rows"] = 128
        self.publish()
        self.assertIn("inconsistent process resource observations", self.checks(self.result()))

    def test_process_sidecar_duplicate_pid_is_refused_even_with_different_starttime(self):
        first, second = self.process_row(), self.process_row()
        second["starttime_ticks"] += 1
        self.attach_process_resources([first, second])
        self.assertIn("inconsistent process resource observations", self.checks(self.result()))

    def test_process_sidecar_rejects_counter_status_time_and_identity_inconsistency(self):
        edits = (
            lambda row: row.update(pid=True),
            lambda row: row.update(pgid=0),
            lambda row: row["io"]["delta"].update(write_bytes=11),
            lambda row: row["cpu"].update(delta_ticks=3),
            lambda row: row["cpu"].update(seconds=100.0),
            lambda row: row["cpu"]["first_observation"].update(observed_from_ns=20),
            lambda row: row["io"]["first"].update(observed_from_ns=1),
            lambda row: row["io"].update(samples=3),
            lambda row: row["errors"].update(stat_unavailable=1),
            lambda row: row["io"].update(status="counter_regression"),
            lambda row: row["io"]["last"]["counters"].update(read_bytes=1),
        )
        for edit in edits:
            with self.subTest(edit=edit):
                resources, payload = self.attach_process_resources()
                edit(payload["processes"][0])
                self.rewrite_process_sidecar(payload)
                self.assertTrue(self.result()["failures"])

    def test_process_sidecar_aggregate_and_coverage_fields_are_reconstructed(self):
        fields = (*verify.PROCESS_IO_FIELDS, "cpu_seconds", "rss_peak_sum_bytes", "sampled_processes",
                  "io_observed_processes", "io_unavailable_processes", "io_regressed_processes",
                  "cpu_regressed_processes", "clock_ticks_per_second", "sample_interval_ms")
        for field in fields:
            with self.subTest(field=field):
                resources, _ = self.attach_process_resources()
                resources[field] += 1
                self.publish()
                self.assertIn("inconsistent process resource observations", self.checks(self.result()))
        resources, _ = self.attach_process_resources()
        resources["io_coverage"] = "complete_lifetime"
        self.publish()
        self.assertIn("inconsistent process resource observations", self.checks(self.result()))

    def test_process_sidecar_rejects_size_hash_rows_and_version_mismatch(self):
        edits = (
            lambda ref: ref.update(bytes=ref["bytes"] + 1),
            lambda ref: ref.update(sha256="0" * 64),
            lambda ref: ref.update(rows=2),
            lambda ref: ref.update(version=True),
        )
        for edit in edits:
            with self.subTest(edit=edit):
                resources, _ = self.attach_process_resources()
                edit(resources["processes_file"])
                self.publish()
                self.assertTrue(self.result()["failures"])

    def test_process_sidecar_refuses_unbound_path_before_reading_it(self):
        resources, _ = self.attach_process_resources()
        resources["processes_file"]["path"] = str(self.root / "outside.json")
        self.publish()
        result = self.result()
        self.assertIn("process resource sidecar path binding", self.checks(result))

    def test_process_sidecar_symlink_and_hardlink_are_safely_refused(self):
        resources, _ = self.attach_process_resources()
        path = Path(resources["processes_file"]["path"])
        other = path.with_name("other.json")
        path.rename(other)
        path.symlink_to(other)
        self.assertIn("input cannot be safely opened", self.checks(self.result()))
        path.unlink()
        os.link(other, path)
        self.assertIn("multiply linked input refused", self.checks(self.result()))

    def test_process_sidecar_missing_input_is_incomplete_without_success(self):
        resources, _ = self.attach_process_resources()
        Path(resources["processes_file"]["path"]).unlink()
        result = self.result()
        self.assertEqual(result["status"], "INCOMPLETE")
        self.assertFalse(result["success"])
        self.assertIn("required input absent", result["degraded"])

    def test_process_sidecar_and_worker_share_stage_json_budgets(self):
        resources, _ = self.attach_process_resources()
        sidecar = Path(resources["processes_file"]["path"]).read_bytes()
        worker = Path(self.report["stages"][1]["results_directory"]) / "worker-0.json"
        worker_body = worker.read_bytes()
        with mock.patch.object(verify, "MAX_STAGE_WORKER_JSON_BYTES", len(sidecar) + len(worker_body) - 1):
            self.assertIn("stage worker JSON byte limit exceeded", self.checks(self.result()))
        tokens = verify.json_structural_tokens(sidecar) + verify.json_structural_tokens(worker_body)
        with mock.patch.object(verify, "MAX_STAGE_JSON_STRUCTURAL_TOKENS", tokens - 1):
            self.assertIn("stage JSON structural token limit exceeded", self.checks(self.result()))

    def test_process_sidecar_duplicate_keys_remain_refused_after_hash_rebinding(self):
        resources, _ = self.attach_process_resources()
        reference = resources["processes_file"]
        path = Path(reference["path"])
        raw = path.read_bytes().replace(b'"version": 1', b'"version": 1, "version": 1')
        path.write_bytes(raw)
        reference.update(bytes=len(raw), sha256=sha(raw))
        self.publish()
        self.assertIn("invalid JSON", self.checks(self.result()))

    def test_complete_synthetic_subset_is_explicitly_incomplete(self):
        result = self.result()
        self.assertEqual(result["status"], "INCOMPLETE")
        self.assertFalse(result["success"])
        self.assertEqual(result["failures"], [])
        self.assertEqual(result["counts"]["raw_stages_checked"], 2)
        self.assertTrue(any("raw worker files" in item for item in result["degraded"]))
        self.assertTrue(any("do not identify secret content" in item for item in result["degraded"]))
        self.assertTrue(any("bind-mounted aliases are not identified" in item for item in result["degraded"]))

    def test_fresh_verifier_result_is_never_pass(self):
        result = verify.Verifier(self.paths).result()
        self.assertEqual(result["status"], "INCOMPLETE")
        self.assertFalse(result["success"])
        self.assertIn("complete independent performance qualification is not implemented", result["degraded"])

    def test_limit_is_never_complete(self):
        result = self.result(1)
        self.assertEqual(result["status"], "INCOMPLETE")
        self.assertEqual(result["counts"]["raw_stages_checked"], 1)
        self.assertIn("stage limit prevented complete raw-stage inspection", result["degraded"])

    def test_pending_report_is_not_success(self):
        Path(self.paths["report"]).unlink()
        reads = []
        original = verify.read_regular

        def record_read(path, *args):
            reads.append(path)
            return original(path, *args)

        with mock.patch.object(verify, "read_regular", side_effect=record_read):
            result = self.result()
        self.assertEqual(result["status"], "INCOMPLETE")
        self.assertFalse(result["success"])
        self.assertEqual(reads, [self.paths["report"]])

    def test_tampered_report_breaks_artifact_chain(self):
        with open(self.paths["report"], "ab") as handle:
            handle.write(b" ")
        self.assertIn("artifact SHA-256", self.checks(self.result()))

    def test_tampered_summary_breaks_artifact_chain(self):
        with open(self.paths["summary"], "ab") as handle:
            handle.write(b" ")
        self.assertIn("artifact SHA-256", self.checks(self.result()))

    def test_summary_stage_arrays_are_bounded_before_comparison(self):
        for report_count, summary_count in ((2, 1), (1, 2)):
            checker = verify.Verifier(self.paths)
            with self.subTest(report_count=report_count, summary_count=summary_count):
                with mock.patch.object(verify, "MAX_STAGES", 1):
                    with self.assertRaisesRegex(verify.Refused, "stage array limit exceeded"):
                        checker.verify_summary({"stages": [{}] * report_count},
                                               {"stages": [{}] * summary_count})
            self.assertNotIn("summary stage count", {item["check"] for item in checker.failures})

    def test_summary_comparison_distinguishes_boolean_from_number_recursively(self):
        checker = verify.Verifier(self.paths)
        checker.verify_summary({"stages": [{"checks": {"nested": [1, 0]}}]},
                               {"stages": [{"checks": {"nested": [True, False]}}]})
        self.assertIn("summary stage differs", {item["check"] for item in checker.failures})
        self.assertTrue(verify.same_json_value({"x": [1.0, False]}, {"x": [1.0, False]}))
        self.assertFalse(verify.same_json_value({"x": [1, False]}, {"x": [1.0, False]}))
        self.assertFalse(verify.same_json_value({"x": [1, False]}, {"x": [True, 0]}))

    def test_summary_integer_field_cannot_be_replaced_by_float(self):
        checker = verify.Verifier(self.paths)
        checker.verify_summary({"version": 1, "stages": [{"concurrency": 1}]},
                               {"version": 1.0, "stages": [{"concurrency": 1.0}]})
        checks = {item["check"] for item in checker.failures}
        self.assertIn("summary field differs: version", checks)
        self.assertIn("summary stage differs", checks)

    def test_summary_checks_all_existing_compact_report_projection_fields(self):
        fields = ("execution_progress", "artifact_contract", "matrix_reasons", "checks", "resource_budget",
                  "discovery", "raft_readiness", "roles", "ports", "commands", "observed_concurrency_cells",
                  "writer_processes_started", "usage_checkpoints", "storage_usage", "server_processes", "cleanup_errors")
        for field in fields:
            with self.subTest(field=field):
                checker = verify.Verifier(self.paths)
                report = {"stages": [], field: {"value": "report-secret-marker"}}
                summary = {"stages": [], field: {"value": "summary-secret-marker"}}
                checker.verify_summary(report, summary)
                self.assertIn("summary field differs: " + field, {item["check"] for item in checker.failures})
                serialized = json.dumps(checker.result())
                self.assertNotIn("report-secret-marker", serialized)
                self.assertNotIn("summary-secret-marker", serialized)

    def test_artifact_versions_cannot_be_booleans(self):
        manifest = Path(self.paths["manifest"])
        content = json.loads(manifest.read_bytes())
        content["version"] = True
        manifest.write_bytes(body(content))
        self.assertIn("manifest version", self.checks(self.result(0)))
        self.report["version"] = True
        self.publish()
        self.assertIn("report version", self.checks(self.result(0)))

    def test_failure_deduplication_is_bounded_and_ordered(self):
        checker = verify.Verifier(self.paths)
        with mock.patch.object(verify, "MAX_FAILURES", 2):
            checker.fail("first")
            checker.fail("first")
            checker.fail("second", "sensitive-stage-label")
            checker.fail("second", "sensitive-stage-label")
            checker.fail("third")
            checker.fail("fourth")
        self.assertEqual(checker.failures, [
            {"check": "first"},
            {"check": "second", "stage_id_sha256_12": sha(b"sensitive-stage-label")[:12]},
            {"check": "additional failures omitted due to output limit"},
        ])
        self.assertEqual(len(checker._failure_keys), 2)
        self.assertNotIn("sensitive-stage-label", json.dumps(checker.result()))

    def test_log_stage_order_is_checked(self):
        path = Path(self.paths["log"])
        lines = path.read_text().splitlines()
        lines[0], lines[1] = lines[1], lines[0]
        path.write_text("\n".join(lines) + "\n")
        self.assertIn("log stage order", self.checks(self.result()))

    def test_failure_marker_cannot_be_ignored_or_echo_untrusted_text(self):
        path = Path(self.paths["log"])
        path.write_text(path.read_text() + "benchmark failed: private-error-marker\n")
        result = self.result(0)
        self.assertIn("producer log reports benchmark failure", self.checks(result))
        self.assertNotIn("private-error-marker", json.dumps(result))

    def test_log_stage_and_snapshot_markers_share_bounded_capacity(self):
        checker = verify.Verifier(self.paths)
        log = ("x: ops=1 c=1 wall=0.001s p50=1us p95=1us p99=1us bytes=0\n"
               "snapshot y\n")
        with mock.patch.object(verify, "MAX_STAGES", 1):
            with self.assertRaisesRegex(verify.Refused, "stage log marker limit exceeded"):
                checker.verify_log([], log)

    def test_snapshot_log_marker_cannot_replace_normal_stage(self):
        path = Path(self.paths["log"])
        lines = path.read_text().splitlines()
        lines[1] = "snapshot lookup-n2-c1"
        path.write_text("\n".join(lines) + "\n")
        result = self.result()
        self.assertIn("log marker action type", self.checks(result))
        self.assertNotIn("log stage order", self.checks(result))

    def test_normal_log_marker_cannot_replace_snapshot_stage(self):
        checker = verify.Verifier(self.paths)
        stage = {"key": "snap", "action": "snapshot_create", "operations": 1,
                 "concurrency": 1, "wall_seconds": 0.001, "bytes": 0,
                 "p50_us": 1, "p95_us": 1, "p99_us": 1}
        log = "snap: ops=1 c=1 wall=0.001s p50=1us p95=1us p99=1us bytes=0\n"
        checker.verify_log([stage], log)
        self.assertIn("log marker action type", {item["check"] for item in checker.failures})

    def test_duplicate_log_stage_is_rejected(self):
        path = Path(self.paths["log"])
        lines = path.read_text().splitlines()
        lines.insert(1, lines[0])
        path.write_text("\n".join(lines) + "\n")
        self.assertIn("duplicate stage log marker", self.checks(self.result()))

    def test_missing_artifact_log_marker_is_pending(self):
        path = Path(self.paths["log"])
        lines = [line for line in path.read_text().splitlines() if not line.startswith("artifacts: ")]
        path.write_text("\n".join(lines) + "\n")
        result = self.result()
        self.assertEqual(result["status"], "INCOMPLETE")
        self.assertEqual(result["failures"], [])
        self.assertIn("final log completion marker absent; publication may still be pending", result["degraded"])

    def test_conflicting_artifact_log_marker_fails(self):
        path = Path(self.paths["log"])
        lines = ["artifacts: incorrect" if line.startswith("artifacts: ") else line
                 for line in path.read_text().splitlines()]
        path.write_text("\n".join(lines) + "\n")
        self.assertIn("log artifact SHA marker", self.checks(self.result()))

    def test_tampered_worker_operation_is_detected(self):
        self.edit_worker(1, lambda worker: worker.update(
            operations=1, latency_buckets=[{"upper_us": 10, "count": 1}]))
        self.assertIn("raw sum: operations", self.checks(self.result()))

    def test_tampered_worker_byte_is_detected(self):
        self.edit_worker(1, lambda worker: worker.update(bytes=1))
        self.assertIn("raw sum: bytes", self.checks(self.result()))

    def test_worker_timed_bytes_cannot_exceed_total(self):
        self.edit_worker(1, lambda worker: worker.update(bytes=0, timed_bytes=1))
        self.assertIn("worker timed bytes exceed bytes", self.checks(self.result()))

    def test_whole_file_close_worker_evidence_is_bounded_and_complete(self):
        verifier = verify.Verifier({})
        worker = {
            "whole_file_close": {
                "api_available": True,
                "attempts": 2,
                "paths": {"combined": 2, "ordinary_fallback": 0,
                          "create_lease_fallback": 0, "scalar_no_api": 0, "unknown": 0},
                "outcomes": {"durable_closed": 2, "mapping_committed_close_pending": 0,
                             "rejected": 0, "unknown": 0},
            }
        }
        verifier.verify_whole_file_close_worker(worker, "write")
        self.assertEqual(verifier.failures, [])

        worker["whole_file_close"]["paths"]["combined"] = 1
        worker["whole_file_close"]["paths"]["unknown"] = 1
        verifier.verify_whole_file_close_worker(worker, "write")
        self.assertIn("worker whole-file close unknown result",
                      [item["check"] for item in verifier.failures])

    def test_whole_file_close_worker_evidence_absent_is_degraded(self):
        verifier = verify.Verifier({})
        verifier.verify_whole_file_close_worker({}, "write")
        self.assertEqual(verifier.failures, [])
        self.assertIn("raw worker whole-file path evidence absent", verifier.degraded)

    def test_tampered_worker_window_is_detected(self):
        self.edit_worker(1, lambda worker: worker.update(measure_finish_unix_ns=2_500_000_000))
        result = self.result()
        self.assertIn("raw timing bounds", self.checks(result))
        self.assertIn("raw operations throughput", self.checks(result))

    def test_missing_one_worker_timing_is_detected(self):
        self.edit_worker(1, lambda worker: worker.update(measure_start_unix_ns=0, measure_finish_unix_ns=0))
        self.assertIn("missing worker timing", self.checks(self.result()))

    def test_zero_elapsed_completed_work_is_degraded(self):
        self.edit_worker(1, lambda worker: worker.update(measure_finish_unix_ns=1_000_000_000))
        self.report["stages"][1].update(global_last_finish_unix_ns=1_000_000_000,
                                        global_measurement_seconds=0.0,
                                        ops_per_second=None, MiB_per_second=None)
        self.publish()
        result = self.result()
        self.assertEqual(result["failures"], [])
        self.assertEqual(result["status"], "INCOMPLETE")
        self.assertIn("raw timing interval for completed operations is zero; throughput is not independently measurable",
                      result["degraded"])

    def test_wall_fallback_checks_zero_work_arithmetic(self):
        stage = self.report["stages"][0]
        stage.update(requested=0, operations=0, successes=0, latency_sample_count=0,
                     p50_us=None, p95_us=None, p99_us=None,
                     global_first_start_unix_ns=None, global_last_finish_unix_ns=None,
                     global_measurement_seconds=1.125, ops_per_second=0.0, MiB_per_second=0.0)
        self.report["object_limit"]["cumulative_setup_only_operations_all_stages"] = 0
        self.edit_worker(0, lambda worker: worker.update(requested=0, operations=0, latency_buckets=[],
                                                          measure_start_unix_ns=0, measure_finish_unix_ns=0))
        self.publish()
        result = self.result()
        self.assertEqual(result["failures"], [])
        self.assertIn("wall fallback duration is producer-observed, not independently timed", result["degraded"])
        stage.update(global_measurement_seconds=5.0, ops_per_second=12345.0, MiB_per_second=67890.0)
        self.publish()
        checks = self.checks(self.result())
        self.assertIn("fallback duration versus wall", checks)
        self.assertIn("fallback zero throughput: ops_per_second", checks)
        self.assertIn("fallback zero throughput: MiB_per_second", checks)

    def test_wall_fallback_does_not_hide_nonzero_work_without_timestamps(self):
        stage = self.report["stages"][1]
        stage.update(global_first_start_unix_ns=None, global_last_finish_unix_ns=None,
                     global_measurement_seconds=1.125, ops_per_second=1.778, MiB_per_second=0.0)
        self.edit_worker(1, lambda worker: worker.update(measure_start_unix_ns=0, measure_finish_unix_ns=0))
        self.publish()
        self.assertIn("missing worker timing", self.checks(self.result()))

    def test_stage_wall_throughput_arithmetic_is_checked(self):
        self.report["stages"][1]["stage_ops_per_second"] = 999.0
        self.publish()
        self.assertIn("stage wall throughput", self.checks(self.result()))

    def test_negative_wall_is_rejected_before_rounding_or_null_rate(self):
        self.report["stages"][1].update(wall_seconds=-0.0001, stage_ops_per_second=None)
        self.publish()
        path = Path(self.paths["log"])
        path.write_text(path.read_text().replace("wall=-0.000s", "wall=0.000s"))
        self.assertIn("negative physical measurement", self.checks(self.result(0)))

    def test_tiny_negative_stage_physical_values_are_rejected(self):
        original = dict(self.report["stages"][1])
        fields = ("measurement_seconds_max", "global_measurement_seconds", "worker_exec_seconds_max", "MiB",
                  "timed_MiB", "MiB_per_second", "ops_per_second", "stage_ops_per_second", "pages_per_second",
                  "entries_per_page", "verification_wall_seconds", "writer_wall_seconds")
        for field in fields:
            with self.subTest(field=field):
                self.report["stages"][1] = dict(original, **{field: -1e-12})
                self.publish()
                self.assertIn("negative physical measurement", self.checks(self.result(0)))
        verify.validate_stage_measurements({"wall_seconds": 0.0, "MiB_per_second": None,
                                            "ops_per_second": None, "pages_per_second": None})

    def test_negative_worker_and_resource_measurements_are_rejected(self):
        for field in ("measurement_seconds", "exec_seconds"):
            with self.subTest(worker=field):
                self.edit_worker(1, lambda worker: worker.update(measurement_seconds=0.0, exec_seconds=0.0))
                self.edit_worker(1, lambda worker: worker.update({field: -1e-12}))
                self.assertIn("negative physical measurement", self.checks(self.result()))
        self.edit_worker(1, lambda worker: worker.update(measurement_seconds=0.0, exec_seconds=0.0))
        for field in ("cpu_user_ns", "cpu_system_ns", "max_rss_bytes", "go_num_gc", "go_gc_pause_ns",
                      "go_heap_alloc_bytes", "go_heap_sys_bytes", "max_latency_us"):
            with self.subTest(worker=field):
                self.edit_worker(1, lambda worker: worker.update({field: -1}))
                self.assertIn("invalid nonnegative integer", self.checks(self.result()))
                self.edit_worker(1, lambda worker: worker.pop(field))
        for resource in ({"cpu_seconds": -1e-12}, {"read_bytes": -1},
                         {"network_interface": {"elapsed_seconds": -1e-12}},
                         {"network_interface": {"rx_bytes": -1}}):
            with self.subTest(resource=resource):
                self.report["stages"][1]["resources"] = resource
                self.publish()
                result = self.result(0)
                self.assertTrue({"invalid nonnegative integer", "negative physical measurement"} & self.checks(result))

    def test_tampered_histogram_is_detected(self):
        self.edit_worker(1, lambda worker: worker["latency_buckets"][0].update(count=0))
        result = self.result()
        self.assertIn("invalid worker histogram bucket", self.checks(result))

    def test_worker_maximum_duration_is_reconstructed(self):
        self.report["stages"][1]["measurement_seconds_max"] = 0.25
        self.publish()
        self.edit_worker(1, lambda worker: worker.update(measurement_seconds=0.75))
        self.assertIn("worker maximum measurement duration", self.checks(self.result()))

    def test_worker_reported_failure_is_detected(self):
        self.edit_worker(1, lambda worker: worker.update(failures=1))
        self.assertIn("worker error", self.checks(self.result()))

    def test_worker_error_field_requires_empty_string_or_absence(self):
        for error in (None, False, 0, [], {}):
            with self.subTest(kind=type(error).__name__):
                self.edit_worker(1, lambda worker: worker.update(error=error))
                self.assertIn("invalid worker error", self.checks(self.result()))
        self.edit_worker(1, lambda worker: worker.update(error="private-worker-error"))
        result = self.result()
        self.assertIn("worker error", self.checks(result))
        self.assertNotIn("private-worker-error", json.dumps(result))

    def test_worker_checks_must_be_object(self):
        self.edit_worker(1, lambda worker: worker.update(checks=["unexpected"]))
        self.assertIn("invalid worker checks", self.checks(self.result()))

    def test_enormous_json_number_is_refused_without_overflow(self):
        self.report["stages"][1]["measurement_seconds_max"] = 1.0
        self.edit_worker(1, lambda worker: worker.update(measurement_seconds=10**400))
        self.publish()
        result = self.result()
        self.assertEqual(result["status"], "FAIL")
        self.assertIn("invalid JSON", self.checks(result))

    def test_wrong_worker_identity_is_detected(self):
        self.edit_worker(1, lambda worker: worker.update(worker=5))
        self.assertIn("worker identity", self.checks(self.result()))

    def test_each_worker_must_receive_and_complete_its_partition(self):
        stage = self.report["stages"][1]
        stage.update(concurrency=2, p50_us=10, p95_us=10, p99_us=10)
        self.report["actual_matrix"]["lookup"][0]["concurrency"] = [2]
        directory = Path(stage["results_directory"])
        (directory / "barrier/ready-1").write_bytes(b"")
        base = json.loads((directory / "worker-0.json").read_bytes())
        base.update(workers=2, requested=1, operations=1,
                    latency_buckets=[{"upper_us": 10, "count": 1}])
        for index in (0, 1):
            worker = dict(base, worker=index)
            (directory / f"worker-{index}.json").write_bytes(body(worker))
        self.publish()
        self.assertEqual(self.result()["failures"], [])
        first = dict(base, worker=0, requested=2, operations=2,
                     latency_buckets=[{"upper_us": 10, "count": 2}])
        second = dict(base, worker=1, requested=0, operations=0, latency_buckets=[],
                      measure_start_unix_ns=0, measure_finish_unix_ns=0)
        (directory / "worker-0.json").write_bytes(body(first))
        (directory / "worker-1.json").write_bytes(body(second))
        self.assertIn("worker requested partition", self.checks(self.result()))
        first["requested"] = second["requested"] = 1
        (directory / "worker-0.json").write_bytes(body(first))
        (directory / "worker-1.json").write_bytes(body(second))
        self.assertIn("worker completed partition", self.checks(self.result()))

    def test_boolean_worker_identity_is_not_an_integer(self):
        for field, value in (("worker", False), ("worker", True), ("workers", False), ("workers", True)):
            with self.subTest(field=field, value=value):
                self.edit_worker(1, lambda worker: worker.update(worker=0, workers=1))
                self.edit_worker(1, lambda worker: worker.update({field: value}))
                result = self.result()
                self.assertEqual(result["status"], "FAIL")
                self.assertIn("invalid nonnegative integer", self.checks(result))

    def test_nonstring_falsy_optional_worker_checksum_is_refused(self):
        for value in ([], {}, False, 0):
            with self.subTest(value=value):
                self.edit_worker(1, lambda worker: worker.update(checksum_sha256=value))
                result = self.result()
                self.assertEqual(result["status"], "FAIL")
                self.assertIn("invalid worker checksum", self.checks(result))

    def test_missing_worker_is_incomplete(self):
        (self.work / "results/lookup-n2-c1/worker-0.json").unlink()
        result = self.result()
        self.assertNotEqual(result["status"], "PASS")
        self.assertIn("worker file set", self.checks(result))

    def test_extra_worker_file_is_detected(self):
        (self.work / "results/lookup-n2-c1/worker-9.json").write_bytes(b"{}")
        self.assertIn("worker file set", self.checks(self.result()))

    def test_stage_directory_enumeration_is_bounded(self):
        directory = self.work / "results/lookup-n2-c1"
        (directory / "extra").write_bytes(b"")
        with mock.patch.object(verify, "MAX_STAGE_DIRECTORY_ENTRIES", 2):
            result = self.result()
        self.assertIn("stage directory entry limit exceeded", self.checks(result))

    def budget_workers(self):
        paths = []
        for index in (0, 1):
            path = self.root / f"budget-worker-{index}.json"
            path.write_bytes(body({"action": "lookup", "worker": index, "workers": 2,
                                   "requested": 2, "operations": 2, "failures": 0, "bytes": 0,
                                   "latency_buckets": [{"upper_us": 10, "count": 2}]}))
            paths.append(path)
        return paths

    def test_stage_worker_json_byte_budget_is_cumulative(self):
        paths = self.budget_workers()
        cap = sum(path.stat().st_size for path in paths) - 1
        checker = verify.Verifier(self.paths)
        budget = {"json_bytes": 0, "buckets": 0, "samples": 0}
        with mock.patch.object(verify, "MAX_STAGE_WORKER_JSON_BYTES", cap):
            checker.read_worker(str(paths[0]), 0, 2, "lookup", "budget", budget)
            with self.assertRaisesRegex(verify.Refused, "stage worker JSON byte limit exceeded"):
                checker.read_worker(str(paths[1]), 1, 2, "lookup", "budget", budget)

    def test_stage_worker_json_structural_budget_is_cumulative(self):
        paths = self.budget_workers()
        amounts = [verify.json_structural_tokens(path.read_bytes()) for path in paths]
        checker = verify.Verifier(self.paths)
        budget = {"json_bytes": 0, "buckets": 0, "samples": 0}
        with mock.patch.object(verify, "MAX_STAGE_JSON_STRUCTURAL_TOKENS", sum(amounts) - 1):
            checker.read_worker(str(paths[0]), 0, 2, "lookup", "budget", budget)
            with self.assertRaisesRegex(verify.Refused, "stage JSON structural token limit exceeded"):
                checker.read_worker(str(paths[1]), 1, 2, "lookup", "budget", budget)
        self.assertEqual(budget["json_tokens"], amounts[0])

    def test_single_worker_json_byte_limit_is_enforced_before_parsing(self):
        path = self.budget_workers()[0]
        checker = verify.Verifier(self.paths)
        budget = {"json_bytes": 0, "buckets": 0, "samples": 0}
        with mock.patch.object(verify, "MAX_WORKER_JSON_BYTES", path.stat().st_size - 1):
            with self.assertRaisesRegex(verify.Refused, "worker JSON byte limit exceeded"):
                checker.read_worker(str(path), 0, 2, "lookup", "budget", budget)
        self.assertEqual(budget, {"json_bytes": 0, "buckets": 0, "samples": 0})

    def test_worker_and_stage_bucket_counts_are_bounded(self):
        paths = self.budget_workers()
        checker = verify.Verifier(self.paths)
        budget = {"json_bytes": 0, "buckets": 0, "samples": 0}
        with mock.patch.object(verify, "MAX_WORKER_BUCKETS", 0):
            with self.assertRaisesRegex(verify.Refused, "worker histogram bucket limit exceeded"):
                checker.read_worker(str(paths[0]), 0, 2, "lookup", "budget", budget)
        budget = {"json_bytes": 0, "buckets": 0, "samples": 0}
        with mock.patch.object(verify, "MAX_STAGE_BUCKETS", 1):
            checker.read_worker(str(paths[0]), 0, 2, "lookup", "budget", budget)
            with self.assertRaisesRegex(verify.Refused, "stage histogram bucket limit exceeded"):
                checker.read_worker(str(paths[1]), 1, 2, "lookup", "budget", budget)

    def test_stage_histogram_sample_budget_is_cumulative(self):
        paths = self.budget_workers()
        checker = verify.Verifier(self.paths)
        budget = {"json_bytes": 0, "buckets": 0, "samples": 0}
        with mock.patch.object(verify, "MAX_RECORDS", 3):
            checker.read_worker(str(paths[0]), 0, 2, "lookup", "budget", budget)
            with self.assertRaisesRegex(verify.Refused, "stage histogram sample limit exceeded"):
                checker.read_worker(str(paths[1]), 1, 2, "lookup", "budget", budget)

    def test_unverified_histogram_does_not_enter_stage_budget(self):
        paths = self.budget_workers()
        worker = json.loads(paths[0].read_bytes())
        worker["latency_buckets"][0]["count"] = 1
        paths[0].write_bytes(body(worker))
        checker = verify.Verifier(self.paths)
        budget = {"json_bytes": 0, "buckets": 0, "samples": 0}
        with self.assertRaisesRegex(verify.Refused, "worker histogram count mismatch"):
            checker.read_worker(str(paths[0]), 0, 2, "lookup", "budget", budget)
        self.assertEqual(budget["buckets"], 0)
        self.assertEqual(budget["samples"], 0)

    def test_summary_stage_forgery_is_detected(self):
        self.report["stages"][1]["p95_us"] = 21
        self.publish()
        self.assertIn("raw percentile", self.checks(self.result()))

    def test_reported_matrix_must_match_stages(self):
        self.report["actual_matrix"] = {}
        self.publish()
        self.assertIn("actual matrix from stages", self.checks(self.result()))

    def test_reported_matrix_cannot_use_boolean_concurrency(self):
        self.report["actual_matrix"]["lookup"][0]["concurrency"] = [True]
        self.publish()
        self.assertIn("actual matrix from stages", self.checks(self.result(0)))

    def test_reported_matrix_cannot_use_float_concurrency(self):
        self.report["actual_matrix"]["lookup"][0]["concurrency"] = [1.0]
        self.publish()
        self.assertIn("actual matrix from stages", self.checks(self.result(0)))

    def test_reported_namespace_cap_and_consistency_are_checked(self):
        limits = self.report["object_limit"]
        limits.update(regular_files_live=1_000_000, directories_live=0, namespace_entries_live=1_000_000,
                      regular_files_high_water=1_000_000, directories_high_water=0,
                      namespace_entries_high_water=1_000_000)
        self.publish()
        result = self.result(0)
        self.assertEqual(result["failures"], [])
        self.assertTrue(any("producer-reported" in item for item in result["degraded"]))
        for field in ("regular_files_live", "directories_live", "namespace_entries_live",
                      "regular_files_high_water", "directories_high_water", "namespace_entries_high_water"):
            with self.subTest(field=field):
                original = limits[field]
                limits[field] = 1_000_001
                self.publish()
                self.assertIn("invalid nonnegative integer", self.checks(self.result(0)))
                limits[field] = original
        limits["regular_files_high_water"] = 999_999
        self.publish()
        self.assertIn("namespace live exceeds high water", self.checks(self.result(0)))
        limits["regular_files_high_water"] = 1_000_000
        limits["namespace_entries_live"] = 999_999
        self.publish()
        self.assertIn("namespace live accounting", self.checks(self.result(0)))
        limits["namespace_entries_live"] = 1_000_000
        limits["namespace_entries_high_water"] = 999_999
        self.publish()
        self.assertIn("namespace high-water bounds", self.checks(self.result(0)))

    def test_object_limit_metadata_must_be_an_object(self):
        for invalid in (None, [], "not-an-object"):
            with self.subTest(invalid=invalid):
                self.report["object_limit"] = invalid
                self.publish()
                self.assertIn("invalid object limit metadata", self.checks(self.result(0)))
        del self.report["object_limit"]
        self.publish()
        self.assertIn("invalid object limit metadata", self.checks(self.result(0)))

    def test_seeded_population_cap_and_historical_missing_metadata(self):
        self.report["stages"][1]["seeded_dataset_population"] = 1_000_001
        self.publish()
        self.assertIn("invalid nonnegative integer", self.checks(self.result(0)))
        del self.report["stages"][1]["seeded_dataset_population"]
        self.publish()
        result = self.result(0)
        self.assertEqual(result["failures"], [])
        self.assertTrue(any("namespace live/high-water metadata is incomplete" in item for item in result["degraded"]))

    def test_stage_integer_metrics_cannot_be_booleans(self):
        original = dict(self.report["stages"][1])
        for field in ("successes", "failures", "bytes", "timed_bytes", "setup_or_untimed_bytes",
                      "pages", "entries", "latency_sample_count", "checksum_bytes", "verified_operations",
                      "global_first_start_unix_ns", "global_last_finish_unix_ns", "p50_us", "p95_us", "p99_us"):
            with self.subTest(field=field):
                self.report["stages"][1] = dict(original, **{field: True})
                self.publish()
                self.assertIn("invalid nonnegative integer", self.checks(self.result(0)))

    def test_payload_argument_index_must_match_stages(self):
        self.report["stage_payload_arguments"] = []
        self.publish()
        self.assertIn("stage payload-argument index", self.checks(self.result()))

    def test_evidence_spec_has_precise_population_and_concurrency(self):
        spec = verify.evidence_spec()
        self.assertEqual(len(spec), 196)
        self.assertEqual(spec["randomread-n100000-c32"], ("random_read", 100000, 32, 100000))
        self.assertEqual(spec["sync-n10000-c32"], ("sync", "operations=256", 32, 256))
        self.assertNotIn("randomwrite-n100000-c32", spec)
        self.assertNotIn("lookup-n1000000-c32", spec)

    def test_truncated_evidence_does_not_satisfy_fixed_matrix(self):
        result = verify.Verifier(self.paths, 0).verify()
        self.assertIn("evidence measured stage key coverage", self.checks(result))

    def test_not_run_cannot_contradict_an_observed_cell(self):
        self.report["not_run"].append({"actions": ["lookup"], "scales": [2], "reason": "test"})
        self.publish()
        self.assertIn("not_run contradicts measured stage", self.checks(self.result()))

    def test_not_run_pair_limit_counts_duplicates_before_expansion(self):
        self.report["not_run"] = [{"actions": ["lookup"] * 8, "scales": [2] * 8, "reason": "test"}]
        self.publish()
        with mock.patch.object(verify, "MAX_NOT_RUN_PAIRS", 63):
            self.assertIn("not_run pair limit exceeded", self.checks(self.result(0)))

    def test_not_run_pair_limit_is_cumulative_across_rows(self):
        self.report["not_run"] = [
            {"actions": ["a", "b"], "scales": [1, 2], "reason": "test"},
            {"actions": ["c", "d"], "scales": [3, 4], "reason": "test"},
        ]
        self.publish()
        with mock.patch.object(verify, "MAX_NOT_RUN_PAIRS", 7):
            self.assertIn("not_run pair limit exceeded", self.checks(self.result(0)))

    def test_not_run_row_and_item_limits_are_enforced(self):
        with mock.patch.object(verify, "MAX_NOT_RUN_ROWS", len(self.report["not_run"]) - 1):
            self.assertIn("not_run row limit exceeded", self.checks(self.result(0)))
        self.report["not_run"] = [{"actions": ["a", "b", "c"], "scales": [1, 2, 3], "reason": "test"}]
        self.publish()
        with mock.patch.object(verify, "MAX_NOT_RUN_ITEMS", 5):
            self.assertIn("not_run item limit exceeded", self.checks(self.result(0)))

    def test_not_run_validates_scales_even_when_actions_empty(self):
        self.report["not_run"] = [{"actions": [], "scales": ["invalid"], "reason": "test"}]
        self.publish()
        self.assertIn("invalid nonnegative integer", self.checks(self.result(0)))

    def test_required_unsupported_scope_cannot_disappear(self):
        self.report["unsupported"].pop()
        self.publish()
        self.assertIn("evidence unsupported boundaries", self.checks(self.result()))

    def test_rf3_spot_check_cannot_be_promoted_to_full_coverage(self):
        self.report["rf3_verification"]["dataset_coverage_complete"] = True
        self.publish()
        self.assertIn("RF3 spot-check boundary", self.checks(self.result()))

    def test_rf3_count_cannot_be_boolean(self):
        self.report["rf3_verification"]["verified_checkpoint_count"] = True
        self.publish()
        self.assertIn("invalid nonnegative integer", self.checks(self.result(0)))

    def test_configured_payload_must_match_raw_byte_aggregate(self):
        stage = self.report["stages"][1]
        stage.update(action="random_read", bytes=4096, timed_bytes=4096, MiB=0.003906,
                     timed_MiB=0.003906, MiB_per_second=0.003906, client_payload_bytes_argument=2048)
        self.report["plan"] = {"data_payload_bytes": 4096, "append_payload_bytes": 1024}
        self.report["actual_matrix"] = {"random_read": [{"scale": 2, "concurrency": [1]}]}
        self.edit_worker(1, lambda worker: worker.update(action="random_read", bytes=4096, timed_bytes=4096))
        self.publish()
        result = self.result()
        self.assertIn("plan payload versus raw aggregate", self.checks(result))
        self.assertEqual(result["raw_aggregate_bytes_per_operation"]["random_read"], [2048])

    def test_known_client_verification_counts_use_per_worker_sampling(self):
        cases = (
            ("random_read", 1000, 1000, 32, 32),
            ("verify_dataset", 1000, 64, 32, 32),
            ("rename", 1000, 1000, 32, 1),
            ("delete", 10000, 10000, 2050, 3),
            ("chunk_write", "operations=128", 128, 65, 3),
            ("seed_data", 1000, 1000, 32, 3),
            ("random_write", 1000, 1000, 32, 3),
            ("append", 1000, 1000, 32, 3),
            ("cas_race", 2, 2, 1, 1),
        )
        for action, scale, requested, operations, expected in cases:
            with self.subTest(action=action):
                self.assertEqual(verify.expected_verified_count(
                    {"action": action, "scale": scale, "requested": requested},
                    {"operations": operations}), expected)

    def test_random_read_requires_full_client_reported_verification(self):
        stage = self.report["stages"][1]
        stage["action"] = "random_read"
        self.report["actual_matrix"] = {"random_read": [{"scale": 2, "concurrency": [1]}]}
        self.edit_worker(1, lambda worker: worker.update(action="random_read", verified=1))
        self.publish()
        self.assertIn("worker expected readback count", self.checks(self.result()))

    def test_sampled_write_requires_expected_worker_sample_count(self):
        stage = self.report["stages"][1]
        stage["action"] = "random_write"
        self.report["actual_matrix"] = {"random_write": [{"scale": 2, "concurrency": [1]}]}
        self.edit_worker(1, lambda worker: worker.update(action="random_write", verified=1))
        self.publish()
        self.assertIn("worker expected readback count", self.checks(self.result()))

    def test_sync_requires_every_worker_setup_barrier(self):
        stage = self.report["stages"][1]
        stage["action"] = "sync"
        self.report["actual_matrix"] = {"sync": [{"scale": 2, "concurrency": [1]}]}
        self.edit_worker(1, lambda worker: worker.update(action="sync"))
        self.publish()
        self.assertIn("sync setup barrier", self.checks(self.result()))

    def test_read_checksum_aggregates_raw_worker_digest(self):
        stage = self.report["stages"][1]
        worker_sha = "a" * 64
        stage.update(action="random_read", bytes=4096, timed_bytes=4096, MiB=0.003906,
                     timed_MiB=0.003906, MiB_per_second=0.003906, verified_operations=2,
                     checksum_bytes=4096, checksum_sha256=sha(worker_sha.encode()))
        self.report["actual_matrix"] = {"random_read": [{"scale": 2, "concurrency": [1]}]}
        self.edit_worker(1, lambda worker: worker.update(
            action="random_read", bytes=4096, timed_bytes=4096, verified=2,
            checksum_bytes=4096, checksum_sha256=worker_sha))
        self.publish()
        result = self.result()
        self.assertEqual(result["failures"], [])
        self.assertTrue(any("client-reported" in item for item in result["degraded"]))
        self.edit_worker(1, lambda worker: worker.update(checksum_sha256="b" * 64))
        self.assertIn("raw checksum aggregation", self.checks(self.result()))

    def test_nonintegral_average_is_not_fabricated(self):
        stage = self.report["stages"][1]
        stage.update(action="random_read", bytes=4097, timed_bytes=4097, MiB=0.003907,
                     timed_MiB=0.003907, MiB_per_second=0.003907)
        self.report["actual_matrix"] = {"random_read": [{"scale": 2, "concurrency": [1]}]}
        self.edit_worker(1, lambda worker: worker.update(action="random_read", bytes=4097, timed_bytes=4097))
        self.publish()
        result = self.result()
        self.assertIn("raw aggregate payload divisibility", self.checks(result))
        self.assertNotIn("random_read", result["raw_aggregate_bytes_per_operation"])

    def test_explicit_retained_source_and_binaries_are_rehashed(self):
        source = self.root / "src"
        (source / "scripts").mkdir(parents=True)
        harness = source / "scripts/benchmark-multiwriter.py"
        client_source = source / "scripts/benchmark-multiwriter-client.go"
        product = self.root / "product"
        client = self.root / "client"
        for path, value in ((harness, b"harness"), (client_source, b"source"),
                            (product, b"product"), (client, b"client")):
            path.write_bytes(value)
        self.report["environment"] = {
            "source_root": str(source), "harness_sha256": sha(b"harness"),
            "tracked_harness_sha256": sha(b"harness"), "client_source_sha256": sha(b"source"),
            "binary": str(product), "binary_sha256": sha(b"product"),
            "client": str(client), "client_sha256": sha(b"client"),
        }
        self.publish()
        provenance = {"source_root": str(source), "binary": str(product), "client": str(client)}
        result = self.result(provenance=provenance)
        self.assertEqual(result["failures"], [])
        self.assertEqual(result["sha256"]["retained_product_binary"], sha(b"product"))
        self.assertEqual(result["sha256"]["retained_client_binary"], sha(b"client"))
        self.assertEqual(result["sha256"]["retained_harness"], sha(b"harness"))
        self.assertTrue(any("Git commit/tree" in item for item in result["degraded"]))
        product.write_bytes(b"modified")
        self.assertIn("retained binary SHA: binary", self.checks(self.result(provenance=provenance)))

    def test_explicit_binary_symlink_is_not_followed(self):
        product = self.root / "product-link"
        product.symlink_to(self.paths["report"])
        self.report["environment"] = {"binary": str(product)}
        self.publish()
        result = self.result(provenance={"binary": str(product)})
        self.assertEqual(result["status"], "FAIL")
        self.assertIn("hash input cannot be safely opened", self.checks(result))

    def test_measured_and_setup_counters_are_rebuilt(self):
        self.report["object_limit"]["cumulative_measured_operations_all_stages"] = 4
        self.publish()
        self.assertIn("stage accounting: cumulative_measured_operations_all_stages", self.checks(self.result()))

    def test_duplicate_stage_key_is_detected(self):
        self.report["stages"].append(dict(self.report["stages"][1]))
        self.publish()
        self.assertIn("duplicate stage key", self.checks(self.result()))

    def test_symlinked_worker_is_refused(self):
        path = self.work / "results/lookup-n2-c1/worker-0.json"
        path.unlink()
        path.symlink_to(self.paths["report"])
        result = self.result()
        self.assertEqual(result["status"], "FAIL")
        self.assertIn("input cannot be safely opened", self.checks(result))

    def test_hardlinked_worker_is_refused_before_reading(self):
        path = self.work / "results/lookup-n2-c1/worker-0.json"
        path.unlink()
        os.link(self.paths["report"], path)
        self.assertIn("multiply linked input refused", self.checks(self.result()))

    def test_symlinked_parent_directory_is_refused(self):
        path = self.root / "redirect"
        path.symlink_to(self.root, target_is_directory=True)
        redirected = dict(self.paths, report=str(path / "report.json"))
        result = verify.Verifier(redirected).verify()
        self.assertEqual(result["status"], "FAIL")

    @unittest.skipUnless(hasattr(os, "fork") and os.geteuid() == 0, "requires root to exercise a real unprivileged UID")
    def test_nonroot_traversal_keeps_atime_and_does_not_downgrade_final_noatime(self):
        os.chmod(self.root, 0o755)
        ancestor = self.root / "ancestor"
        leaf = ancestor / "owned"
        leaf.mkdir(parents=True, mode=0o755)
        evidence = leaf / "evidence.json"
        evidence.write_bytes(b'{}')
        os.chown(leaf, 65534, 65534)
        os.chown(evidence, 65534, 65534)
        blocked = ancestor / "nonowned"
        blocked.mkdir(mode=0o755)
        blocked_file = blocked / "nonowned.json"
        blocked_file.write_bytes(b'{}')
        for path in (self.root, ancestor, leaf, evidence, blocked, blocked_file):
            info = os.stat(path)
            os.utime(path, ns=(1_600_000_000_000_000_000, info.st_mtime_ns))
        before = {path: os.stat(path).st_atime_ns for path in
                  (self.root, ancestor, leaf, evidence, blocked, blocked_file)}
        pid = os.fork()
        if pid == 0:
            try:
                os.setgroups([])
                os.setgid(65534)
                os.setuid(65534)
                if (verify.read_regular(str(evidence)) != b'{}' or
                        verify.hash_regular(str(evidence)) != sha(b'{}') or
                        verify.directory_names(str(leaf)) != ["evidence.json"]):
                    os._exit(2)
                for action in (lambda: verify.read_regular(str(blocked_file)),
                               lambda: verify.hash_regular(str(blocked_file)),
                               lambda: verify.directory_names(str(blocked))):
                    try:
                        action()
                    except verify.Refused:
                        continue
                    os._exit(3)
            except BaseException:
                os._exit(4)
            os._exit(0)
        _, status = os.waitpid(pid, 0)
        self.assertEqual(os.waitstatus_to_exitcode(status), 0)
        self.assertEqual({path: os.stat(path).st_atime_ns for path in before}, before)

    def test_fifo_input_is_refused_without_blocking(self):
        path = Path(self.paths["report"])
        path.unlink()
        os.mkfifo(path)
        self.assertIn("input is not a bounded regular file", self.checks(self.result()))

    def test_special_files_are_rejected_before_ordinary_open(self):
        fifo = self.root / "isolated-fifo"
        os.mkfifo(fifo)
        candidates = [fifo]
        device = self.root / "isolated-character-device"
        try:
            os.mknod(device, stat.S_IFCHR | 0o600, os.makedev(1, 3))
        except PermissionError:
            pass
        else:
            candidates.append(device)
        real_open = os.open
        for path in candidates:
            for action in (verify.read_regular, verify.hash_regular):
                with self.subTest(kind=path.name, action=action.__name__):
                    calls = []

                    def record_open(name, flags, *args, **kwargs):
                        if name == path.name or (isinstance(name, str) and name.startswith("/proc/self/fd/")):
                            calls.append((name, flags))
                        return real_open(name, flags, *args, **kwargs)

                    with mock.patch.object(verify.os, "open", side_effect=record_open):
                        with self.assertRaisesRegex(verify.Refused, "input is not a bounded regular file"):
                            action(str(path))
                    self.assertEqual(len(calls), 1)
                    self.assertEqual(calls[0][0], path.name)
                    self.assertTrue(calls[0][1] & os.O_PATH)

    def test_credential_and_data1_paths_rejected_lexically(self):
        for path in ("/tmp/credentials/client.json", "/data1/work/report.json", "/tmp/.ssh/id"):
            with self.subTest(path=path), self.assertRaises(verify.Refused):
                verify.canonical(path)

    def test_dot_and_relative_path_rejected(self):
        for path in ("relative.json", "/tmp/../private.json", "/tmp/./file.json"):
            with self.subTest(path=path), self.assertRaises(verify.Refused):
                verify.canonical(path)

    def test_duplicate_json_keys_refused(self):
        Path(self.paths["manifest"]).write_bytes(b'{"version":1,"version":1}')
        self.assertIn("invalid JSON", self.checks(self.result()))

    def test_json_structural_limit_precedes_container_decoding(self):
        encoded = b'{"values":[' + b'{},' * 100 + b'{}]}'
        with mock.patch.object(verify, "MAX_JSON_STRUCTURAL_TOKENS", 20):
            with mock.patch.object(verify.json, "loads", side_effect=AssertionError("decoded too early")):
                with self.assertRaisesRegex(verify.Refused, "JSON structural token limit exceeded"):
                    verify.parse_json(encoded)

    def test_json_structural_scanner_ignores_escaped_string_content(self):
        encoded = body({"value": '{[,:\\"' * 50})
        with mock.patch.object(verify, "MAX_JSON_STRUCTURAL_TOKENS", 3):
            self.assertEqual(verify.parse_json(encoded)["value"], '{[,:\\"' * 50)

    def test_nonfinite_json_refused(self):
        Path(self.paths["manifest"]).write_bytes(b'{"version":NaN}')
        self.assertIn("invalid JSON", self.checks(self.result()))

    def test_unrepresentable_or_oversized_json_floats_are_refused(self):
        for literal in (b"1e999", b"-1e999", b"1e-999", b"-1e-999", b"0." + b"0" * 127):
            with self.subTest(literal=literal):
                Path(self.paths["manifest"]).write_bytes(b'{"version":' + literal + b"}")
                result = self.result()
                self.assertEqual(result["status"], "FAIL")
                self.assertIn("invalid JSON", self.checks(result))

    def test_representable_json_floats_remain_supported(self):
        for literal in (b"0.0", b"-0.0", b"0e-999", b"1.25", b"5e-324"):
            with self.subTest(literal=literal):
                parsed = verify.parse_json(b'{"value":' + literal + b"}")
                self.assertTrue(verify.math.isfinite(parsed["value"]))

    def test_json_integer_bounds_do_not_depend_on_interpreter_limit(self):
        previous = sys.get_int_max_str_digits() if hasattr(sys, "get_int_max_str_digits") else None
        try:
            if previous is not None:
                sys.set_int_max_str_digits(0)
            for literal in (b"9" * 5000, b"-" + b"9" * 5000,
                            str(1 << 128).encode(), b"-" + str(1 << 128).encode()):
                with self.subTest(size=len(literal), negative=literal.startswith(b"-")):
                    with self.assertRaisesRegex(verify.Refused, "invalid JSON"):
                        verify.parse_json(b'{"value":' + literal + b"}")
            for value in (0, -1, verify.MAX_JSON_INTEGER, -verify.MAX_JSON_INTEGER):
                with self.subTest(valid=value):
                    parsed = verify.parse_json(b'{"value":' + str(value).encode() + b"}")
                    self.assertEqual(parsed["value"], value)
        finally:
            if previous is not None:
                sys.set_int_max_str_digits(previous)

    def test_oversized_decimal_log_fields_are_rejected_without_conversion(self):
        path = Path(self.paths["log"])
        original = path.read_text().splitlines()
        for before, after in (("ops=2", "ops=" + "9" * 5000),
                              ("c=1", "c=" + "9" * 5000),
                              ("wall=1.125s", "wall=" + "9" * 5000 + ".125s"),
                              ("p50=10us", "p50=" + "9" * 5000 + "us"),
                              ("bytes=0", "bytes=" + "9" * 5000)):
            with self.subTest(field=before):
                lines = original.copy()
                lines[0] = lines[0].replace(before, after, 1)
                path.write_text("\n".join(lines) + "\n")
                result = self.result(limit=0)
                self.assertEqual(result["status"], "FAIL")
                self.assertIn("log stage order", self.checks(result))

    def convert_to_list(self):
        stage = self.report["stages"][1]
        stage.update(action="list", pages=1, entries=2, p95_us=10, p99_us=10, latency_sample_count=1,
                     list_expected_entries=2, list_unique_entries=2, list_unique_inodes_per_worker_sum=2,
                     list_global_unique_inodes=2, list_global_inode_uniqueness_verified=True,
                     pages_per_second=1.0, entries_per_page=2.0)
        directory = Path(stage["results_directory"])
        sidecar = struct.pack("<QQ", 11, 12)
        (directory / "worker-0.inodes.bin").write_bytes(sidecar)
        stage["list_inode_sidecars"] = {"files": 1, "bytes": len(sidecar),
                                         "sha256_of_concatenated_worker_sidecars": sha(sidecar)}
        self.report["actual_matrix"] = {"list": [{"scale": 2, "concurrency": [1]}]}
        self.edit_worker(1, lambda worker: worker.update(
            action="list", operations=1, pages=1, entries=2, list_expected=2, list_unique=2,
            list_unique_inodes=2, latency_buckets=[{"upper_us": 10, "count": 1}],
            checks={"list_exact_name_and_per_worker_inode_uniqueness": "true"}))
        self.publish()

    def test_list_reconstructs_inode_sidecar(self):
        self.convert_to_list()
        result = self.result()
        self.assertEqual(result["failures"], [])
        self.assertEqual(result["status"], "INCOMPLETE")

    def test_evidence_list_population_must_match_each_worker_partition(self):
        self.convert_to_list()
        stage = self.report["stages"][1]
        directory = Path(stage["results_directory"])
        evidence_directory = directory.with_name("list-n1000-c2")
        directory.rename(evidence_directory)
        stage.update(key="list-n1000-c2", results_directory=str(evidence_directory),
                     scale=1000, scale_kind="namespace-population", seeded_dataset_population=1000,
                     concurrency=2, requested=1000, operations=1000, successes=1000,
                     pages=2, entries=1000, ops_per_second=1000.0,
                     p50_us=10, p95_us=10, p99_us=10, latency_sample_count=2,
                     list_expected_entries=1000, list_unique_entries=1000,
                     list_unique_inodes_per_worker_sum=1000, list_global_unique_inodes=1000,
                     pages_per_second=2.0, entries_per_page=500.0)
        self.report["actual_matrix"] = {"list": [{"scale": 1000, "concurrency": [2]}]}
        self.report["object_limit"].update(cumulative_measured_operations_all_stages=1000,
                                           max_measured_operations_per_stage=1000,
                                           max_requested_operations_per_stage=1000)
        (evidence_directory / "barrier/ready-1").write_bytes(b"")
        template = json.loads((evidence_directory / "worker-0.json").read_bytes())
        template.update(workers=2, requested=500, operations=1, pages=1, entries=500,
                        list_expected=500, list_unique=500, list_unique_inodes=500,
                        latency_buckets=[{"upper_us": 10, "count": 1}])
        for index in (0, 1):
            (evidence_directory / f"worker-{index}.json").write_bytes(body(dict(template, worker=index)))
            sidecar = b"".join(struct.pack("<Q", inode) for inode in range(index * 500 + 1, index * 500 + 501))
            (evidence_directory / f"worker-{index}.inodes.bin").write_bytes(sidecar)
        all_inodes = b"".join(struct.pack("<Q", inode) for inode in range(1, 1001))
        stage["list_inode_sidecars"] = {"files": 2, "bytes": len(all_inodes),
                                         "sha256_of_concatenated_worker_sidecars": sha(all_inodes)}
        self.publish()
        self.assertEqual(self.result()["failures"], [])

        stage["seeded_dataset_population"] = None
        self.publish()
        unknown = self.result()
        self.assertEqual(unknown["failures"], [])
        self.assertIn("list worker population geometry is not independently established", unknown["degraded"])
        stage["seeded_dataset_population"] = 999
        self.publish()
        self.assertIn("evidence list declared population geometry", self.checks(self.result()))
        stage["seeded_dataset_population"] = 1000
        stage["scale_kind"] = "operations"
        self.publish()
        self.assertIn("evidence list declared population geometry", self.checks(self.result()))
        stage["scale_kind"] = "namespace-population"

        first = dict(template, worker=0, entries=1000, list_expected=1000,
                     list_unique=1000, list_unique_inodes=1000)
        second = dict(template, worker=1, operations=0, pages=0, entries=0, list_expected=0,
                      list_unique=0, list_unique_inodes=0, latency_buckets=[],
                      measure_start_unix_ns=0, measure_finish_unix_ns=0)
        (evidence_directory / "worker-0.json").write_bytes(body(first))
        (evidence_directory / "worker-1.json").write_bytes(body(second))
        (evidence_directory / "worker-0.inodes.bin").write_bytes(all_inodes)
        (evidence_directory / "worker-1.inodes.bin").write_bytes(b"")
        stage.update(pages=1, latency_sample_count=1, pages_per_second=1.0, entries_per_page=1000.0)
        self.publish()
        self.assertIn("evidence list worker population partition", self.checks(self.result()))

    def test_unknown_list_population_geometry_is_explicitly_incomplete(self):
        self.convert_to_list()
        checked = self.result()
        self.assertEqual(checked["failures"], [])
        self.assertIn("list worker population geometry is not independently established", checked["degraded"])

    def test_list_sidecar_file_count_cannot_be_boolean(self):
        self.convert_to_list()
        self.report["stages"][1]["list_inode_sidecars"]["files"] = True
        self.publish()
        self.assertIn("invalid nonnegative integer", self.checks(self.result()))

    def test_list_report_identity_projections_must_match_raw(self):
        self.convert_to_list()
        self.report["stages"][1].update(list_expected_entries=999, list_unique_entries=999,
                                         list_unique_inodes_per_worker_sum=999,
                                         list_global_inode_uniqueness_verified=False,
                                         entries_per_page=99.0, pages_per_second=99.0)
        self.publish()
        checks = self.checks(self.result())
        for name in ("list_expected_entries", "list_unique_entries", "list_unique_inodes_per_worker_sum"):
            self.assertIn("list raw projection: " + name, checks)
        self.assertIn("list uniqueness projection", checks)
        self.assertIn("list entries per page", checks)
        self.assertIn("list pages per second", checks)

    def test_list_worker_must_read_its_expected_entries(self):
        self.convert_to_list()
        self.edit_worker(1, lambda worker: worker.update(list_expected=1))
        self.assertIn("list worker entries versus expected", self.checks(self.result()))

    def setup_cas_race(self):
        stage = self.report["stages"][1]
        stage.update(action="cas_race", concurrency=2, p50_us=10, p95_us=10, p99_us=10,
                     verified_operations=2)
        self.report["actual_matrix"] = {"cas_race": [{"scale": 2, "concurrency": [2]}]}
        directory = Path(stage["results_directory"])
        (directory / "barrier/ready-1").write_bytes(b"")
        base = json.loads((directory / "worker-0.json").read_bytes())
        base.update(action="cas_race", workers=2, requested=1, operations=1, verified=1,
                    latency_buckets=[{"upper_us": 10, "count": 1}])
        projection = []
        for index, outcome in ((0, "winner"), (1, "loser")):
            source = "absent" if outcome == "winner" else "b" * 64
            checks = {"cas_race_outcome": outcome, "cas_race_target_checksum": "a" * 64,
                      "cas_race_source_checksum": source, "cas_race_verified": "true"}
            (directory / f"worker-{index}.json").write_bytes(body(dict(base, worker=index, checks=checks)))
            projection.append({"worker": index, "outcome": outcome, "target_checksum": "a" * 64,
                               "source_checksum": source})
        stage["cas_race_outcomes"] = projection
        self.publish()
        return directory

    def test_cas_checksums_and_report_projection_match_raw(self):
        directory = self.setup_cas_race()
        self.assertEqual(self.result()["failures"], [])
        path = directory / "worker-1.json"
        worker = json.loads(path.read_bytes())
        worker["checks"]["cas_race_target_checksum"] = "c" * 64
        path.write_bytes(body(worker))
        checks = self.checks(self.result())
        self.assertIn("CAS raw target checksum agreement", checks)
        self.assertIn("CAS outcome projection", checks)
        worker["checks"]["cas_race_target_checksum"] = "a" * 64
        worker["checks"]["cas_race_source_checksum"] = "invalid"
        path.write_bytes(body(worker))
        self.assertIn("CAS raw checksum format", self.checks(self.result()))

    def test_list_sidecar_tamper_is_detected(self):
        self.convert_to_list()
        path = self.work / "results/lookup-n2-c1/worker-0.inodes.bin"
        path.write_bytes(struct.pack("<QQ", 11, 11))
        result = self.result()
        self.assertIn("sidecar ordering", self.checks(result))
        self.assertIn("list sidecar digest", self.checks(result))

    def test_actual_sidecar_limit_applies_before_unpacking(self):
        directory = self.root / "oversized-sidecars"
        directory.mkdir()
        (directory / "worker-0.inodes.bin").write_bytes(struct.pack("<QQQQ", 1, 2, 3, 4))
        checker = verify.Verifier(self.paths)
        with mock.patch.object(verify, "MAX_RECORDS", 3), mock.patch.object(verify.struct, "iter_unpack") as unpack:
            with self.assertRaisesRegex(verify.Refused, "actual list sidecar count exceeds cap"):
                checker.verify_sidecars(str(directory), 1, [{"list_unique_inodes": 0}], "list-test")
            unpack.assert_not_called()

    def test_actual_sidecar_limit_is_cumulative_across_workers(self):
        directory = self.root / "many-sidecars"
        directory.mkdir()
        (directory / "worker-0.inodes.bin").write_bytes(struct.pack("<QQ", 1, 2))
        (directory / "worker-1.inodes.bin").write_bytes(struct.pack("<QQ", 3, 4))
        checker = verify.Verifier(self.paths)
        with mock.patch.object(verify, "MAX_RECORDS", 3):
            with self.assertRaisesRegex(verify.Refused, "actual list sidecar count exceeds cap"):
                checker.verify_sidecars(str(directory), 2, [{"list_unique_inodes": 0}] * 2, "list-test")

    def add_range_stage(self):
        barrier = self.work / "correctness-range-barrier"
        barrier.mkdir()
        for name in ("start", "ready-0", "ready-1"):
            (barrier / name).write_bytes(b"")
        for worker in (0, 1):
            result = {"action": "range_write", "worker": worker, "workers": 2, "requested": 0,
                      "operations": 16, "failures": 0, "bytes": 16 << 20, "timed_bytes": 16 << 20,
                      "measure_start_unix_ns": 1_000_000_000, "measure_finish_unix_ns": 2_000_000_000,
                      "latency_buckets": [{"upper_us": 10, "count": 16}]}
            (self.work / f"correctness-range-{worker}.json").write_bytes(body(result))
        checks = {"shared_sha256": "a" * 64}
        (self.work / "correctness-verify.json").write_bytes(body({
            "action": "verify_shared", "failures": 0, "verified": 32, "checksum_bytes": 32 << 20,
            "checks": checks,
        }))
        stage = {"key": "correctness-disjoint-ranges", "action": "multi_writer_disjoint_ranges",
                 "scale": 32, "concurrency": 2, "requested": 32, "operations": 32, "successes": 32,
                 "failures": 0, "errors": [], "bytes": 32 << 20, "timed_bytes": 32 << 20,
                 "MiB": 32.0, "wall_seconds": 1.0, "global_measurement_seconds": 1.0,
                 "global_first_start_unix_ns": 1_000_000_000, "global_last_finish_unix_ns": 2_000_000_000,
                 "ops_per_second": 32.0, "MiB_per_second": 32.0,
                 "p50_us": 10, "p95_us": 10, "p99_us": 10, "details": checks, "range_writer_operations": 32}
        self.report["stages"].insert(1, stage)
        self.report["object_limit"].update(cumulative_measured_operations_all_stages=34,
                                           max_measured_operations_per_stage=32,
                                           max_requested_operations_per_stage=32)
        self.report["actual_matrix"]["multi_writer_disjoint_ranges"] = [{"scale": 32, "concurrency": [2]}]
        self.publish()

    def test_realistic_range_stage_uses_separate_raw_files(self):
        self.add_range_stage()
        result = self.result()
        self.assertEqual(result["failures"], [])
        self.assertEqual(result["counts"]["raw_stages_checked"], 3)
        self.assertTrue(any("range wall time" in item for item in result["degraded"]))

    def test_range_verification_shares_writer_json_byte_budget(self):
        self.add_range_stage()
        paths = [self.work / f"correctness-range-{index}.json" for index in (0, 1)]
        paths.append(self.work / "correctness-verify.json")
        cap = sum(path.stat().st_size for path in paths) - 1
        with mock.patch.object(verify, "MAX_STAGE_WORKER_JSON_BYTES", cap):
            result = self.result()
        self.assertIn("stage worker JSON byte limit exceeded", self.checks(result))

    def test_range_verification_shares_writer_structural_token_budget(self):
        self.add_range_stage()
        paths = [self.work / f"correctness-range-{index}.json" for index in (0, 1)]
        paths.append(self.work / "correctness-verify.json")
        cap = sum(verify.json_structural_tokens(path.read_bytes()) for path in paths) - 1
        with mock.patch.object(verify, "MAX_STAGE_JSON_STRUCTURAL_TOKENS", cap):
            result = self.result()
        self.assertIn("stage JSON structural token limit exceeded", self.checks(result))

    def test_range_verification_failure_count_cannot_be_boolean(self):
        self.add_range_stage()
        path = self.work / "correctness-verify.json"
        result = json.loads(path.read_bytes())
        result["failures"] = False
        path.write_bytes(body(result))
        self.assertIn("invalid nonnegative integer", self.checks(self.result()))

    def test_range_verification_error_is_not_ignored_or_echoed(self):
        self.add_range_stage()
        path = self.work / "correctness-verify.json"
        result = json.loads(path.read_bytes())
        result["error"] = "private-readback-error"
        path.write_bytes(body(result))
        checked = self.result()
        self.assertIn("range verification error", self.checks(checked))
        self.assertNotIn("private-readback-error", json.dumps(checked))
        result["error"] = False
        path.write_bytes(body(result))
        self.assertIn("invalid range verification error", self.checks(self.result()))

    def test_range_stage_requires_each_writer_to_cover_half(self):
        self.add_range_stage()
        path = self.work / "correctness-range-0.json"
        result = json.loads(path.read_bytes())
        result["bytes"] = 0
        path.write_bytes(body(result))
        self.assertIn("range workload geometry", self.checks(self.result()))

    def test_range_writer_operation_projection_must_match_raw(self):
        self.add_range_stage()
        self.report["stages"][1]["range_writer_operations"] = 30
        self.publish()
        self.assertIn("range writer operations projection", self.checks(self.result()))

    def test_snapshot_math_is_checked_but_stdout_is_unproven(self):
        stage = {"key": "snapshot-before-1m-n100000", "action": "snapshot_create",
                 "scale": 100000, "concurrency": 1, "requested": 1, "operations": 1, "successes": 1,
                 "failures": 0, "errors": [], "bytes": 1024, "timed_bytes": 1024, "MiB": 0.000977,
                 "wall_seconds": 1.0, "global_measurement_seconds": 1.0, "ops_per_second": 1.0,
                 "MiB_per_second": 0.000977, "p50_us": 1000000, "p95_us": 1000000, "p99_us": 1000000,
                 "snapshot": {"bytes": 1024, "sha256": "b" * 64}}
        self.report["stages"].append(stage)
        self.report["object_limit"]["cumulative_measured_operations_all_stages"] = 3
        self.report["actual_matrix"]["snapshot_create"] = [{"scale": 100000, "concurrency": [1]}]
        self.publish()
        result = self.result()
        self.assertEqual(result["failures"], [])
        self.assertEqual(result["counts"]["snapshot_stages_unverifiable"], 1)
        self.assertEqual(result["status"], "INCOMPLETE")
        stage["p95_us"] = 1
        self.publish()
        self.assertIn("snapshot reported percentile", self.checks(self.result()))

    def test_snapshot_overflow_returns_sanitized_json_through_cli(self):
        secret = "DO_NOT_PRINT_SYNTHETIC_SECRET"
        stage = {"key": "snapshot-before-1m-n100000", "action": "snapshot_create",
                 "scale": 100000, "concurrency": 1, "requested": 1, "operations": 1, "successes": 1,
                 "failures": 0, "errors": [], "bytes": 1024, "timed_bytes": 1024, "MiB": 0.000977,
                 "wall_seconds": 1e308, "global_measurement_seconds": 1e308, "ops_per_second": 0.0,
                 "MiB_per_second": 0.0, "p50_us": 1, "p95_us": 1, "p99_us": 1,
                 "snapshot": {"bytes": 1024, "sha256": "b" * 64}, "details": {"private": secret}}
        self.report["stages"].append(stage)
        self.report["object_limit"]["cumulative_measured_operations_all_stages"] = 3
        self.report["actual_matrix"]["snapshot_create"] = [{"scale": 100000, "concurrency": [1]}]
        args = [value for name in ("report", "summary", "manifest", "log", "work")
                for value in ("--" + name, self.paths[name])]
        # The first value stays finite after conversion to microseconds;
        # the second overflows only during multiplication, not JSON parsing.
        for elapsed, check in ((1e302, "snapshot reported percentile"),
                               (1e308, "snapshot duration exceeds supported range")):
            with self.subTest(elapsed=elapsed):
                stage["wall_seconds"] = stage["global_measurement_seconds"] = elapsed
                self.publish()
                completed = subprocess.run([sys.executable, "-B", str(SCRIPT), *args], capture_output=True,
                                           text=True, check=False, timeout=10)
                self.assertEqual(completed.returncode, 1)
                self.assertEqual(completed.stderr, "")
                self.assertNotIn(secret, completed.stdout)
                result = json.loads(completed.stdout)
                self.assertEqual(result["status"], "FAIL")
                self.assertFalse(result["success"])
                self.assertIn(check, self.checks(result))

    def test_output_does_not_echo_input_commands_or_secret(self):
        secret = "DO_NOT_PRINT_TEST_SECRET"
        self.report["commands"] = {"runner": [secret]}
        self.report["stages"][1]["key"] = secret
        self.publish()
        output = io.StringIO()
        args = [value for name in ("report", "summary", "manifest", "log", "work")
                for value in ("--" + name, self.paths[name])]
        with contextlib.redirect_stdout(output), mock.patch.object(verify, "evidence_spec", return_value=self.fixture_spec()):
            code = verify.main(args)
        self.assertEqual(code, 1)
        self.assertNotIn(secret, output.getvalue())


if __name__ == "__main__":
    unittest.main()
