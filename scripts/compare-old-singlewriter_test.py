#!/usr/bin/env python3
"""Static and unit tests for the legacy/current comparison coordinator."""

import importlib.util
import io
import contextlib
import hashlib
import json
from pathlib import Path
import stat
import tempfile
import types
import unittest
from unittest.mock import patch


MODULE_PATH = Path(__file__).with_name("compare-old-singlewriter.py")
SPEC = importlib.util.spec_from_file_location("compare_old_singlewriter", MODULE_PATH)
COMPARE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(COMPARE)


class FileRecordFloorTest(unittest.TestCase):
    def args(self, *, rounds=3, scales=(1000, 10000), verify_every=64):
        return types.SimpleNamespace(
            rounds=rounds, scales=scales, verify_every=verify_every,
            work_root=Path("/srv/compactfs-xfs/disk2"),
        )

    def test_declared_3_by_1k_10k_already_exceeds_limit_without_other_storage(self):
        floor = COMPARE.file_record_floor(self.args())
        self.assertEqual(floor["logical_operations"], 965097)
        self.assertEqual(floor["leader_create_authority_and_raft_records"], 66000)
        self.assertEqual(floor["minimum_total"], 1031097)
        self.assertEqual(floor["status"], "known_exceeds_limit")
        with self.assertRaisesRegex(COMPARE.CompareError, "1,031,097"):
            COMPARE.require_file_record_floor(self.args())

    def test_default_matrix_is_preserved_but_cannot_execute_over_limit(self):
        args = self.args(scales=(1000, 10000, 100000))
        with self.assertRaisesRegex(COMPARE.CompareError, "no workload started"):
            COMPARE.require_file_record_floor(args)

    def test_small_matrix_floor_does_not_claim_complete_budget_or_pass(self):
        floor = COMPARE.require_file_record_floor(self.args(scales=(1000,)))
        self.assertEqual(floor["minimum_total"], 96414)
        self.assertEqual(floor["status"], "not_proven")
        self.assertTrue(floor["omitted"])

    def test_small_scale_warmup_and_sample_rounding(self):
        # One current stage set (17), one legacy set (12), 10+7 warmups,
        # two constant checks, three sampled readbacks and two log records.
        floor = COMPARE.file_record_floor(self.args(rounds=1, scales=(1,)))
        self.assertEqual(floor["minimum_total"], 53)
        full = COMPARE.file_record_floor(self.args(rounds=1, scales=(65,), verify_every=1))
        self.assertEqual(full["minimum_total"], 31 * 65 + 17 * 64 + 2 + 3 * 65)

    def test_execute_refuses_before_run_directory_build_or_process(self):
        with patch.object(COMPARE.tempfile, "mkdtemp", side_effect=AssertionError("created run")), \
                patch.object(COMPARE, "build_legacy", side_effect=AssertionError("built ELF")), \
                patch.object(COMPARE, "run", side_effect=AssertionError("started child")):
            with self.assertRaisesRegex(COMPARE.CompareError, "cumulative 1,000,000"):
                COMPARE.execute(self.args(), {})

    def test_execute_rejects_broad_root_before_floor_build_or_process(self):
        args = self.args()
        args.work_root = Path("/srv/compactfs-xfs")
        args.allow_any_work_root = True
        with patch.object(COMPARE, "require_file_record_floor", side_effect=AssertionError("floor after root")), \
                patch.object(COMPARE.tempfile, "mkdtemp", side_effect=AssertionError("created run")), \
                patch.object(COMPARE, "build_legacy", side_effect=AssertionError("built ELF")), \
                patch.object(COMPARE, "run", side_effect=AssertionError("started child")):
            with self.assertRaisesRegex(COMPARE.CompareError, "disk2 or disk4"):
                COMPARE.execute(args, {})

    def test_execute_rejects_symlink_escape_before_floor_build_or_process(self):
        with tempfile.TemporaryDirectory(dir="/srv/compactfs-xfs/disk2") as temporary:
            link = Path(temporary) / "escape"
            link.symlink_to(Path("/root"), target_is_directory=True)
            args = self.args()
            args.work_root = link
            args.allow_any_work_root = True
            with patch.object(COMPARE, "require_file_record_floor", side_effect=AssertionError("floor after root")), \
                    patch.object(COMPARE.tempfile, "mkdtemp", side_effect=AssertionError("created run")):
                with self.assertRaisesRegex(COMPARE.CompareError, "resolves outside"):
                    COMPARE.execute(args, {})

    def test_execute_accepts_owned_disk_root_before_existing_floor_guard(self):
        args = self.args()
        args.work_root = Path("/srv/compactfs-xfs/disk4")
        with patch.object(COMPARE, "require_file_record_floor", return_value={}) as floor, \
                patch.object(COMPARE.tempfile, "mkdtemp", side_effect=AssertionError("created run")):
            with self.assertRaises(AssertionError, msg="owned root reached work creation"):
                COMPARE.execute(args, {})
            floor.assert_called_once_with(args)

    def test_execute_rejects_symlink_loop_before_floor_build_or_process(self):
        with tempfile.TemporaryDirectory(dir="/srv/compactfs-xfs/disk2") as temporary:
            first = Path(temporary) / "first"
            second = Path(temporary) / "second"
            first.symlink_to(second)
            second.symlink_to(first)
            args = self.args()
            args.work_root = first
            with patch.object(COMPARE, "require_file_record_floor", side_effect=AssertionError("floor after root")), \
                    patch.object(COMPARE.tempfile, "mkdtemp", side_effect=AssertionError("created run")):
                with self.assertRaisesRegex(COMPARE.CompareError, "cannot be resolved"):
                    COMPARE.execute(args, {})


class StageNormalizationTest(unittest.TestCase):
    def test_first_distributed_commit_server_paths_include_cluster_commands(self):
        self.assertTrue(COMPARE.is_distributed_server_path("cmd/cluster.go"))
        self.assertTrue(COMPARE.is_distributed_server_path("cmd/cluster_meta.go"))
        self.assertTrue(COMPARE.is_distributed_server_path("cmd/cluster/gateway.go"))
        self.assertTrue(COMPARE.is_distributed_server_path("cmd/server/main.go"))
        self.assertFalse(COMPARE.is_distributed_server_path("cmd/blk.go"))
        self.assertFalse(COMPARE.is_distributed_server_path("fs/cluster/auth.go"))

    def test_current_sync_reopen_is_compared_as_legacy_sync(self):
        report = {
            "stages": [
                {"action": "sync_reopen", "scale": 1000, "concurrency": 1, "setup_only": False,
                 "failures": 0, "errors": [], "operations": 1000, "successes": 1000,
                 "ops_per_second": 12.5, "MiB_per_second": 0,
                 "p50_us": 100, "p95_us": 200, "p99_us": 300},
                {"action": "stat", "scale": 1000, "concurrency": 1, "setup_only": False,
                 "failures": 0, "errors": [], "operations": 1000, "successes": 1000,
                 "ops_per_second": 20, "MiB_per_second": 0,
                 "p50_ns": 500000, "p95_ns": 700000, "p99_ns": 900000},
                {"action": "stat", "scale": 1000, "concurrency": 1, "setup_only": True,
                 "failures": 0, "errors": [], "operations": 1000, "successes": 1000,
                 "ops_per_second": 999, "p50_us": 1},
            ]
        }
        stages = COMPARE.stage_index(report, legacy=False)
        self.assertIn(("sync", 1000), stages)
        self.assertIn(("stat", 1000), stages)
        self.assertEqual(stages[("stat", 1000)]["p50_us"], 500.0)
        self.assertEqual(stages[("stat", 1000)]["p99_us"], 900.0)

    def test_missing_failure_evidence_is_not_treated_as_success(self):
        base = {
            "action": "stat", "scale": 1000, "concurrency": 1, "setup_only": False,
            "failures": 0, "errors": [], "operations": 1000, "successes": 1000,
            "ops_per_second": 1, "p50_us": 1, "p95_us": 2, "p99_us": 3,
        }
        for legacy in (False, True):
            for field in ("failures", "errors"):
                stage = dict(base)
                del stage[field]
                with self.subTest(legacy=legacy, field=field):
                    with self.assertRaisesRegex(COMPARE.CompareError, f"lacks explicit {field}"):
                        COMPARE.stage_index({"stages": [stage]}, legacy=legacy)

    def test_duplicate_measured_stage_is_rejected(self):
        stage = {
            "action": "stat", "scale": 1000, "concurrency": 1, "setup_only": False,
            "failures": 0, "errors": [], "ops_per_second": 1, "p50_us": 1,
            "p95_us": 2, "p99_us": 3,
        }
        with self.assertRaises(COMPARE.CompareError):
            COMPARE.stage_index({"stages": [stage, dict(stage)]}, legacy=True)


    def test_failed_stage_is_not_summarized_as_measurement(self):
        stage = {
            "action": "write", "scale": 1000, "concurrency": 1, "setup_only": False,
            "failures": 1, "errors": ["boom"], "operations": 1000,
            "ops_per_second": 1, "p50_us": 1,
        }
        with self.assertRaises(COMPARE.CompareError):
            COMPARE.stage_index({"stages": [stage]}, legacy=True)

    def test_zero_operation_stage_is_rejected(self):
        stage = {
            "action": "stat", "scale": 1000, "concurrency": 1, "setup_only": False,
            "failures": 0, "errors": [], "operations": 0, "successes": 0,
            "ops_per_second": 1, "p50_us": 1, "p95_us": 2, "p99_us": 3,
        }
        with self.assertRaisesRegex(COMPARE.CompareError, "operations=0"):
            COMPARE.stage_index({"stages": [stage]}, legacy=True)


class ChildEnvironmentTest(unittest.TestCase):
    def test_isolated_home_reuses_parent_module_cache(self):
        with tempfile.TemporaryDirectory() as temporary:
            args = types.SimpleNamespace(gomaxprocs=2, gogc=200)
            env = COMPARE.child_env(Path(temporary) / "isolated-home", args)
        self.assertEqual(env["GOWORK"], "off")
        self.assertEqual(env["CGO_ENABLED"], "0")
        self.assertNotEqual(env["HOME"], str(Path.home()))
        if COMPARE.PARENT_GOMODCACHE:
            self.assertEqual(env["GOMODCACHE"], COMPARE.PARENT_GOMODCACHE)


class ProvenanceTest(unittest.TestCase):
    def test_source_record_sanitizes_credential_urls_and_reports_rewrite(self):
        with tempfile.TemporaryDirectory() as temporary:
            repo = Path(temporary) / "repo"
            repo.mkdir()
            COMPARE.run(["git", "init", "-q", str(repo)])
            (repo / "tracked.txt").write_text("evidence\n")
            COMPARE.run(["git", "-C", str(repo), "add", "tracked.txt"])
            COMPARE.run([
                "git", "-C", str(repo), "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                "commit", "-q", "-m", "test",
            ])
            commit = COMPARE.git(repo, "rev-parse", "HEAD")
            COMPARE.run([
                "git", "-C", str(repo), "remote", "add", "origin",
                "https://token:secret@example.com/org/repo.git?token=hidden",
            ])
            sanitized = COMPARE.source_record(repo, commit, "test", True)
            self.assertEqual(sanitized["remote"], "https://example.com/org/repo.git")
            self.assertTrue(sanitized["remote_sanitized"])
            COMPARE.run([
                "git", "-C", str(repo), "remote", "set-url", "origin",
                "https://example.com/org/repo.git",
            ])
            clean = COMPARE.source_record(repo, commit, "test", True)
            self.assertEqual(clean["remote"], "https://example.com/org/repo.git")
            self.assertFalse(clean["remote_sanitized"])

    def test_remote_sanitization_removes_credentials_and_url_secrets(self):
        cases = {
            "https://token@example.com/org/repo.git?access_token=secret":
                "https://example.com/org/repo.git",
            "https://user%3Asecret@example.com/org/repo.git?x=1#fragment":
                "https://example.com/org/repo.git",
            "ssh://user:password@[2001:db8::1]:2222/org/repo.git#fragment":
                "ssh://[2001:db8::1]:2222/org/repo.git",
            "git@github.com:lfhy/compactfs.git":
                "github.com:lfhy/compactfs.git",
            "user:secret@example.com:org/repo.git":
                "example.com:org/repo.git",
            "user:p@ss@example.com:org/repo.git":
                "<redacted-scp-remote>",
            "user:p@ss@[2001:db8::3]:org/repo.git":
                "<redacted-scp-remote>",
            "user:p@ss@example.com:org/repo@v1.git":
                "<redacted-scp-remote>",
            "git@[2001:db8::2]:org/repo@v1.git":
                "<redacted-scp-remote>",
            "user@[2001:db8::2]:org/repo.git":
                "[2001:db8::2]:org/repo.git",
            "/srv/local@archive/repository":
                "/srv/local@archive/repository",
            "file:///srv/local@archive/repository":
                "file:///srv/local@archive/repository",
        }
        for remote, expected in cases.items():
            with self.subTest(remote=remote):
                self.assertEqual(COMPARE.sanitize_remote(remote), expected)

    def test_legacy_link_flags_bind_source_and_harness_identity(self):
        legacy = {"commit": "a" * 40, "tree": "b" * 40}
        provenance = {"harness_go_sha256": "c" * 64}
        flags = COMPARE.legacy_link_flags(legacy, provenance, "legacy-aaaaaaaaaaaa")
        self.assertIn(f"-X main.buildSourceCommit={legacy['commit']}", flags)
        self.assertIn(f"-X main.buildSourceTree={legacy['tree']}", flags)
        self.assertIn(f"-X main.buildHarnessSHA={provenance['harness_go_sha256']}", flags)
        self.assertIn("-X main.buildVariant=legacy-aaaaaaaaaaaa", flags)

    def test_legacy_report_rejects_every_linker_provenance_mismatch(self):
        legacy_commit = "d" * 40
        binary = {
            "embedded_provenance": {
                "source_commit": legacy_commit,
                "source_tree": "e" * 40,
                "harness_sha256": "f" * 64,
                "variant": "legacy-dddddddddddd",
            }
        }
        args = type("Args", (), {
            "legacy_commit": legacy_commit,
            "payload_bytes": 4096,
            "append_bytes": 1024,
            "verify_every": 64,
            "gomaxprocs": 2,
        })()
        report = {
            "success": True,
            "root": "/tmp/legacy-volume",
            "source_commit": legacy_commit,
            "variant": "legacy-dddddddddddd",
            "harness_sha256": "f" * 64,
            "build_source_commit": legacy_commit,
            "build_source_tree": "e" * 40,
            "build_harness_sha256": "f" * 64,
            "build_variant": "legacy-dddddddddddd",
            "workload": "all",
            "files": 1000,
            "payload_bytes": 4096,
            "append_bytes": 1024,
            "directory_page_size": 256,
            "chunk_size": 1 << 20,
            "codec": "raw",
            "metadata_engine": "bbolt",
            "sync_backend": True,
            "read_cache_bytes": 0,
            "workers": 1,
            "write_queue": 64,
            "warmup": True,
            "verify_every": 64,
            "gomaxprocs": 2,
        }
        root = Path("/tmp/legacy-volume")
        COMPARE.validate_legacy_report(report, binary, args, 1000, root)
        for field in (
            "source_commit", "variant", "harness_sha256",
            "build_source_commit", "build_source_tree",
            "build_harness_sha256", "build_variant",
            "workload", "files", "payload_bytes", "append_bytes",
            "directory_page_size", "chunk_size", "codec", "metadata_engine",
            "sync_backend", "read_cache_bytes", "workers", "write_queue",
            "warmup", "verify_every", "gomaxprocs",
        ):
            mutated = dict(report)
            mutated[field] = "wrong"
            with self.subTest(field=field):
                with self.assertRaises(COMPARE.CompareError):
                    COMPARE.validate_legacy_report(mutated, binary, args, 1000, root)
        mutated = dict(report, root="/tmp/other-volume")
        with self.assertRaises(COMPARE.CompareError):
            COMPARE.validate_legacy_report(mutated, binary, args, 1000, root)
        mutated = dict(report, success=False)
        with self.assertRaises(COMPARE.CompareError):
            COMPARE.validate_legacy_report(mutated, binary, args, 1000, root)

    def test_sample_verification_requires_positive_exact_counts(self):
        def stage():
            return {
                "action": "verify_samples", "setup_only": True,
                "operations": 16, "successes": 16, "verified_operations": 16,
                "failures": 0, "errors": [], "verification": "16 sampled payloads",
            }
        report = {"stages": [stage(), stage(), stage()]}
        summary = COMPARE.auxiliary_verification(report)
        self.assertEqual(summary["stage_count"], 3)
        self.assertEqual(summary["verified_operations"], 48)
        for field in ("successes", "verified_operations"):
            mutated = {"stages": [stage(), stage(), stage()]}
            del mutated["stages"][1][field]
            with self.subTest(field=field):
                with self.assertRaisesRegex(COMPARE.CompareError, "sample verification failed"):
                    COMPARE.auxiliary_verification(mutated)
        mutated = {"stages": [stage(), stage(), stage()]}
        mutated["stages"][2]["errors"] = ["payload byte comparison failed"]
        with self.assertRaisesRegex(COMPARE.CompareError, "sample verification failed"):
            COMPARE.auxiliary_verification(mutated)

    def test_round_summary_records_real_binary_sha_not_harness_sha(self):
        stage = {
            "action": "stat", "scale": 1000, "concurrency": 1, "setup_only": False,
            "failures": 0, "errors": [], "operations": 1000, "successes": 1000,
            "bytes": 0, "ops_per_second": 100, "MiB_per_second": 0,
            "p50_us": 10, "p95_us": 20, "p99_us": 30,
        }
        entry = {
            "variant": "legacy", "round": 1, "scale": 1000,
            "report_path": "/tmp/report.json", "report_sha256": "1" * 64,
            "binary_sha256": "2" * 64, "harness_source_sha256": "3" * 64,
            "binary_source_commit": "4" * 40, "binary_source_tree": "5" * 40,
            "report": {"success": True, "stages": [stage], "disk_usage": {}},
        }
        summary = COMPARE.summarize_round(entry, legacy=True)
        self.assertEqual(summary["binary_sha256"], "2" * 64)
        self.assertEqual(summary["harness_source_sha256"], "3" * 64)
        self.assertNotEqual(summary["binary_sha256"], summary["harness_source_sha256"])

        entry["variant"] = "current"
        entry["client_sha256"] = "6" * 64
        entry["client_retained_path"] = "/tmp/client-retained"
        entry["client_retained_sha256"] = "6" * 64
        entry["report"] = {
            "success": True,
            "stages": [{
                "action": "sync_reopen", "scale": 1000, "concurrency": 1,
                "setup_only": False, "failures": 0, "errors": [],
                "operations": 1000, "successes": 1000, "bytes": 0,
                "ops_per_second": 1, "p50_us": 1, "p95_us": 2, "p99_us": 3,
            }],
            "usage_checkpoints": [{
                "label": "oldcmp-c1-n1000-legacy-equivalent",
                "objects": 1, "apparent_bytes": 1, "allocated_bytes": 1,
            }],
        }
        current = COMPARE.summarize_round(entry, legacy=False)
        self.assertEqual(current["binary_sha256"], "2" * 64)
        self.assertEqual(current["client_binary_sha256"], "6" * 64)
        self.assertEqual(current["client_binary_path"], "/tmp/client-retained")
        self.assertEqual(current["client_binary_retained_sha256"], "6" * 64)
        self.assertIn(("sync", 1000), current["stages"])


class ArtifactRetentionTest(unittest.TestCase):
    def test_utc_formatter_preserves_nine_digits(self):
        self.assertEqual(
            COMPARE.format_utc_nanoseconds(1_770_000_000_123_456_789),
            "2026-02-02T02:40:00.123456789Z",
        )

    def test_client_copy_is_exact_executable_and_no_replace(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "client"
            body = b"current-client-elf\n"
            source.write_bytes(body)
            expected = hashlib.sha256(body).hexdigest()
            destination = root / "bin" / "client"
            destination.parent.mkdir()

            COMPARE.copy_file_no_replace(source, destination, expected)

            self.assertEqual(destination.read_bytes(), body)
            self.assertEqual(stat.S_IMODE(destination.stat().st_mode), 0o755)
            self.assertEqual(sorted(path.name for path in destination.parent.iterdir()),
                             ["client"])
            with self.assertRaisesRegex(COMPARE.CompareError, "refusing to overwrite"):
                COMPARE.copy_file_no_replace(source, destination, expected)

    def test_client_copy_rejects_mismatch_without_publishing(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "client"
            source.write_bytes(b"current-client-elf\n")
            destination = root / "client.retained"
            with self.assertRaisesRegex(COMPARE.CompareError, "SHA-256 mismatch"):
                COMPARE.copy_file_no_replace(source, destination, "0" * 64)
            self.assertFalse(destination.exists())
            self.assertEqual(sorted(path.name for path in root.iterdir()), ["client"])

    def test_client_copy_rejects_symlink_source(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / "target"
            target.write_bytes(b"current-client-elf\n")
            source = root / "client"
            source.symlink_to(target)
            with self.assertRaisesRegex(COMPARE.CompareError, "refusing to retain a symlink"):
                COMPARE.copy_file_no_replace(
                    source,
                    root / "client.retained",
                    hashlib.sha256(target.read_bytes()).hexdigest(),
                )

    def test_public_round_summary_is_json_serializable(self):
        entry = {
            "variant": "legacy", "round": 1, "scale": 1000,
            "stages": {("stat", 1000): {"operations": 1}},
        }
        published = COMPARE.public_round_summary(entry)
        encoded = json.dumps(published)
        decoded = json.loads(encoded)
        self.assertEqual(decoded["stages"], [{"action": "stat", "scale": 1000, "operations": 1}])


class CorrectnessTest(unittest.TestCase):
    def report(self):
        legacy_source = {"commit": "a" * 40, "tree": "b" * 40}
        current_source = {"commit": "c" * 40, "tree": "d" * 40}
        provenance = {
            "harness_go_sha256": "1" * 64,
            "current_benchmark_sha256": "2" * 64,
        }
        legacy_binary = "3" * 64
        current_binary = "4" * 64
        current_client = "5" * 64
        legacy_stages = [
            {"action": action, "scale": 1000}
            for action in COMPARE.ACTIONS
        ]
        current_stages = [
            {"action": action, "scale": 1000}
            for action in COMPARE.ACTIONS
        ]
        legacy_round = {
            "round": 1, "scale": 1000, "success": True, "stages": legacy_stages,
            "sample_verification": {
                "stage_count": 3, "operations": 48, "successes": 48,
                "verified_operations": 48, "verification": ["16 sampled payloads"] * 3,
            },
            "binary_source_commit": legacy_source["commit"],
            "binary_source_tree": legacy_source["tree"],
            "binary_sha256": legacy_binary,
            "client_binary_sha256": None,
            "harness_source_sha256": provenance["harness_go_sha256"],
        }
        current_round = {
            "round": 1, "scale": 1000, "success": True, "stages": current_stages,
            "binary_source_commit": current_source["commit"],
            "binary_source_tree": current_source["tree"],
            "binary_sha256": current_binary,
            "client_binary_sha256": current_client,
            "summary_path": "/tmp/summary.json",
            "summary_sha256": "6" * 64,
            "manifest_path": "/tmp/summary.json.artifacts.json",
            "manifest_sha256": "7" * 64,
            "harness_source_sha256": provenance["current_benchmark_sha256"],
        }
        stages = []
        for action in COMPARE.ACTIONS:
            bytes_value = 0
            if action in {"random_read", "random_write", "write"}:
                bytes_value = 4096 * 1000
            elif action == "append":
                bytes_value = 1024 * 1000
            entries = 1000 if action == "list" else 0
            pages = 4 if action == "list" else 0
            verified = 1000 if action == "random_read" else (
                16 if action in {"random_write", "write", "append"} else 0
            )
            legacy_verified = verified if action == "random_read" else 0
            current_verified = verified
            stages.append({
                "action": action, "scale": 1000,
                "legacy": {"operations": [1000], "successes": [1000],
                           "verified_operations": [legacy_verified], "bytes": [bytes_value],
                           "entries": [entries], "pages": [pages]},
                "current": {"operations": [1000], "successes": [1000],
                            "verified_operations": [current_verified], "bytes": [bytes_value],
                            "entries": [entries], "pages": [pages]},
            })
        return {
            "configuration": {"rounds": 1, "scales": [1000],
                              "payload_bytes": 4096, "append_bytes": 1024,
                              "verify_every": 64},
            "legacy_source": legacy_source,
            "current_source": current_source,
            "provenance": provenance,
            "legacy_binary": {"sha256": legacy_binary},
            "current_product_binary_sha256": current_binary,
            "current_client_binary_sha256": current_client,
            "rounds": {"legacy": [legacy_round], "current": [current_round]},
            "stages": stages,
        }

    def test_complete_matrix_passes(self):
        checks = COMPARE.correctness_checks(self.report())
        self.assertTrue(any("full expected action set" in item or "every expected action" in item
                            for item in checks))

    def test_missing_action_in_one_round_is_rejected(self):
        report = self.report()
        report["rounds"]["current"][0]["stages"].pop()
        with self.assertRaisesRegex(COMPARE.CompareError, "incomplete action coverage"):
            COMPARE.correctness_checks(report)

    def test_list_entry_mismatch_is_rejected(self):
        for wrong in (0, 999):
            report = self.report()
            list_row = next(row for row in report["stages"] if row["action"] == "list")
            list_row["current"]["entries"] = [wrong]
            with self.subTest(entries=wrong):
                with self.assertRaisesRegex(COMPARE.CompareError, "list entry mismatch"):
                    COMPARE.correctness_checks(report)

    def test_zero_operation_or_success_count_is_rejected(self):
        for variant in ("legacy", "current"):
            for field in ("operations", "successes"):
                report = self.report()
                row = next(item for item in report["stages"] if item["action"] == "write")
                row[variant][field] = [0]
                with self.subTest(variant=variant, field=field):
                    with self.assertRaisesRegex(COMPARE.CompareError, "count"):
                        COMPARE.correctness_checks(report)

    def test_missing_success_count_is_rejected(self):
        report = self.report()
        row = next(item for item in report["stages"] if item["action"] == "write")
        del row["legacy"]["successes"]
        with self.assertRaisesRegex(COMPARE.CompareError, "success count"):
            COMPARE.correctness_checks(report)

    def test_missing_or_zero_verification_count_is_rejected(self):
        for mutation in ("legacy_round", "current_write"):
            report = self.report()
            if mutation == "legacy_round":
                report["rounds"]["legacy"][0]["sample_verification"]["verified_operations"] = 0
                expected = "sampled verification"
            else:
                row = next(item for item in report["stages"] if item["action"] == "write")
                row["current"]["verified_operations"] = [0]
                expected = "positive verification"
            with self.subTest(mutation=mutation):
                with self.assertRaisesRegex(COMPARE.CompareError, expected):
                    COMPARE.correctness_checks(report)

    def test_inexact_sample_counts_are_rejected(self):
        report = self.report()
        report["rounds"]["legacy"][0]["sample_verification"].update({
            "stage_count": 1, "operations": 1, "successes": 1, "verified_operations": 1,
            "verification": ["1 sampled payloads"],
        })
        with self.assertRaisesRegex(COMPARE.CompareError, "exact positive sampled verification"):
            COMPARE.correctness_checks(report)

        report = self.report()
        row = next(item for item in report["stages"] if item["action"] == "write")
        row["current"]["verified_operations"] = [1]
        with self.assertRaisesRegex(COMPARE.CompareError, "sampled verification count mismatch"):
            COMPARE.correctness_checks(report)

    def test_list_without_pages_is_rejected(self):
        report = self.report()
        row = next(item for item in report["stages"] if item["action"] == "list")
        row["legacy"]["pages"] = [0]
        with self.assertRaisesRegex(COMPARE.CompareError, "page evidence"):
            COMPARE.correctness_checks(report)

    def test_payload_bytes_cannot_be_masked_by_another_round(self):
        report = self.report()
        write = next(row for row in report["stages"] if row["action"] == "write")
        write["current"]["bytes"] = [1024]
        with self.assertRaisesRegex(COMPARE.CompareError, "payload byte mismatch"):
            COMPARE.correctness_checks(report)

    def test_round_binary_identity_must_match_published_product(self):
        report = self.report()
        report["rounds"]["current"][0]["binary_sha256"] = "6" * 64
        with self.assertRaisesRegex(COMPARE.CompareError, "does not match the published product"):
            COMPARE.correctness_checks(report)

    def test_complete_report_survives_json_round_trip(self):
        report = self.report()
        loaded = json.loads(json.dumps(report))
        self.assertTrue(COMPARE.correctness_checks(loaded))


class CurrentReportValidationTest(unittest.TestCase):
    def current_report(self):
        return {
            "profile": "oldcmp",
            "plan": {
                "name": "oldcmp-c1",
                "matrix": {
                    "scale": 1000,
                    "concurrency": [1],
                    "operations": [
                        "lookup", "stat", "open", "list", "create", "rename", "delete",
                        "random_read", "random_write", "append", "write", "sync_reopen",
                    ],
                    "payload_bytes": 4096,
                    "append_bytes": 1024,
                },
            },
            "configuration": {
                "gateway": {"count": 1, "region": "benchmark"},
                "auth": {"count": 1, "independent_process": True},
                "meta": {
                    "count": 3, "raft_voters": 3, "voter_weights": [1, 1, 1],
                    "election_priorities": [100, 80, 60],
                    "metadata_engine": "bbolt", "maintenance_interval": "0",
                },
                "data": {
                    "count": 3, "replication_factor": 3,
                    "backend": "independent Local object directories", "heartbeat": "2s",
                },
                "network_observation": {"interface": "lo"},
                "storage": {
                    "codec": "raw", "chunk_size": "1MiB", "writeback": False,
                    "metadata_backup": False, "read_cache_bytes": 0, "read_ahead": 0,
                    "sync_mode": "backend", "data_volume_bytes": "32MiB",
                    "data_volume_objects": 64, "data_volume_slots": 64,
                },
                "workload_route": "Gateway proxy",
            },
        }

    def test_fixed_plan_and_distributed_topology_are_required(self):
        args = types.SimpleNamespace(payload_bytes=4096, append_bytes=1024)
        report = self.current_report()
        COMPARE.validate_current_plan(report, 1000, args)
        mutations = {
            ("plan", "name"): "something-else",
            ("plan", "matrix", "concurrency"): [1, 2],
            ("plan", "matrix", "operations"): ["lookup", "sync_reopen"],
            ("plan", "matrix", "payload_bytes"): 8192,
            ("configuration", "gateway", "count"): 2,
            ("configuration", "auth", "independent_process"): False,
            ("configuration", "meta", "count"): 1,
            ("configuration", "meta", "raft_voters"): 1,
            ("configuration", "meta", "voter_weights"): [1],
            ("configuration", "data", "count"): 1,
            ("configuration", "data", "replication_factor"): 1,
            ("configuration", "storage", "writeback"): True,
            ("configuration", "storage", "read_cache_bytes"): 4096,
            ("configuration", "storage", "sync_mode"): "local",
        }
        for path, value in mutations.items():
            mutated = json.loads(json.dumps(report))
            node = mutated
            for key in path[:-1]:
                node = node[key]
            node[path[-1]] = value
            with self.subTest(path=path):
                with self.assertRaises(COMPARE.CompareError):
                    COMPARE.validate_current_plan(mutated, 1000, args)

    def test_current_topology_rejects_historical_weight_misreport(self):
        report = self.current_report()
        report["configuration"]["meta"]["voter_weights"] = [120, 100, 80]
        args = types.SimpleNamespace(payload_bytes=4096, append_bytes=1024)
        with self.assertRaisesRegex(COMPARE.CompareError, r"meta\.voter_weights"):
            COMPARE.validate_current_plan(report, 1000, args)

    def test_current_topology_requires_election_priorities(self):
        report = self.current_report()
        del report["configuration"]["meta"]["election_priorities"]
        args = types.SimpleNamespace(payload_bytes=4096, append_bytes=1024)
        with self.assertRaisesRegex(COMPARE.CompareError, r"meta\.election_priorities"):
            COMPARE.validate_current_plan(report, 1000, args)

    def test_current_topology_rejects_incorrect_election_priorities(self):
        args = types.SimpleNamespace(payload_bytes=4096, append_bytes=1024)
        for priorities in ([120, 100, 80], [100, 80, 61], [60, 80, 100],
                           [100, 80], [100.0, 80, 60]):
            with self.subTest(priorities=priorities):
                report = self.current_report()
                report["configuration"]["meta"]["election_priorities"] = priorities
                with self.assertRaisesRegex(COMPARE.CompareError, r"meta\.election_priorities"):
                    COMPARE.validate_current_plan(report, 1000, args)

    def test_current_topology_rejects_noninteger_voter_weights(self):
        args = types.SimpleNamespace(payload_bytes=4096, append_bytes=1024)
        for weights in ([True, 1, 1], [1.0, 1, 1]):
            with self.subTest(weights=weights):
                report = self.current_report()
                report["configuration"]["meta"]["voter_weights"] = weights
                with self.assertRaisesRegex(COMPARE.CompareError, r"meta\.voter_weights"):
                    COMPARE.validate_current_plan(report, 1000, args)

    def test_current_artifacts_bind_report_summary_and_manifest(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            report_path = directory / "report.json"
            summary_path = directory / "summary.json"
            manifest_path = directory / "summary.json.artifacts.json"
            report = {
                "profile": "oldcmp",
                "success": True,
                "artifact_contract": {
                    "report": str(report_path),
                    "summary": str(summary_path),
                    "size_sha256_manifest": str(manifest_path),
                    "manifest": str(manifest_path),
                    "paths_distinct": True,
                    "overwrite_requires_explicit_flag": True,
                },
            }
            report_bytes = (json.dumps(report, sort_keys=True) + "\n").encode()
            report_path.write_bytes(report_bytes)
            report_sha = COMPARE.hashlib.sha256(report_bytes).hexdigest()
            summary = {
                "profile": "oldcmp",
                "success": True,
                "report_artifact": {
                    "path": str(report_path), "bytes": len(report_bytes), "sha256": report_sha,
                },
                "artifact_manifest_path": str(manifest_path),
            }
            summary_bytes = (json.dumps(summary, sort_keys=True) + "\n").encode()
            summary_path.write_bytes(summary_bytes)
            summary_sha = COMPARE.hashlib.sha256(summary_bytes).hexdigest()
            manifest = {
                "version": 1,
                "report": {"path": str(report_path), "bytes": len(report_bytes), "sha256": report_sha},
                "summary": {"path": str(summary_path), "bytes": len(summary_bytes), "sha256": summary_sha},
            }
            manifest_path.write_text(json.dumps(manifest, sort_keys=True) + "\n")
            result = COMPARE.validate_current_artifacts(
                report, report_path, summary_path, manifest_path
            )
            self.assertEqual(result["report_sha256"], report_sha)
            self.assertEqual(result["summary_sha256"], summary_sha)
            broken = json.loads(json.dumps(summary))
            broken["report_artifact"]["sha256"] = "0" * 64
            summary_path.write_text(json.dumps(broken, sort_keys=True) + "\n")
            with self.assertRaisesRegex(COMPARE.CompareError, "report-artifact SHA-256"):
                COMPARE.validate_current_artifacts(report, report_path, summary_path, manifest_path)

    def test_current_work_directory_must_be_fresh_under_round_work_root(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary) / "round"
            work_parent = directory / "work"
            work_parent.mkdir(parents=True)
            fresh = work_parent / "cpfs-multiwriter-benchmark-real"
            fresh.mkdir()
            report = {
                "work_directory": str(fresh),
                "environment": {"work_root": str(work_parent)},
            }
            self.assertEqual(COMPARE.validate_current_work_directory(report, directory), fresh.resolve())

            stale = work_parent / "not-benchmark-owned"
            stale.mkdir()
            bad = dict(report, work_directory=str(stale))
            with self.assertRaisesRegex(COMPARE.CompareError, "unexpected name"):
                COMPARE.validate_current_work_directory(bad, directory)
            bad = dict(report, environment={"work_root": str(Path(temporary))})
            with self.assertRaisesRegex(COMPARE.CompareError, "work root mismatch"):
                COMPARE.validate_current_work_directory(bad, directory)
            outside = Path(temporary) / "cpfs-multiwriter-benchmark-outside"
            outside.mkdir()
            bad = dict(report, work_directory=str(outside))
            with self.assertRaisesRegex(COMPARE.CompareError, "not freshly created"):
                COMPARE.validate_current_work_directory(bad, directory)
            linked = work_parent / "cpfs-multiwriter-benchmark-linked"
            linked.symlink_to(fresh, target_is_directory=True)
            bad = dict(report, work_directory=str(linked))
            with self.assertRaisesRegex(COMPARE.CompareError, "symlink"):
                COMPARE.validate_current_work_directory(bad, directory)


class AggregationTest(unittest.TestCase):
    def point(self, ops, p50):
        return {
            "operations": 1000, "successes": 1000, "verified_operations": 0,
            "bytes": 4096, "ops_per_second": ops,
            "MiB_per_second": 1.0, "p50_us": p50, "p95_us": p50 + 1,
            "p99_us": p50 + 2, "entries": 0, "pages": 0,
            "confirmation_boundary": "test", "percentile_method": "test",
        }

    def test_medians_and_ratios_use_paired_round_values(self):
        rounds = []
        for rnd, legacy_ops, current_ops in ((1, 100, 50), (2, 120, 60), (3, 110, 55)):
            rounds.append({
                "legacy": {"round": rnd, "scale": 1000, "stages": {("stat", 1000): self.point(legacy_ops, 10)}},
                "current": {"round": rnd, "scale": 1000, "stages": {("stat", 1000): self.point(current_ops, 20)}},
            })
        rows = COMPARE.aggregate(rounds, (1000,))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["legacy"]["median"]["ops_per_second"], 110)
        self.assertEqual(rows[0]["current"]["median"]["ops_per_second"], 55)
        self.assertAlmostEqual(rows[0]["current_over_legacy"]["ops_per_second"], 0.5)
        self.assertAlmostEqual(rows[0]["current_over_legacy"]["p50_latency"], 2.0)

    def test_unpaired_rounds_are_rejected(self):
        rounds = [{
            "legacy": {"round": 1, "scale": 1000, "stages": {("stat", 1000): self.point(10, 10)}},
            "current": {"round": 1, "scale": 1000, "stages": {}},
        }]
        with self.assertRaises(COMPARE.CompareError):
            COMPARE.aggregate(rounds, (1000,))

    def test_merge_rejects_missing_current_pair(self):
        legacy = [{"round": 1, "scale": 1000}]
        with self.assertRaises(COMPARE.CompareError):
            COMPARE.merge_round_records(legacy, [])


class ArtifactTest(unittest.TestCase):
    def test_current_legacy_equivalent_usage_requires_named_checkpoint(self):
        report = {
            "usage_checkpoints": [
                {"label": "oldcmp-c1-n1000-final", "objects": 1, "apparent_bytes": 2},
                {"label": "oldcmp-c1-n1000-legacy-equivalent", "objects": 3,
                 "apparent_bytes": 4, "allocated_bytes": 5,
                 "logical_write_bytes_at_checkpoint": 6},
            ]
        }
        usage = COMPARE.current_legacy_equivalent_usage(report, 1000)
        self.assertEqual(usage["checkpoint_label"], "oldcmp-c1-n1000-legacy-equivalent")
        self.assertEqual(usage["objects"], 3)
        self.assertIn("does not include Meta bbolt/WAL", usage["scope"])
        with self.assertRaises(COMPARE.CompareError):
            COMPARE.current_legacy_equivalent_usage({"usage_checkpoints": []}, 1000)

    def test_storage_observation_never_combines_different_scopes(self):
        rounds = [{
            "legacy": {
                "scale": 1000,
                "disk_usage": {"apparent_bytes": 100, "allocated_bytes": 120,
                               "regular_files": 5, "directories": 2},
            },
            "current": {
                "scale": 1000,
                "disk_usage": {"apparent_bytes": 300, "allocated_bytes": 360,
                               "objects": 7},
            },
        }]
        rows = COMPARE.storage_observation(rounds)
        self.assertEqual(len(rows), 1)
        self.assertTrue(rows[0]["ratio_suppressed"])
        self.assertEqual(rows[0]["legacy_full_volume"]["apparent_bytes"], 100)
        self.assertEqual(rows[0]["current_data_backends"]["objects"], 7)
        self.assertNotIn("current_over_legacy", rows[0])

    def test_report_publication_never_replaces_existing_json(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            output = directory / "report.json"
            COMPARE.write_json_no_replace(output, {"first": True})
            original = output.read_bytes()
            with self.assertRaises(COMPARE.CompareError):
                COMPARE.write_json_no_replace(output, {"second": True})
            self.assertEqual(output.read_bytes(), original)
            self.assertFalse(any(directory.glob(".*.part-*")))

    def test_refuses_existing_output_during_argument_parsing(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            work = root / "work"
            sources = root / "source"
            work.mkdir()
            sources.mkdir()
            output = root / "existing.json"
            output.write_text("{}\n")
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    COMPARE.parse_args([
                        "--legacy-source", str(sources),
                        "--current-source", str(sources),
                        "--work-root", str(work),
                        "--output", str(output),
                        "--allow-any-work-root",
                    ])


class CurrentProfileTest(unittest.TestCase):
    def test_oldcmp_profile_is_explicit_and_c1_only(self):
        runner = COMPARE_TEST_BENCHMARK.Benchmark.__new__(COMPARE_TEST_BENCHMARK.Benchmark)
        runner.args = type("Args", (), {
            "compare_scale": 10_000,
            "compare_payload_bytes": 4096,
            "compare_append_bytes": 1024,
        })()
        plan = runner.plan_compare_c1()
        self.assertEqual(plan["name"], "oldcmp-c1")
        self.assertEqual(plan["matrix"]["concurrency"], [1])
        self.assertEqual(plan["matrix"]["scale"], 10_000)
        self.assertIn("sync_reopen", plan["matrix"]["operations"])

    def test_oldcmp_requires_one_scale_and_positive_payloads(self):
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                COMPARE_TEST_BENCHMARK.parse_args(["--profile", "oldcmp"])
            with self.assertRaises(SystemExit):
                COMPARE_TEST_BENCHMARK.parse_args([
                    "--profile", "oldcmp", "--compare-scale", "1000",
                    "--compare-payload-bytes", "0",
                ])
        args = COMPARE_TEST_BENCHMARK.parse_args([
            "--profile", "oldcmp", "--compare-scale", "1000",
        ])
        self.assertEqual(args.compare_scale, 1000)
        self.assertTrue(args.compare_warmup)

    def test_oldcmp_resource_bound_covers_rf3_and_round_working_set(self):
        runner = COMPARE_TEST_BENCHMARK.Benchmark.__new__(COMPARE_TEST_BENCHMARK.Benchmark)
        runner.args = type("Args", (), {
            "profile": "oldcmp",
            "compare_scale": 100_000,
            "compare_payload_bytes": 4096,
            "compare_append_bytes": 1024,
            "min_free_gib": 10,
        })()
        runner.work_root = Path(tempfile.gettempdir())
        estimate = runner.resource_estimate()
        self.assertEqual(estimate["profile"], "oldcmp")
        self.assertGreaterEqual(estimate["estimated_logical_data_bytes"], 100_000 * (4096 + 1024 + 4096 + 4096))
        self.assertEqual(estimate["backend_multiplier"], 4)


# Keep the profile module isolated from this coordinator's imported names.
PROFILE_PATH = Path(__file__).with_name("benchmark-multiwriter.py")
PROFILE_SPEC = importlib.util.spec_from_file_location("benchmark_multiwriter_for_compare", PROFILE_PATH)
COMPARE_TEST_BENCHMARK = importlib.util.module_from_spec(PROFILE_SPEC)
PROFILE_SPEC.loader.exec_module(COMPARE_TEST_BENCHMARK)


if __name__ == "__main__":
    unittest.main()
