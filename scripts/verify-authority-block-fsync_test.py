#!/usr/bin/env python3
"""Static tests for the Authority block-fault runner.

These tests do not invoke subprocesses, create loop/dm devices, mount a
filesystem, build product code, or inspect live workloads. They cover safe CLI
defaults, layout guards, strict event ordering and the distinction between an
accepted safe refusal and a product durability PASS.
"""

import importlib.util
import contextlib
import hashlib
import io
import pathlib
import tempfile
import types
import unittest
from unittest import mock

MODULE_PATH = pathlib.Path(__file__).with_name("verify-authority-block-fsync.py")
SPEC = importlib.util.spec_from_file_location("authority_block_fsync", MODULE_PATH)
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


def complete_consistency():
    return {
        "authority_prefix_stable": True,
        "authority_active_ready": True,
        "namespace_watermark_matches_marker": True,
        "raft_prefix_stable": True,
        "raft_ready": True,
        "snapshot_valid": True,
        "authority_term_matches_raft": True,
        "authority_leader_matches_raft": True,
    }


def present(inode=2):
    return {"present": True, "inode": inode}


def absent():
    return {"present": False}


def hexdigest(label):
    return hashlib.sha256(label.encode()).hexdigest()


def namespace_digest(label="baseline"):
    return {
        "bytes": 4096,
        "sha256": hexdigest("namespace:" + label),
        "entries": {"bytes": 1024, "sha256": hexdigest("entries:" + label)},
        "dentries": {"bytes": 1024, "sha256": hexdigest("dentries:" + label)},
        "chunks": {"bytes": 1024, "sha256": hexdigest("chunks:" + label)},
        "xattrs": {"bytes": 0, "sha256": hexdigest("xattrs:" + label)},
        "next_inode": 5,
        "version": 1,
    }


def snapshot_identity(
    generation=1,
    index=5,
    term=2,
    commit=5,
    applied=5,
    label="base",
    domain_applied=5,
):
    return {
        "generation": generation,
        "last_included_index": index,
        "last_included_term": term,
        "commit": commit,
        "applied": applied,
        "payload_bytes": 2048,
        "payload_sha256": hexdigest("payload:" + label),
        "authority_applied": applied,
        "authority_head_hash": hexdigest("head:" + label)[:32],
        "journal_entries": applied,
        "journal_bytes": 4096,
        "journal_sha256": hexdigest("journal:" + label),
        "journal_first_sequence": 1,
        "journal_last_sequence": applied,
        "journal_last_hash": hexdigest("journal-tail:" + label)[:32],
        "domain_set_sha256": hexdigest("domain-set:" + label),
        "domains": [
            {
                "version": 1,
                "domain": "namespace",
                "applied": domain_applied,
                "bytes": 1024,
                "sha256": hexdigest("domain:" + label),
            }
        ],
    }


class CliAndLayoutTest(unittest.TestCase):
    def test_normal_dry_run_entrypoint_returns_success(self):
        stdout = io.StringIO()
        stderr = io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            self.assertEqual(RUNNER.run_cli([]), 0)
        self.assertIn('"mode": "dry-run"', stdout.getvalue())
        self.assertEqual(stderr.getvalue(), "")

    def test_default_is_a_dry_run_in_the_only_allowed_root(self):
        args = RUNNER.parse_args([])
        self.assertFalse(args.execute)
        self.assertEqual(args.case, "namespace")
        self.assertEqual(args.scenario, "fsync-error")
        self.assertEqual(args.work_root, str(RUNNER.ALLOWED_ROOT))
        self.assertGreaterEqual(args.event_timeout, 10)
        self.assertGreaterEqual(
            args.timeout, args.event_timeout + RUNNER.EVENT_PUBLISH_GRACE_SECONDS
        )

    def test_event_timeout_is_capped_to_the_go_fixture_limit(self):
        args = RUNNER.parse_args(
            ["--event-timeout", str(RUNNER.MAX_GO_EVENT_TIMEOUT)]
        )
        self.assertEqual(args.event_timeout, RUNNER.MAX_GO_EVENT_TIMEOUT)
        with self.assertRaises(SystemExit):
            RUNNER.parse_args(["--event-timeout", str(RUNNER.MAX_GO_EVENT_TIMEOUT + 1)])

    def test_execute_is_only_enabled_explicitly(self):
        args = RUNNER.parse_args(["--execute"])
        self.assertTrue(args.execute)

    def test_layout_uses_unique_names_and_coordination_outside_faulted_mount(self):
        args = types.SimpleNamespace(
            work_root=str(RUNNER.ALLOWED_ROOT),
            output=None,
            source=str(MODULE_PATH.parent.parent),
        )
        RUNNER.setup_args(args)
        RUNNER.validate_layout(args)
        self.assertRegex(args.token, RUNNER.TOKEN_RE)
        self.assertRegex(args.run_root.name, RUNNER.RUN_NAME_RE)
        self.assertEqual(args.run_root.parent, RUNNER.ALLOWED_ROOT)
        self.assertEqual(args.backing.parent, args.run_root)
        self.assertEqual(args.mountpoint, args.run_root / "mount")
        self.assertEqual(args.coord, args.run_root / "coord")
        self.assertFalse(RUNNER.path_below(args.coord, args.mountpoint))
        self.assertFalse(RUNNER.path_below(args.evidence, args.run_root))

    def test_any_data1_component_is_refused(self):
        for path in (
            pathlib.Path("/data1"),
            pathlib.Path("/data1/run"),
            pathlib.Path("/srv/compactfs-xfs/disk4/data1/run"),
        ):
            with self.subTest(path=path):
                with self.assertRaisesRegex(RUNNER.HarnessError, "refusing /data1"):
                    RUNNER.reject_data1(path)

    def test_non_allowlisted_work_root_is_refused(self):
        args = types.SimpleNamespace(
            work_root="/srv/compactfs-xfs/disk1",
            output=None,
            source=str(MODULE_PATH.parent.parent),
        )
        RUNNER.setup_args(args)
        with self.assertRaisesRegex(
            RUNNER.HarnessError, r"--work-root must be exactly"
        ):
            RUNNER.validate_layout(args)

    def test_output_cannot_escape_work_root(self):
        args = types.SimpleNamespace(
            work_root=str(RUNNER.ALLOWED_ROOT),
            output="/tmp/authority-block-fault-report.json",
            source=str(MODULE_PATH.parent.parent),
        )
        RUNNER.setup_args(args)
        with self.assertRaisesRegex(RUNNER.HarnessError, "below --work-root"):
            RUNNER.validate_layout(args)


class EventPublicationTest(unittest.TestCase):
    def test_event_is_atomically_visible_and_does_not_clobber(self):
        with tempfile.TemporaryDirectory() as temporary:
            coord = pathlib.Path(temporary)
            token = "c" * 32
            RUNNER.publish_event(coord, token, "armed", {"token": token})
            target = coord / (token + ".armed")
            self.assertEqual(target.read_text(), '{"token":"' + token + '"}\n')
            self.assertEqual(list(coord.iterdir()), [target])
            with self.assertRaises(FileExistsError):
                RUNNER.publish_event(coord, token, "armed", {"token": token})
            self.assertEqual(list(coord.iterdir()), [target])


class FlakeyTableTest(unittest.TestCase):
    def test_normal_error_and_drop_tables_are_exact(self):
        self.assertEqual(
            RUNNER.flakey_table("/dev/loop7", 4096, "normal"),
            "0 4096 flakey /dev/loop7 0 86400 0 0",
        )
        self.assertEqual(
            RUNNER.flakey_table("/dev/loop7", 4096, "error-writes"),
            "0 4096 flakey /dev/loop7 0 0 86400 1 error_writes",
        )
        self.assertEqual(
            RUNNER.flakey_table("/dev/loop7", 4096, "drop-writes"),
            "0 4096 flakey /dev/loop7 0 0 86400 1 drop_writes",
        )

    def test_invalid_device_and_mode_are_refused(self):
        with self.assertRaises(ValueError):
            RUNNER.flakey_table("/dev/sda", 4096, "normal")
        with self.assertRaises(ValueError):
            RUNNER.flakey_table("/dev/loop7", 4096, "error_writes_typo")


class EventStateMachineTest(unittest.TestCase):
    def test_fsync_error_sequence_has_one_action_and_restore_before_probe(self):
        sequence = [
            ("test", "baseline-ready"),
            ("runner", "armed"),
            ("test", "operation-result"),
            ("runner", "restored"),
            ("test", "inject-complete"),
            ("test", "cold-verify-ok"),
        ]
        self.assertTrue(RUNNER.validate_event_sequence(sequence, "fsync-error"))

    def test_drop_sequence_requires_restore_after_the_observed_action(self):
        sequence = [
            ("test", "baseline-ready"),
            ("runner", "armed"),
            ("test", "operation-result"),
            ("runner", "restored"),
            ("test", "cold-verify-ok"),
        ]
        self.assertTrue(
            RUNNER.validate_event_sequence(sequence, "drop-writes-crash-reset")
        )

    def test_action_before_arm_is_rejected(self):
        sequence = [
            ("test", "baseline-ready"),
            ("test", "operation-result"),
        ]
        with self.assertRaisesRegex(RUNNER.HarnessError, "only the runner may arm"):
            RUNNER.validate_event_sequence(sequence, "fsync-error")

    def test_second_faulted_action_is_rejected(self):
        sequence = [
            ("test", "baseline-ready"),
            ("runner", "armed"),
            ("test", "operation-result"),
            ("test", "operation-result"),
        ]
        with self.assertRaisesRegex(RUNNER.HarnessError, "second faulted action"):
            RUNNER.validate_event_sequence(sequence, "fsync-error")

    def test_cold_result_before_restore_is_rejected(self):
        sequence = [
            ("test", "baseline-ready"),
            ("runner", "armed"),
            ("test", "operation-result"),
            ("test", "cold-verify-ok"),
        ]
        with self.assertRaisesRegex(RUNNER.HarnessError, "restored must follow"):
            RUNNER.validate_event_sequence(sequence, "fsync-error")

    def test_event_identity_is_case_and_scenario_bound(self):
        payload = {
            "format": RUNNER.TEST_FORMAT,
            "event": "baseline-ready",
            "token": "a" * 32,
            "case": "namespace",
            "scenario": "fsync-error",
        }
        RUNNER.validate_event(
            payload, "baseline-ready", "a" * 32, "namespace", "fsync-error"
        )
        with self.assertRaisesRegex(RUNNER.HarnessError, "identity mismatch"):
            RUNNER.validate_event(
                payload, "baseline-ready", "a" * 32, "snapshot", "fsync-error"
            )

    def test_observation_errors_missing_and_empty_are_compatible_for_all_events(self):
        token = "b" * 32
        for event in (
            "baseline-ready",
            "operation-result",
            "inject-complete",
            "cold-verify-ok",
        ):
            base = {
                "format": RUNNER.TEST_FORMAT,
                "event": event,
                "token": token,
                "case": "namespace",
                "scenario": "fsync-error",
            }
            for observation_errors in (None, []):
                with self.subTest(event=event, observation_errors=observation_errors):
                    payload = dict(base)
                    if observation_errors is not None:
                        payload["observation_errors"] = observation_errors
                    self.assertEqual(
                        RUNNER.validate_event(
                            payload,
                            event,
                            token,
                            "namespace",
                            "fsync-error",
                        ),
                        payload,
                    )

    def test_active_workload_preflight_covers_comparable_runners(self):
        required = {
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
        }
        self.assertTrue(required.issubset(set(RUNNER.ACTIVE_WORKLOAD_MARKERS)))

    def test_active_workload_preflight_skips_runner_ancestry_only(self):
        ancestors = {100, 200}
        self.assertIsNone(
            RUNNER.related_workload(
                200,
                ["bash", "-lc", "python3 scripts/verify-authority-block-fsync.py"],
                ancestors,
            )
        )
        self.assertEqual(
            RUNNER.related_workload(
                300,
                ["python3", "scripts/compare-old-singlewriter.py", "--execute"],
                ancestors,
            ),
            "python3 scripts/compare-old-singlewriter.py --execute",
        )
        self.assertEqual(
            RUNNER.related_workload(
                400,
                ["/srv/run/bin/authority-block-fault.test", "--phase", "run"],
                ancestors,
            ),
            "/srv/run/bin/authority-block-fault.test --phase run",
        )

    def test_ancestor_walk_stops_on_cycles_and_missing_parents(self):
        original = RUNNER.process_info
        processes = {
            50: {"ppid": 60},
            60: {"ppid": 50},
        }
        try:
            RUNNER.process_info = lambda pid: processes.get(pid)
            self.assertEqual(RUNNER.ancestor_pids(50), {50, 60})
            RUNNER.process_info = lambda pid: None
            self.assertEqual(RUNNER.ancestor_pids(70), {70})
        finally:
            RUNNER.process_info = original

    def test_nonempty_observation_errors_fail_every_test_event(self):
        token = "c" * 32
        for event in (
            "baseline-ready",
            "operation-result",
            "inject-complete",
            "cold-verify-ok",
        ):
            payload = {
                "format": RUNNER.TEST_FORMAT,
                "event": event,
                "token": token,
                "case": "namespace",
                "scenario": "fsync-error",
                "observation_errors": ["read namespace marker: input/output error"],
            }
            with self.subTest(event=event):
                with self.assertRaisesRegex(RUNNER.HarnessError, "observation_errors"):
                    RUNNER.validate_event(
                        payload,
                        event,
                        token,
                        "namespace",
                        "fsync-error",
                    )


class ColdClassificationTest(unittest.TestCase):
    def namespace_cold(
        self,
        lookups,
        status="complete",
        digest_label="baseline",
        close_errors=None,
        consistency=None,
    ):
        return {
            "status": status,
            "snapshot_valid": True,
            "consistency": complete_consistency() if consistency is None else consistency,
            "namespace_digest": namespace_digest(digest_label),
            "lookups": lookups,
            "close_errors": [] if close_errors is None else close_errors,
        }

    def namespace_baseline(self, digest_label="baseline"):
        return {
            "namespace_digest": namespace_digest(digest_label),
            "lookups": {"before": present(2), "after": absent()},
            "close_errors": [],
        }


    def test_namespace_old_and_new_are_distinct_complete_states(self):
        operation = {"action_success": False}
        baseline = self.namespace_baseline()
        old = RUNNER.classify_namespace_cold(
            "fsync-error", baseline, operation, self.namespace_cold({"before": present()})
        )
        new = RUNNER.classify_namespace_cold(
            "fsync-error", baseline, operation, self.namespace_cold({"after": present()})
        )
        self.assertEqual(old["outcome"], "older_prefix")
        self.assertTrue(old["accepted_cold_state"])
        self.assertTrue(old["old_state_proven"])
        self.assertEqual(new["outcome"], "partial")
        self.assertFalse(new["accepted_cold_state"])
        self.assertFalse(new["old_state_proven"])
        self.assertFalse(old["product_durability_success"])
        self.assertFalse(new["product_durability_success"])

    def test_namespace_both_or_neither_dentry_is_partial(self):
        operation = {"action_success": False}
        baseline = self.namespace_baseline()
        both = RUNNER.classify_namespace_cold(
            "fsync-error",
            baseline,
            operation,
            self.namespace_cold({"before": present(), "after": present()}),
        )
        neither = RUNNER.classify_namespace_cold(
            "fsync-error",
            baseline,
            operation,
            self.namespace_cold({"before": absent(), "after": absent()}),
        )
        self.assertEqual(both["outcome"], "partial")
        self.assertFalse(both["accepted_cold_state"])
        self.assertEqual(neither["outcome"], "partial")
        self.assertFalse(neither["accepted_cold_state"])

    def test_namespace_inode_substitution_is_partial(self):
        operation = {"action_success": False}
        result = RUNNER.classify_namespace_cold(
            "fsync-error",
            self.namespace_baseline(),
            operation,
            self.namespace_cold({"after": present(99)}),
        )
        self.assertEqual(result["outcome"], "partial")
        self.assertFalse(result["accepted_cold_state"])

    def test_successful_receipt_that_recovers_only_old_is_not_a_durability_pass(self):
        operation = {"action_success": True}
        result = RUNNER.classify_namespace_cold(
            "drop-writes-crash-reset",
            self.namespace_baseline(),
            operation,
            self.namespace_cold({"before": present()}),
        )
        self.assertEqual(result["outcome"], "older_prefix")
        self.assertTrue(result["storage_contract_violation"])
        self.assertFalse(result["product_durability_success"])

    def test_constructor_refuses_to_label_an_older_prefix_as_product_success(self):
        with self.assertRaisesRegex(AssertionError, "older_prefix"):
            RUNNER._result(
                "older_prefix",
                receipt_success=True,
                storage_violation=True,
                product_durability=True,
            )

    def test_storage_violation_is_not_a_report_level_pass(self):
        operation = {"action_success": True}
        verdict = RUNNER.evaluate_verdict(
            "drop-writes-crash-reset",
            "namespace",
            self.namespace_baseline(),
            operation,
            {"verified_sigkill": True},
            self.namespace_cold({"before": present()}),
        )
        self.assertEqual(verdict["cold_outcome"], "older_prefix")
        self.assertTrue(verdict["storage_contract_violation"])
        self.assertFalse(verdict["product_durability_success"])
        self.assertFalse(verdict["harness_success"])

    def _passing_fsync_events(self):
        return {
            "baseline": self.namespace_baseline(),
            "operation": {
                "action_success": False,
                "action_eio": True,
            },
            "fault": {
                "eio_table_before_action": True,
                "eio_table_after_action": True,
                "raw_probe_eio": True,
                "post_fault_fail_closed": True,
            },
            "cold": self.namespace_cold(
                {"before": present(), "after": absent()}
            ),
            "complete": {"close_errors": []},
        }

    def test_verdict_accepts_missing_and_empty_observation_errors(self):
        events = self._passing_fsync_events()
        missing = RUNNER.evaluate_verdict(
            "fsync-error", "namespace", **events
        )
        self.assertTrue(missing["observation_errors_empty"])
        self.assertTrue(missing["harness_success"])
        for name in events:
            with self.subTest(event=name):
                mutated = {key: dict(value) for key, value in events.items()}
                mutated[name]["observation_errors"] = []
                verdict = RUNNER.evaluate_verdict(
                    "fsync-error", "namespace", **mutated
                )
                self.assertTrue(verdict["observation_errors_empty"])
                self.assertTrue(verdict["harness_success"])

    def test_verdict_rejects_nonempty_observation_errors_in_any_event(self):
        events = self._passing_fsync_events()
        for name in events:
            with self.subTest(event=name):
                mutated = {key: dict(value) for key, value in events.items()}
                mutated[name]["observation_errors"] = [
                    "read namespace marker: input/output error"
                ]
                verdict = RUNNER.evaluate_verdict(
                    "fsync-error", "namespace", **mutated
                )
                self.assertFalse(verdict["observation_errors_empty"])
                self.assertFalse(verdict["harness_success"])

    def snapshot_fixture(
        self,
        selected_index=5,
        marker=5,
        tail=True,
        selected_label=None,
    ):
        base_identity = snapshot_identity()
        if selected_index == 5:
            selected = dict(base_identity)
            selected["source"] = "baseline"
        else:
            selected_label = "new" if selected_label is None else selected_label
            selected = snapshot_identity(
                generation=3,
                index=selected_index,
                term=3,
                commit=selected_index,
                applied=selected_index,
                label=selected_label,
                domain_applied=selected_index,
            )
            selected["source"] = "pending"
        baseline = {
            "namespace_digest": namespace_digest("baseline"),
            "lookups": {
                "snapshot-base-a": present(2),
                "snapshot-base-b": present(3),
                "snapshot-tail": present(4),
            },
            "snapshot": dict(base_identity, source="baseline"),
            "close_errors": [],
        }
        cold = {
            "status": "complete",
            "snapshot_valid": True,
            "consistency": complete_consistency(),
            "namespace_digest": namespace_digest("baseline"),
            "namespace_marker": marker,
            "selected_snapshot": selected,
            "lookups": {
                "snapshot-base-a": present(2),
                "snapshot-base-b": present(3),
                "snapshot-tail": present(4) if tail else absent(),
            },
            "close_errors": [],
        }
        return baseline, cold

    def snapshot_operation(
        self,
        selected_index=6,
        label="new",
        action_success=True,
        receipt_valid=True,
        action_eio=False,
    ):
        identity = snapshot_identity(
            generation=3,
            index=selected_index,
            term=3,
            commit=selected_index,
            applied=selected_index,
            label=label,
            domain_applied=selected_index,
        )
        operation = {
            "action_success": action_success,
            "receipt_valid": receipt_valid,
            "action_eio": action_eio,
            "snapshot_receipt": identity,
        }
        return operation

    def test_snapshot_second_generation_with_tail_is_exact(self):
        baseline, cold = self.snapshot_fixture(selected_index=6, marker=6)
        operation = self.snapshot_operation(selected_index=6)
        result = RUNNER.classify_snapshot_cold(
            "drop-writes-crash-reset", baseline, operation, cold
        )
        self.assertEqual(result["outcome"], "exact")
        self.assertTrue(result["product_durability_success"])
        self.assertFalse(result["storage_contract_violation"])

    def test_snapshot_old_generation_after_success_is_a_storage_violation(self):
        baseline, cold = self.snapshot_fixture(selected_index=5, marker=5, tail=True)
        operation = self.snapshot_operation(selected_index=6)
        result = RUNNER.classify_snapshot_cold(
            "drop-writes-crash-reset", baseline, operation, cold
        )
        self.assertEqual(result["outcome"], "older_prefix")
        self.assertTrue(result["storage_contract_violation"])
        self.assertFalse(result["product_durability_success"])

    def test_snapshot_mixed_generation_and_missing_tail_is_partial(self):
        baseline, cold = self.snapshot_fixture(selected_index=6, marker=5, tail=False)
        operation = self.snapshot_operation(selected_index=6)
        result = RUNNER.classify_snapshot_cold(
            "drop-writes-crash-reset", baseline, operation, cold
        )
        self.assertEqual(result["outcome"], "partial")
        self.assertFalse(result["accepted_cold_state"])
        self.assertFalse(result["product_durability_success"])

    def test_explicit_snapshot_refusal_is_safe_but_not_old_state_proof(self):
        baseline, _ = self.snapshot_fixture()
        refused = {
            "status": "refused",
            "refusal": "snapshot checksum mismatch",
            "close_errors": [],
        }
        operation = self.snapshot_operation(selected_index=6)
        result = RUNNER.classify_snapshot_cold(
            "drop-writes-crash-reset", baseline, operation, refused
        )
        self.assertEqual(result["outcome"], "refused")
        self.assertFalse(result["accepted_cold_state"])
        self.assertFalse(result["storage_contract_violation"])
        self.assertFalse(result["product_durability_success"])

    def test_snapshot_inode_substitution_is_partial(self):
        baseline, cold = self.snapshot_fixture(selected_index=6, marker=6)
        cold["lookups"]["snapshot-tail"] = present(99)
        operation = self.snapshot_operation(selected_index=6)
        result = RUNNER.classify_snapshot_cold(
            "drop-writes-crash-reset", baseline, operation, cold
        )
        self.assertEqual(result["outcome"], "partial")
        self.assertFalse(result["accepted_cold_state"])
        self.assertFalse(result["product_durability_success"])

    def test_snapshot_inspection_failure_is_not_a_successful_receipt(self):
        baseline, cold = self.snapshot_fixture(selected_index=6, marker=6)
        operation = self.snapshot_operation(
            selected_index=6,
            receipt_valid=False,
        )
        operation["snapshot_create_succeeded"] = True
        operation["snapshot_inspect_error"] = "input/output error"
        operation["snapshot_inspect_eio"] = True
        self.assertFalse(RUNNER._receipt_success("snapshot", operation))
        result = RUNNER.classify_snapshot_cold(
            "drop-writes-crash-reset", baseline, operation, cold
        )
        self.assertFalse(result["receipt_success"])
        self.assertFalse(result["product_durability_success"])

    def test_snapshot_fsync_error_requires_old_cut_and_payload_identity(self):
        baseline, cold = self.snapshot_fixture(selected_index=5, marker=5)
        operation = self.snapshot_operation(
            selected_index=5,
            action_success=False,
            receipt_valid=False,
            action_eio=True,
        )
        fault = {
            "eio_table_before_action": True,
            "eio_table_after_action": True,
            "raw_probe_eio": True,
            "post_fault_fail_closed": True,
        }
        old = RUNNER.evaluate_verdict(
            "fsync-error",
            "snapshot",
            baseline,
            operation,
            fault,
            cold,
            {"close_errors": []},
        )
        self.assertTrue(old["harness_success"])
        self.assertTrue(old["old_state_proven"])

        new_cut = dict(cold)
        new_cut["selected_snapshot"] = snapshot_identity(
            generation=3,
            index=6,
            term=3,
            commit=6,
            applied=6,
            label="new",
            domain_applied=6,
        )
        new_cut["namespace_marker"] = 6
        rejected = RUNNER.evaluate_verdict(
            "fsync-error",
            "snapshot",
            baseline,
            operation,
            fault,
            new_cut,
            {"close_errors": []},
        )
        self.assertFalse(rejected["harness_success"])
        self.assertFalse(rejected["old_state_proven"])

    def test_fsync_snapshot_refusal_and_missing_identity_are_not_old_state_proof(self):
        baseline, cold = self.snapshot_fixture()
        operation = self.snapshot_operation(
            selected_index=5,
            action_success=False,
            receipt_valid=False,
            action_eio=True,
        )
        fault = {
            "eio_table_before_action": True,
            "eio_table_after_action": True,
            "raw_probe_eio": True,
            "post_fault_fail_closed": True,
        }
        refused = {"status": "refused", "refusal": "checksum", "close_errors": []}
        refused_verdict = RUNNER.evaluate_verdict(
            "fsync-error", "snapshot", baseline, operation, fault, refused, {"close_errors": []}
        )
        self.assertFalse(refused_verdict["harness_success"])
        self.assertFalse(refused_verdict["old_state_proven"])

        missing = dict(cold)
        missing.pop("namespace_digest")
        missing_verdict = RUNNER.evaluate_verdict(
            "fsync-error", "snapshot", baseline, operation, fault, missing, {"close_errors": []}
        )
        self.assertFalse(missing_verdict["harness_success"])
        self.assertFalse(missing_verdict["old_state_proven"])

        no_payload_identity = dict(cold)
        selected = dict(cold["selected_snapshot"])
        selected.pop("payload_sha256")
        no_payload_identity["selected_snapshot"] = selected
        payload_verdict = RUNNER.evaluate_verdict(
            "fsync-error",
            "snapshot",
            baseline,
            operation,
            fault,
            no_payload_identity,
            {"close_errors": []},
        )
        self.assertFalse(payload_verdict["harness_success"])

    def test_fsync_namespace_new_state_and_digest_change_are_rejected(self):
        baseline = self.namespace_baseline()
        operation = {"action_success": False, "action_eio": True}
        fault = {
            "eio_table_before_action": True,
            "eio_table_after_action": True,
            "raw_probe_eio": True,
            "post_fault_fail_closed": True,
        }
        after = self.namespace_cold({"after": present()})
        verdict = RUNNER.evaluate_verdict(
            "fsync-error",
            "namespace",
            baseline,
            operation,
            fault,
            after,
            {"close_errors": []},
        )
        self.assertFalse(verdict["harness_success"])
        changed = self.namespace_cold(
            {"before": present(), "after": absent()}, digest_label="changed"
        )
        changed_verdict = RUNNER.evaluate_verdict(
            "fsync-error",
            "namespace",
            baseline,
            operation,
            fault,
            changed,
            {"close_errors": []},
        )
        self.assertFalse(changed_verdict["harness_success"])
        self.assertFalse(changed_verdict["old_state_proven"])

    def test_cold_consistency_requires_all_eight_keys_and_close_errors(self):
        baseline = self.namespace_baseline()
        operation = {"action_success": False, "action_eio": True}
        fault = {
            "eio_table_before_action": True,
            "eio_table_after_action": True,
            "raw_probe_eio": True,
            "post_fault_fail_closed": True,
        }
        cold = self.namespace_cold({"before": present(), "after": absent()})
        missing_key = dict(cold)
        missing_key["consistency"] = dict(cold["consistency"])
        missing_key["consistency"].pop("raft_ready")
        self.assertFalse(
            RUNNER.evaluate_verdict(
                "fsync-error", "namespace", baseline, operation, fault, missing_key, {"close_errors": []}
            )["harness_success"]
        )
        missing_close = dict(cold)
        missing_close.pop("close_errors")
        self.assertFalse(
            RUNNER.evaluate_verdict(
                "fsync-error", "namespace", baseline, operation, fault, missing_close, {"close_errors": []}
            )["harness_success"]
        )
        nonempty_close = dict(cold)
        nonempty_close["close_errors"] = ["engine close failed"]
        self.assertFalse(
            RUNNER.evaluate_verdict(
                "fsync-error", "namespace", baseline, operation, fault, nonempty_close, {"close_errors": []}
            )["harness_success"]
        )
        missing_complete_close = RUNNER.evaluate_verdict(
            "fsync-error",
            "namespace",
            baseline,
            operation,
            fault,
            cold,
            {},
        )
        self.assertFalse(missing_complete_close["harness_success"])

    def test_namespace_digest_missing_component_is_rejected(self):
        baseline = self.namespace_baseline()
        cold = self.namespace_cold({"before": present(), "after": absent()})
        cold["namespace_digest"] = dict(cold["namespace_digest"])
        cold["namespace_digest"].pop("chunks")
        result = RUNNER.classify_namespace_cold(
            "fsync-error", baseline, {"action_success": False}, cold
        )
        self.assertEqual(result["outcome"], "partial")
        self.assertFalse(result["accepted_cold_state"])

    def test_drop_writes_requires_successful_unique_side_effect_but_is_fail_closed(self):
        baseline = self.namespace_baseline()
        old_cold = self.namespace_cold({"before": present(), "after": absent()})
        operation = {
            "action_success": True,
            "namespace_digest": namespace_digest("renamed"),
            "lookups": {
                "before": absent(),
                "after": present(2),
                "renamed": present(2),
            },
        }
        fault = {
            "verified_sigkill": True,
            "drop_writes_table_before_action": True,
            "drop_writes_table_after_action": True,
        }
        new_cold = self.namespace_cold(
            {"before": absent(), "after": present(2)}, digest_label="renamed"
        )
        verdict = RUNNER.evaluate_verdict(
            "drop-writes-crash-reset",
            "namespace",
            baseline,
            operation,
            fault,
            new_cold,
            {"close_errors": []},
        )
        self.assertTrue(verdict["drop_side_effect_bound"])
        self.assertFalse(verdict["drop_reset_safe"])
        self.assertIn("proof", verdict["drop_reset_blocker"])
        self.assertFalse(verdict["harness_success"])

        proven_fault = dict(fault)
        proven_fault["drop_reset_proof"] = {
            "unmounted_while_drop_writes_active": True,
            "writeback_drained_before_normal": True,
            "page_cache_dropped_before_normal": True,
            "same_backing_dev_inode": True,
        }
        proven = RUNNER.evaluate_verdict(
            "drop-writes-crash-reset",
            "namespace",
            baseline,
            operation,
            proven_fault,
            new_cold,
            {"close_errors": []},
        )
        self.assertTrue(proven["drop_reset_safe"])
        self.assertTrue(proven["harness_success"])

        missing_effect = dict(operation)
        missing_effect.pop("lookups")
        no_effect = RUNNER.evaluate_verdict(
            "drop-writes-crash-reset",
            "namespace",
            baseline,
            missing_effect,
            fault,
            old_cold,
            {"close_errors": []},
        )
        self.assertFalse(no_effect["drop_side_effect_bound"])
        self.assertFalse(no_effect["harness_success"])

    def test_drop_writes_side_effect_requires_snapshot_identity(self):
        baseline, _ = self.snapshot_fixture(selected_index=5, marker=5)
        cold = self.snapshot_fixture(selected_index=6, marker=6)[1]
        operation = self.snapshot_operation(selected_index=6)
        fault = {
            "verified_sigkill": True,
            "drop_writes_table_before_action": True,
            "drop_writes_table_after_action": True,
        }
        verdict = RUNNER.evaluate_verdict(
            "drop-writes-crash-reset",
            "snapshot",
            baseline,
            operation,
            fault,
            cold,
            {"close_errors": []},
        )
        self.assertTrue(verdict["drop_side_effect_bound"])
        self.assertFalse(verdict["drop_reset_safe"])
        self.assertFalse(verdict["harness_success"])

        bad_receipt = self.snapshot_operation(selected_index=6)
        bad_receipt["snapshot_receipt"] = dict(bad_receipt["snapshot_receipt"])
        bad_receipt["snapshot_receipt"].pop("authority_head_hash")
        missing_identity = RUNNER.evaluate_verdict(
            "drop-writes-crash-reset",
            "snapshot",
            baseline,
            bad_receipt,
            fault,
            cold,
            {"close_errors": []},
        )
        self.assertFalse(missing_identity["drop_side_effect_bound"])
        self.assertFalse(missing_identity["harness_success"])

        missing_journal = self.snapshot_operation(selected_index=6)
        missing_journal["snapshot_receipt"] = dict(missing_journal["snapshot_receipt"])
        missing_journal["snapshot_receipt"].pop("journal_sha256")
        no_journal_identity = RUNNER.evaluate_verdict(
            "drop-writes-crash-reset",
            "snapshot",
            baseline,
            missing_journal,
            fault,
            cold,
            {"close_errors": []},
        )
        self.assertFalse(no_journal_identity["drop_side_effect_bound"])
        self.assertFalse(no_journal_identity["harness_success"])

    def test_eio_verdict_accepts_only_the_complete_old_namespace_state(self):
        operation = {
            "action_success": False,
            "action_eio": True,
            "authority_status": {"active": True, "ready": True},
            "raft_status": {"ready": True},
        }
        fault = {
            "eio_table_before_action": True,
            "eio_table_after_action": True,
            "raw_probe_eio": True,
            "post_fault_fail_closed": True,
        }
        cold = self.namespace_cold({"before": present(), "after": absent()})
        verdict = RUNNER.evaluate_verdict(
            "fsync-error",
            "namespace",
            self.namespace_baseline(),
            operation,
            fault,
            cold,
            {"close_errors": []},
        )
        self.assertTrue(verdict["harness_success"])
        self.assertTrue(verdict["old_state_proven"])
        self.assertTrue(verdict["close_errors_empty"])
        self.assertTrue(verdict["real_block_eio_active_for_public_action_window"])
        self.assertFalse(verdict["precise_internal_fsync_window_claimed"])
        self.assertFalse(verdict["product_durability_success"])

    def test_drop_reset_preflight_checks_implementation_not_future_proof(self):
        RUNNER.require_safe_drop_reset()
        with mock.patch.object(RUNNER, "DROP_WRITES_SAFE_RESET_IMPLEMENTED", False):
            with self.assertRaisesRegex(RUNNER.HarnessError, "not enabled"):
                RUNNER.require_safe_drop_reset()

    def test_drop_reset_requires_each_explicit_proof(self):
        proof = {
            "unmounted_while_drop_writes_active": True,
            "writeback_drained_before_normal": True,
            "page_cache_dropped_before_normal": True,
            "same_backing_dev_inode": True,
        }
        self.assertEqual(RUNNER._drop_reset_safety({"drop_reset_proof": proof}), (True, ""))
        for key in proof:
            incomplete = dict(proof)
            incomplete.pop(key)
            safe, reason = RUNNER._drop_reset_safety({"drop_reset_proof": incomplete})
            self.assertFalse(safe, key)
            self.assertIn("incomplete", reason)


class ReportSidecarTest(unittest.TestCase):
    def test_existing_matching_sidecar_is_accepted_and_mismatch_is_fatal(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = pathlib.Path(temporary) / "report.sha256"
            digest = hexdigest("report")
            RUNNER.publish_or_verify_report_sidecar(path, digest)
            RUNNER.publish_or_verify_report_sidecar(path, digest)
            self.assertEqual(path.read_text(), digest + "\n")
            with self.assertRaisesRegex(RUNNER.HarnessError, "different digest"):
                RUNNER.publish_or_verify_report_sidecar(path, hexdigest("other"))


if __name__ == "__main__":
    unittest.main()
