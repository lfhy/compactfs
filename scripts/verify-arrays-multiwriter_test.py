#!/usr/bin/env python3
import importlib.util
import unittest
from pathlib import Path


RUNNER = Path(__file__).with_name("verify-arrays-multiwriter.py")
SPEC = importlib.util.spec_from_file_location("array_multiwriter_runner", RUNNER)
RUN = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUN)


class GeometryTests(unittest.TestCase):
    def test_raid5_partial_final_stripe(self):
        geometry = RUN.stripe_geometry({"level": "raid5"}, 1_048_577, 3)
        self.assertEqual(geometry, {
            "data_shards": 2,
            "parity_shards": 1,
            "stripe_bytes": 262_144,
            "part_size": 786_432,
            "partial_final_stripe": True,
        })

    def test_ec_partial_final_stripe(self):
        geometry = RUN.stripe_geometry({"level": "ec", "parity_shards": 2}, 2_097_153, 6)
        self.assertEqual(geometry["data_shards"], 4)
        self.assertEqual(geometry["part_size"], 786_432)
        self.assertTrue(geometry["partial_final_stripe"])

    def test_shared_geometry_requires_same_member_set_and_size(self):
        spec = {"level": "raid5"}
        jobs = [
            {"plan": {"key": "a", "indices": [2, 0, 1], "width": 3},
             "payload": {"bytes": 1_048_577}},
            {"plan": {"key": "b", "indices": [2, 0, 1], "width": 3},
             "payload": {"bytes": 1_048_577}},
        ]
        shared = RUN.shared_geometry(jobs, spec)
        self.assertEqual(shared[0]["writers"], ["a", "b"])
        self.assertTrue(shared[0]["partial_final_stripe"])
        jobs[1]["payload"]["bytes"] += 1
        with self.assertRaises(RuntimeError):
            RUN.shared_geometry(jobs, spec)


class AssertionTests(unittest.TestCase):
    def test_busy_competitor_part_is_detected(self):
        key = "chunks/example"
        payload_sha = "12" * 32
        key_hash = RUN.digest_bytes(key.encode())
        tree = {"members": [{"index": 0, "entries": [{
            "key": f"cpfs-array/v1/parts/layout/{key_hash}/{payload_sha}/0",
        }]}]}
        with self.assertRaisesRegex(RuntimeError, "busy-put competitor"):
            RUN.assert_fragment_absent({"level": "raid5"}, tree, key, payload_sha, "busy-put competitor")

    def test_empty_matrix_is_rejected(self):
        errors = RUN.validate_matrix({"matrix": {}}, ["raid5"])
        self.assertTrue(any("matrix row missing" in error for error in errors))

    def test_failed_write_requires_fail_closed_and_authorized_recovery(self):
        properties = RUN.commit_boundary_properties({
            "read_with_missing_member": {"ok": True, "sha256": "ab" * 32},
            "read_after_failed_ack": {
                "class": "unavailable",
                "error": "array unavailable: array commit records diverged",
            },
            "failed_repair": {"class": "unavailable"},
            "authorized_record": {"ok": True},
            "final_get": {"ok": True, "sha256": "ab" * 32},
            "new_payload": {"sha256": "ab" * 32},
            "unified_records_after_authorization": {"0": "cd" * 32},
        }, "raid1")
        self.assertEqual(properties, {
            "failed_write_read_fails_closed": True,
            "failed_write_requires_authorized_recovery": True,
            "failed_write_payload_visible_during_member_loss": True,
        })

    def test_failed_write_that_selects_a_record_is_rejected(self):
        properties = RUN.commit_boundary_properties({
            "read_with_missing_member": {"class": "not_found"},
            "read_after_failed_ack": {"ok": True, "sha256": "ab" * 32},
            "failed_repair": {"class": "ok"},
            "authorized_record": {"ok": False},
            "final_get": {"ok": False},
            "new_payload": {"sha256": "ab" * 32},
            "unified_records_after_authorization": {},
        }, "raid5")
        self.assertEqual(properties, {
            "failed_write_read_fails_closed": False,
            "failed_write_requires_authorized_recovery": False,
            "failed_write_payload_visible_during_member_loss": False,
        })


if __name__ == "__main__":
    unittest.main()
