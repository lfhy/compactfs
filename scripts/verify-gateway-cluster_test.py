#!/usr/bin/env python3
"""Filesystem-local tests for the gateway compression/dedup runner."""

import importlib.util
import pathlib
import unittest
import zlib

MODULE_PATH = pathlib.Path(__file__).with_name("verify-gateway-cluster.py")
SPEC = importlib.util.spec_from_file_location("verify_gateway_cluster", MODULE_PATH)
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


class PayloadTest(unittest.TestCase):
    def test_random_payload_is_deterministic_and_exact(self):
        first = RUNNER.make_payload(4, False)
        again = RUNNER.make_payload(4, False)
        self.assertEqual(first, again)
        self.assertEqual(len(first), 4 << 20)
        self.assertGreater(len(zlib.compress(first, 1)), len(first) * 0.99)

    def test_compressible_payload_is_chunk_unique_and_small_after_compression(self):
        payload = RUNNER.make_payload(4, True)
        self.assertEqual(len(payload), 4 << 20)
        chunks = [payload[index:index + (1 << 20)] for index in range(0, len(payload), 1 << 20)]
        self.assertEqual(len(set(chunks)), 4)
        self.assertLess(len(zlib.compress(payload, 1)), len(payload) // 10)

    def test_non_positive_size_is_rejected(self):
        with self.assertRaises(ValueError):
            RUNNER.make_payload(0, False)


if __name__ == "__main__":
    unittest.main()
