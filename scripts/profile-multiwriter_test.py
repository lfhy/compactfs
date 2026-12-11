#!/usr/bin/env python3
"""Bounded tests for the multiwriter pprof diagnostic wrapper."""

import gzip
import hashlib
import http.server
import importlib.util
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest


SCRIPT = Path(__file__).with_name("profile-multiwriter.py")
BENCHMARK_SCRIPT = Path(__file__).with_name("benchmark-multiwriter.py")
SPEC = importlib.util.spec_from_file_location("profile_multiwriter", SCRIPT)
PROFILE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PROFILE)
BENCHMARK_SPEC = importlib.util.spec_from_file_location(
    "profile_trigger_benchmark_multiwriter", BENCHMARK_SCRIPT
)
BENCHMARK = importlib.util.module_from_spec(BENCHMARK_SPEC)
BENCHMARK_SPEC.loader.exec_module(BENCHMARK)


def varint(value):
    result = bytearray()
    while value >= 0x80:
        result.append((value & 0x7F) | 0x80)
        value >>= 7
    result.append(value)
    return bytes(result)


def field(number, payload):
    return varint((number << 3) | 2) + varint(len(payload)) + payload


def pprof_body(samples=2, sample_types=1, compressed=False):
    body = b"".join(field(1, b"") for _ in range(sample_types))
    body += b"".join(field(2, b"") for _ in range(samples))
    body += field(6, b"compactfs")
    return gzip.compress(body) if compressed else body


class ProfileServer:
    def __init__(self, body=None, status=200, hang=False, partial=b""):
        self.body = pprof_body() if body is None else body
        self.status = status
        self.hang = hang
        self.partial = partial
        self.paths = []
        self.path_condition = threading.Condition()
        self.started = threading.Event()
        self.release = threading.Event()
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                with owner.path_condition:
                    owner.paths.append(self.path)
                    owner.path_condition.notify_all()
                if owner.hang:
                    self.send_response(owner.status)
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("Content-Length", str(len(owner.body) + 4096))
                    self.end_headers()
                    self.wfile.write(owner.partial)
                    self.wfile.flush()
                    owner.started.set()
                    owner.release.wait(10)
                    return
                self.send_response(owner.status)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", str(len(owner.body)))
                self.end_headers()
                self.wfile.write(owner.body)

            def log_message(self, _format, *args):
                return

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.server.owner = self
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, _type, _value, _traceback):
        self.release.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(2)

    def wait_for_path(self, substring, timeout=2.0):
        deadline = time.monotonic() + timeout
        with self.path_condition:
            while not any(substring in path for path in self.paths):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self.path_condition.wait(remaining)
        return True


def closed_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def wrapper_env(extra=None):
    env = dict(os.environ)
    env.update({"PYTHONDONTWRITEBYTECODE": "1", "GOWORK": "off", "CGO_ENABLED": "0"})
    if extra:
        env.update({key: str(value) for key, value in extra.items()})
    return env


class ParseTest(unittest.TestCase):
    def test_listener_and_leader_lines(self):
        listeners = PROFILE.parse_pprof_listener_line(
            "pprof diagnostic listeners: meta=4101,4102,4103 data=4201,4202,4203\n"
        )
        self.assertEqual(listeners, {
            "meta": [4101, 4102, 4103],
            "data": [4201, 4202, 4203],
        })
        ready = PROFILE.parse_cluster_ready_line(
            "cluster ready: work=/tmp/space in path gateway=http://127.0.0.1:9000 leader=meta-2\n"
        )
        self.assertEqual(ready, {"leader_index": 1, "leader": "meta-2"})

    def test_malformed_or_duplicate_listener_lines_are_rejected(self):
        for line in (
            "pprof diagnostic listeners: meta=1,1 data=2",
            "pprof diagnostic listeners: meta=0 data=2",
            "pprof diagnostic listeners: meta=1 data=1",
            "pprof diagnostic listeners: host=example.com meta=1 data=2",
            "pprof diagnostic listeners: meta=65536 data=2",
        ):
            with self.subTest(line=line), self.assertRaises(PROFILE.WrapperError):
                PROFILE.parse_pprof_listener_line(line)

    def test_mount_listener_line_is_strict_loopback(self):
        self.assertEqual(
            PROFILE.parse_mount_pprof_listener_line(
                "mount pprof listener: 127.0.0.1:39091\n"
            ),
            {"host": "127.0.0.1", "port": 39091, "address": "127.0.0.1:39091"},
        )
        self.assertEqual(
            PROFILE.parse_mount_pprof_listener_line(
                "mount pprof listener: [::1]:39092\n"
            ),
            {"host": "::1", "port": 39092, "address": "[::1]:39092"},
        )
        for line in (
            "mount pprof listener: localhost:39091",
            "mount pprof listener: 0.0.0.0:39091",
            "mount pprof listener: 127.0.0.2:39091",
            "mount pprof listener: 127.0.0.1:0",
            "mount pprof listener: 127.0.0.1:notaport",
            "mount pprof listener: 127.0.0.1:39091 extra",
        ):
            with self.subTest(line=line), self.assertRaises(PROFILE.WrapperError):
                PROFILE.parse_mount_pprof_listener_line(line)

    def test_target_selection_always_uses_loopback_ports(self):
        targets = PROFILE.select_targets([5001, 5002, 5003], [6001, 6002, 6003], 1, "leader")
        self.assertEqual([target["name"] for target in targets], ["meta-2", "data-1"])
        self.assertTrue(all(target["host"] == "127.0.0.1" for target in targets))
        targets = PROFILE.select_targets([5001, 5002], [6001, 6002], 0, "all")
        self.assertEqual(
            [target["name"] for target in targets],
            ["meta-1", "meta-2", "data-1", "data-2"],
        )
        targets = PROFILE.select_targets([5001, 5002], [6001], 1, "first")
        self.assertEqual([target["name"] for target in targets], ["meta-1", "data-1"])

    def test_stage_start_marker_is_strict_and_classifies_data_write(self):
        line = PROFILE.STAGE_START_PREFIX + json.dumps({
            "event": "stage-start",
            "key": "seed-smoke-data",
            "action": "seed_data",
            "data_io": True,
            "started_utc": "2026-11-23T01:02:03Z",
        })
        self.assertEqual(PROFILE.parse_stage_start_line(line), {
            "event": "stage-start",
            "key": "seed-smoke-data",
            "action": "seed_data",
            "data_io": True,
            "started_utc": "2026-11-23T01:02:03Z",
        })
        lookup = PROFILE.STAGE_START_PREFIX + json.dumps({
            "event": "stage-start", "key": "lookup-c1", "action": "lookup",
            "data_io": False, "started_utc": "2026-11-23T01:02:03Z",
        })
        self.assertFalse(PROFILE.parse_stage_start_line(lookup)["data_io"])
        mixed = PROFILE.STAGE_START_PREFIX + json.dumps({
            "event": "stage-start", "key": "mixed-c32", "action": "mixed_write",
            "data_io": True, "started_utc": "2026-11-23T01:02:03Z",
        })
        self.assertTrue(PROFILE.parse_stage_start_line(mixed)["data_io"])
        self.assertEqual(PROFILE.DATA_STAGE_ACTIONS, BENCHMARK.DATA_STAGE_ACTIONS)
        self.assertEqual(PROFILE.STAGE_START_PREFIX, BENCHMARK.STAGE_START_PREFIX)
        self.assertEqual(PROFILE.STAGE_FINISH_PREFIX, BENCHMARK.STAGE_FINISH_PREFIX)

    def test_stage_finish_marker_is_strict_and_ordered(self):
        line = PROFILE.STAGE_FINISH_PREFIX + json.dumps({
            "event": "stage-finish",
            "key": "mixed-c32",
            "action": "mixed_write",
            "data_io": True,
            "started_utc": "2026-11-23T01:02:03.100000000Z",
            "finished_utc": "2026-11-23T01:04:03.200000000Z",
        })
        self.assertEqual(PROFILE.parse_stage_finish_line(line), {
            "event": "stage-finish",
            "key": "mixed-c32",
            "action": "mixed_write",
            "data_io": True,
            "started_utc": "2026-11-23T01:02:03.100000000Z",
            "finished_utc": "2026-11-23T01:04:03.200000000Z",
        })
        valid = {
            "event": "stage-finish", "key": "mixed-c32", "action": "mixed_write",
            "data_io": True, "started_utc": "2026-11-23T01:02:03Z",
            "finished_utc": "2026-11-23T01:04:03Z",
        }
        cases = (
            {**valid, "event": "stage-start"},
            {**valid, "key": "../secret"},
            {**valid, "action": "Mixed Write"},
            {**valid, "data_io": False},
            {**valid, "finished_utc": "2026-11-23T01:00:00Z"},
            {**valid, "finished_utc": "tomorrow"},
            {**valid, "host": "example.com"},
            {key: value for key, value in valid.items() if key != "finished_utc"},
        )
        for event in cases:
            with self.subTest(event=event), self.assertRaises(PROFILE.WrapperError):
                PROFILE.parse_stage_finish_line(
                    PROFILE.STAGE_FINISH_PREFIX + json.dumps(event)
                )

    def test_stage_start_marker_accepts_legacy_seconds_and_nanoseconds(self):
        for timestamp in (
            "2026-11-23T01:02:03Z",
            "2026-11-23T01:02:03.1Z",
            "2026-11-23T01:02:03.123456789Z",
        ):
            event = {
                "event": "stage-start", "key": "seed-smoke-data",
                "action": "seed_data", "data_io": True,
                "started_utc": timestamp,
            }
            with self.subTest(timestamp=timestamp):
                parsed = PROFILE.parse_stage_start_line(
                    PROFILE.STAGE_START_PREFIX + json.dumps(event)
                )
                self.assertEqual(parsed["started_utc"], timestamp)

    def test_malformed_stage_markers_are_rejected(self):
        valid = {
            "event": "stage-start", "key": "seed-smoke-data", "action": "seed_data",
            "data_io": True, "started_utc": "2026-11-23T01:02:03Z",
        }
        cases = [
            "stage started: not-json",
            "stage started: " + json.dumps({**valid, "event": "other"}),
            "stage started: " + json.dumps({**valid, "key": "../secret"}),
            "stage started: " + json.dumps({**valid, "action": "Seed Data"}),
            "stage started: " + json.dumps({**valid, "data_io": False}),
            "stage started: " + json.dumps({**valid, "started_utc": "now"}),
            "stage started: " + json.dumps({
                **valid, "started_utc": "2026-11-23T01:02:03.1234567890Z"
            }),
            "stage started: " + json.dumps({**valid, "host": "example.com"}),
        ]
        for line in cases:
            with self.subTest(line=line), self.assertRaises(PROFILE.WrapperError):
                PROFILE.parse_stage_start_line(line)


class LoopbackTest(unittest.TestCase):
    def test_only_literal_ipv4_and_ipv6_loopback_urls_are_accepted(self):
        for url in (
            "http://127.0.0.1:1234/debug/pprof/heap",
            "http://[::1]:1234/debug/pprof/profile?seconds=1",
        ):
            self.assertEqual(PROFILE.validate_loopback_url(url).hostname,
                             "127.0.0.1" if "127" in url else "::1")
        for url in (
            "http://localhost:1234/debug/pprof/heap",
            "http://0.0.0.0:1234/debug/pprof/heap",
            "http://127.0.0.2:1234/debug/pprof/heap",
            "http://127.0.0.1.evil:1234/debug/pprof/heap",
            "http://example.com:1234/debug/pprof/heap",
            "http://[::ffff:127.0.0.1]:1234/debug/pprof/heap",
            "https://127.0.0.1:1234/debug/pprof/heap",
            "http://user@127.0.0.1:1234/debug/pprof/heap",
            "http://127.0.0.1:notaport/debug/pprof/heap",
        ):
            with self.subTest(url=url), self.assertRaises(PROFILE.WrapperError):
                PROFILE.validate_loopback_url(url)

    def test_building_a_url_rejects_nonloopback_host(self):
        with self.assertRaises(PROFILE.WrapperError):
            PROFILE.loopback_url("example.com", 1, "/debug/pprof/heap")


class ProfileBodyTest(unittest.TestCase):
    def test_sample_count_is_parsed_without_fabricating_samples(self):
        summary = PROFILE.summarize_pprof(pprof_body(samples=3, sample_types=2, compressed=True))
        self.assertEqual(summary["sample_count"], 3)
        self.assertEqual(summary["sample_type_count"], 2)
        empty_samples = PROFILE.summarize_pprof(pprof_body(samples=0, sample_types=1))
        self.assertEqual(empty_samples["sample_count"], 0)

    def test_empty_or_structurally_empty_profiles_are_not_valid(self):
        for data in (b"", gzip.compress(b""), field(6, b"only strings")):
            with self.subTest(data=data), self.assertRaises(ValueError):
                PROFILE.summarize_pprof(data)


class EvidenceTest(unittest.TestCase):
    def test_existing_evidence_requires_explicit_overwrite(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            evidence = PROFILE.prepare_evidence_directory(None, root, False)
            (evidence / "profiles").mkdir()
            (evidence / "sentinel.txt").write_text("keep\n")
            with self.assertRaises(PROFILE.WrapperError):
                PROFILE.prepare_evidence_directory(evidence, root, False)
            self.assertEqual(PROFILE.prepare_evidence_directory(evidence, root, True), evidence)
            self.assertFalse((evidence / "profiles").exists())
            self.assertTrue((evidence / "sentinel.txt").exists())

    def test_source_tree_evidence_is_rejected(self):
        for path in (PROFILE.ROOT, PROFILE.ROOT / "profile-evidence",
                     PROFILE.MAIN_REPO, PROFILE.MAIN_REPO / "profile-evidence"):
            with self.subTest(path=path), self.assertRaises(PROFILE.WrapperError):
                PROFILE.prepare_evidence_directory(path, PROFILE.DEFAULT_BENCH_ROOT, False)

    def test_default_command_forces_smoke_pprof_and_no_dirty_override(self):
        args = PROFILE.parse_args(["--evidence-dir", "/tmp/unused-profile-evidence"])
        command = PROFILE.benchmark_command(args, Path("/tmp/unused-profile-evidence"))
        self.assertIn("--pprof", command)
        self.assertEqual(command[command.index("--profile") + 1], "smoke")
        self.assertNotIn("--allow-dirty-source", command)
        self.assertEqual(command[command.index("--work-root") + 1], PROFILE.DEFAULT_BENCH_ROOT)
        self.assertEqual(PROFILE.parse_args(["--evidence-dir", "/tmp/unused-profile-evidence"]).evidence_root,
                         PROFILE.DEFAULT_BENCH_ROOT)
        self.assertEqual(PROFILE.parse_args(
            ["--evidence-dir", "/tmp/unused-profile-evidence"]
        ).cpu_trigger, "ready")
        self.assertEqual(PROFILE.parse_args(
            ["--evidence-dir", "/tmp/unused-profile-evidence"]
        ).runtime_trigger, "ready")
        mixed = PROFILE.parse_args([
            "--profile", "mixed", "--cpu-trigger", "first-mixed-write",
            "--pprof-runtime",
            "--evidence-dir", "/tmp/unused-profile-evidence",
        ])
        mixed_command = PROFILE.benchmark_command(mixed, Path("/tmp/unused-profile-evidence"))
        self.assertEqual(mixed_command[mixed_command.index("--profile") + 1], "mixed")
        self.assertEqual(mixed.cpu_trigger, "first-mixed-write")
        self.assertIn("--pprof-runtime", mixed_command)
        mounted = PROFILE.parse_args([
            "--profile", "mixed", "--mount-pprof-listen", "127.0.0.1:39091",
            "--evidence-dir", "/tmp/unused-profile-evidence",
        ])
        mounted_command = PROFILE.benchmark_command(mounted, Path("/tmp/unused-profile-evidence"))
        self.assertEqual(
            mounted_command[mounted_command.index("--mount-pprof-listen") + 1],
            "127.0.0.1:39091",
        )
        for argv in (
            ["--profile", "smoke", "--mount-pprof-listen", "127.0.0.1:39091"],
            ["--profile", "mixed", "--mount-pprof-listen", "localhost:39091"],
            ["--profile", "mixed", "--runtime-trigger", "first-mixed-write-finish"],
            [
                "--profile", "mixed", "--mount-pprof-listen", "127.0.0.1:39091",
                "--runtime-trigger", "first-mixed-write-finish",
            ],
            [
                "--profile", "smoke", "--pprof-runtime",
                "--runtime-trigger", "first-mixed-write-finish",
            ],
        ):
            with self.subTest(argv=argv), self.assertRaises(SystemExit):
                PROFILE.parse_args([
                    *argv, "--evidence-dir", "/tmp/unused-profile-evidence",
                ])
        aligned = PROFILE.parse_args([
            "--profile", "mixed", "--mount-pprof-listen", "127.0.0.1:39091",
            "--pprof-runtime", "--runtime-trigger", "first-mixed-write-finish",
            "--evidence-dir", "/tmp/unused-profile-evidence",
        ])
        self.assertEqual(aligned.runtime_trigger, "first-mixed-write-finish")
        coalesced = PROFILE.parse_args([
            "--profile", "mixed", "--meta-publish-close-coalesce-auto",
            "--evidence-dir", "/tmp/unused-profile-evidence",
        ])
        coalesced_command = PROFILE.benchmark_command(
            coalesced, Path("/tmp/unused-profile-evidence")
        )
        self.assertTrue(coalesced.meta_publish_close_coalesce_auto)
        self.assertIn("--meta-publish-close-coalesce-auto", coalesced_command)
        for profile in ("smoke", "evidence", "cap1m", "full", "fuse"):
            with self.subTest(profile=profile), self.assertRaises(SystemExit):
                PROFILE.parse_args([
                    "--profile", profile, "--meta-publish-close-coalesce-auto",
                    "--evidence-dir", "/tmp/unused-profile-evidence",
                ])


class CollectorTest(unittest.TestCase):
    def test_empty_http_profile_is_not_success(self):
        with tempfile.TemporaryDirectory() as temporary, ProfileServer(body=b"") as server:
            evidence = Path(temporary)
            targets = [{"role": "meta", "index": 0, "name": "meta-1",
                        "host": "127.0.0.1", "port": server.port}]
            collector = PROFILE.ProfileCollector(
                evidence, targets, cpu_seconds=1, http_timeout=2, names=("heap",)
            ).start()
            items = collector.join(timeout=3)
            self.assertEqual(len(items), 1)
            self.assertFalse(items[0]["complete"])
            self.assertEqual(items[0]["http_status"], 200)
            self.assertEqual(items[0]["bytes"], 0)
            self.assertIn("empty profile", items[0]["error"])
            partial = evidence / "profiles" / "meta-1-heap.pprof.part"
            self.assertTrue(partial.exists())
            self.assertEqual(partial.stat().st_size, 0)
            self.assertFalse((evidence / "profiles" / "meta-1-heap.pprof").exists())
            self.assertEqual(items[0]["sha256"], hashlib.sha256(b"").hexdigest())

    def test_non_200_body_is_retained_but_not_published(self):
        with tempfile.TemporaryDirectory() as temporary, ProfileServer(status=503) as server:
            evidence = Path(temporary)
            targets = [{"role": "data", "index": 0, "name": "data-1",
                        "host": "127.0.0.1", "port": server.port}]
            collector = PROFILE.ProfileCollector(
                evidence, targets, cpu_seconds=1, http_timeout=2, names=("heap",)
            ).start()
            items = collector.join(timeout=3)
            self.assertEqual(items[0]["http_status"], 503)
            self.assertFalse(items[0]["complete"])
            self.assertIn("HTTP 503", items[0]["error"])
            part = evidence / "profiles" / "data-1-heap.pprof.part"
            self.assertTrue(part.exists())
            self.assertGreater(part.stat().st_size, 0)
            self.assertFalse((evidence / "profiles" / "data-1-heap.pprof").exists())

    def test_cancel_stops_an_incomplete_download(self):
        with tempfile.TemporaryDirectory() as temporary, ProfileServer(
            hang=True, partial=pprof_body()[:8]
        ) as server:
            evidence = Path(temporary)
            targets = [{"role": "meta", "index": 0, "name": "meta-1",
                        "host": "127.0.0.1", "port": server.port}]
            collector = PROFILE.ProfileCollector(
                evidence, targets, cpu_seconds=3, http_timeout=10, names=("cpu",)
            ).start()
            self.assertTrue(server.started.wait(2))
            collector.cancel()
            items = collector.join(timeout=2)
            self.assertFalse(items[0]["complete"])
            self.assertTrue(items[0]["canceled"])
            self.assertTrue(all(not thread.is_alive() for thread in collector.threads))
            self.assertIn("profile", server.paths[0])
            partial = evidence / "profiles" / "meta-1-cpu.pprof.part"
            self.assertTrue(partial.exists())
            self.assertGreater(partial.stat().st_size, 0)
            self.assertGreater(items[0]["bytes"], 0)
            self.assertNotEqual(items[0]["sha256"], hashlib.sha256(b"").hexdigest())

    def test_deferred_cpu_waits_for_explicit_stage_trigger(self):
        with tempfile.TemporaryDirectory() as temporary, ProfileServer() as server:
            evidence = Path(temporary)
            targets = [{"role": "data", "index": 0, "name": "data-1",
                        "host": "127.0.0.1", "port": server.port}]
            collector = PROFILE.ProfileCollector(
                evidence, targets, cpu_seconds=1, http_timeout=2,
                names=("cpu", "heap"), defer_cpu=True,
            ).start()
            self.assertTrue(server.wait_for_path("/debug/pprof/heap"))
            self.assertFalse(any("/debug/pprof/profile" in path for path in server.paths))
            event = {
                "event": "stage-start", "key": "seed-smoke-data", "action": "seed_data",
                "data_io": True, "started_utc": "2026-11-23T01:02:03Z",
            }
            self.assertTrue(collector.trigger_cpu(event))
            self.assertFalse(collector.trigger_cpu(event))
            self.assertTrue(server.wait_for_path("/debug/pprof/profile"))
            items = collector.join(timeout=3)
            self.assertTrue(all(item["complete"] for item in items))
            cpu = next(item for item in items if item["name"] == "cpu")
            self.assertIsNotNone(cpu["started_utc"])
            self.assertEqual(collector.cpu_trigger_event, event)

    def test_deferred_cpu_can_be_canceled_before_trigger(self):
        with tempfile.TemporaryDirectory() as temporary, ProfileServer() as server:
            evidence = Path(temporary)
            targets = [{"role": "meta", "index": 0, "name": "meta-1",
                        "host": "127.0.0.1", "port": server.port}]
            collector = PROFILE.ProfileCollector(
                evidence, targets, cpu_seconds=1, http_timeout=2,
                names=("cpu",), defer_cpu=True,
            ).start()
            collector.cancel()
            items = collector.join(timeout=2)
            self.assertEqual(server.paths, [])
            self.assertFalse(items[0]["complete"])
            self.assertTrue(items[0]["canceled"])
            self.assertIsNone(items[0]["started_utc"])
            self.assertIn("canceled", items[0]["error"])
            self.assertTrue(all(not thread.is_alive() for thread in collector.threads))
            self.assertFalse((evidence / "profiles" / "meta-1-cpu.pprof.part").exists())

    def test_deferred_runtime_profiles_wait_for_finish_trigger(self):
        with tempfile.TemporaryDirectory() as temporary, ProfileServer() as server:
            evidence = Path(temporary)
            targets = [{"role": "mount", "index": 0, "name": "mount-1",
                        "host": "127.0.0.1", "port": server.port}]
            collector = PROFILE.ProfileCollector(
                evidence, targets, cpu_seconds=1, http_timeout=2,
                names=("heap", "goroutine"), defer_runtime=True,
            ).start()
            time.sleep(0.2)
            self.assertEqual(server.paths, [])
            event = {
                "event": "stage-finish", "key": "mixed-c32", "action": "mixed_write",
                "data_io": True, "started_utc": "2026-11-23T01:02:03Z",
                "finished_utc": "2026-11-23T01:04:03Z",
            }
            self.assertTrue(collector.trigger_runtime(event))
            self.assertFalse(collector.trigger_runtime(event))
            items = collector.join(timeout=3)
            self.assertTrue(all(item["complete"] for item in items))
            self.assertTrue(all(item["started_utc"] is not None for item in items))
            self.assertEqual(collector.runtime_trigger_event, event)

    def test_deferred_runtime_can_be_canceled_without_finish(self):
        with tempfile.TemporaryDirectory() as temporary, ProfileServer() as server:
            evidence = Path(temporary)
            targets = [{"role": "mount", "index": 0, "name": "mount-1",
                        "host": "127.0.0.1", "port": server.port}]
            collector = PROFILE.ProfileCollector(
                evidence, targets, cpu_seconds=1, http_timeout=2,
                names=("mutex", "block"), defer_runtime=True,
            ).start()
            collector.cancel()
            items = collector.join(timeout=2)
            self.assertEqual(server.paths, [])
            self.assertTrue(all(item["canceled"] for item in items))
            self.assertTrue(all(item["started_utc"] is None for item in items))


    def test_deferred_runtime_stops_waiting_after_benchmark_exit(self):
        with tempfile.TemporaryDirectory() as temporary, ProfileServer() as server:
            evidence = Path(temporary)
            targets = [{"role": "mount", "index": 0, "name": "mount-1",
                        "host": "127.0.0.1", "port": server.port}]
            collector = PROFILE.ProfileCollector(
                evidence, targets, cpu_seconds=1, http_timeout=2,
                names=("mutex", "block"), defer_runtime=True,
            ).start()
            collector.benchmark_exited()
            items = collector.join(timeout=2)
            self.assertEqual(server.paths, [])
            self.assertTrue(all(item["canceled"] for item in items))
            self.assertTrue(all(item["started_utc"] is None for item in items))
            self.assertTrue(all("benchmark exited" in item["error"] for item in items))


FAKE_BENCHMARK = r'''#!/usr/bin/env python3
import argparse
import json
import os
from pathlib import Path
import sys
import time

parser = argparse.ArgumentParser(add_help=False)
parser.add_argument("--report")
parser.add_argument("--summary-report")
args, _unknown = parser.parse_known_args()
print("fake stdout: " + json.dumps(sys.argv[1:]), flush=True)
print("pprof diagnostic listeners: meta=" + os.environ["FAKE_META_PORTS"] +
      " data=" + os.environ["FAKE_DATA_PORTS"], file=sys.stderr, flush=True)
print("cluster ready: work=/tmp/fake gateway=http://127.0.0.1:1 leader=meta-2",
      file=sys.stderr, flush=True)
if os.environ.get("FAKE_MOUNT_LISTENER"):
    print("mount pprof listener: " + os.environ["FAKE_MOUNT_LISTENER"],
          file=sys.stderr, flush=True)
for action in filter(None, os.environ.get("FAKE_STAGE_EVENTS", "").split(",")):
    event = {
        "event": "stage-start",
        "key": "fake-" + action,
        "action": action,
        "data_io": action in {"seed_data", "write", "write_batch", "random_write", "append", "chunk_write", "sync", "mixed_write"},
        "started_utc": "2026-11-23T01:02:03Z",
    }
    print("stage started: " + json.dumps(event, sort_keys=True, separators=(",", ":")),
          file=sys.stderr, flush=True)
time.sleep(float(os.environ.get("FAKE_SLEEP", "0.5")))
for action in filter(None, os.environ.get("FAKE_STAGE_FINISH_EVENTS", "").split(",")):
    event = {
        "event": "stage-finish",
        "key": "fake-" + action,
        "action": action,
        "data_io": action in {"seed_data", "write", "write_batch", "random_write", "append", "chunk_write", "sync", "mixed_write"},
        "started_utc": "2026-11-23T01:02:03Z",
        "finished_utc": "2026-11-23T01:04:03Z",
    }
    print("stage finished: " + json.dumps(event, sort_keys=True, separators=(",", ":")),
          file=sys.stderr, flush=True)
time.sleep(float(os.environ.get("FAKE_FINISH_SLEEP", "0.0")))
if os.environ.get("FAKE_RC", "0") == "0":
    report = Path(args.report)
    summary = Path(args.summary_report)
    report.write_text(json.dumps({"version": 1, "success": True}) + "\n")
    summary.write_text(json.dumps({"version": 1, "success": True}) + "\n")
    print("report: " + str(report), file=sys.stderr, flush=True)
    print("summary: " + str(summary), file=sys.stderr, flush=True)
sys.exit(int(os.environ.get("FAKE_RC", "0")))
'''


class WrapperProcessTest(unittest.TestCase):
    def run_wrapper(self, root, fake, extra_env=None, extra_args=()):
        evidence = root / "evidence"
        command = [
            sys.executable, "-B", str(SCRIPT),
            "--benchmark", str(fake),
            "--evidence-dir", str(evidence),
            "--work-root", str(root),
            "--min-free-gib", "0",
            "--max-total-hours", "0.01",
            "--stage-timeout", "10",
            "--cpu-seconds", "1",
            "--quiet",
            *extra_args,
        ]
        result = subprocess.run(
            command, env=wrapper_env(extra_env), cwd=str(root),
            capture_output=True, text=True, timeout=20,
        )
        return result, evidence

    def fake_benchmark(self, root):
        fake = root / "fake-benchmark.py"
        fake.write_text(FAKE_BENCHMARK, encoding="utf-8")
        return fake

    def test_successful_child_produces_complete_hashed_manifest(self):
        servers = [ProfileServer() for _ in range(6)]
        try:
            for server in servers:
                server.__enter__()
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                fake = self.fake_benchmark(root)
                result, evidence = self.run_wrapper(root, fake, {
                    "FAKE_META_PORTS": ",".join(str(server.port) for server in servers[:3]),
                    "FAKE_DATA_PORTS": ",".join(str(server.port) for server in servers[3:]),
                    "FAKE_SLEEP": "0.5",
                })
                self.assertEqual(result.returncode, 0, result.stderr)
                manifest = json.loads((evidence / "manifest.json").read_text())
                self.assertTrue(manifest["complete"])
                self.assertEqual(manifest["version"], 4)
                self.assertEqual(manifest["profile_tool"]["wrapper"], "profile-multiwriter.py/6")
                self.assertTrue(manifest["benchmark"]["success"])
                self.assertEqual(manifest["pprof"]["leader"], "meta-2")
                self.assertEqual(len(manifest["pprof"]["captures"]), 12)
                self.assertEqual(manifest["pprof"]["cpu_schedule"]["mode"], "ready")
                self.assertEqual(manifest["pprof"]["runtime_schedule"]["mode"], "ready")
                self.assertEqual(
                    manifest["pprof"]["runtime_schedule"]["state"],
                    "released_at_cluster_ready",
                )
                self.assertEqual(manifest["pprof"]["cpu_schedule"]["state"],
                                 "released_at_cluster_ready")
                self.assertTrue(all(item["complete"] for item in manifest["pprof"]["captures"]))
                self.assertTrue(all(item["bytes"] > 0 for item in manifest["pprof"]["captures"]))
                self.assertTrue(all(item["url"].startswith("http://127.0.0.1:")
                                    for item in manifest["pprof"]["captures"]))
                self.assertTrue(manifest["benchmark"]["report"]["exists"])
                self.assertTrue(manifest["benchmark"]["summary"]["exists"])
                self.assertEqual(len(manifest["benchmark"]["report"]["sha256"]), 64)
                command_text = (evidence / "benchmark.stdout.log").read_text()
                self.assertIn("--pprof", command_text)
                self.assertNotIn("--allow-dirty-source", command_text)
        finally:
            for server in servers:
                server.__exit__(None, None, None)

    def test_child_failure_before_ready_keeps_complete_outputs_and_fails(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fake = root / "failing.py"
            fake.write_text(
                "import sys\n"
                "print('stdout marker', flush=True)\n"
                "print('fatal before ready', file=sys.stderr, flush=True)\n"
                "raise SystemExit(7)\n",
                encoding="utf-8",
            )
            result, evidence = self.run_wrapper(root, fake)
            self.assertNotEqual(result.returncode, 0)
            manifest = json.loads((evidence / "manifest.json").read_text())
            self.assertFalse(manifest["complete"])
            self.assertEqual(manifest["benchmark"]["exit_code"], 7)
            self.assertFalse(manifest["pprof"]["capture_started"])
            self.assertIn("stdout marker", (evidence / "benchmark.stdout.log").read_text())
            self.assertIn("fatal before ready", (evidence / "benchmark.stderr.log").read_text())

    def test_ready_then_early_exit_cancels_capture_and_fails(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fake = self.fake_benchmark(root)
            meta = ",".join(str(closed_port()) for _ in range(3))
            data = ",".join(str(closed_port()) for _ in range(3))
            result, evidence = self.run_wrapper(root, fake, {
                "FAKE_META_PORTS": meta, "FAKE_DATA_PORTS": data,
                "FAKE_SLEEP": "0", "FAKE_RC": "1",
            })
            self.assertNotEqual(result.returncode, 0)
            manifest = json.loads((evidence / "manifest.json").read_text())
            self.assertFalse(manifest["complete"])
            self.assertEqual(manifest["benchmark"]["exit_code"], 1)
            self.assertTrue(manifest["pprof"]["capture_started"])
            self.assertTrue(any(not item["complete"] for item in manifest["pprof"]["captures"]))

    def test_first_data_write_opt_in_releases_cpu_after_structured_marker(self):
        servers = [ProfileServer() for _ in range(6)]
        try:
            for server in servers:
                server.__enter__()
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                fake = self.fake_benchmark(root)
                result, evidence = self.run_wrapper(
                    root, fake,
                    {
                        "FAKE_META_PORTS": ",".join(str(server.port) for server in servers[:3]),
                        "FAKE_DATA_PORTS": ",".join(str(server.port) for server in servers[3:]),
                        "FAKE_STAGE_EVENTS": "lookup,seed_data",
                        "FAKE_SLEEP": "0.5",
                    },
                    extra_args=("--cpu-trigger", "first-data-write"),
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                manifest = json.loads((evidence / "manifest.json").read_text())
                schedule = manifest["pprof"]["cpu_schedule"]
                self.assertTrue(manifest["complete"])
                self.assertEqual(schedule["mode"], "first-data-write")
                self.assertEqual(schedule["state"], "released_after_first_data_write")
                self.assertEqual(schedule["stage_markers_observed"], 2)
                self.assertEqual(schedule["first_data_stage"]["key"], "fake-seed_data")
                self.assertEqual(schedule["trigger_event"]["action"], "seed_data")
                self.assertEqual(schedule["cpu_targets_started"], 2)
                self.assertTrue(all(item["complete"] for item in manifest["pprof"]["captures"]))
        finally:
            for server in servers:
                server.__exit__(None, None, None)

    def test_mount_listener_capture_starts_after_observed_mount_readiness(self):
        servers = [ProfileServer() for _ in range(7)]
        try:
            for server in servers:
                server.__enter__()
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                fake = self.fake_benchmark(root)
                mount_address = f"127.0.0.1:{servers[6].port}"
                result, evidence = self.run_wrapper(
                    root, fake,
                    {
                        "FAKE_META_PORTS": ",".join(str(server.port) for server in servers[:3]),
                        "FAKE_DATA_PORTS": ",".join(str(server.port) for server in servers[3:6]),
                        "FAKE_MOUNT_LISTENER": mount_address,
                        "FAKE_SLEEP": "0.5",
                    },
                    extra_args=(
                        "--profile", "mixed",
                        "--mount-pprof-listen", mount_address,
                        "--pprof-runtime",
                    ),
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                manifest = json.loads((evidence / "manifest.json").read_text())
                mount_captures = [
                    item for item in manifest["pprof"]["captures"]
                    if item["role"] == "mount"
                ]
                self.assertTrue(manifest["complete"])
                self.assertEqual(manifest["version"], 4)
                self.assertEqual(manifest["pprof"]["mount_listener"], mount_address)
                self.assertTrue(manifest["pprof"]["mount"]["capture_started"])
                self.assertTrue(manifest["pprof"]["mount"]["capture_complete"])
                self.assertEqual(len(mount_captures), 6)
                self.assertEqual(len(manifest["pprof"]["captures"]), 18)
                self.assertTrue(all(item["complete"] for item in manifest["pprof"]["captures"]))
                self.assertTrue(all(item["url"].startswith("http://127.0.0.1:")
                                    for item in mount_captures))
                command_text = (evidence / "benchmark.stdout.log").read_text()
                self.assertIn("--mount-pprof-listen", command_text)
                self.assertIn(mount_address, command_text)
        finally:
            for server in servers:
                server.__exit__(None, None, None)

    def test_requested_mount_listener_missing_fails_closed(self):
        servers = [ProfileServer() for _ in range(6)]
        try:
            for server in servers:
                server.__enter__()
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                fake = self.fake_benchmark(root)
                result, evidence = self.run_wrapper(
                    root, fake,
                    {
                        "FAKE_META_PORTS": ",".join(str(server.port) for server in servers[:3]),
                        "FAKE_DATA_PORTS": ",".join(str(server.port) for server in servers[3:]),
                        "FAKE_SLEEP": "0.2",
                    },
                    extra_args=(
                        "--profile", "mixed",
                        "--mount-pprof-listen", f"127.0.0.1:{closed_port()}",
                    ),
                )
                self.assertNotEqual(result.returncode, 0)
                manifest = json.loads((evidence / "manifest.json").read_text())
                self.assertFalse(manifest["complete"])
                self.assertFalse(manifest["pprof"]["mount"]["capture_complete"])
                self.assertTrue(any("mount pprof listener was not observed" in error
                                    for error in manifest["errors"]))
        finally:
            for server in servers:
                server.__exit__(None, None, None)

    def test_first_write_stage_releases_cpu_only_on_write_action(self):
        servers = [ProfileServer() for _ in range(6)]
        try:
            for server in servers:
                server.__enter__()
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                fake = self.fake_benchmark(root)
                result, evidence = self.run_wrapper(
                    root, fake,
                    {
                        "FAKE_META_PORTS": ",".join(str(server.port) for server in servers[:3]),
                        "FAKE_DATA_PORTS": ",".join(str(server.port) for server in servers[3:]),
                        "FAKE_STAGE_EVENTS": "lookup,seed_data,write",
                        "FAKE_SLEEP": "0.5",
                    },
                    extra_args=("--cpu-trigger", "first-write-stage"),
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                manifest = json.loads((evidence / "manifest.json").read_text())
                schedule = manifest["pprof"]["cpu_schedule"]
                self.assertTrue(manifest["complete"])
                self.assertEqual(schedule["mode"], "first-write-stage")
                self.assertEqual(schedule["state"], "released_after_first_write_stage")
                self.assertEqual(schedule["stage_markers_observed"], 3)
                self.assertEqual(schedule["first_data_stage"]["key"], "fake-seed_data")
                self.assertEqual(schedule["trigger_stage"]["key"], "fake-write")
                self.assertEqual(schedule["trigger_event"]["action"], "write")
                self.assertEqual(schedule["cpu_targets_started"], 2)
                self.assertTrue(all(item["complete"] for item in manifest["pprof"]["captures"]))
        finally:
            for server in servers:
                server.__exit__(None, None, None)

    def test_first_mixed_write_releases_cpu_only_on_mixed_action(self):
        servers = [ProfileServer() for _ in range(6)]
        try:
            for server in servers:
                server.__enter__()
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                fake = self.fake_benchmark(root)
                result, evidence = self.run_wrapper(
                    root, fake,
                    {
                        "FAKE_META_PORTS": ",".join(str(server.port) for server in servers[:3]),
                        "FAKE_DATA_PORTS": ",".join(str(server.port) for server in servers[3:]),
                        "FAKE_STAGE_EVENTS": "lookup,write,mixed_write",
                        "FAKE_SLEEP": "0.5",
                    },
                    extra_args=("--cpu-trigger", "first-mixed-write", "--pprof-runtime"),
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                manifest = json.loads((evidence / "manifest.json").read_text())
                schedule = manifest["pprof"]["cpu_schedule"]
                self.assertTrue(manifest["complete"])
                self.assertTrue(manifest["pprof"]["runtime_block_mutex"])
                self.assertEqual(schedule["mode"], "first-mixed-write")
                self.assertEqual(schedule["state"], "released_after_first_mixed_write_stage")
                self.assertEqual(schedule["stage_markers_observed"], 3)
                self.assertEqual(schedule["first_data_stage"]["key"], "fake-write")
                self.assertEqual(schedule["trigger_stage"]["key"], "fake-mixed_write")
                self.assertEqual(schedule["trigger_event"]["action"], "mixed_write")
                self.assertEqual(schedule["cpu_targets_started"], 2)
                self.assertTrue(all(item["complete"] for item in manifest["pprof"]["captures"]))
        finally:
            for server in servers:
                server.__exit__(None, None, None)

    def test_runtime_capture_waits_for_matching_mixed_finish_marker(self):
        servers = [ProfileServer() for _ in range(7)]
        try:
            for server in servers:
                server.__enter__()
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                fake = self.fake_benchmark(root)
                mount_address = f"127.0.0.1:{servers[6].port}"
                result, evidence = self.run_wrapper(
                    root, fake,
                    {
                        "FAKE_META_PORTS": ",".join(str(server.port) for server in servers[:3]),
                        "FAKE_DATA_PORTS": ",".join(str(server.port) for server in servers[3:6]),
                        "FAKE_MOUNT_LISTENER": mount_address,
                        "FAKE_STAGE_EVENTS": "lookup,write,mixed_write",
                        "FAKE_STAGE_FINISH_EVENTS": "mixed_write",
                        "FAKE_SLEEP": "0.2",
                        "FAKE_FINISH_SLEEP": "0.5",
                    },
                    extra_args=(
                        "--profile", "mixed",
                        "--mount-pprof-listen", mount_address,
                        "--pprof-runtime",
                        "--cpu-trigger", "first-mixed-write",
                        "--runtime-trigger", "first-mixed-write-finish",
                    ),
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                manifest = json.loads((evidence / "manifest.json").read_text())
                schedule = manifest["pprof"]["runtime_schedule"]
                self.assertTrue(manifest["complete"])
                self.assertEqual(manifest["version"], 4)
                self.assertEqual(schedule["mode"], "first-mixed-write-finish")
                self.assertEqual(
                    schedule["state"], "released_after_first_mixed_write_finish"
                )
                self.assertEqual(schedule["stage_start_markers_observed"], 3)
                self.assertEqual(schedule["stage_finish_markers_observed"], 1)
                self.assertEqual(schedule["trigger_stage"]["key"], "fake-mixed_write")
                self.assertEqual(schedule["trigger_event"]["action"], "mixed_write")
                self.assertEqual(schedule["runtime_targets_started"], 15)
                self.assertTrue(all(item["complete"] for item in manifest["pprof"]["captures"]))
        finally:
            for server in servers:
                server.__exit__(None, None, None)

    def test_missing_mixed_finish_fails_runtime_capture_closed(self):
        servers = [ProfileServer() for _ in range(7)]
        try:
            for server in servers:
                server.__enter__()
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                fake = self.fake_benchmark(root)
                mount_address = f"127.0.0.1:{servers[6].port}"
                result, evidence = self.run_wrapper(
                    root, fake,
                    {
                        "FAKE_META_PORTS": ",".join(str(server.port) for server in servers[:3]),
                        "FAKE_DATA_PORTS": ",".join(str(server.port) for server in servers[3:6]),
                        "FAKE_MOUNT_LISTENER": mount_address,
                        "FAKE_STAGE_EVENTS": "mixed_write",
                        "FAKE_SLEEP": "0.2",
                    },
                    extra_args=(
                        "--profile", "mixed",
                        "--mount-pprof-listen", mount_address,
                        "--pprof-runtime",
                        "--runtime-trigger", "first-mixed-write-finish",
                    ),
                )
                self.assertNotEqual(result.returncode, 0)
                manifest = json.loads((evidence / "manifest.json").read_text())
                schedule = manifest["pprof"]["runtime_schedule"]
                runtime_items = [
                    item for item in manifest["pprof"]["captures"]
                    if item["name"] != "cpu"
                ]
                self.assertFalse(manifest["complete"])
                self.assertTrue(manifest["benchmark"]["success"])
                self.assertEqual(schedule["state"], "not_triggered_before_benchmark_exit")
                self.assertEqual(schedule["stage_finish_markers_observed"], 0)
                self.assertTrue(runtime_items)
                self.assertTrue(all(item["started_utc"] is None for item in runtime_items))
                self.assertTrue(any("no matching stage-finish marker" in error
                                    for error in manifest["errors"]))
        finally:
            for server in servers:
                server.__exit__(None, None, None)

    def test_unmatched_mixed_finish_does_not_release_runtime_capture(self):
        servers = [ProfileServer() for _ in range(7)]
        try:
            for server in servers:
                server.__enter__()
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                fake = self.fake_benchmark(root)
                mount_address = f"127.0.0.1:{servers[6].port}"
                result, evidence = self.run_wrapper(
                    root, fake,
                    {
                        "FAKE_META_PORTS": ",".join(str(server.port) for server in servers[:3]),
                        "FAKE_DATA_PORTS": ",".join(str(server.port) for server in servers[3:6]),
                        "FAKE_MOUNT_LISTENER": mount_address,
                        "FAKE_STAGE_FINISH_EVENTS": "mixed_write",
                        "FAKE_SLEEP": "0.2",
                    },
                    extra_args=(
                        "--profile", "mixed",
                        "--mount-pprof-listen", mount_address,
                        "--pprof-runtime",
                        "--runtime-trigger", "first-mixed-write-finish",
                    ),
                )
                self.assertNotEqual(result.returncode, 0)
                manifest = json.loads((evidence / "manifest.json").read_text())
                schedule = manifest["pprof"]["runtime_schedule"]
                runtime_items = [
                    item for item in manifest["pprof"]["captures"]
                    if item["name"] != "cpu"
                ]
                self.assertFalse(manifest["complete"])
                self.assertEqual(schedule["stage_finish_markers_observed"], 1)
                self.assertIsNone(schedule["trigger_stage"])
                self.assertTrue(all(item["started_utc"] is None for item in runtime_items))
                self.assertTrue(any("has no matching start" in error
                                    for error in manifest["errors"]))
        finally:
            for server in servers:
                server.__exit__(None, None, None)

    def test_non_data_marker_keeps_non_cpu_profiles_but_fails(self):
        servers = [ProfileServer() for _ in range(6)]
        try:
            for server in servers:
                server.__enter__()
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                fake = self.fake_benchmark(root)
                result, evidence = self.run_wrapper(
                    root, fake,
                    {
                        "FAKE_META_PORTS": ",".join(str(server.port) for server in servers[:3]),
                        "FAKE_DATA_PORTS": ",".join(str(server.port) for server in servers[3:]),
                        "FAKE_STAGE_EVENTS": "lookup",
                        "FAKE_SLEEP": "0.2",
                    },
                    extra_args=("--cpu-trigger", "first-data-write"),
                )
                self.assertNotEqual(result.returncode, 0)
                manifest = json.loads((evidence / "manifest.json").read_text())
                captures = manifest["pprof"]["captures"]
                cpu = [item for item in captures if item["name"] == "cpu"]
                non_cpu = [item for item in captures if item["name"] != "cpu"]
                self.assertFalse(manifest["complete"])
                self.assertTrue(manifest["benchmark"]["success"])
                self.assertTrue(manifest["pprof"]["capture_started"])
                self.assertEqual(manifest["pprof"]["cpu_schedule"]["state"],
                                 "not_triggered_before_benchmark_exit")
                self.assertEqual(manifest["pprof"]["cpu_schedule"]["stage_markers_observed"], 1)
                self.assertIsNone(manifest["pprof"]["cpu_schedule"]["first_data_stage"])
                self.assertEqual(len(cpu), 2)
                self.assertTrue(all(not item["complete"] for item in cpu))
                self.assertTrue(all(item["started_utc"] is None for item in cpu))
                self.assertTrue(all(item["complete"] for item in non_cpu))
                self.assertTrue(any("CPU trigger was not observed" in error
                                    for error in manifest["errors"]))
                self.assertFalse((evidence / "profiles" / "meta-2-cpu.pprof").exists())
                self.assertFalse((evidence / "profiles" / "data-1-cpu.pprof").exists())
        finally:
            for server in servers:
                server.__exit__(None, None, None)

    def test_help_is_a_short_smoke(self):
        result = subprocess.run(
            [sys.executable, "-B", str(SCRIPT), "-h"],
            env=wrapper_env(), capture_output=True, text=True, timeout=5,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("usage:", result.stdout)
        self.assertIn("--evidence-dir", result.stdout)
        self.assertIn("--cpu-trigger", result.stdout)
        self.assertIn("--runtime-trigger", result.stdout)


if __name__ == "__main__":
    unittest.main()
