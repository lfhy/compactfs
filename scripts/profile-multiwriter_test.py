#!/usr/bin/env python3
"""Bounded tests for the multiwriter pprof diagnostic wrapper."""

import gzip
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
SPEC = importlib.util.spec_from_file_location("profile_multiwriter", SCRIPT)
PROFILE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PROFILE)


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
        self.started = threading.Event()
        self.release = threading.Event()
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                owner.paths.append(self.path)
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
time.sleep(float(os.environ.get("FAKE_SLEEP", "0.5")))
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
                self.assertTrue(manifest["benchmark"]["success"])
                self.assertEqual(manifest["pprof"]["leader"], "meta-2")
                self.assertEqual(len(manifest["pprof"]["captures"]), 12)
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

    def test_help_is_a_short_smoke(self):
        result = subprocess.run(
            [sys.executable, "-B", str(SCRIPT), "-h"],
            env=wrapper_env(), capture_output=True, text=True, timeout=5,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("usage:", result.stdout)
        self.assertIn("--evidence-dir", result.stdout)


if __name__ == "__main__":
    unittest.main()
