#!/usr/bin/env python3
"""Reproducible multi-writer benchmark for a real CompactFS cluster.

The runner owns one Gateway, three independent Meta Raft voters, three RF3 Data
processes and an independent Auth process. Every workload invocation is a
separate Go SDK process. It never talks to or signals an unowned cpfs process.

The full matrix intentionally limits 1M metadata reads to concurrency 1 and 32,
and data mutations to 1k/10k (plus one 100k/32 case). This is an explicit
resource bound, not an omitted-success claim; the emitted plan records it.
"""
import argparse
from collections import Counter, defaultdict
import hashlib
import json
import os
from pathlib import Path
import platform
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request


ROOT = Path(__file__).resolve().parent.parent
CLIENT_SOURCE = ROOT / "scripts" / "benchmark-multiwriter-client.go"
CLK_TCK = os.sysconf("SC_CLK_TCK")
PAGE_SIZE = os.sysconf("SC_PAGE_SIZE")
MAX_OBJECTS = 1_000_000
GROWING_ACTIONS = {"seed_meta", "seed_data", "create", "write", "chunk_write", "sync"}
SHRINKING_ACTIONS = {"delete", "cleanup"}
FULL_MATRIX = {
    "all_concurrency": [1, 2, 4, 8, 16, 32],
    "metadata_scales": [1_000, 10_000, 100_000, 1_000_000],
    "metadata_1m_concurrency": [1, 32],
    "mutation_scales": [1_000, 10_000],
    "large_mutation_concurrency": [32],
    "large_mutation_scale": 100_000,
    "one_million_mutation": [32],
    "data_scales": [1_000, 10_000],
    "large_data_scale": 100_000,
    "chunk_scale": 1_048_576,
}
SMOKE_MATRIX = {
    "all_concurrency": [1, 2],
    "metadata_scales": [1_000],
    "metadata_1m_concurrency": [],
    "mutation_scales": [1_000],
    "large_mutation_concurrency": [],
    "large_mutation_scale": 0,
    "one_million_mutation": [],
    "data_scales": [1_000],
    "large_data_scale": 0,
    "chunk_scale": 1_048_576,
}
EVIDENCE_MATRIX = {
    "all_concurrency": [1, 2, 4, 8, 16, 32],
    "metadata_scales_all_concurrency": [1_000, 10_000],
    "metadata_100k_concurrency": [1, 32],
    "metadata_1m_actions": {"lookup": [32], "stat": [32], "list": [32], "open": []},
    "mutation_scales_all_concurrency": [1_000, 10_000],
    "mutation_large_scale": 100_000,
    "mutation_large_concurrency": [32],
    "data_scales_all_concurrency": [1_000, 10_000],
    "data_large_read_scale": 100_000,
    "chunk_scale": 1_048_576,
    "chunk_cells": {
        1_000: [1, 2, 4, 8, 16, 32],
        10_000: [1, 32],
        100_000: [32],
    },
    "chunk_operation_cap": 128,
    "sync_operation_cap": 256,
    "sync_cells": {1_000: [1, 2, 4, 8, 16, 32], 10_000: [1, 32]},
}


def eprint(*args):
    print(*args, file=sys.stderr, flush=True)


def wait_until(label, predicate, watched=(), timeout=180.0):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        for process in watched:
            if process.poll() is not None:
                raise RuntimeError(f"{label}: owned process {process.name} exited rc={process.poll()}")
        try:
            value = predicate()
            if value:
                return value
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            last = repr(exc)
        time.sleep(0.1)
    raise RuntimeError(f"{label}: timeout; last={last}")


def read_json_url(url, timeout=2.0, headers=None):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    request = urllib.request.Request(url, headers=headers or {})
    with opener.open(request, timeout=timeout) as response:
        return json.load(response)


def http_ok(url, timeout=2.0):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(url, timeout=timeout) as response:
        return response.status == 200


def proc_identity(pid):
    raw = Path(f"/proc/{pid}/stat").read_text()
    close = raw.rfind(")")
    fields = raw[close + 2 :].split()
    return {
        "pid": pid,
        "state": fields[0],
        "ppid": int(fields[1]),
        "pgrp": int(fields[2]),
        "starttime": int(fields[19]),
        "utime": int(fields[11]),
        "stime": int(fields[12]),
        "rss_bytes": int(fields[21]) * PAGE_SIZE,
    }


def proc_cmdline(pid):
    body = Path(f"/proc/{pid}/cmdline").read_bytes()
    return body.replace(b"\0", b" ").decode(errors="replace")


def process_group_members(pgid):
    members = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            identity = proc_identity(int(entry.name))
        except (FileNotFoundError, ProcessLookupError, ValueError, IndexError):
            continue
        if identity["pgrp"] == pgid:
            members.append(identity["pid"])
    return members


class OwnedProcess:
    def __init__(self, name, argv, root, env, record_command=None):
        self.name = name
        self.root = Path(root)
        self.log_path = self.root / f"{name}.log"
        self.log = open(self.log_path, "ab", buffering=0)
        self.recorded_argv = list(record_command or argv)
        self.process = subprocess.Popen(
            [str(value) for value in argv],
            stdin=subprocess.DEVNULL,
            stdout=self.log,
            stderr=subprocess.STDOUT,
            env=env,
            start_new_session=True,
        )
        identity = proc_identity(self.process.pid)
        if identity["pgrp"] != self.process.pid:
            raise RuntimeError(f"{name}: process group was not established")
        self.pid = self.process.pid
        self.pgid = identity["pgrp"]
        self.starttime = identity["starttime"]

    def poll(self):
        return self.process.poll()

    def verify_owned(self):
        try:
            identity = proc_identity(self.pid)
        except FileNotFoundError:
            return False
        if identity["starttime"] != self.starttime or identity["pgrp"] != self.pgid:
            raise RuntimeError(f"{self.name}: PID identity changed; refusing signal")
        if str(self.root) not in proc_cmdline(self.pid) and str(self.root) not in self.recorded_argv:
            raise RuntimeError(f"{self.name}: cmdline no longer belongs to this runner")
        return True

    def terminate(self):
        try:
            if self.poll() is None:
                if self.verify_owned():
                    os.killpg(self.pgid, signal.SIGTERM)
                try:
                    self.process.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    if self.verify_owned():
                        os.killpg(self.pgid, signal.SIGKILL)
                    self.process.wait(timeout=10)
        finally:
            if not self.log.closed:
                self.log.close()
        return self.process.returncode

    def still_alive_owned(self):
        try:
            identity = proc_identity(self.pid)
        except FileNotFoundError:
            return False
        return identity["starttime"] == self.starttime and identity["pgrp"] == self.pgid

    def owned_group_members(self):
        return process_group_members(self.pgid)


class ProcSampler:
    """Samples only explicit PIDs; RSS is the sum of per-process peaks."""
    def __init__(self, processes):
        self.processes = list(processes)
        self.pids = [p.pid for p in self.processes]
        self.baseline = {}
        self.last = {}
        self.io_baseline = {}
        self.io_last = {}
        self.peak = Counter()
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)
        now = time.monotonic()
        for pid in self.pids:
            self._sample(pid, now)

    def _sample(self, pid, now):
        try:
            item = proc_identity(pid)
        except (FileNotFoundError, ProcessLookupError):
            return
        ticks = item["utime"] + item["stime"]
        self.baseline.setdefault(pid, (now, ticks))
        self.last[pid] = (now, ticks)
        try:
            io_values = {}
            for line in Path(f"/proc/{pid}/io").read_text().splitlines():
                key, value = line.split(":", 1)
                io_values[key] = int(value)
            current_io = (
                io_values.get("read_bytes", 0),
                io_values.get("write_bytes", 0),
                io_values.get("rchar", 0),
                io_values.get("wchar", 0),
            )
            self.io_baseline.setdefault(pid, current_io)
            self.io_last[pid] = current_io
        except (FileNotFoundError, ProcessLookupError, OSError, ValueError):
            pass
        if item["rss_bytes"] > self.peak[pid]:
            self.peak[pid] = item["rss_bytes"]

    def _run(self):
        while not self.stop_event.wait(0.2):
            now = time.monotonic()
            for pid in self.pids:
                self._sample(pid, now)

    def start(self):
        self.thread.start()
        return self

    def finish(self):
        self.stop_event.set()
        self.thread.join(timeout=2)
        now = time.monotonic()
        for pid in self.pids:
            self._sample(pid, now)
        cpu = sum((last - self.baseline.get(pid, (now, last))[1]) for pid, (_, last) in self.last.items()) / CLK_TCK
        io_delta = [0, 0, 0, 0]
        for pid, current in self.io_last.items():
            baseline = self.io_baseline.get(pid, current)
            for index in range(4):
                io_delta[index] += max(0, current[index] - baseline[index])
        return {
            "cpu_seconds": cpu,
            "rss_peak_sum_bytes": sum(self.peak.values()),
            "sampled_processes": len(self.last),
            "sample_interval_ms": 200,
            "read_bytes": io_delta[0],
            "write_bytes": io_delta[1],
            "rchar": io_delta[2],
            "wchar": io_delta[3],
        }


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def read_mem_total():
    values = {}
    for line in Path("/proc/meminfo").read_text().splitlines():
        key, rest = line.split(":", 1)
        values[key] = rest.strip()
    return values.get("MemTotal", "unknown")


def cpu_description():
    models = []
    sockets = 0
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.startswith("model name"):
            value = line.split(":", 1)[1].strip()
            if value not in models:
                models.append(value)
        if line.startswith("physical id"):
            sockets = max(sockets, int(line.split(":", 1)[1]) + 1)
    return {"models": models, "logical_cpus": os.cpu_count(), "physical_sockets_seen": sockets}


def directory_usage(path):
    files = 0
    apparent = 0
    allocated = 0
    path = Path(path)
    if not path.exists():
        return {"files": 0, "apparent_bytes": 0, "allocated_bytes": 0}
    for base, _, names in os.walk(path):
        for name in names:
            try:
                info = os.lstat(Path(base) / name)
            except FileNotFoundError:
                continue
            if not os.path.isfile(Path(base) / name):
                continue
            files += 1
            apparent += info.st_size
            allocated += info.st_blocks * 512
    return {"files": files, "apparent_bytes": apparent, "allocated_bytes": allocated}


def percentile_from_buckets(histogram, percent):
    counts = {int(key): int(value) for key, value in histogram.items()}
    total = sum(counts.values())
    if total == 0:
        return None
    rank = max(1, (total * percent + 99) // 100)
    seen = 0
    for upper in sorted(counts):
        seen += counts[upper]
        if seen >= rank:
            return upper
    return max(counts)


class Stage:
    def __init__(self, key, result):
        self.key = key
        self.result = result


class Benchmark:
    def __init__(self, args):
        self.args = args
        self.repo = Path(args.source_root).resolve()
        self.binary = Path(args.binary).resolve()
        self.work_root = Path(args.work_root).resolve()
        self.work = Path(tempfile.mkdtemp(prefix="cpfs-multiwriter-benchmark-", dir=self.work_root))
        self.home = self.work / "home"
        self.config_root = self.home / ".compactfs"
        self.credentials = self.work / "credentials"
        self.empty = self.work / "empty.toml"
        self.client = self.work / "compactfs-multiwriter-client"
        self.env = os.environ.copy()
        self.env.update({"HOME": str(self.home), "GOWORK": "off", "CGO_ENABLED": "0"})
        self.owned = []
        self.ports = set()
        self.roles = {}
        self.stages = []
        self.plan = []
        self.checks = []
        self.skips = []
        self.usage_snapshots = []
        self.logical_written_bytes = 0
        self.data_payload_bytes_written = 0
        self.namespace_files_live = 0
        self.namespace_files_high_water = 0
        self.startup_commands = []
        self.one_shot_commands = []
        self.startup_processes = []
        self.writer_process_count = 0
        self.configuration = {}
        self.discovery = None
        self.raft_readiness = None
        self.cleanup = None
        self.mesh_key = secrets.token_hex(24)
        self.args_stage_timeout = args.stage_timeout

    def port(self):
        while True:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                value = sock.getsockname()[1]
            if value not in self.ports:
                self.ports.add(value)
                return value

    def command(self, argv):
        return [str(self.binary)] + [str(value) for value in argv]

    def remaining_budget(self):
        if not hasattr(self, "deadline"):
            return self.args_stage_timeout
        return self.deadline - time.monotonic()

    def resource_estimate(self):
        if self.args.profile == "smoke":
            logical = 512 << 20
            metadata = 1 << 30
        elif self.args.profile == "evidence":
            # Conservative upper bound for 1k/10k data write, overwrite, append,
            # 100k read seed, 1MiB chunk cells and the empty 1M metadata tree.
            logical = 5 << 30
            metadata = 12 << 30
        else:
            # The broader full matrix retains larger mutable/96k chunk data and
            # adds 1M create/delete workloads; reserve for >4x RF3/object overhead.
            logical = 40 << 30
            metadata = 30 << 30
        backend_reserve = logical * 4
        required = metadata + backend_reserve + (10 << 30)
        required_gib = max(self.args.min_free_gib, required / (1 << 30))
        free = shutil.disk_usage(self.work_root).free
        return {
            "profile": self.args.profile,
            "estimated_logical_data_bytes": logical,
            "estimated_metadata_bytes": metadata,
            "backend_multiplier": 4,
            "headroom_bytes": 10 << 30,
            "required_free_bytes": int(required_gib * (1 << 30)),
            "free_bytes_before": free,
            "accepted": free >= required_gib * (1 << 30),
        }

    def recorded(self, argv):
        redacted = ["<mesh-key>" if str(value) == self.mesh_key else str(value) for value in argv]
        return redacted

    def start(self, name, argv, cwd=None, env=None):
        process = OwnedProcess(
            name,
            self.command(argv),
            self.work,
            env or self.env,
            record_command=self.recorded(self.command(argv)),
        )
        self.owned.append(process)
        self.startup_processes.append(process)
        self.startup_commands.append(process.recorded_argv)
        return process

    def run_command(self, argv, timeout=180, env=None):
        recorded = self.recorded(self.command(argv))
        self.one_shot_commands.append(recorded)
        result = subprocess.run(
            self.command(argv),
            cwd=self.repo,
            env=env or self.env,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        if result.returncode:
            raise RuntimeError(f"owned command failed {recorded}: {result.stderr[-4000:]}")
        return result

    def run_go(self, argv, timeout=180):
        result = subprocess.run(
            ["go", *[str(value) for value in argv]], cwd=self.repo, env=self.env,
            capture_output=True, text=True, timeout=timeout,
        )
        if result.returncode:
            raise RuntimeError(f"go command failed: {argv}: {result.stderr[-4000:]}")
        return result

    def assert_clean_source(self):
        top = subprocess.run(
            ["git", "rev-parse", "--show-toplevel"], cwd=self.repo, capture_output=True, text=True, check=True
        ).stdout.strip()
        if Path(top).resolve() != self.repo:
            raise RuntimeError(f"--source-root must be the repository root: {self.repo} != {top}")
        if not self.args.allow_dirty_source:
            status = subprocess.run(
                ["git", "status", "--porcelain"], cwd=self.repo, capture_output=True, text=True, check=True
            ).stdout.strip()
            if status:
                raise RuntimeError("benchmark binary source tree is dirty; use a clean detached worktree")
        self.git_commit = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=self.repo, capture_output=True, text=True, check=True
        ).stdout.strip()
        self.git_status = subprocess.run(
            ["git", "status", "--porcelain"], cwd=self.repo, capture_output=True, text=True, check=True
        ).stdout.strip().splitlines()
        self.git_parent_commit = subprocess.run(
            ["git", "rev-parse", "HEAD^"], cwd=self.repo, capture_output=True, text=True, check=True
        ).stdout.strip()
        tracked = subprocess.run(
            ["git", "ls-files", "--error-unmatch", "scripts/benchmark-multiwriter.py",
             "scripts/benchmark-multiwriter-client.go"], cwd=self.repo, capture_output=True, text=True
        )
        self.harness_tracked = tracked.returncode == 0
        if not self.args.allow_dirty_source and not self.harness_tracked:
            raise RuntimeError("benchmark harness is not committed in the source tree")
        tracked_harness = self.repo / "scripts" / "benchmark-multiwriter.py"
        executing_harness = Path(__file__).resolve()
        self.harness_sha256 = sha256_file(executing_harness)
        self.tracked_harness_sha256 = sha256_file(tracked_harness)
        if not self.args.allow_dirty_source and self.harness_sha256 != self.tracked_harness_sha256:
            raise RuntimeError("executing harness differs from the clean tracked source tree")

    def build(self):
        if self.args.profile in ("evidence", "full") and not self.args.build_binary:
            raise RuntimeError("evidence/full runs require --build-binary from the clean source tree")
        self.binary_built_by_runner = bool(self.args.build_binary)
        if self.args.build_binary:
            self.binary.parent.mkdir(parents=True, exist_ok=True)
            self.run_go(["build", "-trimpath", "-o", str(self.binary), "."], timeout=300)
        if not self.binary.is_file():
            raise RuntimeError(f"binary does not exist: {self.binary}")
        source = self.repo / "scripts" / "benchmark-multiwriter-client.go"
        self.run_go(["build", "-trimpath", "-o", str(self.client), str(source)], timeout=180)

    def initialise_files(self):
        self.home.mkdir(parents=True, exist_ok=True)
        self.config_root.mkdir(parents=True, exist_ok=True)
        for name in ("config.toml", "gateway.toml", "auth.toml", "meta.toml", "data.toml"):
            (self.config_root / name).write_text("")
        self.empty.write_text("")
        (self.work / "owner").write_text("benchmark-multiwriter.py\n")

    def environment_report(self):
        disk = shutil.disk_usage(self.work_root)
        load_average = Path("/proc/loadavg").read_text().strip()
        return {
            "hostname": socket.gethostname(),
            "os": platform.platform(),
            "kernel": platform.release(),
            "cpu": cpu_description(),
            "memory_total": read_mem_total(),
            "work_root": str(self.work_root),
            "work_root_free_bytes": disk.free,
            "python": sys.version,
            "go": self.run_go(["version"], timeout=30).stdout.strip(),
            "git_commit": self.git_commit,
            "git_parent_commit": self.git_parent_commit,
            "git_status_clean": not self.git_status,
            "harness_tracked": self.harness_tracked,
            "harness_sha256": self.harness_sha256,
            "tracked_harness_sha256": self.tracked_harness_sha256,
            "source_root": str(self.repo),
            "binary": str(self.binary),
            "binary_sha256": sha256_file(self.binary),
            "binary_built_by_runner": self.binary_built_by_runner,
            "client": str(self.client),
            "client_sha256": sha256_file(self.client),
            "client_source_sha256": sha256_file(self.repo / "scripts" / "benchmark-multiwriter-client.go"),
            "binary_module": self.run_go(["version", "-m", str(self.binary)], timeout=30).stdout,
            "build": "CGO_ENABLED=0 GOWORK=off go build -trimpath",
            "load_average_start": load_average,
            "topology": "single shared host, loopback TCP, one Gateway + independent Auth + 3 Meta Raft voters + 3 independent RF3 Data processes + independent writer processes",
            "codec": "raw",
            "sync": "strict metadata reads; data route proxy; Write uses RF3 backend commit plus explicit File.Sync(true)",
        }

    def start_cluster(self):
        gw_port = self.port()
        self.gateway = f"http://127.0.0.1:{gw_port}"
        gateway = self.start(
            "gateway",
            ["-gw", self.gateway, "gw", "-c", self.empty, "--host", "127.0.0.1", "--port", gw_port,
             "--advertise", self.gateway, "--region", "benchmark", "--mesh-key", self.mesh_key],
        )
        wait_until("gateway health", lambda: http_ok(self.gateway + "/healthz"), (gateway,), 30)
        members = ",".join(
            f"meta-{i}@{self.gateway}/v1/services/meta/meta-{i}@1@{120 - i * 20}" for i in range(1, 4)
        )
        self.run_command(
            ["server", "init", "-c", self.empty, "--directory", self.credentials, "--data-nodes", "3",
             "--compute-nodes", "0", "--meta-server", self.gateway, "--meta-raft-members", members],
            timeout=120,
        )
        auth_cfg = json.loads((self.credentials / "auth.json").read_text())
        meta_cfg = json.loads((self.credentials / "meta-1.json").read_text())
        if len(meta_cfg.get("consensus", {}).get("members", [])) != 3:
            raise RuntimeError("server init did not create exactly three Meta voters")
        self.auth_port = self.port()
        auth = self.start(
            "auth",
            ["-gw", self.gateway, "auth", "-c", self.empty, "--cluster-config", self.credentials / "auth.json",
             "--host", "127.0.0.1", "--port", self.auth_port, "--advertise", f"http://127.0.0.1:{self.auth_port}",
             "--state", self.work / "auth" / "state.db", "--mesh-key", self.mesh_key],
        )
        wait_until("auth health", lambda: http_ok(f"http://127.0.0.1:{self.auth_port}/healthz"), (auth,), 60)
        self.meta_ports = [self.port() for _ in range(3)]
        self.meta_routes = [f"{self.gateway}/v1/services/meta/meta-{i}" for i in range(1, 4)]
        self.metas = []
        for i in range(3):
            directory = self.work / f"meta-{i+1}"
            directory.mkdir()
            process = self.start(
                f"meta-{i+1}",
                ["-gw", self.gateway, "server", "meta", "-c", self.empty,
                 "--cluster-config", self.credentials / f"meta-{i+1}.json",
                 "--listen", f"127.0.0.1:{self.meta_ports[i]}",
                 "--advertise", f"http://127.0.0.1:{self.meta_ports[i]}",
                 "--metadata", directory / "namespace.db", "--cluster-index", directory / "placement.db",
                 "--authority-directory", directory / "authority", "--external-auth", "--auth-server", self.gateway,
                 "--mesh-key", self.mesh_key, "--node-lease", "30s", "--maintenance-interval", "0",
                 "--metadata-engine", "bbolt", "--cache", "", "--writeback=false", "--metadata-backup=false",
                 "--codec", "raw", "--worker-mode", "local", "--chunk-size", "1MiB",
                 "--read-cache-bytes", "0", "--read-ahead", "0", "--sync-mode", "backend",
                 "--data-volume-bytes", "32MiB", "--data-volume-objects", "64", "--data-volume-slots", "64"],
            )
            self.metas.append(process)
        self.data_ports = [self.port() for _ in range(3)]
        self.datas = []
        for i in range(3):
            directory = self.work / f"data-{i+1}"
            directory.mkdir()
            process = self.start(
                f"data-{i+1}",
                ["-gw", self.gateway, "server", "data", "-c", self.empty,
                 "--cluster-config", self.credentials / f"data-{i+1}.json",
                 "--listen", f"127.0.0.1:{self.data_ports[i]}",
                 "--advertise", f"http://127.0.0.1:{self.data_ports[i]}",
                 "--directory", directory, "--heartbeat", "2s", "--mesh-key", self.mesh_key,
                 "--request-timeout", "2m"],
            )
            self.datas.append(process)

        def discover():
            return read_json_url(
                self.gateway + "/v1/gateway/discover",
                headers={"X-Cpfs-Mesh-Key": self.mesh_key},
            )

        wait_until(
            "service discovery",
            lambda: all(
                sum(1 for service in discover()["services"] if service.get("kind") == kind) == count
                for kind, count in (("meta", 3), ("data", 3), ("auth", 1))
            ),
            self.metas + self.datas + [auth], 120,
        )
        wait_until(
            "Meta quorum leader and RF3 readiness",
            lambda: self.leader_ready(),
            self.metas + self.datas, 180,
        )
        self.discovery = discover()
        self.roles = {
            "gateway": self.gateway,
            "auth": f"http://127.0.0.1:{self.auth_port}",
            "meta_listen": self.meta_ports,
            "meta_routes": self.meta_routes,
            "data_listen": self.data_ports,
            "leader": self.leader_index + 1,
        }
        self.configuration = {
            "gateway": {"count": 1, "listen": f"127.0.0.1:{gw_port}", "region": "benchmark"},
            "auth": {
                "count": 1, "independent_process": True, "listen": f"127.0.0.1:{self.auth_port}",
                "raft_members_seen_in_generated_config": len(auth_cfg.get("consensus", {}).get("members", [])),
            },
            "meta": {
                "count": 3,
                "raft_voters": len(meta_cfg.get("consensus", {}).get("members", [])),
                "voter_weights": [120, 100, 80],
                "listen": [f"127.0.0.1:{port}" for port in self.meta_ports],
                "metadata_engine": "bbolt",
                "authority_directory": "independent per Meta",
                "maintenance_interval": "0",
            },
            "data": {
                "count": 3,
                "replication_factor": 3,
                "backend": "independent Local object directories",
                "listen": [f"127.0.0.1:{port}" for port in self.data_ports],
                "heartbeat": "2s",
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
            "go_gc_metrics": "writer runtime.MemStats; server Go GC has no benchmark-facing runtime endpoint",
        }
        self.checks.append("three independent Meta processes form an active Raft quorum; all three Data processes are registered and the leader file service is healthy")
        self.usage("after-startup")

    def leader_ready(self):
        statuses = []
        for index, route in enumerate(self.meta_routes):
            try:
                status = read_json_url(route + "/replicaz", timeout=1)
            except (OSError, ValueError):
                continue
            status["benchmark_index"] = index
            statuses.append(status)
        if len(statuses) != 3:
            return False
        leaders = [status for status in statuses if status.get("active") and status.get("role") == "leader"]
        if len(leaders) != 1:
            if len(leaders) > 1:
                raise RuntimeError("multiple active Meta leaders")
            return False
        leader_status = leaders[0]
        leader = int(leader_status["benchmark_index"])
        terms = {status.get("term") for status in statuses}
        leader_ids = {status.get("leader_id") for status in statuses}
        if len(terms) != 1 or len(leader_ids) != 1 or None in terms or "" in leader_ids:
            return False
        if any(not status.get("ready") or not status.get("voting_ready") for status in statuses):
            return False
        if any(int(status.get("benchmark_index", -1)) in (None, -1) for status in statuses):
            return False
        try:
            if not http_ok(self.meta_routes[leader] + "/healthz", timeout=1):
                return False
        except OSError:
            return False
        self.leader_index = leader
        self.raft_readiness = {
            "term": next(iter(terms)),
            "leader_id": next(iter(leader_ids)),
            "meta": [
                {key: status.get(key) for key in (
                    "node_id", "role", "ready", "voting_ready", "active", "term", "leader_id",
                    "last", "committed", "applied", "head_hash",
                )}
                for status in statuses
            ],
        }
        return True

    def usage(self, label):
        roots = [self.work / f"data-{i}" / "objects" for i in range(1, 4)]
        items = [directory_usage(root) for root in roots]
        item = {
            "label": label,
            "time_unix": time.time(),
            "data_backends": items,
            "objects": sum(value["files"] for value in items),
            "apparent_bytes": sum(value["apparent_bytes"] for value in items),
            "allocated_bytes": sum(value["allocated_bytes"] for value in items),
        }
        self.usage_snapshots.append(item)
        return item

    def assert_rf3_growth(self, before, after, label):
        before_counts = [int(item["files"]) for item in before["data_backends"]]
        after_counts = [int(item["files"]) for item in after["data_backends"]]
        deltas = [current - prior for prior, current in zip(before_counts, after_counts)]
        if len(deltas) != 3 or any(delta <= 0 for delta in deltas) or len(set(deltas)) != 1:
            raise RuntimeError(
                f"{label}: RF3 backend growth is not present on all three Data processes: "
                f"before={before_counts} after={after_counts} deltas={deltas}"
            )
        self.checks.append(
            f"{label}: all three independent Data backends grew by the same {deltas[0]} files, "
            "demonstrating physical RF3 publication rather than logical registration alone"
        )
        return deltas

    def split(self, total, workers):
        base, remainder = divmod(total, workers)
        pieces = []
        start = 0
        for worker in range(workers):
            count = base + (1 if worker < remainder else 0)
            pieces.append((start, count))
            start += count
        return pieces

    def account_objects(self, action, count):
        delta = 0
        if action in GROWING_ACTIONS:
            delta = count
        elif action in SHRINKING_ACTIONS:
            delta = -count
        self.namespace_files_live += delta
        self.namespace_files_high_water = max(self.namespace_files_high_water, self.namespace_files_live)
        if self.namespace_files_live < 0:
            raise RuntimeError("namespace file accounting underflow")
        if self.namespace_files_live > MAX_OBJECTS:
            raise RuntimeError(
                f"benchmark object cap exceeded: live={self.namespace_files_live} high={self.namespace_files_high_water}"
            )

    def run_workers(self, key, action, count, workers, dataset=None, prefix=None, payload_bytes=65536, salt=1,
                    sample_every=0, rename_from="f", rename_to="r", path=None, shared_bytes=None,
                    route="proxy", requested=None, setup=False, randomize=False, population=None):
        if hasattr(self, "deadline") and time.monotonic() >= self.deadline:
            raise RuntimeError(f"{key}: max total wall-time budget exhausted before new stage")
        if count > MAX_OBJECTS or int(population or 0) > MAX_OBJECTS:
            raise RuntimeError(f"{key}: count/population exceeds strict {MAX_OBJECTS} object limit")
        if action in GROWING_ACTIONS and self.namespace_files_live + count > MAX_OBJECTS:
            raise RuntimeError(
                f"{key}: would exceed {MAX_OBJECTS} live files: {self.namespace_files_live}+{count}"
            )
        stage_dir = self.work / "results" / key
        stage_dir.mkdir(parents=True)
        barrier = stage_dir / "barrier"
        barrier.mkdir()
        pieces = self.split(count, workers)
        runs = []
        writer_argv = []
        for worker, (start, worker_count) in enumerate(pieces):
            argv = [
                str(self.client), "-server", self.gateway, "-credentials", str(self.credentials / "client.json"),
                "-route", route, "-action", action, "-worker", str(worker), "-workers", str(workers),
                "-start", str(start), "-count", str(worker_count), "-payload-bytes", str(payload_bytes),
                "-salt", str(salt), "-sample-every", str(sample_every), "-barrier", str(barrier),
                "-result", str(stage_dir / f"worker-{worker}.json"), "-timeout", f"{self.args_stage_timeout}s",
                "-rename-from", rename_from, "-rename-to", rename_to,
            ]
            if dataset is not None:
                argv += ["-dataset", str(dataset), "-dataset-writers", "32"]
            if prefix is not None:
                argv += ["-prefix", str(prefix)]
            if path is not None:
                argv += ["-path", path]
            if shared_bytes is not None:
                argv += ["-shared-bytes", str(shared_bytes)]
            if randomize:
                argv += ["-randomize", "-population", str(population or count)]
            writer_argv.append(self.recorded(argv))
            process = OwnedProcess(
                f"{key}-writer-{worker}", argv, stage_dir, self.env, record_command=self.recorded(argv)
            )
            self.owned.append(process)
            self.writer_process_count += 1
            runs.append((process, stage_dir / f"worker-{worker}.json"))
        try:
            wait_until(
                f"{key}: all writers connected",
                lambda: all((barrier / f"ready-{i}").exists() for i in range(workers)),
                [process for process, _ in runs], min(120, max(1, self.remaining_budget())),
            )
        except Exception:
            for process, _ in runs:
                process.terminate()
            raise
        sampler = ProcSampler([process for process in self.owned if process.poll() is None]).start()
        stage_started_utc = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        started = time.monotonic()
        (barrier / "start").write_text("")
        deadline = started + self.args_stage_timeout
        for process, _ in runs:
            remaining = min(max(1.0, deadline - time.monotonic()), self.remaining_budget())
            if remaining <= 0:
                for owned, _ in runs:
                    owned.terminate()
                raise RuntimeError(f"{key}: total wall-time budget exhausted during stage")
            try:
                process.process.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                process.terminate()
                raise RuntimeError(f"{key}: writer timeout")
        wall = time.monotonic() - started
        resources = sampler.finish()
        results = []
        errors = []
        for process, result_path in runs:
            process.log.close()
            if result_path.exists():
                try:
                    item = json.loads(result_path.read_text())
                except ValueError as exc:
                    errors.append(f"{process.name}: invalid result: {exc}")
                    continue
                results.append(item)
                if item.get("error"):
                    errors.append(f"{process.name}: {item['error']}")
            else:
                errors.append(f"{process.name}: no result (rc={process.poll()})")
            if process.poll() not in (None, 0):
                errors.append(f"{process.name}: rc={process.poll()}")
        histogram = Counter()
        operations = failures = bytes_done = pages = entries = verified = checksum_bytes = 0
        go_num_gc = go_pause_ns = writer_cpu_ns = 0
        measurement_seconds_max = exec_seconds_max = 0.0
        checksums = []
        checks = {}
        for item in results:
            operations += int(item.get("operations", 0))
            failures += int(item.get("failures", 0))
            bytes_done += int(item.get("bytes", 0))
            pages += int(item.get("pages", 0))
            entries += int(item.get("entries", 0))
            verified += int(item.get("verified", 0))
            checksum_bytes += int(item.get("checksum_bytes", 0))
            go_num_gc += int(item.get("go_num_gc", 0))
            go_pause_ns += int(item.get("go_gc_pause_ns", 0))
            writer_cpu_ns += int(item.get("cpu_user_ns", 0)) + int(item.get("cpu_system_ns", 0))
            measurement_seconds_max = max(measurement_seconds_max, float(item.get("measurement_seconds", 0)))
            exec_seconds_max = max(exec_seconds_max, float(item.get("exec_seconds", 0)))
            if item.get("checksum_sha256"):
                checksums.append(item["checksum_sha256"])
            for name, value in (item.get("checks") or {}).items():
                checks[name] = value
            for bucket in item.get("latency_buckets") or []:
                if isinstance(bucket, dict):
                    upper, amount = bucket.get("upper_us", 0), bucket.get("count", 0)
                else:
                    upper, amount = bucket
                histogram[str(int(upper))] += int(amount)
        requested = int(requested if requested is not None else count)
        measured = entries if action == "list" else operations
        expected = requested if action != "list" else requested
        success = not errors and measured == expected
        effective_seconds = measurement_seconds_max if measurement_seconds_max > 0 else wall
        ops_per_second = measured / effective_seconds if effective_seconds > 0 else None
        mib_per_second = bytes_done / (1 << 20) / effective_seconds if effective_seconds > 1e-9 else None
        stage = {
            "key": key,
            "action": action,
            "scale": self.current_scale,
            "concurrency": workers,
            "operations": measured,
            "requested": expected,
            "setup_only": setup,
            "pages": pages,
            "entries": entries,
            "successes": operations if action != "list" else entries,
            "failures": failures,
            "errors": errors,
            "bytes": bytes_done,
            "MiB": round(bytes_done / (1 << 20), 6),
            "wall_seconds": round(wall, 6),
            "measurement_seconds_max": round(measurement_seconds_max, 6),
            "worker_exec_seconds_max": round(exec_seconds_max, 6),
            "stage_ops_per_second": round(measured / wall, 3) if wall > 0 else None,
            "ops_per_second": round(ops_per_second, 3) if ops_per_second is not None else None,
            "MiB_per_second": round(mib_per_second, 6) if mib_per_second is not None else None,
            "p50_us": percentile_from_buckets(histogram, 50),
            "p95_us": percentile_from_buckets(histogram, 95),
            "p99_us": percentile_from_buckets(histogram, 99),
            "percentile_method": "aggregated sparse histogram, roughly 2% width above 20us; reported value is bucket upper bound",
            "throughput_window": "first to last timed operation across concurrent worker processes; excludes process startup, barrier, result publication and teardown",
            "checksum_sha256": hashlib.sha256("".join(checksums).encode()).hexdigest() if checksums else None,
            "checksum_bytes": checksum_bytes,
            "verified_operations": verified,
            "checks": checks,
            "confirmation_boundary": self.boundary_for(action),
            "query_pattern": "random affine permutation" if randomize else "deterministic sequential partition",
            "started_utc": stage_started_utc,
            "resources": resources,
            "writer_go": {
                "num_gc": go_num_gc,
                "gc_pause_ns": go_pause_ns,
                "cpu_seconds": writer_cpu_ns / 1e9,
                "max_rss_bytes_sum": sum(int(item.get("max_rss_bytes", 0)) for item in results),
            },
            "results_directory": str(stage_dir),
            "worker_command_template": writer_argv[0] if writer_argv else None,
        }
        self.stages.append(stage)
        self.account_objects(action, count)
        if action in {"write", "chunk_write", "random_write", "sync", "seed_data", "append"}:
            self.logical_written_bytes += bytes_done
            self.data_payload_bytes_written += bytes_done
        eprint(
            f"{key}: ops={measured} c={workers} wall={wall:.3f}s "
            f"p50={stage['p50_us']}us p95={stage['p95_us']}us p99={stage['p99_us']}us bytes={bytes_done}"
        )
        if errors:
            raise RuntimeError(f"{key}: writer failures: {errors[:8]}")
        if not success:
            raise RuntimeError(f"{key}: expected {expected}, got {measured}")
        return Stage(key, stage)

    def boundary_for(self, action):
        values = {
            "lookup": "authoritative strict Lookup RPC through Gateway; no metadata cache",
            "stat": "authoritative Lookup plus inode GetAttr RPC through Gateway",
            "open": "authoritative Lookup, OpenData and Close RPCs through Gateway",
            "list": "authoritative paginated ReadDirectory through Gateway; entries are counted, latency is per page",
            "create": "authoritative strict metadata Create RPC; RF3 data is not involved",
            "rename": "authoritative strict metadata RenameEntry RPC",
            "delete": "authoritative strict metadata Unlink; successful op verified by sampled absence lookup",
            "write": "CreateData + WriteAt + File.Sync(true) + Close; RF3 object receipts and Meta mapping commit complete before success",
            "chunk_write": "same as write with one full 1MiB chunk payload per object; not a direct Data-object API",
            "random_write": "Lookup + OpenData + full overwrite + File.Sync(true) + Close",
            "sync": "all create/write/Sync(false) setup completes before the measured window; only explicit File.Sync(true) operations are timed; stage wall still includes setup and close",
            "random_read": "authoritative Lookup + OpenData + full read + byte comparison + Close",
            "append": "AtomicAppender.Append returns Meta-assigned offset after RF3 + inode CAS; explicit File.Sync(true); sampled readback",
        }
        return values.get(action, "see action semantics")

    def seed_dataset(self, dataset, count, payload_bytes, salt, empty=False):
        key = f"seed-{dataset}"
        eprint(f"seed {dataset}: {count} files, {payload_bytes} bytes")
        action = "seed_meta" if empty else "seed_data"
        return self.run_workers(
            key, action, count, 32, prefix=dataset, payload_bytes=payload_bytes, salt=salt,
            sample_every=0 if empty else max(1, count // 64), requested=count, setup=True,
        )

    def delete_dataset(self, dataset, count, rename_from="f"):
        return self.run_workers(
            f"cleanup-{dataset}", "delete", count, 32, dataset=dataset, rename_from=rename_from, setup=True,
        )

    def delete_shared_file(self, barrier, path):
        result = self.run_child_direct(
            ["-server", self.gateway, "-credentials", str(self.credentials / "client.json"), "-route", "proxy",
             "-action", "delete_shared", "-worker", "0", "-workers", "1", "-path", path,
             "-barrier", str(barrier), "-result", str(self.work / "delete-shared.json"),
             "-timeout", f"{self.args_stage_timeout}s"],
            str(self.work / "delete-shared.json"),
        )
        if result.get("error") or result.get("checks", {}).get("deleted") != "true":
            raise RuntimeError(f"shared file cleanup failed: {result}")
        self.account_objects("delete", 1)

    def run_metadata_reads(self, scale, concurrency_values, dataset):
        for action in ("lookup", "stat", "open", "list"):
            for concurrency in concurrency_values:
                self.current_scale = scale
                self.run_workers(f"{action}-n{scale}-c{concurrency}", action, scale, concurrency,
                                 dataset=dataset)

    def run_mutation_scale(self, scale, concurrency_values):
        self.current_scale = scale
        rename_dataset = f"rename{scale}"
        self.seed_dataset(rename_dataset, scale, 0, 1, empty=True)
        generation = "f"
        for concurrency in concurrency_values:
            target = "r" if generation == "f" else "f"
            self.run_workers(f"rename-n{scale}-c{concurrency}", "rename", scale, concurrency,
                             dataset=rename_dataset, rename_from=generation, rename_to=target)
            generation = target
        self.delete_dataset(rename_dataset, scale, rename_from=generation)

        for concurrency in concurrency_values:
            prefix = f"mut{scale}c{concurrency}"
            self.run_workers(f"create-n{scale}-c{concurrency}", "create", scale, concurrency, prefix=prefix)
            self.run_workers(f"delete-n{scale}-c{concurrency}", "delete", scale, concurrency,
                             dataset=prefix, rename_from="f")


    def snapshot(self, label):
        if hasattr(self, "deadline") and time.monotonic() >= self.deadline:
            raise RuntimeError(f"{label}: max total wall-time budget exhausted before snapshot")
        eprint(f"snapshot {label}")
        started = time.monotonic()
        result = self.run_command(
            ["-gw", self.gateway, "server", "snapshot", "create", "-c", self.empty,
             "--cluster-config", self.credentials / "admin.json", "--server", self.gateway],
            timeout=max(1, min(max(120, self.args_stage_timeout), self.remaining_budget())),
        )
        elapsed = time.monotonic() - started
        data = json.loads(result.stdout)
        stage = {
            "key": label,
            "action": "snapshot_create",
            "scale": self.current_scale,
            "concurrency": 1,
            "operations": 1,
            "requested": 1,
            "successes": 1,
            "failures": 0,
            "errors": [],
            "bytes": int(data.get("bytes", 0)),
            "wall_seconds": round(elapsed, 6),
            "ops_per_second": round(1 / elapsed, 6),
            "confirmation_boundary": "admin-only authority.snapshot.create through Gateway; local active applied CPFSAUS1 checkpoint on the current Meta leader; no remote install or WAL compaction",
            "snapshot": data,
        }
        self.stages.append(stage)
        return data

    def correctness_ranges(self):
        eprint("correctness: two independent writers, same file, disjoint 1MiB ranges")
        self.current_scale = 32
        path = "bench-shared-ranges.bin"
        run = self.run_workers(
            "correctness-prepare", "prepare_shared", 0, 1, path=path, shared_bytes=32 << 20,
            payload_bytes=1 << 20, requested=0, setup=True,
        )
        self.account_objects("create", 1)
        started = time.monotonic()
        barrier = self.work / "correctness-range-barrier"
        barrier.mkdir()
        result_paths = []
        procs = []
        argv_record = []
        histogram = Counter()
        measurement_seconds_max = 0.0
        for worker in range(2):
            result_path = self.work / f"correctness-range-{worker}.json"
            result_paths.append(result_path)
            argv = [
                str(self.client), "-server", self.gateway, "-credentials", str(self.credentials / "client.json"),
                "-route", "proxy", "-action", "range_write", "-worker", str(worker), "-workers", "2",
                "-payload-bytes", str(1 << 20), "-salt", str(0x5A17), "-path", path,
                "-shared-bytes", str(32 << 20), "-barrier", str(barrier), "-result", str(result_path),
                "-timeout", f"{self.args_stage_timeout}s",
            ]
            argv_record.append(self.recorded(argv))
            process = OwnedProcess(f"correctness-range-{worker}", argv, self.work, self.env)
            self.owned.append(process)
            self.writer_process_count += 1
            procs.append(process)
        wait_until(
            "correctness writers connected",
            lambda: all((barrier / f"ready-{i}").exists() for i in range(2)),
            procs, 60,
        )
        (barrier / "start").write_text("")
        range_results = []
        for process, result_path in zip(procs, result_paths):
            process.process.wait(timeout=max(1, min(self.args_stage_timeout, self.remaining_budget())))
            process.log.close()
            if process.poll() != 0 or not result_path.exists():
                raise RuntimeError(f"correctness range writer failed: {process.name} rc={process.poll()}")
            item = json.loads(result_path.read_text())
            if item.get("error") or int(item.get("failures", 0)) != 0 or int(item.get("bytes", 0)) != 16 << 20:
                raise RuntimeError(f"correctness range writer mismatch: {item}")
            range_results.append(item)
            measurement_seconds_max = max(measurement_seconds_max, float(item.get("measurement_seconds", 0)))
            for bucket in item.get("latency_buckets") or []:
                histogram[str(int(bucket.get("upper_us", 0)))] += int(bucket.get("count", 0))
        writers_finished = time.monotonic()
        verify = self.work / "correctness-verify.json"
        verify_result = self.run_child_direct(
            ["-server", self.gateway, "-credentials", str(self.credentials / "client.json"), "-route", "proxy",
             "-action", "verify_shared", "-worker", "0", "-workers", "1", "-payload-bytes", str(1 << 20),
             "-salt", str(0x5A17), "-path", path, "-shared-bytes", str(32 << 20),
             "-barrier", str(barrier), "-result", str(verify), "-timeout", f"{self.args_stage_timeout}s"],
            str(verify),
        )
        if verify_result.get("error") or int(verify_result.get("verified", 0)) != 32:
            raise RuntimeError(f"shared range verification failed: {verify_result}")
        verified_at = time.monotonic()
        writer_wall = writers_finished - started
        verify_wall = verified_at - writers_finished
        total_bytes = 32 << 20
        stage = {
            "key": "correctness-disjoint-ranges",
            "action": "multi_writer_disjoint_ranges",
            "scale": 32,
            "concurrency": 2,
            "operations": 32,
            "requested": 32,
            "successes": 32,
            "failures": 0,
            "bytes": total_bytes,
            "MiB": 32.0,
            "wall_seconds": round(verified_at - started, 6),
            "writer_wall_seconds": round(writer_wall, 6),
            "measurement_seconds_max": round(measurement_seconds_max, 6),
            "verification_wall_seconds": round(verify_wall, 6),
            "ops_per_second": round(32 / measurement_seconds_max, 3) if measurement_seconds_max > 0 else None,
            "MiB_per_second": round(32 / measurement_seconds_max, 6) if measurement_seconds_max > 0 else None,
            "p50_us": percentile_from_buckets(histogram, 50),
            "p95_us": percentile_from_buckets(histogram, 95),
            "p99_us": percentile_from_buckets(histogram, 99),
            "percentile_method": "two-writer sparse histogram; reported value is bucket upper bound",
            "errors": [],
            "confirmation_boundary": "real separate SDK processes; 32 MiB shared inode, 1 MiB windows, per-process final File.Sync(true), full SHA-256 readback by a third process",
            "details": verify_result.get("checks", {}),
            "worker_results": [str(path) for path in result_paths],
            "checks": {"prepare_wall_seconds": run.result["wall_seconds"]},
            "worker_commands": argv_record,
            "range_writer_operations": sum(int(item.get("operations", 0)) for item in range_results),
            "query_pattern": "alternating 1MiB windows; each writer is a separate SDK process",
        }
        self.stages.append(stage)
        self.checks.append("two independent writers updated disjoint ranges of one inode and a third process verified the complete 32 MiB SHA-256 payload")
        self.delete_shared_file(barrier, path)
        return stage

    def run_child_direct(self, argv, result_path, barrier=None):
        process = OwnedProcess("direct-" + Path(result_path).stem, [str(self.client)] + argv, self.work, self.env)
        self.owned.append(process)
        try:
            process.process.wait(timeout=max(1, min(self.args_stage_timeout, self.remaining_budget())))
        except subprocess.TimeoutExpired:
            process.terminate()
            raise
        process.log.close()
        if process.poll() != 0 or not Path(result_path).exists():
            raise RuntimeError(f"direct client failed: {argv}: rc={process.poll()}")
        return json.loads(Path(result_path).read_text())

    def plan_full(self):
        return {
            "name": "full",
            "matrix": FULL_MATRIX,
            "metadata_reads": "lookup/stat/open/list at 1k/10k/100k for all concurrency, and at 1M for c=1 and c=32",
            "metadata_mutations": "create+delete at 1k/10k all concurrency, 100k c=32 and 1M c=32; rename at 1k/10k all concurrency and 100k c=32",
            "data": "write/read/write-overwrite/append at 1k/10k all concurrency and 100k c=32; payload 64KiB; append 4KiB",
            "chunk_and_sync": "full 1MiB write and explicit backend sync at representative concurrency; operation count capped at 128 per cell",
            "omitted_reason": "1M data mutations were not run because 1M x RF3 payloads and retained immutable history exceed the measured free space/time envelope; RAID/EC are separate layouts not configured on this RF3 cluster",
        }

    def plan_evidence(self):
        return {
            "name": "evidence",
            "matrix": EVIDENCE_MATRIX,
            "metadata_reads": "lookup/stat/open/list at 1k and 10k for c=1,2,4,8,16,32; 100k for c=1 and 32; 1M lookup/stat/list at c=32",
            "metadata_mutations": "create+delete and rename at 1k/10k for all six concurrency values and at 100k/c=32",
            "data": "random read/write, append and new write at 1k/10k for all six concurrency values; 100k random read at c=32; 64KiB payload and 4KiB append",
            "setup_create_1m": "the 1M empty-file namespace is created by 32 real independent SDK writer processes through strict Create RPC; it is recorded as setup-only because the same dataset is then read rather than mutated",
            "chunk_and_sync": "1MiB chunk writes at 1k/10k/100k populations and explicit backend Sync at 1k/10k; operations per cell capped at 128/256",
            "snapshot": "one real Authority CPFSAUS1 snapshot at a live 100k-file namespace, before the journal and namespace grow toward 1M; 1M snapshot create is not attempted because the documented Authority payload ceiling is 1 GiB",
            "omitted_reason": "The 1M read cells and setup seed are prioritized. Timed 1M create/delete/rename and 100k data mutation cells are omitted to bound retained RF3 history and wall time; every scale and concurrency still has real evidence elsewhere in the matrix.",
        }

    def plan_smoke(self):
        return {
            "name": "smoke",
            "matrix": SMOKE_MATRIX,
            "purpose": "real cluster lifecycle, SDK sessions, data checksums, API and resource plumbing; not a performance conclusion",
        }

    def run_plan(self):
        if self.args.profile == "smoke":
            return self.run_smoke()
        if self.args.profile == "evidence":
            return self.run_evidence()
        return self.run_full()

    def run_smoke(self):
        self.current_scale = 1000
        self.correctness_ranges()
        self.seed_dataset("smoke-meta", 1000, 0, 1, empty=True)
        for action in ("lookup", "stat", "open", "list"):
            for concurrency in (1, 2):
                self.current_scale = 1000
                self.run_workers(f"smoke-{action}-c{concurrency}", action, 1000, concurrency, dataset="smoke-meta")
        self.current_scale = 1000
        before_seed = self.usage_snapshots[-1]
        self.seed_dataset("smoke-data", 1000, 65536, 0x1111, empty=False)
        after_seed = self.usage("smoke-rf3-check")
        self.assert_rf3_growth(before_seed, after_seed, "RF3 smoke-data")
        for concurrency in (1, 2):
            self.run_workers(f"smoke-read-c{concurrency}", "random_read", 1000, concurrency,
                             dataset="smoke-data", payload_bytes=65536, salt=0x1111)
        self.run_workers("smoke-randomwrite-c2", "random_write", 1000, 2,
                         dataset="smoke-data", payload_bytes=65536, salt=0x4444,
                         sample_every=64, randomize=True, population=1000)
        self.run_workers("smoke-verify-randomwrite", "verify_dataset", 64, 2,
                         dataset="smoke-data", payload_bytes=65536, salt=0x4444, requested=64,
                         randomize=True, population=1000)
        for concurrency in (1, 2):
            self.run_workers(f"smoke-write-c{concurrency}", "write", 1000, concurrency,
                             prefix=f"smoke-new-{concurrency}", payload_bytes=65536, salt=0x2222 + concurrency,
                             sample_every=100)
        self.seed_dataset("smoke-append", 1000, 0, 1, empty=True)
        for concurrency in (1, 2):
            self.run_workers(f"smoke-append-c{concurrency}", "append", 1000, concurrency,
                             dataset="smoke-append", payload_bytes=4096, salt=0x3333 + concurrency,
                             sample_every=100)
        self.run_workers("smoke-create-c2", "create", 256, 2, prefix="smoke-mutable")
        self.run_workers("smoke-rename-c2", "rename", 256, 2, dataset="smoke-mutable",
                         rename_from="f", rename_to="r")
        self.run_workers("smoke-delete-c2", "delete", 256, 2, dataset="smoke-mutable", rename_from="r")
        self.run_workers("smoke-chunkwrite-c2", "chunk_write", 8, 2, prefix="smoke-chunk",
                         payload_bytes=1 << 20, salt=0x5555, sample_every=2)
        self.run_workers("smoke-sync-c2", "sync", 8, 2, prefix="smoke-sync", payload_bytes=65536,
                         salt=0x6666, sample_every=2)
        self.snapshot("smoke-snapshot")
        self.usage("smoke-final")

    def run_evidence(self):
        matrix = EVIDENCE_MATRIX
        all_c = matrix["all_concurrency"]
        self.correctness_ranges()

        # Start with immutable namespace-read datasets. Each is removed before
        # the next large allocation so the runner never holds more than the
        # strict 1,000,000-file cap at once.
        for scale in matrix["metadata_scales_all_concurrency"]:
            dataset = f"meta{scale}"
            self.current_scale = scale
            self.seed_dataset(dataset, scale, 0, 1, empty=True)
            self.run_metadata_reads(scale, all_c, dataset)
            self.delete_dataset(dataset, scale)
        scale = 100_000
        dataset = f"meta{scale}"
        self.current_scale = scale
        self.seed_dataset(dataset, scale, 0, 1, empty=True)
        # Take the snapshot while the namespace is bounded and the retained
        # journal is still small. Authority limits one CPFSAUS1 payload to
        # 1 GiB; attempting this after the 1M-file seed would turn a bounded
        # benchmark into an unsupported over-limit snapshot test.
        self.snapshot(f"snapshot-before-1m-n{scale}")
        self.run_metadata_reads(scale, matrix["metadata_100k_concurrency"], dataset)
        self.delete_dataset(dataset, scale)

        for scale in matrix["mutation_scales_all_concurrency"]:
            self.run_mutation_scale(scale, all_c)
        self.run_mutation_scale(matrix["mutation_large_scale"], matrix["mutation_large_concurrency"])

        rf3_checked = False
        for scale in matrix["data_scales_all_concurrency"]:
            self.current_scale = scale
            read_dataset = f"readdata{scale}"
            append_dataset = f"appenddata{scale}"
            before_seed = self.usage_snapshots[-1]
            self.seed_dataset(read_dataset, scale, 65536, 0x1111, empty=False)
            if not rf3_checked:
                after_seed = self.usage(f"rf3-check-{scale}")
                self.assert_rf3_growth(before_seed, after_seed, f"RF3 seed-{scale}")
                rf3_checked = True
            self.seed_dataset(append_dataset, scale, 0, 1, empty=True)
            for concurrency in all_c:
                self.run_workers(f"randomread-n{scale}-c{concurrency}", "random_read", scale, concurrency,
                                 dataset=read_dataset, payload_bytes=65536, salt=0x1111,
                                 randomize=True, population=scale)
            write_prefixes = []
            for concurrency in all_c:
                salt = 0x2000 + concurrency + scale
                self.run_workers(f"randomwrite-n{scale}-c{concurrency}", "random_write", scale, concurrency,
                                 dataset=read_dataset, payload_bytes=65536, salt=salt,
                                 sample_every=max(1, scale // 64), randomize=True, population=scale)
                self.run_workers(f"verify-randomwrite-n{scale}-c{concurrency}", "verify_dataset",
                                 min(scale, 64), 1, dataset=read_dataset, payload_bytes=65536, salt=salt,
                                 requested=min(scale, 64), randomize=True, population=scale)
            for concurrency in all_c:
                salt = 0x3000 + concurrency + scale
                self.run_workers(f"append-n{scale}-c{concurrency}", "append", scale, concurrency,
                                 dataset=append_dataset, payload_bytes=4096, salt=salt,
                                 sample_every=max(1, scale // 64))
            for concurrency in all_c:
                prefix = f"writedata{scale}c{concurrency}"
                write_prefixes.append(prefix)
                salt = 0x4000 + concurrency + scale
                self.run_workers(f"write-n{scale}-c{concurrency}", "write", scale, concurrency,
                                 prefix=prefix, payload_bytes=65536, salt=salt,
                                 sample_every=max(1, scale // 64))
                self.run_workers(f"verify-write-n{scale}-c{concurrency}", "verify_dataset",
                                 min(scale, 64), 1, dataset=prefix, payload_bytes=65536, salt=salt,
                                 requested=min(scale, 64), randomize=True, population=scale)
            for prefix in write_prefixes:
                self.delete_dataset(prefix, scale)
            self.delete_dataset(read_dataset, scale)
            self.delete_dataset(append_dataset, scale)

        large_read_scale = matrix["data_large_read_scale"]
        self.current_scale = large_read_scale
        large_read = f"readdata{large_read_scale}"
        self.seed_dataset(large_read, large_read_scale, 65536, 0x1111, empty=False)
        self.usage("data-peak-100000")
        self.run_workers(f"randomread-n{large_read_scale}-c32", "random_read", large_read_scale, 32,
                         dataset=large_read, payload_bytes=65536, salt=0x1111,
                         randomize=True, population=large_read_scale)
        self.delete_dataset(large_read, large_read_scale)

        for scale, concurrency_values in matrix["chunk_cells"].items():
            cap = min(scale, matrix["chunk_operation_cap"])
            for concurrency in concurrency_values:
                self.current_scale = scale
                prefix = f"chunk{scale}c{concurrency}"
                self.run_workers(f"chunkwrite-n{scale}-c{concurrency}", "chunk_write", cap, concurrency,
                                 prefix=prefix, payload_bytes=matrix["chunk_scale"],
                                 salt=0x5000 + concurrency + scale, sample_every=32)
                self.delete_dataset(prefix, cap)
        for scale, concurrency_values in matrix["sync_cells"].items():
            cap = min(scale, matrix["sync_operation_cap"])
            for concurrency in concurrency_values:
                self.current_scale = scale
                prefix = f"sync{scale}c{concurrency}"
                self.run_workers(f"sync-n{scale}-c{concurrency}", "sync", cap, concurrency,
                                 prefix=prefix, payload_bytes=65536,
                                 salt=0x6000 + concurrency + scale, sample_every=64)
                self.delete_dataset(prefix, cap)

        # The final namespace is exactly the 1M-file dataset. It is created by
        # 32 independent strict-Create clients; reads then prove lookup/stat/list
        # keep working at the cap and at maximum benchmark concurrency.
        if self.namespace_files_live != 0:
            raise RuntimeError(f"1M seed requires an empty namespace, live={self.namespace_files_live}")
        scale = 1_000_000
        dataset = "meta1000000"
        self.current_scale = scale
        self.seed_dataset(dataset, scale, 0, 1, empty=True)
        for action, concurrency_values in matrix["metadata_1m_actions"].items():
            for concurrency in concurrency_values:
                self.run_workers(f"{action}-n{scale}-c{concurrency}", action, scale, concurrency,
                                 dataset=dataset)
        self.usage("final")

    def run_full(self):
        matrix = FULL_MATRIX
        all_c = matrix["all_concurrency"]
        self.correctness_ranges()

        # Metadata read datasets stay immutable while the matrix is measured.
        for scale in matrix["metadata_scales"]:
            self.current_scale = scale
            dataset = f"meta{scale}"
            self.seed_dataset(dataset, scale, 0, 1, empty=True)
            if scale == 100_000:
                self.snapshot("snapshot-before-1m-n100000")
            concurrency_values = matrix["metadata_1m_concurrency"] if scale == 1_000_000 else all_c
            for action in ("lookup", "stat", "open", "list"):
                for concurrency in concurrency_values:
                    self.run_workers(f"{action}-n{scale}-c{concurrency}", action, scale, concurrency,
                                     dataset=dataset)
            self.delete_dataset(dataset, scale)

        # Rename mutates only dedicated datasets and keeps one generation marker.
        for scale in matrix["metadata_scales"][:3]:
            self.current_scale = scale
            dataset = f"rename{scale}"
            self.seed_dataset(dataset, scale, 0, 1, empty=True)
            generation = "f"
            concurrency_values = [32] if scale == matrix["large_mutation_scale"] else all_c
            for concurrency in concurrency_values:
                target = "r" if generation == "f" else "f"
                self.run_workers(f"rename-n{scale}-c{concurrency}", "rename", scale, concurrency,
                                 dataset=dataset, rename_from=generation, rename_to=target)
                generation = target
            self.delete_dataset(dataset, scale, rename_from=generation)

        # Create and delete share each dataset; deletion is an independently
        # measured stage and also prevents namespace cardinality from growing.
        for scale in matrix["metadata_scales"]:
            values = all_c
            if scale == matrix["large_mutation_scale"]:
                values = matrix["large_mutation_concurrency"]
            elif scale == 1_000_000:
                values = matrix["one_million_mutation"]
            for concurrency in values:
                self.current_scale = scale
                prefix = f"mut{scale}c{concurrency}"
                self.run_workers(f"create-n{scale}-c{concurrency}", "create", scale, concurrency, prefix=prefix)
                self.run_workers(f"delete-n{scale}-c{concurrency}", "delete", scale, concurrency,
                                 dataset=prefix, rename_from="f")
                self.usage(f"after-create-delete-{scale}-c{concurrency}")

        # Data datasets and data-side workloads.
        data_scales = list(matrix["data_scales"])
        if matrix["large_data_scale"]:
            data_scales.append(matrix["large_data_scale"])
        rf3_checked = False
        for scale in data_scales:
            self.current_scale = scale
            read_dataset = f"readdata{scale}"
            append_dataset = f"appenddata{scale}"
            before_seed = self.usage_snapshots[-1]
            self.seed_dataset(read_dataset, scale, 65536, 0x1111, empty=False)
            if not rf3_checked:
                after_seed = self.usage(f"rf3-check-{scale}")
                self.assert_rf3_growth(before_seed, after_seed, f"RF3 seed-{scale}")
                rf3_checked = True
            self.seed_dataset(append_dataset, scale, 0, 1, empty=True)
            values = [32] if scale == matrix["large_data_scale"] else all_c
            for concurrency in values:
                self.run_workers(f"randomread-n{scale}-c{concurrency}", "random_read", scale, concurrency,
                                 dataset=read_dataset, payload_bytes=65536, salt=0x1111,
                                 randomize=True, population=scale)
            write_prefixes = []
            for concurrency in values:
                salt = 0x2000 + concurrency + scale
                self.run_workers(f"randomwrite-n{scale}-c{concurrency}", "random_write", scale, concurrency,
                                 dataset=read_dataset, payload_bytes=65536, salt=salt,
                                 sample_every=max(1, scale // 64), randomize=True, population=scale)
                self.run_workers(f"verify-randomwrite-n{scale}-c{concurrency}", "verify_dataset",
                                 min(scale, 64), 1, dataset=read_dataset,
                                 payload_bytes=65536, salt=salt, requested=min(scale, 64),
                                 randomize=True, population=scale)
            for concurrency in values:
                salt = 0x3000 + concurrency + scale
                self.run_workers(f"append-n{scale}-c{concurrency}", "append", scale, concurrency,
                                 dataset=append_dataset, payload_bytes=4096, salt=salt,
                                 sample_every=max(1, scale // 64))
            for concurrency in values:
                prefix = f"writedata{scale}c{concurrency}"
                write_prefixes.append(prefix)
                salt = 0x4000 + concurrency + scale
                self.run_workers(f"write-n{scale}-c{concurrency}", "write", scale, concurrency,
                                 prefix=prefix, payload_bytes=65536, salt=salt,
                                 sample_every=max(1, scale // 64))
                self.run_workers(f"verify-write-n{scale}-c{concurrency}", "verify_dataset",
                                 min(scale, 64), 1, dataset=prefix,
                                 payload_bytes=65536, salt=salt, requested=min(scale, 64),
                                 randomize=True, population=scale)
            for prefix in write_prefixes:
                self.delete_dataset(prefix, scale)
            self.delete_dataset(read_dataset, scale)
            self.delete_dataset(append_dataset, scale)

        # Full chunk writes and explicit backend-sync-only operations are capped
        # to 128 files per cell to keep retained immutable history bounded.
        for scale in (1000, 10_000, 100_000):
            if scale == 100_000:
                values = [32]
            elif scale == 10_000:
                values = [1, 32]
            else:
                values = all_c
            cap = min(scale, 128)
            for concurrency in values:
                self.current_scale = scale
                chunk_prefix = f"chunk{scale}c{concurrency}"
                self.run_workers(f"chunkwrite-n{scale}-c{concurrency}", "chunk_write", cap, concurrency,
                                 prefix=chunk_prefix, payload_bytes=matrix["chunk_scale"],
                                 salt=0x5000 + concurrency + scale, sample_every=64)
                sync_prefix = f"sync{scale}c{concurrency}"
                self.run_workers(f"sync-n{scale}-c{concurrency}", "sync", cap, concurrency,
                                 prefix=sync_prefix, payload_bytes=65536,
                                 salt=0x6000 + concurrency + scale, sample_every=128)
                self.delete_dataset(chunk_prefix, cap)
                self.delete_dataset(sync_prefix, cap)

        self.usage("final")

    def report(self, success, error=None):
        final_usage = self.usage_snapshots[-1] if self.usage_snapshots else None
        peak_usage = max(
            (item for item in self.usage_snapshots if int(item.get("apparent_bytes", 0)) >= 0),
            key=lambda item: int(item.get("apparent_bytes", 0)), default=None,
        )
        logical = self.logical_written_bytes
        if final_usage:
            final_usage["logical_write_bytes_recorded"] = logical
            final_usage["data_payload_bytes_written"] = self.data_payload_bytes_written
            final_usage["namespace_files_live"] = self.namespace_files_live
            final_usage["namespace_files_high_water"] = self.namespace_files_high_water
            try:
                final_usage["work_directory_usage"] = directory_usage(self.work)
                disk = shutil.disk_usage(self.work_root)
                final_usage["work_filesystem"] = {
                    "total_bytes": disk.total, "used_bytes": disk.used, "free_bytes": disk.free,
                }
            except OSError as exc:
                final_usage["usage_error"] = repr(exc)
        if peak_usage:
            self.storage_usage = {
                "checkpoint_label": peak_usage["label"],
                "objects": peak_usage["objects"],
                "apparent_bytes": peak_usage["apparent_bytes"],
                "allocated_bytes": peak_usage["allocated_bytes"],
                "logical_write_bytes_recorded": logical,
                "backend_to_logical_ratio": round(peak_usage["apparent_bytes"] / logical, 6) if logical else None,
                "allocated_to_logical_ratio": round(peak_usage["allocated_bytes"] / logical, 6) if logical else None,
                "codec": "raw",
                "payload_compression_ratio": 1.0 if logical else None,
                "deduplication": "not separately claimed; deterministic payloads vary by file index and salt",
                "ratio_scope": (
                    "peak observed backend RF3 object files divided by all logical API write bytes recorded "
                    "through the final stage; includes replication and object/inventory overhead; not a codec ratio"
                ),
            }
        else:
            self.storage_usage = None
        coverage = defaultdict(lambda: defaultdict(list))
        for stage in self.stages:
            if stage.get("setup_only"):
                continue
            coverage[stage["action"]][int(stage["scale"])].append(int(stage["concurrency"]))
        actual_matrix = {
            action: [
                {"scale": scale, "concurrency": sorted(set(values))}
                for scale, values in sorted(by_scale.items())
            ]
            for action, by_scale in sorted(coverage.items())
        }
        grouped = defaultdict(list)
        for stage in self.stages:
            if stage.get("setup_only") or not stage.get("ops_per_second"):
                continue
            grouped[(stage["action"], int(stage["scale"]))].append(stage)
        scaling = []
        for (action, scale), rows in sorted(grouped.items()):
            baseline = next((row for row in rows if int(row["concurrency"]) == 1), None)
            if not baseline:
                continue
            points = []
            for row in sorted(rows, key=lambda item: int(item["concurrency"])):
                points.append({
                    "concurrency": int(row["concurrency"]),
                    "ops_per_second": row.get("ops_per_second"),
                    "MiB_per_second": row.get("MiB_per_second"),
                    "p99_us": row.get("p99_us"),
                    "speedup_vs_c1": round(
                        float(row["ops_per_second"]) / float(baseline["ops_per_second"]), 6
                    ) if baseline.get("ops_per_second") else None,
                })
            scaling.append({"action": action, "scale": scale, "points": points})
        matrix_reasons = {
            "chunk_sync": "operation count capped at 128 chunk writes and 256 sync operations per cell; scale identifies namespace population",
            "raid_ec": "SKIP: this run uses three independent Local RF3 Data backends, not RAID/EC layouts",
        }
        if self.args.profile == "evidence":
            matrix_reasons.update({
                "1m_metadata_reads": "lookup/stat/list at c=32 after a 32-process 1M Create setup; open and other concurrency values at 1M were not run",
                "1m_mutations": "timed create/delete/rename stop at 100k; the 1M setup itself is measured as setup-only Create evidence",
                "1m_data": "not run: 1M unique RF3 payloads plus retained immutable history exceed the measured device/time envelope",
                "100k_data": "random read at c=32 only; mutable 100k data workloads were omitted to bound retained RF3 history",
            })
        else:
            matrix_reasons.update({
                "1m_metadata_reads": "only concurrency 1 and 32 for lookup/stat/open/list; other concurrency cells use 1k/10k/100k",
                "1m_data": "not run: 1M unique RF3 payloads plus retained immutable history exceed the measured device/time envelope",
            })
        result = {
            "version": 1,
            "success": success,
            "error": error,
            "started_utc": getattr(self, "started_utc", None),
            "finished_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "profile": self.args.profile,
            "plan": self.plan,
            "object_limit": {
                "maximum": MAX_OBJECTS,
                "resolution": "per-benchmark live file objects and per-stage operations; the 1M namespace is the final dataset",
                "live_files": self.namespace_files_live,
                "high_water_files": self.namespace_files_high_water,
            },
            "matrix_reasons": matrix_reasons,
            "skips": self.skips,
            "unsupported": self.skips,
            "not_run": self.not_run(),
            "checks": self.checks,
            "environment": getattr(self, "environment", None),
            "configuration": self.configuration,
            "resource_budget": getattr(self, "resource_budget", None),
            "discovery": self.discovery,
            "raft_readiness": self.raft_readiness,
            "roles": self.roles,
            "ports": {
                "gateway": int(self.gateway.rsplit(":", 1)[1]) if hasattr(self, "gateway") else None,
                "auth": getattr(self, "auth_port", None),
                "meta": getattr(self, "meta_ports", []),
                "data": getattr(self, "data_ports", []),
            },
            "work_directory": str(self.work),
            "commands": {
                "runner": getattr(self, "runner_command", None),
                "process_startup": self.startup_commands,
                "one_shot": self.one_shot_commands,
                "writer_command_template": next(
                    (stage.get("worker_command_template") for stage in self.stages
                     if stage.get("worker_command_template")), None
                ),
            },
            "actual_matrix": actual_matrix,
            "scaling_vs_c1": scaling,
            "writer_processes_started": self.writer_process_count,
            "stages": self.stages,
            "usage_checkpoints": self.usage_snapshots,
            "storage_usage": self.storage_usage,
            "server_processes": [
                {
                    "name": process.name,
                    "pid": process.pid,
                    "pgid": process.pgid,
                    "starttime": process.starttime,
                    "log": str(process.log_path),
                }
                for process in self.startup_processes
            ],
            "cleanup": self.cleanup,
        }
        return result

    def not_run(self):
        if self.args.profile == "smoke":
            return [{
                "actions": ["full matrix"],
                "scales": [],
                "reason": "smoke validates lifecycle, SDK processes and checksum plumbing; it is not a performance matrix",
            }]
        if self.args.profile == "full":
            return [
                {
                    "actions": ["random_write", "write", "append"],
                    "scales": [1_000_000],
                    "reason": "1M mutable RF3 data was omitted; full profile performs the 1M metadata race instead",
                },
                {
                    "actions": ["rename"],
                    "scales": [1_000_000],
                    "reason": "full profiles rename through 100k only; create/delete cover the 1M mutation cell",
                },
                {
                    "actions": ["chunk_write"],
                    "scales": [1_000, 10_000, 100_000],
                    "reason": "each measured cell is capped at 128 operations; scale is namespace population",
                },
            ]
        return [
            {
                "actions": ["create", "delete", "rename"],
                "scales": [1_000_000],
                "reason": "the 1M file namespace is created by 32 independent SDK processes as setup and then read; a second timed 1M mutation matrix would exceed the retained-history and wall-time bound",
            },
            {
                "actions": ["random_write", "write", "append"],
                "scales": [100_000, 1_000_000],
                "reason": "100k read is measured at c=32; larger mutable data matrices were omitted to keep RF3 immutable history and runtime bounded",
            },
            {
                "actions": ["open"],
                "scales": [1_000_000],
                "reason": "1M lookup/stat/list are the representative cap-scale metadata reads; open at 1M was not measured",
            },
            {
                "actions": ["chunk_write"],
                "scales": [1_000, 10_000, 100_000],
                "reason": "each measured cell is capped at 128 operations; scale is namespace population, not 100% chunk coverage",
            },
            {
                "actions": ["snapshot_create"],
                "scales": [1_000_000],
                "reason": "a successful snapshot is measured at 100k files; the Authority CPFSAUS1 payload limit is 1 GiB and no 1M snapshot was attempted beyond that documented bound",
            },
        ]

    def compact_report(self, report):
        environment = dict(report.get("environment") or {})
        environment.pop("binary_module", None)
        stages = []
        for stage in report.get("stages") or []:
            item = dict(stage)
            item.pop("results_directory", None)
            item.pop("worker_results", None)
            item.pop("worker_commands", None)
            item.pop("worker_command_template", None)
            stages.append(item)
        return {
            "version": report["version"],
            "success": report["success"],
            "error": report["error"],
            "started_utc": report["started_utc"],
            "finished_utc": report["finished_utc"],
            "profile": report["profile"],
            "plan": report["plan"],
            "object_limit": report["object_limit"],
            "matrix_reasons": report["matrix_reasons"],
            "not_run": report["not_run"],
            "unsupported": report["unsupported"],
            "checks": report["checks"],
            "environment": environment,
            "configuration": report["configuration"],
            "resource_budget": report.get("resource_budget"),
            "discovery": report["discovery"],
            "raft_readiness": report["raft_readiness"],
            "roles": report["roles"],
            "ports": report["ports"],
            "work_directory": report["work_directory"],
            "commands": report["commands"],
            "actual_matrix": report["actual_matrix"],
            "scaling_vs_c1": report["scaling_vs_c1"],
            "writer_processes_started": report["writer_processes_started"],
            "stages": stages,
            "usage_checkpoints": report["usage_checkpoints"],
            "storage_usage": report.get("storage_usage"),
            "server_processes": report["server_processes"],
            "cleanup": report["cleanup"],
            "cleanup_errors": report.get("cleanup_errors"),
        }

    def close(self):
        errors = []
        for process in reversed(self.owned):
            try:
                process.terminate()
            except Exception as exc:  # cleanup continues, original error retained
                errors.append(f"{process.name}: {exc}")
        alive = []
        for process in self.owned:
            try:
                members = process.owned_group_members()
                if members:
                    alive.append({
                        "name": process.name, "pid": process.pid, "starttime": process.starttime,
                        "pgid": process.pgid, "group_members": members,
                    })
            except Exception as exc:
                errors.append(f"{process.name}: ownership check after cleanup: {exc}")
        self.cleanup = {
            "owned_processes": len(self.owned),
            "startup_processes": len(self.startup_processes),
            "writer_processes": self.writer_process_count,
            "still_running_owned": alive,
        }
        if alive:
            errors.append(f"owned processes still alive after cleanup: {alive}")
        return errors

    def execute(self):
        self.started_utc = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        report_path = Path(self.args.report) if self.args.report else self.work / "report.json"
        summary_path = Path(self.args.summary_report) if self.args.summary_report else report_path.with_name(
            report_path.stem + "-summary" + report_path.suffix
        )
        self.runner_command = self.recorded([sys.executable, str(Path(__file__).resolve()), *sys.argv[1:]])
        self.deadline = time.monotonic() + self.args.max_total_hours * 3600
        report = None
        try:
            self.assert_clean_source()
            self.initialise_files()
            self.build()
            self.environment = self.environment_report()
            self.resource_budget = self.resource_estimate()
            if not self.resource_budget["accepted"]:
                raise RuntimeError(
                    f"insufficient free space: {self.resource_budget['free_bytes_before']} < "
                    f"{self.resource_budget['required_free_bytes']}"
                )
            if self.args.profile == "smoke":
                self.plan = self.plan_smoke()
            elif self.args.profile == "evidence":
                self.plan = self.plan_evidence()
            else:
                self.plan = self.plan_full()
            self.skips.extend([
                {"action": "CAS", "reason": "no public files SDK or control-plane compare-and-swap primitive; internal Meta CAS is not an application API"},
                {"action": "RAID/EC", "reason": "the reproducible RF3 topology uses three independent Local backend directories; safe RAID/EC integration is a separate layout"},
                {"action": "SIGKILL/power loss", "reason": "this benchmark measures normal process and durability boundaries; crash/power-loss recovery is covered by separate regressions and is not claimed here"},
                {"action": "cross-physical-host scaling", "reason": "all processes share one host and loopback TCP"},
            ])
            self.start_cluster()
            eprint(f"cluster ready: work={self.work} gateway={self.gateway} leader=meta-{self.leader_index+1}")
            self.run_plan()
            report = self.report(True)
        except Exception as exc:
            eprint(f"benchmark failed: {exc}")
            report = self.report(False, repr(exc))
        finally:
            cleanup_errors = self.close()
            if cleanup_errors:
                report["cleanup_errors"] = cleanup_errors
                if report.get("success"):
                    report["success"] = False
            report["cleanup"] = self.cleanup
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
            summary_path.parent.mkdir(parents=True, exist_ok=True)
            summary_path.write_text(json.dumps(self.compact_report(report), indent=2, sort_keys=True) + "\n")
            eprint(f"report: {report_path}")
            eprint(f"summary: {summary_path}")
            eprint(f"raw work directory retained: {self.work}")
        return 0 if report.get("success") else 1


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="Owned real-cluster CompactFS multi-writer benchmark. Writer concurrency means independent SDK processes.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--source-root", default=str(ROOT), help="clean source tree used to check/build binaries")
    parser.add_argument("--binary", default=str(ROOT / "bin" / "compactfs"), help="existing product binary or output path with --build-binary")
    parser.add_argument("--build-binary", action="store_true", help="build the product binary from the clean source root")
    parser.add_argument("--allow-dirty-source", action="store_true", help="allow a dirty source tree (not used for reported evidence)")
    parser.add_argument("--work-root", default="/data1", help="parent for a newly created isolated directory")
    parser.add_argument("--report", help="report JSON; default is inside the isolated work directory")
    parser.add_argument("--summary-report", help="compact JSON; default is <report>-summary.json")
    parser.add_argument("--profile", choices=("smoke", "evidence", "full"), default="full")
    parser.add_argument("--stage-timeout", type=int, default=6 * 60 * 60, help="seconds per writer stage / snapshot command")
    parser.add_argument("--max-total-hours", type=float, default=12.0,
                        help="stop before a new stage after this wall-time budget")
    parser.add_argument("--min-free-gib", type=float, default=100.0,
                        help="refuse to start below this free space on --work-root")
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    if not Path(args.work_root).is_dir():
        raise SystemExit(f"work root does not exist: {args.work_root}")
    free = shutil.disk_usage(args.work_root).free
    if free < args.min_free_gib * (1 << 30):
        raise SystemExit(
            f"work root has {free / (1 << 30):.1f} GiB free; require {args.min_free_gib:.1f} GiB"
        )
    benchmark = Benchmark(args)
    return benchmark.execute()


if __name__ == "__main__":
    raise SystemExit(main())
