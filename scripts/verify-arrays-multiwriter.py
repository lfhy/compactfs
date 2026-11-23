#!/usr/bin/env python3
"""Real-process RAID/EC multi-writer evidence runner.

Every data operation is a separate subprocess using the public product packages
against real Local backends on this XFS filesystem.  There is no mocked backend.
The runner refuses to run while the named cap1m performance root is active.
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
import time
import tomllib
import traceback
from datetime import datetime, timezone
from pathlib import Path

LEVELS = ("raid0", "raid1", "raid5", "raid6", "raid10", "raid50", "raid60", "ec")
COMPRESSIBLE_LEVELS = {"raid5", "ec"}
STRIPE_BYTES = 256 << 10
CAP_ROOT = Path("/srv/compactfs-xfs/disk4/cpfs-mw-cap1m-bd163ca-KjgFWOzzWA")
DISK_ROOT = Path("/srv/compactfs-xfs/disk4")


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def digest_bytes(data):
    return hashlib.sha256(data).hexdigest()


def digest_file(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as src:
        for block in iter(lambda: src.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def write_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
    os.replace(tmp, path)


def read_json(path):
    return json.loads(Path(path).read_text())


def safe_name(value):
    return "".join(c if c.isalnum() or c in "-_." else "_" for c in value)[:180]


def make_payload(path, size, salt, compressible=False):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    seed = hashlib.sha256(f"compactfs-raid-ec-mw:{salt}:{size}:{compressible}".encode()).digest()
    remaining = size
    offset = 0
    compressible_block = (seed * ((1 << 16) // len(seed) + 1))[:1 << 16]
    with path.open("wb") as out:
        while remaining:
            count = min(1 << 16, remaining)
            if compressible:
                block = compressible_block
            else:
                # SHAKE supplies deterministic, incompressible bytes without an
                # external random source; offset keeps every object distinct.
                block = hashlib.shake_256(seed + offset.to_bytes(8, "big")).digest(1 << 16)
            out.write(block[:count])
            remaining -= count
            offset += count
    return {"path": str(path), "bytes": size, "sha256": digest_file(path)}


def level_parity(spec):
    level = spec["level"]
    if level in ("raid5", "raid50"):
        return 1
    if level in ("raid6", "raid60"):
        return 2
    if level == "ec":
        return int(spec["parity_shards"])
    return 0


def stripe_geometry(spec, size, width):
    parity = level_parity(spec)
    if parity <= 0:
        return {"data_shards": width, "parity_shards": 0, "stripe_bytes": 0,
                "part_size": size, "partial_final_stripe": False}
    data = width - parity
    if data < 1 or size < 1:
        raise RuntimeError(f"invalid redundant geometry: level={spec['level']} width={width} size={size}")
    stripe = min(STRIPE_BYTES, (size + data - 1) // data)
    stripe_width = stripe * data
    part_size = ((size - 1) // stripe_width + 1) * stripe
    return {"data_shards": data, "parity_shards": parity, "stripe_bytes": stripe,
            "part_size": part_size, "partial_final_stripe": size % stripe_width != 0}


def shared_geometry(jobs, spec):
    """Group concurrent jobs that target the same member set with equal geometry."""
    families = {}
    for job in jobs:
        plan = job["plan"]
        width = int(plan["width"])
        geometry = stripe_geometry(spec, int(job["payload"]["bytes"]), width)
        signature = (
            tuple(sorted(int(index) for index in plan["indices"])), width,
            int(job["payload"]["bytes"]), geometry["part_size"],
            geometry["stripe_bytes"], geometry["partial_final_stripe"],
        )
        families.setdefault(signature, []).append(plan["key"])
    shared = [
        {"member_set": list(signature[0]), "width": signature[1],
         "payload_bytes": signature[2], "part_size": signature[3],
         "stripe_bytes": signature[4], "partial_final_stripe": signature[5],
         "writers": keys}
        for signature, keys in sorted(families.items(), key=lambda item: (-len(item[1]), item[0][0]))
        if len(keys) >= 2
    ]
    if not shared:
        raise RuntimeError(f"{spec['level']}: no two concurrent jobs share a member set and geometry")
    return shared


class Evidence:
    def __init__(self, root, binary, helper, source, helper_source=None):
        self.root = Path(root)
        self.binary = Path(binary)
        self.helper = Path(helper)
        self.source = Path(source)
        self.helper_source = (Path(helper_source) if helper_source is not None else
                              self.helper.parent / "harness" / "main.go")
        self.logs = self.root / "logs"
        self.logs.mkdir(parents=True, exist_ok=True)
        self.events_path = self.root / "events.jsonl"
        self.events = self.events_path.open("a", buffering=1)
        self.started = utc_now()
        self.pids = []
        self.launched = {}
        self.mounts = []
        self.seq = 0
        self._event({"type": "run-start", "at": self.started})

    def _event(self, value):
        value = dict(value)
        value.setdefault("at", utc_now())
        self.events.write(json.dumps(value, sort_keys=True) + "\n")
        self.events.flush()
        os.fsync(self.events.fileno())

    def _next_label(self, label):
        self.seq += 1
        return f"{self.seq:04d}-{safe_name(label)}"

    def command(self, argv, label, timeout=300, expect=0):
        label = self._next_label(label)
        stdout_path = self.logs / f"{label}.stdout"
        stderr_path = self.logs / f"{label}.stderr"
        argv = [str(x) for x in argv]
        started_at = utc_now()
        started = time.monotonic()
        with stdout_path.open("wb") as out, stderr_path.open("wb") as err:
            proc = subprocess.Popen(argv, stdout=out, stderr=err, cwd=self.root)
            self.pids.append(proc.pid)
            self._event({"type": "spawn", "label": label, "pid": proc.pid, "argv": argv,
                         "started_at": started_at, "stdout": str(stdout_path), "stderr": str(stderr_path)})
            try:
                code = proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                proc.kill()
                code = proc.wait(timeout=30)
                self._event({"type": "timeout-kill", "label": label, "pid": proc.pid})
                raise
        elapsed = round(time.monotonic() - started, 6)
        stdout = stdout_path.read_text(errors="replace")
        stderr = stderr_path.read_text(errors="replace")
        parsed = None
        for line in reversed(stdout.splitlines()):
            if line.strip():
                try:
                    parsed = json.loads(line)
                except json.JSONDecodeError:
                    pass
                break
        self._event({"type": "exit", "label": label, "pid": proc.pid, "returncode": code,
                     "elapsed_seconds": elapsed, "stdout": str(stdout_path), "stderr": str(stderr_path)})
        if expect is not None and code != expect:
            raise RuntimeError(f"{label}: exit={code} expected={expect}\nstdout:\n{stdout}\nstderr:\n{stderr}")
        return {"label": label, "pid": proc.pid, "returncode": code, "elapsed": elapsed,
                "stdout": stdout, "stderr": stderr, "json": parsed,
                "stdout_path": str(stdout_path), "stderr_path": str(stderr_path)}

    def launch(self, argv, label):
        label = self._next_label(label)
        stdout_path = self.logs / f"{label}.stdout"
        stderr_path = self.logs / f"{label}.stderr"
        out = stdout_path.open("wb")
        err = stderr_path.open("wb")
        argv = [str(x) for x in argv]
        started_at = utc_now()
        started = time.monotonic()
        proc = subprocess.Popen(argv, stdout=out, stderr=err, cwd=self.root)
        self.pids.append(proc.pid)
        self.launched[proc.pid] = {
            "label": label, "proc": proc, "out": out, "err": err,
            "stdout_path": stdout_path, "stderr_path": stderr_path,
        }
        self._event({"type": "spawn-background", "label": label, "pid": proc.pid, "argv": argv,
                     "started_at": started_at, "stdout": str(stdout_path), "stderr": str(stderr_path)})
        return {"label": label, "proc": proc, "argv": argv, "out": out, "err": err,
                "started_at": started_at, "started": started,
                "stdout_path": stdout_path, "stderr_path": stderr_path}

    def finish(self, pending, timeout=300, expect=0, terminate=False):
        proc = pending["proc"]
        if terminate and proc.poll() is None:
            proc.send_signal(signal.SIGKILL)
        try:
            try:
                code = proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                proc.send_signal(signal.SIGKILL)
                try:
                    proc.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    pass
                self._event({"type": "timeout-kill-background", "label": pending["label"],
                             "pid": proc.pid})
                raise
        finally:
            self.launched.pop(proc.pid, None)
            pending["out"].close()
            pending["err"].close()
        elapsed = round(time.monotonic() - pending["started"], 6)
        finished_at = utc_now()
        stdout = pending["stdout_path"].read_text(errors="replace")
        stderr = pending["stderr_path"].read_text(errors="replace")
        parsed = None
        for line in reversed(stdout.splitlines()):
            if line.strip():
                try:
                    parsed = json.loads(line)
                except json.JSONDecodeError:
                    pass
                break
        self._event({"type": "exit-background", "label": pending["label"], "pid": proc.pid,
                     "returncode": code, "elapsed_seconds": elapsed, "finished_at": finished_at,
                     "stdout": str(pending["stdout_path"]), "stderr": str(pending["stderr_path"])})
        if expect is not None and code != expect:
            raise RuntimeError(f"{pending['label']}: exit={code} expected={expect}\nstdout:\n{stdout}\nstderr:\n{stderr}")
        return {"label": pending["label"], "pid": proc.pid, "returncode": code,
                "elapsed": elapsed, "started_at": pending["started_at"], "finished_at": finished_at,
                "stdout": stdout, "stderr": stderr, "json": parsed,
                "stdout_path": str(pending["stdout_path"]), "stderr_path": str(pending["stderr_path"])}

    def terminate_all(self):
        """Terminate only background children created by this runner."""
        terminated = []
        for pending in list(self.launched.values()):
            proc = pending["proc"]
            if proc.poll() is None:
                proc.send_signal(signal.SIGKILL)
            try:
                code = proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                code = None
            for stream in (pending["out"], pending["err"]):
                if not stream.closed:
                    stream.close()
            terminated.append({"label": pending["label"], "pid": proc.pid, "returncode": code})
            self._event({"type": "cleanup-background", "label": pending["label"],
                         "pid": proc.pid, "returncode": code})
        self.launched.clear()
        return terminated

    def close(self):
        self._event({"type": "run-end", "at": utc_now()})
        self.events.close()


def last_json_line(text):
    for line in reversed(text.splitlines()):
        if line.strip():
            try:
                return json.loads(line)
            except json.JSONDecodeError:
                return None
    return None


def has_process_for(path):
    needle = str(path)
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            cmdline = (entry / "cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace")
        except (FileNotFoundError, PermissionError, ProcessLookupError):
            continue
        if needle in cmdline and int(entry.name) != os.getpid():
            return int(entry.name)
    return None


def wait_until(predicate, timeout, interval=0.02, description="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    raise TimeoutError(description)


def wait_owner(state_dir, timeout=60):
    lock_path = Path(state_dir) / "metadata.db.lock"
    if not lock_path.exists():
        return
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with lock_path.open("rb") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(lock, fcntl.LOCK_UN)
                return
            except BlockingIOError:
                pass
        time.sleep(0.03)
    raise TimeoutError(f"metadata owner did not release {state_dir}")


class MatrixRunner:
    def __init__(self, ev, run_root):
        self.ev = ev
        self.root = Path(run_root)
        self.root.mkdir(parents=True, exist_ok=False)
        helper_source = ev.helper_source
        orchestrator = Path(__file__).resolve()
        relevant_sources = [
            "fs/backend/array.go", "fs/backend/array_object.go",
            "fs/backend/owner.go", "fs/backend/owner_linux.go",
            "fs/backend/local.go", "fs/backend/backend.go",
            "fs/chunk/store.go", "fs/chunk/external.go",
        ]
        self.report = {
            "kind": "compactfs-raid-ec-multiwriter-evidence-v1",
            "root": str(self.root),
            "evidence_root": str(ev.root),
            "events": str(ev.events_path),
            "logs": str(ev.logs),
            "source": str(ev.source),
            "binary": str(ev.binary),
            "helper": str(ev.helper),
            "binary_sha256": digest_file(ev.binary),
            "helper_sha256": digest_file(ev.helper),
            "helper_source": str(helper_source),
            "helper_source_sha256": digest_file(helper_source),
            "orchestrator": str(orchestrator),
            "orchestrator_sha256": digest_file(orchestrator),
            "started_at": utc_now(),
            "source_commit": ev.command(["git", "-C", ev.source, "rev-parse", "HEAD"], "source-head")["stdout"].strip(),
            "source_tree": ev.command(["git", "-C", ev.source, "rev-parse", "HEAD^{tree}"], "source-tree")["stdout"].strip(),
            "source_status_initial": ev.command(["git", "-C", ev.source, "status", "--short"], "source-status-initial")["stdout"],
            "source_relevant_files": {
                relative: digest_file(Path(ev.source) / relative) for relative in relevant_sources
            },
            "main_commit": ev.command(["git", "-C", "/root/compactfs", "rev-parse", "HEAD"], "main-head-initial")["stdout"].strip(),
            "main_tree": ev.command(["git", "-C", "/root/compactfs", "rev-parse", "HEAD^{tree}"], "main-tree-initial")["stdout"].strip(),
            "main_tree_status_initial": ev.command(["git", "-C", "/root/compactfs", "status", "--short"], "main-status-initial")["stdout"],
            "helpers": {},
            "levels": {},
            "fuse": None,
            "matrix": {},
            "failures": [],
        }
        write_json(self.root / "report.json", self.report)

    def save(self):
        write_json(self.root / "report.json", self.report)

    def hcmd(self, op, spec, extra=None, start=None):
        args = [
            self.ev.helper, op,
            "--members", ",".join(spec["member_paths"]),
            "--id", spec["id"],
            "--level", spec["level"],
            "--temp", spec["temp_dir"],
        ]
        if spec["level"] == "ec":
            args += ["--data", str(spec["data_shards"]), "--parity", str(spec["parity_shards"])]
        if spec["level"] in ("raid50", "raid60"):
            args += ["--group", str(spec["group_size"])]
        if start is not None:
            args += ["--start", str(start)]
        if extra:
            args += [str(x) for x in extra]
        return args

    def run_helper(self, op, spec, label, extra=None, start=None, timeout=300):
        return self.ev.command(self.hcmd(op, spec, extra, start), label, timeout=timeout)

    def helper_json(self, result, op):
        value = result["json"]
        if value is None:
            raise RuntimeError(f"{result['label']} did not emit JSON: {result['stdout']} {result['stderr']}")
        if value.get("operation") != op:
            raise RuntimeError(f"{result['label']} operation={value.get('operation')} expected={op}")
        return value

    def plan(self, spec, payload_path, label):
        result = self.run_helper("plan", spec, label, ["--payload", payload_path])
        return self.helper_json(result, "plan")

    def put(self, spec, key, payload_path, label, expected="ok", immutable=False):
        op = "put-immutable" if immutable else "put"
        extra = ["--key", key, "--payload", payload_path]
        result = self.run_helper(op, spec, label, extra)
        value = self.helper_json(result, op)
        if value.get("class") != expected:
            raise RuntimeError(f"{label}: {op} class={value.get('class')} expected={expected}: {value.get('error')}")
        return value

    def delete(self, spec, key, label, expected="ok"):
        result = self.run_helper("delete", spec, label, ["--key", key])
        value = self.helper_json(result, "delete")
        if value.get("class") != expected:
            raise RuntimeError(f"{label}: delete class={value.get('class')} expected={expected}: {value.get('error')}")
        return value

    def repair(self, spec, key, label, expected="ok"):
        result = self.run_helper("repair", spec, label, ["--key", key])
        value = self.helper_json(result, "repair")
        if value.get("class") != expected:
            raise RuntimeError(f"{label}: repair class={value.get('class')} expected={expected}: {value.get('error')}")
        return value

    def get_raw(self, spec, key, label):
        result = self.run_helper("get", spec, label, ["--key", key])
        return self.helper_json(result, "get")

    def get_expect(self, spec, key, sha256, label):
        value = self.get_raw(spec, key, label)
        if not value.get("ok") or value.get("sha256") != sha256:
            raise RuntimeError(f"{label}: get ok={value.get('ok')} class={value.get('class')} sha={value.get('sha256')} want={sha256}")
        return value

    def tree(self, spec, label, prefix="", require_ok=True):
        out = self.ev.logs / f"{safe_name(label)}.tree.json"
        extra = ["--json-out", out]
        if prefix:
            extra += ["--prefix", prefix]
        result = self.run_helper("tree", spec, label, extra, timeout=600)
        if not out.exists():
            raise RuntimeError(f"{label}: tree did not write {out}: {result['stderr']}")
        value = read_json(out)
        if require_ok and not value.get("ok"):
            raise RuntimeError(f"{label}: physical member tree is incomplete: {value.get('failures')}")
        return value

    def verify(self, spec, label):
        result = self.run_helper("verify", spec, label, timeout=600)
        value = self.helper_json(result, "verify")
        if not value.get("ok"):
            raise RuntimeError(f"{label}: verify failed: {value.get('failures')} {value.get('error')}")
        return value

    def inspect_lock(self, spec, key, label):
        result = self.run_helper("lock-inspect", spec, label, ["--key", key])
        return self.helper_json(result, "lock-inspect")

    def remove_lock(self, spec, key, fingerprint, label):
        result = self.run_helper("lock-remove", spec, label, ["--key", key, "--fingerprint", fingerprint])
        value = self.helper_json(result, "lock-remove")
        if not value.get("ok"):
            raise RuntimeError(f"{label}: lock remove failed: {value}")
        return value

    def setup_level(self, level):
        level_root = self.root / level
        level_root.mkdir()
        config = level_root / "volume.toml"
        state = level_root / "state"
        mount = level_root / "mnt"
        result = self.ev.command([
            self.ev.binary, "new", "--yes", "-c", config, "--root", state,
            "--mountpoint", mount, "--level", level, "--cache-bytes", "64MiB",
            "--config-only",
        ], f"{level}-new", timeout=300)
        cfg = tomllib.loads(config.read_text())
        arr = cfg["storage"]["array"]
        members = arr["members"]
        spec = {
            "level": level,
            "root": str(level_root),
            "config": str(config),
            "state": str(state),
            "mount": str(mount),
            "id": arr["id"],
            "temp_dir": arr["temp_dir"],
            "group_size": int(arr.get("group_size", 0)),
            "data_shards": int(arr.get("data_shards", 0)),
            "parity_shards": int(arr.get("parity_shards", 0)),
            "metadata_backup": False,
            "member_ids": [m["id"] for m in members],
            "member_paths": [m["path"] for m in members],
        }
        for member_path in spec["member_paths"]:
            Path(member_path).mkdir(parents=True, exist_ok=False)
        initialized = self.run_helper("init", spec, f"{level}-array-init")
        init_value = self.helper_json(initialized, "init")
        if not init_value.get("ok"):
            raise RuntimeError(f"{level}: isolated array init failed: {init_value}")
        spec["array_init"] = init_value
        return spec, result

    def make_plan_set(self, spec):
        groups = 1
        if spec["level"] in ("raid50", "raid60"):
            groups = len(spec["member_paths"]) // spec["group_size"]
        jobs = []
        salt = 1000
        for target_group in range(groups):
            found = 0
            while found < 2:
                salt += 1
                payload = make_payload(self.root / spec["level"] / "payloads" / f"concurrent-{salt}.bin",
                                       2 << 20 | 257, salt, compressible=False)
                plan = self.plan(spec, payload["path"], f"{spec['level']}-plan-concurrent-{salt}")
                if plan["group_start"] == target_group * plan["width"]:
                    jobs.append({"payload": payload, "plan": plan, "target_group": target_group})
                    found += 1
        for i in range(4 - len(jobs)):
            salt += 1
            payload = make_payload(self.root / spec["level"] / "payloads" / f"concurrent-extra-{salt}.bin",
                                   2 << 20 | 257, salt, compressible=False)
            plan = self.plan(spec, payload["path"], f"{spec['level']}-plan-concurrent-extra-{salt}")
            jobs.append({"payload": payload, "plan": plan, "target_group": plan["group_start"] // plan["width"]})
        return jobs

    def concurrent_distinct(self, spec, jobs):
        geometry = shared_geometry(jobs, spec)
        gate = self.root / spec["level"] / "gates" / "distinct-start"
        gate.parent.mkdir(parents=True, exist_ok=True)
        ready_dir = gate.parent / "distinct-ready"
        ready_dir.mkdir(parents=True, exist_ok=True)
        pendings = []
        for i, job in enumerate(jobs):
            ready = ready_dir / f"writer-{i}.ready"
            pending = self.ev.launch(self.hcmd(
                "seed", spec, start=gate,
                extra=["--key", job["plan"]["key"], "--payload", job["payload"]["path"],
                       "--start-ready", ready],
            ), f"{spec['level']}-distinct-write-{i}")
            pendings.append((pending, job, ready))
        def start_state():
            if any(pending["proc"].poll() is not None for pending, _, _ in pendings):
                return "exited"
            if all(ready.exists() for _, _, ready in pendings):
                return "ready"
            return None

        state = wait_until(start_state, 120, description=f"{spec['level']} distinct start-ready gate")
        if state != "ready":
            raise RuntimeError(f"{spec['level']}: a distinct writer exited before reaching the start gate")
        alive = [pending["proc"].poll() is None for pending, _, _ in pendings]
        if not all(alive):
            raise RuntimeError(f"{spec['level']}: a distinct writer exited before the start gate: {alive}")
        released_at = utc_now()
        gate.write_text("release\n")
        results = []
        finishes = []
        for pending, job, _ in pendings:
            result = self.ev.finish(pending, timeout=300)
            value = self.helper_json(result, "put")
            if not value.get("ok") or value.get("class") != "ok":
                raise RuntimeError(f"{pending['label']}: {value}")
            finishes.append(result)
            results.append({"writer": value, "plan": job["plan"], "payload": job["payload"],
                            "target_group": job["target_group"]})
        intervals = [{
            "label": result["label"], "pid": result["pid"],
            "started_at": result["started_at"], "finished_at": result["finished_at"],
            "elapsed_seconds": result["elapsed"],
        } for result in finishes]
        return {"gate": str(gate), "alive_at_release": sum(alive), "writers": results,
                "gate_released_at": released_at,
                "start_ready_paths": [str(ready) for _, _, ready in pendings],
                "shared_geometry_writers": geometry,
                "process_intervals": intervals}

    def same_object_race(self, spec, sequence):
        base = self.root / spec["level"] / "same-object"
        base.mkdir(parents=True, exist_ok=True)
        same_size = 1_310_731
        old = make_payload(base / "old.bin", same_size, 5001, False)
        new = make_payload(base / "new.bin", same_size, 5002, False)
        competitor = make_payload(base / "competitor.bin", same_size, 5003, False)
        plan = self.plan(spec, old["path"], f"{spec['level']}-plan-same-object")
        key = plan["key"]
        self.put(spec, key, old["path"], f"{spec['level']}-same-seed")
        before_label = f"{spec['level']}-same-before"
        before = self.tree(spec, before_label)
        ready = base / "winner.ready"
        release = base / "winner.release"
        pending = self.ev.launch(self.hcmd(
            "gated-put", spec,
            extra=["--key", key, "--payload", new["path"], "--ready", ready, "--release", release],
        ), f"{spec['level']}-same-gated-winner")
        wait_until(lambda: ready.exists() and pending["proc"].poll() is None, 120,
                   description="same-object winner gate")
        lock = self.inspect_lock(spec, key, f"{spec['level']}-same-lock-active")
        if not lock.get("ok") or not lock.get("lock", {}).get("fingerprint"):
            raise RuntimeError(f"{spec['level']}: active mutation lock not inspectable: {lock}")
        if lock["lock"].get("member_index") != plan["indices"][0]:
            raise RuntimeError(f"{spec['level']}: mutation lock is not on the selected primary: {lock}")
        during_label = f"{spec['level']}-same-during"
        during = self.tree(spec, during_label)
        observed_locks = [
            (member["index"], entry["key"])
            for member in during.get("members", [])
            for entry in member.get("entries", [])
            if "/locks/" in entry["key"]
        ]
        if observed_locks != [(plan["indices"][0], lock["lock"]["lock_key"])]:
            raise RuntimeError(f"{spec['level']}: unexpected physical lock placement: {observed_locks}")
        filtered_before = compact_tree(before)
        filtered_during = compact_tree(during, drop_lock_prefix=True)
        if filtered_before != filtered_during:
            raise RuntimeError(f"{spec['level']}: data files changed before part publication gate")
        busy_put = self.put(spec, key, competitor["path"], f"{spec['level']}-same-competing-put", expected="busy")
        busy_immutable = self.put(spec, key, competitor["path"], f"{spec['level']}-same-competing-immutable",
                                  expected="busy", immutable=True)
        busy_delete = self.delete(spec, key, f"{spec['level']}-same-competing-delete", expected="busy")
        release.write_text("release\n")
        winner_result = self.ev.finish(pending, timeout=300)
        winner = self.helper_json(winner_result, "put")
        if not winner.get("ok"):
            raise RuntimeError(f"{spec['level']}: gated winner failed: {winner}")
        final_get = self.get_expect(spec, key, new["sha256"], f"{spec['level']}-same-final-get")
        after_label = f"{spec['level']}-same-after"
        after = self.tree(spec, after_label)
        remaining_locks = [
            entry["key"]
            for member in after.get("members", [])
            for entry in member.get("entries", [])
            if "/locks/" in entry["key"]
        ]
        if remaining_locks:
            raise RuntimeError(f"{spec['level']}: successful mutation left locks: {remaining_locks}")
        assert_fragment_absent(spec, after, key, competitor["sha256"], "busy-put competitor")
        representation = assert_representation(spec, after, key, new, plan)
        winner_geometry = stripe_geometry(spec, new["bytes"], int(plan["width"]))
        competitor_geometry = stripe_geometry(spec, competitor["bytes"], int(plan["width"]))
        if winner_geometry != competitor_geometry:
            raise RuntimeError(f"{spec['level']}: same-key racers used different geometry")
        sequence["objects"][key] = {"payload": new, "plan": plan}
        return {
            "key": key, "winner_payload": new, "competitor_payload": competitor,
            "lock": lock, "physical_locks": observed_locks,
            "competing_put": busy_put, "competing_immutable": busy_immutable,
            "competing_delete": busy_delete, "winner": winner, "final_get": final_get,
            "representation": representation, "winner_geometry": winner_geometry,
            "competitor_geometry": competitor_geometry,
            "competitor_parts_absent": True,
            "before_tree": str(self.ev.logs / f"{safe_name(before_label)}.tree.json"),
            "during_tree": str(self.ev.logs / f"{safe_name(during_label)}.tree.json"),
            "after_tree": str(self.ev.logs / f"{safe_name(after_label)}.tree.json"),
        }

    def immutable_test(self, spec, sequence):
        base = self.root / spec["level"] / "immutable"
        base.mkdir(parents=True, exist_ok=True)
        first = make_payload(base / "first.bin", 786_451, 6001, False)
        second = make_payload(base / "second.bin", 786_457, 6002, False)
        replacement = make_payload(base / "replacement.bin", 786_463, 6003, False)
        plan = self.plan(spec, first["path"], f"{spec['level']}-plan-immutable")
        key = plan["key"]
        ready = base / "winner.ready"
        release = base / "winner.release"
        pending = self.ev.launch(self.hcmd(
            "gated-put-immutable", spec,
            extra=["--key", key, "--payload", first["path"], "--ready", ready, "--release", release],
        ), f"{spec['level']}-immutable-gated-winner")
        wait_until(lambda: ready.exists() and pending["proc"].poll() is None, 120,
                   description="immutable winner gate")
        competing = self.put(spec, key, second["path"], f"{spec['level']}-immutable-competing", expected="busy",
                             immutable=True)
        release.write_text("release\n")
        winner = self.helper_json(self.ev.finish(pending, timeout=300), "put-immutable")
        if not winner.get("ok"):
            raise RuntimeError(f"{spec['level']}: immutable winner failed: {winner}")
        self.get_expect(spec, key, first["sha256"], f"{spec['level']}-immutable-winner-get")
        exists = self.put(spec, key, second["path"], f"{spec['level']}-immutable-existing", expected="exists",
                          immutable=True)
        self.get_expect(spec, key, first["sha256"], f"{spec['level']}-immutable-no-overwrite")
        immutable_tree = self.tree(spec, f"{spec['level']}-immutable-no-competitor-parts")
        assert_fragment_absent(spec, immutable_tree, key, second["sha256"], "immutable competitor")
        self.delete(spec, key, f"{spec['level']}-immutable-delete")
        not_found = self.get_raw(spec, key, f"{spec['level']}-immutable-after-delete")
        if not_found.get("class") != "not_found":
            raise RuntimeError(f"{spec['level']}: immutable delete did not hide object: {not_found}")
        self.put(spec, key, replacement["path"], f"{spec['level']}-immutable-recreate", immutable=True)
        self.get_expect(spec, key, replacement["sha256"], f"{spec['level']}-immutable-recreated-get")
        sequence["objects"][key] = {"payload": replacement, "plan": plan}
        return {"key": key, "competing": competing, "winner": winner, "existing": exists,
                "competitor_parts_absent": True, "deleted_get": not_found,
                "replacement": replacement}

    def repair_delete_test(self, spec, sequence):
        base = self.root / spec["level"] / "repair-delete"
        base.mkdir(parents=True, exist_ok=True)
        old = make_payload(base / "old.bin", 917_521, 7001, False)
        replacement = make_payload(base / "replacement.bin", 917_523, 7002, False)
        plan = self.plan(spec, old["path"], f"{spec['level']}-plan-repair-delete")
        key = plan["key"]
        self.put(spec, key, old["path"], f"{spec['level']}-repair-delete-seed")
        ready = base / "repair.ready"
        release = base / "repair.release"
        pending = self.ev.launch(self.hcmd(
            "gated-repair", spec,
            extra=["--key", key, "--ready", ready, "--release", release],
        ), f"{spec['level']}-repair-gated")
        wait_until(lambda: ready.exists() and pending["proc"].poll() is None, 120,
                   description="repair/delete gate")
        delete_busy = self.delete(spec, key, f"{spec['level']}-repair-delete-busy", expected="busy")
        put_busy = self.put(spec, key, replacement["path"], f"{spec['level']}-repair-put-busy", expected="busy")
        release.write_text("release\n")
        repaired = self.helper_json(self.ev.finish(pending, timeout=300), "repair")
        if not repaired.get("ok"):
            raise RuntimeError(f"{spec['level']}: gated repair failed: {repaired}")
        deleted = self.delete(spec, key, f"{spec['level']}-repair-delete-after")
        gone = self.get_raw(spec, key, f"{spec['level']}-repair-delete-gone")
        if gone.get("class") != "not_found":
            raise RuntimeError(f"{spec['level']}: deleted object resurrected or unreadable: {gone}")
        self.put(spec, key, replacement["path"], f"{spec['level']}-repair-delete-recreate")
        self.get_expect(spec, key, replacement["sha256"], f"{spec['level']}-repair-delete-recreate-get")
        sequence["objects"][key] = {"payload": replacement, "plan": plan}
        return {"key": key, "delete_busy": delete_busy, "put_busy": put_busy,
                "repaired": repaired, "deleted": deleted, "gone": gone, "replacement": replacement}

    def commit_boundary_test(self, spec, sequence):
        level = spec["level"]
        if level == "raid0":
            return {"supported": False, "reason": "single selected member has no redundant part/record source"}
        base = self.root / level / "commit-boundary"
        base.mkdir(parents=True, exist_ok=True)
        old = make_payload(base / "old.bin", 1_179_655, 7501, False)
        new = make_payload(base / "new.bin", 1_179_659, 7502, False)
        plan = self.plan(spec, old["path"], f"{level}-plan-commit-boundary")
        key = plan["key"]
        self.put(spec, key, old["path"], f"{level}-commit-boundary-seed")
        lost_index = plan["indices"][1]
        original = Path(spec["member_paths"][lost_index])
        backup = base / f"boundary-failed-{lost_index + 1:02d}"
        ready = base / "record.ready"
        release = base / "record.release"
        pending = self.ev.launch(self.hcmd(
            "gated-record-put", spec,
            extra=["--key", key, "--payload", new["path"], "--ready", ready, "--release", release,
                   "--gate-member", plan["indices"][0]],
        ), f"{level}-commit-boundary-writer")
        wait_until(lambda: ready.exists() and pending["proc"].poll() is None, 120,
                   description="primary record publication gate")
        original.rename(backup)
        original.write_text("simulated unavailable member path\n")
        try:
            release.write_text("release\n")
            failed = self.helper_json(self.ev.finish(pending, timeout=300), "put")
            if failed.get("ok"):
                raise RuntimeError(f"{level}: primary-record failure window falsely acknowledged success: {failed}")
            # While the replica is unavailable the primary's published but
            # unacknowledged record is the only readable copy, so a degraded
            # read must expose exactly that new payload.
            during_missing = self.get_raw(spec, key, f"{level}-commit-boundary-during-get")
            if not during_missing.get("ok") or during_missing.get("sha256") != new["sha256"]:
                raise RuntimeError(
                    f"{level}: primary record was not visible during member loss: {during_missing}"
                )
            tree_partial = self.tree(spec, f"{level}-commit-boundary-partial-tree", require_ok=False)
            if tree_partial.get("ok"):
                raise RuntimeError(f"{level}: temporary member loss was not visible in the partial tree")
        finally:
            original.unlink()
            backup.rename(original)
        tree_restored = self.tree(spec, f"{level}-commit-boundary-restored-tree")
        record_key = "cpfs-array/v1/objects/" + digest_bytes(key.encode())
        record_copies = {}
        for member in tree_restored.get("members", []):
            for entry in member.get("entries", []):
                if entry["key"] == record_key:
                    record_copies[member["index"]] = entry["sha256"]
        if len(set(record_copies.values())) < 2:
            raise RuntimeError(f"{level}: expected divergent commit records at failure boundary: {record_copies}")
        # With every selected member readable again, the two complete live
        # records are directly comparable. Without a generation the read must
        # fail closed instead of selecting either copy.
        divergent_read = self.get_raw(
            spec, key, f"{level}-commit-boundary-divergent-get",
        )
        if (divergent_read.get("class") != "unavailable" or
                "array commit records diverged" not in divergent_read.get("error", "")):
            raise RuntimeError(
                f"{level}: divergent live records did not fail closed: {divergent_read}"
            )
        failed_repair = self.repair(
            spec, key, f"{level}-commit-boundary-repair-fail-closed",
            expected="unavailable",
        )
        if "array commit records diverged" not in failed_repair.get("error", ""):
            raise RuntimeError(f"{level}: Repair selected a divergent record: {failed_repair}")
        primary_index = plan["indices"][0]
        authorized = self.helper_json(
            self.run_helper(
                "authorize-record", spec, f"{level}-commit-boundary-authorize",
                ["--key", key, "--source-member", str(primary_index)],
            ),
            "authorize-record",
        )
        if not authorized.get("ok"):
            raise RuntimeError(f"{level}: authorized recovery failed: {authorized}")
        final_get = self.get_expect(spec, key, new["sha256"], f"{level}-commit-boundary-final-get")
        final_tree = self.tree(spec, f"{level}-commit-boundary-final-tree")
        final_records = {
            member["index"]: entry["sha256"]
            for member in final_tree.get("members", [])
            for entry in member.get("entries", [])
            if entry["key"] == record_key
        }
        if len(set(final_records.values())) != 1:
            raise RuntimeError(f"{level}: repair did not reunify commit records: {final_records}")
        sequence["objects"][key] = {"payload": new, "plan": plan}
        return {"key": key, "lost_index": lost_index, "write_result": failed, "new_payload": new,
                "read_with_missing_member": during_missing,
                "read_after_failed_ack": divergent_read,
                "partial_tree": str(self.ev.logs / f"{safe_name(f'{level}-commit-boundary-partial-tree')}.tree.json"),
                "divergent_records_before_recovery": record_copies,
                "failed_repair": failed_repair, "authorized_record": authorized,
                "final_get": final_get, "unified_records_after_authorization": final_records}

    def delete_commit_boundary_test(self, spec, sequence):
        level = spec["level"]
        if level == "raid0":
            return {"supported": False, "reason": "single selected member has no redundant tombstone source"}
        base = self.root / level / "delete-boundary"
        base.mkdir(parents=True, exist_ok=True)
        old = make_payload(base / "old.bin", 1_048_891, 7601, False)
        replacement = make_payload(base / "replacement.bin", 1_048_893, 7602, False)
        plan = self.plan(spec, old["path"], f"{level}-plan-delete-boundary")
        key = plan["key"]
        self.put(spec, key, old["path"], f"{level}-delete-boundary-seed")
        lost_index = plan["indices"][1]
        original = Path(spec["member_paths"][lost_index])
        backup = base / f"boundary-failed-{lost_index + 1:02d}"
        ready = base / "tombstone.ready"
        release = base / "tombstone.release"
        pending = self.ev.launch(self.hcmd(
            "gated-record-delete", spec,
            extra=["--key", key, "--ready", ready, "--release", release,
                   "--gate-member", plan["indices"][0]],
        ), f"{level}-delete-boundary-writer")
        wait_until(lambda: ready.exists() and pending["proc"].poll() is None, 120,
                   description="tombstone publication gate")
        original.rename(backup)
        original.write_text("simulated unavailable member path\n")
        try:
            release.write_text("release\n")
            failed = self.helper_json(self.ev.finish(pending, timeout=300), "delete")
            if failed.get("ok"):
                raise RuntimeError(f"{level}: tombstone failure window falsely acknowledged success: {failed}")
            during = self.get_raw(spec, key, f"{level}-delete-boundary-during-get")
            if during.get("class") != "not_found":
                raise RuntimeError(f"{level}: failed delete did not expose primary tombstone: {during}")
        finally:
            original.unlink()
            backup.rename(original)
        tree_restored = self.tree(spec, f"{level}-delete-boundary-restored-tree")
        record_key = "cpfs-array/v1/objects/" + digest_bytes(key.encode())
        divergent = {
            member["index"]: entry["sha256"]
            for member in tree_restored.get("members", [])
            for entry in member.get("entries", [])
            if entry["key"] == record_key
        }
        if len(set(divergent.values())) < 2:
            raise RuntimeError(f"{level}: expected old record on the restored member: {divergent}")
        primary_index = plan["indices"][0]
        primary_path = Path(spec["member_paths"][primary_index])
        primary_backup = base / f"primary-failed-{primary_index + 1:02d}"
        primary_path.rename(primary_backup)
        try:
            # A failed delete returned an error, but its primary tombstone and
            # the restored old copy disagree. Record what a fallback read does
            # when the primary is unavailable; this is a confirmation-boundary
            # observation, not a successful-delete guarantee.
            fallback_after_primary_loss = self.get_raw(
                spec, key, f"{level}-delete-boundary-primary-loss-get",
            )
        finally:
            primary_backup.rename(primary_path)
        cleanup_delete = self.delete(spec, key, f"{level}-delete-boundary-cleanup", expected="not_found")
        gone = self.get_raw(spec, key, f"{level}-delete-boundary-final-gone")
        if gone.get("class") != "not_found":
            raise RuntimeError(f"{level}: divergent tombstone resurrected after cleanup: {gone}")
        self.put(spec, key, replacement["path"], f"{level}-delete-boundary-recreate")
        self.get_expect(spec, key, replacement["sha256"], f"{level}-delete-boundary-recreated-get")
        sequence["objects"][key] = {"payload": replacement, "plan": plan}
        return {"key": key, "lost_index": lost_index, "delete_result": failed,
                "read_after_failed_ack": during, "divergent_records_before_cleanup": divergent,
                "read_with_primary_unavailable_after_failed_delete": fallback_after_primary_loss,
                "fallback_old_payload_visible": bool(
                    fallback_after_primary_loss.get("ok") and
                    fallback_after_primary_loss.get("sha256") == old["sha256"]
                ),
                "cleanup_delete": cleanup_delete, "final_gone": gone,
                "replacement": replacement}

    def delete_primary_loss_test(self, spec, sequence):
        level = spec["level"]
        if level == "raid0":
            return {"supported": False, "reason": "single selected member has no fallback tombstone source"}
        base = self.root / level / "delete-primary-loss"
        base.mkdir(parents=True, exist_ok=True)
        payload = make_payload(base / "payload.bin", 1_114_129, 7801, False)
        plan = self.plan(spec, payload["path"], f"{level}-plan-delete-primary-loss")
        key = plan["key"]
        self.put(spec, key, payload["path"], f"{level}-delete-primary-loss-seed")
        self.delete(spec, key, f"{level}-delete-primary-loss-delete")
        primary_index = plan["indices"][0]
        primary = Path(spec["member_paths"][primary_index])
        primary_backup = base / f"deleted-primary-{primary_index + 1:02d}"
        primary.rename(primary_backup)
        try:
            fallback = self.get_raw(spec, key, f"{level}-delete-primary-loss-fallback-get")
            if fallback.get("class") != "not_found":
                raise RuntimeError(f"{level}: successful delete resurrected after primary loss: {fallback}")
            repair_missing = self.repair(
                spec, key, f"{level}-delete-primary-loss-missing-repair", expected="unavailable",
            )
        finally:
            primary_backup.rename(primary)
        restored_get = self.get_raw(spec, key, f"{level}-delete-primary-loss-restored-get")
        if restored_get.get("class") != "not_found":
            raise RuntimeError(f"{level}: restored primary resurrected deleted data: {restored_get}")
        repaired = self.repair(spec, key, f"{level}-delete-primary-loss-repair", expected="not_found")
        final_gone = self.get_raw(spec, key, f"{level}-delete-primary-loss-final-get")
        if final_gone.get("class") != "not_found":
            raise RuntimeError(f"{level}: repair resurrected a successfully deleted object: {final_gone}")
        return {"key": key, "primary_index": primary_index, "primary_loss_get": fallback,
                "repair_while_primary_missing": repair_missing, "restored_get": restored_get,
                "repair": repaired, "final_get": final_gone}

    def loss_rebuild(self, spec, sequence, race):
        level = spec["level"]
        key_a = race["key"]
        entry_a = sequence["objects"][key_a]
        plan_a = entry_a["plan"]
        lost_index = plan_a["indices"][1] if len(plan_a["indices"]) > 1 else plan_a["indices"][0]
        if level in ("raid0", "raid1", "raid10"):
            # RAID0 has one selected member. RAID1 always anchors its lock and
            # commit record on the first configured mirror. RAID10 rotates by
            # mirror pair and always anchors the pair on its even member, so a
            # loss of the odd member cannot exercise the primary-loss boundary.
            lost_index = plan_a["indices"][0]
        base = self.root / level / "loss"
        base.mkdir(parents=True, exist_ok=True)
        affected = make_payload(base / "affected-write.bin", 1_048_889, 8001, False)
        during = make_payload(base / "during-rebuild.bin", 1_048_891, 8002, False)
        primary_loss = None
        for attempt in range(1, 41):
            primary_loss_payload = make_payload(
                base / f"primary-loss-write-{attempt}.bin", 1_048_893, 8004 + attempt, False
            )
            candidate = self.plan(spec, primary_loss_payload["path"],
                                  f"{level}-plan-primary-loss-{attempt}")
            if candidate["indices"][0] == lost_index:
                primary_loss = {"payload": primary_loss_payload, "plan": candidate}
                break
        if primary_loss is None:
            raise RuntimeError(f"{level}: could not select an object whose primary is member {lost_index}")
        unrelated_group = None
        if level in ("raid10", "raid50", "raid60"):
            probe = make_payload(base / "unrelated-group-write.bin", 1_048_895, 8005, False)
            for attempt in range(1, 81):
                candidate_payload = probe if attempt == 1 else make_payload(
                    base / f"unrelated-group-probe-{attempt}.bin", 1_048_895, 8100 + attempt, False)
                candidate = self.plan(spec, candidate_payload["path"],
                                      f"{level}-plan-unrelated-group-{attempt}")
                if lost_index not in candidate["indices"]:
                    unrelated_group = {"payload": candidate_payload, "plan": candidate}
                    break
            if unrelated_group is None:
                raise RuntimeError(f"{level}: could not select an unaffected group")
        pre = self.tree(spec, f"{level}-loss-pre")
        lost_path = Path(spec["member_paths"][lost_index])
        failed_path = base / f"failed-{lost_index + 1:02d}"
        if failed_path.exists():
            raise RuntimeError(f"failed member backup already exists: {failed_path}")
        lost_path.rename(failed_path)
        sequence["failed_paths"].append(str(failed_path))
        sequence["lost_original_paths"].append(str(lost_path))
        try:
            primary_loss_write = self.put(
                spec, primary_loss["plan"]["key"], primary_loss["payload"]["path"],
                f"{level}-primary-loss-write", expected="unavailable",
            )
            write_value = self.put(spec, key_a, affected["path"], f"{level}-loss-write", expected="unavailable")
            unrelated_group_write = None
            if unrelated_group is not None:
                unrelated_group_write = self.put(
                    spec, unrelated_group["plan"]["key"], unrelated_group["payload"]["path"],
                    f"{level}-unrelated-group-write",
                )
                self.get_expect(
                    spec, unrelated_group["plan"]["key"], unrelated_group["payload"]["sha256"],
                    f"{level}-unrelated-group-get",
                )
                sequence["objects"][unrelated_group["plan"]["key"]] = unrelated_group
            degraded = self.get_raw(spec, key_a, f"{level}-loss-get")
            parity_level = level in ("raid1", "raid10", "raid5", "raid6", "raid50", "raid60", "ec")
            if parity_level:
                if not degraded.get("ok") or degraded.get("sha256") != entry_a["payload"]["sha256"]:
                    raise RuntimeError(f"{level}: degraded read failed: {degraded}")
            elif degraded.get("ok"):
                raise RuntimeError(f"{level}: RAID0 lost-member read falsely succeeded")
        except Exception:
            if not lost_path.exists() and failed_path.exists():
                failed_path.rename(lost_path)
            raise
        result = {"lost_index": lost_index, "lost_original": str(lost_path),
                  "failed_backup": str(failed_path), "primary_loss_write": primary_loss_write,
                  "primary_loss_key": primary_loss["plan"]["key"], "write": write_value,
                  "unrelated_group_write": unrelated_group_write, "degraded_get": degraded,
                  "parity_level": parity_level, "pre_tree": str(self.ev.logs / f"{safe_name(f'{level}-loss-pre')}.tree.json")}
        if level == "raid0":
            failed_path.rename(lost_path)
            sequence["failed_paths"].pop()
            sequence["lost_original_paths"].pop()
            self.get_expect(spec, key_a, entry_a["payload"]["sha256"], f"{level}-loss-raid0-restored-get")
            return result
        lost_path.mkdir(parents=True, exist_ok=False)
        ready = base / "repair.ready"
        release = base / "repair.release"
        pending = self.ev.launch(self.hcmd(
            "gated-repair", spec,
            extra=["--key", key_a, "--ready", ready, "--release", release],
        ), f"{level}-loss-gated-repair")
        repaired = None
        try:
            wait_until(lambda: ready.exists() and pending["proc"].poll() is None, 120,
                       description="loss repair gate")
            superblock = lost_path / "cpfs-array" / "v1" / "superblock"
            wait_until(lambda: superblock.exists(), 30, description="replacement superblock")
            plan_during = self.plan(spec, during["path"], f"{level}-plan-during-rebuild")
            attempts = 0
            while lost_index not in plan_during["indices"] and attempts < 40:
                attempts += 1
                extra = make_payload(base / f"during-probe-{attempts}.bin", 1_048_891, 8200 + attempts, False)
                candidate = self.plan(spec, extra["path"], f"{level}-plan-during-probe-{attempts}")
                if lost_index in candidate["indices"]:
                    during = extra
                    plan_during = candidate
            if lost_index not in plan_during["indices"]:
                raise RuntimeError(f"{level}: could not select an object touching the rebuilt member")
            during_write = self.put(spec, plan_during["key"], during["path"], f"{level}-during-rebuild-write")
            delete_busy = self.delete(spec, key_a, f"{level}-during-rebuild-delete-busy", expected="busy")
            release.write_text("release\n")
            repaired = self.helper_json(self.ev.finish(pending, timeout=300), "repair")
        finally:
            if pending["proc"].poll() is None:
                release.write_text("release\n")
                try:
                    self.ev.finish(pending, timeout=300, expect=None)
                except Exception as exc:
                    self.ev._event({"type": "cleanup-repair-failure", "error": str(exc),
                                    "label": pending["label"], "pid": pending["proc"].pid})
        if repaired is None:
            raise RuntimeError(f"{level}: replacement repair did not produce a result")
        if not repaired.get("ok"):
            raise RuntimeError(f"{level}: replacement repair failed: {repaired}")
        sequence["objects"][plan_during["key"]] = {"payload": during, "plan": plan_during}
        for key, item in list(sequence["objects"].items()):
            if lost_index in item["plan"]["indices"]:
                self.repair(spec, key, f"{level}-loss-repair-{digest_bytes(key.encode())[:8]}")
        self.get_expect(spec, key_a, entry_a["payload"]["sha256"], f"{level}-loss-repaired-get")
        self.get_expect(spec, plan_during["key"], during["sha256"], f"{level}-during-rebuild-get")
        verified = self.verify(spec, f"{level}-loss-verify")
        post = self.tree(spec, f"{level}-loss-post")
        compare_current_files(pre, post, sequence["objects"], lost_index)
        repaired_get = self.get_raw(spec, key_a, f"{level}-loss-repaired-read")
        # Lose a surviving member and use the rebuilt member as one of the recovery sources.
        surviving = [i for i in plan_a["indices"] if i != lost_index][0]
        surviving_path = Path(spec["member_paths"][surviving])
        surviving_backup = base / f"post-repair-failed-{surviving + 1:02d}"
        surviving_path.rename(surviving_backup)
        try:
            post_repair_degraded = self.get_raw(spec, key_a, f"{level}-post-repair-degraded")
            if not post_repair_degraded.get("ok") or post_repair_degraded.get("sha256") != entry_a["payload"]["sha256"]:
                raise RuntimeError(f"{level}: rebuilt shard did not support recovery: {post_repair_degraded}")
        finally:
            surviving_backup.rename(surviving_path)
        retry_payload = make_payload(base / "post-repair-write.bin", 917_527, 8003, False)
        retry = self.put(spec, key_a, retry_payload["path"], f"{level}-post-repair-write")
        self.get_expect(spec, key_a, retry_payload["sha256"], f"{level}-post-repair-write-get")
        sequence["objects"][key_a] = {"payload": retry_payload, "plan": plan_a}
        result.update({"repaired": repaired, "during_write": during_write, "delete_busy": delete_busy,
                       "repaired_get": repaired_get, "verified": verified,
                       "post_repair_degraded": post_repair_degraded, "post_repair_write": retry,
                       "post_repair_payload": retry_payload,
                       "post_tree": str(self.ev.logs / f"{safe_name(f'{level}-loss-post')}.tree.json")})
        return result

    def redundancy_readback(self, spec, sequence):
        """Lose data shards up to the selected group's redundancy and read back."""
        level = spec["level"]
        if level == "raid0":
            return {"supported": False, "reason": "RAID0 has no redundancy"}
        if level in ("raid5", "raid50"):
            parity = 1
        elif level in ("raid6", "raid60"):
            parity = 2
        elif level == "ec":
            parity = int(spec["parity_shards"])
        else:
            parity = 0
        base = self.root / level / "redundancy"
        base.mkdir(parents=True, exist_ok=True)
        results = []
        for key, item in sorted(sequence["objects"].items()):
            if item.get("payload") is None and item.get("chunk_ref") is None:
                continue
            plan = item["plan"]
            width = int(plan["width"])
            count = 1 if parity == 0 else min(parity, width - parity)
            if count < 1:
                raise RuntimeError(f"{level}: invalid redundancy geometry for {key}")
            lost_indices = plan["indices"][:count]
            backups = []
            stem = digest_bytes(key.encode())[:12]
            try:
                for index in lost_indices:
                    original = Path(spec["member_paths"][index])
                    backup = base / f"{stem}-failed-{index + 1:02d}"
                    if backup.exists():
                        raise RuntimeError(f"{level}: redundancy backup already exists: {backup}")
                    original.rename(backup)
                    backups.append((original, backup))
                if item.get("chunk_ref") is not None:
                    ref = item["chunk_ref"]
                    result = self.run_helper("chunk-get", spec, f"{level}-redundancy-chunk-{stem}", [
                        "--hash", ref["hash"], "--raw-size", ref["raw_size"],
                        "--stored-size", ref["stored_size"], "--codec", ref["codec"],
                    ])
                    value = self.helper_json(result, "chunk-get")
                    expected_sha = item["raw"]["sha256"]
                else:
                    value = self.get_raw(spec, key, f"{level}-redundancy-get-{stem}")
                    expected_sha = item["payload"]["sha256"]
                if not value.get("ok") or value.get("sha256") != expected_sha:
                    raise RuntimeError(
                        f"{level}: degraded readback failed with {len(lost_indices)} data shards lost: {value}"
                    )
            finally:
                for original, backup in reversed(backups):
                    if original.exists():
                        raise RuntimeError(f"{level}: lost member path was recreated unexpectedly: {original}")
                    backup.rename(original)
            results.append({"key": key, "lost_indices": lost_indices,
                            "lost_shards": len(lost_indices), "parity_shards": parity,
                            "sha256": expected_sha, "readback": value})
        return {"supported": True, "objects": results}

    def stale_lock_test(self, spec, sequence):
        base = self.root / spec["level"] / "stale-lock"
        base.mkdir(parents=True, exist_ok=True)
        payload = make_payload(base / "payload.bin", 1_048_883, 9001, False)
        competitor = make_payload(base / "competitor.bin", 1_048_887, 9002, False)
        plan = self.plan(spec, payload["path"], f"{spec['level']}-plan-stale")
        key = plan["key"]
        ready = base / "ready"
        release = base / "release-never-written"
        pending = self.ev.launch(self.hcmd(
            "gated-put", spec,
            extra=["--key", key, "--payload", payload["path"], "--ready", ready, "--release", release],
        ), f"{spec['level']}-stale-gated-put")
        wait_until(lambda: ready.exists() and pending["proc"].poll() is None, 120,
                   description="stale lock gate")
        inspected = self.inspect_lock(spec, key, f"{spec['level']}-stale-inspect-before-kill")
        if not inspected.get("ok"):
            raise RuntimeError(f"{spec['level']}: cannot inspect active marker: {inspected}")
        killed = self.ev.finish(pending, timeout=30, expect=None, terminate=True)
        if killed.get("returncode") != -signal.SIGKILL:
            raise RuntimeError(f"{spec['level']}: gated writer was not SIGKILLed: {killed}")
        busy = self.put(spec, key, competitor["path"], f"{spec['level']}-stale-busy", expected="busy")
        after_kill = self.inspect_lock(spec, key, f"{spec['level']}-stale-inspect-after-kill")
        if not after_kill.get("ok") or after_kill.get("lock", {}).get("fingerprint") != inspected.get("lock", {}).get("fingerprint"):
            raise RuntimeError(f"{spec['level']}: crash marker changed unexpectedly: {after_kill}")
        wrong_remove_result = self.run_helper(
            "lock-remove", spec, f"{spec['level']}-stale-remove-wrong-fingerprint",
            ["--key", key, "--fingerprint", "00" * 32],
        )
        wrong_remove = self.helper_json(wrong_remove_result, "lock-remove")
        if wrong_remove.get("ok"):
            raise RuntimeError(f"{spec['level']}: stale lock removed with a wrong fingerprint")
        after_wrong = self.inspect_lock(spec, key, f"{spec['level']}-stale-inspect-after-wrong-remove")
        if not after_wrong.get("ok") or after_wrong.get("lock", {}).get("fingerprint") != inspected.get("lock", {}).get("fingerprint"):
            raise RuntimeError(f"{spec['level']}: wrong-fingerprint cleanup changed marker: {after_wrong}")
        removed = self.remove_lock(spec, key, inspected["lock"]["fingerprint"], f"{spec['level']}-stale-remove")
        success = self.put(spec, key, competitor["path"], f"{spec['level']}-stale-after-cleanup")
        self.get_expect(spec, key, competitor["sha256"], f"{spec['level']}-stale-final-get")
        sequence["objects"][key] = {"payload": competitor, "plan": plan}
        return {"key": key, "killed": killed, "busy_after_sigkill": busy,
                "inspected": inspected, "after_kill": after_kill,
                "wrong_fingerprint_remove": wrong_remove, "after_wrong_remove": after_wrong,
                "removed": removed,
                "write_after_cleanup": success}

    def chunk_test(self, spec, sequence):
        base = self.root / spec["level"] / "chunk"
        base.mkdir(parents=True, exist_ok=True)
        raw = make_payload(base / "raw.bin", 2_228_233, 10001, compressible=True)
        plan = self.plan(spec, raw["path"], f"{spec['level']}-plan-chunk")
        key = plan["key"]
        ready = base / "chunk.ready"
        release = base / "chunk.release"
        pending = self.ev.launch(self.hcmd(
            "gated-chunk-put", spec,
            extra=["--payload", raw["path"], "--codec", "gzip", "--ready", ready, "--release", release],
        ), f"{spec['level']}-chunk-gated-gzip")
        wait_until(lambda: ready.exists() and pending["proc"].poll() is None, 120,
                   description="chunk publication gate")
        active_lock = self.inspect_lock(spec, key, f"{spec['level']}-chunk-lock")
        if not active_lock.get("ok") or not active_lock.get("lock", {}).get("fingerprint"):
            raise RuntimeError(f"{spec['level']}: chunk mutation lock not inspectable: {active_lock}")
        duplicate_busy = self.run_helper("chunk-put", spec, f"{spec['level']}-chunk-concurrent-raw", [
            "--payload", raw["path"], "--codec", "raw",
        ])
        busy_value = self.helper_json(duplicate_busy, "chunk-put")
        if busy_value.get("class") != "busy":
            raise RuntimeError(f"{spec['level']}: concurrent duplicate chunk was not busy: {busy_value}")
        unrelated = make_payload(base / "unrelated.bin", 524_291, 10002, False)
        unrelated_plan = self.plan(spec, unrelated["path"], f"{spec['level']}-plan-chunk-unrelated")
        unrelated_write = self.put(spec, unrelated_plan["key"], unrelated["path"],
                                   f"{spec['level']}-chunk-unrelated-write")
        release.write_text("release\n")
        winner_result = self.ev.finish(pending, timeout=300)
        winner = self.helper_json(winner_result, "chunk-put")
        if not winner.get("ok") or not winner.get("ref"):
            raise RuntimeError(f"{spec['level']}: gated chunk write failed: {winner}")
        ref = winner["ref"]
        if ref.get("codec") != "gzip":
            raise RuntimeError(f"{spec['level']}: compressible payload did not choose gzip: {ref}")
        get_result = self.run_helper("chunk-get", spec, f"{spec['level']}-chunk-get", [
            "--hash", ref["hash"], "--raw-size", ref["raw_size"], "--stored-size", ref["stored_size"],
            "--codec", ref["codec"],
        ])
        got = self.helper_json(get_result, "chunk-get")
        if not got.get("ok") or got.get("sha256") != raw["sha256"]:
            raise RuntimeError(f"{spec['level']}: chunk decode mismatch: {got}")
        before = self.tree(spec, f"{spec['level']}-chunk-before-dedup")
        dup_gzip = self.run_helper("chunk-put", spec, f"{spec['level']}-chunk-dup-gzip", [
            "--payload", raw["path"], "--codec", "gzip",
        ])
        dup_gzip_value = self.helper_json(dup_gzip, "chunk-put")
        dup_zstd = self.run_helper("chunk-put", spec, f"{spec['level']}-chunk-dup-zstd", [
            "--payload", raw["path"], "--codec", "zstd",
        ])
        dup_zstd_value = self.helper_json(dup_zstd, "chunk-put")
        if dup_gzip_value.get("ref", {}).get("hash") != ref["hash"]:
            raise RuntimeError(f"{spec['level']}: gzip dedup changed hash")
        if dup_zstd_value.get("ref", {}).get("codec") != "gzip" or dup_zstd_value.get("ref", {}).get("hash") != ref["hash"]:
            raise RuntimeError(f"{spec['level']}: zstd dedup did not resolve winner representation: {dup_zstd_value}")
        after = self.tree(spec, f"{spec['level']}-chunk-after-dedup")
        if compact_tree(before) != compact_tree(after):
            raise RuntimeError(f"{spec['level']}: duplicate compression writes changed physical tree")
        sequence["objects"][plan["key"]] = {"payload": None, "plan": plan, "chunk_ref": ref, "raw": raw}
        sequence["objects"][unrelated_plan["key"]] = {"payload": unrelated, "plan": unrelated_plan}
        lost_index = plan["indices"][0]
        lost_path = Path(spec["member_paths"][lost_index])
        backup = base / f"chunk-failed-{lost_index + 1:02d}"
        lost_path.rename(backup)
        try:
            degraded = self.run_helper("chunk-get", spec, f"{spec['level']}-chunk-degraded-get", [
                "--hash", ref["hash"], "--raw-size", ref["raw_size"], "--stored-size", ref["stored_size"],
                "--codec", ref["codec"],
            ])
            degraded_value = self.helper_json(degraded, "chunk-get")
            if not degraded_value.get("ok") or degraded_value.get("sha256") != raw["sha256"]:
                raise RuntimeError(f"{spec['level']}: degraded chunk read failed: {degraded_value}")
        finally:
            lost_path.mkdir(parents=True, exist_ok=False)
        for object_key, object_value in list(sequence["objects"].items()):
            if lost_index in object_value["plan"]["indices"]:
                self.repair(spec, object_key, f"{spec['level']}-chunk-loss-repair-{digest_bytes(object_key.encode())[:8]}")
        repaired_get = self.run_helper("chunk-get", spec, f"{spec['level']}-chunk-repaired-get", [
            "--hash", ref["hash"], "--raw-size", ref["raw_size"], "--stored-size", ref["stored_size"],
            "--codec", ref["codec"],
        ])
        repaired_value = self.helper_json(repaired_get, "chunk-get")
        if not repaired_value.get("ok") or repaired_value.get("sha256") != raw["sha256"]:
            raise RuntimeError(f"{spec['level']}: repaired chunk decode failed: {repaired_value}")
        # The renamed namespace remains as evidence; repair created a clean member.
        return {"key": key, "raw": raw, "winner": winner, "get": got,
                "concurrent_duplicate": busy_value, "active_lock": active_lock,
                "duplicate_gzip": dup_gzip_value, "duplicate_zstd": dup_zstd_value,
                "dedup_tree_unchanged": True, "lost_index": lost_index,
                "failed_backup": str(backup), "degraded_get": degraded_value,
                "repaired_get": repaired_value, "unrelated_write": unrelated_write}

    def run_level(self, level):
        spec, new_result = self.setup_level(level)
        sequence = {"objects": {}, "failed_paths": [], "lost_original_paths": []}
        item = {"spec": spec, "new": new_result["stdout_path"], "checks": {}}
        self.report["levels"][level] = item
        self.save()
        jobs = self.make_plan_set(spec)
        distinct = self.concurrent_distinct(spec, jobs)
        for job in jobs:
            sequence["objects"][job["plan"]["key"]] = {"payload": job["payload"], "plan": job["plan"]}
        for i, job in enumerate(jobs):
            self.get_expect(spec, job["plan"]["key"], job["payload"]["sha256"], f"{level}-distinct-get-{i}")
        item["checks"]["distinct_concurrent"] = distinct
        item["checks"]["immutable"] = self.immutable_test(spec, sequence)
        item["checks"]["same_object"] = self.same_object_race(spec, sequence)
        item["checks"]["repair_delete"] = self.repair_delete_test(spec, sequence)
        item["checks"]["commit_boundary"] = self.commit_boundary_test(spec, sequence)
        item["checks"]["delete_commit_boundary"] = self.delete_commit_boundary_test(spec, sequence)
        item["checks"]["delete_primary_loss"] = self.delete_primary_loss_test(spec, sequence)
        item["checks"]["loss_rebuild"] = self.loss_rebuild(spec, sequence, item["checks"]["same_object"])
        if level in COMPRESSIBLE_LEVELS:
            item["checks"]["chunk_dedup_repair"] = self.chunk_test(spec, sequence)
        if level in ("raid5", "ec"):
            item["checks"]["stale_lock"] = self.stale_lock_test(spec, sequence)
        item["checks"]["redundancy_readback"] = self.redundancy_readback(spec, sequence)
        verified = self.verify(spec, f"{level}-final-verify")
        expected_keys = set(sequence["objects"])
        actual_keys = {entry["key"] for entry in verified.get("entries", [])}
        if actual_keys != expected_keys or verified.get("objects") != len(expected_keys):
            raise RuntimeError(
                f"{level}: final logical key set mismatch: missing="
                f"{sorted(expected_keys - actual_keys)} extra={sorted(actual_keys - expected_keys)} "
                f"objects={verified.get('objects')} expected={len(expected_keys)}"
            )
        verified["expected_keys"] = sorted(expected_keys)
        item["checks"]["final_verify"] = verified
        item["checks"]["final_tree"] = str(self.ev.logs / f"{safe_name(f'{level}-final-tree')}.tree.json")
        final_tree = self.tree(spec, f"{level}-final-tree")
        write_json(self.ev.logs / f"{safe_name(level + '-final-tree')}.tree.json", final_tree)
        final_locks = [
            entry["key"]
            for member in final_tree.get("members", [])
            for entry in member.get("entries", [])
            if "/locks/" in entry["key"]
        ]
        if final_locks:
            raise RuntimeError(f"{level}: final array has abandoned locks: {final_locks}")
        transient = [
            entry["key"]
            for member in final_tree.get("members", [])
            for entry in member.get("entries", [])
            if "/.compactfs-" in entry["key"]
        ]
        if transient:
            raise RuntimeError(f"{level}: final array has abandoned temporary objects: {transient}")
        temp_dir = Path(spec["temp_dir"])
        temp_residue = []
        if temp_dir.exists():
            for entry in sorted(temp_dir.rglob("*")):
                if entry.is_file():
                    temp_residue.append({
                        "path": str(entry), "bytes": entry.stat().st_size,
                        "sha256": digest_file(entry),
                    })
        item["temp_dir_residue"] = temp_residue
        item["final_state"] = {
            "objects_tracked": len(sequence["objects"]),
            "abandoned_locks": final_locks,
            "abandoned_member_temporaries": transient,
            "temp_dir_files": temp_residue,
            "temp_residue_note": (
                "Temporary spool files from the deliberate SIGKILL writer are expected; "
                "they are outside the member namespace and retained as evidence."
                if temp_residue else "no temporary spool files were left behind"
            ),
        }
        self.save()
        return item

    def fuse_smoke(self):
        level = "ec"
        level_root = self.root / "fuse-ec"
        level_root.mkdir()
        config = level_root / "volume.toml"
        state = level_root / "state"
        mount = level_root / "mnt"
        self.ev.command([
            self.ev.binary, "new", "--yes", "-c", config, "--root", state,
            "--mountpoint", mount, "--level", level, "--cache-bytes", "64MiB",
            "--config-only",
        ], "fuse-new", timeout=300)
        cfg = tomllib.loads(config.read_text())
        arr = cfg["storage"]["array"]
        spec = {
            "level": level, "root": str(level_root), "config": str(config), "state": str(state),
            "mount": str(mount), "id": arr["id"], "temp_dir": arr["temp_dir"],
            "group_size": int(arr.get("group_size", 0)),
            "data_shards": int(arr.get("data_shards", 0)),
            "parity_shards": int(arr.get("parity_shards", 0)),
            "member_ids": [m["id"] for m in arr["members"]],
            "member_paths": [m["path"] for m in arr["members"]],
        }
        for member_path in spec["member_paths"]:
            Path(member_path).mkdir(parents=True, exist_ok=False)
        fuse_payload = make_payload(level_root / "fuse-payload.bin", 9_437_189, 11001, False)
        direct_payload = make_payload(level_root / "direct-payload.bin", 5_242_897, 11002, False)
        direct_plan = self.plan(spec, direct_payload["path"], "fuse-plan-direct")
        result = {"config": str(config), "mount": str(mount), "tcp_ports": [],
                  "fuse_payload": fuse_payload, "direct_payload": direct_payload,
                  "direct_key": direct_plan["key"]}
        try:
            mount_result = self.ev.command([
                self.ev.binary, "mount", "-c", config, "--workers", "2",
                "--metadata-backup=false", "--read-cache-bytes", "0",
            ], "fuse-mount", timeout=120)
            wait_until(lambda: Path(mount).is_dir() and os.path.ismount(mount), 60,
                       description="FUSE mount")
            pids = []
            for entry in Path("/proc").iterdir():
                if not entry.name.isdigit():
                    continue
                try:
                    cmd = (entry / "cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace")
                except Exception:
                    continue
                if str(config) in cmd:
                    pids.append(int(entry.name))
            result["pids"] = pids
            gate = level_root / "fuse-start"
            direct_ready = level_root / "fuse-direct.ready"
            direct_started = level_root / "fuse-direct.started"
            pending = self.ev.launch(self.hcmd(
                "seed", spec, start=gate,
                extra=["--key", direct_plan["key"], "--payload", direct_payload["path"],
                       "--start-ready", direct_ready, "--mutation-start", direct_started],
            ), "fuse-direct-helper")
            direct_started_at = pending["started_at"]
            wait_until(lambda: direct_ready.exists() and pending["proc"].poll() is None, 120,
                       description="FUSE direct helper start-ready gate")
            target = Path(mount) / "concurrent" / "fuse-data.bin"
            target.parent.mkdir(parents=True, exist_ok=True)
            # Writing this file and the external Array writer overlap on the
            # same real member directories and process lifetime.
            fuse_io_started_at = utc_now()
            with Path(fuse_payload["path"]).open("rb") as src, target.open("wb") as out:
                out.write(src.read(1 << 20))
                out.flush()
                gate.write_text("release\n")
                direct_gate_released_at = utc_now()
                wait_until(
                    lambda: direct_started.exists() and pending["proc"].poll() is None,
                    60, description="direct Array mutation start during FUSE write",
                )
                direct_mutation_started_at = utc_now()
                shutil.copyfileobj(src, out, length=1 << 20)
                out.flush()
                os.fsync(out.fileno())
            fuse_io_finished_at = utc_now()
            direct_finish = self.ev.finish(pending, timeout=300)
            direct_result = self.helper_json(direct_finish, "put")
            if not direct_result.get("ok"):
                raise RuntimeError(f"FUSE concurrent helper write failed: {direct_result}")
            self.ev.command([self.ev.binary, "sync", mount, "--timeout", "60s"], "fuse-sync", timeout=120)
            got_sha = digest_file(target)
            if got_sha != fuse_payload["sha256"]:
                raise RuntimeError("FUSE payload hash changed after concurrent direct array write")
            if (direct_gate_released_at >= fuse_io_finished_at or
                    direct_mutation_started_at >= fuse_io_finished_at or
                    fuse_io_started_at >= direct_finish["finished_at"]):
                raise RuntimeError("FUSE and direct Array writer intervals did not overlap")
            self.get_expect(spec, direct_plan["key"], direct_payload["sha256"], "fuse-direct-helper-get")
            stats = self.ev.command([self.ev.binary, "stat", mount, "--json"], "fuse-stat", timeout=60)
            result.update({"direct_write": direct_result, "direct_finish": direct_finish,
                           "fuse_sha256": got_sha,
                           "direct_start_ready": str(direct_ready),
                           "direct_mutation_start": str(direct_started),
                           "direct_started_at": direct_started_at, "fuse_io_started_at": fuse_io_started_at,
                           "direct_gate_released_at": direct_gate_released_at,
                           "direct_mutation_started_at": direct_mutation_started_at,
                           "fuse_io_finished_at": fuse_io_finished_at,
                           "mount_result": mount_result["stdout_path"], "stat": stats["stdout_path"]})
            self.ev.command(["fusermount3", "-u", mount], "fuse-unmount", timeout=60)
            wait_owner(state, timeout=60)
            verified = self.verify(spec, "fuse-final-verify")
            direct_get = self.get_expect(spec, direct_plan["key"], direct_payload["sha256"], "fuse-final-direct-get")
            # Remount proves product metadata still resolves the FUSE-written file.
            mount_result2 = self.ev.command([
                self.ev.binary, "mount", "-c", config, "--workers", "2",
                "--metadata-backup=false", "--read-cache-bytes", "0",
            ], "fuse-remount", timeout=120)
            wait_until(lambda: os.path.ismount(mount), 60, description="FUSE remount")
            remount_sha = digest_file(Path(mount) / "concurrent" / "fuse-data.bin")
            if remount_sha != fuse_payload["sha256"]:
                raise RuntimeError("FUSE remount read hash mismatch")
            result.update({"verified": verified, "direct_get": direct_get,
                           "remount_result": mount_result2["stdout_path"], "remount_sha256": remount_sha})
            self.report["fuse"] = result
            self.save()
            return result
        finally:
            had_error = sys.exc_info()[0] is not None
            if os.path.ismount(mount):
                self.ev.command(["fusermount3", "-u", mount], "fuse-cleanup-unmount", timeout=60, expect=None)
                try:
                    wait_owner(state, timeout=60)
                except TimeoutError:
                    self.ev._event({"type": "cleanup-timeout", "mount": str(mount)})
            try:
                wait_owner(state, timeout=60)
                unmounted_verify = self.verify(spec, "fuse-unmounted-verify")
                unmounted_tree = self.tree(spec, "fuse-unmounted-final-tree")
                result["unmounted_verify"] = unmounted_verify
                result["unmounted_tree"] = str(
                    self.ev.logs / f"{safe_name('fuse-unmounted-final-tree')}.tree.json"
                )
            except Exception as exc:
                self.ev._event({"type": "fuse-final-verification-error", "error": str(exc)})
                if not had_error:
                    result["final_verification_error"] = str(exc)
            self.report["fuse"] = result
            self.save()
            if result.get("final_verification_error"):
                raise RuntimeError(result["final_verification_error"])


def compact_tree(tree, drop_lock_prefix=False):
    result = {}
    for member in tree.get("members", []):
        index = member["index"]
        for entry in member.get("entries", []):
            key = entry["key"]
            if drop_lock_prefix and "/locks/" in key:
                continue
            if key.endswith(".compactfs-put") or "/.compactfs-" in key:
                continue
            result[f"{index}:{key}"] = (entry["size"], entry["sha256"])
    return result


def current_file_map(tree, key, payload_sha, plan):
    key_hash = digest_bytes(key.encode())
    fragment = f"/{key_hash}/{payload_sha}/"
    record_key = "cpfs-array/v1/objects/" + key_hash
    result = {}
    for member in tree.get("members", []):
        index = member["index"]
        for entry in member.get("entries", []):
            physical = entry["key"]
            if physical == record_key or (physical.startswith("cpfs-array/v1/parts/") and fragment in physical):
                result[(index, physical)] = (entry["size"], entry["sha256"])
    return result


def compare_current_files(pre, post, objects, lost_index):
    expected = {}
    for key, value in objects.items():
        if "payload" not in value or value["payload"] is None:
            continue
        for ident, digest in current_file_map(pre, key, value["payload"]["sha256"], value["plan"]).items():
            if ident[0] == lost_index:
                continue
            expected[ident] = digest
    actual = {}
    for key, value in objects.items():
        if "payload" not in value or value["payload"] is None:
            continue
        actual.update(current_file_map(post, key, value["payload"]["sha256"], value["plan"]))
    missing = {k: v for k, v in expected.items() if actual.get(k) != v}
    if missing:
        raise RuntimeError(f"pre-loss current files changed after repair: {list(missing.items())[:5]}")


def assert_representation(spec, tree, key, payload, plan):
    key_hash = digest_bytes(key.encode())
    record_key = "cpfs-array/v1/objects/" + key_hash
    fragment = f"/{key_hash}/{payload['sha256']}/"
    width = int(plan["width"])
    selected = set(plan["indices"])
    size = payload["bytes"]
    parity = spec["level"] in ("raid5", "raid6", "raid50", "raid60", "ec")
    if parity:
        if spec["level"] in ("raid5", "raid50"):
            parity_shards = 1
        elif spec["level"] == "ec":
            parity_shards = spec["parity_shards"]
        else:
            parity_shards = 2
        data = width - parity_shards
        stripe = min(STRIPE_BYTES, (size + data - 1) // data if size else 0)
        part_size = ((size - 1) // (stripe * data) + 1) * stripe if size else 0
        part_count = 1
    else:
        stripe = 0
        part_size = size
        part_count = 1
    records = {}
    parts = {}
    for member in tree.get("members", []):
        index = member["index"]
        for entry in member.get("entries", []):
            if entry["key"] == record_key:
                records[index] = (entry["size"], entry["sha256"])
            elif entry["key"].startswith("cpfs-array/v1/parts/") and fragment in entry["key"]:
                parts.setdefault(index, []).append(entry)
    if set(records) != selected:
        raise RuntimeError(f"{spec['level']}: commit record missing on selected members {set(records)} != {selected}")
    if len({v[1] for v in records.values()}) != 1:
        raise RuntimeError(f"{spec['level']}: selected members disagree on commit record: {records}")
    for index in selected:
        found = parts.get(index, [])
        if len(found) != part_count or any(entry["size"] != part_size for entry in found):
            raise RuntimeError(f"{spec['level']}: member {index} parts={[(e['size'], e['key'][-4:]) for e in found]} expected count={part_count} size={part_size}")
    return {"record_key": record_key, "record_size_sha": records,
            "part_size": part_size, "part_count": part_count, "selected_members": sorted(selected),
            "partial_final_stripe": parity and size % (stripe * data) != 0}


def assert_fragment_absent(spec, tree, key, payload_sha, role):
    key_hash = digest_bytes(key.encode())
    fragment = f"/{key_hash}/{payload_sha}/"
    hits = [
        {"member": member["index"], "key": entry["key"]}
        for member in tree.get("members", [])
        for entry in member.get("entries", [])
        if entry["key"].startswith("cpfs-array/v1/parts/") and fragment in entry["key"]
    ]
    if hits:
        raise RuntimeError(f"{spec['level']}: {role} left published parts: {hits}")


def active_cap_processes():
    hits = []
    needle = str(CAP_ROOT)
    ignored = ancestor_pids()
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        if int(entry.name) in ignored:
            continue
        try:
            cmd = (entry / "cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace")
        except Exception:
            continue
        if needle in cmd:
            hits.append((int(entry.name), cmd))
    return hits


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", required=True)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--helper", required=True)
    parser.add_argument("--source", required=True)
    parser.add_argument(
        "--helper-source",
        default=str(Path(__file__).resolve().parent / "array-multiwriter-evidence.go"),
        help="helper Go source used to build --helper (default: alongside this script)",
    )
    parser.add_argument("--levels", default=",".join(LEVELS))
    parser.add_argument("--cap-report", default=str(CAP_ROOT / "cap1m" / "report.json"))
    parser.add_argument("--skip-fuse", action="store_true")
    parser.add_argument("--fuse-only", action="store_true")
    args = parser.parse_args()
    if args.skip_fuse and args.fuse_only:
        raise SystemExit("--skip-fuse and --fuse-only are mutually exclusive")
    levels = [] if args.fuse_only else [x for x in args.levels.split(",") if x]
    for level in levels:
        if level not in LEVELS:
            raise SystemExit(f"unknown level {level}")
    def require_isolated(path, label):
        resolved = Path(path).resolve()
        try:
            resolved.relative_to(DISK_ROOT)
        except ValueError as exc:
            raise SystemExit(f"{label} must be under {DISK_ROOT}: {resolved}") from exc
        if resolved == CAP_ROOT or CAP_ROOT in resolved.parents:
            raise SystemExit(f"{label} must not use the active cap1m root: {resolved}")
        return resolved

    binary = require_isolated(args.binary, "binary")
    helper = require_isolated(args.helper, "helper")
    source = require_isolated(args.source, "source")
    helper_source = require_isolated(args.helper_source, "helper source")
    if not binary.is_file() or not helper.is_file():
        raise SystemExit("binary and helper must be existing files")
    if not helper_source.is_file():
        raise SystemExit(f"helper source does not exist: {helper_source}")
    try:
        helper_source.relative_to(source)
    except ValueError as exc:
        raise SystemExit(f"helper source must be inside the clean source worktree: {helper_source}") from exc
    if not source.is_dir():
        raise SystemExit(f"source worktree does not exist: {source}")
    active = active_cap_processes()
    if active:
        raise SystemExit(f"refusing to run while cap1m is active: {active[:3]}")
    cap_report = Path(args.cap_report).resolve()
    if CAP_ROOT not in cap_report.parents:
        raise SystemExit(f"cap completion report must be below {CAP_ROOT}: {cap_report}")
    if not cap_report.is_file():
        raise SystemExit(f"cap1m completion report not found: {cap_report}")
    try:
        cap_bytes = cap_report.read_bytes()
        cap_completion = json.loads(cap_bytes)
    except Exception as exc:
        raise SystemExit(f"cap1m completion report is not valid JSON: {exc}")
    if not isinstance(cap_completion, dict) or "success" not in cap_completion:
        raise SystemExit("cap1m completion report does not contain a final success flag")
    if cap_completion.get("success") is not True:
        raise SystemExit("cap1m completion report is not a successful final report")
    root = require_isolated(args.root, "run root")
    if root.exists():
        raise SystemExit(f"run root already exists: {root}")
    root.mkdir(parents=True)
    (root / "owner.json").write_text(json.dumps({
        "kind": "compactfs-raid-ec-multiwriter-eval", "created_at": utc_now(),
        "scope": "isolated disk4 array/backend processes; no cap1m resources",
    }, indent=2) + "\n")
    ev = Evidence(root, binary, helper, source, helper_source)
    runner = None
    status = 1
    try:
        runner = MatrixRunner(ev, root / "matrix")
        runner.report["source_clean_initial"] = not runner.report["source_status_initial"].strip()
        if not runner.report["source_clean_initial"]:
            raise RuntimeError(
                f"source worktree is not clean before evidence run: {runner.report['source_status_initial']}"
            )
        runner.report["cap1m_completion"] = {
            "path": str(cap_report), "bytes": len(cap_bytes),
            "sha256": hashlib.sha256(cap_bytes).hexdigest(),
            "success": bool(cap_completion.get("success")),
        }
        runner.report["runner_argv"] = [str(item) for item in [sys.executable, Path(__file__).resolve(), *sys.argv[1:]]]
        runner.report["requested_levels"] = levels
        runner.report["fuse_requested"] = not args.skip_fuse
        runner.report["filesystem"] = ev.command(["findmnt", "-T", str(root), "-n", "-o", "SOURCE,FSTYPE"],
                                                 "filesystem")["stdout"].strip()
        runner.report["host"] = {
            "uname": ev.command(["uname", "-a"], "host-uname")["stdout"].strip(),
            "nproc": ev.command(["nproc"], "host-nproc")["stdout"].strip(),
            "disk_free_bytes": ev.command(["df", "-B1", "--output=avail", str(DISK_ROOT)],
                                          "host-disk-free")["stdout"].strip().splitlines()[-1].strip(),
        }
        runner.report["helpers"] = {
            "binary_go_version_m": ev.command(["go", "version", "-m", binary], "bin-go-version-m")["stdout"],
            "helper_go_version_m": ev.command(["go", "version", "-m", helper], "helper-go-version-m")["stdout"],
        }
        runner.save()
        for level in levels:
            active = active_cap_processes()
            if active:
                raise RuntimeError(f"cap1m became active before {level}; stopping isolated matrix: {active[:3]}")
            runner.run_level(level)
        if not args.skip_fuse:
            active = active_cap_processes()
            if active:
                raise RuntimeError(f"cap1m became active before FUSE smoke: {active[:3]}")
            runner.fuse_smoke()
        runner.report["matrix"] = supported_matrix(runner.report)
        matrix_errors = validate_matrix(runner.report, levels)
        runner.report["matrix_validation"] = {
            "ok": not matrix_errors, "errors": matrix_errors,
            "levels": levels,
        }
        if matrix_errors:
            raise RuntimeError(f"matrix validation failed: {matrix_errors}")
        runner.report["run_completed_at"] = utc_now()
        status = 0
    except Exception as exc:
        traceback.print_exc()
        if runner is not None:
            runner.report["failures"].append({"error": str(exc), "traceback": traceback.format_exc()})
            runner.save()
    finally:
        if runner is not None:
            fuse_mount = (runner.report.get("fuse") or {}).get("mount")
            if fuse_mount and os.path.ismount(fuse_mount):
                ev.command(["fusermount3", "-uz", fuse_mount], "fuse-force-cleanup",
                           timeout=60, expect=None)
            pending_live = sorted(ev.launched)
            terminated = ev.terminate_all()
            runner.report["source_status_final"] = ev.command(
                ["git", "-C", source, "status", "--short"], "source-status-final")["stdout"]
            runner.report["source_head_final"] = ev.command(
                ["git", "-C", source, "rev-parse", "HEAD"], "source-head-final")["stdout"].strip()
            runner.report["source_tree_final"] = ev.command(
                ["git", "-C", source, "rev-parse", "HEAD^{tree}"], "source-tree-final")["stdout"].strip()
            runner.report["main_head_final"] = ev.command(
                ["git", "-C", "/root/compactfs", "rev-parse", "HEAD"], "main-head-final")["stdout"].strip()
            runner.report["main_tree_final"] = ev.command(
                ["git", "-C", "/root/compactfs", "rev-parse", "HEAD^{tree}"], "main-tree-final")["stdout"].strip()
            runner.report["main_tree_status_final"] = ev.command(
                ["git", "-C", "/root/compactfs", "status", "--short"], "main-status-final")["stdout"]
            runner.report["host"]["disk_free_bytes_after"] = ev.command(
                ["df", "-B1", "--output=avail", str(DISK_ROOT)], "host-disk-free-final"
            )["stdout"].strip().splitlines()[-1].strip()
            runner.report["git_diff_check"] = ev.command(
                ["git", "-C", source, "diff", "--check"], "source-diff-check", expect=None)["stdout"]
            owned_processes = processes_for_root(root)
            mounts = active_owned_mounts(runner.report, root)
            runner.report["owned_pids"] = sorted(set(ev.pids))
            runner.report["background_pids_before_cleanup"] = pending_live
            runner.report["background_terminated_during_cleanup"] = terminated
            final_digests = {
                "binary_sha256": digest_file(binary),
                "helper_sha256": digest_file(helper),
                "helper_source_sha256": digest_file(ev.helper_source),
                "orchestrator_sha256": digest_file(Path(__file__).resolve()),
            }
            expected_digests = {
                "binary_sha256": runner.report["binary_sha256"],
                "helper_sha256": runner.report["helper_sha256"],
                "helper_source_sha256": runner.report["helper_source_sha256"],
                "orchestrator_sha256": runner.report["orchestrator_sha256"],
            }
            runner.report["artifact_integrity_final"] = final_digests
            runner.report["artifacts_stable"] = final_digests == expected_digests
            final_sources = {
                relative: digest_file(source / relative)
                for relative in runner.report["source_relevant_files"]
            }
            runner.report["source_relevant_files_final"] = final_sources
            runner.report["source_files_stable"] = (
                final_sources == runner.report["source_relevant_files"]
            )
            runner.report["source_clean_final"] = not runner.report["source_status_final"].strip()
            runner.report["main_tree_clean_final"] = not runner.report["main_tree_status_final"].strip()
            runner.report["source_status_unchanged"] = (
                runner.report["source_status_initial"] == runner.report["source_status_final"]
            )
            runner.report["main_tree_status_unchanged"] = (
                runner.report["main_tree_status_initial"] == runner.report["main_tree_status_final"]
            )
            runner.report["source_head_unchanged"] = (
                runner.report["source_commit"] == runner.report["source_head_final"]
            )
            runner.report["source_tree_unchanged"] = (
                runner.report["source_tree"] == runner.report["source_tree_final"]
            )
            runner.report["main_head_unchanged"] = (
                runner.report["main_commit"] == runner.report["main_head_final"]
            )
            runner.report["main_tree_unchanged"] = (
                runner.report["main_tree"] == runner.report["main_tree_final"]
            )
            runner.report["owned_processes_alive_at_finish"] = owned_processes
            runner.report["active_mounts"] = mounts
            cap_after = active_cap_processes()
            runner.report["active_cap1m_processes_after"] = cap_after
            runner.report["cleanup_terminal"] = {
                "mounts": len(mounts), "owned_processes": len(owned_processes),
                "background_children_terminated": len(terminated),
                "active_cap1m_processes": len(cap_after),
                "data_retained_as_evidence": True,
            }
            clean = (
                not terminated and not owned_processes and not mounts and
                not cap_after and runner.report["artifacts_stable"] and
                runner.report["source_files_stable"] and
                runner.report["source_clean_final"] and
                runner.report["source_status_unchanged"] and
                runner.report["source_head_unchanged"] and
                runner.report["source_tree_unchanged"] and
                runner.report["main_tree_status_unchanged"] and
                runner.report["main_head_unchanged"] and
                runner.report["main_tree_unchanged"]
            )
            runner.report["status"] = "pass" if status == 0 and clean else "fail"
            if status != 0 or not clean:
                status = 1
            runner.save()
        ev.close()
    print(json.dumps({"status": "pass" if status == 0 else "fail",
                      "report": str(Path(runner.report["root"]) / "report.json")
                      if runner is not None else str(root / "matrix" / "report.json")},
                     sort_keys=True))
    raise SystemExit(0 if status == 0 else 1)


def active_owned_mounts(report, root):
    mounts = []
    for entry in Path("/proc/self/mountinfo").read_text(errors="replace").splitlines():
        if str(root) in entry:
            mounts.append(entry)
    return mounts


def pid_alive(pid):
    try:
        state, _ = proc_state_ppid(pid)
        return state != "Z"
    except (FileNotFoundError, ProcessLookupError, PermissionError, ValueError, IndexError):
        return False


def proc_state_ppid(pid):
    raw = Path(f"/proc/{pid}/stat").read_text()
    close = raw.rfind(")")
    if close < 0:
        raise ValueError(f"invalid /proc/{pid}/stat")
    fields = raw[close + 2:].split()
    return fields[0], int(fields[1])


def ancestor_pids():
    ancestors = set()
    pid = os.getpid()
    while pid > 1 and pid not in ancestors:
        ancestors.add(pid)
        try:
            _, pid = proc_state_ppid(pid)
        except (FileNotFoundError, ProcessLookupError, PermissionError, ValueError, IndexError):
            break
    return ancestors


def processes_for_root(root):
    hits = []
    needle = str(root)
    ignored = ancestor_pids()
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        if pid in ignored:
            continue
        try:
            cmd = (entry / "cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace")
        except Exception:
            continue
        if needle in cmd:
            hits.append({"pid": pid, "argv": cmd})
    return hits


def validate_matrix(report, levels):
    errors = []
    matrix = report.get("matrix", {})
    true_all = (
        "distinct_object_multiwriter", "same_object_competitor_fail_closed",
        "single_commit_record_after_race", "lost_member_write_fail_closed",
        "lost_primary_lock_fail_closed", "repair_delete_race_no_resurrection",
        "immutable_conditional_winner", "final_full_logical_verify",
        "same_object_racer_geometry_equal", "busy_competitor_parts_absent",
    )
    for level in levels:
        item = matrix.get(level)
        if not item:
            errors.append(f"{level}: matrix row missing")
            continue
        for key in true_all:
            if item.get(key) is not True:
                errors.append(f"{level}: {key}={item.get(key)!r}, expected True")
        if item.get("partial_stripe_in_place_shared_update") is not False:
            errors.append(
                f"{level}: partial_stripe_in_place_shared_update="
                f"{item.get('partial_stripe_in_place_shared_update')!r}, expected False"
            )
        if level == "raid0":
            expected_false = ("degraded_read_after_loss", "write_during_replacement_repair",
                              "redundancy_readback_all_objects",
                              "successful_delete_no_primary_fallback_resurrection")
            expected_none = ("unrelated_group_write_while_member_missing",
                             "failed_write_read_fails_closed",
                             "failed_write_requires_authorized_recovery",
                             "failed_delete_can_leave_primary_tombstone_visible",
                             "chunk_compression_dedup_and_lock",
                             "stale_lock_sigkill_fail_closed",
                             "stale_lock_requires_exact_fingerprint")
            for key in expected_false:
                if item.get(key) is not False:
                    errors.append(f"{level}: {key}={item.get(key)!r}, expected False")
            for key in expected_none:
                if item.get(key) is not None:
                    errors.append(f"{level}: {key}={item.get(key)!r}, expected None")
        else:
            expected_true = ("degraded_read_after_loss", "write_during_replacement_repair",
                             "failed_write_read_fails_closed",
                             "failed_write_requires_authorized_recovery",
                             "failed_delete_can_leave_primary_tombstone_visible",
                             "successful_delete_no_primary_fallback_resurrection",
                             "redundancy_readback_all_objects")
            for key in expected_true:
                if item.get(key) is not True:
                    errors.append(f"{level}: {key}={item.get(key)!r}, expected True")
            if level not in COMPRESSIBLE_LEVELS and item.get("chunk_compression_dedup_and_lock") is not None:
                errors.append(f"{level}: chunk_compression_dedup_and_lock should be None")
            if level not in ("raid5", "ec"):
                for key in ("stale_lock_sigkill_fail_closed", "stale_lock_requires_exact_fingerprint"):
                    if item.get(key) is not None:
                        errors.append(f"{level}: {key} should be None")
        if level in ("raid10", "raid50", "raid60"):
            if item.get("unrelated_group_write_while_member_missing") is not True:
                errors.append(f"{level}: unrelated_group_write_while_member_missing is not True")
        elif item.get("unrelated_group_write_while_member_missing") is not None:
            errors.append(f"{level}: unrelated_group_write_while_member_missing should be None")
        if level in COMPRESSIBLE_LEVELS:
            if item.get("chunk_compression_dedup_and_lock") is not True:
                errors.append(f"{level}: chunk_compression_dedup_and_lock is not True")
        if level in ("raid5", "ec"):
            for key in ("stale_lock_sigkill_fail_closed", "stale_lock_requires_exact_fingerprint"):
                if item.get(key) is not True:
                    errors.append(f"{level}: {key} is not True")
    return errors


def supported_matrix(report):
    matrix = {}
    for level, item in report.get("levels", {}).items():
        checks = item.get("checks", {})
        same = checks.get("same_object", {})
        loss = checks.get("loss_rebuild", {})
        redundancy = checks.get("redundancy_readback", {})
        stale = checks.get("stale_lock", {})
        write_boundary = checks.get("commit_boundary", {})
        delete_boundary = checks.get("delete_commit_boundary", {})
        delete_primary = checks.get("delete_primary_loss", {})
        chunk = checks.get("chunk_dedup_repair", {})
        matrix[level] = {
            "distinct_object_multiwriter": bool(checks.get("distinct_concurrent")),
            "same_object_competitor_fail_closed": same.get("competing_put", {}).get("class") == "busy",
            "single_commit_record_after_race": bool(same.get("representation")),
            "partial_stripe_in_place_shared_update": False,
            "partial_stripe_meaning": "not a product primitive; per-object whole-representation commit",
            "lost_member_write_fail_closed": loss.get("write", {}).get("class") == "unavailable",
            "lost_primary_lock_fail_closed": loss.get("primary_loss_write", {}).get("class") == "unavailable",
            "degraded_read_after_loss": loss.get("degraded_get", {}).get("ok", False),
            "write_during_replacement_repair": loss.get("during_write", {}).get("ok", False),
            "unrelated_group_write_while_member_missing": bool(
                loss.get("unrelated_group_write", {}).get("ok", False)
            ) if level in ("raid10", "raid50", "raid60") else None,
            "repair_delete_race_no_resurrection": (
                checks.get("repair_delete", {}).get("gone", {}).get("class") == "not_found"
            ),
            "immutable_conditional_winner": checks.get("immutable", {}).get("existing", {}).get("class") == "exists",
            **commit_boundary_properties(write_boundary, level),
            "failed_delete_can_leave_primary_tombstone_visible": (
                delete_boundary.get("read_after_failed_ack", {}).get("class") == "not_found"
                if level != "raid0" else None
            ),
            "successful_delete_no_primary_fallback_resurrection": (
                delete_primary.get("primary_loss_get", {}).get("class") == "not_found" and
                delete_primary.get("restored_get", {}).get("class") == "not_found" and
                delete_primary.get("final_get", {}).get("class") == "not_found"
                if level != "raid0" else False
            ),
            "redundancy_readback_all_objects": bool(
                redundancy.get("supported") and redundancy.get("objects")
            ),
            "chunk_compression_dedup_and_lock": (
                bool(chunk.get("winner", {}).get("ref")) and
                chunk.get("concurrent_duplicate", {}).get("class") == "busy" and
                chunk.get("duplicate_zstd", {}).get("ref", {}).get("codec") == "gzip"
                if level in COMPRESSIBLE_LEVELS else None
            ),
            "stale_lock_sigkill_fail_closed": (
                (stale.get("killed", {}).get("returncode") == -signal.SIGKILL and
                 stale.get("busy_after_sigkill", {}).get("class") == "busy")
                if level in ("raid5", "ec") else None
            ),
            "stale_lock_requires_exact_fingerprint": (
                not stale.get("wrong_fingerprint_remove", {}).get("ok", True) and
                bool(stale.get("removed", {}).get("ok")) and
                bool(stale.get("write_after_cleanup", {}).get("ok"))
                if level in ("raid5", "ec") else None
            ),
            "final_full_logical_verify": bool(checks.get("final_verify", {}).get("ok")),
            "same_object_racer_geometry_equal": bool(
                same.get("winner_geometry") == same.get("competitor_geometry")
            ),
            "busy_competitor_parts_absent": bool(
                same.get("competitor_parts_absent") and checks.get("immutable", {}).get("competitor_parts_absent")
            ),
        }
    return matrix


def commit_boundary_properties(write_boundary, level):
    """Derive fail-closed write-boundary claims from observed evidence."""
    if level == "raid0":
        return {
            "failed_write_read_fails_closed": None,
            "failed_write_requires_authorized_recovery": None,
            "failed_write_payload_visible_during_member_loss": None,
        }
    missing_member_read = write_boundary.get("read_with_missing_member", {})
    failed_read = write_boundary.get("read_after_failed_ack", {})
    final_get = write_boundary.get("final_get", {})
    return {
        "failed_write_read_fails_closed": (
            failed_read.get("class") == "unavailable" and
            "array commit records diverged" in failed_read.get("error", "")
        ),
        "failed_write_requires_authorized_recovery": (
            write_boundary.get("failed_repair", {}).get("class") == "unavailable" and
            bool(write_boundary.get("authorized_record", {}).get("ok")) and
            final_get.get("ok", False) and
            final_get.get("sha256") == write_boundary.get("new_payload", {}).get("sha256") and
            bool(write_boundary.get("unified_records_after_authorization"))
        ),
        "failed_write_payload_visible_during_member_loss": (
            bool(missing_member_read.get("ok")) and
            missing_member_read.get("sha256") == write_boundary.get("new_payload", {}).get("sha256")
        ),
    }


if __name__ == "__main__":
    main()
