#!/usr/bin/env python3
"""Verify history on isolated real FUSE volumes and measure its write cost.

Requires /dev/fuse and fusermount3. Creates only new directories under /data1;
never drops global caches or operates an existing mount/metadata database.
"""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import random
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="./bin/compactfs")
    parser.add_argument("--directory", help="New, nonexistent test directory")
    parser.add_argument("--mib", type=int, default=16)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--history-mode", choices=["backend", "journal", "both"], default="backend")
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--data", choices=["compressible", "random"], default="compressible")
    args = parser.parse_args()
    binary = Path(args.binary).resolve()
    if not binary.is_file() or not Path("/dev/fuse").exists() or not shutil.which("fusermount3"):
        parser.error("need built binary, /dev/fuse and fusermount3")
    if args.mib < 1 or args.runs < 1 or args.workers < 1:
        parser.error("mib/runs/workers must be positive")
    if args.directory:
        root = Path(args.directory).resolve()
        root.mkdir(parents=True, exist_ok=False)
    else:
        root = Path(tempfile.mkdtemp(prefix="cpfs-history-", dir="/data1"))
    (root / "owner.json").write_text(json.dumps({"kind": "compactfs-history-verification-v1"}))
    repo = Path(__file__).resolve().parent.parent
    report = {"source_commit": subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip(),
              "source_dirty": bool(subprocess.check_output(["git", "-C", str(repo), "status", "--porcelain"], text=True).strip()),
              "command": sys.argv, "binary": str(binary),
              "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(), "root": str(root),
              "filesystem": subprocess.check_output(["findmnt", "-T", str(root), "-n", "-o", "SOURCE,FSTYPE"], text=True).strip(),
              "go_version": subprocess.check_output(["go", "version"], text=True).strip(),
              "codec": "CPU gzip level 1; in-process worker", "chunk_size": 4 << 20,
              "workers": args.workers, "cache_bytes": 256 << 20, "read_cache_bytes": 0,
              "read_raw_refill": False, "history_max_versions": 512,
              "application_write_size": 256 << 10, "dataset_bytes": args.mib << 20,
              "data": args.data, "random_seed": 20261105 if args.data == "random" else None,
              "scope": f"single stream, {args.data} generated data; warm host caches, fresh volume; no general fio claim",
              "cases": []}
    print(f"WORKDIR {root}", flush=True)

    def run(arguments, success=True, timeout=120):
        result = subprocess.run([str(binary), *map(str, arguments)], capture_output=True, text=True, timeout=timeout)
        if success and result.returncode:
            raise RuntimeError(f"{arguments}: {result.stderr}\n{result.stdout}")
        return result

    def wait_owner(state):
        deadline = time.monotonic() + 30
        with (state / "metadata.db.lock").open("rb") as file:
            while True:
                try:
                    fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    fcntl.flock(file, fcntl.LOCK_UN)
                    return
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("daemon retained writer lock")
                    time.sleep(0.02)

    def write_once(file, data, offset):
        if os.pwrite(file, data, offset) != len(data):
            raise RuntimeError("short write")

    modes = ["backend", "journal"] if args.history_mode == "both" else [args.history_mode]
    cases = [("bbolt", "single", False, "backend")]
    cases += [(engine, level, True, mode) for mode in modes for engine, level in [("bbolt", "single"), ("pebble", "ec")]]
    for engine, level, history, mode in cases:
        case = root / f"{engine}-{level}-history-{history}-{mode}"
        case.mkdir()
        config, state, mount = case / "volume.toml", case / "state", case / "mnt"
        item = {"engine": engine, "level": level, "history": history, "history_mode": mode, "measurements": []}
        report["cases"].append(item)
        mounted = False
        cache = state / "cache"

        def mount_volume():
            nonlocal mounted
            run(["mount", "-c", config, "--cache", cache, "--metadata-backup=false", "--worker-mode", "local",
                 "--workers", str(args.workers), "--read-cache-bytes", "0", "--read-raw-refill=false"])
            mounted = True

        def unmount():
            nonlocal mounted
            subprocess.run(["fusermount3", "-u", str(mount)], check=True, capture_output=True)
            mounted = False
            wait_owner(state)

        try:
            command = ["new", "--yes", "-c", config, "--root", state, "--mountpoint", mount,
                       "--metadata-engine", engine, "--level", level, "--codec", "gzip", "--cache-bytes", "256MiB",
                       "--history-max-versions", "512"]
            if history:
                command += ["--history", "--history-mode", mode]
            if level == "ec":
                command += ["--data-shards", "2", "--parity-shards", "1"]
            run(command)
            mount_volume()
            # Allocate/generate all test data before starting the I/O timer.
            block = 256 << 10
            parts = []
            generator = random.Random(20261105)
            for i in range((args.mib << 20) // block):
                if args.data == "random":
                    parts.append(generator.randbytes(block))
                else:
                    pattern = f"block {i:08d}: compactfs history gzip payload\n".encode()
                    parts.append((pattern * ((block + len(pattern) - 1) // len(pattern)))[:block])
            payload = b"".join(parts)
            digest = hashlib.sha256(payload).hexdigest()
            item["sha256"] = digest
            for repetition in range(args.runs):
                target = mount / f"bench-{repetition}"
                stats_before = json.loads(run(["stat", mount, "--json"]).stdout)
                file = os.open(target, os.O_CREAT | os.O_RDWR, 0o600)
                try:
                    started = time.perf_counter()
                    for off in range(0, len(payload), block):
                        write_once(file, payload[off:off + block], off)
                    written = time.perf_counter()
                    os.fsync(file)
                    fsynced = time.perf_counter()
                    run(["sync", mount, "--timeout", "60s"])
                    drained = time.perf_counter()
                finally:
                    os.close(file)
                stats_after = json.loads(run(["stat", mount, "--json"]).stdout)
                if hashlib.sha256(target.read_bytes()).hexdigest() != digest:
                    raise RuntimeError("benchmark data corruption")
                item["measurements"].append({"write_seconds": written-started,
                    "local_fsync_seconds": fsynced-written, "backend_drain_seconds_including_cli": drained-fsynced,
                    "write_mib_s": len(payload)/(1 << 20)/(written-started),
                    "backend_complete_mib_s": len(payload)/(1 << 20)/(drained-started),
                    "core_write_operations": stats_after["write_operations"]-stats_before["write_operations"],
                    "encode_operations": stats_after["encode_operations"]-stats_before["encode_operations"],
                    "encode_bytes": stats_after["encode_bytes"]-stats_before["encode_bytes"],
                    "encode_nanos": stats_after["encode_nanos"]-stats_before["encode_nanos"],
                    "put_operations": stats_after["put_operations"]-stats_before["put_operations"],
                    "memory_after": stats_after["memory"],
                    "memory_delta": {key: stats_after["memory"][key]-stats_before["memory"][key]
                                     for key in ["total_alloc", "num_gc", "pause_total_ns"]},
                    "history_checkpoint_delta": {key: stats_after["history"][key]-stats_before["history"][key]
                                                 for key in ["checkpoints", "checkpoint_nanos", "backend_wait_nanos", "pack_nanos", "metadata_nanos", "reset_nanos"]}
                                                 if history and mode == "journal" else None})
            item["median_write_mib_s"] = statistics.median(m["write_mib_s"] for m in item["measurements"])
            item["median_backend_complete_mib_s"] = statistics.median(m["backend_complete_mib_s"] for m in item["measurements"])
            if not history:
                unmount()
                rows = json.loads(run(["history", "list", "-c", config, "--json"]).stdout)
                if rows:
                    raise RuntimeError("disabled history unexpectedly recorded versions")
                item["disabled_records"] = len(rows)
            else:
                notes = mount / "nested" / "deep" / "notes"
                notes.parent.mkdir(parents=True)
                # Incompressible original takes the raw/immutable-import path;
                # the overwrite compresses. A shared hardlink must stay intact.
                original = os.urandom(256 << 10)
                item["functional_original_sha256"] = hashlib.sha256(original).hexdigest()
                changed = b"X" * len(original)
                file = os.open(notes, os.O_CREAT | os.O_RDWR, 0o600)
                write_once(file, original, 0)
                if mode == "journal":
                    # Establish a raw immutable baseline; the next epoch must
                    # retain it through compression, unlink and cache loss.
                    run(["sync", mount, "--timeout", "60s"])
                write_once(file, changed, 0)
                os.close(file)
                blocked = run(["history", "list", "-c", config], success=False)
                if blocked.returncode == 0:
                    raise RuntimeError("maintenance bypassed mounted writer")
                os.truncate(notes, 9)
                moved = notes.with_name("moved")
                notes.rename(moved)
                moved.unlink()
                notes.parent.rmdir()
                notes.parent.parent.rmdir()
                unmount()
                rows = json.loads(run(["history", "list", "-c", config, "--path", "/nested/deep/notes", "--json"]).stdout)
                saved = next(v for v in rows if v["operation"] == "write" and v["size"] == len(original))
                detail = json.loads(run(["history", "show", "-c", config, "--version", saved["id"], "--json"]).stdout)
                if not any(ref["codec"] == "raw" for ref in detail["Entry"]["Chunks"]):
                    raise RuntimeError("functional test did not exercise raw history")
                run(["history", "restore", "-c", config, "--version", saved["id"], "--parents"])
                mount_volume()
                if notes.read_bytes() != original:
                    raise RuntimeError("overwrite/truncate/rename/unlink recovery failed")
                item["overwrite_truncate_rename_unlink_restore"] = True
                # Verify process-crash recovery of a complete write. Journal
                # mode still needs fsync for a power-loss durability promise.
                # Kill only the daemon launched for this owned config.
                file = os.open(notes, os.O_RDWR)
                write_once(file, changed, 0)
                os.close(file)
                pid = json.loads(run(["stat", mount, "--json"]).stdout)["pid"]
                if str(config).encode() not in Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0"):
                    raise RuntimeError("refuse to kill daemon not owned by this test")
                os.kill(pid, signal.SIGKILL)
                unmount()
                mount_volume()
                if notes.read_bytes() != changed:
                    raise RuntimeError("acknowledged write lost after SIGKILL")
                unmount()
                item["sigkill_acknowledged_write_survived"] = True
                backup = json.loads(run(["backup", "create", "-c", config, "--json"]).stdout)
                (state / "metadata.db").rename(case / "metadata.original")
                # Use a new empty cache: all history must depend on backend only.
                cache = case / "recovered-cache"
                run(["rebuild", "-c", config, "--volume-id", backup["volume_id"], "--json"])
                run(["history", "restore", "-c", config, "--cache", cache, "--version", saved["id"], "--replace"])
                mount_volume()
                if notes.read_bytes() != original:
                    raise RuntimeError("backend backup lost historical data")
                unmount()
                item["backup_rebuild_history_without_original_cache"] = True
                item["raw_history_survived_compressed_overwrite"] = True
                # File paths, recursive directory selection, and time rollback.
                mount_volume()
                timeline = mount / "timeline"
                (timeline / "sub").mkdir(parents=True)
                (timeline / "sub" / "doc").write_bytes(original)
                (timeline / "keep").write_bytes(b"before-cutoff")
                run(["sync", mount, "--timeout", "60s"])
                unmount()
                checkpoints = [json.loads(line) for line in run([
                    "history", "checkpoint", "/timeline", "-c", config,
                    "--cache", cache, "--label", "time-test", "--json"]).stdout.splitlines()]
                if len(checkpoints) != 4:
                    raise RuntimeError("directory checkpoint missed children")
                cutoff = checkpoints[-1]["time"]
                mount_volume()
                (timeline / "sub" / "doc").write_bytes(changed)
                (timeline / "sub" / "doc").rename(timeline / "sub" / "renamed")
                (timeline / "keep").unlink()
                (timeline / "later").write_bytes(b"created-after-cutoff")
                run(["sync", mount, "--timeout", "60s"])
                unmount()
                historical = json.loads(run(["history", "versions", "/timeline", "-c", config,
                                              "--cache", cache, "--json"]).stdout)
                if not any(v["path"] == "/timeline/sub/doc" for v in historical):
                    raise RuntimeError("recursive history missed removed/renamed file")
                command = ["history", "rollback", "/timeline", "-c", config,
                           "--cache", cache, "--at", cutoff, "--json"]
                preview = json.loads(run([*command, "--to", "/timeline-copy", "--dry-run"]).stdout)
                expected_ids = {v["path"]: v["id"] for v in checkpoints}
                if preview["completed"] or {v["path"]: v["version"] for v in preview["items"]} != expected_ids:
                    raise RuntimeError("time preview selected wrong versions")
                copied = json.loads(run([*command, "--to", "/timeline-copy"]).stdout)
                restored = json.loads(run([*command, "--replace"]).stdout)
                if copied["completed"] != 4 or restored["completed"] != 4:
                    raise RuntimeError("time rollback did not complete all selected paths")
                cache = case / "time-rollback-fresh-cache"
                mount_volume()
                for directory in [timeline, mount / "timeline-copy"]:
                    if (directory / "sub" / "doc").read_bytes() != original or (directory / "keep").read_bytes() != b"before-cutoff":
                        raise RuntimeError("time rollback bytes differ with fresh cache")
                if (timeline / "later").read_bytes() != b"created-after-cutoff" or (timeline / "sub" / "renamed").read_bytes() != changed:
                    raise RuntimeError("time rollback changed unselected paths")
                unmount()
                item["path_time_rollback"] = {"cutoff": cutoff, "selected_ids": expected_ids,
                    "recursive_deleted_paths": True, "dry_run": True,
                    "restored_paths": restored["completed"], "copy_paths": copied["completed"],
                    "fresh_cache_sha256_verified": True, "new_and_renamed_paths_preserved": True}
                item["history_stats"] = json.loads(run(["history", "status", "-c", config, "--json"]).stdout)
            item["passed"] = True
            print(json.dumps({k:v for k,v in item.items() if k != "measurements"}), flush=True)
        except Exception as error:
            item["passed"], item["error"] = False, str(error)
            raise
        finally:
            try:
                if mounted and os.path.ismount(mount):
                    unmount()
            finally:
                (root / "result.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
