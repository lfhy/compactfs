#!/usr/bin/env python3
"""Verify new/setup, daemon mounts and RAID recovery in a fresh owned directory.

Functional verification only: all local member directories may share a disk.
No mkfs of a block device and no global page-cache eviction is performed.
"""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="./bin/compactfs")
    parser.add_argument("--directory", help="New, nonexistent directory; default: /data1/cpfs-arrays-*")
    parser.add_argument("--levels", default="single,raid0,raid1,raid5,raid6,raid10,raid50,raid60,ec")
    args = parser.parse_args()
    binary = Path(args.binary).resolve()
    if not binary.is_file() or not Path("/dev/fuse").exists() or not shutil.which("fusermount3"):
        parser.error("need built compactfs, /dev/fuse and fusermount3")
    if args.directory:
        root = Path(args.directory).resolve()
        root.mkdir(parents=True, exist_ok=False)
    else:
        root = Path(tempfile.mkdtemp(prefix="cpfs-arrays-", dir="/data1"))
    (root / "owner.json").write_text(json.dumps({"kind": "compactfs-array-verification-v1"}))
    print(f"WORKDIR {root}", flush=True)
    repo = Path(__file__).resolve().parent.parent
    version = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    # One incompressible fixed chunk, one compressible chunk, plus a tail.
    payload = os.urandom(4 << 20) + b"compactfs-array!" * ((4 << 20) // 15) + b"tail"
    digest = hashlib.sha256(payload).hexdigest()
    results = []
    report = {"source_commit": version, "root": str(root), "binary": str(binary),
              "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
              "filesystem": subprocess.check_output(["findmnt", "-T", str(root), "-n", "-o", "SOURCE,FSTYPE"], text=True).strip(),
              "dataset_bytes": len(payload), "sha256": digest, "codec": "gzip",
              "scope": "functional; local members share /data1; no throughput claim", "cases": results}

    def run(arguments, timeout=90, success=True):
        result = subprocess.run([str(binary), *map(str, arguments)], capture_output=True, text=True, timeout=timeout)
        if success and result.returncode:
            raise RuntimeError(f"{arguments}: {result.stderr}\n{result.stdout}")
        return result

    def wait_owner(state):
        # fusermount can return before the daemon has completed final backup.
        deadline = time.monotonic() + 30
        with (state / "metadata.db.lock").open("rb") as lock:
            while True:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    fcntl.flock(lock, fcntl.LOCK_UN)
                    return
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"daemon did not release {state}")
                    time.sleep(0.03)

    for level in args.levels.split(","):
        directory = root / level
        directory.mkdir()
        config, state, mount = directory / "volume.toml", directory / "state", directory / "mnt"
        started = time.monotonic()
        item = {"level": level, "healthy_read": False, "lost_members": [],
                "degraded_read": None, "repaired_objects": None, "metadata_rebuild": False}
        mounted = False
        try:
            run(["new", "--yes", "-c", config, "--root", state, "--mountpoint", mount,
                 "--level", level, "--cache-bytes", "128MiB"])
            run(["mount", "-c", config, "--workers", "2"])
            mounted = True
            target = mount / "multi" / "level" / "payload"
            target.parent.mkdir(parents=True)
            with target.open("wb") as file:
                file.write(payload)
                file.flush()
                os.fsync(file.fileno())
            run(["sync", mount, "--timeout", "60s"])
            assert hashlib.sha256(target.read_bytes()).hexdigest() == digest
            item["healthy_read"] = True
            stats = json.loads(run(["stat", mount, "--json"]).stdout)
            item["encoded_bytes"] = stats["backend_put_bytes"]
            if level == "raid1":
                duplicate = run(["mount", "-c", config], success=False)
                assert duplicate.returncode != 0, "duplicate daemon mount falsely reported success"
                item["duplicate_mount_rejected"] = True
            subprocess.run(["fusermount3", "-u", str(mount)], check=True, capture_output=True)
            mounted = False
            wait_owner(state)
            volume_id = json.loads(run(["format", "-c", config, "--json"]).stdout)["volume_id"]
            if level not in ("single", "raid0"):
                # Lose whole member namespaces, including superblocks, up to
                # each group's tolerance; grouped levels lose members in all groups.
                lost = {"raid1": [0], "raid5": [0], "raid6": [0, 1],
                        "raid10": [0, 2], "raid50": [0, 3],
                        "raid60": [0, 1, 4, 5], "ec": [0, 1]}[level]
                for index in lost:
                    member = state / "members" / f"member-{index + 1:02d}"
                    member.rename(directory / f"failed-member-{index + 1:02d}")
                    item["lost_members"].append(index)
                run(["mount", "-c", config, "--cache", directory / "degraded-cache",
                     "--metadata-backup=false", "--read-cache-bytes", "0", "--read-raw-refill=false"])
                mounted = True
                assert hashlib.sha256(target.read_bytes()).hexdigest() == digest
                item["degraded_read"] = True
                subprocess.run(["fusermount3", "-u", str(mount)], check=True, capture_output=True)
                mounted = False
                wait_owner(state)
                repaired = json.loads(run(["array", "repair", "-c", config, "--all", "--json"]).stdout)
                item["repaired_objects"] = repaired["repaired"]

            # Recover the local DB solely from backend backups after repairing
            # redundancy. Retain the original DB rather than deleting it.
            (state / "metadata.db").rename(directory / "metadata.original")
            run(["rebuild", "-c", config, "--volume-id", volume_id, "--json"])
            item["metadata_rebuild"] = True
            run(["mount", "-c", config, "--cache", directory / "recovered-cache",
                 "--read-cache-bytes", "0", "--read-raw-refill=false"])
            mounted = True
            assert hashlib.sha256(target.read_bytes()).hexdigest() == digest
            with (mount / "after-recovery").open("wb") as file:
                file.write(b"new write after full recovery\n" * 1000)
                file.flush()
                os.fsync(file.fileno())
            run(["sync", mount, "--timeout", "60s"])
            subprocess.run(["fusermount3", "-u", str(mount)], check=True, capture_output=True)
            mounted = False
            wait_owner(state)
            item["elapsed_seconds"] = round(time.monotonic() - started, 3)
            item["passed"] = True
            results.append(item)
            (root / "result.json").write_text(json.dumps(report, indent=2) + "\n")
            print(json.dumps(item), flush=True)
        finally:
            if mounted:
                subprocess.run(["fusermount3", "-u", str(mount)], capture_output=True)
                wait_owner(state)
    print(f"PASS {len(results)} layouts; report: {root / 'result.json'}", flush=True)


if __name__ == "__main__":
    main()
