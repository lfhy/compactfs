#!/usr/bin/env python3
"""Profile uncompressed writes, count disk bytes, unlink clean cache, verify backend CRC."""

import argparse
import concurrent.futures
import hashlib
import importlib.util
import os
from pathlib import Path
import shutil
import tempfile
import time

spec = importlib.util.spec_from_file_location("benchmark_sdk", Path(__file__).with_name("benchmark-sdk.py"))
bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)


def process_io(pid):
    return {key: int(value) for key, value in
            (line.split(":", 1) for line in (Path("/proc") / str(pid) / "io").read_text().splitlines())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path(__file__).resolve().parents[1] / "bin/compactfs")
    parser.add_argument("--parent", type=Path, default=Path("/data1"))
    parser.add_argument("--size-mib", type=int, default=10240)
    parser.add_argument("--profile-seconds", type=int, default=8)
    args = parser.parse_args()
    assert args.size_mib > 0 and args.size_mib % 4 == 0
    assert 1 <= args.profile_seconds <= 60
    binary = args.binary.resolve(strict=True)
    root = Path(tempfile.mkdtemp(prefix="compactfs-cache-profile-", dir=args.parent)).resolve()
    print("RESULT DIRECTORY", root, flush=True)
    shutil.copy2(binary, root / binary.name)
    (root / "build-info.txt").write_text(bench.run(["go", "version", "-m", str(binary)], capture_output=True).stdout)
    device = bench.run(["findmnt", "-n", "-o", "MAJ:MIN", "-T", str(root)], capture_output=True).stdout.strip()
    disk_stats = Path("/sys/dev/block") / device / "stat"
    mount, executor = None, None
    try:
        mount = bench.Mount(binary, root, "none", "deflate", "local")
        digest = hashlib.sha256(str(mount.mountpoint).encode()).hexdigest()[:24]
        socket = Path.home() / ".compactfs/run" / ("c-" + digest + ".sock")
        if len(str(socket)) >= 108:
            socket = Path(tempfile.gettempdir()) / ("compactfs-" + digest + ".sock")

        def curl(endpoint, output):
            bench.run(["curl", "-sS", "--max-time", str(args.profile_seconds + 15),
                       "--unix-socket", str(socket), "http://compactfs" + endpoint, "-o", str(output)])

        def stacks():
            time.sleep(1)
            curl("/goroutines", root / "goroutines.txt")

        executor = concurrent.futures.ThreadPoolExecutor(max_workers=2)
        cpu = executor.submit(curl, "/debug/pprof/profile?seconds=" + str(args.profile_seconds), root / "cpu.pprof")
        stack = executor.submit(stacks)
        before_disk = int(disk_stats.read_text().split()[6])
        before_io = process_io(mount.process.pid)
        write = bench.fio_phase(mount, mount.mountpoint / "data.bin", root / "write.json",
                                "write", args.size_mib, 50, 0)
        after_disk = int(disk_stats.read_text().split()[6])
        after_io = process_io(mount.process.pid)
        cpu.result()
        stack.result()
        with (root / "cpu-top.txt").open("w") as output:
            bench.run(["go", "tool", "pprof", "-top", "-nodecount=20", str(binary), str(root / "cpu.pprof")], stdout=output)
        report = {"directory": str(root), "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
                  "size_bytes": args.size_mib * (1 << 20), "device_major_minor": device,
                  "write": write, "disk_written_bytes": (after_disk - before_disk) * 512,
                  "process_written_bytes": after_io["write_bytes"] - before_io["write_bytes"]}
        mount.close()
        mount = None
        (root / "mount.log").rename(root / "mount-write.log")
        (root / "mount-command.json").rename(root / "mount-write-command.json")

        # The explicit sync in fio_phase has drained all dirty refs. Unlink
        # clean cache names only within this isolated test directory, then
        # read backend objects to prove their independent lifetime and bytes.
        removed, removed_bytes, shared = 0, 0, 0
        for path in (root / "cache/writeback").glob("*/*"):
            if not path.is_file() or len(path.name) != 32:
                continue
            key = path.name
            target = root / "backend/chunks/xxh3-128" / key[:2] / key[2:4] / key
            if os.path.samefile(path, target):
                shared += 1
            removed_bytes += path.stat().st_size
            path.unlink()
            removed += 1
        assert removed_bytes == report["size_bytes"], (removed_bytes, report["size_bytes"])
        assert removed == args.size_mib // 4, removed
        report["clean_cache_unlinked"] = {"chunks": removed, "bytes": removed_bytes, "shared_inodes": shared}
        mount = bench.Mount(binary, root, "none", "deflate", "disabled")
        read = bench.fio_phase(mount, mount.mountpoint / "data.bin", root / "backend-read/read.json",
                               "read", args.size_mib, 50, 0)
        assert read["stats_delta"]["backend_get_bytes"] == report["size_bytes"], read
        assert read["stats_delta"]["decode_operations"] == 0, read
        report["backend_read"] = read
        mount.close()
        mount = None
        report["pass"] = True
        bench.save(root / "results.json", report)
        print("PASS", root / "results.json", "write MiB/s", round(write["fio_mib_s"], 2),
              "disk/input", round(report["disk_written_bytes"] / report["size_bytes"], 3), flush=True)
    finally:
        if executor:
            executor.shutdown()
        if mount:
            mount.close()


if __name__ == "__main__":
    main()
