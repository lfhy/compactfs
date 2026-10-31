#!/usr/bin/env python3
"""Verify local fsync with a stopped codec, SIGKILL replay, and backend-only CRC reads."""

import argparse
from importlib.machinery import SourceFileLoader
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile

bench = SourceFileLoader("benchmark_sdk", str(Path(__file__).with_name("benchmark-sdk.py"))).load_module()


def fio(binary, mount, root, size_mib, mode):
    output = root / (mode + ".json")
    command = ["fio", "--name=" + mode, "--filename=" + str(mount.mountpoint / "data.bin"),
               "--size=" + str(size_mib) + "M", "--bs=1m", "--ioengine=libaio", "--direct=1", "--iodepth=32",
               "--verify=crc32c", "--verify_interval=1m", "--verify_fatal=1", "--verify_state_save=0",
               "--verify_state_load=0", "--refill_buffers=1", "--buffer_compress_percentage=50",
               "--buffer_compress_chunk=4096", "--output-format=json", "--output=" + str(output),
               "--aux-path=" + str(root)]
    if mode == "write":
        command += ["--rw=write", "--do_verify=0", "--end_fsync=1"]
    else:
        command += ["--rw=read", "--verify_only=1", "--do_verify=1", "--allow_file_create=0"]
    bench.save(output.with_suffix(".command.json"), command)
    subprocess.run(command, check=True, stdout=subprocess.DEVNULL, stderr=(root / (mode + ".stderr")).open("w"), timeout=120)
    result = json.loads(output.read_text())
    assert all(job["error"] == 0 for job in result["jobs"]), result
    io = result["jobs"][0]["write" if mode == "write" else "read"]
    assert io["io_bytes"] == size_mib * (1 << 20), io
    return {"bytes": io["io_bytes"], "mib_s": io["bw_bytes"] / (1 << 20)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path(__file__).resolve().parents[1] / "bin/compactfs")
    parser.add_argument("--parent", type=Path, default=Path("/data1"))
    parser.add_argument("--size-mib", type=int, default=256)
    parser.add_argument("--codec", choices=("gzip", "fpga"), default="gzip")
    args = parser.parse_args()
    assert args.size_mib > 0 and args.size_mib % 4 == 0
    binary = args.binary.resolve(strict=True)
    root = Path(tempfile.mkdtemp(prefix="compactfs-writeback-recovery-", dir=args.parent))
    report = {"directory": str(root), "codec": args.codec}
    mount, stopped_pid = None, None
    try:
        mount = bench.Mount(binary, root, args.codec, "deflate", "local")
        stopped_pid = mount.worker_pid
        os.kill(stopped_pid, signal.SIGSTOP)
        report["write"] = fio(binary, mount, root, args.size_mib, "write")
        report["before_kill"] = mount.stats()
        assert report["before_kill"]["raw_pending_jobs"] == 0
        assert report["before_kill"]["writeback"]["dirty_bytes"] == args.size_mib * (1 << 20)
        assert report["before_kill"]["queue_pending_jobs"] > 0
        bench.save(root / "before-kill.json", report)
        mount.process.kill()
        mount.process.wait(timeout=10)
        os.kill(stopped_pid, signal.SIGKILL)
        stopped_pid = None
        if os.path.ismount(mount.mountpoint):
            subprocess.run(["fusermount3", "-uz", str(mount.mountpoint)], check=True, timeout=10)
        mount.log.close()
        mount = None
        (root / "mount.log").rename(root / "mount-killed.log")

        mount = bench.Mount(binary, root, args.codec, "deflate", "local")
        report["recovered"] = mount.stats()
        report["after_sync"] = json.loads(subprocess.run([str(binary), "sync", "--json", str(mount.mountpoint)],
                                                         check=True, capture_output=True, text=True, timeout=120).stdout)
        assert report["after_sync"]["queue_pending_jobs"] == 0
        assert report["after_sync"]["writeback"]["dirty_bytes"] == 0
        report["cached_read"] = fio(binary, mount, root, args.size_mib, "read")
        mount.close()
        mount = None
        (root / "mount.log").rename(root / "mount-recovered.log")
        (root / "read.json").rename(root / "cached-read.json")

        # Disabling raw writeback makes every read use encoded backend objects.
        mount = bench.Mount(binary, root, args.codec, "deflate", "disabled")
        report["backend_only_read"] = fio(binary, mount, root, args.size_mib, "read")
        report["backend_only_stats"] = mount.stats()
        assert report["backend_only_stats"]["backend_get_bytes"] > 0
        assert report["backend_only_stats"]["decode_errors"] == 0
        mount.close()
        mount = None
        report["pass"] = True
        bench.save(root / "results.json", report)
        print("PASS", root / "results.json", flush=True)
    finally:
        if stopped_pid:
            try:
                os.kill(stopped_pid, signal.SIGCONT)
            except ProcessLookupError:
                pass
        if mount:
            mount.close()


if __name__ == "__main__":
    main()
