#!/usr/bin/env python3
"""Benchmark new NBD volumes on /data1; never format a pre-existing device."""
import argparse
import datetime
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import tempfile
import time


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def run(args, timeout=900):
    p = subprocess.Popen([str(a) for a in args], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        stdout, stderr = p.communicate(timeout=timeout)
    except BaseException:
        p.terminate()
        try:
            p.communicate(timeout=15)
        except subprocess.TimeoutExpired:
            p.kill()
            p.communicate()
        raise
    if p.returncode:
        raise RuntimeError(f"{args}: {p.returncode}\n{stdout[-2500:]}\n{stderr[-2500:]}")
    return stdout


def chunk_bytes(value):
    match = re.fullmatch(r"(\d+)(B|KiB|MiB|GiB)", value)
    if match is None:
        raise ValueError("chunk requires an integer and B/KiB/MiB/GiB")
    return int(match[1]) * {"B": 1, "KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30}[match[2]]


class Volume:
    def __init__(self, binary, worker, directory, codec, chunk, cache=True):
        self.binary, self.directory = binary, directory

        self.chunk_bytes = chunk_bytes(chunk)
        self.codec = codec
        self.alias = Path("/dev/cpblk-bench-" + str(os.getpid()))
        self.mountpoint = directory / "mnt"
        self.mountpoint.mkdir(exist_ok=True)
        assert not os.path.lexists(self.alias), self.alias
        config = directory / "empty.toml"
        config.write_text("")
        args = [binary, "blk", "--config", config, "--backend", directory / "backend",
                "--metadata", directory / "metadata.log", "--cache", str(directory / "cache") if cache else "",
                "--cache-bytes", "32GiB", "--size", "32GiB", "--codec", codec,
                "--chunk-size", chunk, "--workers", "8", "--write-queue", "128",
                "--worker-check", "none", "--worker-concurrency", "4",
                "--worker-max-procs", "8" if codec == "fpga" else "4",
                "--sync-mode", "local", "--unix", directory / "nbd.sock", "--device", self.alias]
        if codec == "fpga":
            args += ["--fpga-cores", "4", "--worker-binary", worker]
        if not cache:
            args += ["--read-only"]
        self.label = "writable" if cache else "backend-only"
        save(directory / (self.label + "-command.json"), [str(a) for a in args])
        with (directory / (self.label + ".log")).open("ab") as log:
            self.process = subprocess.Popen([str(a) for a in args], stdout=log, stderr=log)
        try:
            for _ in range(1000):
                if self.process.poll() is not None:
                    raise RuntimeError((directory / (self.label + ".log")).read_text()[-3000:])
                if self.alias.exists():
                    self.backing = self.alias.resolve()
                    self.worker_pid = self.stats().get("codec_worker", {}).get("pid")
                    return
                time.sleep(.02)
            raise RuntimeError("automatic device startup timed out")
        except BaseException:
            self.close()
            raise

    def stats(self):
        return json.loads(run([self.binary, "stat", "--json", self.directory], timeout=15))

    def usage(self):
        result = {"daemon": bench.process_usage(self.process.pid)}
        if self.worker_pid:
            result["worker"] = bench.process_usage(self.worker_pid)
        return result

    def drain(self):
        return json.loads(run([self.binary, "sync", "--json", "--timeout", "10m", self.directory], timeout=610))

    def mount(self, readonly=False):
        args = ["mount"] + (["-o", "ro,noload"] if readonly else [])
        run(args + [self.alias, self.mountpoint])

    def close(self):
        if os.path.ismount(self.mountpoint):
            run(["umount", self.mountpoint], timeout=120)
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
            self.process.wait(timeout=180)
        assert self.process.returncode == 0, "block daemon shutdown failed"
        assert not os.path.lexists(self.alias), "owned device alias survived shutdown"


def check_stats(stats):
    for key in ("encode_errors", "decode_errors", "backend_put_errors", "backend_get_errors", "raw_errors", "queue_errors"):
        assert stats.get(key, 0) == 0, (key, stats.get(key))
    assert not stats.get("last_error"), stats.get("last_error")
    assert stats.get("codec_worker", {}).get("cpu_fallbacks", 0) == 0, "FPGA CPU fallback"


def phase(volume, filename, output, mode, size_mib, seconds=10, offset=0):
    output.parent.mkdir(parents=True, exist_ok=True)
    before = volume.stats() if volume else {}
    usage_before = volume.usage() if volume else {}
    args = ["fio", "--name=" + mode, "--filename=" + str(filename), "--size=" + str(size_mib) + "M",
            "--ioengine=libaio", "--direct=1", "--numjobs=1", "--thread=1", "--group_reporting=1",
            "--randrepeat=1", "--randseed=20261102", "--refill_buffers=1", "--scramble_buffers=1",
            "--buffer_compress_percentage=50", "--buffer_compress_chunk=4096",
            "--verify_state_save=0", "--verify_state_load=0", "--eta=never", "--output-format=json",
            "--aux-path=" + str(output.parent), "--output=" + str(output), "--offset=" + str(offset)]
    if mode == "randread":
        args += ["--rw=randread", "--bs=4k", "--iodepth=64", "--time_based=1", "--runtime=" + str(seconds), "--allow_file_create=0"]
    else:
        # Unique offset-bearing headers in every 4 KiB prevent fio's repeated
        # compressible regions becoming identical 64 KiB storage chunks.
        args += ["--bs=1m", "--iodepth=32", "--verify=crc32c", "--verify_interval=4k", "--verify_fatal=1"]
        args += ["--rw=write", "--do_verify=0", "--end_fsync=1"] if mode == "write" else ["--rw=read", "--verify_only=1", "--do_verify=1", "--allow_file_create=0"]
    save(output.with_suffix(".command.json"), args)
    print("START", output.parent.parent.name, output.parent.name, mode, flush=True)
    start = time.monotonic()
    run(args)
    fio_wall = time.monotonic() - start
    job = json.loads(output.read_text())["jobs"][0]
    assert job["error"] == 0
    io = job["write" if mode == "write" else "read"]
    if mode != "randread":
        assert io["io_bytes"] == size_mib * (1 << 20), (mode, io["io_bytes"])
    at_fsync = volume.stats() if volume else {}
    drain_start = time.monotonic()
    after = volume.drain() if volume and mode == "write" else at_fsync
    total_wall = time.monotonic() - start
    drain_wall = time.monotonic() - drain_start if volume and mode == "write" else 0
    usage_after = volume.usage() if volume else {}
    result = {"mib_s": io["bw_bytes"] / (1 << 20), "iops": io["iops"], "bytes": io["io_bytes"],
              "fio_runtime_seconds": io["runtime"] / 1000, "fio_wall_seconds": fio_wall,
              "p99_completion_ms": io.get("clat_ns", {}).get("percentile", {}).get("99.000000", 0) / 1e6}
    if volume:
        check_stats(after)
        result["daemon_worker_cpu_seconds"] = {key: usage_after[key].get("cpu_seconds", 0) - usage_before[key].get("cpu_seconds", 0) for key in usage_after}
        result["peak_rss_kib"] = {key: value.get("peak_rss_kib", 0) for key, value in usage_after.items()}
        result["counter_delta"] = {key: value - before.get(key, 0) for key, value in after.items() if isinstance(value, int)}
        if mode == "write":
            result.update(backend_drain_seconds=drain_wall, total_write_backend_seconds=total_wall,
                          total_write_backend_mib_s=size_mib / total_wall,
                          dirty_bytes_at_fsync=at_fsync.get("writeback", {}).get("dirty_bytes", 0),
                          pending_at_fsync=at_fsync.get("queue_pending_jobs", 0))
            assert after.get("queue_pending_jobs", 0) == 0
            assert after.get("writeback", {}).get("dirty_bytes", 0) == 0
            if filename == volume.alias:
                delta = result["counter_delta"]
                assert delta["put_bytes"] == size_mib << 20, "raw benchmark input was incomplete"
                chunks = (size_mib << 20) // volume.chunk_bytes
                assert delta["backend_put_operations"] == chunks, "unexpected deduplication in raw benchmark"
                if volume.codec == "none":
                    assert delta["encode_operations"] == 0 and delta["backend_put_bytes"] == size_mib << 20
                else:
                    assert delta["encode_operations"] == chunks and delta["encode_bytes"] == size_mib << 20
        save(output.with_suffix(".stats.json"), {"before": before, "at_fsync": at_fsync, "after": after,
                                                "usage_before": usage_before, "usage_after": usage_after})
    print("DONE", output.parent.parent.name, output.parent.name, mode, round(result["mib_s"], 2), "MiB/s", flush=True)
    return result


def main():
    global bench
    spec = importlib.util.spec_from_file_location("bench", Path(__file__).with_name("benchmark-sdk.py"))
    bench = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(bench)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path(__file__).resolve().parents[1] / "bin/compactfs")
    parser.add_argument("--worker-binary", type=Path, default=Path(__file__).resolve().parents[1] / "bin/compactfs-fpga-worker")
    parser.add_argument("--parent", type=Path, default=Path("/data1"))
    parser.add_argument("--size-mib", type=int, default=10240)
    parser.add_argument("--chunks", default="64KiB,4MiB")
    parser.add_argument("--codecs", default="none,gzip,fpga")
    parser.add_argument("--random-seconds", type=int, default=10)
    parser.add_argument("--mdtest", type=Path)
    parser.add_argument("--keep-data", action="store_true")
    args = parser.parse_args()
    if os.geteuid() != 0 or args.size_mib < 4 or args.size_mib > 24576 or args.size_mib % 4:
        parser.error("root and 4..24576 MiB (multiple of 4) are required")
    codecs, chunks = args.codecs.split(","), args.chunks.split(",")
    if len(set(codecs)) != len(codecs) or not set(codecs) <= {"none", "gzip", "fpga"}:
        parser.error("codecs must be distinct none/gzip/fpga entries")
    try:
        sizes = [chunk_bytes(chunk) for chunk in chunks]
        if len(set(chunks)) != len(chunks) or any(n < 512 or n > 64 << 20 or n % 512 or (args.size_mib << 20) % n for n in sizes):
            raise ValueError("chunks must divide the data size, be aligned to 512 and not exceed 64 MiB")
    except ValueError as error:
        parser.error(str(error))
    if args.random_seconds < 1:
        parser.error("random-seconds must be positive")
    binary = args.binary.resolve(strict=True)
    worker = args.worker_binary.resolve(strict="fpga" in codecs)
    root = Path(tempfile.mkdtemp(prefix="compactfs-blk-perf-" + datetime.datetime.now().strftime("%Y%m%d-%H%M%S-"), dir=args.parent))
    report = {"directory": str(root), "size_bytes": args.size_mib << 20, "cases": [], "pass": False,
              "fio": run(["fio", "--version"]).strip(), "kernel": os.uname().release,
              "cache_state": "retained host page cache; raw-hot and new-process backend-only reported separately",
              "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
              "worker_sha256": hashlib.sha256(worker.read_bytes()).hexdigest() if worker.exists() else None,
              "logical_cpus": os.cpu_count(), "gomaxprocs_environment": os.environ.get("GOMAXPROCS", ""),
              "parameters": {"codecs": args.codecs, "chunks": args.chunks, "fpga_cores": 4, "prediction": "none"}}
    save(root / "summary.json", report)
    (root / "build-info.txt").write_text(run(["go", "version", "-m", binary]))
    if worker.exists():
        (root / "worker-build-info.txt").write_text(run(["go", "version", "-m", worker]))
    (root / "storage.txt").write_text(run(["findmnt", "-T", root]))
    print("RESULT DIRECTORY", root, flush=True)
    sampler = None
    if shutil.which("iostat"):
        with (root / "iostat.txt").open("w") as output:
            sampler = subprocess.Popen(["iostat", "-x", "-m", "-t", "1"], stdout=output, stderr=output)
    volume = None
    try:
        bare = root / "bare"
        bare.mkdir()
        filename = bare / "data.bin"
        report["bare"] = {}
        for mode in ("write", "read", "randread"):
            report["bare"][mode] = phase(None, filename, bare / mode / "fio.json", mode, args.size_mib, args.random_seconds)
        if not args.keep_data:
            filename.unlink()
        save(root / "summary.json", report)
        for chunk in args.chunks.split(","):
            for codec in args.codecs.split(","):
                directory = root / (codec + "-" + chunk)
                directory.mkdir()
                row = {"codec": codec, "chunk": chunk, "directory": str(directory)}
                report["cases"].append(row)
                volume = Volume(binary, worker, directory, codec, chunk)
                row["raw"] = {}
                for mode in ("write", "read", "randread"):
                    row["raw"][mode] = phase(volume, volume.alias, directory / "raw" / mode / "fio.json", mode, args.size_mib, args.random_seconds, 64 << 20)
                volume.close()
                volume = Volume(binary, worker, directory, "none" if codec == "none" else "gzip", chunk, cache=False)
                row["raw"]["backend_read"] = phase(volume, volume.alias, directory / "raw" / "backend-read" / "fio.json", "read", args.size_mib, offset=64 << 20)
                volume.close()
                volume = Volume(binary, worker, directory, codec, chunk)
                # Only this process's newly created export is formatted, after
                # its raw block data has already passed both read validations.
                run(["mkfs.ext4", "-F", "-q", "-E", "lazy_itable_init=0,lazy_journal_init=0", volume.alias])
                volume.drain()
                volume.mount()
                row["ext4"] = {}
                filename = volume.mountpoint / "data.bin"
                for mode in ("write", "read", "randread"):
                    row["ext4"][mode] = phase(volume, filename, directory / "ext4" / mode / "fio.json", mode, args.size_mib, args.random_seconds)
                if args.mdtest:
                    command = [args.mdtest.resolve(), "-a", "POSIX", "-d", volume.mountpoint / "mdtest", "-n", "1000", "-i", "3", "-P", "-u"]
                    (directory / "mdtest.txt").write_text(run(command, timeout=180))
                    volume.drain()
                row["final_stats"] = volume.stats()
                check_stats(row["final_stats"])
                volume.close()
                volume = Volume(binary, worker, directory, "none" if codec == "none" else "gzip", chunk, cache=False)
                volume.mount(readonly=True)
                row["ext4"]["backend_read"] = phase(volume, volume.mountpoint / "data.bin", directory / "ext4" / "backend-read" / "fio.json", "read", args.size_mib)
                volume.close()
                volume = None
                row["pass"] = True
                save(root / "summary.json", report)
                if not args.keep_data:
                    for name in ("cache", "backend"):
                        shutil.rmtree(directory / name)
        report["pass"] = True
        save(root / "summary.json", report)
        print("PASS", root / "summary.json", flush=True)
    finally:
        try:
            if volume:
                volume.close()
        finally:
            if sampler:
                sampler.terminate()
                sampler.wait(timeout=10)
            save(root / "summary.json", report)


if __name__ == "__main__":
    main()
