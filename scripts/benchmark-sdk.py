#!/usr/bin/env python3
"""Run isolated fio/CRC and mdtest benchmarks on /data1; retain raw evidence."""

import argparse
import datetime
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time


def run(command, **kwargs):
    return subprocess.run(command, check=True, text=True, **kwargs)


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def process_usage(pid):
    try:
        root = Path("/proc") / str(pid)
        fields = (root / "stat").read_text().split(") ", 1)[1].split()
        status = dict(line.split(":", 1) for line in (root / "status").read_text().splitlines() if ":" in line)
        return {"cpu_seconds": (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK"),
                "peak_rss_kib": int(status["VmHWM"].split()[0])}
    except (OSError, KeyError):
        return {}


class Mount:
    def __init__(self, binary, directory, codec, check, writeback_mode="auto", mount_args=()):
        self.binary, self.directory = binary, directory
        self.mountpoint = directory / "mnt"
        self.mountpoint.mkdir(parents=True, exist_ok=True)
        (directory / "config.toml").write_text("")
        self.log = (directory / "mount.log").open("w")
        command = [str(binary), "mount", "--foreground", "--config", str(directory / "config.toml"),
                   "--backend", str(directory / "backend"), "--metadata", str(directory / "metadata.db"),
                   "--cache", str(directory / "cache"), "--cache-bytes", "32GiB", "--codec", codec,
                   "--chunk-size", "4MiB", "--workers", "8", "--write-queue", "128",
                   "--worker-mode", "auto", "--worker-max-procs", "4", "--worker-concurrency", "4",
                   "--worker-check", check,
                   str(self.mountpoint)]
        if writeback_mode == "disabled":
            command[-1:-1] = ["--writeback=false"]
        elif writeback_mode in ("local", "backend"):
            command[-1:-1] = ["--writeback=true", "--sync-mode", writeback_mode]
        command[-1:-1] = list(mount_args)
        save(directory / "mount-command.json", command)
        self.process = subprocess.Popen(command, stdout=self.log, stderr=self.log)
        try:
            deadline = time.monotonic() + 15
            while not os.path.ismount(self.mountpoint):
                if self.process.poll() is not None:
                    raise RuntimeError("mount failed: " + str(directory / "mount.log"))
                if time.monotonic() >= deadline:
                    raise TimeoutError("mount startup")
                time.sleep(0.05)
            self.worker_pid = self.stats().get("codec_worker", {}).get("pid")
        except BaseException:
            self.close()
            raise

    def stats(self):
        return json.loads(run([str(self.binary), "stat", "--json", str(self.mountpoint)],
                              capture_output=True, timeout=8).stdout)

    def usage(self):
        usage = {"fuse": process_usage(self.process.pid)}
        if self.worker_pid:
            usage["worker"] = process_usage(self.worker_pid)
        return usage

    def close(self):
        try:
            if os.path.ismount(self.mountpoint):
                run(["fusermount3", "-u", str(self.mountpoint)], timeout=15)
            if self.process.poll() is None:
                try:
                    self.process.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    self.process.terminate()
                    self.process.wait(timeout=15)
            if self.process.returncode != 0:
                raise RuntimeError("mount shutdown failed: " + str(self.process.returncode))
        finally:
            self.log.close()

    def quota(self):
        # Open the metadata engine only after the mount has closed it.
        return json.loads(run([str(self.binary), "quota", "show", "--config", str(self.directory / "config.toml"),
                               "--backend", str(self.directory / "backend"), "--metadata", str(self.directory / "metadata.db"),
                               "--cache", str(self.directory / "cache"), "--json"],
                              capture_output=True, timeout=30).stdout)


def fio_phase(mount, filename, output, mode, size_mib, compress, random_seconds):
    output.parent.mkdir(parents=True, exist_ok=True)
    before = mount.stats() if mount else {}
    usage_before = mount.usage() if mount else {}
    command = ["fio", "--name=" + mode, "--filename=" + str(filename), "--size=" + str(size_mib) + "M",
               "--ioengine=libaio", "--direct=1", "--numjobs=1", "--group_reporting=1", "--thread=1",
               "--randrepeat=1", "--randseed=20261031", "--refill_buffers=1", "--scramble_buffers=1",
               "--buffer_compress_percentage=" + str(compress), "--buffer_compress_chunk=4096",
               "--verify_state_save=0", "--verify_state_load=0", "--eta=never", "--output-format=json",
               "--aux-path=" + str(output.parent), "--output=" + str(output)]
    if mode == "randread":
        command += ["--rw=randread", "--bs=4k", "--iodepth=64", "--time_based=1",
                    "--runtime=" + str(random_seconds), "--allow_file_create=0"]
    else:
        command += ["--bs=1m", "--iodepth=32", "--verify=crc32c", "--verify_interval=1m", "--verify_fatal=1"]
        if mode == "write":
            command += ["--rw=write", "--do_verify=0", "--end_fsync=1"]
        else:
            command += ["--rw=read", "--verify_only=1", "--do_verify=1", "--allow_file_create=0"]
    save(output.with_suffix(".command.json"), command)
    print("START", output.parent.parent.name, output.parent.name, mode, flush=True)
    started = time.monotonic()
    with output.with_suffix(".stderr").open("w") as errors:
        run(command, stdout=errors, stderr=errors, timeout=900)
    wall = time.monotonic() - started
    report = json.loads(output.read_text())
    assert all(job["error"] == 0 for job in report["jobs"]), report
    job = report["jobs"][0]
    io = job["write" if mode == "write" else "read"]
    if mode != "randread":
        assert io["io_bytes"] == size_mib * (1 << 20), (mode, io["io_bytes"])
    after = mount.stats() if mount else {}
    usage_after = mount.usage() if mount else {}
    at_fsync, usage_at_fsync = after, usage_after
    drain_seconds = 0
    if mount and mode == "write" and after.get("writeback"):
        drain_started = time.monotonic()
        after = json.loads(run([str(mount.binary), "sync", "--json", "--timeout", "10m", str(mount.mountpoint)],
                               capture_output=True, timeout=610).stdout)
        drain_seconds = time.monotonic() - drain_started
        usage_after = mount.usage()
        assert after["writeback"]["dirty_bytes"] == 0, after
    save(output.with_suffix(".stats.json"), {"before": before, "after": after,
                                           "at_fsync": at_fsync, "processes_at_fsync": usage_at_fsync,
                                           "processes_before": usage_before, "processes_after": usage_after})
    if mount:
        assert after["queue_pending_jobs"] == 0, after
        assert after["queue_errors"] == 0 and after.get("last_error", "") == "", after
        for counter in ("encode_errors", "decode_errors", "backend_put_errors", "backend_get_errors"):
            assert after[counter] == 0, (counter, after[counter])
        assert after.get("codec_worker", {}).get("cpu_fallbacks", 0) == 0, after.get("codec_worker")
        assert after.get("raw_errors", 0) == 0, after
        assert after.get("raw_pending_jobs", 0) == 0, after
    result = {"fio_mib_s": io["bw_bytes"] / (1 << 20), "iops": io["iops"], "bytes": io["io_bytes"],
              "fio_runtime_seconds": io["runtime"] / 1000, "wall_seconds": wall,
              "wall_mib_s": io["io_bytes"] / wall / (1 << 20),
              "completion_p99_ms": io.get("clat_ns", {}).get("percentile", {}).get("99.000000", 0) / 1e6,
              "fio_user_cpu_percent": job["usr_cpu"], "fio_system_cpu_percent": job["sys_cpu"]}
    if mount:
        delta = {key: value - before.get(key, 0) for key, value in after.items()
                 if isinstance(value, int) and key not in ("pid", "uptime_nanos")}
        result["stats_delta"] = delta
        result["worker"] = after.get("codec_worker", {})
        result["queue_pending_jobs"] = after["queue_pending_jobs"]
        result["cpu_seconds"] = {name: usage_after[name].get("cpu_seconds", 0) - usage_before[name].get("cpu_seconds", 0)
                                 for name in usage_after}
        result["peak_rss_kib"] = {name: value.get("peak_rss_kib", 0) for name, value in usage_after.items()}
        if mode == "write":
            result["sync_mode"] = at_fsync.get("sync_mode", "backend")
            result["pending_at_fsync"] = at_fsync["queue_pending_jobs"]
            result["dirty_bytes_at_fsync"] = at_fsync.get("writeback", {}).get("dirty_bytes", 0)
            result["backend_drain_seconds"] = drain_seconds
            result["write_and_backend_seconds"] = wall + drain_seconds
            result["write_and_backend_mib_s"] = size_mib / (wall + drain_seconds)
            assert delta["put_bytes"] == size_mib * (1 << 20), "unexpected input size in benchmark"
            assert delta["backend_put_operations"] == size_mib // 4, "unexpected deduplication in benchmark"
            result["stored_fraction"] = delta["backend_put_bytes"] / delta["put_bytes"]
            result["fsync_seconds"] = delta["fsync_nanos"] / 1e9
            prediction = after.get("codec_worker", {}).get("prediction", {})
            previous = before.get("codec_worker", {}).get("prediction", {})
            result["prediction_delta"] = {key: prediction.get(key, 0) - previous.get(key, 0)
                                          for key in ("checks", "raw_bytes", "sample_bytes", "nanos", "skipped_chunks", "skipped_bytes", "errors")}
            if after["codec_name"] == "raw":
                assert not after.get("codec_worker"), "uncompressed mount unexpectedly started a worker"
                assert delta["encode_operations"] == 0 and delta["encode_bytes"] == 0, "uncompressed mount ran an encoder"
                assert result["stored_fraction"] == 1, "new uncompressed data was not stored raw"
    print("DONE", output.parent.parent.name, output.parent.name, mode, round(result["fio_mib_s"], 2), "MiB/s; wall", round(wall, 3), "s", flush=True)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path(__file__).resolve().parents[1] / "bin/compactfs")
    parser.add_argument("--parent", type=Path, default=Path("/data1"))
    parser.add_argument("--size-mib", type=int, default=10240)
    parser.add_argument("--random-read-seconds", type=int, default=10)
    parser.add_argument("--targets", default="raw,cpu,fpga", help="comma-separated: raw (bare file), none (compactfs without compression), cpu, fpga")
    parser.add_argument("--check", choices=("none", "deflate", "entropy"), default="deflate")
    parser.add_argument("--mdtest", type=Path)
    parser.add_argument("--writeback-mode", choices=("auto", "disabled", "local", "backend"), default="auto")
    args = parser.parse_args()
    assert args.size_mib > 0 and args.size_mib % 4 == 0
    targets = args.targets.split(",")
    assert all(target in ("raw", "none", "cpu", "fpga") for target in targets)
    binary = args.binary.resolve(strict=True)
    build_info = run(["go", "version", "-m", str(binary)], capture_output=True).stdout
    sdk = "unknown"
    for line in build_info.splitlines():
        fields = line.split()
        if len(fields) >= 3 and fields[:2] == ["dep", "github.com/lfhy/fpga-gzip"]:
            sdk = fields[2]
    base = Path(tempfile.mkdtemp(prefix="compactfs-sdk-" + sdk + "-" + datetime.datetime.now().strftime("%Y%m%d-%H%M%S-"), dir=args.parent))
    summary = {"output_directory": str(base), "size_bytes": args.size_mib * (1 << 20), "sdk": sdk,
               "worker_check": args.check,
               "writeback_mode": args.writeback_mode,
               "fio_version": run(["fio", "--version"], capture_output=True).stdout.strip(),
               "kernel": os.uname().release, "logical_cpus": os.cpu_count(),
               "gomaxprocs_environment": os.environ.get("GOMAXPROCS", ""), "targets": {}}
    (base / "build-info.txt").write_text(build_info)
    for name in ("srcversion", "parameters/poll_mode"):
        source = Path("/sys/module/xdma") / name
        if source.exists():
            summary["xdma_" + name.replace("/", "_")] = source.read_text().strip()
    (base / "storage.txt").write_text(run(["findmnt", "-T", str(base)], capture_output=True).stdout)
    sampler = sampler_log = None
    if shutil.which("iostat"):
        sampler_log = (base / "iostat.txt").open("w")
        sampler = subprocess.Popen(["iostat", "-x", "-m", "-t", "1"], stdout=sampler_log, stderr=sampler_log)
    print("RESULT DIRECTORY", base, flush=True)
    mount = None
    try:
        for target in targets:
            directory = base / target
            directory.mkdir()
            mount = Mount(binary, directory, {"cpu": "gzip", "fpga": "fpga", "none": "none"}[target], args.check, args.writeback_mode) if target != "raw" else None
            destination = mount.mountpoint if mount else directory / "files"
            destination.mkdir(exist_ok=True)
            results = {}
            summary["targets"][target] = results
            for compress in (0, 50):
                case = directory / ("compress-" + str(compress))
                filename = destination / ("data-" + str(compress) + ".bin")
                results[str(compress)] = {}
                modes = ("write", "read", "randread") if args.random_read_seconds > 0 else ("write", "read")
                for mode in modes:
                    result = fio_phase(mount, filename, case / (mode + ".json"), mode,
                                       args.size_mib, compress, args.random_read_seconds)
                    results[str(compress)][mode] = result
                    save(base / "summary.json", summary)
            if args.mdtest:
                command = [str(args.mdtest.resolve()), "-a", "POSIX", "-d", str(destination / "mdtest"),
                           "-n", "1000", "-i", "3", "-P", "-u"]
                save(directory / "mdtest-command.json", command)
                with (directory / "mdtest.txt").open("w") as output:
                    run(command, stdout=output, stderr=output, timeout=120)
                results["mdtest_output"] = str(directory / "mdtest.txt")
            if mount:
                results["final_stats"] = mount.stats()
                (directory / "error-log.jsonl").write_text(run([str(binary), "log", "--errors", "--json", str(destination)],
                                                              capture_output=True, timeout=8).stdout)
                mount.close()
                results["quota"] = mount.quota()
                mount = None
            save(base / "summary.json", summary)
        summary["pass"] = True
        save(base / "summary.json", summary)
        print("PASS", base / "summary.json", flush=True)
    finally:
        try:
            if mount:
                mount.close()
        finally:
            if sampler:
                sampler.terminate()
                sampler.wait(timeout=5)
                sampler_log.close()


if __name__ == "__main__":
    main()
