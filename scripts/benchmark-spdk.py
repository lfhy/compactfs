#!/usr/bin/env python3
"""Compare fio/libaio and SPDK AIO on a newly owned regular file, never a raw disk.

SPDK always runs with --no-pci --no-huge. This measures kernel-backed file AIO,
not SPDK's native NVMe driver, compactfs, object durability, or FUSE throughput.
"""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import signal
import statistics
import subprocess
import sys
import tempfile
import time


def capture(command):
    return subprocess.check_output(command, text=True).strip()


def run(command, root, name, timeout, target=None):
    log = root / (name + ".log")
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    started = time.monotonic()
    direct = None
    with log.open("w") as output:
        proc = subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT,
                                cwd=root, start_new_session=True)
        try:
            while proc.poll() is None:
                if time.monotonic() - started > timeout:
                    raise TimeoutError(f"{name} exceeded {timeout}s")
                if target is not None and direct is None:
                    try:
                        for fd in Path(f"/proc/{proc.pid}/fd").iterdir():
                            if fd.resolve() != target:
                                continue
                            info = Path(f"/proc/{proc.pid}/fdinfo/{fd.name}").read_text()
                            flags = int(re.search(r"^flags:\s+(\d+)", info, re.M)[1], 8)
                            direct = bool(flags & os.O_DIRECT)
                    except (OSError, TypeError):
                        pass
                time.sleep(0.05)
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGTERM)
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait()
    elapsed = time.monotonic() - started
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    result = {"name": name, "command": command, "log": str(log),
              "returncode": proc.returncode, "elapsed_seconds": elapsed,
              "process_cpu_seconds": after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime,
              "observed_o_direct": direct}
    result["process_cpu_percent"] = result["process_cpu_seconds"] / elapsed * 100
    (root / (name + ".command.json")).write_text(json.dumps(result, indent=2) + "\n")
    if proc.returncode:
        raise RuntimeError(f"{name}: exit {proc.returncode}; see {log}")
    return result, log.read_text()


def fio_metrics(output, direction):
    job = json.loads(output)["jobs"][0]
    if job["error"]:
        raise RuntimeError(f"fio I/O error {job['error']}")
    stat = job[direction]
    latency = stat["clat_ns"]
    percentiles = latency.get("percentile", {})
    total = stat["lat_ns"]
    total_percentiles = total.get("percentile", {})
    return {"mib_per_second": stat["bw_bytes"] / 2**20, "iops": stat["iops"],
            "completion_latency_us": latency["mean"] / 1000,
            "p50_us": percentiles.get("50.000000", 0) / 1000,
            "p95_us": percentiles.get("95.000000", 0) / 1000,
            "p99_us": percentiles.get("99.000000", 0) / 1000,
            "io_bytes": stat["io_bytes"], "job_cpu_percent": job["usr_cpu"] + job["sys_cpu"],
            "total_latency_us": total["mean"] / 1000,
            "total_p50_us": total_percentiles.get("50.000000", 0) / 1000,
            "total_p95_us": total_percentiles.get("95.000000", 0) / 1000,
            "total_p99_us": total_percentiles.get("99.000000", 0) / 1000,
            "latency_basis": "p50/p95/p99 are fio CLAT; total_p* include submission"}


def spdk_metrics(output):
    match = re.search(r"^\s*Total\s*:\s*([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)", output, re.M)
    if match is None:
        raise RuntimeError("missing bdevperf Total row")
    iops, mib, failures, timeouts, mean = map(float, match.groups())
    if failures or timeouts:
        raise RuntimeError("bdevperf reported failed or timed-out I/O")
    percentiles = {float(p): float(v) for p, v in re.findall(r"([\d.]+)%\s*:\s*([\d.]+)us", output)}
    return {"mib_per_second": mib, "iops": iops, "completion_latency_us": mean,
            "p50_us": percentiles.get(50), "p95_us": percentiles.get(95),
            "p99_us": percentiles.get(99), "failures_per_second": failures,
            "timeouts_per_second": timeouts, "latency_basis": "SPDK bdev histogram; includes bdev submission"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spdk-tree", required=True, type=Path)
    parser.add_argument("--directory", type=Path, help="New nonexistent results directory")
    parser.add_argument("--cpu", type=int, required=True, help="One CPU near the test file's NVMe")
    parser.add_argument("--gib", type=int, default=16)
    parser.add_argument("--seconds", type=int, default=15)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--patterns", nargs="+", choices=["write", "read", "randwrite", "randread"],
                        default=["write", "read", "randwrite", "randread"])
    args = parser.parse_args()
    tree = args.spdk_tree.resolve()
    binary = tree / "build/examples/bdevperf"
    if not binary.is_file() or args.cpu not in os.sched_getaffinity(0):
        parser.error("need built bdevperf and an allowed CPU")
    if min(args.gib, args.seconds, args.runs) < 1:
        parser.error("gib/seconds/runs must be positive")
    root = args.directory.absolute() if args.directory else Path(tempfile.mkdtemp(prefix="cpfs-spdk-bench-", dir="/data1"))
    if args.directory:
        root.mkdir(parents=True, exist_ok=False)
    (root / "owner.json").write_text(json.dumps({"kind": "compactfs-spdk-file-benchmark-v1"}))
    target = root / "data.bin"
    # Exclusive creation and no user-supplied device/config: all writes stay here.
    with target.open("xb") as f:
        os.posix_fallocate(f.fileno(), 0, args.gib * 2**30)
        os.fsync(f.fileno())
    config = root / "aio.json"
    config.write_text(json.dumps({"subsystems": [{"subsystem": "bdev", "config": [
        {"method": "bdev_aio_create", "params": {"name": "Aio0", "filename": str(target), "block_size": 4096}}
    ]}]}))
    report = {"started_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
              "command": sys.argv, "root": str(root), "file_bytes": args.gib * 2**30,
              "cpu": args.cpu, "seconds": args.seconds, "runs": args.runs,
              "spdk_commit": capture(["git", "-C", str(tree), "rev-parse", "HEAD"]),
              "spdk_dirty": bool(capture(["git", "-C", str(tree), "status", "--porcelain"])),
              "bdevperf_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
              "runner_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
              "fio_version": capture(["fio", "--version"]), "kernel": capture(["uname", "-r"]),
              "filesystem": capture(["findmnt", "-T", str(root), "-n", "-o", "SOURCE,FSTYPE,OPTIONS"]),
              "iommu_groups": len(list(Path("/sys/kernel/iommu_groups").glob("*"))),
              "io_uring_disabled": Path("/proc/sys/kernel/io_uring_disabled").read_text().strip(),
              "hugepages_total": re.search(r"^HugePages_Total:\s+(\d+)", Path("/proc/meminfo").read_text(), re.M)[1],
              "boundary": "direct file block I/O; no per-object publish/fsync; kernel NVMe driver retained",
              "cases": []}
    fio_base = ["fio", "--name=file", f"--filename={target}", f"--size={args.gib}G",
                "--allow_file_create=0", "--ioengine=libaio", "--direct=1", "--numjobs=1",
                f"--cpus_allowed={args.cpu}", "--group_reporting=1", "--output-format=json",
                "--randrepeat=1", "--norandommap=1", "--percentile_list=50:95:99", "--verify_state_save=0",
                "--clat_percentiles=1", "--lat_percentiles=1"]
    spdk_base = [str(binary), "--no-pci", "--no-huge", "-s", "1024", "-m", hex(1 << args.cpu),
                 "--num-trace-entries", "0", "--no-rpc-server", "-c", str(config), "-T", "Aio0", "-l"]

    def save():
        (root / "report.json").write_text(json.dumps(report, indent=2) + "\n")

    print(root, flush=True)
    try:
        result, output = run(fio_base + ["--rw=write", "--bs=1M", "--iodepth=32", "--verify=crc32c",
                            "--do_verify=1", "--verify_fatal=1", "--end_fsync=1"], root, "fio-initialize-verify", 600)
        result["verified"] = json.loads(output)["jobs"][0]["error"] == 0
        if not result["verified"]:
            raise RuntimeError("fio verification failed")
        report["fio_verification"] = result
        result, output = run(spdk_base + ["-q", "8", "-o", "65536", "-w", "verify", "-t", "3"],
                             root, "spdk-verify", 60, target)
        result.update(spdk_metrics(output))
        report["spdk_verification"] = result
        workloads = [("write", 2**20, 32), ("read", 2**20, 32), ("randwrite", 4096, 128), ("randread", 4096, 128)]
        workloads = [workload for workload in workloads if workload[0] in args.patterns]
        for pattern, block_size, depth in workloads:
            for repeat in range(args.runs):
                engines = ["fio-libaio", "fio-libaio-poll", "spdk-aio"]
                if repeat % 2:
                    engines.reverse()
                for engine in engines:
                    name = f"{pattern}-{engine}-{repeat + 1}"
                    if engine.startswith("fio-"):
                        command = fio_base + [f"--rw={pattern}", f"--bs={block_size}", f"--iodepth={depth}",
                                              "--time_based=1", f"--runtime={args.seconds}"]
                        if engine == "fio-libaio-poll":
                            command += ["--iodepth_batch_complete_min=0", f"--iodepth_batch_complete_max={depth}",
                                        "--userspace_reap=1"]
                    else:
                        command = spdk_base + ["-q", str(depth), "-o", str(block_size), "-w", pattern,
                                               "-t", str(args.seconds)]
                    result, output = run(command, root, name, args.seconds + 60, target if engine == "spdk-aio" else None)
                    result.update(engine=engine, pattern=pattern, block_size=block_size, queue_depth=depth, repeat=repeat + 1)
                    result.update(fio_metrics(output, "read" if "read" in pattern else "write")
                                  if engine.startswith("fio-") else spdk_metrics(output))
                    if engine == "spdk-aio" and result["observed_o_direct"] is not True:
                        raise RuntimeError("could not confirm O_DIRECT on the SPDK data file")
                    report["cases"].append(result)
                    save()
                    print(f"{name}: {result['mib_per_second']:.2f} MiB/s {result['iops']:.0f} IOPS", flush=True)
        report["summary"] = []
        for pattern, block_size, depth in workloads:
            for engine in ["fio-libaio", "fio-libaio-poll", "spdk-aio"]:
                cases = [c for c in report["cases"] if c["engine"] == engine and c["pattern"] == pattern]
                row = {"engine": engine, "pattern": pattern, "block_size": block_size, "queue_depth": depth}
                for key in ["mib_per_second", "iops", "completion_latency_us", "p50_us", "p95_us", "p99_us", "process_cpu_percent"]:
                    row[key] = statistics.median(c[key] for c in cases)
                if engine.startswith("fio-"):
                    for key in ["job_cpu_percent", "total_latency_us", "total_p50_us", "total_p95_us", "total_p99_us"]:
                        row[key] = statistics.median(c[key] for c in cases)
                report["summary"].append(row)
    except BaseException as error:
        report["error"] = str(error)
        raise
    finally:
        save()


if __name__ == "__main__":
    main()
