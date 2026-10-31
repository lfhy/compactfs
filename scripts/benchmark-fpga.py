#!/usr/bin/env python3
"""Compare explicit independent FPGA cores with fio/CRC on isolated /data1 paths."""

import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--worker-binary", type=Path)
    parser.add_argument("--parent", type=Path, default=Path("/data1"))
    parser.add_argument("--size-mib", type=int, default=10240)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--cores", default="1,4")
    parser.add_argument("--keep-data", action="store_true", help="retain verified backend and cache files")
    args = parser.parse_args()
    try:
        cores = [int(value) for value in args.cores.split(",")]
    except ValueError:
        parser.error("cores must be comma-separated integers")
    if not cores or any(core < 1 or core > 4 for core in cores):
        parser.error("cores must be between 1 and 4; verify the loaded shell first")
    if args.size_mib < 4 or args.size_mib % 4 or args.repeats < 1:
        parser.error("size must be a positive multiple of 4 MiB; repeats must be positive")
    binary = args.binary.resolve(strict=True)
    worker = args.worker_binary.resolve(strict=True) if args.worker_binary else None
    scripts = Path(__file__).resolve().parent
    spec = importlib.util.spec_from_file_location("benchmark_sdk", scripts / "benchmark-sdk.py")
    bench = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(bench)
    root = Path(tempfile.mkdtemp(prefix="compactfs-fpga-", dir=args.parent.resolve(strict=True)))
    report = {"directory": str(root), "size_bytes": args.size_mib << 20, "runs": [], "pass": False,
              "cache_state": "fresh compactfs paths; Linux page cache retained", "keep_data": args.keep_data}
    for name, path in (("mount", binary), ("worker", worker)):
        if path:
            report[name] = {"binary": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
            (root / (name + "-build-info.txt")).write_text(
                bench.run(["go", "version", "-m", str(path)], capture_output=True).stdout)
    bench.save(root / "results.json", report)
    for repeat in range(1, args.repeats + 1):
        for core_count in cores:
            directory = Path(tempfile.mkdtemp(prefix=f"r{repeat}-cores{core_count}-", dir=root))
            extra = [f"--fpga-cores={core_count}", "--worker-concurrency=4",
                     "--worker-max-procs=" + ("4" if core_count == 1 else "8")]
            if worker:
                extra.append("--worker-binary=" + str(worker))
            row = {"repeat": repeat, "cores": core_count, "directory": str(directory)}
            mount = bench.Mount(binary, directory, "fpga", "deflate", "local", extra)
            try:
                row["write"] = bench.fio_phase(mount, mount.mountpoint / "data-50.bin",
                                               directory / "write" / "fio.json", "write", args.size_mib, 50, 0)
                row["read"] = bench.fio_phase(mount, mount.mountpoint / "data-50.bin",
                                              directory / "read" / "fio.json", "read", args.size_mib, 50, 0)
                row["stats"] = mount.stats()
            finally:
                mount.close()
            log = directory / "backend-read.log"
            command = ["python3", str(scripts / "benchmark-read.py"), "--binary", str(binary),
                       "--source", str(directory), "--parent", str(root), "--modes", "disabled",
                       "--size-mib", str(args.size_mib)]
            if worker:
                command.append("--mount-arg=--worker-binary=" + str(worker))
            with log.open("w") as output:
                subprocess.run(command, stdout=output, stderr=output, check=True, timeout=900)
            last_line = log.read_text().strip().splitlines()[-1]
            if not last_line.startswith("PASS "):
                raise RuntimeError("backend verification did not finish: " + str(log))
            result = json.loads(Path(last_line[5:]).read_text())
            row["backend_read"] = result["results"][0]
            report["runs"].append(row)
            bench.save(root / "results.json", report)
            if not args.keep_data:
                reader = Path(row["backend_read"]["directory"])
                for owner, name in ((directory, "cache"), (reader, "cache"), (directory, "backend")):
                    assert owner.resolve().is_relative_to(root) and not os.path.ismount(owner / "mnt")
                    shutil.rmtree(owner / name)
    report["pass"] = True
    bench.save(root / "results.json", report)
    print("PASS", root / "results.json", flush=True)


if __name__ == "__main__":
    main()
