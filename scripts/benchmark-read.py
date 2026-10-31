#!/usr/bin/env python3
"""Read a closed benchmark fixture through fresh compactfs caches on /data1.

The source must contain backend/ and a clean, closed metadata.log, with all
chunks committed. Each mount copies metadata and uses new empty SSD/RAM
caches; backend objects are shared read-only. OS page cache is not dropped.
"""

import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import shutil
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--parent", type=Path, default=Path("/data1"))
    parser.add_argument("--file", default="data-50.bin")
    parser.add_argument("--size-mib", type=int, default=10240)
    parser.add_argument("--compress", type=int, default=50)
    parser.add_argument("--modes", default="local,disabled")
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--mount-arg", action="append", default=[], help="extra mount argument; use --mount-arg=--flag=value")
    args = parser.parse_args()
    if args.repeat < 1 or args.size_mib < 1 or Path(args.file).name != args.file:
        parser.error("repeat and size must be positive; file must be a basename")
    modes = args.modes.split(",")
    if any(mode not in ("local", "disabled") for mode in modes):
        parser.error("modes must contain local and/or disabled")
    binary, source = args.binary.resolve(), args.source.resolve()
    if not (source / "backend").is_dir() or not (source / "metadata.log").is_file():
        parser.error("source must contain backend/ and closed metadata.log")
    spec = importlib.util.spec_from_file_location("benchmark_sdk", Path(__file__).with_name("benchmark-sdk.py"))
    bench = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(bench)
    root = Path(tempfile.mkdtemp(prefix="compactfs-cold-read-", dir=args.parent.resolve()))
    summary = {"directory": str(root), "source": str(source), "binary": str(binary),
               "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
               "size_bytes": args.size_mib << 20, "file": args.file,
               "cache_state": "new empty compactfs SSD and decoded caches; OS page cache retained",
               "results": []}
    for repeat in range(args.repeat):
        for mode in modes:
            directory = root / (str(repeat + 1) + "-" + mode)
            directory.mkdir()
            (directory / "backend").symlink_to(source / "backend", target_is_directory=True)
            shutil.copy2(source / "metadata.log", directory / "metadata.log")
            mount = bench.Mount(binary, directory, "gzip", "deflate", mode, args.mount_arg)
            try:
                result = bench.fio_phase(mount, mount.mountpoint / args.file,
                                         directory / "compress-50" / "read.json",
                                         "read", args.size_mib, args.compress, 0)
                result["read_cache"] = mount.stats().get("read_cache")
            finally:
                mount.close()
            summary["results"].append({"repeat": repeat + 1, "mode": mode, "result": result,
                                       "directory": str(directory)})
            bench.save(root / "summary.json", summary)
    print("PASS", root / "summary.json", flush=True)


if __name__ == "__main__":
    main()
