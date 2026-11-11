#!/usr/bin/env python3
"""Run isolated append/sync replays; defaults are functional smoke sizes."""

import argparse
import hashlib
import itertools
import json
import pathlib
import signal
import subprocess
import tempfile
import time


MODES = ("native", "core-local", "core-array", "fuse-local", "fuse-array")


def choices(value, allowed):
    values = value.split(",")
    if not values or len(set(values)) != len(values) or any(v not in allowed for v in values):
        raise argparse.ArgumentTypeError("choose unique comma-separated values from " + ",".join(allowed))
    return values


def positive(value):
    n = int(value)
    if n < 1:
        raise argparse.ArgumentTypeError("must be positive")
    return n


def sync_groups(value):
    try:
        groups = [positive(v) for v in value.split(",")]
    except ValueError as err:
        raise argparse.ArgumentTypeError("expected positive comma-separated integers") from err
    if len(set(groups)) != len(groups):
        raise argparse.ArgumentTypeError("duplicate sync groups")
    return groups


def write_json(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")
    temporary.replace(path)


def summarize(report):
    phase = report["benchmark"]
    before, after = phase["before"], phase["after"]
    cpu = sum(after["rusage"][k] - before["rusage"][k] for k in ("user_seconds", "system_seconds"))
    result = {key: phase[key] for key in ("wall_seconds", "wall_user_mib_s", "user_bytes", "payload_bytes", "dat_bytes", "idx_bytes", "verified")}
    result["process_cpu_seconds"] = cpu
    result["wall_payload_mib_s"] = phase["payload_bytes"] / 2**20 / phase["wall_seconds"]
    result["process_cpu_seconds_per_user_gib"] = cpu / (phase["user_bytes"] / 2**30)
    result["process_allocated_bytes"] = after["go_memory"]["total_alloc"] - before["go_memory"]["total_alloc"]
    result["latency"] = {k: {n: v for n, v in values.items() if n != "samples_ns"} for k, values in phase["latency"].items()}
    if "core_after" in phase:
        previous, current = phase["core_before"], phase["core_after"]
        keys = ("write_operations", "write_bytes", "queue_submitted_jobs", "queue_completed_jobs",
                "chunk_put_operations", "chunk_put_bytes", "backend_stat_operations", "backend_put_operations",
                "backend_put_bytes", "backend_put_nanos", "backend_get_operations", "backend_get_bytes", "backend_get_nanos")
        result["core_delta"] = {k: current[k] - previous[k] for k in keys}
        result["backend_put_bytes_per_user_byte"] = result["core_delta"]["backend_put_bytes"] / phase["user_bytes"]
    return result


def run(args):
    binary = args.binary.resolve(strict=True)
    digest = hashlib.sha256(binary.read_bytes()).hexdigest()
    parents = [p.resolve(strict=True) for p in args.member_parent]
    if len(set(parents)) != len(parents):
        raise ValueError("member parents must be distinct")
    if any(not p.is_dir() for p in parents):
        raise ValueError("member parents must be directories")
    if any(mode.endswith("array") for mode in args.modes) and parents and len(parents) < 2:
        raise ValueError("array mode needs at least two member parents")
    root = pathlib.Path(tempfile.mkdtemp(prefix="compactfs-io-diagnosis-", dir=args.root.resolve(strict=True)))
    # Only fresh descendants are passed to the Go tool. Existing parent contents
    # are never inspected, reused, deleted or treated as an existing volume.
    member_roots = []
    for index, parent in enumerate(parents):
        child = parent / (root.name + "-member" + str(index))
        child.mkdir(mode=0o700)
        write_json(child / "owner.json", {"task_root": str(root), "kind": "compactfs-io-diagnosis-v1"})
        member_roots.append(child)
    if not member_roots:
        for index in range(5):
            child = root / ("member" + str(index))
            child.mkdir()
            member_roots.append(child)
    spool_root = root / "spools"
    if args.spool_parent:
        spool_root = args.spool_parent.resolve(strict=True) / (root.name + "-spools")
    spool_root.mkdir(mode=0o700)
    cases_root = root / "cases"
    cases_root.mkdir()
    matrix = {"tool": "compactfs-io-diagnosis-v1", "completed": False, "label": args.label,
              "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
              "binary": str(binary), "binary_sha256": digest,
              "parameters": {k: str(v) if isinstance(v, pathlib.Path) else [str(x) for x in v] if k == "member_parent" else v for k, v in vars(args).items()},
              "limits": "Shared host; no cache eviction. Smoke timings are not sustained performance. CPU includes caller and in-process FUSE daemon. Core backend bytes exclude Array record/spool/physical I/O. Stage sums overlap across workers.",
              "cases": []}
    print(root, flush=True)
    write_json(root / "matrix.json", matrix)
    try:
        for round_index in range(args.rounds):
            cases = list(itertools.product(args.modes, args.layouts, args.sync_batches))
            # Alternate complete order between rounds, keeping matched seeds and
            # fresh stores so previous rounds cannot turn writes into dedup hits.
            if round_index % 2:
                cases.reverse()
            for mode, layout, sync in cases:
                name = f"r{round_index + 1}-{mode}-{layout}-sync{sync}"
                output = cases_root / name
                capacity = args.batch_mib * (args.records + (layout == "needle"))
                command = [str(binary), "--mode", mode, "--output", str(output),
                           "--workers", str(args.workers), "--files", str(args.files),
                           "--file-mib", str(capacity), "--batch-mib", str(args.batch_mib),
                           "--block-kib", str(args.block_kib), "--sync-batches", str(sync),
                           "--seed", str(args.seed + round_index), "--spool", str(spool_root / name)]
                if layout == "needle":
                    command += ["--file-header", "8", "--record-overhead", "40"]
                selected = member_roots if mode.endswith("array") else member_roots[:1]
                for member in selected:
                    command += ["--member", str(member / name)]
                case = {"name": name, "round": round_index + 1, "mode": mode, "layout": layout,
                        "sync_batches": sync, "argv": command, "report": str(output / "report.json"), "completed": False}
                matrix["cases"].append(case)
                write_json(root / "matrix.json", matrix)
                with (root / (name + ".log")).open("w") as log:
                    with subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT) as process:
                        try:
                            exit_code = process.wait()
                        except BaseException:
                            if process.poll() is None:
                                process.send_signal(signal.SIGINT)
                            process.wait()  # Let the owned tool unmount and close storage.
                            raise
                case["exit_code"] = exit_code
                if exit_code:
                    raise RuntimeError(f"{name}: replay exited {exit_code}; see case log")
                report = json.loads((output / "report.json").read_text())
                if not report["completed"] or not report["benchmark"]["verified"] or report["binary_sha256"] != digest:
                    raise RuntimeError(f"{name}: missing completion, verification or matching binary hash")
                if report["trace"]["Records"] != args.records:
                    raise RuntimeError(f"{name}: actual record count differs from requested count")
                case["summary"] = summarize(report)
                case["completed"] = True
                write_json(root / "matrix.json", matrix)
                print(f"{name}: verified", flush=True)
        matrix["completed"] = True
    except BaseException as err:
        matrix["error"] = f"{type(err).__name__}: {err}"
        raise
    finally:
        write_json(root / "matrix.json", matrix)
    return root


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=pathlib.Path, required=True)
    parser.add_argument("--root", type=pathlib.Path, default=pathlib.Path("/data1"), help="existing evidence parent; a fresh child is created")
    parser.add_argument("--member-parent", type=pathlib.Path, action="append", default=[], help="repeat per disk; only fresh child directories are written")
    parser.add_argument("--spool-parent", type=pathlib.Path, help="existing spool parent; default evidence root")
    parser.add_argument("--modes", type=lambda v: choices(v, MODES), default=list(MODES))
    parser.add_argument("--layouts", type=lambda v: choices(v, ("aligned", "needle")), default=["aligned", "needle"])
    parser.add_argument("--sync-batches", type=sync_groups, default=[2])
    parser.add_argument("--files", type=positive, default=2, help="total dat/idx pairs, not files per worker")
    parser.add_argument("--workers", type=positive, default=2)
    parser.add_argument("--batch-mib", type=positive, default=4)
    parser.add_argument("--records", type=positive, default=3)
    parser.add_argument("--block-kib", type=positive, default=1024)
    parser.add_argument("--rounds", type=positive, default=1)
    parser.add_argument("--seed", type=int, default=20261111)
    parser.add_argument("--label", default="functional-smoke", help="record purpose, not a performance verdict")
    args = parser.parse_args()
    if args.seed < 0:
        parser.error("seed must be nonnegative")
    if args.records * 40 + 8 >= args.batch_mib * 2**20:
        parser.error("needle layout needs overhead smaller than its extra record capacity")
    def terminate(_signal, _frame):
        raise KeyboardInterrupt("termination requested")
    signal.signal(signal.SIGTERM, terminate)
    run(args)


if __name__ == "__main__":
    main()
