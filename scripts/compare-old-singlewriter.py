#!/usr/bin/env python3
"""Coordinate a same-host legacy single-writer vs current distributed c=1 run.

The legacy side is compiled from an exact pre-distributed commit and exercises
the in-process native Afero API. The current side is the real product server
topology with three Raft Meta voters and three RF3 Data processes, but exactly
one SDK writer process per stage. It is never described as the old
implementation merely because it has one writer.

This command is dry-run by default. Real workload execution requires both
``--execute`` and a caller-supplied new output path.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit, urlunsplit


ROOT = Path(__file__).resolve().parent.parent
LEGACY_COMMIT = "f761ef6e81df0251e7d88975bea052b35d62916c"
FIRST_DISTRIBUTED_COMMIT = "0213c49"
ACTIONS = (
    "create",
    "stat",
    "open",
    "list",
    "random_read",
    "random_write",
    "append",
    "sync",
    "write",
    "rename",
    "delete",
)
CURRENT_ACTION_ALIASES = {"sync_reopen": "sync"}
REPORT_VERSION = 1
NANOSECONDS_PER_SECOND = 1_000_000_000
FILE_RECORD_LIMIT = 1_000_000
EXECUTE_WORK_ROOTS = (
    Path("/srv/compactfs-xfs/disk2"),
    Path("/srv/compactfs-xfs/disk4"),
)


def validate_execute_work_root(value):
    """Apply the child benchmark's strict disk2/disk4 admission before work."""
    candidate = Path(value).absolute()
    if not any(candidate.is_relative_to(root) for root in EXECUTE_WORK_ROOTS):
        raise CompareError(
            "execute work root must be inside /srv/compactfs-xfs/disk2 or disk4"
        )
    try:
        resolved = candidate.resolve(strict=True)
    except (OSError, RuntimeError) as exc:
        raise CompareError(f"execute work root cannot be resolved: {candidate}") from exc
    if not any(resolved.is_relative_to(root) for root in EXECUTE_WORK_ROOTS):
        raise CompareError(
            "execute work root resolves outside /srv/compactfs-xfs/disk2 or disk4"
        )
    if not resolved.is_dir():
        raise CompareError("execute work root must be an existing directory")
    return resolved


def file_record_floor(args):
    """Count mandatory records, not bytes or a complete storage forecast.

    The fixed oldcmp profile has 17N current and 12N legacy stage operations,
    ten current warmup stages, seven legacy warmup operations per file, two
    constant legacy checks and three sampled legacy readbacks. Each measured
    current create also requires an Authority command and a Raft command on
    the leader. Deliberately omit all other replicas, native KV, Data files,
    source, logs and artifacts: exceeding even this floor forbids execution;
    being below it does not establish a complete budget.
    """
    population = args.rounds * sum(args.scales)
    cases = args.rounds * len(args.scales)
    warm = args.rounds * sum(min(scale, 64) for scale in args.scales)
    samples = args.rounds * sum(
        (scale + args.verify_every - 1) // args.verify_every
        for scale in args.scales
    )
    logical = 29 * population + 17 * warm + 2 * cases + 3 * samples
    leader_create_commands = 2 * population
    total = logical + leader_create_commands
    return {
        "version": 1,
        "limit": FILE_RECORD_LIMIT,
        "logical_operations": logical,
        "leader_create_authority_and_raft_records": leader_create_commands,
        "minimum_total": total,
        "status": "known_exceeds_limit" if total > FILE_RECORD_LIMIT else "not_proven",
        "scope": "cumulative across every declared case; files/records, never bytes",
        "omitted": [
            "other Authority/Raft commands and replicas", "all native database records",
            "all backend files", "source, build, log and report artifacts",
        ],
        "limitation": "A floor below the limit is not a complete budget or execution qualification.",
    }


def require_file_record_floor(args):
    budget = file_record_floor(args)
    if budget["status"] == "known_exceeds_limit":
        raise CompareError(
            f"declared matrix requires at least {budget['minimum_total']:,} file/operation "
            f"records, exceeding the cumulative {FILE_RECORD_LIMIT:,} limit before "
            "other replicas, native KV, Data files or artifacts; no workload started"
        )
    return budget


def parent_go_mod_cache():
    configured = os.environ.get("GOMODCACHE")
    if configured:
        return configured
    try:
        result = subprocess.run(
            ["go", "env", "GOMODCACHE"], capture_output=True, text=True,
            check=True, timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    value = result.stdout.strip()
    return value or None


# Keep the benchmark's HOME isolated for credentials and runtime files, but do
# not make every fresh round redownload the Go module graph into that HOME.
# This is resolved before child_env replaces HOME and does not mutate Go's
# global configuration.
PARENT_GOMODCACHE = parent_go_mod_cache()


class CompareError(RuntimeError):
    pass


def eprint(*args):
    print(*args, file=sys.stderr, flush=True)


def run(argv, *, cwd=None, env=None, timeout=300):
    result = subprocess.run(
        [str(value) for value in argv],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if result.returncode:
        raise CompareError(
            f"command failed ({result.returncode}): {argv}\n"
            f"stdout:\n{result.stdout[-4000:]}\nstderr:\n{result.stderr[-4000:]}"
        )
    return result


def git(source, *args, timeout=120):
    return run(["git", *args], cwd=source, timeout=timeout).stdout.strip()


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def json_bytes(value):
    return (json.dumps(value, indent=2, sort_keys=True) + "\n").encode()


def write_json_no_replace(path, value):
    path = Path(path)
    if path.exists() or path.is_symlink():
        raise CompareError(f"refusing to overwrite existing report: {path}")
    parent = path.parent
    if not parent.is_dir():
        raise CompareError(f"report parent must already exist: {parent}")
    body = json_bytes(value)
    temporary = parent / f".{path.name}.part-{os.getpid()}"
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(body)
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temporary, path)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
    directory = os.open(parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def format_utc_nanoseconds(unix_ns):
    """Format a Unix-nanosecond instant as RFC3339 UTC with nine digits."""
    seconds, nanoseconds = divmod(int(unix_ns), NANOSECONDS_PER_SECOND)
    prefix = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(seconds))
    return f"{prefix}.{nanoseconds:09d}Z"


def utc_now_nanoseconds():
    return format_utc_nanoseconds(time.time_ns())


def copy_file_no_replace(source, destination, expected_sha256):
    """Atomically retain a regular file without following either endpoint."""
    source = Path(source)
    destination = Path(destination)
    if destination.exists() or destination.is_symlink():
        raise CompareError(f"refusing to overwrite retained artifact: {destination}")
    if not destination.parent.is_dir():
        raise CompareError(f"retained artifact parent must already exist: {destination.parent}")
    if source.is_symlink():
        raise CompareError(f"refusing to retain a symlink: {source}")
    temporary = destination.parent / f".{destination.name}.part-{os.getpid()}"
    source_descriptor = os.open(source, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    try:
        destination_descriptor = os.open(
            temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600
        )
        digest = hashlib.sha256()
        try:
            with os.fdopen(source_descriptor, "rb") as source_stream, \
                    os.fdopen(destination_descriptor, "wb") as destination_stream:
                source_descriptor = None
                destination_descriptor = None
                for block in iter(lambda: source_stream.read(1 << 20), b""):
                    digest.update(block)
                    destination_stream.write(block)
                destination_stream.flush()
                os.fchmod(destination_stream.fileno(), 0o755)
                os.fsync(destination_stream.fileno())
            observed_sha256 = digest.hexdigest()
            if observed_sha256 != expected_sha256:
                raise CompareError(
                    f"retained artifact SHA-256 mismatch: {observed_sha256} != {expected_sha256}"
                )
            os.link(temporary, destination)
            os.unlink(temporary)
            directory = os.open(
                destination.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
            )
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        except BaseException:
            for candidate in (temporary, destination):
                try:
                    candidate.unlink()
                except FileNotFoundError:
                    pass
            raise
    finally:
        if source_descriptor is not None:
            os.close(source_descriptor)
    return destination


def parse_scales(value):
    scales = []
    for item in str(value).split(","):
        item = item.strip()
        if not item:
            continue
        try:
            scale = int(item)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(f"invalid scale: {item!r}") from exc
        if scale < 1 or scale > 1_000_000:
            raise argparse.ArgumentTypeError("scales must be in 1..1,000,000")
        if scale in scales:
            raise argparse.ArgumentTypeError(f"duplicate scale: {scale}")
        scales.append(scale)
    if not scales:
        raise argparse.ArgumentTypeError("at least one scale is required")
    return tuple(scales)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description=(
            "Prepare or execute a paired, same-host comparison between the exact pre-distributed "
            "single-writer CompactFS and current distributed CompactFS with one SDK writer."
        ),
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--legacy-source", required=True, help="clean isolated checkout at the legacy commit")
    parser.add_argument("--current-source", required=True, help="clean isolated checkout containing the current distributed harness")
    parser.add_argument("--legacy-commit", default=LEGACY_COMMIT, help="exact pre-distributed commit")
    parser.add_argument("--work-root", required=True, help="existing test filesystem parent; /data1 is refused")
    parser.add_argument("--output", required=True, help="new report JSON path; existing files are never replaced")
    parser.add_argument("--rounds", type=int, default=3, help="paired fresh-volume legacy/current rounds")
    parser.add_argument("--scales", type=parse_scales, default=(1_000, 10_000, 100_000),
                        help="comma-separated namespace population / operation counts")
    parser.add_argument("--payload-bytes", type=int, default=4096, help="data payload per file")
    parser.add_argument("--append-bytes", type=int, default=1024, help="append payload per file")
    parser.add_argument("--verify-every", type=int, default=64, help="legacy full-payload verification interval")
    parser.add_argument("--gomaxprocs", type=int, default=2, help="fixed Go process scheduler width")
    parser.add_argument("--gogc", type=int, default=200, help="fixed Go GC percentage")
    parser.add_argument("--cpu-list", default="", help="optional taskset CPU list, for example 0-1")
    parser.add_argument("--min-free-gib", type=float, default=10.0, help="free-space guard for each current run")
    parser.add_argument("--stage-timeout", type=int, default=21_600, help="seconds per current stage / legacy process")
    parser.add_argument("--max-total-hours", type=float, default=12.0, help="wall-time budget inside each current run")
    parser.add_argument("--execute", action="store_true",
                        help="actually build and run workloads; dry-run only validates provenance")
    parser.add_argument("--allow-nondetached", action="store_true",
                        help="allow clean branch checkouts instead of requiring detached HEAD")
    parser.add_argument("--allow-any-work-root", action="store_true",
                        help="permit broad roots for dry-run provenance checks; --execute still requires disk2/disk4")
    parser.add_argument("--keep-current-work", action="store_true",
                        help="retain each benchmark's raw current-cluster directory after extracting evidence")
    args = parser.parse_args(argv)

    if args.rounds < 1 or args.rounds > 10:
        parser.error("--rounds must be in 1..10")
    if args.payload_bytes < 1 or args.append_bytes < 1:
        parser.error("payload and append bytes must be positive")
    if args.verify_every < 1:
        parser.error("--verify-every must be positive")
    if args.gomaxprocs < 1 or args.gogc < 1:
        parser.error("GOMAXPROCS and GOGC must be positive")
    if args.min_free_gib <= 0:
        parser.error("--min-free-gib must be positive")
    if args.stage_timeout < 30 or args.max_total_hours <= 0:
        parser.error("timeouts must be positive")
    if args.cpu_list and shutil.which("taskset") is None:
        parser.error("--cpu-list requires taskset")
    work_root = Path(args.work_root).resolve()
    if not work_root.is_dir():
        parser.error(f"work root does not exist: {work_root}")
    if work_root == Path("/") or work_root == Path("/data1") or str(work_root).startswith("/data1/"):
        parser.error("refusing / or /data1 as a benchmark work root")
    if not args.allow_any_work_root and not str(work_root).startswith("/srv/compactfs-xfs/"):
        parser.error("work root must be under /srv/compactfs-xfs unless --allow-any-work-root is explicit")
    output = Path(args.output).resolve()
    if output.exists() or output.is_symlink():
        parser.error(f"refusing to overwrite existing output: {output}")
    if not output.parent.is_dir():
        parser.error(f"output parent must exist: {output.parent}")
    if os.stat(work_root).st_dev != os.stat(output.parent).st_dev:
        parser.error("output parent and benchmark work root must be on the same filesystem")
    args.work_root = work_root
    args.output = output
    args.legacy_source = Path(args.legacy_source).resolve()
    args.current_source = Path(args.current_source).resolve()
    return args


def source_record(path, expected_commit, label, allow_nondetached):
    if not path.is_dir():
        raise CompareError(f"{label} source is not a directory: {path}")
    top = Path(git(path, "rev-parse", "--show-toplevel")).resolve()
    if top != path:
        raise CompareError(f"{label} source must be a repository root: {path} != {top}")
    head = git(path, "rev-parse", "HEAD")
    if head != expected_commit:
        raise CompareError(f"{label} HEAD is {head}, expected {expected_commit}")
    status = git(path, "status", "--porcelain=v1", "--untracked-files=all")
    if status:
        raise CompareError(f"{label} source is dirty:\n{status}")
    detached = subprocess.run(
        ["git", "symbolic-ref", "-q", "HEAD"], cwd=path, capture_output=True, text=True
    ).returncode != 0
    if not detached and not allow_nondetached:
        raise CompareError(f"{label} source must be detached; pass --allow-nondetached for a clean branch")
    remote = None
    remote_sanitized = False
    if "origin" in git(path, "remote").splitlines():
        original_remote = git(path, "remote", "get-url", "origin")
        remote = sanitize_remote(original_remote)
        remote_sanitized = remote != original_remote
    return {
        "label": label,
        "path": str(path),
        "commit": head,
        "tree": git(path, "rev-parse", "HEAD^{tree}"),
        "detached": detached,
        "status_clean": True,
        "remote": remote,
        "remote_sanitized": remote_sanitized,
    }


def sanitize_remote(remote):
    if not remote:
        return None
    if "://" in remote:
        parts = urlsplit(remote)
        host = parts.hostname or ""
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        try:
            port = parts.port
        except ValueError:
            port = None
        netloc = f"{host}:{port}" if port is not None else host
        # Never retain URL credentials, query tokens or fragments in a report
        # that may be committed or shared as benchmark evidence.
        return urlunsplit((parts.scheme, netloc, parts.path, "", ""))
    if remote.startswith("/"):
        return remote
    separators = remote.count("@")
    if separators == 0:
        return remote
    if separators > 1:
        # SCP syntax is ambiguous when both credentials and path contain '@'.
        # An unparseable value must not fall back to the original string.
        return "<redacted-scp-remote>"
    suffix = remote.split("@", 1)[1]
    if re.fullmatch(r"\[[^\]]+\]:.+|[^/:@\s]+:.+", suffix):
        return suffix
    return "<redacted-scp-remote>"


def filesystem_description(path):
    result = run(["stat", "-f", "-c", "%T", str(path)]).stdout.strip()
    return result


def environment_record(args):
    cpu_model = None
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.lower().startswith("model name") and ":" in line:
                cpu_model = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    memory_total = None
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                memory_total = int(line.split()[1]) * 1024
                break
    except (OSError, ValueError):
        pass
    disk = shutil.disk_usage(args.work_root)
    mount = None
    try:
        mount = max(
            (line.split()[1] for line in Path("/proc/mounts").read_text().splitlines()
             if str(args.work_root).startswith(line.split()[1])),
            key=len,
        )
    except (OSError, ValueError):
        pass
    return {
        "hostname": socket.gethostname(),
        "platform": platform.platform(),
        "kernel": platform.release(),
        "machine": platform.machine(),
        "cpu_model": cpu_model,
        "logical_cpus": os.cpu_count(),
        "memory_total_bytes": memory_total,
        "go": run(["go", "version"]).stdout.strip(),
        "git": run(["git", "--version"]).stdout.strip(),
        "python": sys.version,
        "work_root": str(args.work_root),
        "work_root_filesystem": filesystem_description(args.work_root),
        "work_root_device": os.stat(args.work_root).st_dev,
        "work_root_mount": mount,
        "work_root_free_bytes": disk.free,
        "gomaxprocs": args.gomaxprocs,
        "gogc": args.gogc,
        "cpu_list": args.cpu_list or None,
        "page_cache": "not dropped; both variants use the same host filesystem and alternating order",
        "network": "current product uses loopback TCP; legacy native Afero has no network data path",
    }


def is_distributed_server_path(path):
    return (
        path == "cmd/cluster.go"
        or path.startswith("cmd/cluster_")
        or path.startswith("cmd/cluster/")
        or path == "cmd/server.go"
        or path.startswith("cmd/server/")
    )


def verify_provenance(args):
    legacy = source_record(args.legacy_source, args.legacy_commit, "legacy", args.allow_nondetached)
    current_head = git(args.current_source, "rev-parse", "HEAD")
    current = source_record(args.current_source, current_head, "current", args.allow_nondetached)

    ancestry = subprocess.run(
        ["git", "merge-base", "--is-ancestor", legacy["commit"], current["commit"]],
        cwd=args.current_source, capture_output=True, text=True, timeout=30,
    )
    if ancestry.returncode != 0:
        raise CompareError("legacy commit is not an ancestor of current source")

    legacy_cluster = git(args.legacy_source, "ls-tree", "-r", "--name-only", "HEAD", "fs/cluster")
    if legacy_cluster:
        raise CompareError("legacy commit already contains fs/cluster; it is not pre-distributed")
    current_server = git(args.current_source, "ls-tree", "-r", "--name-only", "HEAD", "cmd/server")
    if not current_server:
        raise CompareError("current commit does not contain the distributed server implementation")

    children = git(
        args.current_source, "rev-list", "--reverse", "--ancestry-path",
        f"{legacy['commit']}..{current['commit']}",
    ).splitlines()
    if not children:
        raise CompareError("legacy and current commits are identical or have no descendant")
    first_child = children[0]
    if not first_child.startswith(FIRST_DISTRIBUTED_COMMIT):
        raise CompareError(
            f"first descendant {first_child} does not match first distributed prefix {FIRST_DISTRIBUTED_COMMIT}"
        )
    parent = git(args.current_source, "rev-parse", f"{first_child}^")
    if parent != legacy["commit"]:
        raise CompareError(
            f"first descendant {first_child} has parent {parent}, not legacy {legacy['commit']}"
        )
    changed = git(args.current_source, "diff-tree", "--no-commit-id", "--name-only", "-r", first_child).splitlines()
    if not any(path == "fs/cluster" or path.startswith("fs/cluster/") for path in changed):
        raise CompareError("first descendant does not introduce fs/cluster; pre-distributed claim is unproven")
    if not any(is_distributed_server_path(path) for path in changed):
        raise CompareError("first descendant does not introduce distributed server command paths")

    harness_go = args.current_source / "scripts" / "benchmark-singlewriter.go"
    coordinator_harness = ROOT / "scripts" / "benchmark-singlewriter.go"
    if coordinator_harness.resolve() != harness_go.resolve():
        raise CompareError(
            "coordinator harness is not the harness in --current-source: "
            f"{coordinator_harness} != {harness_go}"
        )
    current_harness = args.current_source / "scripts" / "benchmark-multiwriter.py"
    current_client = args.current_source / "scripts" / "benchmark-multiwriter-client.go"
    coordinator_file = Path(__file__).resolve()
    source_coordinator = args.current_source / "scripts" / "compare-old-singlewriter.py"
    for path in (harness_go, current_harness, current_client, source_coordinator):
        if not path.is_file() or path.is_symlink():
            raise CompareError(f"required harness file is absent or is a symlink: {path}")
    if sha256_file(coordinator_harness) != sha256_file(harness_go):
        raise CompareError("coordinator harness SHA-256 differs from the current source harness")
    coordinator_sha256 = sha256_file(coordinator_file)
    if coordinator_sha256 != sha256_file(source_coordinator):
        raise CompareError("running coordinator differs from the fixed current-source coordinator")
    if '"oldcmp"' not in current_harness.read_text(errors="replace"):
        raise CompareError("current benchmark does not contain the oldcmp c=1 profile")
    if '"sync_reopen"' not in current_client.read_text(errors="replace"):
        raise CompareError("current benchmark client does not contain sync_reopen")
    for relative in ("scripts/benchmark-singlewriter.go", "scripts/benchmark-multiwriter.py",
                     "scripts/benchmark-multiwriter-client.go",
                     "scripts/compare-old-singlewriter.py"):
        if relative not in git(args.current_source, "ls-files", relative):
            raise CompareError(f"{relative} is not tracked by current source")

    return legacy, current, {
        "first_structural_child": first_child,
        "first_child_parent": parent,
        "first_child_introduces_fs_cluster": True,
        "legacy_has_fs_cluster": False,
        "current_has_cmd_server": True,
        "legacy_is_ancestor": True,
        "expected_first_distributed_commit_prefix": FIRST_DISTRIBUTED_COMMIT,
        "harness_go_path": str(harness_go),
        "harness_go_sha256": sha256_file(harness_go),
        "current_benchmark_sha256": sha256_file(current_harness),
        "current_client_sha256": sha256_file(current_client),
        "coordinator_path": str(coordinator_file),
        "coordinator_sha256": coordinator_sha256,
        "coordinator_cwd": str(Path.cwd().resolve()),
        "coordinator_argv": [str(value) for value in sys.argv],
    }


def child_env(home, args):
    env = os.environ.copy()
    env.update({
        "HOME": str(home),
        "GOWORK": "off",
        "CGO_ENABLED": "0",
        "GOMAXPROCS": str(args.gomaxprocs),
        "GOGC": str(args.gogc),
        "PYTHONDONTWRITEBYTECODE": "1",
    })
    if PARENT_GOMODCACHE:
        env["GOMODCACHE"] = PARENT_GOMODCACHE
    return env


def maybe_taskset(argv, args):
    if not args.cpu_list:
        return list(argv)
    return ["taskset", "-c", args.cpu_list, *argv]


def revalidate_source(args, expected, label):
    observed = source_record(
        args.legacy_source if label == "legacy" else args.current_source,
        expected["commit"], label, args.allow_nondetached,
    )
    if observed["tree"] != expected["tree"]:
        raise CompareError(f"{label} source tree changed during execution")
    return observed


def legacy_link_flags(legacy, provenance, variant):
    return " ".join((
        f"-X main.buildSourceCommit={legacy['commit']}",
        f"-X main.buildSourceTree={legacy['tree']}",
        f"-X main.buildHarnessSHA={provenance['harness_go_sha256']}",
        f"-X main.buildVariant={variant}",
    ))


def build_legacy(work, legacy, provenance, args):
    artifact = work / "bin" / "compactfs-legacy-singlewriter"
    artifact.parent.mkdir(parents=True)
    env = child_env(work / "home", args)
    variant = f"legacy-{args.legacy_commit[:12]}"
    link_flags = legacy_link_flags(legacy, provenance, variant)
    revalidate_source(args, legacy, "legacy")
    command = [
        "go", "build", "-trimpath", "-ldflags", link_flags,
        "-o", str(artifact),
        provenance["harness_go_path"],
    ]
    eprint("building legacy native-singlewriter helper")
    run(command, cwd=args.legacy_source, env=env, timeout=600)
    revalidate_source(args, legacy, "legacy")
    if not artifact.is_file() or artifact.is_symlink():
        raise CompareError(f"legacy artifact is absent or a symlink: {artifact}")
    module = run(["go", "version", "-m", str(artifact)], env=env).stdout
    file_description = run(["file", "-b", str(artifact)]).stdout.strip()
    if "statically linked" not in file_description and "static-pie linked" not in file_description:
        raise CompareError(f"legacy artifact is not a static Go binary: {file_description}")
    return {
        "path": str(artifact),
        "sha256": sha256_file(artifact),
        "build": "CGO_ENABLED=0 GOWORK=off go build -trimpath -ldflags <provenance> <harness>",
        "build_link_flags": link_flags,
        "go_version_metadata": module,
        "file": file_description,
        "source_commit": legacy["commit"],
        "source_tree": legacy["tree"],
        "harness_sha256": provenance["harness_go_sha256"],
        "embedded_provenance": {
            "source_commit": legacy["commit"],
            "source_tree": legacy["tree"],
            "harness_sha256": provenance["harness_go_sha256"],
            "variant": variant,
        },
        "identity_basis": (
            "trusted coordinator linker injection from a clean detached source commit, "
            "validated by the helper report, plus the final ELF SHA-256; no Go VCS stamp is claimed"
        ),
    }


def validate_legacy_report(report, binary, args, scale, root):
    if not report.get("success"):
        raise CompareError(f"legacy workload failed: {report.get('error') or report.get('errors')}")
    if Path(report.get("root", "")).resolve() != root.resolve():
        raise CompareError(f"legacy report root mismatch: {report.get('root')!r} != {root}")
    expected_provenance = binary["embedded_provenance"]
    expected_fields = {
        "source_commit": args.legacy_commit,
        "variant": expected_provenance["variant"],
        "harness_sha256": expected_provenance["harness_sha256"],
        "build_source_commit": expected_provenance["source_commit"],
        "build_source_tree": expected_provenance["source_tree"],
        "build_harness_sha256": expected_provenance["harness_sha256"],
        "build_variant": expected_provenance["variant"],
        "workload": "all",
        "files": scale,
        "payload_bytes": args.payload_bytes,
        "append_bytes": args.append_bytes,
        "directory_page_size": 256,
        "chunk_size": 1 << 20,
        "codec": "raw",
        "metadata_engine": "bbolt",
        "sync_backend": True,
        "read_cache_bytes": 0,
        "workers": 1,
        "write_queue": 64,
        "warmup": True,
        "verify_every": args.verify_every,
        "gomaxprocs": args.gomaxprocs,
    }
    for field, expected in expected_fields.items():
        if report.get(field) != expected:
            raise CompareError(
                f"legacy report mismatch: {field}={report.get(field)!r}, expected {expected!r}"
            )


def run_legacy(work, round_index, scale, binary, args):
    directory = work / "rounds" / f"r{round_index + 1}" / f"legacy-n{scale}"
    root = directory / "volume"
    if root.exists() or root.is_symlink():
        raise CompareError(f"legacy volume root already exists: {root}")
    root.mkdir(parents=True)
    output = directory / "report.json"
    env = child_env(work / "home", args)
    command = [
        binary["path"],
        "-root", str(root),
        "-output", str(output),
        "-variant", f"legacy-{args.legacy_commit[:12]}",
        "-source-commit", args.legacy_commit,
        "-harness-sha256", binary["harness_sha256"],
        "-workload", "all",
        "-files", str(scale),
        "-payload-bytes", str(args.payload_bytes),
        "-append-bytes", str(args.append_bytes),
        "-directory-page-size", "256",
        "-verify-every", str(args.verify_every),
        "-warmup",
    ]
    eprint(f"round {round_index + 1} n={scale}: legacy native Afero")
    revalidate_source(
        args,
        {"commit": binary["source_commit"], "tree": binary["source_tree"]},
        "legacy",
    )
    before_sha256 = sha256_file(binary["path"])
    if before_sha256 != binary["sha256"]:
        raise CompareError(
            f"legacy artifact changed before round {round_index + 1}: "
            f"{before_sha256} != {binary['sha256']}"
        )
    result = run(maybe_taskset(command, args), cwd=directory, env=env, timeout=args.stage_timeout)
    after_sha256 = sha256_file(binary["path"])
    if after_sha256 != binary["sha256"]:
        raise CompareError(
            f"legacy artifact changed during round {round_index + 1}: "
            f"{after_sha256} != {binary['sha256']}"
        )
    revalidate_source(
        args,
        {"commit": binary["source_commit"], "tree": binary["source_tree"]},
        "legacy",
    )
    if output.is_symlink() or not output.is_file():
        raise CompareError(f"legacy report missing: {output}")
    report = json.loads(output.read_text())
    validate_legacy_report(report, binary, args, scale, root)
    expected_provenance = binary["embedded_provenance"]
    return {
        "variant": "legacy",
        "round": round_index + 1,
        "scale": scale,
        "command": command,
        "report_path": str(output),
        "report_sha256": sha256_file(output),
        "stdout": result.stdout,
        "stderr": result.stderr,
        "report": report,
        "binary_sha256": after_sha256,
        "binary_source_commit": expected_provenance["source_commit"],
        "binary_source_tree": expected_provenance["source_tree"],
        "harness_source_sha256": binary["harness_sha256"],
    }


def validate_current_plan(report, scale, args):
    if report.get("profile") != "oldcmp":
        raise CompareError("current report is not the oldcmp profile")
    plan = report.get("plan") or {}
    if plan.get("name") != "oldcmp-c1":
        raise CompareError(f"current report plan is not oldcmp-c1: {plan.get('name')!r}")
    matrix = plan.get("matrix") or {}
    if int(matrix.get("scale", -1)) != scale:
        raise CompareError("current report scale does not match request")
    if matrix.get("concurrency") != [1]:
        raise CompareError("current report is not the required c=1 profile")
    expected_operations = [
        "lookup", "stat", "open", "list", "create", "rename", "delete",
        "random_read", "random_write", "append", "write", "sync_reopen",
    ]
    if matrix.get("operations") != expected_operations:
        raise CompareError(
            f"current report operations do not match the fixed c=1 matrix: "
            f"{matrix.get('operations')!r}"
        )
    if int(matrix.get("payload_bytes", -1)) != args.payload_bytes:
        raise CompareError("current report payload does not match request")
    if int(matrix.get("append_bytes", -1)) != args.append_bytes:
        raise CompareError("current report append size does not match request")
    topology = report.get("configuration") or {}
    expected_topology = {
        "gateway": {"count": 1, "region": "benchmark"},
        "auth": {"count": 1, "independent_process": True},
        "meta": {
            "count": 3, "raft_voters": 3, "voter_weights": [1, 1, 1],
            "election_priorities": [100, 80, 60],
            "metadata_engine": "bbolt", "maintenance_interval": "0",
        },
        "data": {
            "count": 3, "replication_factor": 3,
            "backend": "independent Local object directories", "heartbeat": "2s",
        },
        "network_observation": {"interface": "lo"},
        "storage": {
            "codec": "raw", "chunk_size": "1MiB", "writeback": False,
            "metadata_backup": False, "read_cache_bytes": 0, "read_ahead": 0,
            "sync_mode": "backend", "data_volume_bytes": "32MiB",
            "data_volume_objects": 64, "data_volume_slots": 64,
        },
    }
    for section, fields in expected_topology.items():
        observed = topology.get(section) or {}
        for field, expected in fields.items():
            value = observed.get(field)
            valid = value == expected
            if section == "meta" and field in ("voter_weights", "election_priorities"):
                valid = valid and isinstance(value, list) and all(
                    type(item) is int for item in value
                )
            if not valid:
                raise CompareError(
                    f"current topology mismatch: {section}.{field}={value!r}, "
                    f"expected {expected!r}"
                )
    if topology.get("workload_route") != "Gateway proxy":
        raise CompareError(f"current workload route is not Gateway proxy: {topology.get('workload_route')!r}")
    return plan


def validate_current_work_directory(report, directory):
    expected_parent = (directory / "work").resolve()
    recorded = Path(report.get("work_directory", ""))
    if recorded.is_symlink() or not recorded.is_dir():
        raise CompareError(f"current work directory is absent or a symlink: {recorded}")
    work = recorded.resolve()
    if work.parent != expected_parent:
        raise CompareError(
            f"current work directory was not freshly created under {expected_parent}: {work}"
        )
    if not work.name.startswith("cpfs-multiwriter-benchmark-"):
        raise CompareError(f"current work directory has an unexpected name: {work.name}")
    environment = report.get("environment") or {}
    if Path(environment.get("work_root", "")).resolve() != expected_parent:
        raise CompareError(
            f"current report work root mismatch: {environment.get('work_root')!r} "
            f"!= {expected_parent}"
        )
    return work


def validate_current_artifacts(report, report_path, summary_path, manifest_path):
    paths = {
        "report": report_path.resolve(),
        "summary": summary_path.resolve(),
        "size_sha256_manifest": manifest_path.resolve(),
    }
    for label, path in paths.items():
        if path.is_symlink() or not path.is_file():
            raise CompareError(f"current {label} artifact is absent or a symlink: {path}")
    if paths["size_sha256_manifest"] != manifest_path.with_name(manifest_path.name).resolve():
        raise CompareError("current manifest path resolution changed")
    if len(set(paths.values())) != 3:
        raise CompareError("current report, summary and manifest paths are not distinct")
    contract = report.get("artifact_contract") or {}
    for field, path in paths.items():
        if Path(contract.get(field, "")).resolve() != path:
            raise CompareError(f"current artifact contract {field} mismatch: {contract.get(field)!r}")
    if contract.get("manifest") and Path(contract["manifest"]).resolve() != paths["size_sha256_manifest"]:
        raise CompareError("current artifact contract manifest alias mismatch")
    if contract.get("paths_distinct") is not True:
        raise CompareError("current artifact contract does not assert distinct paths")
    if contract.get("overwrite_requires_explicit_flag") is not True:
        raise CompareError("current artifact contract does not forbid replacement")

    report_bytes = report_path.read_bytes()
    report_sha256 = hashlib.sha256(report_bytes).hexdigest()
    summary = json.loads(summary_path.read_text())
    report_artifact = summary.get("report_artifact") or {}
    if Path(report_artifact.get("path", "")).resolve() != paths["report"]:
        raise CompareError("current summary report-artifact path mismatch")
    if int(report_artifact.get("bytes", -1)) != len(report_bytes):
        raise CompareError("current summary report-artifact byte count mismatch")
    if report_artifact.get("sha256") != report_sha256:
        raise CompareError("current summary report-artifact SHA-256 mismatch")
    if Path(summary.get("artifact_manifest_path", "")).resolve() != paths["size_sha256_manifest"]:
        raise CompareError("current summary manifest path mismatch")
    if summary.get("profile") != report.get("profile") or summary.get("success") != report.get("success"):
        raise CompareError("current summary does not describe the parsed report")

    summary_bytes = summary_path.read_bytes()
    summary_sha256 = hashlib.sha256(summary_bytes).hexdigest()
    manifest = json.loads(manifest_path.read_text())
    if manifest.get("version") != 1:
        raise CompareError(f"current manifest version mismatch: {manifest.get('version')!r}")
    for label, body, digest, path in (
        ("report", report_bytes, report_sha256, paths["report"]),
        ("summary", summary_bytes, summary_sha256, paths["summary"]),
    ):
        reference = manifest.get(label) or {}
        if Path(reference.get("path", "")).resolve() != path:
            raise CompareError(f"current manifest {label} path mismatch")
        if int(reference.get("bytes", -1)) != len(body):
            raise CompareError(f"current manifest {label} byte count mismatch")
        if reference.get("sha256") != digest:
            raise CompareError(f"current manifest {label} SHA-256 mismatch")
    return {
        "summary": summary,
        "manifest": manifest,
        "report_sha256": report_sha256,
        "summary_sha256": summary_sha256,
        "manifest_sha256": hashlib.sha256(manifest_path.read_bytes()).hexdigest(),
    }


def run_current(work, round_index, scale, current, provenance, args):
    revalidate_source(args, current, "current")
    directory = work / "rounds" / f"r{round_index + 1}" / f"current-n{scale}"
    if directory.exists() or directory.is_symlink():
        raise CompareError(f"current round directory already exists: {directory}")
    directory.mkdir(parents=True)
    report_path = directory / "report.json"
    summary_path = directory / "summary.json"
    manifest_path = summary_path.with_name(summary_path.name + ".artifacts.json")
    binary_path = directory / "bin" / "compactfs"
    current_script = args.current_source / "scripts" / "benchmark-multiwriter.py"
    env = child_env(work / "home", args)
    command = [
        sys.executable, "-B", str(current_script),
        "--source-root", str(args.current_source),
        "--binary", str(binary_path),
        "--build-binary",
        "--work-root", str(directory / "work"),
        "--report", str(report_path),
        "--summary-report", str(summary_path),
        "--profile", "oldcmp",
        "--compare-scale", str(scale),
        "--compare-payload-bytes", str(args.payload_bytes),
        "--compare-append-bytes", str(args.append_bytes),
        "--compare-warmup",
        "--min-free-gib", str(args.min_free_gib),
        "--stage-timeout", str(args.stage_timeout),
        "--max-total-hours", str(args.max_total_hours),
        "--network-interface", "lo",
    ]
    (directory / "work").mkdir()
    eprint(f"round {round_index + 1} n={scale}: current distributed c=1")
    result = run(maybe_taskset(command, args), cwd=args.current_source, env=env,
                 timeout=max(args.stage_timeout + 900, int(args.max_total_hours * 3600) + 900))
    if report_path.is_symlink() or not report_path.is_file():
        raise CompareError(f"current report missing: {report_path}")
    report = json.loads(report_path.read_text())
    if not report.get("success"):
        raise CompareError(f"current workload failed: {report.get('error') or report.get('errors')}")
    validate_current_plan(report, scale, args)
    fresh_work = validate_current_work_directory(report, directory)
    artifacts = validate_current_artifacts(report, report_path, summary_path, manifest_path)
    current_environment = report.get("environment") or {}
    expected_environment = {
        "git_commit": current["commit"],
        "git_status_clean": True,
        "harness_tracked": True,
        "harness_sha256": provenance["current_benchmark_sha256"],
        "tracked_harness_sha256": provenance["current_benchmark_sha256"],
        "binary_built_by_runner": True,
        "client_source_sha256": provenance["current_client_sha256"],
    }
    for field, expected in expected_environment.items():
        if current_environment.get(field) != expected:
            raise CompareError(
                f"current environment mismatch: {field}={current_environment.get(field)!r}, "
                f"expected {expected!r}"
            )
    if Path(current_environment.get("source_root", "")).resolve() != args.current_source:
        raise CompareError("current report source root does not match the clean source")
    actual_binary = Path(current_environment.get("binary", "")).resolve()
    if actual_binary != binary_path.resolve():
        raise CompareError(f"current report built an unexpected product path: {actual_binary}")
    if actual_binary.is_symlink() or not actual_binary.is_file():
        raise CompareError(f"current product binary is absent or a symlink: {actual_binary}")
    actual_binary_sha256 = sha256_file(actual_binary)
    if actual_binary_sha256 != current_environment.get("binary_sha256"):
        raise CompareError("current product SHA-256 differs from the report")
    actual_client = Path(current_environment.get("client", "")).resolve()
    if actual_client.parent != fresh_work:
        raise CompareError(f"current client is outside its fresh work directory: {actual_client}")
    if actual_client.is_symlink() or not actual_client.is_file():
        raise CompareError(f"current client binary is absent or a symlink: {actual_client}")
    actual_client_sha256 = sha256_file(actual_client)
    if actual_client_sha256 != current_environment.get("client_sha256"):
        raise CompareError("current client SHA-256 differs from the report")
    retained_client = directory / "bin" / "compactfs-multiwriter-client"
    copy_file_no_replace(actual_client, retained_client, actual_client_sha256)
    if sha256_file(retained_client) != actual_client_sha256:
        raise CompareError("retained current client SHA-256 differs from the source")
    revalidate_source(args, current, "current")
    return {
        "variant": "current",
        "round": round_index + 1,
        "scale": scale,
        "command": command,
        "report_path": str(report_path),
        "report_sha256": artifacts["report_sha256"],
        "summary_path": str(summary_path),
        "summary_sha256": artifacts["summary_sha256"],
        "manifest_path": str(manifest_path),
        "manifest_sha256": artifacts["manifest_sha256"],
        "raw_work_directory": str(fresh_work),
        "binary_sha256": actual_binary_sha256,
        "client_sha256": actual_client_sha256,
        "client_retained_path": str(retained_client),
        "client_retained_sha256": actual_client_sha256,
        "binary_source_commit": current["commit"],
        "binary_source_tree": current["tree"],
        "harness_source_sha256": provenance["current_benchmark_sha256"],
        "stdout": result.stdout,
        "stderr": result.stderr,
        "report": report,
    }


def stage_index(report, *, legacy):
    result = {}
    for stage in report.get("stages") or []:
        if stage.get("setup_only") or int(stage.get("concurrency", 0)) != 1:
            continue
        action = str(stage.get("action"))
        if not legacy:
            action = CURRENT_ACTION_ALIASES.get(action, action)
        if action not in ACTIONS:
            continue
        scale = int(stage.get("scale"))
        key = (action, scale)
        if key in result:
            raise CompareError(f"duplicate measured stage {key} in {'legacy' if legacy else 'current'} report")
        for required in ("failures", "errors", "successes"):
            if required not in stage:
                raise CompareError(f"stage {key} lacks explicit {required}")
        if not isinstance(stage.get("errors"), list) or not isinstance(stage.get("failures"), int):
            raise CompareError(f"stage {key} has malformed failure evidence")
        if int(stage.get("failures", 0)) != 0 or stage.get("errors"):
            raise CompareError(f"failed stage {key}: {stage.get('errors')}")
        p50 = stage.get("p50_us")
        if p50 is None and stage.get("p50_ns") is not None:
            p50 = float(stage["p50_ns"]) / 1000.0
        p95 = stage.get("p95_us")
        if p95 is None and stage.get("p95_ns") is not None:
            p95 = float(stage["p95_ns"]) / 1000.0
        p99 = stage.get("p99_us")
        if p99 is None and stage.get("p99_ns") is not None:
            p99 = float(stage["p99_ns"]) / 1000.0
        if stage.get("ops_per_second") is None or p50 is None or p95 is None or p99 is None:
            raise CompareError(f"stage {key} lacks throughput/latency")
        operations = int(stage.get("operations", 0))
        if operations != scale:
            raise CompareError(f"stage {key} operations={operations}, expected {scale}")
        successes = stage.get("successes")
        if successes is None or int(successes) != operations:
            raise CompareError(f"stage {key} successes={successes}, expected {operations}")
        result[key] = {
            "operations": operations,
            "successes": int(successes) if successes is not None else operations,
            "verified_operations": int(stage.get("verified_operations", 0) or 0),
            "verification": stage.get("verification"),
            "bytes": int(stage.get("bytes", 0)),
            "ops_per_second": float(stage["ops_per_second"]),
            "MiB_per_second": float(stage.get("MiB_per_second") or 0.0),
            "p50_us": float(p50),
            "p95_us": float(p95),
            "p99_us": float(p99),
            "entries": int(stage.get("entries", stage.get("list_entries", 0)) or 0),
            "pages": int(stage.get("pages", stage.get("list_pages", 0)) or 0),
            "confirmation_boundary": stage.get("confirmation_boundary"),
            "percentile_method": stage.get("percentile_method"),
            "writer_go": stage.get("writer_go"),
            "resources": stage.get("resources"),
        }
    return result


def auxiliary_verification(report):
    stages = [
        stage for stage in report.get("stages") or []
        if stage.get("setup_only") and stage.get("action") == "verify_samples"
    ]
    for stage in stages:
        if (int(stage.get("failures", 0)) != 0 or stage.get("errors") or
                int(stage.get("operations", 0)) < 1 or
                int(stage.get("successes", 0)) != int(stage.get("operations", 0)) or
                int(stage.get("verified_operations", 0)) != int(stage.get("operations", 0))):
            raise CompareError(f"legacy sample verification failed: {stage.get('errors')}")
    return {
        "stage_count": len(stages),
        "operations": sum(int(stage.get("operations", 0)) for stage in stages),
        "successes": sum(int(stage.get("successes", 0)) for stage in stages),
        "verified_operations": sum(int(stage.get("verified_operations", 0)) for stage in stages),
        "verification": [stage.get("verification") for stage in stages],
    }


def numeric_median(rows, *path):
    values = []
    for row in rows:
        value = row
        for key in path:
            if not isinstance(value, dict):
                value = None
                break
            value = value.get(key)
        if isinstance(value, (int, float)):
            values.append(float(value))
    return median(values)


def median(values):
    return float(statistics.median(values)) if values else None


def current_legacy_equivalent_usage(report, scale):
    label = f"oldcmp-c1-n{scale}-legacy-equivalent"
    matches = [
        item for item in report.get("usage_checkpoints") or []
        if item.get("label") == label
    ]
    if len(matches) != 1:
        raise CompareError(
            f"current report must contain exactly one {label} usage checkpoint; got {len(matches)}"
        )
    observed = matches[0]
    return {
        "checkpoint_label": label,
        "objects": observed.get("objects"),
        "apparent_bytes": observed.get("apparent_bytes"),
        "allocated_bytes": observed.get("allocated_bytes"),
        "logical_write_bytes_at_checkpoint": observed.get("logical_write_bytes_at_checkpoint"),
        "scope": (
            "sum of three RF3 Data object roots after metadata and mutable-name "
            "removal, while the data and newly-written generations and retained "
            "immutable versions remain; does not include Meta bbolt/WAL or "
            "backend inventory files"
        ),
    }


def summarize_round(entry, *, legacy):
    report = entry["report"]
    stages = stage_index(report, legacy=legacy)
    return {
        "variant": entry["variant"],
        "round": entry["round"],
        "scale": entry["scale"],
        "report_path": entry["report_path"],
        "report_sha256": entry["report_sha256"],
        "summary_path": entry.get("summary_path"),
        "summary_sha256": entry.get("summary_sha256"),
        "manifest_path": entry.get("manifest_path"),
        "manifest_sha256": entry.get("manifest_sha256"),
        "command": entry.get("command"),
        "success": bool(report.get("success")),
        "stages": stages,
        "sample_verification": auxiliary_verification(report) if legacy else None,
        "process_cpu_seconds": (
            (float(report.get("process_after", {}).get("utime_seconds", 0)) +
             float(report.get("process_after", {}).get("stime_seconds", 0))) -
            (float(report.get("process_before", {}).get("utime_seconds", 0)) +
             float(report.get("process_before", {}).get("stime_seconds", 0)))
            if legacy else None
        ),
        "process_max_rss_bytes": report.get("process_after", {}).get("max_rss_bytes") if legacy else None,
        "process_gc": {
            "num_gc": report.get("process_after", {}).get("num_gc"),
            "pause_total_ns": report.get("process_after", {}).get("gc_pause_total_ns"),
        } if legacy else None,
        "disk_usage": (
            report.get("disk_usage") if legacy
            else current_legacy_equivalent_usage(report, entry["scale"])
        ),
        "disk_usage_scope": (
            "legacy full benchmark volume: bbolt metadata plus Local backend and "
            "retained data/written namespaces; paths stay on the host filesystem"
            if legacy else
            "current three-RF3-Data backend object roots at the legacy-equivalent "
            "namespace state; excludes Meta bbolt/WAL, inventory, logs and source"
        ),
        "binary_sha256": entry.get("binary_sha256"),
        "client_binary_sha256": entry.get("client_sha256"),
        "client_binary_path": entry.get("client_retained_path"),
        "client_binary_retained_sha256": entry.get("client_retained_sha256"),
        "harness_source_sha256": entry.get("harness_source_sha256"),
        "binary_source_commit": entry.get("binary_source_commit"),
        "binary_source_tree": entry.get("binary_source_tree"),
        "binary_identity_basis": (
            "source commit/tree from the trusted runner plus final ELF SHA-256; "
            "the legacy helper additionally validates linker-injected build provenance; "
            "no Go VCS stamp is claimed"
        ),
    }


def public_round_summary(entry):
    # Tuple dictionary keys are intentionally used internally for fast pairing,
    # but JSON only supports scalar object keys. Publish stages as a list so a
    # completed workload can always be durably recorded.
    result = dict(entry)
    result["stages"] = [
        {"action": action, "scale": scale, **stage}
        for (action, scale), stage in sorted(entry["stages"].items())
    ]
    return result


def storage_observation(rounds):
    grouped = {}
    for round_entry in rounds:
        scale = int(round_entry["legacy"]["scale"])
        legacy = round_entry["legacy"].get("disk_usage") or {}
        current = round_entry["current"].get("disk_usage") or {}
        bucket = grouped.setdefault(scale, {"legacy": [], "current": []})
        bucket["legacy"].append(legacy)
        bucket["current"].append(current)
    result = []
    for scale, variants in sorted(grouped.items()):
        legacy = variants["legacy"]
        current = variants["current"]
        result.append({
            "scale": scale,
            "rounds": len(legacy),
            "legacy_full_volume": {
                "apparent_bytes": median([float(row.get("apparent_bytes", 0)) for row in legacy]),
                "allocated_bytes": median([float(row.get("allocated_bytes", 0)) for row in legacy]),
                "regular_files": median([float(row.get("regular_files", 0)) for row in legacy]),
                "directories": median([float(row.get("directories", 0)) for row in legacy]),
            },
            "current_data_backends": {
                "apparent_bytes": median([float(row.get("apparent_bytes", 0)) for row in current]),
                "allocated_bytes": median([float(row.get("allocated_bytes", 0)) for row in current]),
                "objects": median([float(row.get("objects", 0)) for row in current]),
            },
            "ratio_suppressed": True,
            "reason": (
                "The legacy observation is the full volume (metadata plus Local backend) at its "
                "final namespace state; the current observation is only three RF3 Data object roots "
                "at the legacy-equivalent namespace state and excludes Meta bbolt/WAL, inventory and logs, "
                "while retaining immutable overwrite/append versions. "
                "A single physical-use ratio across these scopes would be false."
            ),
        })
    return result


def aggregate(rounds, scales):
    grouped = {}
    for round_entry in rounds:
        for variant in ("legacy", "current"):
            for (action, scale), stage in round_entry[variant]["stages"].items():
                grouped.setdefault((action, scale), {}).setdefault(variant, []).append(stage)
    rows = []
    for (action, scale), variants in sorted(grouped.items(), key=lambda item: (item[0][0], item[0][1])):
        if scale not in scales:
            continue
        legacy = variants.get("legacy", [])
        current = variants.get("current", [])
        if len(legacy) != len(current):
            raise CompareError(f"unpaired stage {action} n={scale}: legacy={len(legacy)} current={len(current)}")
        if not legacy:
            continue
        l_med = {
            field: median([row[field] for row in legacy])
            for field in ("ops_per_second", "MiB_per_second", "p50_us", "p95_us", "p99_us")
        }
        c_med = {
            field: median([row[field] for row in current])
            for field in ("ops_per_second", "MiB_per_second", "p50_us", "p95_us", "p99_us")
        }
        rows.append({
            "action": action,
            "scale": scale,
            "rounds": len(legacy),
            "legacy": {
                "median": l_med,
                "round_values": [{field: row[field] for field in l_med} for row in legacy],
                "operations": [row["operations"] for row in legacy],
                "successes": [row["successes"] for row in legacy],
                "verified_operations": [row["verified_operations"] for row in legacy],
                "bytes": [row["bytes"] for row in legacy],
                "entries": [row["entries"] for row in legacy],
                "pages": [row["pages"] for row in legacy],
                "confirmation_boundary": legacy[0].get("confirmation_boundary"),
                "percentile_method": legacy[0].get("percentile_method"),
            },
            "current": {
                "median": c_med,
                "round_values": [{field: row[field] for field in c_med} for row in current],
                "operations": [row["operations"] for row in current],
                "successes": [row["successes"] for row in current],
                "verified_operations": [row["verified_operations"] for row in current],
                "bytes": [row["bytes"] for row in current],
                "entries": [row["entries"] for row in current],
                "pages": [row["pages"] for row in current],
                "confirmation_boundary": current[0].get("confirmation_boundary"),
                "percentile_method": current[0].get("percentile_method"),
                "resource_observation": {
                    "live_process_cpu_seconds": numeric_median(current, "resources", "cpu_seconds"),
                    "live_process_rss_peak_sum_bytes": numeric_median(
                        current, "resources", "rss_peak_sum_bytes"
                    ),
                    "live_process_read_bytes": numeric_median(current, "resources", "read_bytes"),
                    "live_process_write_bytes": numeric_median(current, "resources", "write_bytes"),
                    "writer_go_num_gc": numeric_median(current, "writer_go", "num_gc"),
                    "writer_go_gc_pause_ns": numeric_median(current, "writer_go", "gc_pause_ns"),
                    "writer_go_cpu_seconds": numeric_median(current, "writer_go", "cpu_seconds"),
                    "writer_go_rss_peak_sum_bytes": numeric_median(
                        current, "writer_go", "max_rss_bytes_sum"
                    ),
                    "scope": (
                        "live_process fields are the sum sampled across this stage's owned "
                        "Gateway/Meta/Data/writer processes; not per-node attribution. "
                        "writer_go fields cover only the SDK writer process and overlap "
                        "live_process CPU/RSS. Legacy reports expose whole-process totals "
                        "outside each stage instead."
                    ),
                },
            },
            "current_over_legacy": {
                "ops_per_second": c_med["ops_per_second"] / l_med["ops_per_second"] if l_med["ops_per_second"] else None,
                "MiB_per_second": c_med["MiB_per_second"] / l_med["MiB_per_second"] if l_med["MiB_per_second"] else None,
                "p50_latency": c_med["p50_us"] / l_med["p50_us"] if l_med["p50_us"] else None,
                "p95_latency": c_med["p95_us"] / l_med["p95_us"] if l_med["p95_us"] else None,
                "p99_latency": c_med["p99_us"] / l_med["p99_us"] if l_med["p99_us"] else None,
            },
            "comparison_scope": (
                "legacy is an in-process native Afero adapter; current is a three-Meta/three-Data "
                "distributed cluster with one SDK writer. Ratios include that structural difference."
            ),
        })
    return rows


def preflight(args):
    provenance_started_ns = time.time_ns()
    legacy, current, provenance = verify_provenance(args)
    environment = environment_record(args)
    return {
        "version": REPORT_VERSION,
        "kind": "compactfs-legacy-singlewriter-vs-distributed-c1",
        "status": "planned_dry_run" if not args.execute else "running",
        "success": None,
        "started_utc": format_utc_nanoseconds(provenance_started_ns),
        "started_unix_seconds": provenance_started_ns / NANOSECONDS_PER_SECOND,
        "legacy_source": legacy,
        "current_source": current,
        "provenance": provenance,
        "environment": environment,
        "file_record_floor": file_record_floor(args),
        "configuration": {
            "rounds": args.rounds,
            "scales": list(args.scales),
            "payload_bytes": args.payload_bytes,
            "append_bytes": args.append_bytes,
            "verify_every": args.verify_every,
            "directory_page_size": 256,
            "legacy_engine": {"metadata": "bbolt", "codec": "raw", "chunk_bytes": 1 << 20,
                              "workers": 1, "write_queue": 64, "sync_backend": True,
                              "read_cache_bytes": 0},
            "current_engine": {"metadata": "bbolt", "codec": "raw", "chunk_bytes": 1 << 20,
                               "meta_processes": 3, "data_processes": 3, "writer_processes_per_stage": 1,
                               "sync_mode": "backend", "read_cache_bytes": 0, "writeback": False},
            "alternation": "variant order flips by round and scale; each variant uses a fresh volume and current cluster",
        },
        "architecture": {
            "legacy": "exact pre-distributed commit; native Afero, one process, Local backend, no RF3/Raft/lease/fencing",
            "current": "current distributed product; three Meta Raft voters, three RF3 Data processes, one SDK writer",
            "linearization": "legacy local metadata engine vs current Raft-committed metadata and RF3 backend receipts",
            "comparison_class": "same-host, adapter-normalized end-to-end operation latency and throughput; not an identical code-path A/B",
            "forbidden_label": "current c=1 must never be called the legacy single-writer implementation",
        },
        "comparison_limits": [
            "The legacy Afero adapter and current SDK expose different clients and confirmation boundaries.",
            "The legacy process contains one node; the current side intentionally retains three Meta and three Data processes even at c=1.",
            "Rename/delete path lookup and SDK RPC granularity are not byte-identical and remain explicitly attributed.",
            "Current sync is adapter-normalized to Lookup + OpenData + Sync(true) + Close; the legacy stage uses open+Sync+Close.",
            "Reads may consume host page cache. Caches are not dropped globally; alternating order and repeated rounds are the control.",
            "Current live_process CPU/RSS sums owned process observations; historical raws have no per-role split. New resources.processes rows, when present, retain sampled identity-bound role observations, not exact stage/lifetime coverage; writer_go is a subset. Legacy exposes only whole-process before/after totals rather than per-stage resources.",
            "Raft commit and fencing latency are not isolated; all current latency is end-to-end SDK/Gateway/Meta/RF3 work. No network partition or lease takeover is injected.",
            "The legacy full-volume disk observation and current Data-root checkpoint have different scopes, so the coordinator suppresses a single storage ratio.",
            "No physical power loss, RAID/EC, cross-host network, or distributed GC behavior is exercised by this comparison.",
            "The legacy source cannot interoperate with current distributed volumes and is measured on a separate fresh volume.",
        ],
        "rounds": [],
        "stages": [],
        "correctness": [],
        "errors": [],
    }


def execute(args, report):
    # Keep this before creating a run directory, building either ELF or starting
    # a workload, including callers which invoke execute without main/preflight.
    args.work_root = validate_execute_work_root(args.work_root)
    require_file_record_floor(args)
    run_root = Path(tempfile.mkdtemp(prefix="cpfs-oldcmp-", dir=args.work_root))
    report["run_root"] = str(run_root)
    (run_root / "home").mkdir()
    legacy, current, provenance = (
        report["legacy_source"], report["current_source"], report["provenance"]
    )
    legacy_rounds = []
    current_rounds = []
    current_binary_hashes = set()
    current_client_hashes = set()

    try:
        binary = build_legacy(run_root, legacy, provenance, args)
        report["legacy_binary"] = binary
        report["pair_order"] = []
        for round_index in range(args.rounds):
            for scale_index, scale in enumerate(args.scales):
                order = ("legacy", "current") if (round_index + scale_index) % 2 == 0 else ("current", "legacy")
                report["pair_order"].append({
                    "round": round_index + 1,
                    "scale": scale,
                    "order": list(order),
                })
                eprint(f"round {round_index + 1}/{args.rounds} scale={scale} order={order[0]}->{order[1]}")
                for variant in order:
                    started = time.time()
                    if variant == "legacy":
                        entry = run_legacy(run_root, round_index, scale, binary, args)
                        legacy_rounds.append(summarize_round(entry, legacy=True))
                    else:
                        entry = run_current(run_root, round_index, scale, current, provenance, args)
                        current_binary_hashes.add(entry["binary_sha256"])
                        current_client_hashes.add(entry["client_sha256"])
                        current_rounds.append(summarize_round(entry, legacy=False))
                        if not args.keep_current_work:
                            raw = entry.get("raw_work_directory")
                            if raw:
                                candidate = Path(raw).resolve()
                                if candidate.is_dir() and str(candidate).startswith(str(run_root.resolve()) + os.sep):
                                    shutil.rmtree(candidate)
                    eprint(f"  {variant}: {time.time() - started:.1f}s")
        if len(current_binary_hashes) != 1 or len(current_client_hashes) != 1:
            raise CompareError(
                f"current build hashes changed across rounds: binaries={sorted(current_binary_hashes)} "
                f"clients={sorted(current_client_hashes)}"
            )
        report["current_product_binary_sha256"] = next(iter(current_binary_hashes))
        report["current_client_binary_sha256"] = next(iter(current_client_hashes))
        report["rounds"] = {
            "legacy": [public_round_summary(item) for item in legacy_rounds],
            "current": [public_round_summary(item) for item in current_rounds],
        }
        merged_rounds = merge_round_records(legacy_rounds, current_rounds)
        report["stages"] = aggregate(merged_rounds, args.scales)
        report["storage_observation"] = storage_observation(merged_rounds)
        report["correctness"] = correctness_checks(report)
        report["success"] = True
        report["status"] = "pass"
    except BaseException as exc:
        report["success"] = False
        report["status"] = "fail"
        report["errors"].append(f"{type(exc).__name__}: {exc}")
        raise
    finally:
        finished_ns = time.time_ns()
        report["finished_utc"] = format_utc_nanoseconds(finished_ns)
        report["wall_seconds"] = round(
            finished_ns / NANOSECONDS_PER_SECOND - float(report["started_unix_seconds"]), 6
        )
        write_json_no_replace(args.output, report)
        eprint(f"report: {args.output}")
    return report


def merge_round_records(legacy_rounds, current_rounds):
    grouped = {}
    for item in legacy_rounds:
        grouped.setdefault((item["round"], item["scale"]), {})["legacy"] = item
    for item in current_rounds:
        grouped.setdefault((item["round"], item["scale"]), {})["current"] = item
    merged = []
    for key, value in sorted(grouped.items()):
        if "legacy" not in value or "current" not in value:
            raise CompareError(f"unpaired round/scale {key}")
        merged.append(value)
    return merged


def correctness_checks(report):
    checks = [
        "every recorded legacy and current report has success=true",
        "each configured round/scale appears exactly once for both variants",
        "every recorded round contains exactly one c=1 stage for every expected action",
        "random-read full-payload byte comparisons and write/append sampled checks succeeded",
        "legacy and current report operation, success and payload counts match the configured scale",
        "list entries equal the configured scale on both variants",
        "current product and client binaries retained one SHA-256 each across all rounds",
        "legacy helper ELF and linked provenance retained one identity across all rounds",
        "runner-created legacy volumes and current cluster roots were fresh for every run",
        "source commits and trees were clean before execution",
    ]
    configuration = report.get("configuration") or {}
    configured_scales = tuple(int(value) for value in configuration.get("scales") or [])
    configured_rounds = int(configuration.get("rounds") or 0)
    payload_bytes = int(configuration.get("payload_bytes") or 0)
    append_bytes = int(configuration.get("append_bytes") or 0)
    verify_every = int(configuration.get("verify_every") or 0)
    if (not configured_scales or configured_rounds < 1 or payload_bytes < 1 or
            append_bytes < 1 or verify_every < 1):
        raise CompareError("report lacks configured rounds/scales/payloads/verification interval")
    expected_pairs = {
        (round_number, scale)
        for round_number in range(1, configured_rounds + 1)
        for scale in configured_scales
    }
    expected_actions = set(ACTIONS)
    expected_stage_keys = {(action, scale) for action in ACTIONS for scale in configured_scales}

    published_rounds = report.get("rounds") or {}
    binary_hashes = {}
    client_hashes = {}
    for variant in ("legacy", "current"):
        rows = published_rounds.get(variant) or []
        seen = set()
        for row in rows:
            key = (int(row.get("round", 0)), int(row.get("scale", 0)))
            if key not in expected_pairs:
                raise CompareError(f"unexpected round/scale {key} for {variant}")
            if key in seen:
                raise CompareError(f"duplicate round/scale {key} for {variant}")
            seen.add(key)
            if not row.get("success"):
                raise CompareError(f"{variant} round/scale {key} is not successful")
            stages = row.get("stages")
            if not isinstance(stages, list):
                raise CompareError(f"{variant} round/scale {key} has no published stage list")
            actions = []
            for stage in stages:
                if not isinstance(stage, dict):
                    raise CompareError(f"{variant} round/scale {key} has a malformed stage")
                if int(stage.get("scale", 0)) != key[1]:
                    raise CompareError(f"{variant} round/scale {key} contains a foreign-scale stage")
                actions.append(str(stage.get("action")))
            if len(actions) != len(expected_actions) or set(actions) != expected_actions:
                missing = sorted(expected_actions - set(actions))
                extra = sorted(set(actions) - expected_actions)
                raise CompareError(
                    f"incomplete action coverage {variant} round/scale {key}: "
                    f"missing={missing} extra={extra} duplicates={len(actions) - len(set(actions))}"
                )
            source = report.get(f"{variant}_source") or {}
            if row.get("binary_source_commit") != source.get("commit"):
                raise CompareError(f"{variant} round/scale {key} source commit does not match")
            if row.get("binary_source_tree") != source.get("tree"):
                raise CompareError(f"{variant} round/scale {key} source tree does not match")
            if not row.get("binary_sha256"):
                raise CompareError(f"{variant} round/scale {key} lacks an ELF SHA-256")
            binary_hashes.setdefault(variant, set()).add(row["binary_sha256"])
            if variant == "legacy":
                samples = row.get("sample_verification") or {}
                expected_samples = (key[1] + verify_every - 1) // verify_every
                if (int(samples.get("stage_count", 0)) != 3 or
                        int(samples.get("operations", 0)) != 3 * expected_samples or
                        int(samples.get("successes", 0)) != 3 * expected_samples or
                        int(samples.get("verified_operations", 0)) != 3 * expected_samples or
                        len(samples.get("verification") or []) != 3):
                    raise CompareError(
                        f"legacy round/scale {key} lacks exact positive sampled verification evidence: "
                        f"expected 3 stages x {expected_samples} checks, got {samples}"
                    )
            if variant == "current":
                if not row.get("client_binary_sha256"):
                    raise CompareError(f"current round/scale {key} lacks a client ELF SHA-256")
                for field in ("summary_path", "summary_sha256", "manifest_path", "manifest_sha256"):
                    if not row.get(field):
                        raise CompareError(f"current round/scale {key} lacks {field}")
                client_hashes.setdefault(variant, set()).add(row["client_binary_sha256"])
        if seen != expected_pairs:
            missing = sorted(expected_pairs - seen)
            raise CompareError(f"missing {variant} round/scale records: {missing}")

    if len(binary_hashes.get("legacy", set())) != 1:
        raise CompareError("legacy helper ELF SHA-256 changed across rounds")
    if len(binary_hashes.get("current", set())) != 1:
        raise CompareError("current product ELF SHA-256 changed across rounds")
    if len(client_hashes.get("current", set())) != 1:
        raise CompareError("current client ELF SHA-256 changed across rounds")
    legacy_binary = (report.get("legacy_binary") or {}).get("sha256")
    if binary_hashes["legacy"] != {legacy_binary}:
        raise CompareError("legacy round ELF SHA-256 does not match the imported helper")
    if binary_hashes["current"] != {report.get("current_product_binary_sha256")}:
        raise CompareError("current round ELF SHA-256 does not match the published product")
    if client_hashes["current"] != {report.get("current_client_binary_sha256")}:
        raise CompareError("current round client SHA-256 does not match the published client")
    provenance = report.get("provenance") or {}
    for variant, expected in (
        ("legacy", provenance.get("harness_go_sha256")),
        ("current", provenance.get("current_benchmark_sha256")),
    ):
        observed = {row.get("harness_source_sha256") for row in published_rounds.get(variant) or []}
        if observed != {expected}:
            raise CompareError(f"{variant} harness SHA-256 changed or is missing across rounds")

    observed_stage_keys = set()
    for row in report.get("stages") or []:
        key = (str(row.get("action")), int(row.get("scale", 0)))
        if key in observed_stage_keys:
            raise CompareError(f"duplicate aggregate stage {key}")
        observed_stage_keys.add(key)
        if key not in expected_stage_keys:
            raise CompareError(f"unexpected aggregate stage {key}")
        if row["legacy"]["operations"] != row["current"]["operations"] and key[0] != "list":
            raise CompareError(
                f"operation count mismatch {key[0]} n={key[1]}: "
                f"{row['legacy']['operations']} != {row['current']['operations']}"
            )
        expected_counts = [key[1]] * configured_rounds
        for variant in ("legacy", "current"):
            observed = row[variant]
            if observed.get("operations") != expected_counts:
                raise CompareError(
                    f"{variant} {key[0]} n={key[1]} operation counts "
                    f"{observed.get('operations')} != {expected_counts}"
                )
            if observed.get("successes") != expected_counts:
                raise CompareError(
                    f"{variant} {key[0]} n={key[1]} success counts "
                    f"{observed.get('successes')} != {expected_counts}"
                )
        if key[0] in {"random_read", "random_write", "write", "append"}:
            expected_bytes = key[1] * (append_bytes if key[0] == "append" else payload_bytes)
            expected_byte_counts = [expected_bytes] * configured_rounds
            expected_verified = ([key[1]] * configured_rounds if key[0] == "random_read"
                                 else None)
            expected_sampled = (
                [(key[1] + 63) // 64] * configured_rounds
                if key[0] in {"random_write", "append", "write"} else None
            )
            for variant in ("legacy", "current"):
                observed = row[variant].get("bytes")
                if observed != expected_byte_counts:
                    raise CompareError(
                        f"payload byte mismatch {variant} {key[0]} n={key[1]}: "
                        f"{observed} != {expected_byte_counts}"
                    )
                verified = row[variant].get("verified_operations") or []
                if len(verified) != configured_rounds:
                    raise CompareError(
                        f"missing verification count {variant} {key[0]} n={key[1]}: {verified}"
                    )
                if variant == "current" or key[0] == "random_read":
                    wanted = expected_verified if key[0] == "random_read" else None
                    if any(int(count) < 1 for count in verified):
                        raise CompareError(
                            f"no positive verification count {variant} {key[0]} n={key[1]}: {verified}"
                        )
                    if wanted is not None and verified != wanted:
                        raise CompareError(
                            f"verification count mismatch {variant} {key[0]} n={key[1]}: "
                            f"{verified} != {wanted}"
                        )
                    if variant == "current" and expected_sampled is not None and verified != expected_sampled:
                        raise CompareError(
                            f"sampled verification count mismatch {variant} {key[0]} n={key[1]}: "
                            f"{verified} != {expected_sampled}"
                        )
        if key[0] == "list":
            expected_entries = [key[1]] * configured_rounds
            for variant in ("legacy", "current"):
                observed = row[variant]
                if observed.get("entries") != expected_entries:
                    raise CompareError(
                        f"list entry mismatch {variant} n={key[1]}: "
                        f"{observed.get('entries')} != {expected_entries}"
                    )
                pages = observed.get("pages") or []
                if len(pages) != configured_rounds or any(int(page) < 1 for page in pages):
                    raise CompareError(f"list page evidence missing for {variant} n={key[1]}: {pages}")
    if observed_stage_keys != expected_stage_keys:
        missing = sorted(expected_stage_keys - observed_stage_keys)
        raise CompareError(f"incomplete aggregate action coverage: missing={missing}")
    return checks


def main(argv=None):
    args = parse_args(argv)
    report = preflight(args)
    if not args.execute:
        write_json_no_replace(args.output, report)
        eprint("dry-run complete; no benchmark, FUSE, RAID, or cluster processes were started")
        eprint(f"plan: {args.output}")
        return 0
    execute(args, report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
