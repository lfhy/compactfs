#!/usr/bin/env python3
"""Verify CompactFS's userspace NBD export through a real Linux /dev/nbdN.

The runner owns exactly one idle NBD device, a private mount namespace, one
fresh CompactFS block volume and one ext4 filesystem. It never selects or
detaches a pre-existing active NBD connection. The non-destructive preparation
checks may run while another benchmark is active; start_real rejects that
state before touching a device or mounting a filesystem.

The test writes deterministic files from several real processes, fsyncs them,
flushes through ext4, unmounts, stops the NBD daemon, then reattaches the same
metadata/backend with the cache disabled and verifies e2fsck and byte hashes.
This proves the single-host kernel NBD path and its backend-sync boundary. It
does not prove physical power loss, torn writes, multi-host block fencing or
performance.
"""

import argparse
import ctypes
import hashlib
import json
import os
import pathlib
import re
import secrets
import shutil
import signal
import stat
import subprocess
import sys
import time

ALLOWED_ROOT = pathlib.Path("/srv/compactfs-xfs/disk4")
TOKEN_RE = re.compile(r"^[0-9a-f]{32}$")
DEVICE_RE = re.compile(r"^/dev/nbd([0-9]+)$")
BLOCK_SIZE = 512
DEFAULT_VOLUME_BYTES = 256 << 20
DEFAULT_FILE_BYTES = 16 << 20
COMMANDS = []


class HarnessError(RuntimeError):
    pass


class OwnershipError(HarnessError):
    pass


def utc_now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha256_file(path):
    digest = hashlib.sha256()
    with pathlib.Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def write_new_atomic(path, value, mode=0o600):
    """Publish a complete file with link(2) no-replace semantics."""
    path = pathlib.Path(path)
    data = value.encode() if isinstance(value, str) else bytes(value)
    temporary = path.with_name("." + path.name + ".tmp-" + secrets.token_hex(8))
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(temporary, flags, mode)
    try:
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short write while publishing " + str(path))
            view = view[written:]
        os.fsync(fd)
    except BaseException:
        os.close(fd)
        try:
            temporary.unlink()
        except OSError:
            pass
        raise
    else:
        os.close(fd)
    try:
        os.link(temporary, path, follow_symlinks=False)
        parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        try:
            os.fsync(parent)
        finally:
            os.close(parent)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def read_bounded(path, limit=1 << 20):
    path = pathlib.Path(path)
    fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0))
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
            raise HarnessError("file has unexpected type or size: " + str(path))
        chunks = []
        remaining = info.st_size + 1
        while remaining:
            chunk = os.read(fd, min(remaining, 64 << 10))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        data = b"".join(chunks)
        if len(data) != info.st_size:
            raise HarnessError("short read: " + str(path))
        return data
    finally:
        os.close(fd)


def process_info(pid):
    try:
        raw = pathlib.Path(f"/proc/{pid}/stat").read_text()
        fields = raw.rsplit(") ", 1)[1].split()
        return {
            "pid": pid,
            "state": fields[0],
            "ppid": int(fields[1]),
            "pgid": int(fields[2]),
            "start_ticks": int(fields[19]),
        }
    except (OSError, IndexError, ValueError):
        return None


def process_argv(pid, limit=256 << 10):
    try:
        raw = pathlib.Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError:
        return None
    if len(raw) > limit:
        return None
    return [part.decode(errors="replace") for part in raw.split(b"\0") if part]


def process_visible_argv(argv):
    """Match /proc/PID/cmdline, which omits empty argument strings."""
    return [str(item) for item in argv if str(item)]


def run(argv, timeout, cwd=None, env=None, check=True):
    started = time.monotonic()
    process = subprocess.Popen(
        [str(item) for item in argv],
        cwd=None if cwd is None else str(cwd),
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    timed_out = False
    try:
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        timed_out = True
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        stdout, stderr = process.communicate(timeout=10)
    record = {
        "argv": [str(item) for item in argv],
        "cwd": None if cwd is None else str(cwd),
        "exit_code": process.returncode,
        "timed_out": timed_out,
        "seconds": round(time.monotonic() - started, 6),
        "stdout": stdout.decode(errors="replace")[: (64 << 10)],
        "stderr": stderr.decode(errors="replace")[: (64 << 10)],
    }
    COMMANDS.append(record)
    if timed_out:
        raise HarnessError("command timed out: " + json.dumps(record["argv"]))
    if check and process.returncode != 0:
        raise HarnessError("command failed: " + json.dumps(record["argv"]) + "\n" + record["stderr"])
    return record


def copy_owned_file(source, destination):
    source = pathlib.Path(source)
    destination = pathlib.Path(destination)
    input_fd = os.open(source, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC | os.O_NOFOLLOW
    output_fd = os.open(destination, flags, 0o700)
    try:
        while True:
            block = os.read(input_fd, 1 << 20)
            if not block:
                break
            view = memoryview(block)
            while view:
                written = os.write(output_fd, view)
                if written <= 0:
                    raise OSError("short write while preserving binary")
                view = view[written:]
        os.fsync(output_fd)
    finally:
        os.close(input_fd)
        os.close(output_fd)
    if sha256_file(source) != sha256_file(destination):
        raise HarnessError("preserved binary digest changed")
    return destination


def unshare_private_mount_namespace():
    before = os.readlink("/proc/self/ns/mnt")
    libc = ctypes.CDLL(None, use_errno=True)
    libc.unshare.argtypes = [ctypes.c_int]
    libc.mount.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_ulong, ctypes.c_char_p]
    clone_new_ns = 0x00020000
    if libc.unshare(clone_new_ns) != 0:
        code = ctypes.get_errno()
        raise HarnessError(f"unshare(CLONE_NEWNS) failed: {os.strerror(code)}")
    ms_rec = 16384
    ms_private = 1 << 18
    if libc.mount(None, b"/", None, ms_rec | ms_private, None) != 0:
        code = ctypes.get_errno()
        raise HarnessError(f"making mount propagation private failed: {os.strerror(code)}")
    after = os.readlink("/proc/self/ns/mnt")
    if before == after:
        raise HarnessError("unshare did not produce a new mount namespace")
    return {"before": before, "after": after}


def path_identity(path):
    info = os.lstat(path)
    return {
        "path": str(path),
        "device": info.st_dev,
        "inode": info.st_ino,
        "uid": info.st_uid,
        "gid": info.st_gid,
        "mode": oct(stat.S_IMODE(info.st_mode)),
    }


def create_run_root(args):
    parent = ALLOWED_ROOT.resolve(strict=True)
    if not parent.is_dir() or os.stat(parent).st_dev == 0:
        raise HarnessError("allowed evidence root is not a directory")
    token = secrets.token_hex(16)
    root = parent / ("cpfs-nbd-realdevice-" + token)
    root.mkdir(mode=0o700, exist_ok=False)
    if root.resolve(strict=True).parent != parent:
        raise OwnershipError("new run root escaped the allowed parent")
    return token, root, path_identity(root)


def safe_remove_tree(root, token, expected_identity=None):
    root = pathlib.Path(root)
    if not TOKEN_RE.fullmatch(token) or root.name != "cpfs-nbd-realdevice-" + token:
        raise OwnershipError("refusing to remove a directory without the owned token")
    parent = ALLOWED_ROOT.resolve(strict=True)
    if root.resolve(strict=False).parent != parent:
        raise OwnershipError("refusing to remove a directory outside the allowed parent")
    try:
        info = os.lstat(root)
    except FileNotFoundError:
        return
    if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
        raise OwnershipError("owned run root changed type")
    if expected_identity and (info.st_dev, info.st_ino) != (expected_identity["device"], expected_identity["inode"]):
        raise OwnershipError("owned run root inode changed")
    for mount in mount_records():
        target = pathlib.Path(mount["target"])
        if target == root or root in target.parents:
            raise OwnershipError("refusing to remove an owned root with a live mount: " + json.dumps(mount))
    shutil.rmtree(root)


def unescape_mountinfo(value):
    return re.sub(r"\\([0-7]{3})", lambda match: chr(int(match.group(1), 8)), value)


def mount_records(path=None, text=None):
    if text is None:
        text = pathlib.Path("/proc/self/mountinfo").read_text()
    records = []
    for line in text.splitlines():
        before, separator, after = line.partition(" - ")
        if not separator:
            continue
        fields, extra = before.split(), after.split()
        if len(fields) < 6 or len(extra) < 3:
            continue
        target = unescape_mountinfo(fields[4])
        if path is not None and target != str(path):
            continue
        records.append({
            "mount_id": fields[0],
            "source": unescape_mountinfo(extra[1]),
            "fstype": unescape_mountinfo(extra[0]),
            "target": target,
            "options": fields[5],
        })
    return records


def parse_nbd_device(device):
    match = DEVICE_RE.fullmatch(str(device))
    if match is None:
        raise ValueError("device must be exactly /dev/nbdN")
    if str(pathlib.Path(device)) != str(device):
        raise ValueError("device path is not canonical")
    return int(match.group(1))


def sysfs_device(device):
    parse_nbd_device(device)
    return pathlib.Path("/sys/class/block") / pathlib.Path(device).name


def read_optional(path):
    try:
        return pathlib.Path(path).read_text().strip()
    except FileNotFoundError:
        return None


def device_state(device):
    sysfs = sysfs_device(device)
    try:
        info = os.stat(device)
        resolved_sysfs = sysfs.resolve(strict=True)
    except OSError as error:
        raise OwnershipError(f"NBD device is absent: {error}") from error
    if not stat.S_ISBLK(info.st_mode):
        raise OwnershipError("NBD path is not a block device")
    size = read_optional(sysfs / "size")
    pid = read_optional(sysfs / "pid")
    holders = sorted(entry.name for entry in (sysfs / "holders").iterdir())
    partitions = sorted(entry.name for entry in pathlib.Path("/sys/class/block").glob(pathlib.Path(device).name + "p*"))
    mounts = [record for record in mount_records() if record["source"] in {device, str(resolved_sysfs)} or record["source"].startswith(device + "p")]
    openers = []
    for proc in pathlib.Path("/proc").glob("[0-9]*"):
        try:
            for fd in (proc / "fd").iterdir():
                try:
                    if os.readlink(fd).rstrip(" (deleted)") == device:
                        openers.append(int(proc.name))
                        break
                except OSError:
                    continue
        except OSError:
            continue
    return {
        "device": device,
        "sysfs": str(resolved_sysfs),
        "rdev": info.st_rdev,
        "mode": oct(stat.S_IMODE(info.st_mode)),
        "size_sectors": None if size is None else int(size),
        "pid": 0 if pid in (None, "") else int(pid),
        "holders": holders,
        "partitions": partitions,
        "mounts": mounts,
        "openers": sorted(set(openers)),
    }


def require_idle_device(device):
    state = device_state(device)
    if state["size_sectors"] != 0:
        raise OwnershipError("refusing a non-zero NBD device: " + json.dumps(state))
    if state["pid"] != 0:
        raise OwnershipError("refusing an NBD device with a connected owner: " + json.dumps(state))
    if state["holders"] or state["partitions"] or state["mounts"] or state["openers"]:
        raise OwnershipError("refusing an NBD device with holders, partitions, mounts or openers: " + json.dumps(state))
    return state


def detect_active_benchmarks():
    markers = (
        "benchmark-multiwriter.py",
        "verify-weighted-cluster.py",
        "verify-native-block-fsync.py",
        "verify-vm-powerloss.py",
        "verify-xfstests.py",
        "qemu-system",
    )
    conflicts = []
    for proc in pathlib.Path("/proc").glob("[0-9]*"):
        pid = int(proc.name)
        if pid == os.getpid():
            continue
        argv = process_argv(pid)
        if not argv:
            continue
        joined = " ".join(argv)
        if any(marker in joined for marker in markers):
            conflicts.append({"pid": pid, "argv": argv[:16]})
    return conflicts


def ensure_tools():
    names = ("go", "git", "modprobe", "mkfs.ext4", "e2fsck", "mount", "umount", "blockdev", "fstrim", "sync")
    tools = {name: shutil.which(name) for name in names}
    missing = [name for name in names if tools[name] is None]
    if missing:
        raise HarnessError("missing required tools: " + ", ".join(missing))
    if os.geteuid() != 0:
        raise HarnessError("real NBD verification requires root")
    return {name: str(path) for name, path in tools.items()}


def ensure_nbd_module(tools, report):
    module = pathlib.Path("/sys/module/nbd")
    if not module.is_dir():
        run([tools["modprobe"], "nbd", "nbds_max=4", "max_part=0"], timeout=30)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and not module.is_dir():
        time.sleep(0.05)
    if not module.is_dir():
        raise HarnessError("nbd kernel module did not appear")
    report["nbd_module"] = {
        "present": True,
        "nbds_max": read_optional(module / "parameters" / "nbds_max"),
        "max_part": read_optional(module / "parameters" / "max_part"),
        "version": read_optional(module / "version"),
    }


def select_device(requested, report):
    candidates = []
    for path in sorted(pathlib.Path("/dev").glob("nbd[0-9]*"), key=lambda p: parse_nbd_device(str(p)) if DEVICE_RE.fullmatch(str(p)) else 1 << 30):
        if not DEVICE_RE.fullmatch(str(path)):
            continue
        try:
            candidates.append(require_idle_device(str(path)))
        except OwnershipError as error:
            candidates.append({"device": str(path), "idle": False, "reason": str(error)})
    report["candidate_devices"] = candidates
    if requested:
        requested = str(pathlib.Path(requested))
        parse_nbd_device(requested)
        state = require_idle_device(requested)
        return state
    idle = [item for item in candidates if "size_sectors" in item]
    if not idle:
        raise OwnershipError("no idle /dev/nbdN device; existing devices are never replaced")
    return idle[0]


def wait_nbd_idle(device, timeout=30):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = device_state(device)
        if last["size_sectors"] == 0 and last["pid"] == 0 and not last["holders"] and not last["mounts"] and not last["openers"]:
            return last
        time.sleep(0.05)
    raise OwnershipError("owned NBD device did not return to idle: " + json.dumps(last))


def require_server_identity(record, stage):
    current = process_info(record["pid"])
    if current is None:
        raise OwnershipError(f"NBD server vanished before {stage}")
    if current["start_ticks"] != record["start_ticks"] or current["pgid"] != record["pgid"]:
        raise OwnershipError(f"refusing {stage}: NBD server start time or process group changed")
    argv = process_argv(record["pid"])
    if not argv or argv != record["expected_argv"]:
        raise OwnershipError(f"refusing {stage}: NBD server argv changed")
    return current


def wait_server_leader(process, expected_argv, timeout=10):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise HarnessError(f"NBD server exited during exec with status {process.returncode}")
        info = process_info(process.pid)
        argv = process_argv(process.pid)
        last = {"process": info, "argv": argv}
        if info is not None and info["pgid"] == process.pid and argv == expected_argv:
            return info, argv
        time.sleep(0.02)
    raise HarnessError("NBD server did not become a matching process-group leader: " + json.dumps(last))


def start_server(binary, state, device, size_text, read_only, log_path):
    config = state / "config.toml"
    if not config.exists():
        write_new_atomic(config, "")
    argv = [
        binary, "blk", "serve", "--config", config,
        "--name", "disk0", "--backend-type", "local",
        "--backend", state / "backend", "--metadata", state / "metadata.db",
        "--chunk-size", "64KiB", "--codec", "none", "--sync-mode", "backend",
        "--unix", state / "nbd.sock", "--device", device,
        "--connections", "4", "--io-workers", "32", "--max-connections", "128",
    ]
    if read_only:
        argv += ["--read-only", "--cache", ""]
    else:
        argv += ["--cache", state / "cache", "--cache-bytes", "128MiB", "--size", size_text]
    launch_argv = [str(item) for item in argv]
    expected_argv = process_visible_argv(launch_argv)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC | os.O_NOFOLLOW
    fd = os.open(log_path, flags, 0o600)
    try:
        process = subprocess.Popen(
            launch_argv,
            stdin=subprocess.DEVNULL,
            stdout=fd,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    finally:
        os.close(fd)
    try:
        info, observed_argv = wait_server_leader(process, expected_argv)
    except BaseException:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
        raise
    return {
        "process": process,
        "pid": process.pid,
        "start_ticks": info["start_ticks"],
        "pgid": info["pgid"],
        "argv": observed_argv,
        "expected_argv": expected_argv,
        "log": str(log_path),
    }


def wait_attached(record, device, expected_bytes, timeout=90):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        process = record["process"]
        if process.poll() is not None:
            log = read_bounded(record["log"], 1 << 20).decode(errors="replace")
            raise HarnessError(f"NBD server exited before attach ({process.returncode}):\n{log}")
        require_server_identity(record, "NBD attach")
        last = device_state(device)
        if last["size_sectors"] == expected_bytes // BLOCK_SIZE and last["pid"] > 0:
            if pathlib.Path(f"/proc/{process.pid}/task/{last['pid']}").is_dir():
                record["kernel_pid"] = last["pid"]
                record["attached"] = last
                return
        time.sleep(0.05)
    raise HarnessError("timed out waiting for the owned kernel NBD attachment: " + json.dumps(last))


def stop_server(record, device, timeout=45):
    if record is None:
        return {"stopped": True, "already_absent": True}
    process = record["process"]
    current = process_info(process.pid)
    if current is None:
        try:
            process.wait(timeout=1)
        except subprocess.TimeoutExpired:
            pass
        idle = wait_nbd_idle(device)
        return {"stopped": True, "exit_code": process.returncode, "already_absent": True, "idle": idle}
    require_server_identity(record, "NBD server termination")
    if record.get("kernel_pid") is not None:
        attached = device_state(device)
        if attached["pid"] != record["kernel_pid"]:
            raise OwnershipError("refusing to stop an NBD server after the kernel attachment changed: " + json.dumps(attached))
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        process.wait(timeout=timeout)
        forced = False
    except subprocess.TimeoutExpired:
        require_server_identity(record, "forced NBD server termination")
        os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=10)
        forced = True
    idle = wait_nbd_idle(device)
    return {"stopped": True, "exit_code": process.returncode, "forced_kill": forced, "idle": idle}


def source_snapshot(repo):
    head = run(["git", "rev-parse", "HEAD"], timeout=10, cwd=repo)["stdout"].strip()
    status = run(["git", "status", "--short"], timeout=10, cwd=repo)["stdout"]
    return {"repo": str(repo), "head": head, "status_short": status}


def build_clean_worktree(repo, root, head, report):
    worktree = root / "src"
    try:
        # Go does not stamp VCS metadata when .git is a worktree pointer file.
        # A shared local clone checks out the same commit with a real gitdir so
        # the preserved binary can be tied to the clean source revision.
        run(["git", "clone", "--shared", "--no-checkout", str(repo), str(worktree)], timeout=120)
        run(["git", "checkout", "--detach", head], timeout=60, cwd=worktree)
        observed = run(["git", "rev-parse", "HEAD"], timeout=10, cwd=worktree)["stdout"].strip()
        status = run(["git", "status", "--porcelain"], timeout=10, cwd=worktree)["stdout"]
        if observed != head or status.strip():
            raise HarnessError("build worktree is not clean at the selected commit")
        env = os.environ.copy()
        env["CGO_ENABLED"] = "0"
        env["GOWORK"] = "off"
        version = run(["go", "version"], timeout=10, env=env)["stdout"].strip()
        binary = worktree / "bin" / "compactfs"
        binary.parent.mkdir(mode=0o700, exist_ok=True)
        run(["go", "build", "-trimpath", "-o", str(binary), "."], timeout=900, cwd=worktree, env=env)
        info = run(["go", "version", "-m", str(binary)], timeout=10, env=env)["stdout"]
        if head not in info or "vcs.modified=false" not in info:
            raise HarnessError("built binary does not carry the expected clean VCS revision")
        report["source"]["worktree"] = str(worktree)
        report["source"]["worktree_clean"] = True
        artifact = report["evidence"] and pathlib.Path(report["evidence"]) / "compactfs"
        if not artifact:
            raise HarnessError("evidence directory is not initialized")
        preserved = copy_owned_file(binary, artifact)
        artifact_info = run(["go", "version", "-m", str(preserved)], timeout=10, env=env)["stdout"]
        if head not in artifact_info or "vcs.modified=false" not in artifact_info:
            raise HarnessError("preserved binary build metadata changed")
        report["build"] = {
            "go_version": version,
            "worktree_path": str(binary),
            "artifact_path": str(preserved),
            "sha256": sha256_file(preserved),
            "go_version_m": artifact_info,
        }
        return worktree, preserved
    except BaseException as error:
        report["build_worktree_error_cleanup"] = {"error": type(error).__name__ + ": " + str(error)}
        try:
            remove_clean_checkout(root, worktree)
            report["build_worktree_error_cleanup"]["removed"] = not worktree.exists()
        except BaseException as cleanup:
            report["build_worktree_error_cleanup"]["cleanup_error"] = type(cleanup).__name__ + ": " + str(cleanup)
        raise


def remove_clean_checkout(root, checkout):
    root = pathlib.Path(root)
    checkout = pathlib.Path(checkout)
    if not checkout.exists():
        return False
    if checkout.is_symlink():
        raise OwnershipError("refusing to remove a symlinked build checkout")
    if checkout.resolve(strict=True).parent != root.resolve(strict=True):
        raise OwnershipError("refusing to remove a build checkout outside its owned root")
    shutil.rmtree(checkout)
    return True


def require_first_stats(stats, expected_write_bytes):
    if (stats.get("errors") != 0 or stats.get("requests", 0) < 1 or
            stats.get("flushes", 0) < 1 or stats.get("trims", 0) < 1 or
            stats.get("write_bytes", 0) < expected_write_bytes):
        raise HarnessError("first NBD stats do not support flush/trim/write coverage: " + json.dumps(stats))


def pattern_block(seed, block_index, length=1 << 20):
    base = hashlib.sha256(f"{seed}:{block_index}".encode()).digest()
    repeat = (length + len(base) - 1) // len(base)
    return (base * repeat)[:length]


def write_pattern_file(path, size, seed):
    if size <= 0 or size % (1 << 20):
        raise ValueError("deterministic worker size must be a positive MiB multiple")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC
    fd = os.open(path, flags, 0o600)
    digest = hashlib.sha256()
    blocks = size // (1 << 20)
    try:
        for index in range(blocks):
            block = pattern_block(seed, index)
            view = memoryview(block)
            offset = index << 20
            while view:
                written = os.pwrite(fd, view, offset)
                if written <= 0:
                    raise OSError("short deterministic-file write")
                offset += written
                view = view[written:]
            digest.update(block)
        os.fsync(fd)
    finally:
        os.close(fd)
    return digest.hexdigest()


def run_write_worker(path, size, seed, result_path):
    digest = write_pattern_file(path, size, seed)
    write_new_atomic(result_path, json.dumps({"path": str(path), "size": size, "sha256": digest}) + "\n")
    return 0


def start_write_workers(state, mountpoint, count, size, report):
    workers = []
    for index in range(count):
        name = f"data-{index}.bin"
        path = mountpoint / name
        seed = f"nbd-{state.name}-{index}"
        result = state / f"worker-{index}.json"
        argv = [sys.executable, "-B", str(pathlib.Path(__file__).resolve()), "__nbd_write_worker__", str(path), str(size), seed, str(result)]
        env = os.environ.copy()
        env["PYTHONDONTWRITEBYTECODE"] = "1"
        process = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, start_new_session=True)
        info = process_info(process.pid)
        if info is None or info["pgid"] != process.pid:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait(timeout=5)
            raise HarnessError("write worker did not become a process-group leader")
        workers.append({"index": index, "process": process, "pid": process.pid, "start_ticks": info["start_ticks"], "pgid": info["pgid"], "result": result})
    records = []
    for worker in workers:
        try:
            stdout, stderr = worker["process"].communicate(timeout=180)
        except subprocess.TimeoutExpired:
            current = process_info(worker["pid"])
            if current and current["start_ticks"] == worker["start_ticks"] and current["pgid"] == worker["pgid"]:
                os.killpg(worker["pid"], signal.SIGKILL)
            worker["process"].wait(timeout=10)
            raise HarnessError("write worker timed out")
        if worker["process"].returncode != 0:
            raise HarnessError("write worker failed: " + stderr.decode(errors="replace"))
        result = json.loads(read_bounded(worker["result"]))
        records.append({"pid": worker["pid"], "start_ticks": worker["start_ticks"], "exit_code": worker["process"].returncode, **result})
    report["write_workers"] = records
    return records


def fsync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def verify_files(mountpoint, expected, report_key, report):
    observed = []
    for record in expected:
        path = mountpoint / pathlib.Path(record["path"]).name
        info = os.stat(path)
        if info.st_size != record["size"]:
            raise HarnessError(f"size mismatch for {path}: {info.st_size} != {record['size']}")
        digest = sha256_file(path)
        if digest != record["sha256"]:
            raise HarnessError(f"SHA-256 mismatch for {path}: {digest} != {record['sha256']}")
        observed.append({"path": str(path), "size": info.st_size, "sha256": digest})
    report[report_key] = observed


def parse_server_stats(log_path):
    text = read_bounded(log_path, 1 << 20).decode(errors="replace")
    marker = "compactfs blk stopped "
    lines = [line for line in text.splitlines() if marker in line]
    if not lines:
        raise HarnessError("NBD server log has no final stats")
    try:
        return json.loads(lines[-1].split(marker, 1)[1])
    except json.JSONDecodeError as error:
        raise HarnessError("invalid NBD server stats JSON: " + lines[-1]) from error


def verify_mount(device, mountpoint):
    records = mount_records(mountpoint)
    if len(records) != 1:
        raise OwnershipError(f"expected one mount at {mountpoint}: {records}")
    record = records[0]
    if record["fstype"] != "ext4" or record["source"] != device:
        raise OwnershipError("mount source/type mismatch: " + json.dumps(record))
    return record


def unmount_owned(device, mountpoint, tools):
    if not mount_records(mountpoint):
        return {"unmounted": True, "already_absent": True}
    verify_mount(device, mountpoint)
    run([tools["umount"], str(mountpoint)], timeout=120)
    if mount_records(mountpoint):
        raise OwnershipError("owned mount survived umount")
    return {"unmounted": True, "already_absent": False}


def setup_filesystem(tools, device, mountpoint):
    run([tools["blockdev"], "--flushbufs", device], timeout=30)
    size = int(run([tools["blockdev"], "--getsize64", device], timeout=30)["stdout"].strip())
    run([tools["mkfs.ext4"], "-F", "-q", "-L", "cpfsnbd", "-E", "lazy_itable_init=0,lazy_journal_init=0", device], timeout=180)
    mountpoint.mkdir(mode=0o700, exist_ok=False)
    run([tools["mount"], "-t", "ext4", "-o", "rw,noatime,nodiratime,commit=1", device, str(mountpoint)], timeout=60)
    record = verify_mount(device, str(mountpoint))
    record["blockdev_bytes"] = size
    return record


def main(argv=None):
    if argv is None:
        argv = sys.argv[1:]
    if argv and argv[0] == "__nbd_write_worker__":
        if len(argv) != 5:
            raise SystemExit("internal worker requires path size seed result")
        return run_write_worker(pathlib.Path(argv[1]), int(argv[2]), argv[3], pathlib.Path(argv[4]))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=pathlib.Path, default=pathlib.Path(__file__).resolve().parents[1])
    parser.add_argument("--device", default="", help="mount an idle /dev/nbdN; default selects /dev/nbd0")
    parser.add_argument("--workers", type=int, default=4, help="independent write processes (default 4)")
    parser.add_argument("--file-mib", type=int, default=DEFAULT_FILE_BYTES >> 20, help="MiB per worker file (default 16)")
    parser.add_argument("--yes", action="store_true", help="acknowledge root, mkfs, mount and NBD device use")
    args = parser.parse_args(argv)
    if not args.yes:
        parser.error("--yes is required for mkfs, mount and /dev/nbdN operations")
    if args.workers < 1 or args.workers > 16:
        parser.error("--workers must be 1..16")
    if args.file_mib < 1 or args.file_mib > 256:
        parser.error("--file-mib must be 1..256")
    repo = args.repo.resolve(strict=True)
    runner_path = pathlib.Path(__file__).resolve()
    report = {
        "format": "compactfs-nbd-real-device-v1",
        "started_utc": utc_now(),
        "scope": "single host, real /dev/nbdN, private mount namespace, fresh CompactFS block volume and ext4",
        "claims": [],
        "not_proven": [
            "physical power loss, machine crash, torn writes or storage-controller cache loss",
            "multi-host shared block-device fencing; ordinary block filesystems must not be mounted writable from multiple hosts",
            "NBD throughput or robustness under production concurrency",
            "RAID/EC or distributed Multi-Writer semantics; this test uses the single-host Local block backend",
        ],
        "source": source_snapshot(repo),
        "runner": {
            "path": str(runner_path),
            "sha256": sha256_file(runner_path),
            "python": sys.version,
        },
        "commands": COMMANDS,
        "errors": [],
    }
    token = None
    root = None
    root_identity = None
    state = None
    build_worktree = None
    device = None
    server = None
    server_active = False
    mountpoint = None
    success = False
    started = time.monotonic()
    try:
        require_idle = detect_active_benchmarks()
        if require_idle:
            raise HarnessError("active benchmark or block-fault process exists; start_real requires a quiet window: " + json.dumps(require_idle[:8]))
        if report["source"]["status_short"].strip():
            raise HarnessError("source worktree must be clean; commit the runner and evidence prerequisites before device I/O")
        tools = ensure_tools()
        report["tools"] = tools
        report["namespace"] = unshare_private_mount_namespace()
        report["boot_id"] = pathlib.Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        report["uname"] = " ".join(os.uname())
        try:
            report["os_release"] = pathlib.Path("/etc/os-release").read_text()
        except OSError:
            report["os_release"] = None
        ensure_nbd_module(tools, report)
        device_record = select_device(args.device, report)
        device = device_record["device"]
        report["device_initial"] = device_record
        token, root, root_identity = create_run_root(args)
        state = root / "state"
        state.mkdir(mode=0o700)
        evidence = root / "evidence"
        evidence.mkdir(mode=0o700)
        report["run_root"] = str(root)
        report["evidence"] = str(evidence)
        report["token"] = token
        build_worktree, binary = build_clean_worktree(repo, root, report["source"]["head"], report)
        conflicts = detect_active_benchmarks()
        if conflicts:
            raise HarnessError("another benchmark started while building; refusing device I/O: " + json.dumps(conflicts[:8]))
        size_text = str(DEFAULT_VOLUME_BYTES)
        volume_bytes = DEFAULT_VOLUME_BYTES
        file_bytes = args.file_mib << 20
        if file_bytes * args.workers + (16 << 20) >= volume_bytes:
            raise HarnessError("worker files plus ext4 headroom do not fit the test volume")
        server = start_server(binary, state, device, size_text, False, evidence / "server-first.log")
        server_active = True
        wait_attached(server, device, volume_bytes)
        report["server_first"] = {key: value for key, value in server.items() if key != "process"}
        mountpoint = root / "mnt"
        report["mount_first"] = setup_filesystem(tools, device, mountpoint)
        if report["mount_first"].get("blockdev_bytes") != volume_bytes:
            raise HarnessError("blockdev size does not match the requested volume")
        workers = start_write_workers(state, mountpoint, args.workers, file_bytes, report)
        fsync_directory(mountpoint)
        report["sync_first"] = run([tools["sync"], "-f", str(mountpoint)], timeout=120)
        verify_files(mountpoint, workers, "files_before_restart", report)
        report["fstrim"] = run([tools["fstrim"], "-v", str(mountpoint)], timeout=120)
        report["unmount_first"] = unmount_owned(device, str(mountpoint), tools)
        report["server_first_stop"] = stop_server(server, device)
        server_active = False
        first_stats = parse_server_stats(evidence / "server-first.log")
        require_first_stats(first_stats, file_bytes * args.workers)
        report["server_first_stats"] = first_stats
        server = start_server(binary, state, device, "0", True, evidence / "server-cold.log")
        server_active = True
        wait_attached(server, device, volume_bytes)
        report["server_cold"] = {key: value for key, value in server.items() if key != "process"}
        report["e2fsck"] = run([tools["e2fsck"], "-fn", device], timeout=300)
        mountpoint.mkdir(mode=0o700, exist_ok=True)
        run([tools["mount"], "-t", "ext4", "-o", "ro,noload,noatime,nodiratime", device, str(mountpoint)], timeout=60)
        report["mount_cold"] = verify_mount(device, str(mountpoint))
        verify_files(mountpoint, workers, "files_after_cold_restart", report)
        report["unmount_cold"] = unmount_owned(device, str(mountpoint), tools)
        report["server_cold_stop"] = stop_server(server, device)
        server_active = False
        cold_stats = parse_server_stats(evidence / "server-cold.log")
        if cold_stats.get("errors") != 0:
            raise HarnessError("cold NBD server reported errors: " + json.dumps(cold_stats))
        report["server_cold_stats"] = cold_stats
        report["checks"] = [
            "a real Linux /dev/nbdN was selected only after size=0, no owner, holders, partitions, mounts or openers",
            "the product binary was built with CGO_ENABLED=0 from a clean shared-clone detached checkout and VCS revision verified",
            f"a fresh {volume_bytes} byte CompactFS block volume served through the real kernel NBD path to {args.workers} independent writers",
            "ext4 mkfs, writable mount, independent-process writes, file and directory fsync, syncfs, FLUSH and fstrim completed",
            "after unmount and graceful server stop, the same metadata/backend reopened read-only with cache disabled",
            "e2fsck -fn passed and every deterministic file retained exact size and SHA-256 after cold reattach",
            "the selected device returned to idle after each owned server stop",
        ]
        report["claims"] = report["checks"]
        success = True
    except BaseException as error:
        report["errors"].append(f"{type(error).__name__}: {error}")
    finally:
        cleanup_errors = []
        try:
            if mountpoint is not None and mount_records(mountpoint):
                if device is not None:
                    unmount_owned(device, str(mountpoint), {name: shutil.which(name) for name in ("umount",)})
        except BaseException as error:
            cleanup_errors.append(f"unmount cleanup: {type(error).__name__}: {error}")
        try:
            if server_active and server is not None:
                stop_server(server, device)
        except BaseException as error:
            cleanup_errors.append(f"server cleanup: {type(error).__name__}: {error}")
        if device is not None:
            try:
                report["device_final"] = wait_nbd_idle(device, timeout=30)
            except BaseException as error:
                cleanup_errors.append(f"device idle check: {type(error).__name__}: {error}")
        if build_worktree is not None:
            try:
                remove_clean_checkout(root, build_worktree)
                report["build_worktree_removed"] = not build_worktree.exists()
            except BaseException as error:
                cleanup_errors.append(f"build worktree cleanup: {type(error).__name__}: {error}")
        report["cleanup_errors"] = cleanup_errors
        report["cleanup_safe"] = not cleanup_errors
        report["success"] = success and not report["errors"] and not cleanup_errors
        report["finished_utc"] = utc_now()
        report["seconds"] = round(time.monotonic() - started, 6)
        report["commands"] = COMMANDS
        if root is not None:
            report_path = evidence / "report.json"
            write_new_atomic(report_path, json.dumps(report, indent=2, sort_keys=True) + "\n")
            write_new_atomic(evidence / "report.json.sha256", sha256_file(report_path) + "  report.json\n")
            write_new_atomic(evidence / "commands.jsonl", "".join(json.dumps(item, sort_keys=True) + "\n" for item in COMMANDS))
    print(json.dumps({
        "success": report.get("success", False),
        "run_root": report.get("run_root"),
        "report": None if root is None else str(root / "evidence" / "report.json"),
        "errors": report.get("errors", []),
        "cleanup_errors": report.get("cleanup_errors", []),
        "device": device,
    }, indent=2))
    return 0 if report.get("success") else 1


if __name__ == "__main__":
    raise SystemExit(main())
