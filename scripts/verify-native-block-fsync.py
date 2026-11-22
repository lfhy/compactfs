#!/usr/bin/env python3
"""Run real dm-flakey fault injection for Native metadata durability boundaries.

This runner owns a unique backing file, loop device, dm-flakey device, ext4
mount and test process under /srv/compactfs-xfs/disk4. It requires --yes,
enters a private mount namespace before creating resources, verifies ownership
before every destructive device or mount operation, and uses bounded waits.

Supported scenarios:

* fsync-error: dm-flakey error_writes makes the Native checkpoint directory
  fsync return a real EIO; the test verifies propagation and fail-closed state.
* drop-writes-crash-reset: dm-flakey drop_writes accepts writes. The test
  process is SIGKILLed, then this runner unmounts and removes its own dm/loop,
  reattaches the same backing file to a different loop, recreates its dm
  mapping, remounts, and verifies that an fsynced sentinel payload is missing.

Neither scenario is a machine power-loss test. They retain a running kernel and
cannot prove torn writes, storage-cache ordering, arbitrary crash replay, or a
real reboot. drop_writes is not expected to return an fsync error and the
scenario does not claim that a directory entry disappears.
"""

import argparse
import ctypes
import errno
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

ALLOWED_ROOT = pathlib.Path("/srv/compactfs-xfs/disk4").resolve(strict=True)
TOKEN_RE = re.compile(r"^[0-9a-f]{32}$")
DM_NAME_RE = re.compile(r"^cpfs-blockfault-[0-9a-f]{32}$")
LOOP_RE = re.compile(r"^/dev/loop[0-9]+$")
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
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def write_new(path, value, mode=0o600):
    path = pathlib.Path(path)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags, mode)
    try:
        data = value.encode() if isinstance(value, str) else value
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short write while creating " + str(path))
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)


def read_owned_file(path, limit=128 << 10):
    path = pathlib.Path(path)
    flags = os.O_RDONLY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
            raise HarnessError("owned file has unexpected type or size: " + str(path))
        chunks = []
        remaining = limit + 1
        while remaining:
            chunk = os.read(fd, min(remaining, 64 << 10))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        data = b"".join(chunks)
        if len(data) > limit:
            raise HarnessError("owned file exceeds read limit: " + str(path))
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


def process_argv(pid, limit=4096):
    try:
        raw = pathlib.Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError:
        return None
    return [part.decode(errors="replace") for part in raw.split(b"\0") if part][:32] if len(raw) <= limit else None


def stop_owned_process(record, grace=3):
    if record is None or record.get("process") is None:
        return []
    process = record["process"]
    errors = []
    try:
        process.wait(timeout=0)
        return errors
    except subprocess.TimeoutExpired:
        pass
    current = process_info(process.pid)
    if current is None:
        try:
            process.wait(timeout=1)
        except subprocess.TimeoutExpired:
            errors.append("owned child disappeared without being reaped")
        return errors
    if current["start_ticks"] != record["start_ticks"] or current["pgid"] != process.pid:
        errors.append("refusing to signal a process whose PID/starttime/PGID no longer matches")
        return errors
    for signum, wait_seconds in ((signal.SIGTERM, grace), (signal.SIGKILL, grace)):
        try:
            os.killpg(process.pid, signum)
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=wait_seconds)
            break
        except subprocess.TimeoutExpired:
            continue
    if process.poll() is None:
        errors.append("owned child survived SIGTERM and SIGKILL")
    return errors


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
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            stdout, stderr = process.communicate(timeout=5)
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


def unshare_private_mount_namespace():
    before = os.readlink("/proc/self/ns/mnt")
    libc = ctypes.CDLL(None, use_errno=True)
    libc.unshare.argtypes = [ctypes.c_int]
    libc.mount.argtypes = [
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_ulong,
        ctypes.c_char_p,
    ]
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


def validate_allowed_root(raw):
    path = pathlib.Path(raw)
    try:
        resolved = path.resolve(strict=True)
    except OSError as error:
        raise HarnessError(f"work root does not exist: {error}") from error
    if resolved != ALLOWED_ROOT:
        raise HarnessError(f"work root must be exactly {ALLOWED_ROOT}, got {resolved}")
    if not resolved.is_dir():
        raise HarnessError("work root is not a directory")
    return resolved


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
        records.append(
            {
                "mount_id": fields[0],
                "source": unescape_mountinfo(extra[1]),
                "fstype": unescape_mountinfo(extra[0]),
                "target": target,
                "options": fields[5],
            }
        )
    return records


def verify_mount(mapper, mountpoint):
    records = mount_records(mountpoint)
    if len(records) != 1:
        raise OwnershipError(f"expected exactly one owned mount at {mountpoint}: {records}")
    record = records[0]
    if record["fstype"] != "ext4":
        raise OwnershipError("owned mount is not ext4: " + json.dumps(record))
    allowed_sources = {str(mapper), os.path.realpath(mapper)}
    if record["source"] not in allowed_sources:
        raise OwnershipError("owned mount source mismatch: " + json.dumps(record))
    return record


def filesystem_identity(path):
    info = os.lstat(path)
    if not stat.S_ISREG(info.st_mode):
        raise OwnershipError("backing file is not regular: " + str(path))
    return {
        "path": str(path),
        "device": info.st_dev,
        "inode": info.st_ino,
        "uid": info.st_uid,
        "gid": info.st_gid,
        "size": info.st_size,
        "mode": oct(stat.S_IMODE(info.st_mode)),
    }


def filesystem_directory_identity(path):
    info = os.lstat(path)
    if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
        raise OwnershipError("owned directory is not a real directory: " + str(path))
    return {
        "path": str(path),
        "device": info.st_dev,
        "inode": info.st_ino,
        "uid": info.st_uid,
        "gid": info.st_gid,
        "mode": oct(stat.S_IMODE(info.st_mode)),
    }


def dm_sysfs_optional(name):
    if not DM_NAME_RE.fullmatch(name):
        raise OwnershipError("refusing invalid dm name: " + name)
    matches = []
    for entry in pathlib.Path("/sys/block").iterdir():
        name_path = entry / "dm" / "name"
        try:
            observed = name_path.read_text().strip()
        except OSError:
            continue
        if observed == name:
            matches.append(entry)
    if len(matches) > 1:
        raise OwnershipError(f"dm ownership lookup for {name} returned multiple matches")
    if not matches:
        return None
    entry = matches[0]
    return {
        "name": name,
        "block_name": entry.name,
        "uuid": (entry / "dm" / "uuid").read_text().strip(),
        "sysfs": str(entry),
    }


def dm_sysfs(name):
    record = dm_sysfs_optional(name)
    if record is None:
        raise OwnershipError("owned dm is absent: " + name)
    return record


def dm_backing_matches(loop, device):
    if device == str(loop):
        return True
    match = re.fullmatch(r"([0-9]+):([0-9]+)", device)
    if match is None:
        return False
    info = os.stat(loop)
    return os.major(info.st_rdev) == int(match.group(1)) and os.minor(info.st_rdev) == int(match.group(2))


def dm_owned(name, uuid, loop):
    record = dm_sysfs(name)
    if record["uuid"] != uuid:
        raise OwnershipError(f"dm UUID mismatch: owned={uuid} actual={record['uuid']}")
    mapper = pathlib.Path("/dev/mapper") / name
    real = mapper.resolve(strict=True)
    expected = pathlib.Path("/dev") / record["block_name"]
    if real != expected and real.resolve(strict=True) != expected.resolve(strict=True):
        raise OwnershipError(f"mapper {mapper} does not resolve to owned {expected}")
    table = run(["dmsetup", "table", name], timeout=10)["stdout"].strip()
    fields = table.split()
    if len(fields) < 7 or fields[2] != "flakey" or not dm_backing_matches(loop, fields[3]):
        raise OwnershipError("dm table is not the owned flakey target over the owned loop: " + table)
    try:
        up, down = int(fields[5]), int(fields[6])
    except ValueError as error:
        raise OwnershipError("dm flakey intervals are not integers: " + table) from error
    if up > 0 and down == 0:
        mode = "normal"
    elif up == 0 and down > 0:
        if "drop_writes" in fields[7:]:
            mode = "drop-writes"
        elif "error_writes" in fields[7:]:
            mode = "error-writes"
        else:
            raise OwnershipError("dm flakey down state has no recognized write feature: " + table)
    else:
        raise OwnershipError("dm flakey is not in a clearly-controlled normal/error state: " + table)
    record.update({"mapper": str(mapper), "real": str(real), "table": table, "mode": mode})
    return record


def flakey_table(loop, sectors, mode):
    if mode == "normal":
        return f"0 {sectors} flakey {loop} 0 86400 0 0"
    if mode == "error-writes":
        return f"0 {sectors} flakey {loop} 0 0 86400 1 error_writes"
    if mode == "drop-writes":
        return f"0 {sectors} flakey {loop} 0 0 86400 1 drop_writes"
    raise ValueError("unsupported dm-flakey mode " + mode)


def switch_dm(name, uuid, loop, mode):
    owned = dm_owned(name, uuid, loop)
    table = flakey_table(loop, int(owned["table"].split()[1]), mode)
    run(["dmsetup", "load", name, "--table", table], timeout=10)
    run(["dmsetup", "suspend", "--noflush", name], timeout=10)
    run(["dmsetup", "resume", "--noflush", name], timeout=10)
    current = dm_owned(name, uuid, loop)
    if current["mode"] != mode:
        raise OwnershipError(f"dm table did not switch to {mode}: owned={table} actual={current['table']}")
    status = run(["dmsetup", "status", name], timeout=10)["stdout"].strip()
    return {"mode": mode, "table": current["table"], "status": status}


def verify_loop(loop, backing, backing_identity):
    if not LOOP_RE.fullmatch(str(loop)):
        raise OwnershipError("invalid loop device path: " + str(loop))
    info = filesystem_identity(backing)
    for key in ("device", "inode"):
        if info[key] != backing_identity[key]:
            raise OwnershipError(f"backing {key} changed before loop verification")
    sysfs = pathlib.Path("/sys/block") / pathlib.Path(loop).name / "loop" / "backing_file"
    observed = sysfs.read_text().strip()
    if not observed:
        raise OwnershipError("owned loop has no backing file")
    try:
        observed_info = os.stat(observed)
    except OSError as error:
        raise OwnershipError(f"cannot stat loop backing path {observed!r}: {error}") from error
    if (observed_info.st_dev, observed_info.st_ino) != (info["device"], info["inode"]):
        raise OwnershipError(
            f"loop backing identity mismatch: expected {info['device']}:{info['inode']}, "
            f"observed {observed_info.st_dev}:{observed_info.st_ino} at {observed}"
        )
    listing = run(["losetup", "-j", str(backing)], timeout=10)["stdout"].strip()
    lines = [line for line in listing.splitlines() if line.strip()]
    if len(lines) != 1 or lines[0].split()[0].rstrip(":") != loop:
        raise OwnershipError(f"losetup does not report exactly owned backing as {loop}: {listing}")
    return {"loop": loop, "observed_backing": observed, "losetup": lines[0]}


def loops_for_backing(backing):
    listing = run(["losetup", "-j", str(backing)], timeout=10)["stdout"].strip()
    loops = []
    for line in listing.splitlines():
        if not line.strip():
            continue
        loop = line.split()[0].rstrip(":")
        if not LOOP_RE.fullmatch(loop):
            raise OwnershipError("losetup returned an invalid loop device: " + line)
        if loop not in loops:
            loops.append(loop)
    return loops


def verify_loop_detached(loop, backing):
    sysfs = pathlib.Path("/sys/block") / pathlib.Path(loop).name / "loop" / "backing_file"
    try:
        observed = sysfs.read_text().strip()
    except FileNotFoundError:
        observed = None
    if observed:
        raise OwnershipError(f"owned loop still reports backing {observed!r}: {loop}")
    loops = loops_for_backing(backing)
    if loops:
        raise OwnershipError(f"owned backing remains attached after loop detach: {loops}")


def create_backing(path, size):
    path = pathlib.Path(path)
    flags = os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC | os.O_NOFOLLOW
    fd = os.open(path, flags, 0o600)
    try:
        if hasattr(os, "posix_fallocate"):
            os.posix_fallocate(fd, 0, size)
        else:
            os.ftruncate(fd, size)
        os.fsync(fd)
    finally:
        os.close(fd)
    identity = filesystem_identity(path)
    if identity["size"] != size or identity["uid"] != os.geteuid() or identity["gid"] != os.getegid():
        raise OwnershipError("new backing file identity is unexpected: " + json.dumps(identity))
    return identity


def pwrite_all(fd, data, offset):
    view = memoryview(data)
    while view:
        written = os.pwrite(fd, view, offset)
        if written <= 0:
            raise OSError(errno.EIO, "short block-device write")
        offset += written
        view = view[written:]


def raw_fault_probe(dm, token):
    real = pathlib.Path(dm["real"])
    flags = os.O_RDWR | os.O_SYNC | os.O_CLOEXEC | os.O_NOFOLLOW
    fd = os.open(real, flags)
    normal = hashlib.sha256(("normal-" + token).encode()).digest() * 128
    failed = hashlib.sha256(("fault-" + token).encode()).digest() * 128
    result = {}
    try:
        pwrite_all(fd, normal, 0)
        os.fsync(fd)
        if os.pread(fd, len(normal), 0) != normal:
            raise HarnessError("normal raw probe readback mismatch")
        result["normal_write_fsync"] = "success"
        result["fault_switch"] = switch_dm(dm["name"], dm["uuid"], dm["loop"], "error-writes")
        fault_error = None
        try:
            pwrite_all(fd, failed, len(normal))
            os.fsync(fd)
        except OSError as error:
            fault_error = error
        if fault_error is None:
            raise HarnessError("error_writes did not reject either raw write or its fsync")
        if fault_error.errno != errno.EIO:
            raise HarnessError(f"error_writes returned errno {fault_error.errno}, want EIO")
        result["fault_write_fsync"] = {"errno": fault_error.errno, "error": os.strerror(fault_error.errno)}
    finally:
        result["restore_switch"] = switch_dm(dm["name"], dm["uuid"], dm["loop"], "normal")
        os.close(fd)
    reader = os.open(real, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW)
    try:
        if os.pread(reader, len(normal), 0) != normal:
            raise HarnessError("normal raw probe sector changed across fault switch")
    finally:
        os.close(reader)
    result["normal_control_after_restore"] = "unchanged"
    return result


def ensure_tools():
    required = {
        "go": shutil.which("go"),
        "dmsetup": shutil.which("dmsetup"),
        "losetup": shutil.which("losetup"),
        "mkfs.ext4": shutil.which("mkfs.ext4"),
        "mount": shutil.which("mount"),
        "umount": shutil.which("umount"),
    }
    missing = [name for name, path in required.items() if not path]
    if missing:
        raise HarnessError("missing required tools: " + ", ".join(missing))
    if os.geteuid() != 0:
        raise HarnessError("block-fault runner must run as root")
    if not pathlib.Path("/sys/module/dm_flakey").is_dir():
        raise HarnessError("dm_flakey is not loaded; load it outside this harness and retry")
    return {name: str(path) for name, path in required.items()}


def source_snapshot(repo):
    head = run(["git", "rev-parse", "HEAD"], timeout=10, cwd=repo)["stdout"].strip()
    status = run(["git", "status", "--short"], timeout=10, cwd=repo)["stdout"]
    return {"head": head, "status_short": status}


def build_test_binary(tools, repo, output, timeout):
    env = os.environ.copy()
    env["CGO_ENABLED"] = "0"
    env["GOWORK"] = "off"
    for name in list(env):
        if name.startswith("CPFS_NATIVE_BLOCK_FAULT_"):
            env.pop(name)
    record = run([tools["go"], "version"], timeout=10, cwd=repo, env=env)
    version = record["stdout"].strip()
    run([tools["go"], "test", "-c", "-o", str(output), "./fs/meta"], timeout=timeout, cwd=repo, env=env)
    info = output.stat()
    if not stat.S_ISREG(info.st_mode) or info.st_size == 0:
        raise HarnessError("go test -c did not produce a regular test binary")
    return {"path": str(output), "sha256": sha256_file(output), "go_version": version}


def start_test(binary, env, output_path):
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC | os.O_NOFOLLOW
    fd = os.open(output_path, flags, 0o600)
    try:
        process = subprocess.Popen(
            [str(binary), "-test.run=^TestNativeCheckpointBlockFaultInjection$", "-test.v", "-test.count=1"],
            stdin=subprocess.DEVNULL,
            stdout=fd,
            stderr=subprocess.STDOUT,
            env=env,
            start_new_session=True,
        )
    finally:
        os.close(fd)
    record = {}
    try:
        info = process_info(process.pid)
        if info is None or info["pgid"] != process.pid:
            raise HarnessError("test process did not become its own process-group leader")
        argv = process_argv(process.pid)
        if not argv or pathlib.Path(argv[0]).resolve() != pathlib.Path(binary).resolve():
            raise HarnessError("test process argv does not match the owned binary: " + repr(argv))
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
    record.update({"process": process, "pid": process.pid, "start_ticks": info["start_ticks"], "argv": argv, "log": str(output_path)})
    return record


def event_path(coord, token, event):
    if not TOKEN_RE.fullmatch(token) or not re.fullmatch(r"[a-z0-9-]+", event):
        raise ValueError("invalid coordination event")
    return coord / f"{token}.{event}"


def publish_event(coord, token, event, body):
    target = event_path(coord, token, event)
    # The test process polls these paths while this runner is alive. Publish a
    # complete body atomically with a no-clobber hard link; a direct O_EXCL
    # create followed by write exposes an interval in which the event is empty
    # or partial.
    temporary = coord / f".{target.name}.{os.getpid()}.{secrets.token_hex(8)}.tmp"
    try:
        write_new(temporary, body + ("" if body.endswith("\n") else "\n"))
        os.link(temporary, target)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def wait_event(coord, token, event, timeout, child=None):
    target = event_path(coord, token, event)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            return read_owned_file(target).decode(errors="replace")
        except FileNotFoundError:
            pass
        if child is not None and child["process"].poll() is not None:
            raise HarnessError(f"test process exited before publishing {event}: exit={child['process'].returncode}")
        time.sleep(0.02)
    raise HarnessError("timed out waiting for test event " + event)


def child_exit(child, timeout):
    try:
        code = child["process"].wait(timeout=timeout)
    except subprocess.TimeoutExpired as error:
        raise HarnessError("test process exceeded its phase deadline") from error
    if code != 0:
        raise HarnessError(f"test process returned {code}")


def test_environment(args, phase, timeout):
    env = os.environ.copy()
    for name in list(env):
        if name.startswith("CPFS_NATIVE_BLOCK_FAULT_"):
            env.pop(name)
    env.update(
        {
            "CPFS_NATIVE_BLOCK_FAULT_MOUNT": str(args.mountpoint),
            "CPFS_NATIVE_BLOCK_FAULT_COORD": str(args.coord),
            "CPFS_NATIVE_BLOCK_FAULT_TOKEN": args.token,
            "CPFS_NATIVE_BLOCK_FAULT_MAPPER": str(args.dm["mapper"]),
            "CPFS_NATIVE_BLOCK_FAULT_PHASE": phase,
            "CPFS_NATIVE_BLOCK_FAULT_TIMEOUT": f"{timeout}s",
        }
    )
    return env


def safe_rmtree_owned(root, token, expected_identity):
    root = pathlib.Path(root)
    if not DM_NAME_RE.fullmatch(root.name) or not root.name.endswith(token):
        raise OwnershipError("refusing recursive cleanup of an unexpected root: " + str(root))
    if expected_identity is None:
        raise OwnershipError("refusing recursive cleanup without the recorded root identity")
    current_identity = filesystem_directory_identity(root)
    for key in ("device", "inode", "uid", "gid"):
        if current_identity[key] != expected_identity[key]:
            raise OwnershipError(
                f"owned root {key} changed: expected {expected_identity[key]!r}, got {current_identity[key]!r}"
            )
    resolved = root.resolve(strict=True)
    if resolved.parent != ALLOWED_ROOT:
        raise OwnershipError("owned root escaped the allowed parent: " + str(resolved))
    for record in mount_records():
        target = pathlib.Path(record["target"])
        try:
            target.relative_to(resolved)
        except ValueError:
            continue
        raise OwnershipError("refusing cleanup while an owned mount remains: " + json.dumps(record))
    shutil.rmtree(resolved)


def cleanup(args, state, report):
    errors = []
    report["cleanup_attempts"] = []
    child = state.get("child")
    child_errors = stop_owned_process(child)
    if child_errors:
        errors.extend(child_errors)
    child_clear = not child_errors
    report["cleanup_attempts"].append({"stop_owned_process": list(errors)})

    run_created = state.get("run_created", False) and args.run_root.exists()
    backing_identity = state.get("backing_identity")
    dm_name = args.run_root.name if run_created else None
    dm_uuid = "cpfs-native-fsync-" + args.token
    dm_present = False
    dm_state_known = True
    dm_record = None
    loop_paths = []
    loop_lookup_error = None
    if backing_identity is not None:
        try:
            loop_paths = loops_for_backing(args.backing)
            if len(loop_paths) > 1:
                raise OwnershipError("owned backing is attached to multiple loop devices: " + json.dumps(loop_paths))
        except Exception as error:
            loop_lookup_error = error
            errors.append(f"inspect owned loop: {type(error).__name__}: {error}")
    loop_path = loop_paths[0] if len(loop_paths) == 1 else None

    if dm_name is not None:
        try:
            dm_present = dm_sysfs_optional(dm_name) is not None
        except Exception as error:
            dm_state_known = False
            errors.append(f"inspect owned dm: {type(error).__name__}: {error}")
    if dm_present:
        try:
            if loop_path is None:
                raise OwnershipError("cannot verify the owned dm while its owned loop is not uniquely resolvable")
            dm_record = dm_owned(dm_name, dm_uuid, loop_path)
            if dm_record["mode"] != "normal":
                switch_dm(dm_name, dm_uuid, loop_path, "normal")
                dm_record = dm_owned(dm_name, dm_uuid, loop_path)
        except Exception as error:
            errors.append(f"restore dm before cleanup: {type(error).__name__}: {error}")
    report["cleanup_attempts"].append({"restore_dm": list(errors)})

    mount_clear = False
    try:
        mount_clear = not mount_records(args.mountpoint)
    except Exception as error:
        errors.append(f"inspect owned mount: {type(error).__name__}: {error}")
    if not mount_clear:
        try:
            mapper = (
                dm_record["mapper"]
                if dm_record is not None
                else str(pathlib.Path("/dev/mapper") / dm_name)
                if dm_name is not None
                else (args.dm or {}).get("mapper")
            )
            if mapper is None:
                raise OwnershipError("cannot identify the mapped source of the remaining mount")
            verify_mount(mapper, args.mountpoint)
            run(["umount", str(args.mountpoint)], timeout=20)
            if mount_records(args.mountpoint):
                raise HarnessError("owned mount remains after umount")
            mount_clear = True
        except Exception as error:
            mount_clear = False
            errors.append(f"unmount owned target: {type(error).__name__}: {error}")
    report["cleanup_attempts"].append({"unmount": list(errors)})

    dm_removed = dm_state_known and not dm_present
    if dm_present:
        try:
            if mount_records(args.mountpoint):
                raise OwnershipError("refusing dm removal while the owned target is still mounted")
            if loop_path is None:
                raise OwnershipError("refusing dm removal without a uniquely-verified owned loop")
            dm_owned(dm_name, dm_uuid, loop_path)
            run(["dmsetup", "remove", dm_name], timeout=15)
            if dm_sysfs_optional(dm_name) is not None:
                raise HarnessError("owned dm remains after removal")
            dm_removed = True
        except Exception as error:
            errors.append(f"remove owned dm: {type(error).__name__}: {error}")
    report["cleanup_attempts"].append({"remove_dm": list(errors)})

    loop_detached = backing_identity is None
    if backing_identity is not None:
        if loop_lookup_error is not None:
            loop_detached = False
        else:
            try:
                current_loops = loops_for_backing(args.backing)
                if len(current_loops) > 1:
                    raise OwnershipError("owned backing is attached to multiple loop devices: " + json.dumps(current_loops))
                if current_loops:
                    if not dm_removed:
                        raise OwnershipError("refusing loop detach while the owned dm is still present")
                    current_loop = current_loops[0]
                    verify_loop(current_loop, args.backing, backing_identity)
                    run(["losetup", "--detach", current_loop], timeout=15)
                    verify_loop_detached(current_loop, args.backing)
                loop_detached = True
            except Exception as error:
                loop_detached = False
                errors.append(f"detach owned loop: {type(error).__name__}: {error}")
    report["cleanup_attempts"].append({"detach_loop": list(errors)})

    backing_removed = not args.backing.exists()
    if loop_detached and backing_identity is not None and args.backing.exists():
        try:
            if filesystem_identity(args.backing) != backing_identity:
                raise OwnershipError("refusing backing removal because its dev/inode changed")
            args.backing.unlink()
            backing_removed = True
        except Exception as error:
            errors.append(f"remove owned backing: {type(error).__name__}: {error}")
    elif args.backing.exists() and backing_identity is None:
        errors.append("refusing backing removal because no creation identity was recorded")
    report["cleanup_attempts"].append({"remove_backing": list(errors)})

    if run_created:
        if child_clear and dm_removed and mount_clear and loop_detached and backing_removed:
            try:
                safe_rmtree_owned(args.run_root, args.token, state.get("run_root_identity"))
            except Exception as error:
                errors.append(f"remove owned run root: {type(error).__name__}: {error}")
        else:
            errors.append("preserved owned run root because child/mount/device cleanup is incomplete")
    report["cleanup_attempts"].append({"remove_run_root": list(errors)})
    report["cleanup_errors"] = errors
    report["cleanup_safe"] = not errors
    return errors


def setup_args(args):
    args.token = secrets.token_hex(16)
    args.run_root = ALLOWED_ROOT / f"cpfs-blockfault-{args.token}"
    args.evidence = ALLOWED_ROOT / f"cpfs-blockfault-evidence-{args.token}"
    args.backing = args.run_root / "backing.img"
    args.mountpoint = args.run_root / "mount"
    args.coord = args.run_root / "coord"
    args.dm = None
    args.loop = None


def setup_resources(args, tools, report, state):
    os.mkdir(args.run_root, 0o700)
    state["run_created"] = True
    state["run_root_identity"] = filesystem_directory_identity(args.run_root)
    report["run_root_initial"] = state["run_root_identity"]
    os.mkdir(args.coord, 0o700)
    os.mkdir(args.mountpoint, 0o700)
    args.mountpoint.chmod(0o700)
    state["backing_identity"] = create_backing(args.backing, args.size_bytes)
    loop = run([tools["losetup"], "--find", "--show", "--nooverlap", str(args.backing)], timeout=15)["stdout"].strip()
    if not LOOP_RE.fullmatch(loop):
        raise OwnershipError("losetup returned unexpected device: " + loop)
    args.loop = loop
    state["loop"] = loop
    verify_loop(loop, args.backing, state["backing_identity"])
    sectors = state["backing_identity"]["size"] // 512
    dm_name = args.run_root.name
    dm_uuid = "cpfs-native-fsync-" + args.token
    args.dm = {
        "name": dm_name,
        "uuid": dm_uuid,
        "loop": loop,
        "sectors": sectors,
        "mapper": str(pathlib.Path("/dev/mapper") / dm_name),
    }
    table = flakey_table(loop, sectors, "normal")
    run([tools["dmsetup"], "create", dm_name, "--uuid", dm_uuid, "--table", table], timeout=15)
    state["dm_created"] = True
    deadline = time.monotonic() + 5
    while True:
        try:
            dm = dm_owned(dm_name, dm_uuid, loop)
            break
        except (FileNotFoundError, OwnershipError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.02)
    dm["sectors"] = sectors
    dm["loop"] = loop
    args.dm = dm
    report["dm_initial"] = dm
    report["raw_probe"] = raw_fault_probe(dm, args.token)
    run([tools["mkfs.ext4"], "-F", "-q", "-E", "lazy_itable_init=0,lazy_journal_init=0", "-m0", dm["real"]], timeout=60)
    run([tools["mount"], "-t", "ext4", "-o", "noatime,nodiratime,errors=continue", dm["mapper"], str(args.mountpoint)], timeout=30)
    mount = verify_mount(dm["mapper"], args.mountpoint)
    report["mount_initial"] = mount
    probe = args.mountpoint / f".cpfs-probe-{args.token}"
    write_new(probe, args.token + "\n")
    probe_dir = os.open(args.mountpoint, os.O_RDONLY | os.O_CLOEXEC)
    try:
        os.fsync(probe_dir)
    finally:
        os.close(probe_dir)
    if read_owned_file(probe).decode().strip() != args.token:
        raise HarnessError("normal filesystem probe readback failed")
    return state


def attach_loop_for_reset(tools, backing, backing_identity, avoid_loop):
    candidates = []
    for entry in pathlib.Path("/sys/block").iterdir():
        match = re.fullmatch(r"loop([0-9]+)", entry.name)
        if match is None or "/dev/" + entry.name == avoid_loop:
            continue
        candidates.append((int(match.group(1)), "/dev/" + entry.name))
    for entry in pathlib.Path("/sys/block").iterdir():
        match = re.fullmatch(r"loop([0-9]+)", entry.name)
        if match is not None and "/dev/" + entry.name == avoid_loop:
            candidates.append((int(match.group(1)), "/dev/" + entry.name))
    attempts = []
    for _, loop in sorted(candidates, reverse=True):
        if loop == avoid_loop:
            continue
        if not pathlib.Path(loop).exists():
            continue
        attempt = run(
            [tools["losetup"], "--nooverlap", loop, str(backing)],
            timeout=15,
            check=False,
        )
        attempts.append(
            {"loop": loop, "exit_code": attempt["exit_code"], "stderr": attempt["stderr"][:512]}
        )
        if attempt["exit_code"] != 0:
            continue
        try:
            identity = verify_loop(loop, backing, backing_identity)
        except Exception:
            run([tools["losetup"], "--detach", loop], timeout=15, check=False)
            raise
        return loop, identity, attempts
    raise HarnessError("no different free loop device accepted the owned backing: " + json.dumps(attempts))


def reset_owned_block_stack(args, tools, report, state):
    """Discard every live loop/dm/ext4 cache generation this runner owns.

    This is deliberately stronger than an ordinary unmount/remount. It is still
    not a machine reboot: the backing file, running kernel and all other host
    state remain intact. The runner verifies ownership before each removal and
    recreates only the same uniquely-owned backing file.
    """
    mount_before = verify_mount(args.dm["mapper"], args.mountpoint)
    run([tools["umount"], str(args.mountpoint)], timeout=20)
    if mount_records(args.mountpoint):
        raise HarnessError("owned mount remains before owned block-stack reset")

    dm = dm_owned(args.dm["name"], args.dm["uuid"], args.loop)
    if dm["mode"] != "normal":
        raise OwnershipError("refusing cold reset while the owned dm is not restored to normal: " + dm["table"])
    old_loop = args.loop
    dm_name, dm_uuid, sectors = dm["name"], dm["uuid"], int(dm["table"].split()[1])
    run([tools["dmsetup"], "remove", dm_name], timeout=15)
    if dm_sysfs_optional(dm_name) is not None:
        raise HarnessError("owned dm remains during cold block-stack reset")
    state["dm_created"] = False
    state["fault_armed"] = False

    verify_loop(old_loop, args.backing, state["backing_identity"])
    run([tools["losetup"], "--detach", old_loop], timeout=15)
    verify_loop_detached(old_loop, args.backing)
    state["loop"] = None

    new_loop, loop_identity, attach_attempts = attach_loop_for_reset(
        tools, args.backing, state["backing_identity"], old_loop
    )
    args.loop = new_loop
    state["loop"] = new_loop

    mapper = str(pathlib.Path("/dev/mapper") / dm_name)
    args.dm = {
        "name": dm_name,
        "uuid": dm_uuid,
        "loop": new_loop,
        "sectors": sectors,
        "mapper": mapper,
    }
    table = flakey_table(new_loop, sectors, "normal")
    run([tools["dmsetup"], "create", dm_name, "--uuid", dm_uuid, "--table", table], timeout=15)
    state["dm_created"] = True
    dm = dm_owned(dm_name, dm_uuid, new_loop)
    dm["sectors"] = sectors
    dm["loop"] = new_loop
    args.dm = dm
    run(
        [tools["mount"], "-t", "ext4", "-o", "noatime,nodiratime,errors=continue", dm["mapper"], str(args.mountpoint)],
        timeout=30,
    )
    mount_after = verify_mount(dm["mapper"], args.mountpoint)
    report["cold_block_stack_reset"] = {
        "mount_before": mount_before,
        "old_loop": old_loop,
        "loop_after_reset": loop_identity,
        "loop_attach_attempts": attach_attempts,
        "dm_after_reset": dm,
        "mount_after": mount_after,
        "scope": "same backing file reattached to a new loop and dm mapping in the running kernel",
    }
    return loop_identity, dm, mount_after


def child_sigkill(child, timeout):
    current = process_info(child["pid"])
    if current is None or current["start_ticks"] != child["start_ticks"] or current["pgid"] != child["pid"]:
        raise OwnershipError("refusing to SIGKILL a process whose PID/starttime/PGID changed")
    os.killpg(child["pid"], signal.SIGKILL)
    try:
        code = child["process"].wait(timeout=timeout)
    except subprocess.TimeoutExpired as error:
        raise HarnessError("owned process survived SIGKILL") from error
    if code != -signal.SIGKILL:
        raise HarnessError(f"owned process returned {code}, want SIGKILL")
    return {"pid": child["pid"], "start_ticks": child["start_ticks"], "returncode": code, "signal": signal.SIGKILL}


def write_dropped_sentinel(mountpoint, token):
    path = pathlib.Path(mountpoint) / f"drop-write-{token}"
    payload = ("must-not-survive-" + token + "\n").encode()
    write_new(path, payload)
    directory = os.open(mountpoint, os.O_RDONLY | os.O_CLOEXEC)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    return {
        "path": str(path),
        "file_and_directory_fsync": "success",
        "bytes": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
    }


def run_fsync_error_phase(args, binary, report):
    child = start_test(binary, test_environment(args, "inject", args.event_timeout), args.evidence / "inject.log")
    try:
        pre = wait_event(args.coord, args.token, "pre-directory-sync", args.event_timeout, child)
        if pre.strip() != args.token:
            raise HarnessError("test published a mismatched pre-sync token")
        report["armed"] = switch_dm(args.dm["name"], args.dm["uuid"], args.loop, "error-writes")
        publish_event(args.coord, args.token, "armed", args.token)
        result = wait_event(args.coord, args.token, "directory-sync-result", args.event_timeout, child)
        report["directory_sync_result"] = result.strip()
        report["mount_after_fault"] = mount_records(args.mountpoint)
    finally:
        report["restored"] = switch_dm(args.dm["name"], args.dm["uuid"], args.loop, "normal")
        try:
            publish_event(args.coord, args.token, "restored", args.token)
        except FileExistsError:
            pass
    wait_event(args.coord, args.token, "inject-complete", args.event_timeout, child)
    child_exit(child, args.event_timeout)
    report["inject_output"] = read_owned_file(args.evidence / "inject.log", limit=1 << 20).decode(errors="replace")
    return child


def run_drop_writes_phase(args, binary, report):
    child = start_test(binary, test_environment(args, "inject-drop", args.event_timeout), args.evidence / "inject.log")
    try:
        pre = wait_event(args.coord, args.token, "pre-directory-sync", args.event_timeout, child)
        if pre.strip() != args.token:
            raise HarnessError("drop test published a mismatched pre-sync token")
        report["armed"] = switch_dm(args.dm["name"], args.dm["uuid"], args.loop, "drop-writes")
        publish_event(args.coord, args.token, "armed", args.token)
        result = wait_event(args.coord, args.token, "directory-sync-result", args.event_timeout, child)
        report["directory_sync_result"] = result.strip()
        if result.strip() != "success":
            raise HarnessError("drop_writes did not accept the directory fsync: " + result.strip())
        report["mount_after_fault"] = mount_records(args.mountpoint)
        wait_event(args.coord, args.token, "checkpoint-returned", args.event_timeout, child)
        report["dropped_sentinel"] = write_dropped_sentinel(args.mountpoint, args.token)
        report["crash"] = child_sigkill(child, args.event_timeout)
    finally:
        report["restored"] = switch_dm(args.dm["name"], args.dm["uuid"], args.loop, "normal")
        try:
            publish_event(args.coord, args.token, "restored", args.token)
        except FileExistsError:
            pass
    report["inject_output"] = read_owned_file(args.evidence / "inject.log", limit=1 << 20).decode(errors="replace")
    return child


def verify_dropped_sentinel(args, report):
    control = args.mountpoint / f".cpfs-probe-{args.token}"
    lost = args.mountpoint / f"drop-write-{args.token}"
    expected = ("must-not-survive-" + args.token + "\n").encode()
    control_body = read_owned_file(control).decode().strip()
    if control_body != args.token:
        raise HarnessError("normal control file did not survive cold remount")
    observation = {
        "control_present": True,
        "control_value": control_body,
        "dropped_present": lost.exists(),
    }
    if not observation["dropped_present"]:
        observation["dropped_payload"] = "absent"
    else:
        info = os.lstat(lost)
        payload = read_owned_file(lost, limit=4096)
        observation["dropped_lstat"] = {
            "mode": oct(stat.S_IMODE(info.st_mode)),
            "size": info.st_size,
            "device": info.st_dev,
            "inode": info.st_ino,
        }
        observation["dropped_payload"] = {
            "bytes": len(payload),
            "expected_sha256": hashlib.sha256(expected).hexdigest(),
            "observed_sha256": hashlib.sha256(payload).hexdigest(),
            "all_zero": bool(payload) and not any(payload),
        }
        if payload == expected:
            report["dropped_sentinel_after_remount"] = observation
            raise HarnessError(
                "dm-flakey drop_writes accepted and fsynced a file payload that remained byte-identical "
                "after the owned loop/dm/ext4 reset"
            )
    report["dropped_sentinel_after_remount"] = observation


def run_cold_phase(args, binary, report):
    child = start_test(binary, test_environment(args, "verify-cold", args.event_timeout), args.evidence / "verify-cold.log")
    wait_event(args.coord, args.token, "cold-verify-ok", args.event_timeout, child)
    child_exit(child, args.event_timeout)
    report["cold_output"] = read_owned_file(args.evidence / "verify-cold.log", limit=1 << 20).decode(errors="replace")
    return child


def alarm_handler(_signum, _frame):
    raise HarnessError("overall block-fault harness timeout")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--yes", action="store_true", help="required acknowledgement that this owns a loop/dm/mount under disk4")
    parser.add_argument(
        "--scenario",
        choices=("fsync-error", "drop-writes-crash-reset"),
        default="fsync-error",
        help="fsync-error asserts real EIO and fail-closed propagation; drop-writes-crash-reset asserts silently missing payload after SIGKILL and owned loop/dm/ext4 reset",
    )
    parser.add_argument("--size-bytes", type=int, default=256 << 20, help="backing image size (default 256 MiB)")
    parser.add_argument("--timeout", type=int, default=240, help="overall harness timeout in seconds")
    parser.add_argument("--event-timeout", type=int, default=45, help="per test-coordination timeout in seconds")
    parser.add_argument("--build-timeout", type=int, default=180, help="go test -c timeout in seconds")
    args = parser.parse_args(argv)
    if not args.yes:
        parser.error("--yes is required")
    if args.size_bytes < 64 << 20 or args.size_bytes % 512:
        parser.error("--size-bytes must be a 512-byte multiple of at least 64 MiB")
    if args.timeout < 30 or args.event_timeout < 10 or args.build_timeout < 30:
        parser.error("timeouts are too small")
    started = time.monotonic()
    repo = pathlib.Path(__file__).resolve().parent.parent
    validate_allowed_root(ALLOWED_ROOT)
    setup_args(args)
    try:
        os.mkdir(args.evidence, 0o700)
    except FileExistsError as error:
        raise HarnessError("unique evidence path already exists: " + str(args.evidence)) from error
    if args.scenario == "fsync-error":
        mode = "dm-flakey error_writes"
        scope = "real dm-flakey write error at the Native checkpoint directory-fsync boundary"
        claims = [
            "the uniquely-owned mapper rejected a raw write/fsync with EIO before ext4 creation",
            "the Native checkpoint rename completed and its directory fsync returned EIO from that block device",
            "Compact and Close propagated the EIO and poisoned the engine",
            "after the owned process exits, an explicit unmount and owned loop/dm/ext4 reset allowed a cold reopen and sync",
        ]
        not_proven = [
            "physical power loss, kernel crash or torn write",
            "storage-controller cache ordering or arbitrary replay of unwritten pages",
            "a real machine reboot; this scenario uses a controlled unmount plus owned loop/dm/ext4 reset",
            "Raft Authority/WAL, publishSnapshot or metadata fsync points outside the Native checkpoint directory",
        ]
    else:
        mode = "dm-flakey drop_writes + verified SIGKILL + owned loop/dm/ext4 reset"
        scope = "real dm-flakey write-drop with a simulated process crash, not physical power loss"
        claims = [
            "the dm-flakey drop_writes table was active while the Native checkpoint directory fsync returned success",
            "a sentinel file and its directory fsync returned success, but the sentinel did not retain its exact fsynced payload after SIGKILL and the owned block-stack reset",
            "the pre-fault Native WAL reopened, and a write plus sync succeeded after the reset",
        ]
        not_proven = [
            "that drop_writes caused an fsync error; this scenario observed success",
            "that the sentinel directory entry disappeared; the path may persist while its payload is missing",
            "physical power loss, kernel crash, torn write or storage-cache ordering",
            "a real machine reboot; the same backing file is reattached in the running kernel",
            "Raft Authority/WAL, publishSnapshot or metadata fsync points outside the Native checkpoint directory",
        ]
    report = {
        "format": "compactfs-block-fsync-fault-v2",
        "scenario": args.scenario,
        "mode": mode,
        "scope": scope,
        "claims": claims,
        "not_proven": not_proven,
        "started_utc": utc_now(),
        "repo": str(repo),
        "run_root": str(args.run_root),
        "evidence": str(args.evidence),
        "token": args.token,
        "boot_id": pathlib.Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        "kernel": os.uname().release,
        "namespace": os.readlink("/proc/self/ns/mnt"),
        "commands": COMMANDS,
        "errors": [],
    }
    state = {
        "run_created": False,
        "run_root_identity": None,
        "backing_identity": None,
        "loop": None,
        "dm_created": False,
        "fault_armed": False,
        "child": None,
    }
    success = False
    old_handler = signal.signal(signal.SIGALRM, alarm_handler)
    signal.alarm(args.timeout)
    try:
        report["namespace"] = unshare_private_mount_namespace()
        tools = ensure_tools()
        report["tools"] = tools
        report["source"] = source_snapshot(repo)
        test_binary = args.evidence / "native-block-fault.test"
        report["binary"] = build_test_binary(tools, repo, test_binary, args.build_timeout)
        setup_resources(args, tools, report, state)
        if args.scenario == "fsync-error":
            state["child"] = run_fsync_error_phase(args, test_binary, report)
        else:
            state["child"] = run_drop_writes_phase(args, test_binary, report)
        reset_owned_block_stack(args, tools, report, state)
        if args.scenario == "drop-writes-crash-reset":
            verify_dropped_sentinel(args, report)
        state["child"] = run_cold_phase(args, test_binary, report)
        success = True
    except Exception as error:
        report["errors"].append(f"{type(error).__name__}: {error}")
        if pathlib.Path(args.evidence / "inject.log").exists():
            report["inject_output_on_error"] = read_owned_file(args.evidence / "inject.log", limit=1 << 20).decode(errors="replace")
        if pathlib.Path(args.evidence / "verify-cold.log").exists():
            report["cold_output_on_error"] = read_owned_file(args.evidence / "verify-cold.log", limit=1 << 20).decode(errors="replace")
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, old_handler)
        try:
            cleanup_errors = cleanup(args, state, report)
        except Exception as error:
            cleanup_errors = [f"cleanup crashed: {type(error).__name__}: {error}"]
            report["cleanup_errors"] = cleanup_errors
            report["cleanup_safe"] = False
        report["success"] = success and not cleanup_errors and not report["errors"]
        report["finished_utc"] = utc_now()
        report["seconds"] = round(time.monotonic() - started, 6)
        report["commands"] = COMMANDS
        write_new(args.evidence / "report.json", json.dumps(report, indent=2, sort_keys=True) + "\n")
        write_new(
            args.evidence / "commands.jsonl",
            "".join(json.dumps(item, sort_keys=True) + "\n" for item in COMMANDS),
        )
    print(
        json.dumps(
            {
                "success": report["success"],
                "report": str(args.evidence / "report.json"),
                "scenario": args.scenario,
                "cleanup_safe": report["cleanup_safe"],
                "errors": report["errors"],
                "cleanup_errors": report["cleanup_errors"],
            },
            indent=2,
        )
    )
    return 0 if report["success"] else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        raise
    except Exception as error:
        print(f"verify-native-block-fsync: {type(error).__name__}: {error}", file=sys.stderr)
        sys.exit(2)
