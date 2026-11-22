#!/usr/bin/env python3
"""Repeatable VM hard-reset validation for confirmed CompactFS writes.

This runner creates one disposable qcow2 overlay per round, boots a cloud image
with a temporary SSH key and NoCloud seed, and runs the real
verify-vm-powerloss-client helper inside the guest against a Native metadata +
Local backend CompactFS volume. After the helper confirms WriteAt, File.Sync,
Close, SyncMetadata and FileSystem.Close, the runner verifies the exact QEMU
PID/starttime/command line and sends SIGKILL directly to QEMU. It then boots the
same overlay again and uses both the product `format` command and the helper's
cold reopen path to verify the payload, namespace metadata and rename/reopen.

This is a VM hard reset while the host remains alive. It is not physical
datacenter power loss, a host power/reboot test, torn-write injection,
storage-controller cache loss, or evidence about network partitions. dm-flakey,
drop_writes, ACPI shutdown and QMP system_powerdown are not accepted as this
runner's power model.
"""

import argparse
import hashlib
import json
import os
import pathlib
import posixpath
import re
import secrets
import select
import shlex
import shutil
import signal
import subprocess
import sys
import time
import traceback

FORMAT = "compactfs-vm-powerloss-v1"
HELPER_FORMAT = "compactfs-vm-powerloss-client-v1"
VERIFY_FORMAT = "compactfs-vm-powerloss-verify-v1"
MIN_ROUNDS = 3
TOKEN_RE = re.compile(r"^[0-9a-f]{32}$")
RUN_NAME_RE = re.compile(r"^cpfs-vmpowerloss-[0-9a-f]{32}$")
EVIDENCE_NAME_RE = re.compile(r"^cpfs-vmpowerloss-evidence-[0-9a-f]{32}$")
QEMU_NAME_RE = re.compile(r"^cpfs-powerloss-[0-9a-f]{32}-round-[0-9]{2}$")
HOST_RE = re.compile(r"^[A-Za-z0-9_.-]+@[A-Za-z0-9_.:-]+$")
MAX_COMMAND_CAPTURE = 64 << 10
DEFAULT_ACTIVE_WORKLOAD_MARKERS = (
    "benchmark-multiwriter.py",
    "benchmark-multiwriter ",
    "verify-weighted-cluster.py",
    "verify-native-block-fsync.py",
    "verify-xfstests.py",
    "cap1m",
    "xfstests/check",
    "xfstests/ltp/fsstress",
)
SSH_OPTIONS = (
    "-o", "BatchMode=yes",
    "-o", "ConnectTimeout=5",
    "-o", "ServerAliveInterval=10",
    "-o", "ServerAliveCountMax=3",
)
GUEST_SSH_OPTIONS = (
    "-o", "BatchMode=yes",
    "-o", "ConnectTimeout=5",
    "-o", "ServerAliveInterval=5",
    "-o", "ServerAliveCountMax=3",
    "-o", "StrictHostKeyChecking=no",
    "-o", "UserKnownHostsFile=/dev/null",
    "-o", "PreferredAuthentications=publickey",
    "-o", "PasswordAuthentication=no",
    "-o", "IdentitiesOnly=yes",
    "-o", "LogLevel=ERROR",
)
PROCESS_PROBE = r"""
import json, os, sys
pid = int(sys.argv[1])
try:
    raw = open(f"/proc/{pid}/stat", "rb").read().decode("ascii", "replace")
    fields = raw.rsplit(") ", 1)[1].split()
    argv_raw = open(f"/proc/{pid}/cmdline", "rb").read()
    argv = [x.decode("utf-8", "replace") for x in argv_raw.split(b"\0") if x]
    boot = open("/proc/sys/kernel/random/boot_id", "r").read().strip()
    print(json.dumps({
        "pid": pid, "state": fields[0], "ppid": int(fields[1]),
        "pgid": int(fields[2]), "start_ticks": int(fields[19]),
        "uid": os.stat(f"/proc/{pid}").st_uid,
        "exe": os.readlink(f"/proc/{pid}/exe"),
        "argv": argv, "host_boot_id": boot,
    }, sort_keys=True))
except Exception as error:
    print(json.dumps({"pid": pid, "error": type(error).__name__ + ": " + str(error)}))
"""
GUEST_PROBE = r"""
import glob, json, os, platform, socket
owner = json.load(open("/var/lib/cpfs-powerloss/owner.json", "r"))
machine = open("/etc/machine-id", "r").read().strip()
boot = open("/proc/sys/kernel/random/boot_id", "r").read().strip()
print(json.dumps({
    "hostname": socket.gethostname(), "machine_id": machine,
    "boot_id": boot, "kernel": platform.release(), "arch": platform.machine(),
    "owner": owner,
    "virtio_disks": sorted(os.path.basename(x) for x in glob.glob("/dev/disk/by-id/virtio-cpfs-*")),
}, sort_keys=True))
"""
GUEST_HELPER_PROBE = r"""
import json, os, sys
pid = int(sys.argv[1])
try:
    raw = open(f"/proc/{pid}/stat", "rb").read().decode("ascii", "replace")
    fields = raw.rsplit(") ", 1)[1].split()
    argv_raw = open(f"/proc/{pid}/cmdline", "rb").read()
    argv = [x.decode("utf-8", "replace") for x in argv_raw.split(b"\0") if x]
    boot = open("/proc/sys/kernel/random/boot_id", "r").read().strip()
    print(json.dumps({
        "pid": pid, "state": fields[0], "pgid": int(fields[2]),
        "start_ticks": int(fields[19]), "uid": os.stat(f"/proc/{pid}").st_uid,
        "exe": os.readlink(f"/proc/{pid}/exe"), "argv": argv, "guest_boot_id": boot,
    }, sort_keys=True))
except Exception as error:
    print(json.dumps({"pid": pid, "error": type(error).__name__ + ": " + str(error)}))
"""
ATOMIC_KILL_PROBE = r"""
import json, os, signal, sys
pid = int(sys.argv[1])
expected = json.loads(sys.argv[2])
try:
    raw = open(f"/proc/{pid}/stat", "rb").read().decode("ascii", "replace")
    fields = raw.rsplit(") ", 1)[1].split()
    argv_raw = open(f"/proc/{pid}/cmdline", "rb").read()
    identity = {
        "pid": pid, "state": fields[0], "start_ticks": int(fields[19]),
        "uid": os.stat(f"/proc/{pid}").st_uid,
        "exe": os.readlink(f"/proc/{pid}/exe"),
        "argv": [x.decode("utf-8", "replace") for x in argv_raw.split(b"\0") if x],
        "host_boot_id": open("/proc/sys/kernel/random/boot_id", "r").read().strip(),
    }
    checks = {
        "live": identity["state"] not in ("Z", "X"),
        "start_ticks": identity["start_ticks"] == expected["start_ticks"] and
                       identity["start_ticks"] > 0,
        "host_boot_id": identity["host_boot_id"] == expected["host_boot_id"],
        "uid": identity["uid"] == expected["uid"],
        "exe": identity["exe"] == expected["qemu_realpath"],
        "argv0": bool(identity["argv"]) and identity["argv"][0] == expected["qemu"],
        "exact_argv": identity["argv"] == expected["qemu_argv"],
    }
    if not all(checks.values()):
        print(json.dumps({"killed": False, "checks": checks, "identity": identity}, sort_keys=True))
        raise SystemExit(3)
    os.kill(pid, signal.SIGKILL)
    print(json.dumps({"killed": True, "checks": checks, "identity": identity}, sort_keys=True))
except SystemExit:
    raise
except Exception as error:
    print(json.dumps({"killed": False, "error": type(error).__name__ + ": " + str(error)}))
    raise SystemExit(4)
"""
GUEST_PATH_PROBE = r"""
import json, os, stat, sys
paths = {}
for path in sys.argv[1:]:
    try:
        info = os.lstat(path)
        paths[path] = {
            "mode": info.st_mode, "dev": info.st_dev, "ino": info.st_ino,
            "uid": info.st_uid, "gid": info.st_gid,
            "is_dir": stat.S_ISDIR(info.st_mode),
            "is_symlink": stat.S_ISLNK(info.st_mode),
        }
    except Exception as error:
        paths[path] = {"error": type(error).__name__ + ": " + str(error)}
print(json.dumps({"paths": paths}, sort_keys=True))
"""


class HarnessError(RuntimeError):
    pass


class OwnershipError(HarnessError):
    pass


COMMANDS = []
COMMAND_LOG_PATH = None


def append_command_log(value):
    if COMMAND_LOG_PATH is None:
        return
    flags = os.O_WRONLY | os.O_APPEND | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(COMMAND_LOG_PATH, flags)
    try:
        data = (json.dumps(value, sort_keys=True) + "\n").encode()
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short write to command evidence")
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)


def log_event(event, **fields):
    value = {"event": event, "time_utc": utc_now(), **fields}
    COMMANDS.append(value)
    append_command_log(value)
    return value


def utc_now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha256_bytes(value):
    return hashlib.sha256(value).hexdigest()


def sha256_file(path):
    digest = hashlib.sha256()
    with pathlib.Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def write_new(path, value, mode=0o600):
    path = pathlib.Path(path)
    parent = path.parent.resolve(strict=True)
    if path.parent.is_symlink() or not parent.is_dir():
        raise OSError("parent directory must be a real existing directory: " + str(path.parent))
    path = parent / path.name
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
    directory = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def write_json_new(path, value, mode=0o600):
    path = pathlib.Path(path)
    parent = path.parent.resolve(strict=True)
    if path.parent.is_symlink() or not parent.is_dir():
        raise OSError("parent directory must be a real existing directory: " + str(path.parent))
    path = parent / path.name
    temporary = parent / f".{path.name}.tmp-{os.getpid()}-{secrets.token_hex(8)}"
    try:
        write_new(temporary, json.dumps(value, indent=2, sort_keys=True) + "\n", mode)
        os.link(temporary, path, follow_symlinks=False)
        os.unlink(temporary)
        directory = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def command_record(argv, started, process, stdout, stderr, timed_out, cwd=None):
    return {
        "argv": [str(item) for item in argv],
        "cwd": None if cwd is None else str(cwd),
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(started)),
        "seconds": round(time.monotonic() - started, 6),
        "exit_code": process.returncode,
        "timed_out": timed_out,
        "stdout": stdout.decode(errors="replace")[-MAX_COMMAND_CAPTURE:],
        "stderr": stderr.decode(errors="replace")[-MAX_COMMAND_CAPTURE:],
    }


def run(argv, timeout, check=True, cwd=None, env=None):
    started = time.monotonic()
    process = subprocess.Popen(
        [str(item) for item in argv], cwd=None if cwd is None else str(cwd), env=env,
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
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
    record = command_record(argv, started, process, stdout, stderr, timed_out, cwd)
    COMMANDS.append(record)
    append_command_log(record)
    if timed_out:
        raise HarnessError("command timed out: " + json.dumps(record["argv"]))
    if check and process.returncode != 0:
        raise HarnessError("command failed: " + json.dumps(record["argv"]) + "\n" + record["stderr"])
    return record


def ssh_prefix(host):
    return ["ssh", *SSH_OPTIONS, host]


def host_argv(host, argv):
    argv = [str(item) for item in argv]
    if not host:
        return argv
    return ssh_prefix(host) + [shlex.join(argv)]


def host_run(host, argv, timeout, check=True):
    return run(host_argv(host, argv), timeout, check=check)


def host_script(host, script, timeout, check=True):
    return host_run(host, ["sh", "-c", script], timeout, check=check)


def host_stat(host, remote):
    script = ("import json,os,stat,sys\n"
              "p=sys.argv[1]\n"
              "try:\n"
              " s=os.lstat(p)\n"
              " print(json.dumps({'path':p,'mode':s.st_mode,'dev':s.st_dev,'ino':s.st_ino,'size':s.st_size,'uid':s.st_uid,'gid':s.st_gid,'mtime':s.st_mtime,'is_dir':stat.S_ISDIR(s.st_mode),'is_regular':stat.S_ISREG(s.st_mode),'is_symlink':stat.S_ISLNK(s.st_mode)},sort_keys=True))\n"
              "except Exception as e:\n"
              " print(json.dumps({'path':p,'error':type(e).__name__+': '+str(e)}))\n")
    record = host_run(host, ["python3", "-c", script, remote], 15, check=False)
    try:
        return json.loads(record["stdout"].strip().splitlines()[-1])
    except Exception as error:
        raise HarnessError("invalid stat probe for " + str(remote) + ": " + repr(error)) from error


def host_exists(host, remote):
    info = host_stat(host, remote)
    return "error" not in info


def host_realpath(host, remote):
    if not host:
        try:
            return str(pathlib.Path(remote).resolve(strict=True))
        except OSError as error:
            raise HarnessError(f"cannot resolve {remote}: {error}") from error
    record = host_run(host, ["readlink", "-f", "--", remote], 20)
    value = record["stdout"].strip()
    if not value or "\n" in value or "\x00" in value:
        raise HarnessError("remote readlink returned an invalid path for " + remote)
    return value


def host_sha256(host, remote):
    if not host:
        path = pathlib.Path(remote)
        if not path.is_file() or path.is_symlink():
            raise HarnessError("not a regular non-symlink file: " + str(path))
        return sha256_file(path)
    record = host_run(host, ["sha256sum", "--", remote], 300)
    value = record["stdout"].strip().split()
    if len(value) != 2 or not re.fullmatch(r"[0-9a-f]{64}", value[0]):
        raise HarnessError("invalid remote sha256sum output for " + remote)
    return value[0]


def host_mkdir(host, remote, mode=0o700):
    script = ("import os,sys\n"
              "p=sys.argv[1]\n"
              "os.mkdir(p,int(sys.argv[2],8))\n"
              "fd=os.open(os.path.dirname(p),os.O_RDONLY|os.O_DIRECTORY)\n"
              "try: os.fsync(fd)\n"
              "finally: os.close(fd)\n")
    host_run(host, ["python3", "-c", script, remote, oct(mode)[2:]], 15)


def host_copy_to(host, local, remote):
    if host_exists(host, remote):
        raise HarnessError("refusing to overwrite remote evidence path: " + remote)
    if not host:
        shutil.copyfile(local, remote, follow_symlinks=False)
        fd = os.open(remote, os.O_RDONLY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0))
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        return
    run(["scp", "-q", "-p", *SSH_OPTIONS, str(local), host + ":" + str(remote)], 120)


def host_copy_from(host, remote, local):
    if pathlib.Path(local).exists():
        raise HarnessError("refusing to overwrite local evidence path: " + str(local))
    if not host:
        shutil.copyfile(remote, local, follow_symlinks=False)
    else:
        run(["scp", "-q", "-p", *SSH_OPTIONS, host + ":" + str(remote), str(local)], 120)
    fd = os.open(local, os.O_RDONLY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def host_free_bytes(host, remote):
    record = host_run(host, ["df", "-Pk", "--", remote], 15)
    lines = record["stdout"].strip().splitlines()
    if len(lines) < 2:
        raise HarnessError("df returned no data for " + remote)
    fields = lines[-1].split()
    if len(fields) < 4:
        raise HarnessError("df output is malformed for " + remote)
    return int(fields[3]) * 1024


def build_qemu_argv(qemu, qemu_name, overlay, seed_iso, serial, pidfile, port, console):
    for label, value in (("qemu", qemu), ("overlay", overlay), ("seed", seed_iso),
                         ("pidfile", pidfile), ("console", console)):
        if not value or "\x00" in value or "\n" in value or "," in value:
            raise ValueError("unsafe QEMU path for " + label)
    if not QEMU_NAME_RE.fullmatch(qemu_name):
        raise ValueError("QEMU name must be an owned power-loss round name")
    if not re.fullmatch(r"cpfs-[0-9a-f]{10}-r[0-9]{2}", serial) or len(serial) > 20:
        raise ValueError("disk serial must contain the owned token prefix and round")
    if not isinstance(port, int) or port < 1024 or port > 65535:
        raise ValueError("hostfwd port must be in 1024..65535")
    return [
        qemu,
        "-machine", "q35,accel=kvm",
        "-cpu", "host",
        "-smp", "2",
        "-m", "1024",
        "-nodefaults",
        "-no-reboot",
        "-name", qemu_name,
        "-pidfile", pidfile,
        "-display", "none",
        "-monitor", "none",
        "-serial", "file:" + console,
        "-device", "virtio-rng-pci",
        "-drive", "file=" + overlay + ",if=none,id=cpfsdisk,format=qcow2,cache=none,aio=threads",
        "-device", "virtio-blk-pci,drive=cpfsdisk,serial=" + serial,
        "-drive", "file=" + seed_iso + ",if=virtio,format=raw,readonly=on",
        "-netdev", "user,id=net0,restrict=on,hostfwd=tcp:127.0.0.1:" + str(port) + "-:22",
        "-device", "virtio-net-pci,netdev=net0",
    ]


def process_identity_local(pid):
    try:
        raw = pathlib.Path(f"/proc/{pid}/stat").read_text()
        fields = raw.rsplit(") ", 1)[1].split()
        argv_raw = pathlib.Path(f"/proc/{pid}/cmdline").read_bytes()
        return {
            "pid": pid, "state": fields[0], "ppid": int(fields[1]),
            "pgid": int(fields[2]), "start_ticks": int(fields[19]),
            "uid": os.stat(f"/proc/{pid}").st_uid,
            "exe": os.readlink(f"/proc/{pid}/exe"),
            "argv": [part.decode(errors="replace") for part in argv_raw.split(b"\0") if part],
            "host_boot_id": pathlib.Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        }
    except (OSError, IndexError, ValueError) as error:
        return {"pid": pid, "error": type(error).__name__ + ": " + str(error)}


def process_identity(host, pid):
    if not host:
        return process_identity_local(pid)
    record = host_run(host, ["python3", "-c", PROCESS_PROBE, str(pid)], 15, check=False)
    try:
        return json.loads(record["stdout"].strip().splitlines()[-1])
    except Exception as error:
        return {"pid": pid, "error": "invalid process probe: " + repr(error)}


def validate_qemu_identity(identity, qemu, qemu_realpath, qemu_argv, qemu_name, overlay,
                           seed_iso, pidfile, start_ticks, host_boot_id, uid):
    if not isinstance(identity, dict) or "error" in identity:
        raise OwnershipError("QEMU process identity is unavailable: " + json.dumps(identity))
    if identity.get("state") in ("Z", "X"):
        raise OwnershipError("QEMU process is not live")
    if not isinstance(identity.get("start_ticks"), int) or identity["start_ticks"] <= 0:
        raise OwnershipError("QEMU starttime is missing")
    if start_ticks is not None and identity["start_ticks"] != start_ticks:
        raise OwnershipError("QEMU starttime differs from the process registered at launch")
    if identity.get("host_boot_id") != host_boot_id:
        raise OwnershipError("QEMU host boot ID differs from preflight")
    if identity.get("uid") != uid:
        raise OwnershipError("QEMU process UID differs from the launching user")
    argv = identity.get("argv")
    if not isinstance(argv, list) or not argv:
        raise OwnershipError("QEMU argv is unavailable")
    if argv[0] != qemu or identity.get("exe") != qemu_realpath:
        raise OwnershipError("QEMU executable/argv[0] differs from the preflight executable")
    if argv != qemu_argv:
        raise OwnershipError("QEMU argv differs from the exact argv used by this runner")
    if argv.count(qemu_name) != 1 or "-name" not in argv or \
            argv.index("-name") + 1 >= len(argv) or argv[argv.index("-name") + 1] != qemu_name:
        raise OwnershipError("QEMU argv does not bind the exact owned -name")
    if argv.count(pidfile) != 1 or "-pidfile" not in argv or \
            argv.index("-pidfile") + 1 >= len(argv) or argv[argv.index("-pidfile") + 1] != pidfile:
        raise OwnershipError("QEMU argv does not bind the exact owned pidfile")
    forbidden = ("-snapshot", "-daemonize", "-no-shutdown", "-action", "-qmp", "-hmp",
                 "-loadvm", "system_powerdown")
    for value in forbidden:
        if value in argv:
            raise OwnershipError("QEMU argv contains a forbidden lifecycle option: " + value)
    if any("qmp" in value.lower() or "system_powerdown" in value.lower() for value in argv):
        raise OwnershipError("QEMU argv contains an ACPI/QMP lifecycle marker")
    if "-machine" not in argv or argv.index("-machine") + 1 >= len(argv) or \
            argv[argv.index("-machine") + 1] != "q35,accel=kvm":
        raise OwnershipError("QEMU must use q35 with KVM only")
    if "-no-reboot" not in argv:
        raise OwnershipError("QEMU must use -no-reboot")
    if "-monitor" not in argv or argv.index("-monitor") + 1 >= len(argv) or \
            argv[argv.index("-monitor") + 1] != "none":
        raise OwnershipError("QEMU monitor must be disabled")
    drives = [argv[index + 1] for index, value in enumerate(argv[:-1]) if value == "-drive"]
    if sum(value.startswith("file=" + overlay + ",") and "cache=none" in value
           for value in drives) != 1:
        raise OwnershipError("QEMU overlay must use cache=none")
    if any(",serial=" in value for value in drives):
        raise OwnershipError("QEMU drive serial is not a valid block-driver option")
    devices = [argv[index + 1] for index, value in enumerate(argv[:-1]) if value == "-device"]
    if sum(value.startswith("virtio-blk-pci,drive=cpfsdisk,serial=") for value in devices) != 1:
        raise OwnershipError("QEMU owned overlay must expose its exact virtio serial")
    if sum(value.startswith("file=" + seed_iso + ",") and "readonly=on" in value
           for value in drives) != 1:
        raise OwnershipError("QEMU seed must be the exact read-only owned ISO")
    netdevs = [argv[index + 1] for index, value in enumerate(argv[:-1]) if value == "-netdev"]
    if not any("restrict=on" in value and "hostfwd=tcp:127.0.0.1:" in value for value in netdevs):
        raise OwnershipError("QEMU networking must be isolated user-mode hostfwd")
    return True


def kill_verified_qemu(host, identity, expectation):
    validate_qemu_identity(identity, **expectation)
    pid = identity["pid"]
    try:
        if not host:
            current = process_identity_local(pid)
            validate_qemu_identity(current, **expectation)
            if current["start_ticks"] != expectation["start_ticks"]:
                raise OwnershipError("QEMU starttime changed immediately before SIGKILL")
            os.kill(pid, signal.SIGKILL)
            atomic = {"killed": True, "identity": current}
        else:
            encoded = json.dumps(expectation, sort_keys=True, separators=(",", ":"))
            record = host_run(host, ["python3", "-c", ATOMIC_KILL_PROBE, str(pid), encoded],
                              15, check=False)
            if record["exit_code"] != 0:
                raise OwnershipError("atomic remote QEMU identity check/SIGKILL failed: " +
                                     record["stdout"][-4000:] + record["stderr"][-4000:])
            atomic = decode_json_record(record["stdout"], required_key="killed",
                                        label="atomic remote SIGKILL")
            if atomic.get("killed") is not True:
                raise OwnershipError("atomic remote SIGKILL did not confirm the owned process")
    except ProcessLookupError as error:
        raise HarnessError("QEMU was not alive for the verified SIGKILL") from error
    return {"method": "SIGKILL", "pid": pid,
            "start_ticks": identity["start_ticks"], "acpi_shutdown": False,
            "qmp_shutdown": False, "sigterm_used": False, "verified_before_signal": True,
            "identity_check": atomic.get("checks")}


def wait_process_gone(host, pid, start_ticks, timeout):
    deadline = time.monotonic() + timeout
    last_identity = None
    while time.monotonic() < deadline:
        current = process_identity(host, pid)
        last_identity = current
        error = current.get("error", "")
        if error.startswith("FileNotFoundError") or error.startswith("ProcessLookupError"):
            return True, current
        if "error" not in current:
            if current.get("start_ticks") != start_ticks:
                return True, current
            if current.get("state") in ("Z", "X"):
                return True, current
        time.sleep(0.1)
    return False, last_identity


def find_free_port(host):
    script = "import socket;s=socket.socket();s.bind(('127.0.0.1',0));print(s.getsockname()[1]);s.close()"
    record = host_run(host, ["python3", "-c", script], 15)
    value = int(record["stdout"].strip())
    if value < 1024 or value > 65535:
        raise HarnessError("invalid ephemeral port")
    return value


def workload_conflicts(processes, self_pid=0, markers=DEFAULT_ACTIVE_WORKLOAD_MARKERS):
    conflicts = []
    for item in processes:
        pid = item.get("pid")
        if not isinstance(pid, int) or pid == self_pid:
            continue
        command = item.get("args", "")
        if any(marker in command for marker in markers):
            conflicts.append({"pid": pid, "args": command[:4096]})
    return conflicts


def parse_ps(text):
    processes = []
    for line in text.splitlines():
        value = line.strip()
        if not value:
            continue
        parts = value.split(None, 1)
        try:
            pid = int(parts[0])
        except ValueError:
            continue
        processes.append({"pid": pid, "args": parts[1] if len(parts) > 1 else ""})
    return processes


def host_processes(host):
    record = host_run(host, ["ps", "-eo", "pid=,args="], 20)
    return parse_ps(record["stdout"])


def payload_bytes(token, round_number, size):
    if not TOKEN_RE.fullmatch(token):
        raise ValueError("invalid token")
    if round_number < 1 or round_number > 100:
        raise ValueError("invalid round")
    if size < 1 or size > 64 << 20:
        raise ValueError("invalid size")
    seed = hashlib.sha256(
        b"compactfs-vm-powerloss-v1\x00" + token.encode() + b"\x00" + str(round_number).encode()
    ).digest()
    result = bytearray()
    block = 0
    while len(result) < size:
        result.extend(hashlib.sha256(seed + block.to_bytes(8, "big")).digest())
        block += 1
    return bytes(result[:size])


def cloud_init_files(token, round_number, public_key):
    if not TOKEN_RE.fullmatch(token):
        raise ValueError("invalid cloud-init token")
    if "\n" in public_key or not public_key.startswith(("ssh-ed25519 ", "ssh-rsa ")):
        raise ValueError("invalid public SSH key")
    instance = f"cpfs-powerloss-{token[:16]}-r{round_number}"
    hostname = f"cpfs-powerloss-{token[:12]}"
    user_data = f"""#cloud-config
hostname: {hostname}
manage_etc_hosts: true
ssh_pwauth: false
disable_root: true
package_update: false
package_upgrade: false
users:
  - name: cpfs
    gecos: CompactFS disposable test owner
    groups: [sudo]
    shell: /bin/bash
    lock_passwd: true
    sudo: "ALL=(ALL) NOPASSWD:ALL"
    ssh_authorized_keys:
      - {public_key}
write_files:
  - path: /var/lib/cpfs-powerloss/owner.json
    permissions: "0644"
    owner: root:root
    content: |
      {json.dumps({"format": FORMAT, "token": token, "round": round_number}, sort_keys=True)}
runcmd:
  - [sync]
"""
    meta_data = f"""instance-id: {instance}
local-hostname: {hostname}
"""
    return user_data, meta_data


def result_scope():
    return {
        "power_model": "SIGKILL of a verified QEMU process; same qcow2 overlay rebooted",
        "guest_physical_power_loss": False,
        "host_power_loss": False,
        "host_rebooted": False,
        "host_survived": True,
        "qemu_acpi_shutdown_used": False,
        "qmp_shutdown_used": False,
        "dm_flakey_used": False,
        "drop_writes_used": False,
        "torn_write_injected": False,
        "controller_or_device_cache_loss_proven": False,
        "storage_device_cache_ordering_proven": False,
        "host_page_cache_survived": True,
        "qemu_drive_cache": "none (O_DIRECT on the qcow2 overlay)",
        "scope_note": (
            "A confirmed CompactFS write surviving QEMU SIGKILL and cold reopen on the same "
            "overlay is VM hard-reset evidence only. Physical facility power loss, host crash, "
            "torn-write combinations, volatile controller cache loss and storage-device cache "
            "ordering are not proven by this runner."
        ),
    }


def read_line_timeout(stream, timeout):
    fd = stream.fileno()
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise HarnessError("timed out waiting for a confirmed guest receipt")
        ready, _, _ = select.select([fd], [], [], min(remaining, 1.0))
        if ready:
            value = stream.readline()
            if value in ("", b""):
                raise HarnessError("guest helper closed stdout before confirmation")
            return value


def collect_popen(process, argv, started):
    timed_out = False
    try:
        try:
            stdout, stderr = process.communicate(timeout=20)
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
    record = command_record(argv, started, process, stdout or b"", stderr or b"", timed_out)
    COMMANDS.append(record)
    append_command_log(record)
    return record


def finish_qemu_controller(record, timeout=20):
    process = record.get("controller")
    if process is None:
        record["controller_exit_code"] = None
        return record
    if process.poll() is None:
        try:
            process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait(timeout=5)
    record["controller_exit_code"] = process.returncode
    return record


def validate_round_count(value):
    if value < MIN_ROUNDS or value > 10:
        raise ValueError(f"rounds must be in {MIN_ROUNDS}..10")
    return value


def normalize_remote_absolute(value, label):
    if not isinstance(value, str) or not value or "\x00" in value or "\n" in value:
        raise ValueError(label + " must be a non-empty single-line path")
    if any(character.isspace() for character in value):
        raise ValueError(label + " must not contain whitespace")
    if not posixpath.isabs(value):
        raise ValueError(label + " must be absolute on the QEMU host")
    normalized = posixpath.normpath(value)
    if normalized != value or normalized in ("/", "//"):
        raise ValueError(label + " must be a canonical non-root path")
    return normalized


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--yes", action="store_true",
                        help="required acknowledgement that this creates an isolated VM and owned disks")
    parser.add_argument("--preflight-only", action="store_true",
                        help="check source/host tools/active workloads and print JSON without creating VM resources")
    parser.add_argument("--power-model", choices=("qemu-sigkill",), default="qemu-sigkill",
                        help="the only accepted model: direct SIGKILL of a verified QEMU process")
    parser.add_argument("--rounds", type=int, default=MIN_ROUNDS, help="fresh overlays to exercise (minimum 3)")
    parser.add_argument("--qemu-host", default="", help="optional SSH QEMU host; empty runs QEMU locally")
    parser.add_argument("--qemu", default="/usr/libexec/qemu-kvm", help="absolute QEMU executable on the QEMU host")
    parser.add_argument("--base-image", required=True, help="cloud qcow2 base image on the QEMU host")
    parser.add_argument("--work-root", required=True, help="existing isolated directory for owned overlays")
    parser.add_argument("--evidence-root", required=True, help="existing local directory for control evidence")
    parser.add_argument("--report", required=True, help="new JSON report path outside the repository")
    parser.add_argument("--repo", default=str(pathlib.Path(__file__).resolve().parent.parent),
                        help="CompactFS source checkout")
    parser.add_argument("--ssh-user", default="cpfs", help="cloud-init guest user")
    parser.add_argument("--size-bytes", type=int, default=1 << 20, help="confirmed payload bytes")
    parser.add_argument("--chunk-bytes", type=int, default=64 << 10, help="CompactFS raw chunk window")
    parser.add_argument("--boot-timeout", type=int, default=300, help="seconds to wait for guest SSH")
    parser.add_argument("--command-timeout", type=int, default=180, help="seconds for guest commands")
    parser.add_argument("--ack-timeout", type=int, default=300, help="seconds for confirmed write receipt")
    parser.add_argument("--kill-timeout", type=int, default=30, help="seconds to confirm QEMU exit")
    parser.add_argument("--hold-seconds", type=int, default=600,
                        help="guest keeps the confirmed helper process alive while QEMU is killed")
    args = parser.parse_args(argv)
    if not args.preflight_only and not args.yes:
        parser.error("--yes is required to create/run disposable VM resources")
    try:
        validate_round_count(args.rounds)
    except ValueError as error:
        parser.error(str(error))
    if args.qemu_host and not HOST_RE.fullmatch(args.qemu_host):
        parser.error("--qemu-host must be an SSH user@host without shell metacharacters")
    if args.ssh_user != "cpfs":
        parser.error("the NoCloud seed creates only the fixed cpfs SSH user")
    if args.chunk_bytes != 64 << 10:
        parser.error("this hard-reset harness fixes the raw chunk window at 64KiB")
    if args.size_bytes < 64 << 10 or args.size_bytes > 8 << 20:
        parser.error("--size-bytes must be in 64KiB..8MiB")
    if min(args.boot_timeout, args.command_timeout, args.ack_timeout, args.kill_timeout,
           args.hold_seconds) < 5:
        parser.error("all timeouts and hold interval must be at least 5 seconds")
    args.repo = str(pathlib.Path(args.repo).resolve(strict=True))
    raw_evidence_root = pathlib.Path(args.evidence_root)
    if raw_evidence_root.is_symlink():
        parser.error("--evidence-root must not be a symlink")
    evidence_root = raw_evidence_root.resolve(strict=True)
    if not evidence_root.is_dir():
        parser.error(f"--evidence-root must be a real directory: {evidence_root}")
    args.evidence_root = evidence_root
    report = pathlib.Path(args.report).absolute()
    if report.exists():
        parser.error("--report already exists; reports are never overwritten")
    if not report.parent.is_dir() or report.parent.is_symlink():
        parser.error("--report parent directory must already exist and not be a symlink")
    if report.resolve().is_relative_to(pathlib.Path(args.repo)):
        parser.error("--report must be outside the source checkout")
    if evidence_root.is_relative_to(pathlib.Path(args.repo)):
        parser.error("--evidence-root must be outside the source checkout")
    for name in ("work_root", "base_image", "qemu"):
        try:
            value = normalize_remote_absolute(getattr(args, name), "--" + name.replace("_", "-"))
        except ValueError as error:
            parser.error(str(error))
        setattr(args, name, value)
    args.report = report
    return args


def source_snapshot(repo):
    repo = pathlib.Path(repo)
    head = run(["git", "-C", repo, "rev-parse", "HEAD"], 15)["stdout"].strip()
    status = run(["git", "-C", repo, "status", "--porcelain=v1", "--untracked-files=all"], 30)["stdout"]
    tracked = run(["git", "-C", repo, "ls-files", "--error-unmatch", "scripts/verify-vm-powerloss.py",
                   "scripts/verify-vm-powerloss-client.go"], 15, check=False)
    if status:
        raise HarnessError("source checkout is not clean; commit the runner before executing it")
    if tracked["exit_code"] != 0:
        raise HarnessError("power-loss runner/helper are not tracked at HEAD")
    top = run(["git", "-C", repo, "rev-parse", "--show-toplevel"], 15)["stdout"].strip()
    if pathlib.Path(top).resolve() != repo.resolve():
        raise HarnessError("--repo is not the git worktree root")
    return {
        "commit": head,
        "worktree_clean": True,
        "runner_path": "scripts/verify-vm-powerloss.py",
        "client_path": "scripts/verify-vm-powerloss-client.go",
        "runner_sha256": sha256_file(repo / "scripts" / "verify-vm-powerloss.py"),
        "client_source_sha256": sha256_file(repo / "scripts" / "verify-vm-powerloss-client.go"),
        "go_version": run(["go", "version"], 15)["stdout"].strip(),
    }


def qemu_host_preflight(host, qemu, base_image, work_root, self_pid):
    if not host:
        if os.geteuid() != 0:
            raise HarnessError("VM hard-reset validation must run as root for KVM and guest setup")
        if not os.access("/dev/kvm", os.R_OK | os.W_OK):
            raise HarnessError("/dev/kvm is not readable/writable")
        uid = os.geteuid()
    else:
        host_script(host, "test -c /dev/kvm && test -r /dev/kvm && test -w /dev/kvm", 20)
        uid = int(host_run(host, ["id", "-u"], 15)["stdout"].strip())
    for tool in (qemu, "qemu-img", "python3", "sha256sum", "ps", "df", "readlink",
                 "cat", "hostname", "uname", "getconf", "id"):
        if tool.startswith("/"):
            host_script(host, "test -x " + shlex.quote(tool), 15)
        else:
            host_script(host, "command -v " + shlex.quote(tool) + " >/dev/null", 15)
    qemu_realpath = host_realpath(host, qemu)
    qemu_version = host_run(host, [qemu, "--version"], 20)["stdout"].strip().splitlines()[0]
    qemu_img_version = host_run(host, ["qemu-img", "--version"], 20)["stdout"].strip().splitlines()[0]
    base_realpath = host_realpath(host, base_image)
    if base_realpath != base_image:
        raise HarnessError("base image path traverses a symlink or non-canonical component")
    base = host_stat(host, base_image)
    if "error" in base or not base["is_regular"] or base["is_symlink"]:
        raise HarnessError("base image must be a regular non-symlink file on the QEMU host")
    image_info = host_run(host, ["qemu-img", "info", "--output=json", base_image], 30)
    try:
        image = json.loads(image_info["stdout"])
    except json.JSONDecodeError as error:
        raise HarnessError("qemu-img info did not return JSON") from error
    if image.get("format") not in ("qcow2", "raw"):
        raise HarnessError("base image format must be qcow2 or raw for this runner")
    work_realpath = host_realpath(host, str(work_root))
    if work_realpath != str(work_root):
        raise HarnessError("work root traverses a symlink or non-canonical component")
    work = host_stat(host, str(work_root))
    if "error" in work or not work["is_dir"] or work["is_symlink"]:
        raise HarnessError("QEMU work root must be an existing real directory")
    if work.get("uid") != uid or (work.get("mode", 0) & 0o022) != 0:
        raise HarnessError("QEMU work root must be owned by the QEMU UID with no group/world write")
    free = host_free_bytes(host, str(work_root))
    if free < 8 << 30:
        raise HarnessError("QEMU work root has less than 8GiB free")
    processes = host_processes(host)
    conflicts = workload_conflicts(processes, self_pid=self_pid if not host else 0)
    if conflicts:
        raise HarnessError("active workload/benchmark conflicts on the QEMU host: " + json.dumps(conflicts))
    external_qemu = [item for item in processes
                     if ("qemu-system" in item["args"] or "qemu-kvm" in item["args"])
                     and "cpfs-powerloss-" not in item["args"]]
    hostname = host_run(host, ["hostname"], 15)["stdout"].strip()
    kernel = host_run(host, ["uname", "-srmo"], 15)["stdout"].strip()
    boot_id = host_run(host, ["cat", "/proc/sys/kernel/random/boot_id"], 15)["stdout"].strip()
    nproc = host_run(host, ["getconf", "_NPROCESSORS_ONLN"], 15)["stdout"].strip()
    return {
        "ssh_host": host or "local",
        "qemu": qemu,
        "qemu_realpath": qemu_realpath,
        "qemu_version": qemu_version,
        "qemu_sha256": host_sha256(host, qemu_realpath),
        "qemu_uid": uid,
        "qemu_img_version": qemu_img_version,
        "base_image": base_image,
        "base_image_realpath": base_realpath,
        "base_image_stat": base,
        "base_image_sha256": host_sha256(host, base_image),
        "base_image_info": image,
        "work_root": str(work_root),
        "work_root_stat": work,
        "work_root_free_bytes": free,
        "hostname": hostname,
        "kernel": kernel,
        "boot_id": boot_id,
        "nproc": nproc,
        "active_workload_conflicts": [],
        "observed_external_qemu_processes": external_qemu,
        "dm_flakey_or_drop_writes_used": False,
    }


def controller_preflight(repo):
    if os.geteuid() != 0:
        raise HarnessError("controller must run as root to create the isolated KVM VM")
    for tool in ("go", "git", "ssh", "scp", "python3", "genisoimage", "ssh-keygen"):
        if shutil.which(tool) is None:
            raise HarnessError("missing controller tool: " + tool)
    processes = host_processes("")
    conflicts = workload_conflicts(processes, self_pid=os.getpid())
    if conflicts:
        raise HarnessError("active controller workload/benchmark conflicts: " + json.dumps(conflicts))
    return {
        "repo": str(pathlib.Path(repo).resolve()),
        "hostname": os.uname().nodename,
        "kernel": " ".join(os.uname()),
        "boot_id": pathlib.Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        "uid": os.geteuid(),
        "python": sys.version.splitlines()[0],
        "active_workload_conflicts": [],
        "dm_flakey_or_drop_writes_used": False,
    }


def build_binaries(repo, evidence_root):
    build = evidence_root / "build"
    build.mkdir(mode=0o700)
    env = os.environ.copy()
    env.update({"CGO_ENABLED": "0", "GOWORK": "off"})
    product = build / "compactfs"
    client = build / "verify-vm-powerloss-client"
    run(["go", "build", "-trimpath", "-o", str(product), "."], 600, cwd=repo, env=env)
    run(["go", "build", "-trimpath", "-o", str(client), "./scripts/verify-vm-powerloss-client.go"],
        600, cwd=repo, env=env)
    return {
        "product": str(product),
        "product_sha256": sha256_file(product),
        "client": str(client),
        "client_sha256": sha256_file(client),
        "build_environment": {"CGO_ENABLED": "0", "GOWORK": "off", "trimpath": True},
    }


def create_temporary_key(evidence_root, token):
    path = evidence_root / f"guest-key-{token}"
    public_path = pathlib.Path(str(path) + ".pub")
    if path.exists() or public_path.exists():
        raise HarnessError("temporary SSH key path already exists")
    try:
        run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", "cpfs-powerloss-" + token,
             "-f", str(path)], 60)
        os.chmod(path, 0o600)
        public = public_path.read_text().strip()
        if "\n" in public:
            raise HarnessError("ssh-keygen returned an unexpected public key")
        return {"private": str(path), "public": public,
                "private_sha256": sha256_file(path), "public_sha256": sha256_bytes(public.encode())}
    except BaseException:
        remove_temporary_key([str(path), str(public_path)])
        raise


def create_run_root(host, work_root, token, expected_uid):
    if not TOKEN_RE.fullmatch(token):
        raise ValueError("invalid run-root token")
    if not isinstance(expected_uid, int) or expected_uid < 0:
        raise ValueError("invalid run-root owner UID")
    work_root = normalize_remote_absolute(work_root, "--work-root")
    path = posixpath.join(work_root, "cpfs-vmpowerloss-" + token)
    if not RUN_NAME_RE.fullmatch(pathlib.PurePosixPath(path).name):
        raise ValueError("run root does not use the owned directory name")
    if host_exists(host, path):
        raise OwnershipError("refusing to reuse an existing run root: " + path)
    try:
        host_mkdir(host, path, 0o700)
    except BaseException as mkdir_error:
        # host_mkdir can fail after mkdir(2) succeeded, for example when the
        # parent-directory fsync fails. Recover only the exact owned path.
        try:
            identity = host_stat(host, path)
            if ("error" not in identity and identity.get("is_dir") and not identity.get("is_symlink") and
                    identity.get("uid") == expected_uid and
                    (identity.get("mode", 0) & 0o777) == 0o700 and
                    host_realpath(host, path) == path):
                remove_owned_run_root(host, path, identity, token)
            elif "error" not in identity:
                raise OwnershipError("mkdir failure left an unexpected path; preserved: " +
                                     json.dumps(identity))
        except BaseException as cleanup_error:
            raise OwnershipError("new run root creation failed and cleanup did not finish: " +
                                 str(cleanup_error)) from mkdir_error
        raise
    identity = host_stat(host, path)
    try:
        if ("error" in identity or not identity.get("is_dir") or identity.get("is_symlink") or
                identity.get("uid") != expected_uid or (identity.get("mode", 0) & 0o777) != 0o700):
            raise OwnershipError("new run root has unexpected identity: " + json.dumps(identity))
        if host_realpath(host, path) != path:
            raise OwnershipError("new run root resolves through a symlink or non-canonical component")
    except BaseException:
        if "error" not in identity and identity.get("is_dir") and not identity.get("is_symlink"):
            try:
                remove_owned_run_root(host, path, identity, token)
            except BaseException as cleanup_error:
                raise OwnershipError("new run root failed validation and cleanup: " +
                                     json.dumps(identity) + ": " + str(cleanup_error))
        raise
    return {"path": path, "identity": identity, "token": token}


def create_seed(args, evidence_root, token, round_number, public_key, qemu_host, run_root):
    seed_dir = evidence_root / "seeds" / f"round-{round_number:02d}"
    seed_dir.mkdir(parents=True, mode=0o700)
    user_data, meta_data = cloud_init_files(token, round_number, public_key)
    user_path = seed_dir / "user-data"
    meta_path = seed_dir / "meta-data"
    write_new(user_path, user_data)
    write_new(meta_path, meta_data)
    seed = seed_dir / "seed.iso"
    run(["genisoimage", "-quiet", "-output", str(seed), "-volid", "cidata", "-joliet", "-rock",
         user_path.name, meta_path.name], 120, cwd=seed_dir)
    os.chmod(seed, 0o600)
    remote = pathlib.Path(run_root) / f"seed-round-{round_number:02d}.iso"
    host_copy_to(qemu_host, seed, str(remote))
    if host_sha256(qemu_host, str(remote)) != sha256_file(seed):
        raise HarnessError("seed ISO hash changed during upload")
    return {
        "local_iso": str(seed), "host_iso": str(remote), "sha256": sha256_file(seed),
        "user_data": str(user_path), "user_data_sha256": sha256_file(user_path),
        "meta_data": str(meta_path), "meta_data_sha256": sha256_file(meta_path),
    }


def create_overlay(qemu_host, base_image, base_format, run_root, token, round_number):
    round_root = pathlib.Path(run_root) / f"round-{round_number:02d}"
    host_mkdir(qemu_host, str(round_root))
    overlay = round_root / "disk.qcow2"
    host_run(qemu_host, ["qemu-img", "create", "-q", "-f", "qcow2", "-F", base_format,
                         "-b", base_image, str(overlay)], 120)
    info = json.loads(host_run(qemu_host, ["qemu-img", "info", "--output=json", str(overlay)], 30)["stdout"])
    if info.get("format") != "qcow2" or info.get("backing-filename") != base_image:
        raise HarnessError("owned overlay did not bind the exact preflight base image")
    identity = host_stat(qemu_host, str(overlay))
    if "error" in identity or not identity["is_regular"] or identity["is_symlink"]:
        raise HarnessError("owned overlay is not a real qcow2 file")
    return {"root": str(round_root), "overlay": str(overlay), "info": info, "identity": identity,
            "round": round_number}


def guest_ssh_argv(args, qemu_host, port, key, command):
    prefix = ["ssh", *GUEST_SSH_OPTIONS]
    if qemu_host:
        prefix += ["-J", qemu_host]
    prefix += ["-p", str(port), "-i", key, f"{args.ssh_user}@127.0.0.1", shlex.join(command)]
    return prefix


def guest_scp_to(args, qemu_host, port, key, local, remote):
    prefix = ["scp", "-q", "-P", str(port), "-i", key, *GUEST_SSH_OPTIONS]
    if qemu_host:
        prefix += ["-J", qemu_host]
    prefix += [str(local), f"{args.ssh_user}@127.0.0.1:{remote}"]
    run(prefix, 180)


def guest_run(args, qemu_host, port, key, command, timeout, check=True):
    return run(guest_ssh_argv(args, qemu_host, port, key, command), timeout, check=check)


def guest_probe(args, qemu_host, port, key):
    record = guest_run(args, qemu_host, port, key, ["python3", "-c", GUEST_PROBE],
                       args.command_timeout)
    try:
        return json.loads(record["stdout"].strip().splitlines()[-1])
    except Exception as error:
        raise HarnessError("guest identity probe returned invalid JSON") from error


def wait_guest(args, qemu_host, port, key, token, round_number, qemu_record):
    deadline = time.monotonic() + args.boot_timeout
    last_error = None
    while time.monotonic() < deadline:
        if qemu_record["controller"].poll() is not None:
            raise HarnessError("QEMU controller exited before guest SSH became ready")
        try:
            record = guest_run(args, qemu_host, port, key, ["true"], 10, check=False)
            if record["exit_code"] == 0:
                probe = guest_probe(args, qemu_host, port, key)
                owner = probe.get("owner", {})
                if owner.get("token") != token or owner.get("round") != round_number:
                    raise OwnershipError("guest owner marker does not match this round")
                return probe
        except (HarnessError, OwnershipError) as error:
            last_error = str(error)
        time.sleep(2)
    raise HarnessError("guest SSH readiness timed out: " + repr(last_error))


def upload_guest_tools(args, qemu_host, port, key, token, round_number, binaries):
    staging = f"/home/{args.ssh_user}/cpfs-powerloss-{token}-r{round_number}"
    guest_run(args, qemu_host, port, key, ["install", "-d", "-m", "0700", staging],
              args.command_timeout)
    for local, name in ((binaries["product"], "compactfs"),
                        (binaries["client"], "verify-vm-powerloss-client")):
        guest_scp_to(args, qemu_host, port, key, local, staging + "/" + name)
    command = (
        f"sudo -n install -d -m 0755 /var/lib/cpfs-powerloss/bin && "
        f"sudo -n install -o root -g root -m 0755 "
        f"{staging}/compactfs /var/lib/cpfs-powerloss/bin/compactfs && "
        f"sudo -n install -o root -g root -m 0755 "
        f"{staging}/verify-vm-powerloss-client /var/lib/cpfs-powerloss/bin/verify-vm-powerloss-client && "
        "sudo -n sync -f /var/lib/cpfs-powerloss/bin && "
        "sha256sum /var/lib/cpfs-powerloss/bin/compactfs "
        "/var/lib/cpfs-powerloss/bin/verify-vm-powerloss-client"
    )
    record = guest_run(args, qemu_host, port, key, ["sh", "-c", command], args.command_timeout)
    observed = {}
    for line in record["stdout"].splitlines():
        fields = line.split()
        if len(fields) == 2:
            observed[pathlib.Path(fields[1]).name] = fields[0]
    expected = {"compactfs": binaries["product_sha256"],
                "verify-vm-powerloss-client": binaries["client_sha256"]}
    if observed != expected:
        raise HarnessError("uploaded guest tool hashes differ from the host build")
    return {"staging": staging, "observed_sha256": observed}


def start_qemu(args, qemu_host, qemu_preflight, round_record, seed_iso, qemu_name,
               serial, boot_label, evidence_root, state):
    boot_local = evidence_root / "rounds" / f"round-{round_record['round']:02d}" / boot_label
    boot_local.mkdir(parents=True, mode=0o700)
    boot_remote = pathlib.Path(round_record["root"]) / boot_label
    host_mkdir(qemu_host, str(boot_remote))
    console = boot_remote / "console.log"
    pidfile = boot_remote / "qemu.pid"
    controller_log = boot_local / "controller.log"
    port = find_free_port(qemu_host)
    qemu_argv = build_qemu_argv(args.qemu, qemu_name, round_record["overlay"], seed_iso,
                                serial, str(pidfile), port, str(console))
    expectation = {
        "qemu": args.qemu, "qemu_realpath": qemu_preflight["qemu_realpath"],
        "qemu_argv": qemu_argv, "qemu_name": qemu_name,
        "overlay": round_record["overlay"], "seed_iso": seed_iso,
        "pidfile": str(pidfile), "start_ticks": None,
        "host_boot_id": qemu_preflight["boot_id"], "uid": qemu_preflight["qemu_uid"],
    }
    record = {
        **round_record, "boot": boot_label, "qemu_name": qemu_name, "qemu_argv": qemu_argv,
        "qemu_argv_sha256": sha256_bytes("\0".join(qemu_argv).encode()),
        "qemu_controller_pid": None, "qemu_controller_identity": None,
        "qemu_pid": None, "qemu_identity": None, "qemu_identity_sha256": None,
        "expectation": expectation, "hostfwd_port": port, "console": str(console),
        "host_console_local": str(controller_log), "pidfile": str(pidfile),
        "controller": None, "controller_started": None, "ssh_user": args.ssh_user,
        "provisional": True,
    }
    # Register the unique owned argv and controller log before launch so a
    # pidfile failure still leaves cleanup enough identity to stop only this VM.
    state["current_qemu"] = record
    state.setdefault("qemu_records", []).append(record)
    log = controller_log.open("ab", buffering=0)
    started = time.monotonic()
    try:
        process = subprocess.Popen(
            host_argv(qemu_host, qemu_argv), stdin=subprocess.DEVNULL,
            stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
        )
    finally:
        log.close()
    record["controller"] = process
    record["controller_started"] = started
    record["qemu_controller_pid"] = process.pid
    record["qemu_controller_identity"] = process_identity_local(process.pid)
    deadline = time.monotonic() + 30
    qemu_pid = None
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise HarnessError("QEMU exited before publishing its pidfile; see " + str(controller_log))
        info = host_stat(qemu_host, str(pidfile))
        if "error" not in info and info["is_regular"]:
            value = host_run(qemu_host, ["cat", str(pidfile)], 15)["stdout"].strip()
            if re.fullmatch(r"[0-9]+", value):
                qemu_pid = int(value)
                break
        time.sleep(0.1)
    if qemu_pid is None:
        raise HarnessError("QEMU did not publish a pidfile within 30 seconds")
    identity = process_identity(qemu_host, qemu_pid)
    expectation["start_ticks"] = identity["start_ticks"]
    record.update({"qemu_pid": qemu_pid, "qemu_identity": identity,
                   "qemu_identity_sha256": sha256_bytes(json.dumps(identity, sort_keys=True).encode()),
                   "provisional": False})
    validate_qemu_identity(identity, **expectation)
    if not qemu_host and process.pid != qemu_pid:
        raise OwnershipError("local QEMU pidfile did not identify the directly launched process")
    log_event("qemu_started", qemu_pid=qemu_pid, boot=boot_label, round=round_record["round"],
              hostfwd_port=port, qemu_controller_pid=process.pid,
              qemu_argv_sha256=record["qemu_argv_sha256"])
    return record


def guest_helper_process(args, qemu_host, port, key, helper_args):
    argv = guest_ssh_argv(args, qemu_host, port, key, helper_args)
    started = time.monotonic()
    process = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, start_new_session=True)
    return process, argv, started


def guest_paths(token):
    base = f"/var/lib/cpfs-powerloss-{token}"
    shared = "/var/lib/cpfs-powerloss"
    return {
        "base": base,
        "volume": base + "/volume",
        "metadata": base + "/volume/metadata",
        "backend": base + "/volume/backend",
        "helper": shared + "/bin/verify-vm-powerloss-client",
        "product": shared + "/bin/compactfs",
    }


def validate_prepare_receipt(receipt, token, round_number, size, digest, volume_path):
    required = {
        "format": HELPER_FORMAT, "status": "confirmed",
        "token": token, "round": round_number, "path": "confirmed.bin",
        "volume_root": volume_path, "payload_sha256": digest, "bytes": size,
        "metadata_engine": "native", "codec": "raw", "chunk_size": 64 << 10, "mode": 0o600,
    }
    for key, expected in required.items():
        if receipt.get(key) != expected:
            raise HarnessError(f"confirmed receipt field {key}={receipt.get(key)!r}, want {expected!r}")
    if not isinstance(receipt.get("inode"), int) or receipt["inode"] <= 0:
        raise HarnessError("confirmed receipt lacks a positive inode")
    if not isinstance(receipt.get("guest_pid"), int) or receipt["guest_pid"] <= 0:
        raise HarnessError("confirmed receipt lacks the guest helper PID")
    if not isinstance(receipt.get("volume_id"), str) or not re.fullmatch(r"[0-9a-f]{32}", receipt["volume_id"]):
        raise HarnessError("confirmed receipt lacks a canonical VolumeID")
    return True


def locate_qemu_pid(qemu_host, record):
    pid = record.get("qemu_pid")
    if isinstance(pid, int) and pid > 0:
        return pid, "registered-qemu-pid"
    pidfile = record.get("pidfile")
    if pidfile:
        info = host_stat(qemu_host, pidfile)
        if "error" not in info and info.get("is_regular") and not info.get("is_symlink"):
            value = host_run(qemu_host, ["cat", pidfile], 15)["stdout"].strip()
            if re.fullmatch(r"[0-9]+", value) and int(value) > 0:
                return int(value), "registered-pidfile"
    qemu_name = record.get("qemu_name")
    if not qemu_name:
        return None, "no-owned-identity"
    matches = [item for item in host_processes(qemu_host)
               if qemu_name in item.get("args", "") and
               ("qemu-system" in item.get("args", "") or "qemu-kvm" in item.get("args", ""))]
    validated = []
    for item in matches:
        identity = process_identity(qemu_host, item["pid"])
        try:
            validate_qemu_identity(identity, **record["expectation"])
        except OwnershipError:
            continue
        validated.append(item)
    if len(validated) > 1:
        raise OwnershipError("multiple QEMU processes match the owned launch name: " +
                             json.dumps(validated))
    if matches and not validated:
        raise OwnershipError("owned QEMU launch markers remain but no process matches the exact argv")
    if not validated:
        return None, "owned-name-absent"
    return validated[0]["pid"], "registered-owned-name"


def stop_qemu_record(args, qemu_host, record, cleanup=False):
    if record is None:
        return None
    pid, pid_source = locate_qemu_pid(qemu_host, record)
    if pid is None:
        finish_qemu_controller(record)
        record["stopped_verified"] = True
        return {"already_exited": True, "controller_exit_code": record.get("controller_exit_code"),
                "pid_source": pid_source}
    identity = process_identity(qemu_host, pid)
    if "error" in identity and identity.get("error", "").startswith(("FileNotFoundError", "ProcessLookupError")):
        finish_qemu_controller(record)
        record["stopped_verified"] = True
        return {"already_exited": True, "controller_exit_code": record.get("controller_exit_code"),
                "pid_source": pid_source}
    expectation = dict(record["expectation"])
    if expectation.get("start_ticks") is None:
        # A pidfile- or argv-discovered process did not get its launch identity
        # registered. Bind it now, but keep the exact owned argv/name and host
        # boot/UID checks required before signalling.
        expectation["start_ticks"] = identity.get("start_ticks")
        record["start_ticks_source"] = "pre_sigkill_owned_recovery"
    result = kill_verified_qemu(qemu_host, identity, expectation)
    gone, final_identity = wait_process_gone(qemu_host, pid, identity["start_ticks"],
                                              args.kill_timeout)
    if not gone:
        raise HarnessError("owned QEMU survived verified SIGKILL: " + json.dumps(final_identity))
    finish_qemu_controller(record)
    record.update({"qemu_pid": pid, "qemu_identity": identity,
                   "qemu_identity_sha256": sha256_bytes(json.dumps(identity, sort_keys=True).encode()),
                   "stopped_verified": True, "provisional": False})
    result["controller_exit_code"] = record.get("controller_exit_code")
    result["cleanup"] = cleanup
    result["final_identity"] = final_identity
    result["pid_source"] = pid_source
    return result


def copy_console(qemu_host, record, local_path):
    if pathlib.Path(local_path).exists():
        raise HarnessError("console evidence already exists: " + str(local_path))
    host_copy_from(qemu_host, record["console"], local_path)
    return {"path": str(local_path), "sha256": sha256_file(local_path),
            "bytes": pathlib.Path(local_path).stat().st_size}


def decode_json_record(value, expected_format=None, required_key=None, label="JSON"):
    if isinstance(value, bytes):
        value = value.decode(errors="replace")
    scanned = []
    for line in value.splitlines():
        line = line.strip()
        if not line or len(line) > 1 << 20:
            continue
        try:
            parsed = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(parsed, dict):
            continue
        if expected_format is not None and parsed.get("format") != expected_format:
            scanned.append({"format": parsed.get("format")})
            continue
        if required_key is not None and required_key not in parsed:
            scanned.append({required_key: "missing"})
            continue
        return parsed
    raise HarnessError(f"{label} did not contain the expected object; observed={scanned[-5:]}")


def read_json_stream(stream, timeout, expected_format, label):
    deadline = time.monotonic() + timeout
    observed = []
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise HarnessError(f"timed out waiting for {label}; observed={observed[-5:]}")
        line = read_line_timeout(stream, min(remaining, 1.0)).strip()
        if not line:
            continue
        if len(line) > 1 << 20:
            raise HarnessError(label + " line exceeds the bounded receipt limit")
        try:
            parsed = json.loads(line)
        except json.JSONDecodeError:
            observed.append(line[:200])
            continue
        if isinstance(parsed, dict) and parsed.get("format") == expected_format:
            return parsed
        observed.append(str(parsed)[:200])


def verify_guest_tools(args, qemu_host, port, key, binaries):
    command = ["sha256sum", "/var/lib/cpfs-powerloss/bin/compactfs",
               "/var/lib/cpfs-powerloss/bin/verify-vm-powerloss-client"]
    record = guest_run(args, qemu_host, port, key, command, args.command_timeout)
    observed = {}
    for line in record["stdout"].splitlines():
        fields = line.split()
        if len(fields) == 2:
            observed[pathlib.Path(fields[1]).name] = fields[0]
    expected = {"compactfs": binaries["product_sha256"],
                "verify-vm-powerloss-client": binaries["client_sha256"]}
    if observed != expected:
        raise HarnessError("guest tool hashes differ from the host build: " + json.dumps(observed))
    return {"expected": expected, "observed": observed, "verified": True}


def validate_guest_volume(probe, serial, token, round_number):
    owner = probe.get("owner") if isinstance(probe, dict) else None
    if not isinstance(owner, dict) or owner.get("token") != token or owner.get("round") != round_number:
        raise OwnershipError("guest owner marker does not match this run/round")
    disks = probe.get("virtio_disks")
    if not isinstance(disks, list) or disks.count("virtio-" + serial) != 1:
        raise OwnershipError(f"guest did not expose exactly one owned volume disk virtio-{serial}")
    if not probe.get("boot_id") or not probe.get("machine_id"):
        raise OwnershipError("guest boot/machine identity is missing")
    return True


def guest_user_uid(args, qemu_host, port, key):
    record = guest_run(args, qemu_host, port, key, ["id", "-u"], args.command_timeout)
    value = record["stdout"].strip()
    if not re.fullmatch(r"[0-9]+", value):
        raise HarnessError("guest SSH user returned an invalid UID: " + repr(value))
    uid = int(value)
    if uid <= 0:
        raise OwnershipError("guest workload must run as the fixed non-root cloud-init user")
    return {"user": args.ssh_user, "uid": uid}


def verify_guest_volume_access(args, qemu_host, port, key, paths, expected_uid):
    record = guest_run(args, qemu_host, port, key,
                       ["python3", "-c", GUEST_PATH_PROBE, paths["volume"],
                        paths["metadata"], paths["backend"]], args.command_timeout)
    observed = decode_json_record(record["stdout"], required_key="paths",
                                  label="guest volume path identity")
    checks = {}
    for label in ("volume", "metadata", "backend"):
        info = observed.get("paths", {}).get(paths[label], {})
        checks[label + "_real_directory"] = (info.get("is_dir") is True and
                                             info.get("is_symlink") is False and
                                             "error" not in info)
        checks[label + "_owned_by_guest_user"] = info.get("uid") == expected_uid
    if not all(checks.values()):
        raise OwnershipError("guest volume path ownership/type differs from the workload user: " +
                             json.dumps(checks))
    return {"uid": expected_uid, "probe": observed, "checks": checks}


def verify_helper_process(args, qemu_host, port, key, receipt, paths, guest_boot_id, expected_uid):
    record = guest_run(args, qemu_host, port, key,
                       ["python3", "-c", GUEST_HELPER_PROBE, str(receipt["guest_pid"])],
                       args.command_timeout)
    identity = decode_json_record(record["stdout"], required_key="pid", label="guest helper identity")
    if "error" in identity:
        raise OwnershipError("guest helper identity is unavailable: " + json.dumps(identity))
    if identity.get("state") in ("Z", "X"):
        raise OwnershipError("guest helper is not live before QEMU SIGKILL")
    if identity.get("guest_boot_id") != guest_boot_id:
        raise OwnershipError("guest helper belongs to a different guest boot")
    if identity.get("uid") != expected_uid:
        raise OwnershipError("guest helper UID differs from the fixed SSH workload user")
    if identity.get("exe") != paths["helper"]:
        raise OwnershipError("guest helper executable differs from the uploaded binary")
    argv = identity.get("argv")
    if not isinstance(argv, list) or argv.count(paths["helper"]) != 1:
        raise OwnershipError("guest helper argv lacks exactly one owned binary path")
    for required in ("prepare", "--root", paths["volume"], "--token", receipt["token"]):
        if argv.count(required) != 1:
            raise OwnershipError("guest helper argv lacks owned marker: " + required)
    if not isinstance(identity.get("start_ticks"), int) or identity["start_ticks"] <= 0:
        raise OwnershipError("guest helper starttime is missing")
    return identity


def guest_create_volume_parent(args, qemu_host, port, key, paths):
    command = ["sudo", "-n", "install", "-d", "-m", "0700",
               "-o", args.ssh_user, "-g", args.ssh_user, paths["base"]]
    guest_run(args, qemu_host, port, key, command, args.command_timeout)


def product_format(args, qemu_host, port, key, paths, expected_volume):
    command = [paths["product"], "format",
               "--metadata", paths["metadata"], "--metadata-engine", "native", "--json"]
    record = guest_run(args, qemu_host, port, key, command, args.command_timeout, check=False)
    parsed = None
    parse_error = None
    if record["exit_code"] == 0:
        try:
            parsed = decode_json_record(record["stdout"], required_key="volume_id",
                                        label="compactfs format output")
        except HarnessError as error:
            parse_error = str(error)
    if record["exit_code"] != 0 or parsed is None:
        raise HarnessError("compactfs format failed: " + (parse_error or record["stderr"][-4000:]))
    checks = {
        "volume_id": parsed.get("volume_id") == expected_volume,
        "metadata_engine": parsed.get("metadata_engine") == "native",
        "chunk_size": parsed.get("chunk_size") == 64 << 10,
        "raw_codec": any(item.get("name") == "raw" and item.get("chunks", 0) > 0
                         for item in parsed.get("codecs", []) if isinstance(item, dict)),
    }
    if not all(checks.values()):
        raise HarnessError("compactfs format fields differ from the confirmed volume: " + json.dumps(checks))
    return {"command": record, "report": parsed, "checks": checks}


def helper_verify(args, qemu_host, port, key, paths, receipt, payload_sha):
    command = [paths["helper"], "verify", "--root", paths["volume"],
               "--token", receipt["token"], "--round", str(receipt["round"]),
               "--size-bytes", str(receipt["bytes"]), "--chunk-bytes", str(receipt["chunk_size"]),
               "--expect-sha256", payload_sha, "--expect-volume-id", receipt["volume_id"],
               "--expect-inode", str(receipt["inode"])]
    record = guest_run(args, qemu_host, port, key, command, args.command_timeout, check=False)
    parsed = None
    parse_error = None
    try:
        parsed = decode_json_record(record["stdout"], expected_format=VERIFY_FORMAT,
                                    label="cold-reopen verification output")
    except HarnessError as error:
        parse_error = str(error)
    if parsed is None:
        raise HarnessError("cold-reopen helper emitted no result: " +
                           (parse_error or record["stderr"][-4000:]))
    checks = parsed.get("checks")
    if not isinstance(checks, dict) or not checks or not all(value is True for value in checks.values()):
        raise HarnessError("cold-reopen checks are not all true: " + json.dumps(checks))
    required_ok = {
        "status": parsed.get("status") == "verified",
        "token": parsed.get("token") == receipt["token"],
        "round": parsed.get("round") == receipt["round"],
        "path": parsed.get("path") == "reopened.bin",
        "payload_sha256": parsed.get("payload_sha256") == payload_sha,
        "bytes": parsed.get("bytes") == receipt["bytes"],
        "volume_id": parsed.get("volume_id") == receipt["volume_id"],
        "chunk_size": parsed.get("chunk_size") == receipt["chunk_size"],
        "rename": parsed.get("rename_synced") is True,
        "old_name_absent": parsed.get("old_name_absent_after_second_reopen") is True,
        "exact_payload": parsed.get("exact_payload_matches") is True,
        "metadata": parsed.get("metadata_matches_receipt") is True,
        "reopen": parsed.get("reopen_after_close") is True,
    }
    first, second = parsed.get("first_read"), parsed.get("second_read")
    if not isinstance(first, dict) or not isinstance(second, dict):
        required_ok["read_metadata_present"] = False
    else:
        required_ok.update({
            "first_inode": first.get("inode") == receipt["inode"],
            "second_inode": second.get("inode") == receipt["inode"],
            "first_size": first.get("size") == receipt["bytes"],
            "second_size": second.get("size") == receipt["bytes"],
            "first_mode": first.get("mode") == receipt["mode"],
            "second_mode": second.get("mode") == receipt["mode"],
            "first_kind": first.get("kind") == 2,
            "second_kind": second.get("kind") == 2,
        })
    if record["exit_code"] != 0 or not all(required_ok.values()):
        raise HarnessError("cold-reopen result failed wrapper checks: " + json.dumps(required_ok))
    return {"command": record, "result": parsed, "wrapper_checks": required_ok}


REMOTE_REMOVE_TREE = r"""
import json, os, shutil, stat, sys
root, token, expected_dev, expected_ino = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
expected_name = "cpfs-vmpowerloss-" + token
if os.path.basename(root) != expected_name or os.path.realpath(root) != root:
    raise SystemExit("refusing non-canonical owned run root")
info = os.lstat(root)
if not stat.S_ISDIR(info.st_mode) or info.st_dev != expected_dev or info.st_ino != expected_ino:
    raise SystemExit("owned run root identity changed")
def remove(path):
    current = os.lstat(path)
    if stat.S_ISDIR(current.st_mode):
        with os.scandir(path) as entries:
            for entry in entries:
                remove(entry.path)
        os.rmdir(path)
    else:
        os.unlink(path)
parent = os.path.dirname(root)
remove(root)
fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY)
try:
    os.fsync(fd)
finally:
    os.close(fd)
print(json.dumps({"removed": root, "token": token, "parent_fsynced": True}, sort_keys=True))
"""


def owned_qemu_processes(host, token):
    matches = []
    marker = "cpfs-powerloss-" + token
    for item in host_processes(host):
        args = item.get("args", "")
        if marker in args and ("qemu-system" in args or "qemu-kvm" in args):
            matches.append(item)
    return matches


def remove_owned_run_root(host, path, identity, token):
    if not RUN_NAME_RE.fullmatch(pathlib.PurePosixPath(path).name):
        raise OwnershipError("refusing to remove a non-owned run root path")
    record = host_run(host, ["python3", "-c", REMOTE_REMOVE_TREE, path, token,
                             str(identity["dev"]), str(identity["ino"])], 300, check=False)
    if record["exit_code"] != 0:
        raise HarnessError("owned run root cleanup failed: " + record["stderr"][-4000:])
    if host_exists(host, path):
        raise HarnessError("owned run root still exists after cleanup: " + path)
    return decode_json_record(record["stdout"], required_key="removed", label="cleanup result")


def remove_temporary_key(paths):
    removed = []
    for value in paths:
        try:
            os.unlink(value)
            removed.append(value)
        except FileNotFoundError:
            removed.append(value)
    for parent in sorted({str(pathlib.Path(value).parent) for value in paths}):
        try:
            directory = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        except FileNotFoundError:
            continue
    return removed


def public_qemu_record(record):
    return {key: value for key, value in record.items()
            if key not in ("controller", "controller_started", "expectation")}


def create_evidence_run(evidence_root, token):
    path = evidence_root / f"cpfs-vmpowerloss-evidence-{token}"
    path.mkdir(mode=0o700)
    command_log = path / "commands.jsonl"
    write_new(command_log, b"")
    return path, command_log


def cleanup_resources(args, qemu_host, state, evidence_run):
    cleanup = {
        "errors": [],
        "qemu_actions": [],
        "console_copies": [],
        "private_key": None,
        "run_root": None,
        "owned_qemu_after": None,
    }
    helper_item = state.get("helper_process")
    for record in state.get("qemu_records", []):
        if record is None:
            continue
        try:
            if record.get("stopped_verified"):
                finish_qemu_controller(record)
                result = {"already_stopped_and_verified": True,
                          "controller_exit_code": record.get("controller_exit_code")}
            else:
                result = stop_qemu_record(args, qemu_host, record, cleanup=True)
            cleanup["qemu_actions"].append({
                "boot": record.get("boot"), "round": record.get("round"), **result,
            })
        except BaseException as error:
            cleanup["errors"].append("stop owned QEMU round/boot " +
                                     f"{record.get('round')}/{record.get('boot')}: " +
                                     type(error).__name__ + ": " + str(error))
    current = state.get("current_qemu")
    if current is None or current.get("stopped_verified") is True:
        state["current_qemu"] = None
    if helper_item is not None:
        process, argv, started = helper_item
        try:
            cleanup["helper_transport"] = collect_popen(process, argv, started)
        except BaseException as error:
            cleanup["errors"].append("collect guest helper transport: " +
                                     type(error).__name__ + ": " + str(error))
        state["helper_process"] = None
    for index, record in enumerate(state.get("qemu_records", [])):
        existing = record.get("console_local")
        if existing and pathlib.Path(existing).exists():
            continue
        try:
            if not host_exists(qemu_host, record["console"]):
                continue
            local = evidence_run / f"cleanup-console-{index:02d}.log"
            cleanup["console_copies"].append(copy_console(qemu_host, record, local))
            record["console_local"] = str(local)
        except BaseException as error:
            cleanup["errors"].append("copy console: " + type(error).__name__ + ": " + str(error))
    try:
        if state.get("qemu_records") or state.get("run_root") is not None:
            matches = owned_qemu_processes(qemu_host, state.get("token", ""))
            cleanup["owned_qemu_after"] = matches
            if matches:
                cleanup["errors"].append("owned QEMU marker remains after cleanup: " + json.dumps(matches))
        else:
            cleanup["owned_qemu_after"] = []
    except BaseException as error:
        cleanup["errors"].append("owned QEMU post-check: " + type(error).__name__ + ": " + str(error))
    key_paths = state.get("key_paths") or []
    if key_paths:
        try:
            cleanup["private_key"] = {"removed": remove_temporary_key(key_paths)}
        except BaseException as error:
            cleanup["errors"].append("remove temporary key: " + type(error).__name__ + ": " + str(error))
    run_root = state.get("run_root")
    if run_root is not None:
        if cleanup["errors"]:
            cleanup["run_root"] = {"path": run_root["path"], "removed": False,
                                   "reason": "preserved after a cleanup/identity error"}
        else:
            try:
                cleanup["run_root"] = remove_owned_run_root(
                    qemu_host, run_root["path"], run_root["identity"], state["token"])
            except BaseException as error:
                cleanup["errors"].append("remove owned run root: " + type(error).__name__ + ": " + str(error))
                cleanup["run_root"] = {"path": run_root["path"], "removed": False}
    else:
        cleanup["run_root"] = {"removed": False, "reason": "run root was not created"}
    cleanup["safe"] = not cleanup["errors"]
    return cleanup


def report_summary(report):
    return {
        "format": report.get("format"),
        "success": report.get("success"),
        "rounds_requested": report.get("rounds_requested"),
        "rounds_completed": report.get("rounds_completed"),
        "evidence_root": report.get("evidence_run"),
        "report": report.get("report_path"),
        "failures": report.get("failures", []),
        "cleanup_safe": report.get("cleanup", {}).get("safe"),
        "scope": report.get("scope"),
    }


def finalize_report(args, report, state, evidence_run, command_log, started_monotonic):
    finalization_errors = []
    try:
        report["cleanup"] = cleanup_resources(args, args.qemu_host, state, evidence_run)
    except BaseException as error:
        report["cleanup"] = {
            "errors": ["cleanup runner: " + type(error).__name__ + ": " + str(error)],
            "safe": False,
        }
    if report["cleanup"].get("errors"):
        report["failures"].append({"stage": "cleanup", "error": "cleanup errors",
                                   "details": report["cleanup"]["errors"]})
    try:
        report["finished_utc"] = utc_now()
        report["elapsed_seconds"] = round(time.monotonic() - started_monotonic, 3)
        report["checks"] = {
            "rounds_minimum_met": report["rounds_completed"] >= MIN_ROUNDS,
            "all_requested_rounds_completed": report["rounds_completed"] == args.rounds,
            "no_failures": not report["failures"],
            "cleanup_safe": report["cleanup"].get("safe") is True,
            "all_round_checks": all(bool(item.get("checks")) and all(item["checks"].values())
                                    for item in report["rounds"]),
        }
        report["success"] = all(report["checks"].values())
    except BaseException as error:
        finalization_errors.append("summary checks: " + type(error).__name__ + ": " + str(error))
        report["checks"] = {"finalization_complete": False}
        report["success"] = False
    try:
        log_event("run_finished", success=report["success"],
                  cleanup_safe=report["cleanup"].get("safe"),
                  failures=len(report["failures"]))
    except BaseException as error:
        finalization_errors.append("final command-log event: " + type(error).__name__ + ": " + str(error))
    try:
        report["commands"]["sha256"] = sha256_file(command_log)
        report["commands"]["bytes"] = command_log.stat().st_size
    except BaseException as error:
        finalization_errors.append("command-log hash: " + type(error).__name__ + ": " + str(error))
        report["commands"]["sha256"] = None
        report["commands"]["bytes"] = None
    if finalization_errors:
        report["finalization_error"] = finalization_errors
        report["failures"].append({"stage": "finalization", "error": "finalization completed with errors",
                                   "details": finalization_errors})
        report["checks"]["no_failures"] = False
        report["success"] = False
    report_write_error = None
    try:
        write_json_new(args.report, report)
    except BaseException as error:
        report_write_error = type(error).__name__ + ": " + str(error)
    return report_write_error


def main(argv=None):
    args = parse_args(argv)
    if args.preflight_only:
        try:
            source = source_snapshot(args.repo)
            controller = controller_preflight(args.repo)
            qemu = qemu_host_preflight(args.qemu_host, args.qemu, args.base_image,
                                       args.work_root, os.getpid())
        except BaseException as error:
            print(json.dumps({"preflight": False, "error": type(error).__name__ + ": " + str(error)},
                             indent=2, sort_keys=True), file=sys.stderr)
            return 1
        print(json.dumps({"preflight": True, "source": source, "controller": controller,
                          "qemu_host": qemu, "scope": result_scope()},
                         indent=2, sort_keys=True))
        return 0

    token = secrets.token_hex(16)
    try:
        evidence_run, command_log = create_evidence_run(args.evidence_root, token)
    except BaseException as error:
        print(f"cannot create owned evidence directory: {type(error).__name__}: {error}", file=sys.stderr)
        return 2
    global COMMAND_LOG_PATH
    COMMAND_LOG_PATH = str(command_log)
    started_monotonic = time.monotonic()
    started_utc = utc_now()
    report = {
        "format": FORMAT,
        "mode": "vm-hard-reset-recovery",
        "success": False,
        "scope": result_scope(),
        "source": None,
        "controller": None,
        "qemu_host": None,
        "build": None,
        "token": token,
        "started_utc": started_utc,
        "finished_utc": None,
        "elapsed_seconds": None,
        "report_path": str(args.report),
        "evidence_run": str(evidence_run),
        "work_root": args.work_root,
        "run_root": None,
        "key": None,
        "arguments": {key: str(value) if isinstance(value, pathlib.Path) else value
                      for key, value in vars(args).items()},
        "rounds_requested": args.rounds,
        "rounds_completed": 0,
        "rounds": [],
        "checks": {},
        "failures": [],
        "cleanup": None,
        "commands": {"path": str(command_log)},
        "postconditions": {},
    }
    state = {"token": token, "qemu_records": [], "current_qemu": None,
             "helper_process": None, "key_paths": [], "run_root": None}
    stage = "source-preflight"
    report_write_error = None
    try:
        report["source"] = source_snapshot(args.repo)
        stage = "controller-preflight"
        report["controller"] = controller_preflight(args.repo)
        stage = "qemu-host-preflight"
        qemu_preflight = qemu_host_preflight(args.qemu_host, args.qemu, args.base_image,
                                             args.work_root, os.getpid())
        report["qemu_host"] = qemu_preflight
        stage = "build"
        binaries = build_binaries(args.repo, evidence_run)
        report["build"] = binaries
        stage = "temporary-key"
        state["key_paths"] = [str(evidence_run / f"guest-key-{token}"),
                              str(evidence_run / f"guest-key-{token}.pub")]
        key = create_temporary_key(evidence_run, token)
        report["key"] = {k: value for k, value in key.items() if k != "private"}
        stage = "run-root"
        run_root = create_run_root(args.qemu_host, args.work_root, token,
                                   qemu_preflight["qemu_uid"])
        state["run_root"] = run_root
        report["run_root"] = run_root
        log_event("run_ready", token=token, run_root=run_root["path"],
                  evidence_run=str(evidence_run), rounds=args.rounds)
        for round_number in range(1, args.rounds + 1):
            stage = f"round-{round_number}"
            round_report = {"round": round_number}
            report["rounds"].append(round_report)
            run_round(args, args.qemu_host, qemu_preflight, binaries, token, round_number,
                      run_root["path"], evidence_run, key, state, round_report)
            report["rounds_completed"] = round_number
        stage = "postconditions"
        qemu_boot_after = host_run(args.qemu_host, ["cat", "/proc/sys/kernel/random/boot_id"], 15)["stdout"].strip()
        controller_boot_after = pathlib.Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        base_after = host_sha256(args.qemu_host, qemu_preflight["base_image"])
        postconditions = {
            "qemu_host_boot_id_unchanged": qemu_boot_after == qemu_preflight["boot_id"],
            "controller_boot_id_unchanged": controller_boot_after == report["controller"]["boot_id"],
            "base_image_sha256_unchanged": base_after == qemu_preflight["base_image_sha256"],
            "rounds_all_passed": (report["rounds_completed"] == args.rounds and
                                  all(not item.get("failures") for item in report["rounds"])),
            "physical_power_loss_not_claimed": result_scope()["guest_physical_power_loss"] is False,
        }
        report["postconditions"] = postconditions
        if not all(postconditions.values()):
            report["failures"].append({"stage": stage, "error": "postcondition failed",
                                       "details": postconditions})
    except BaseException as error:
        report["failures"].append({
            "stage": stage,
            "error": type(error).__name__ + ": " + str(error),
            "traceback": traceback.format_exc()[-8000:],
        })
    finally:
        try:
            report_write_error = finalize_report(
                args, report, state, evidence_run, command_log, started_monotonic)
        except BaseException as error:
            report_write_error = "uncaught finalization failure: " + type(error).__name__ + ": " + str(error)
    if report_write_error is not None:
        print("failed to publish report: " + report_write_error, file=sys.stderr)
        return 2
    print(json.dumps(report_summary(report), indent=2, sort_keys=True))
    return 0 if report["success"] else 1


def verified_sigkill_and_wait(args, qemu_host, record, state):
    identity = process_identity(qemu_host, record["qemu_pid"])
    if "error" in identity:
        raise OwnershipError("QEMU identity unavailable before SIGKILL: " + json.dumps(identity))
    signal_record = kill_verified_qemu(qemu_host, identity, record["expectation"])
    gone, final_identity = wait_process_gone(qemu_host, record["qemu_pid"],
                                              identity["start_ticks"], args.kill_timeout)
    if not gone:
        raise HarnessError("owned QEMU survived the verified SIGKILL: " + json.dumps(final_identity))
    finish_qemu_controller(record)
    record["stopped_verified"] = True
    if state.get("current_qemu") is record:
        state["current_qemu"] = None
    return {
        "identity": identity,
        "signal": signal_record,
        "gone": True,
        "final_identity": final_identity,
        "controller_exit_code": record.get("controller_exit_code"),
    }


def collect_after_qemu_death(process, argv, started, state):
    state["helper_process"] = None
    try:
        return collect_popen(process, argv, started)
    except BaseException as error:
        return {"argv": argv, "transport_cleanup_error": type(error).__name__ + ": " + str(error)}


def run_round(args, qemu_host, qemu_preflight, binaries, token, round_number,
              run_root, evidence_run, key, state, round_report):
    paths = guest_paths(token)
    payload = payload_bytes(token, round_number, args.size_bytes)
    payload_sha = sha256_bytes(payload)
    round_dir = evidence_run / "rounds" / f"round-{round_number:02d}"
    round_dir.mkdir(parents=True, mode=0o700)
    round_report.update({
        "payload": {"bytes": len(payload), "sha256": payload_sha,
                    "generator": "sha256(seed||be64(block))"},
        "guest_paths": paths,
    })
    seed = create_seed(args, evidence_run, token, round_number, key["public"], qemu_host, run_root)
    overlay = create_overlay(qemu_host, qemu_preflight["base_image_realpath"],
                             qemu_preflight["base_image_info"]["format"], run_root, token, round_number)
    overlay["sha256_initial"] = host_sha256(qemu_host, overlay["overlay"])
    qemu_name = f"cpfs-powerloss-{token}-round-{round_number:02d}"
    serial = f"cpfs-{token[:10]}-r{round_number:02d}"
    round_report.update({"seed": seed, "overlay": overlay,
                         "qemu_name": qemu_name, "disk_serial": serial,
                         "boot_one": {}, "boot_two": {}, "checks": {}, "failures": []})

    boot_one = start_qemu(args, qemu_host, qemu_preflight, overlay, seed["host_iso"], qemu_name,
                          serial, "boot-one", evidence_run, state)
    round_report["boot_one"]["qemu"] = public_qemu_record(boot_one)
    guest_one = wait_guest(args, qemu_host, boot_one["hostfwd_port"], key["private"],
                           token, round_number, boot_one)
    validate_guest_volume(guest_one, serial, token, round_number)
    guest_user_one = guest_user_uid(args, qemu_host, boot_one["hostfwd_port"], key["private"])
    round_report["boot_one"]["guest"] = guest_one
    round_report["boot_one"]["guest_user"] = guest_user_one
    guest_create_volume_parent(args, qemu_host, boot_one["hostfwd_port"], key["private"], paths)
    uploaded = upload_guest_tools(args, qemu_host, boot_one["hostfwd_port"], key["private"],
                                  token, round_number, binaries)
    round_report["boot_one"]["uploaded_tools"] = uploaded
    helper_args = [paths["helper"], "prepare", "--root", paths["volume"],
                   "--token", token, "--round", str(round_number),
                   "--size-bytes", str(args.size_bytes), "--chunk-bytes", str(args.chunk_bytes),
                   "--hold-seconds", str(args.hold_seconds)]
    helper, helper_argv, helper_started = guest_helper_process(
        args, qemu_host, boot_one["hostfwd_port"], key["private"], helper_args)
    state["helper_process"] = (helper, helper_argv, helper_started)
    receipt = read_json_stream(helper.stdout, args.ack_timeout, HELPER_FORMAT,
                               "confirmed CompactFS write receipt")
    validate_prepare_receipt(receipt, token, round_number, args.size_bytes, payload_sha,
                             paths["volume"])
    round_report["boot_one"]["receipt"] = receipt
    volume_access_one = verify_guest_volume_access(
        args, qemu_host, boot_one["hostfwd_port"], key["private"], paths, guest_user_one["uid"])
    round_report["boot_one"]["volume_access"] = volume_access_one
    helper_identity = verify_helper_process(args, qemu_host, boot_one["hostfwd_port"],
                                            key["private"], receipt, paths, guest_one["boot_id"],
                                            guest_user_one["uid"])
    round_report["boot_one"]["helper_process"] = helper_identity
    kill_one = verified_sigkill_and_wait(args, qemu_host, boot_one, state)
    round_report["boot_one"]["hard_reset"] = kill_one
    round_report["boot_one"]["helper_transport"] = collect_after_qemu_death(
        helper, helper_argv, helper_started, state)
    console_one = round_dir / "boot-one-console.log"
    round_report["boot_one"]["console"] = copy_console(qemu_host, boot_one, console_one)
    boot_one["console_local"] = str(console_one)
    overlay["sha256_after_first_reset"] = host_sha256(qemu_host, overlay["overlay"])
    overlay["stat_after_first_reset"] = host_stat(qemu_host, overlay["overlay"])
    initial_identity = overlay.get("identity", {})
    reboot_identity = overlay["stat_after_first_reset"]
    if ("error" in reboot_identity or reboot_identity.get("dev") != initial_identity.get("dev") or
            reboot_identity.get("ino") != initial_identity.get("ino")):
        raise OwnershipError("owned qcow2 overlay identity changed before reboot")

    boot_two = start_qemu(args, qemu_host, qemu_preflight, overlay, seed["host_iso"], qemu_name,
                          serial, "boot-two", evidence_run, state)
    round_report["boot_two"]["qemu"] = public_qemu_record(boot_two)
    guest_two = wait_guest(args, qemu_host, boot_two["hostfwd_port"], key["private"],
                           token, round_number, boot_two)
    validate_guest_volume(guest_two, serial, token, round_number)
    guest_user_two = guest_user_uid(args, qemu_host, boot_two["hostfwd_port"], key["private"])
    if guest_user_two["uid"] != guest_user_one["uid"] or guest_user_two["user"] != guest_user_one["user"]:
        raise OwnershipError("guest workload UID/user changed across the hard reset")
    round_report["boot_two"]["guest"] = guest_two
    round_report["boot_two"]["guest_user"] = guest_user_two
    volume_access_two = verify_guest_volume_access(
        args, qemu_host, boot_two["hostfwd_port"], key["private"], paths, guest_user_two["uid"])
    round_report["boot_two"]["volume_access"] = volume_access_two
    tools_after = verify_guest_tools(args, qemu_host, boot_two["hostfwd_port"],
                                     key["private"], binaries)
    round_report["boot_two"]["tool_hashes"] = tools_after
    format_result = product_format(args, qemu_host, boot_two["hostfwd_port"], key["private"],
                                   paths, receipt["volume_id"])
    round_report["boot_two"]["product_format"] = format_result
    verify_result = helper_verify(args, qemu_host, boot_two["hostfwd_port"], key["private"],
                                  paths, receipt, payload_sha)
    round_report["boot_two"]["verify"] = verify_result
    checks = {
        "confirmed_write_receipt": receipt.get("status") == "confirmed",
        "helper_alive_before_sigkill": helper_identity.get("start_ticks", 0) > 0,
        "qemu_identity_verified_before_sigkill": kill_one["signal"]["verified_before_signal"] is True,
        "sigkill_not_acpi_or_qmp": (kill_one["signal"]["method"] == "SIGKILL" and
                                    kill_one["signal"]["acpi_shutdown"] is False and
                                    kill_one["signal"]["qmp_shutdown"] is False),
        "qemu_process_gone": kill_one["gone"] is True,
        "guest_boot_id_changed": guest_one["boot_id"] != guest_two["boot_id"],
        "guest_machine_id_preserved": guest_one["machine_id"] == guest_two["machine_id"],
        "owned_disk_serial_preserved": guest_one["virtio_disks"] == guest_two["virtio_disks"],
        "product_and_helper_hashes_preserved": tools_after["verified"] is True and
                                                uploaded["observed_sha256"] == tools_after["observed"],
        "guest_workload_uid_preserved": guest_user_two["uid"] == guest_user_one["uid"],
        "product_format_uses_volume_owner": all(volume_access_two["checks"].values()),
        "product_format_volume": all(format_result["checks"].values()),
        "cold_reopen_exact_payload": verify_result["result"]["exact_payload_matches"] is True,
        "cold_reopen_metadata": verify_result["result"]["metadata_matches_receipt"] is True,
        "cold_reopen_rename": verify_result["result"]["rename_synced"] is True,
        "cold_reopen_old_name_absent": verify_result["result"]["old_name_absent_after_second_reopen"] is True,
        "cold_reopen_second_close": verify_result["result"]["reopen_after_close"] is True,
        "all_helper_checks": all(verify_result["result"]["checks"].values()),
    }
    round_report["checks"] = checks
    round_report["failures"] = [name for name, passed in checks.items() if not passed]
    kill_two = verified_sigkill_and_wait(args, qemu_host, boot_two, state)
    round_report["boot_two"]["hard_reset"] = kill_two
    console_two = round_dir / "boot-two-console.log"
    round_report["boot_two"]["console"] = copy_console(qemu_host, boot_two, console_two)
    boot_two["console_local"] = str(console_two)
    overlay["sha256_final"] = host_sha256(qemu_host, overlay["overlay"])
    overlay["final_stat"] = host_stat(qemu_host, overlay["overlay"])
    overlay["final_info"] = json.loads(host_run(qemu_host, ["qemu-img", "info", "--output=json",
                                                            overlay["overlay"]], 30)["stdout"])
    if (overlay["final_stat"].get("dev") != initial_identity.get("dev") or
            overlay["final_stat"].get("ino") != initial_identity.get("ino")):
        raise OwnershipError("owned qcow2 overlay identity changed across verification")
    if round_report["failures"]:
        raise HarnessError("round checks failed: " + ", ".join(round_report["failures"]))
    log_event("round_verified", round=round_number, payload_sha256=payload_sha,
              overlay_final_sha256=overlay["sha256_final"],
              qemu_pid_boot_one=boot_one["qemu_pid"], qemu_pid_boot_two=boot_two["qemu_pid"],
              guest_pid=receipt["guest_pid"])
    return round_report


if __name__ == "__main__":
    raise SystemExit(main())
