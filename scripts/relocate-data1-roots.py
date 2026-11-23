#!/usr/bin/env python3
"""Read-only candidate planner; this is NOT an operational relocator.

There is no copy, archive, restore, symlink publication, or removal code here.
In particular, an empty process snapshot does not fence future opens or writes.
--execute is deliberately and unconditionally refused before source I/O.  A
successful plan is not permission to migrate, retire, or delete any object.

The plan hashes file contents (up to its displayed bounds).  Credential-like
names are rejected, but arbitrary secrets cannot be identified from filenames;
do not run it on a root whose contents are not approved for reading.

Source paths are resolved one component at a time without following symlinks.
Regular files are first pinned with O_PATH|O_NOFOLLOW; their held inode is
then reopened through /proc/self/fd with O_NOATIME.  This procfs magic-link
reopen is intentionally distinct from following a source pathname.  Source
symlinks are refused without reading their target: Linux readlinkat() may
update symlink atime even when the symlink is held with O_NOATIME.
"""

import sys

sys.dont_write_bytecode = True

import argparse
import datetime
import hashlib
import json
import os
import re
import stat
import subprocess


REPOSITORY = "/root/compactfs"
MAX_ENTRIES = 200_000
MAX_DEPTH = 128
MAX_FILE_BYTES = 256 << 20
MAX_TOTAL_FILE_BYTES = 512 << 20
MAX_PROCESSES = 32_768
MAX_PROCESS_FDS = 200_000
SUPPORTED_SOURCE_FS = frozenset(("xfs", "ext4", "tmpfs", "overlay"))
PROTECTED = re.compile(
    r"(?i)(datanext|tiered[-_]vgpu|jcache|media[-_]gateway|xfstests|"
    r"fpga|vivado|vitis|(?:^|[-_])qz(?:\d|[-_]|$)|"
    r"^(?:models?(?:[-_.]|$)|ai(?:[-_.]|$)|codex[-_]ai|"
    r"cpfs(?:native|pebble|\d{3})(?:[-_.]|$)|cpfs[-_](?:multiwriter|mw|xfs)(?:[-_.]|$)|"
    r"data1[-_]|.*archive(?:[-_.]|$)))"
)
SENSITIVE = re.compile(
    r"(?i)(?:^\.env(?:[._-]|$)|credentials?|password|passwd|secret|"
    r"(?:^|[-_.])(?:token|api[-_]?key|private[-_]?key)(?:[-_.]|$)|"
    r"^id_(?:rsa|dsa|ecdsa|ed25519)(?:\.|$)|\.(?:pem|p12|pfx|key)$)"
)


class Unsafe(Exception):
    """An unsafe, incomplete, or indeterminate preflight."""


def checked_path(path, label):
    if (not isinstance(path, str) or not path.startswith("/") or
            path in ("/", "/data1") or "\x00" in path or
            os.path.normpath(path) != path or path.startswith("//")):
        raise Unsafe(label + " must be a normalized, absolute, non-root path")
    return path


def within(path, root):
    return path == root or path.startswith(root.rstrip("/") + "/")


def validate_names(roots, archive):
    if not roots:
        raise Unsafe("at least one explicit source is required")
    roots = [checked_path(root, "source") for root in roots]
    checked_path(archive, "archive")
    if within(archive, "/data1"):
        raise Unsafe("archive target must be outside /data1")
    for root in roots:
        if any(PROTECTED.search(part) for part in root.split("/") if part):
            raise Unsafe("source contains a protected path component")
    for i, root in enumerate(roots):
        if within(archive, root) or within(root, archive):
            raise Unsafe("source and archive overlap")
        for other in roots[:i]:
            if within(root, other) or within(other, root):
                raise Unsafe("source roots overlap")
    return roots


def require_platform():
    if not (hasattr(os, "O_NOATIME") and hasattr(os, "O_NOFOLLOW") and
            hasattr(os, "O_PATH") and hasattr(os, "O_DIRECTORY")):
        raise Unsafe("Linux O_NOATIME, O_NOFOLLOW, O_PATH and O_DIRECTORY are required")


def source_dir_flags():
    require_platform()
    return os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_NOATIME | os.O_CLOEXEC


def identity(st):
    return (st.st_dev, st.st_ino, st.st_mode, st.st_uid, st.st_gid, st.st_nlink,
            st.st_size, st.st_atime_ns, st.st_mtime_ns, st.st_ctime_ns)


def anchor_identity(st):
    # An unrelated process may legitimately create an entry in an ancestor
    # such as /tmp.  That does not replace the directory being pinned.
    return st.st_dev, st.st_ino, st.st_mode, st.st_uid, st.st_gid


def same_entry(fd, name, expected):
    current = os.stat(name, dir_fd=fd, follow_symlinks=False)
    if identity(current) != identity(expected):
        raise Unsafe("source entry changed during inspection")


def open_directory(path):
    """Pin each non-symlink component; never fall back without O_NOATIME."""
    flags = source_dir_flags()
    fd = os.open("/", flags)
    try:
        for name in (part for part in path.split("/") if part):
            before = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if not stat.S_ISDIR(before.st_mode):
                raise Unsafe("a path component is not a real directory")
            child = os.open(name, flags, dir_fd=fd)
            try:
                if anchor_identity(before) != anchor_identity(os.fstat(child)):
                    raise Unsafe("directory changed during open")
                current = os.stat(name, dir_fd=fd, follow_symlinks=False)
                if anchor_identity(before) != anchor_identity(current):
                    raise Unsafe("directory path changed during open")
            except BaseException:
                os.close(child)
                raise
            os.close(fd)
            fd = child
        return fd
    except BaseException:
        os.close(fd)
        raise


def require_directory_path(path, expected):
    fd = open_directory(path)
    try:
        if anchor_identity(os.fstat(fd)) != anchor_identity(expected):
            raise Unsafe("directory path changed during inspection")
    finally:
        os.close(fd)


def decode_mount_path(value):
    return re.sub(r"\\([0-7]{3})", lambda match: chr(int(match.group(1), 8)), value)


def read_mounts():
    with open("/proc/self/mountinfo", "rb") as stream:
        raw = stream.read(8 * 1024 * 1024 + 1)
    if len(raw) > 8 * 1024 * 1024:
        raise Unsafe("mountinfo exceeds bound")
    mounts = []
    for line in os.fsdecode(raw).splitlines():
        fields = line.split()
        try:
            sep = fields.index("-")
            point, fs = decode_mount_path(fields[4]), fields[sep + 1]
        except (ValueError, IndexError) as exc:
            raise Unsafe("invalid mountinfo") from exc
        if not point.startswith("/"):
            raise Unsafe("invalid mountpoint")
        mounts.append((point, fs))
    if not mounts:
        raise Unsafe("empty mountinfo")
    return mounts


def check_mounts(roots, mounts):
    filesystems = {}
    for root in roots:
        if any(within(point, root) for point, _ in mounts):
            raise Unsafe("source is a mountpoint or contains a mount")
        parents = [(point, fs) for point, fs in mounts if within(root, point)]
        if not parents:
            raise Unsafe("source has no visible containing mount")
        maxlen = max(len(point) for point, _ in parents)
        nearest = [(point, fs) for point, fs in parents if len(point) == maxlen]
        if len(nearest) != 1 or nearest[0][1] not in SUPPORTED_SOURCE_FS:
            raise Unsafe("source mount is ambiguous or unsupported for O_NOATIME")
        filesystems[root] = nearest[0][1]
    return filesystems


def read_worktrees():
    # No user Git environment, hooks, or stdout/stderr are exposed.
    env = {"PATH": os.defpath, "LC_ALL": "C", "GIT_OPTIONAL_LOCKS": "0",
           "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null"}
    result = subprocess.run(
        ["git", "--no-optional-locks", "-C", REPOSITORY,
         "worktree", "list", "--porcelain", "-z"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, timeout=15,
        check=False,
    )
    if result.returncode or not result.stdout.endswith(b"\0\0"):
        raise Unsafe("cannot verify repository worktree registrations")
    result_paths = []
    for item in result.stdout.split(b"\0"):
        if item.startswith(b"worktree "):
            path = os.fsdecode(item[len(b"worktree "):])
            if not path.startswith("/"):
                raise Unsafe("invalid worktree registration")
            result_paths.append(path)
    if not result_paths:
        raise Unsafe("empty worktree registration list")
    return result_paths


def check_worktrees(roots, worktrees):
    for root in roots:
        if any(within(path, root) or within(root, path) for path in worktrees):
            raise Unsafe("source overlaps a registered worktree")


def inspect_target(archive):
    parent, name = os.path.split(archive)
    pfd = open_directory(parent)
    try:
        before = os.fstat(pfd)
        try:
            os.stat(name, dir_fd=pfd, follow_symlinks=False)
        except FileNotFoundError:
            pass
        else:
            raise Unsafe("archive target already exists")
        if identity(before) != identity(os.fstat(pfd)):
            raise Unsafe("archive parent changed")
        require_directory_path(parent, before)
        return before.st_dev
    finally:
        os.close(pfd)


def xattr_digests(fd):
    """Record hashes only: attribute values are never serialized or printed."""
    result = []
    for name in sorted(os.listxattr(fd)):
        if SENSITIVE.search(name):
            raise Unsafe("credential-like extended attribute refused without reading")
        value = os.getxattr(fd, name)
        result.append({"name_sha256": hashlib.sha256(os.fsencode(name)).hexdigest(),
                       "value_sha256": hashlib.sha256(value).hexdigest(),
                       "value_bytes": len(value)})
    return result


def metadata(st, kind, relative, attrs):
    return {"relative_path": relative, "type": kind, "device": st.st_dev,
            "inode": st.st_ino, "nlink": st.st_nlink, "mode": stat.S_IMODE(st.st_mode),
            "uid": st.st_uid, "gid": st.st_gid, "size": st.st_size,
            "allocated_bytes": st.st_blocks * 512, "atime_ns": st.st_atime_ns,
            "mtime_ns": st.st_mtime_ns, "ctime_ns": st.st_ctime_ns,
            "xattrs_digest_only": attrs}


def open_pinned_regular(parent_fd, name, expected):
    # O_PATH never opens a substituted FIFO/device for I/O; it pins the inode.
    pfd = os.open(name, os.O_PATH | os.O_NOFOLLOW | os.O_NOATIME | os.O_CLOEXEC,
                  dir_fd=parent_fd)
    try:
        st = os.fstat(pfd)
        if not stat.S_ISREG(st.st_mode) or identity(st) != identity(expected):
            raise Unsafe("regular file changed before pin")
        same_entry(parent_fd, name, expected)
        # /proc/self/fd/N refers to the held inode, not a source pathname.  The
        # kernel magic link itself must be followed to reopen an O_PATH inode.
        fd = os.open("/proc/self/fd/%d" % pfd,
                     os.O_RDONLY | os.O_NONBLOCK | os.O_NOATIME | os.O_CLOEXEC)
        try:
            if identity(os.fstat(fd)) != identity(expected):
                raise Unsafe("pinned file changed before read")
            same_entry(parent_fd, name, expected)
            return fd
        except BaseException:
            os.close(fd)
            raise
    finally:
        os.close(pfd)


def hash_file(fd, expected):
    digest = hashlib.sha256()
    remaining = expected.st_size
    while remaining:
        chunk = os.read(fd, min(1024 * 1024, remaining))
        if not chunk:
            raise Unsafe("file shortened during read")
        digest.update(chunk)
        remaining -= len(chunk)
    if os.read(fd, 1) or identity(os.fstat(fd)) != identity(expected):
        raise Unsafe("file grew or changed during read")
    return digest.hexdigest()


def inventory_root(root, budget):
    parent, name = os.path.split(root)
    pfd = open_directory(parent)
    records = []
    try:
        parent_before = os.fstat(pfd)
        root_st = os.stat(name, dir_fd=pfd, follow_symlinks=False)
        if not stat.S_ISDIR(root_st.st_mode):
            raise Unsafe("source root is not a real directory")
        root_fd = os.open(name, source_dir_flags(), dir_fd=pfd)
        try:
            if identity(os.fstat(root_fd)) != identity(root_st):
                raise Unsafe("source root changed during open")
            same_entry(pfd, name, root_st)
            root_dev = root_st.st_dev

            def record_entry(parent_fd, child, relative, depth):
                if depth > MAX_DEPTH:
                    raise Unsafe("directory depth exceeds bound")
                budget["entries"] += 1
                if budget["entries"] > MAX_ENTRIES:
                    raise Unsafe("entry count exceeds bound")
                if SENSITIVE.search(child):
                    raise Unsafe("credential-like entry refused without reading")
                st = os.stat(child, dir_fd=parent_fd, follow_symlinks=False)
                if st.st_dev != root_dev:
                    raise Unsafe("nested filesystem or mount detected")
                if stat.S_ISLNK(st.st_mode):
                    raise Unsafe("source symlink refused without reading its target")
                if stat.S_ISDIR(st.st_mode):
                    fd = os.open(child, source_dir_flags(), dir_fd=parent_fd)
                    try:
                        if identity(st) != identity(os.fstat(fd)):
                            raise Unsafe("directory changed during open")
                        same_entry(parent_fd, child, st)
                        visit_dir(fd, relative, st, depth)
                        if identity(st) != identity(os.fstat(fd)):
                            raise Unsafe("directory changed during traversal")
                    finally:
                        os.close(fd)
                elif stat.S_ISREG(st.st_mode):
                    if st.st_size > MAX_FILE_BYTES:
                        raise Unsafe("file size exceeds bound")
                    budget["bytes"] += st.st_size
                    if budget["bytes"] > MAX_TOTAL_FILE_BYTES:
                        raise Unsafe("aggregate file size exceeds bound")
                    fd = open_pinned_regular(parent_fd, child, st)
                    try:
                        attrs = xattr_digests(fd)
                        digest = hash_file(fd, st)
                        if identity(os.fstat(fd)) != identity(st):
                            raise Unsafe("regular file changed during inspection")
                        item = metadata(st, "file", relative, attrs)
                        item["sha256"] = digest
                        records.append(item)
                    finally:
                        os.close(fd)
                else:
                    raise Unsafe("special file refused")
                same_entry(parent_fd, child, st)

            def visit_dir(fd, relative, st, depth):
                attrs = xattr_digests(fd)
                records.append(metadata(st, "directory", relative, attrs))
                # A single huge directory must not defeat the global bound
                # before the recursive entry counter has a chance to run.
                names = []
                remaining = MAX_ENTRIES - budget["entries"]
                with os.scandir(fd) as iterator:
                    for entry in iterator:
                        if len(names) >= remaining:
                            raise Unsafe("entry count exceeds bound")
                        names.append(entry.name)
                names.sort()
                if ".git" in names or {"HEAD", "objects", "refs"}.issubset(names):
                    raise Unsafe("Git repository or worktree marker in source")
                # Reject before opening any content if a sensitive name exists.
                if any(SENSITIVE.search(item) for item in names):
                    raise Unsafe("credential-like entry refused without reading")
                if any(PROTECTED.search(item) for item in names):
                    raise Unsafe("protected source entry refused without reading")
                for child in names:
                    path = relative + "/" + child if relative else child
                    record_entry(fd, child, path, depth + 1)
                if identity(st) != identity(os.fstat(fd)):
                    raise Unsafe("directory changed during traversal")

            budget["entries"] += 1
            if budget["entries"] > MAX_ENTRIES:
                raise Unsafe("entry count exceeds bound")
            visit_dir(root_fd, "", root_st, 0)
            if identity(root_st) != identity(os.fstat(root_fd)):
                raise Unsafe("source root changed during traversal")
            same_entry(pfd, name, root_st)
        finally:
            os.close(root_fd)
        if identity(parent_before) != identity(os.fstat(pfd)):
            raise Unsafe("source parent changed during traversal")
        require_directory_path(parent, parent_before)
    finally:
        os.close(pfd)
    return records


def hardlink_groups(inventories):
    groups = {}
    for root, entries in inventories.items():
        for item in entries:
            if item["type"] == "file" and item["nlink"] > 1:
                key = (item["device"], item["inode"])
                groups.setdefault(key, []).append((root, item))
    result = []
    for (device, inode), members in sorted(groups.items()):
        if any(item["nlink"] != len(members) for _, item in members):
            raise Unsafe("hardlink group escapes selected roots or changed")
        result.append({"device": device, "inode": inode,
                       "members": [{"source": root, "relative_path": item["relative_path"]}
                                   for root, item in members]})
    return result


def check_directory_aliases(inventories):
    # Directory hardlinks are not supported here.  A shared directory inode
    # across distinct root inventories indicates overlap through an alias,
    # such as a bind mount, even if their input strings do not overlap.
    seen = {}
    for root, entries in inventories.items():
        for item in entries:
            if item["type"] != "directory":
                continue
            key = item["device"], item["inode"]
            if key in seen and seen[key] != root:
                raise Unsafe("source roots overlap through a directory alias")
            seen[key] = root


def proc_identity(pid):
    with open("/proc/%s/stat" % pid, "rb") as stream:
        raw = stream.read(8193)
    if len(raw) > 8192 or b") " not in raw:
        raise Unsafe("invalid process stat")
    fields = raw.rsplit(b") ", 1)[1].split()
    if len(fields) < 20:
        raise Unsafe("incomplete process stat")
    try:
        return fields[0], int(fields[6]), int(fields[19])
    except ValueError as exc:
        raise Unsafe("invalid process identity") from exc


def check_processes(roots, inventories):
    # Procfs magic links are inspected, never a source symlink or process argv.
    source_inodes = {(item["device"], item["inode"])
                     for entries in inventories.values() for item in entries}
    inspected, descriptors = 0, 0
    def inspect_link(pid, kind, link, kernel_or_zombie):
        try:
            # This readlink is strictly on procfs, never on a source.
            target = os.readlink(link)
            st = os.stat(link)
        except FileNotFoundError as exc:
            # A descriptor may close during enumeration.  For cwd/root/exe,
            # however, a still-live userspace process with an inaccessible
            # link is indeterminate, not a clean reference scan.
            if kind != "fd" and not kernel_or_zombie:
                try:
                    now = proc_identity(pid)
                except FileNotFoundError:
                    return
                if now[0] != b"Z" and not (now[1] & 0x00200000):
                    raise Unsafe("live process path is not visible") from exc
            return
        except PermissionError as exc:
            if kernel_or_zombie:
                return
            raise Unsafe("process references are not fully visible") from exc
        path = target.removesuffix(" (deleted)")
        if ((st.st_dev, st.st_ino) in source_inodes or
                any(within(path, root) for root in roots)):
            raise Unsafe("active process reference: pid %s (%s)" % (pid, kind))

    with os.scandir("/proc") as proc_entries:
        for process in proc_entries:
            pid = process.name
            if not pid.isdigit():
                continue
            try:
                before = proc_identity(pid)
            except FileNotFoundError:
                continue
            inspected += 1
            if inspected > MAX_PROCESSES:
                raise Unsafe("process count exceeds bound")
            kernel_or_zombie = before[0] == b"Z" or bool(before[1] & 0x00200000)
            for kind in ("cwd", "root", "exe"):
                inspect_link(pid, kind, "/proc/%s/%s" % (pid, kind), kernel_or_zombie)
            base = "/proc/%s/fd" % pid
            try:
                iterator = os.scandir(base)
            except FileNotFoundError:
                continue
            with iterator:
                for entry in iterator:
                    descriptors += 1
                    if descriptors > MAX_PROCESS_FDS:
                        raise Unsafe("process descriptor count exceeds bound")
                    inspect_link(pid, "fd", base + "/" + entry.name, kernel_or_zombie)
            try:
                after = proc_identity(pid)
            except FileNotFoundError:
                continue
            if before[2] != after[2]:
                raise Unsafe("process identity changed during inspection")
    return {"processes_seen": inspected, "main_thread_fds_seen": descriptors,
            "matches": 0, "is_fence": False}


def plan(roots, archive):
    require_platform()
    roots = validate_names(roots, archive)
    check_worktrees(roots, read_worktrees())
    mounts = read_mounts()
    filesystems = check_mounts(roots, mounts)
    archive_device = inspect_target(archive)
    budget = {"entries": 0, "bytes": 0}
    inventories = {root: inventory_root(root, budget) for root in roots}
    if any(entries[0]["device"] == archive_device for entries in inventories.values()):
        raise Unsafe("archive and source share a filesystem")
    check_directory_aliases(inventories)
    groups = hardlink_groups(inventories)
    references = check_processes(roots, inventories)
    if read_mounts() != mounts:
        raise Unsafe("mount table changed during planning")
    check_worktrees(roots, read_worktrees())
    if inspect_target(archive) != archive_device:
        raise Unsafe("archive parent filesystem changed during planning")
    unique = {}
    for entries in inventories.values():
        for item in entries:
            unique.setdefault((item["device"], item["inode"]), item["allocated_bytes"])
    return {"version": 1, "status": "INCOMPLETE_READ_ONLY",
            "created_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "execute_supported": False, "authorization": False,
            "archive_target": archive, "archive_device": archive_device,
            "filesystems": filesystems, "inventories": inventories,
            "hardlink_groups": groups, "process_snapshot": references,
            "unique_inodes": len(unique), "allocated_bytes": sum(unique.values()),
            "logical_file_bytes_read": budget["bytes"],
            "limits": {"entries": MAX_ENTRIES, "depth": MAX_DEPTH,
                       "single_file_bytes": MAX_FILE_BYTES,
                       "total_file_bytes_read": MAX_TOTAL_FILE_BYTES,
                       "processes": MAX_PROCESSES, "process_fds": MAX_PROCESS_FDS},
            "limitations": [
                "No copy, archive, restore, publication, deletion, or execution support.",
                "Process and mount snapshots do not fence later changes or other namespaces; "
                "mount-source aliases and private thread descriptor tables remain unproven.",
                "Source symlinks and special files are refused without reading their targets.",
                "Xattr names and values are represented only by digests, not restorable data.",
                "Atime-sensitive symlink reads are deliberately unsupported.",
                "Credential-like names are blocked, but arbitrary secret-bearing files cannot "
                "be identified from names alone; source contents are hashed during planning.",
            ]}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", action="append", required=True,
                        help="explicit absolute source root; repeat for multiple roots")
    parser.add_argument("--archive", required=True, help="proposed non-existing archive root")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--plan", action="store_true",
                      help="read-only planning (default); hashes source file contents")
    mode.add_argument("--execute", action="store_true", help="disabled; always refuses")
    args = parser.parse_args(argv)
    if args.execute:
        print(json.dumps({"status": "EXECUTION_DISABLED", "success": False,
                          "reason": "No proven exclusive fence, durable journal, copy, "
                                    "restore, cutover, or cleanup implementation."}))
        return 2
    try:
        result = plan(args.source, args.archive)
    except Unsafe as exc:
        print(json.dumps({"status": "INCOMPLETE_REFUSED", "success": False,
                          "error_type": type(exc).__name__, "reason": str(exc)}))
        return 1
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        # Exception strings may contain arbitrary paths or xattr names.  Do not
        # serialize them, and never serialize process arguments or contents.
        print(json.dumps({"status": "INCOMPLETE_REFUSED", "success": False,
                          "error_type": type(exc).__name__,
                          "reason": "inspection error; details withheld",
                          "errno": exc.errno if isinstance(exc, OSError) else None}))
        return 1
    print(json.dumps(result, ensure_ascii=True, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
