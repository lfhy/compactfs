#!/usr/bin/env python3
"""Read-only, deliberately incomplete preflight for a proposed relocation.

This tool CANNOT copy, publish, exchange, restore, or retire anything.  A clean
report is not authorization to migrate.  In particular it is not a lock or a
point-in-time snapshot, and it is not a replacement for a crash-safe journal.
Process inspection can miss a nonleader thread's private fd after it unshares
CLONE_FILES, or an fd through an external, already unlinked hardlink.  It does
not guarantee the absence of references.
"""

import sys

sys.dont_write_bytecode = True

import argparse
import base64
import binascii
import hashlib
import json
import os
import re
import stat
import subprocess
import types

DATA1 = "/data1"
DISK4 = "/srv/compactfs-xfs/disk4"
REPOSITORY = "/root/compactfs"
TOOLS = DISK4 + "/data1-evidence-20261123n.A7Olr67s/tools"
PRIOR_TOOLS = {
    "evidence_archive.py": "4787bf8dd20bffb8d560aae52f2aee1ef71b8c5cf49e487fb477343dad2d377e",
    "process_refs.py": "5de25826bc469c689296061d1eb948ada45e6afebc2ebbd90ca482da322479c0",
}
ALLOWED_ROOTS = frozenset(DATA1 + "/" + name for name in (
    "xc-ipafw3d9", "cf27-v55hg4z6", "cpfspebble", "csx-h2184v17",
    "cpfs-weighted-local-h5x_dl7l", "spdk-array-raid0-validation-173v3d_u",
    "compactfs-eventual-crosshost-4w06imh9",
    "compactfs-eventual-crosshost-f5lxa9k7",
    "compactfs-eventual-crosshost-o_07uxcx",
    "compactfs-eventual-fuse-aeb8-j0oc6m54",
    "compactfs-eventual-multipeer-ix9wctx1",
    "compactfs-eventual-snapshot-fuse-158r5gnf",
    "compactfs-eventual-snapshot-fuse-5okw8xi2",
    "compactfs-eventual-snapshot-fuse-i15sbhtz",
))


class Unsafe(Exception):
    """A failed or indeterminate safety check."""


def load_prior_tool(name, path=None):
    """Use exact bytes of prior audit helpers; never import or write pycache."""
    if name not in PRIOR_TOOLS:
        raise Unsafe("unknown prior tool")
    path = path or os.path.join(TOOLS, name)
    fd, before = open_bounded_regular(path, 1024 * 1024)
    try:
        chunks = []
        remaining = before.st_size
        while True:
            chunk = os.read(fd, min(65536, remaining + 1))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
            if remaining < 0:
                raise Unsafe("prior tool grew while reading")
        after = os.fstat(fd)
        if (remaining != 0 or stable_identity(before) != stable_identity(after) or
                stable_identity(before) != input_path_identity(path)):
            raise Unsafe("prior tool changed while reading")
    finally:
        os.close(fd)
    source = b"".join(chunks)
    if hashlib.sha256(source).hexdigest() != PRIOR_TOOLS[name]:
        raise Unsafe("prior tool SHA-256 mismatch: " + name)
    module = types.ModuleType("reviewed_prior_" + name.replace(".", "_"))
    module.__file__ = path
    exec(compile(source, path, "exec"), module.__dict__)
    return module


def stable_identity(st):
    return (st.st_dev, st.st_ino, st.st_mode, st.st_uid, st.st_gid,
            st.st_size, st.st_nlink, st.st_atime_ns, st.st_mtime_ns, st.st_ctime_ns)


def source_open_flags(extra):
    if not hasattr(os, "O_NOATIME"):
        raise Unsafe("O_NOATIME is unavailable; refusing source traversal")
    return extra | os.O_NOATIME | os.O_NOFOLLOW | os.O_CLOEXEC


def pin_input_path(path, *, dir_fd=None):
    """Open a path without following any symlink, including parent components."""
    if not hasattr(os, "O_PATH"):
        raise Unsafe("O_PATH is required")
    path = os.fspath(path)
    if not isinstance(path, str) or not path or "\x00" in path:
        raise Unsafe("invalid input path")
    if path.endswith("/") or path.endswith("/."):
        raise Unsafe("input path must name one entry")
    parts = [part for part in path.split("/") if part not in ("", ".")]
    if not parts or ".." in parts:
        raise Unsafe("input path must not contain parent traversal")
    if dir_fd is not None:
        if path.startswith("/") or len(parts) != 1:
            raise Unsafe("expected one relative path component")
        return os.open(parts[0], os.O_PATH | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=dir_fd)
    directory = os.open("/" if path.startswith("/") else ".",
                        os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        for part in parts[:-1]:
            child = os.open(part, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                            dir_fd=directory)
            os.close(directory)
            directory = child
        return os.open(parts[-1], os.O_PATH | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=directory)
    finally:
        os.close(directory)


def input_path_identity(path, *, dir_fd=None):
    fd = pin_input_path(path, dir_fd=dir_fd)
    try:
        return stable_identity(os.fstat(fd))
    finally:
        os.close(fd)


def open_pinned_directory(path):
    """Pin and reopen a directory without following source-path symlinks."""
    if not hasattr(os, "O_PATH") or not hasattr(os, "O_NOATIME"):
        raise Unsafe("O_PATH and O_NOATIME are required")
    path_fd = pin_input_path(path)
    try:
        before = os.fstat(path_fd)
        if not stat.S_ISDIR(before.st_mode):
            raise Unsafe("expected a real directory")
        # The procfs magic link names only the inode already held by path_fd.
        # O_NOFOLLOW cannot be used on the magic link itself.
        fd = os.open("/proc/self/fd/%d" % path_fd,
                     os.O_RDONLY | os.O_DIRECTORY | os.O_NOATIME | os.O_CLOEXEC)
        try:
            if (stable_identity(before) != stable_identity(os.fstat(fd)) or
                    stable_identity(before) != input_path_identity(path)):
                raise Unsafe("directory identity changed while opening")
            return fd, before
        except BaseException:
            os.close(fd)
            raise
    finally:
        os.close(path_fd)


def open_pinned_regular(path, limit=None, *, dir_fd=None, expected=None):
    """Pin a regular inode before opening for data, without atime writes.

    Reopen the held O_PATH inode through the procfs fd magic link, not the
    original pathname: a pathname swapped to a FIFO or device is never opened
    for data.  Verify both reopened identity and current pathname; callers must
    repeat the pathname/identity check after reading.  There is no non-noatime
    fallback, including for caller-specified manifests inside a source tree.
    """
    if not hasattr(os, "O_PATH") or not hasattr(os, "O_NOATIME"):
        raise Unsafe("O_PATH and O_NOATIME are required")
    path_fd = pin_input_path(path, dir_fd=dir_fd)
    try:
        before = os.fstat(path_fd)
        if not stat.S_ISREG(before.st_mode) or (limit is not None and before.st_size > limit):
            raise Unsafe("expected bounded regular file")
        if expected is not None and stable_identity(before) != stable_identity(expected):
            raise Unsafe("regular file identity changed before hashing")
        # O_NOFOLLOW must not be used here: /proc/self/fd/N is the kernel
        # magic link to our already-pinned regular inode.
        fd = os.open("/proc/self/fd/%d" % path_fd,
                     os.O_RDONLY | os.O_NONBLOCK | os.O_NOATIME | os.O_CLOEXEC)
        try:
            if (stable_identity(before) != stable_identity(os.fstat(fd)) or
                    stable_identity(before) != input_path_identity(path, dir_fd=dir_fd)):
                raise Unsafe("regular file identity changed while opening")
            return fd, before
        except BaseException:
            os.close(fd)
            raise
    finally:
        os.close(path_fd)


def open_bounded_regular(path, limit):
    return open_pinned_regular(path, limit)


def sha256_stable(dir_fd, name, expected):
    # Prior sha256_file() opens by pathname without O_NONBLOCK or fstat.  A
    # concurrent regular-file-to-FIFO swap could block or hash a different inode.
    # Keep its SHA-256 algorithm, but bind this read to the inspected inode.
    fd, before = open_pinned_regular(name, dir_fd=dir_fd, expected=expected)
    try:
        digest = hashlib.sha256()
        remaining = before.st_size
        while remaining > 0:
            data = os.read(fd, min(1024 * 1024, remaining))
            if not data:
                break
            digest.update(data)
            remaining -= len(data)
        if remaining:
            raise Unsafe("regular file ended early during hashing")
        # Detect growth without following an append-only writer indefinitely.
        if os.read(fd, 1):
            raise Unsafe("regular file grew during hashing")
        if (stable_identity(before) != stable_identity(os.fstat(fd)) or
                stable_identity(before) != input_path_identity(name, dir_fd=dir_fd)):
            raise Unsafe("regular file changed during hashing")
        return digest.hexdigest()
    finally:
        os.close(fd)


def load_roots(path):
    fd, st = open_bounded_regular(path, 65536)
    try:
        with os.fdopen(fd, "rb", closefd=False) as stream:
            raw = stream.read(65537)
        if (len(raw) != st.st_size or len(raw) > 65536 or
                stable_identity(st) != stable_identity(os.fstat(fd)) or
                stable_identity(st) != input_path_identity(path)):
            raise Unsafe("manifest changed while reading")
    finally:
        os.close(fd)
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise Unsafe("duplicate key in roots manifest")
            result[key] = value
        return result

    try:
        doc = json.loads(raw, object_pairs_hook=unique_object)
    except (ValueError, UnicodeError) as exc:
        raise Unsafe("invalid roots manifest") from exc
    if not isinstance(doc, dict) or set(doc) != {"version", "roots"}:
        raise Unsafe("unexpected roots manifest structure")
    if type(doc["version"]) is not int or doc["version"] != 1:
        raise Unsafe("unexpected roots manifest version")
    roots = doc["roots"]
    if not isinstance(roots, list) or not roots or any(type(x) is not str for x in roots):
        raise Unsafe("roots must be a nonempty list of strings")
    if len(set(roots)) != len(roots) or any(root not in ALLOWED_ROOTS for root in roots):
        raise Unsafe("duplicate or non-allowlisted root")
    return roots


def within(path, root):
    if root == "/":
        return path.startswith("/")
    return path == root or path.startswith(root + "/")


def parse_mountinfo(raw):
    mounts = []
    for line in raw.splitlines():
        fields = line.split()
        if len(fields) < 10 or "-" not in fields:
            raise Unsafe("invalid mountinfo")
        point = re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), fields[4])
        if not point.startswith("/"):
            raise Unsafe("invalid mountpoint")
        mounts.append(point)
    if not mounts:
        raise Unsafe("empty mountinfo")
    return mounts


def check_mounts(roots, mounts):
    for root in roots:
        if any(within(point, root) for point in mounts):
            raise Unsafe("root or nested mount: " + root)


def validate_archive_target(target, parent=DISK4, source_device=None):
    if (not os.path.isabs(target) or os.path.dirname(target) != parent or
            not re.fullmatch(r"data1-relocate-[A-Za-z0-9][A-Za-z0-9._-]*", os.path.basename(target))):
        raise Unsafe("archive must be a uniquely named direct child of disk4")
    parent_fd, parent_st = open_pinned_directory(parent)
    try:
        if source_device is not None and parent_st.st_dev == source_device:
            raise Unsafe("archive parent shares the source filesystem")
        try:
            os.stat(os.path.basename(target), dir_fd=parent_fd, follow_symlinks=False)
        except FileNotFoundError:
            pass
        else:
            raise Unsafe("archive target already exists")
        if (stable_identity(parent_st) != stable_identity(os.fstat(parent_fd)) or
                stable_identity(parent_st) != input_path_identity(parent)):
            raise Unsafe("archive parent changed during validation")
    finally:
        os.close(parent_fd)


def parse_worktrees(raw):
    if not raw.endswith(b"\0\0"):
        raise Unsafe("incomplete Git worktree output")
    paths = []
    for part in raw.split(b"\0"):
        if part.startswith(b"worktree "):
            path = os.fsdecode(part[len(b"worktree "):])
            if not os.path.isabs(path):
                raise Unsafe("nonabsolute worktree path")
            paths.append(path)
    if not paths:
        raise Unsafe("empty Git worktree list")
    return paths


def check_worktrees(roots, paths):
    for root in roots:
        for path in paths:
            if within(path, root) or within(root, path):
                raise Unsafe("registered worktree overlaps candidate: " + root)


def read_worktrees():
    env = dict(os.environ, GIT_OPTIONAL_LOCKS="0", LC_ALL="C")
    result = subprocess.run(
        ["git", "--no-optional-locks", "-C", REPOSITORY,
         "worktree", "list", "--porcelain", "-z"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, timeout=15, check=False)
    if result.returncode:
        raise Unsafe("could not read Git worktree registration")
    return parse_worktrees(result.stdout)


def proc_stat(proc, pid):
    with open(os.path.join(proc, str(pid), "stat"), "rb") as stream:
        raw = stream.read(8193)
    if len(raw) > 8192 or b") " not in raw:
        raise Unsafe("invalid process stat")
    parts = raw.rsplit(b") ", 1)[1].split()
    if len(parts) < 20:
        raise Unsafe("incomplete process stat")
    try:
        return (parts[0].decode("ascii"), int(parts[1]), int(parts[6]), int(parts[19]))
    except (ValueError, UnicodeError) as exc:
        raise Unsafe("invalid process identity") from exc


def bounded_read(path, limit):
    with open(path, "rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise Unsafe("process metadata exceeds inspection limit")
    return data


def own_cmdline_for_scan(data, options, expected_argv=None):
    """Mask only this verifier's exact, parsed path option values."""
    parts = data.split(b"\0")
    if expected_argv is not None and parts != [os.fsencode(arg) for arg in expected_argv] + [b""]:
        raise Unsafe("verifier command line identity mismatch")
    expected = {os.fsencode("--" + key): os.fsencode(value) for key, value in options.items()}
    seen = set()
    for index, part in enumerate(parts):
        for option, value in expected.items():
            if part == option:
                if option in seen or index + 1 >= len(parts) or parts[index + 1] != value:
                    raise Unsafe("ambiguous verifier command line")
                seen.add(option)
                parts[index + 1] = b""
            elif part.startswith(option + b"="):
                if option in seen or part != option + b"=" + value:
                    raise Unsafe("ambiguous verifier command line")
                seen.add(option)
                parts[index] = option
    if seen != set(expected):
        raise Unsafe("verifier command line does not match parsed options")
    return b"\0".join(parts)


def check_processes(roots, prior_proc, proc="/proc", *, self_pid=None,
                    self_options=None, self_argv=None, block_heavy=False):
    # The earlier process_refs.matches() is reused, but its main() silently
    # ignored permissions and wrote a report, so this wrapper does neither.
    self_pid = os.getpid() if self_pid is None else self_pid
    saw_self = False
    verified_self_cmdline = False
    for name in os.listdir(proc):
        if not name.isdigit():
            continue
        pid = int(name)
        base = os.path.join(proc, name)
        try:
            identity = proc_stat(proc, pid)
        except FileNotFoundError:
            continue
        if pid == self_pid:
            saw_self = True
        is_kernel_or_zombie = identity[0] == "Z" or bool(identity[2] & 0x00200000)
        if pid == self_pid and self_options is not None and is_kernel_or_zombie:
            raise Unsafe("invalid verifier process state")
        for kind in ("cwd", "root", "exe"):
            try:
                value = os.readlink(os.path.join(base, kind))
            except FileNotFoundError:
                if is_kernel_or_zombie or not os.path.exists(base):
                    continue
                raise Unsafe("missing process " + kind + " for pid " + name)
            if prior_proc.matches(value, roots):
                raise Unsafe("active process " + kind + " reference: pid " + name)
        try:
            fds = os.listdir(os.path.join(base, "fd"))
        except FileNotFoundError:
            if is_kernel_or_zombie or not os.path.exists(base):
                continue
            raise Unsafe("missing process fd directory: pid " + name)
        for fd in fds:
            try:
                value = os.readlink(os.path.join(base, "fd", fd))
            except FileNotFoundError:  # The descriptor was closed during enumeration.
                continue
            if prior_proc.matches(value, roots):
                raise Unsafe("active process fd reference: pid " + name)
        for kind, limit in (("maps", 32 * 1024 * 1024), ("cmdline", 4 * 1024 * 1024)):
            try:
                data = bounded_read(os.path.join(base, kind), limit)
            except FileNotFoundError:
                if is_kernel_or_zombie or not os.path.exists(base):
                    continue
                raise Unsafe("missing process " + kind + ": pid " + name)
            if kind == "cmdline" and pid == self_pid and self_options is not None:
                data = own_cmdline_for_scan(data, self_options, self_argv)
                verified_self_cmdline = True
            if kind == "cmdline" and block_heavy:
                markers = (b"compare-old-singlewriter.py", b"benchmark-multiwriter.py",
                           b"compactfs-multiwriter-client", b"scripts/benchmark-")
                executable = data.split(b"\0", 1)[0].rsplit(b"/", 1)[-1]
                # Include common shell word delimiters; this remains only a
                # conservative marker, not a parser or proof of quiescence.
                fio_shell = re.search(rb"(?:^|[\s/\"'`;|&(){}\0])fio(?:[\s\"'`;|&(){}<>\0]|$)", data)
                if any(marker in data for marker in markers) or executable == b"fio" or fio_shell:
                    raise Unsafe("known benchmark is active: pid " + name)
            if any(os.fsencode(root) in data for root in roots):
                raise Unsafe("active process " + kind + " reference: pid " + name)
        try:
            # State and parent can legitimately change while inspecting a live
            # process.  Start time identifies PID reuse; state is not identity.
            if proc_stat(proc, pid)[3] != identity[3]:
                raise Unsafe("process identity changed: pid " + name)
        except FileNotFoundError:
            if pid == self_pid and self_options is not None:
                raise Unsafe("verifier process disappeared during inspection")
            continue
    if self_options is not None and (not saw_self or not verified_self_cmdline):
        raise Unsafe("verifier process missing from inspection")


def scan_tree(root, prior, mounts, with_hash=True):
    """Inventory without following links; every traversed parent is held open."""
    check_mounts([root], mounts)
    parent, name = os.path.split(root)
    if not name:
        raise Unsafe("root must be a named directory")
    parent_fd, parent_st = open_pinned_directory(parent)
    records = {}
    try:
        if stable_identity(parent_st) != stable_identity(os.fstat(parent_fd)):
            raise Unsafe("root parent changed before traversal")
        root_st = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
        if not stat.S_ISDIR(root_st.st_mode):
            raise Unsafe("root is not a real directory: " + root)
        root_dev = root_st.st_dev

        def visit(dir_fd, child, rel):
            st = os.stat(child, dir_fd=dir_fd, follow_symlinks=False)
            if rel == "" and stable_identity(st) != stable_identity(root_st):
                raise Unsafe("root changed before traversal: " + root)
            if st.st_dev != root_dev:
                raise Unsafe("nested filesystem: " + rel)
            kind = prior.entry_type(st)
            if kind not in ("directory", "regular", "symlink"):
                raise Unsafe("special entry: " + rel)
            if kind == "symlink":
                # readlink(2), including readlinkat on an O_PATH fd, updates
                # symlink atime on relatime mounts.  The source is in scope for
                # read-only inspection, so do not read the target at all.
                raise Unsafe("symlink target inspection may update atime: " + rel)
            anchored = "/proc/self/fd/%d/%s" % (dir_fd, child)
            item = {"path": rel, "type": kind, "mode": stat.S_IMODE(st.st_mode),
                    "uid": st.st_uid, "gid": st.st_gid, "size": st.st_size,
                    "atime_ns": st.st_atime_ns, "mtime_ns": st.st_mtime_ns,
                    "ctime_ns": st.st_ctime_ns,
                    "nlink": st.st_nlink, "dev": st.st_dev, "ino": st.st_ino,
                    "xattrs": prior.read_xattrs(anchored)}
            if kind == "regular" and with_hash:
                item["sha256"] = sha256_stable(dir_fd, child, st)
            records[rel] = item
            if kind == "directory":
                flags = source_open_flags(os.O_RDONLY | os.O_DIRECTORY)
                fd = os.open(child, flags, dir_fd=dir_fd)
                try:
                    if stable_identity(st) != stable_identity(os.fstat(fd)):
                        raise Unsafe("directory changed before traversal: " + rel)
                    with os.scandir(fd) as entries:
                        names = sorted(entry.name for entry in entries)
                    if ".git" in names or {"HEAD", "objects", "refs"}.issubset(names):
                        raise Unsafe("Git repository marker: " + rel)
                    for sub in names:
                        visit(fd, sub, rel + "/" + sub if rel else sub)
                    if stable_identity(st) != stable_identity(os.fstat(fd)):
                        raise Unsafe("directory changed during traversal: " + rel)
                finally:
                    os.close(fd)
            if stable_identity(st) != stable_identity(os.stat(child, dir_fd=dir_fd, follow_symlinks=False)):
                raise Unsafe("entry changed during traversal: " + rel)

        visit(parent_fd, name, "")
        if (stable_identity(parent_st) != stable_identity(os.fstat(parent_fd)) or
                stable_identity(parent_st) != input_path_identity(parent)):
            raise Unsafe("root parent changed during traversal")
    finally:
        os.close(parent_fd)
    groups = {}
    for item in records.values():
        if item["type"] != "directory" and item["nlink"] > 1:
            groups.setdefault((item["dev"], item["ino"]), []).append(item)
    for entries in groups.values():
        if any(item["nlink"] != len(entries) for item in entries):
            raise Unsafe("hardlink escapes candidate root")
    return records


def compare_views(left, right, prior, same_source=False):
    """Return mismatches; allocation and directory size intentionally differ."""
    if not isinstance(left, dict) or not isinstance(right, dict):
        raise Unsafe("comparison requires two complete inventories")
    problems = []
    if set(left) != set(right):
        problems.append("entry set differs")
    if any(not items or not isinstance(items.get(""), dict) or
           items[""].get("type") != "directory" for items in (left, right)):
        problems.append("missing directory root")
    required = ("path", "type", "mode", "uid", "gid", "size", "atime_ns", "mtime_ns",
                "nlink", "dev", "ino", "xattrs") + (("ctime_ns",) if same_source else ())
    for items in (left, right):
        for name, item in sorted(items.items(), key=lambda pair: str(pair[0])):
            if not isinstance(name, str) or not isinstance(item, dict):
                problems.append(str(name) + ": invalid entry metadata")
                continue
            if name and (name == "." or "\x00" in name or
                         os.path.isabs(name) or os.path.normpath(name) != name or
                         name == ".." or name.startswith("../")):
                problems.append(name + ": unsupported entry path")
            if name:
                parent = items.get(os.path.dirname(name))
                if not isinstance(parent, dict) or parent.get("type") != "directory":
                    problems.append(name + ": missing or nondirectory parent")
            for field in required:
                if field not in item:
                    problems.append(name + ": missing " + field)
            if item.get("path") != name:
                problems.append(name + ": embedded path mismatch")
            if item.get("type") not in ("regular", "directory", "symlink"):
                problems.append(name + ": unsupported entry type")
            allowed = set(required) | {"ctime_ns", "blocks"}
            if item.get("type") == "regular":
                allowed.add("sha256")
            elif item.get("type") == "symlink":
                allowed.add("link_target")
            if set(item) - allowed:
                problems.append(name + ": unsupported entry metadata")
            for field in ("mode", "uid", "gid", "size", "atime_ns", "mtime_ns",
                          "nlink", "dev", "ino") + (("ctime_ns",) if same_source else ()):
                if field in item and type(item[field]) is not int:
                    problems.append(name + ": invalid " + field)
            for field in ("mode", "uid", "gid", "size", "nlink", "dev", "ino"):
                if type(item.get(field)) is int and item[field] < (1 if field in ("nlink", "ino") else 0):
                    problems.append(name + ": invalid " + field)
            if type(item.get("mode")) is int and item["mode"] > 0o7777:
                problems.append(name + ": invalid mode")
            attrs = item.get("xattrs")
            if not isinstance(attrs, dict) or any(type(k) is not str or type(v) is not str
                                                  for k, v in attrs.items()):
                problems.append(name + ": invalid xattrs")
            else:
                for key, value in attrs.items():
                    try:
                        if (not key or "\x00" in key or
                                base64.b64encode(base64.b64decode(value, validate=True)).decode("ascii") != value):
                            raise ValueError("invalid xattr encoding")
                    except (ValueError, UnicodeEncodeError, binascii.Error):
                        problems.append(name + ": invalid xattrs")
                        break
            if item.get("type") == "regular" and (type(item.get("sha256")) is not str or
                    not re.fullmatch(r"[0-9a-f]{64}", item["sha256"])):
                problems.append(name + ": missing or invalid SHA-256")
            if item.get("type") == "symlink" and (type(item.get("link_target")) is not str or
                                                     not item["link_target"] or
                                                     "\x00" in item["link_target"]):
                problems.append(name + ": missing or invalid symlink target")
            elif item.get("type") == "symlink" and type(item.get("size")) is int:
                try:
                    if len(os.fsencode(item["link_target"])) != item["size"]:
                        problems.append(name + ": invalid symlink target size")
                except UnicodeError:
                    problems.append(name + ": invalid symlink target")
        groups = {}
        for item in items.values():
            if (isinstance(item, dict) and item.get("type") in ("regular", "symlink") and
                    all(type(item.get(field)) is int for field in ("dev", "ino", "nlink"))):
                groups.setdefault((item["dev"], item["ino"]), []).append(item)
        for group in groups.values():
            if any(item["nlink"] != len(group) for item in group):
                problems.append("hardlink group is incomplete or inconsistent")
            fields = ("type", "mode", "uid", "gid", "size", "atime_ns", "mtime_ns",
                      "nlink", "xattrs", "sha256", "link_target")
            if same_source:
                fields += ("ctime_ns",)
            if any(any(item.get(field) != group[0].get(field) for field in fields)
                   for item in group[1:]):
                problems.append("hardlink group has inconsistent metadata or content")
    link_fields = ("path", "type", "nlink", "dev", "ino")
    if all(isinstance(item, dict) and all(field in item for field in link_fields)
           for items in (left, right) for item in items.values()):
        try:
            llinks = prior.hardlink_membership(left)
            rlinks = prior.hardlink_membership(right)
        except (KeyError, TypeError, ValueError):
            llinks = rlinks = {}
            problems.append("hardlink membership unavailable: invalid metadata")
    else:
        llinks = rlinks = {}
        problems.append("hardlink membership unavailable: missing metadata")
    fields = ["type", "mode", "uid", "gid", "atime_ns", "mtime_ns", "nlink", "xattrs"]
    if same_source:
        fields += ["dev", "ino", "ctime_ns"]
    for name in sorted(set(left) & set(right), key=str):
        if not isinstance(name, str):
            continue
        a, b = left[name], right[name]
        if not isinstance(a, dict) or not isinstance(b, dict) or \
                "type" not in a or "type" not in b:
            problems.append(name + ": missing entry metadata")
            continue
        for field in fields:
            if field not in a or field not in b:
                problems.append(name + ": missing " + field)
            elif a[field] != b[field]:
                problems.append(name + ": " + field)
        if a["type"] != "directory" and a.get("size") != b.get("size"):
            problems.append(name + ": size")
        if a["type"] == "regular" and ("sha256" not in a or "sha256" not in b or
                                        a["sha256"] != b["sha256"]):
            problems.append(name + ": missing or different SHA-256")
        if a["type"] == "symlink" and (
                "link_target" not in a or "link_target" not in b or
                a["link_target"] != b["link_target"]):
            problems.append(name + ": symlink target")
        if llinks.get(name) != rlinks.get(name):
            problems.append(name + ": hardlink membership")
    return problems


def failure_disposition(phase):
    """Advice only; never performs an exchange or a partial cleanup."""
    if phase == "before_exchange":
        return "STOP_KEEP_SOURCE_AND_ARCHIVE"
    if phase == "exchanged_source_intact":
        return "STOP_MANUAL_IDENTITY_CHECK_BEFORE_EXCHANGE_BACK"
    if phase in ("partial_retirement", "unknown"):
        return "STOP_PRESERVE_ALL_MANUAL_RECOVERY_REQUIRED"
    raise Unsafe("unknown recovery state")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--manifest", help="JSON with exact allowlisted roots")
    parser.add_argument("--archive", help="proposed non-existing disk4 archive path")
    parser.add_argument("--full-scan", action="store_true", help="explicitly hash every file twice")
    parser.add_argument("--execute", action="store_true", help="always refused; execution is not implemented")
    args = parser.parse_args(argv)
    if args.execute:
        raise Unsafe("execution, exchange, retirement, and resume are not implemented")
    if not args.manifest or not args.archive:
        raise Unsafe("--manifest and --archive are required")
    if os.geteuid() != 0:
        raise Unsafe("root is required for the process and xattr preflight")
    if not hasattr(sys, "orig_argv"):
        raise Unsafe("original verifier command line is unavailable")
    roots = load_roots(args.manifest)
    prior = load_prior_tool("evidence_archive.py")
    prior_proc = load_prior_tool("process_refs.py")
    with open("/proc/self/mountinfo", "r", encoding="utf-8") as stream:
        mounts = parse_mountinfo(stream.read())
    if DATA1 not in mounts or DISK4 not in mounts:
        raise Unsafe("expected filesystem mountpoints are missing")
    source_fd, source_st = open_pinned_directory(DATA1)
    try:
        validate_archive_target(args.archive, source_device=source_st.st_dev)
        check_mounts(roots, mounts)
        check_worktrees(roots, read_worktrees())
        self_options = {"manifest": args.manifest, "archive": args.archive}
        check_processes(roots, prior_proc, self_options=self_options,
                        self_argv=sys.orig_argv, block_heavy=args.full_scan)
        inventories = {}
        for root in roots:
            first = scan_tree(root, prior, mounts, with_hash=args.full_scan)
            if first[""]["dev"] != source_st.st_dev:
                raise Unsafe("root is not on /data1: " + root)
            if args.full_scan:
                second = scan_tree(root, prior, mounts, with_hash=True)
                if compare_views(first, second, prior, same_source=True):
                    raise Unsafe("source changed across inventories: " + root)
            inventories[root] = first
        with open("/proc/self/mountinfo", "r", encoding="utf-8") as stream:
            check_mounts(roots, parse_mountinfo(stream.read()))
        check_worktrees(roots, read_worktrees())
        check_processes(roots, prior_proc, self_options=self_options,
                        self_argv=sys.orig_argv, block_heavy=args.full_scan)
        validate_archive_target(args.archive, source_device=source_st.st_dev)
        if (stable_identity(source_st) != stable_identity(os.fstat(source_fd)) or
                stable_identity(source_st) != input_path_identity(DATA1)):
            raise Unsafe("source parent changed during preflight")
        output = {"status": "INCOMPLETE_READ_ONLY", "dry_run": True,
                  "execution_allowed": False, "full_scan": args.full_scan,
                  "archive_proposal": args.archive,
                  "limitations": ["no copy, fsync, publication, exchange, rollback or retire",
                                  "no durable report or resume journal",
                                  "CLI cannot inspect an archive or final symlink view",
                                  "source symlinks are refused without reading their targets",
                                  "process checks can miss nonleader threads with unshared CLONE_FILES",
                                  "process path checks can miss external unlinked hardlink inode references",
                                  "not a lock, retirement authorization, or proof of quiescence across mount namespaces"],
                  "roots": {root: {"entries": len(items),
                                      "regular_files": sum(x["type"] == "regular" for x in items.values()),
                                      "directories": sum(x["type"] == "directory" for x in items.values()),
                                      "symlinks": sum(x["type"] == "symlink" for x in items.values())}
                            for root, items in inventories.items()}}
        if args.full_scan:
            output["inventories"] = inventories
        print(json.dumps(output, sort_keys=True, ensure_ascii=True))
        # Even a clean read-only audit is intentionally not an actionable PASS.
        return 2
    finally:
        os.close(source_fd)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (Unsafe, OSError, subprocess.SubprocessError, RecursionError) as exc:
        print(json.dumps({"status": "INCOMPLETE_REFUSED", "execution_allowed": False,
                          "error": str(exc)}, ensure_ascii=True), file=sys.stderr)
        raise SystemExit(1)
