#!/usr/bin/env python3
"""Archive explicit /data1 roots to another disk, verify, then remove them.

This is the operational counterpart of `relocate-data1-roots.py`, which is
read-only.  Every root comes from an operator-approved list file; nothing is
discovered automatically.  Paths are walked component by component without
following symlinks, directories and files are read through /proc/self/fd with
O_NOATIME so a scan does not update access times, a root containing a special
file is refused, and removal re-verifies the recorded (device, inode, mode)
identity of every top-level root before deleting anything.

Typical flow (run each stage, inspect its output, then continue):

    scripts/archive-data1-roots.py scan   --root-list roots.txt --out manifest.json
    scripts/archive-data1-roots.py copy   --root-list roots.txt --archive DIR
    scripts/archive-data1-roots.py verify --root-list roots.txt --manifest M \
        --payload DIR/data
    scripts/archive-data1-roots.py remove --root-list roots.txt --manifest M \
        --expect-roots-sha256 $(sha256sum roots.txt | cut -d' ' -f1)

`remove` additionally re-verifies the source tree against the manifest, so a
root that changed after the archive was taken is refused instead of deleted.
The report is a recoverable cross-disk migration, not a physical wipe: the
archive and any restore copy are the data owners afterwards.
"""

import sys

sys.dont_write_bytecode = True

import argparse
import errno
import hashlib
import json
import os
import stat
import subprocess
import time

CHUNK = 1 << 20
MAX_DEPTH = 64
DEFAULT_SOURCE = "/data1"


class Unsafe(Exception):
    """An unsafe, incomplete, or indeterminate operation."""


def open_dir_chain(base_fd, parts):
    fd = os.dup(base_fd)
    try:
        for part in parts:
            new = os.open(part,
                          os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                          dir_fd=fd)
            os.close(fd)
            fd = new
    except BaseException:
        os.close(fd)
        raise
    return fd


def open_dir_chain_noatime(base_fd, parts):
    fd = os.dup(base_fd)
    try:
        for part in parts:
            new = os.open(part,
                          os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW |
                          os.O_NOATIME,
                          dir_fd=fd)
            os.close(fd)
            fd = new
    except BaseException:
        os.close(fd)
        raise
    return fd


def reopen_noatime(path_fd):
    return os.open("/proc/self/fd/%d" % path_fd, os.O_RDONLY | os.O_NOATIME)


def sha256_fd(fd):
    digest = hashlib.sha256()
    while True:
        block = os.read(fd, CHUNK)
        if not block:
            return digest.hexdigest()
        digest.update(block)


def xattrs(path, follow=False):
    out = {}
    try:
        names = os.listxattr(path, follow_symlinks=follow)
    except OSError as exc:
        if exc.errno in (95, 61, 1):  # ENOTSUP, ENODATA, EPERM
            return out
        raise
    for name in sorted(names):
        try:
            out[name] = os.getxattr(path, name, follow_symlinks=follow).hex()
        except OSError as exc:
            if exc.errno in (61, 95):
                continue
            raise
    return out


def entry_fields(st, rel):
    return {
        "path": rel,
        "type": ("dir" if stat.S_ISDIR(st.st_mode) else
                 "file" if stat.S_ISREG(st.st_mode) else "link"),
        "mode": stat.S_IMODE(st.st_mode),
        "uid": st.st_uid,
        "gid": st.st_gid,
        "mtime_ns": st.st_mtime_ns,
        "atime_ns": st.st_atime_ns,
        "size": st.st_size,
        "nlink": st.st_nlink,
        "rdev": st.st_rdev,
    }


def read_file_entry(dir_fd, child, crel):
    cfd = os.open(child, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=dir_fd)
    try:
        rfd = reopen_noatime(cfd)
        try:
            sst = os.fstat(rfd)
            if not stat.S_ISREG(sst.st_mode):
                raise Unsafe("file changed type: %s" % crel)
            rec = entry_fields(sst, crel)
            rec["_dev"] = sst.st_dev
            rec["_ino"] = sst.st_ino
            rec["sha256"] = sha256_fd(rfd)
            rec["xattrs"] = xattrs("/proc/self/fd/%d" % rfd)
            return rec
        finally:
            os.close(rfd)
    finally:
        os.close(cfd)


def walk_root(base_fd, name, out, root_stats):
    top = os.stat(name, dir_fd=base_fd, follow_symlinks=False)
    if not stat.S_ISDIR(top.st_mode):
        raise Unsafe("root %r is not a directory" % name)
    root_stats[name] = [top.st_dev, top.st_ino, top.st_mode]
    stack = [[name]]
    while stack:
        parts = stack.pop()
        relpath = "/".join(parts)
        parent_fd = open_dir_chain(base_fd, parts[:-1])
        try:
            fd = os.open(parts[-1],
                         os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                         dir_fd=parent_fd)
        finally:
            os.close(parent_fd)
        try:
            check_fd = reopen_noatime(fd)
            try:
                st = os.fstat(check_fd)
                if not stat.S_ISDIR(st.st_mode):
                    raise Unsafe("directory changed type: %s" % relpath)
                rec = entry_fields(st, relpath)
                rec["_dev"] = st.st_dev
                rec["_ino"] = st.st_ino
                rec["xattrs"] = xattrs("/proc/self/fd/%d" % check_fd)
                out.append(rec)
                names = sorted(os.listdir(check_fd))
            finally:
                os.close(check_fd)
            for child in names:
                cst = os.stat(child, dir_fd=fd, follow_symlinks=False)
                crel = relpath + "/" + child
                if stat.S_ISDIR(cst.st_mode):
                    if len(parts) >= MAX_DEPTH:
                        raise Unsafe("depth limit at %s" % crel)
                    stack.append(parts + [child])
                elif stat.S_ISREG(cst.st_mode):
                    out.append(read_file_entry(fd, child, crel))
                elif stat.S_ISLNK(cst.st_mode):
                    rec = entry_fields(cst, crel)
                    rec["_dev"] = cst.st_dev
                    rec["_ino"] = cst.st_ino
                    rec["link"] = os.readlink(child, dir_fd=fd)
                    rec["xattrs"] = xattrs("/proc/self/fd/%d/%s" %
                                           (fd, child), follow=False)
                    out.append(rec)
                else:
                    raise Unsafe("special file refused: %s" % crel)
        finally:
            os.close(fd)


def roots_from(root_list):
    names = [line.strip() for line in open(root_list, encoding="utf-8")
             if line.strip()]
    seen = set()
    for name in names:
        if ("/" in name or name in (".", "..") or not name
                or name in seen):
            raise Unsafe("invalid root %r" % name)
        seen.add(name)
    return names


def check_nested_mounts(source, names):
    """Refuse a root which is, or contains, any visible mount point."""
    points = []
    try:
        stream = open("/proc/self/mountinfo", encoding="utf-8")
    except OSError as exc:
        raise Unsafe("cannot read mountinfo: %s" % exc)
    with stream:
        for line in stream:
            fields = line.split()
            if len(fields) < 5:
                raise Unsafe("invalid mountinfo")
            point = fields[4].replace("\\040", " ").replace(
                "\\011", "\t").replace("\\012", "\n").replace(
                "\\134", "\\")
            if not point.startswith("/"):
                raise Unsafe("invalid mount point")
            points.append(point)
    for name in names:
        root = os.path.abspath(os.path.join(source, name))
        prefix = root.rstrip("/") + "/"
        for point in points:
            if point == root or point.startswith(prefix):
                raise Unsafe("root contains or is a mount point: %s" % name)


def target_within(target, root):
    if target.endswith(" (deleted)"):
        target = target[:-len(" (deleted)")]
    target = os.path.abspath(target)
    root = os.path.abspath(root)
    return target == root or target.startswith(root.rstrip("/") + "/")


def check_visible_references(source, names):
    """Best-effort refusal when a local process visibly owns a candidate.

    This enumeration cannot fence processes in other pid namespaces or a
    process which opens the tree after the scan. Removal performs the same
    check immediately before its deletion loop and still requires source
    quiescence.
    """
    roots = [os.path.abspath(os.path.join(source, name)) for name in names]
    checked = 0
    try:
        pids = sorted((entry for entry in os.listdir("/proc")
                       if entry.isdigit()), key=int)
    except OSError as exc:
        raise Unsafe("cannot enumerate /proc: %s" % exc)
    for pid in pids:
        base = "/proc/" + pid
        paths = [base + "/cwd"]
        try:
            paths.extend(base + "/fd/" + fd
                         for fd in os.listdir(base + "/fd"))
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            pass
        for path in paths:
            try:
                target = os.readlink(path)
            except (FileNotFoundError, ProcessLookupError, PermissionError,
                    OSError):
                continue
            checked += 1
            if checked > 200000:
                raise Unsafe("visible process references exceed limit")
            for root in roots:
                if target_within(target, root):
                    raise Unsafe("candidate has a visible process reference: %s" %
                                 os.path.basename(root))
    return checked


def check_candidates(source, names):
    check_nested_mounts(source, names)
    check_visible_references(source, names)


def write_manifest(path, manifest):
    """Atomically publish a complete 0600 JSON manifest without overwriting."""
    parent = os.path.dirname(os.path.abspath(path)) or "."
    temp = os.path.join(parent, ".%s.tmp.%d" % (os.path.basename(path),
                                                os.getpid()))
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            fd = -1
            json.dump(manifest, handle, sort_keys=True, indent=1)
            handle.flush()
            os.fsync(handle.fileno())
        os.link(temp, path)
    finally:
        if fd >= 0:
            os.close(fd)
        try:
            os.unlink(temp)
        except FileNotFoundError:
            pass
    directory = os.open(parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def manifest_of(base_fd, names):
    records, roots = [], {}
    for name in names:
        walk_root(base_fd, name, records, roots)
    records.sort(key=lambda rec: rec["path"])
    by_inode = {}
    for rec in records:
        if rec["type"] == "file":
            by_inode.setdefault((rec["_dev"], rec["_ino"]), []).append(rec)
    classes = []
    for group in by_inode.values():
        if len(group) > 1 or group[0]["nlink"] > 1:
            paths = sorted(rec["path"] for rec in group)
            if len(paths) != group[0]["nlink"]:
                raise Unsafe("hardlink group %r has %d/%d links inside the "
                             "candidate set" % (paths[0], len(paths),
                                                group[0]["nlink"]))
            classes.append(list(paths))
    classes.sort()
    for rec in records:
        rec.pop("_dev", None)
        rec.pop("_ino", None)
    return {"roots": roots, "entries": records, "hardlink_groups": classes}


def compare(expected, actual, where):
    if len(expected["entries"]) != len(actual["entries"]):
        raise Unsafe("%s: entry count %d != %d" %
                     (where, len(expected["entries"]),
                      len(actual["entries"])))
    remaining = {rec["path"]: rec for rec in actual["entries"]}
    for rec in expected["entries"]:
        other = remaining.pop(rec["path"], None)
        if other is None:
            raise Unsafe("%s: missing %s" % (where, rec["path"]))
        fields = ["type", "mode", "uid", "gid", "mtime_ns", "rdev", "xattrs"]
        if rec["type"] == "file":
            fields += ["size", "nlink", "sha256"]
        elif rec["type"] == "link":
            fields += ["size", "link"]
        for field in fields:
            if rec.get(field) != other.get(field):
                raise Unsafe("%s: %s differs on %s" %
                             (where, field, rec["path"]))
    if remaining:
        raise Unsafe("%s: extra %s" % (where, sorted(remaining)[0]))
    roots_a = {k: v[:2] for k, v in expected["roots"].items()}
    roots_b = {k: v[:2] for k, v in actual["roots"].items()}
    if sorted(roots_a) != sorted(roots_b):
        raise Unsafe("%s: root set differs" % where)
    if expected.get("hardlink_groups") != actual.get("hardlink_groups"):
        raise Unsafe("%s: hardlink groups differ" % where)


def apply_meta(src_dir_fd, name, dst_dir_fd, dst_name):
    st = os.stat(name, dir_fd=src_dir_fd, follow_symlinks=False)
    if stat.S_ISLNK(st.st_mode):
        os.chown(dst_name, st.st_uid, st.st_gid, dir_fd=dst_dir_fd,
                 follow_symlinks=False)
        os.utime(dst_name, ns=(st.st_atime_ns, st.st_mtime_ns),
                 dir_fd=dst_dir_fd, follow_symlinks=False)
    else:
        os.chmod(dst_name, stat.S_IMODE(st.st_mode), dir_fd=dst_dir_fd)
        os.chown(dst_name, st.st_uid, st.st_gid, dir_fd=dst_dir_fd)
        os.utime(dst_name, ns=(st.st_atime_ns, st.st_mtime_ns),
                 dir_fd=dst_dir_fd)
    source = "/proc/self/fd/%d/%s" % (src_dir_fd, name)
    dest = "/proc/self/fd/%d/%s" % (dst_dir_fd, dst_name)
    for key in os.listxattr(source, follow_symlinks=False):
        os.setxattr(dest, key, os.getxattr(source, key,
                                           follow_symlinks=False),
                    follow_symlinks=False)


def copy_exact(sfd, dfd, count):
    remaining = count
    while remaining:
        block = os.read(sfd, min(CHUNK, remaining))
        if not block:
            raise Unsafe("source file shrank during copy")
        remaining -= len(block)
        view = memoryview(block)
        while view:
            view = view[os.write(dfd, view):]


def copy_sparse(sfd, dfd, size):
    if not hasattr(os, "SEEK_DATA") or not hasattr(os, "SEEK_HOLE"):
        os.lseek(sfd, 0, os.SEEK_SET)
        os.lseek(dfd, 0, os.SEEK_SET)
        os.ftruncate(dfd, 0)
        copy_exact(sfd, dfd, size)
        return
    try:
        position = 0
        while position < size:
            try:
                start = os.lseek(sfd, position, os.SEEK_DATA)
            except OSError as exc:
                if exc.errno == errno.ENXIO:
                    break
                raise
            end = min(os.lseek(sfd, start, os.SEEK_HOLE), size)
            if end < start:
                raise Unsafe("source file extent changed during copy")
            os.lseek(sfd, start, os.SEEK_SET)
            os.lseek(dfd, start, os.SEEK_SET)
            copy_exact(sfd, dfd, end - start)
            position = end
        os.ftruncate(dfd, size)
    except OSError as exc:
        if exc.errno not in (errno.EINVAL, errno.ENOTSUP):
            raise
        # Some filesystems do not expose SEEK_DATA/SEEK_HOLE. Fall back to a
        # full copy, still bounded by the fstat size captured before reading.
        os.lseek(sfd, 0, os.SEEK_SET)
        os.lseek(dfd, 0, os.SEEK_SET)
        os.ftruncate(dfd, 0)
        copy_exact(sfd, dfd, size)
        os.ftruncate(dfd, size)


def copy_file(src_dir_fd, dst_dir_fd, name, expected):
    sfd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NOATIME,
                  dir_fd=src_dir_fd)
    try:
        st = os.fstat(sfd)
        if (not stat.S_ISREG(st.st_mode) or
                (st.st_dev, st.st_ino) != (expected.st_dev, expected.st_ino)):
            raise Unsafe("file changed before copy: %s" % name)
        dfd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                      0o600, dir_fd=dst_dir_fd)
        try:
            copy_sparse(sfd, dfd, st.st_size)
            os.fsync(dfd)
        finally:
            os.close(dfd)
        after = os.fstat(sfd)
        if (after.st_size != st.st_size or
                after.st_mtime_ns != st.st_mtime_ns or
                after.st_ctime_ns != st.st_ctime_ns):
            raise Unsafe("file changed during copy: %s" % name)
    finally:
        os.close(sfd)
    apply_meta(src_dir_fd, name, dst_dir_fd, name)


def apply_dir_meta(base_fd, dst_fd, parts):
    sfd = open_dir_chain(base_fd, parts)
    try:
        st = os.fstat(sfd)
        dfd = open_dir_chain(dst_fd, parts)
        try:
            for key in os.listxattr("/proc/self/fd/%d" % sfd):
                os.setxattr("/proc/self/fd/%d" % dfd, key,
                            os.getxattr("/proc/self/fd/%d" % sfd, key))
        finally:
            os.close(dfd)
    finally:
        os.close(sfd)
    parent = open_dir_chain(dst_fd, parts[:-1])
    try:
        os.chmod(parts[-1], stat.S_IMODE(st.st_mode), dir_fd=parent)
        os.chown(parts[-1], st.st_uid, st.st_gid, dir_fd=parent)
        os.utime(parts[-1], ns=(st.st_atime_ns, st.st_mtime_ns),
                 dir_fd=parent)
        os.fsync(parent)
    finally:
        os.close(parent)


def copy_tree(source, names, archive):
    payload = os.path.join(archive, "data")
    os.makedirs(payload, exist_ok=False)
    base_fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    dst_fd = os.open(payload, os.O_RDONLY | os.O_DIRECTORY)
    files, linked, seen = 0, 0, {}
    try:
        for name in names:
            top = os.stat(name, dir_fd=base_fd, follow_symlinks=False)
            if not stat.S_ISDIR(top.st_mode):
                raise Unsafe("root %r is not a directory" % name)
            os.mkdir(name, 0o700, dir_fd=dst_fd)
            stack = [[name]]
            while stack:
                parts = stack.pop()
                sfd = open_dir_chain_noatime(base_fd, parts)
                try:
                    dfd = open_dir_chain(dst_fd, parts)
                    try:
                        for child in sorted(os.listdir(sfd)):
                            cst = os.stat(child, dir_fd=sfd,
                                          follow_symlinks=False)
                            if stat.S_ISDIR(cst.st_mode):
                                os.mkdir(child, 0o700, dir_fd=dfd)
                                stack.append(parts + [child])
                            elif stat.S_ISREG(cst.st_mode):
                                key = (cst.st_dev, cst.st_ino)
                                previous = (seen.get(key)
                                            if cst.st_nlink > 1 else None)
                                if previous is None:
                                    copy_file(sfd, dfd, child, cst)
                                    files += 1
                                    if cst.st_nlink > 1:
                                        seen[key] = parts + [child]
                                else:
                                    prev_parent = open_dir_chain(
                                        dst_fd, previous[:-1])
                                    try:
                                        os.link(previous[-1], child,
                                                src_dir_fd=prev_parent,
                                                dst_dir_fd=dfd)
                                        linked += 1
                                    finally:
                                        os.close(prev_parent)
                            elif stat.S_ISLNK(cst.st_mode):
                                os.symlink(os.readlink(child, dir_fd=sfd),
                                           child, dir_fd=dfd)
                                apply_meta(sfd, child, dfd, child)
                            else:
                                raise Unsafe("special file refused: %s" %
                                             "/".join(parts + [child]))
                    finally:
                        os.close(dfd)
                finally:
                    os.close(sfd)
                apply_dir_meta(base_fd, dst_fd, parts)
    finally:
        os.close(dst_fd)
        os.close(base_fd)
    subprocess.run(["sync", "-f", payload], check=True)
    return files, linked


def remove_dir(base_fd, parts, depth=0):
    if depth > MAX_DEPTH:
        raise Unsafe("depth limit at removal: %s" % "/".join(parts))
    parent_fd = open_dir_chain(base_fd, parts[:-1])
    removed = 0
    try:
        fd = os.open(parts[-1],
                     os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                     dir_fd=parent_fd)
        try:
            for child in sorted(os.listdir(fd)):
                cst = os.stat(child, dir_fd=fd, follow_symlinks=False)
                if stat.S_ISDIR(cst.st_mode):
                    removed += remove_dir(base_fd, parts + [child],
                                          depth + 1)
                elif stat.S_ISREG(cst.st_mode) or stat.S_ISLNK(cst.st_mode):
                    os.unlink(child, dir_fd=fd)
                    removed += 1
                else:
                    raise Unsafe("special file refused during removal: %s" %
                                 "/".join(parts + [child]))
        finally:
            os.close(fd)
        os.rmdir(parts[-1], dir_fd=parent_fd)
        removed += 1
    finally:
        os.close(parent_fd)
    return removed


def load_manifest(path):
    return json.load(open(path, encoding="utf-8"))


def summarize(manifest):
    entries = manifest["entries"]
    return {
        "entries": len(entries),
        "roots": len(manifest["roots"]),
        "files": sum(1 for rec in entries if rec["type"] == "file"),
        "dirs": sum(1 for rec in entries if rec["type"] == "dir"),
        "links": sum(1 for rec in entries if rec["type"] == "link"),
        "hardlink_groups": len(manifest["hardlink_groups"]),
        "logical_bytes": sum(rec["size"] for rec in entries
                             if rec["type"] == "file"),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", default=DEFAULT_SOURCE,
                        help="source filesystem root (default /data1)")
    sub = parser.add_subparsers(dest="cmd", required=True)
    scan = sub.add_parser("scan", help="read-only no-atime manifest")
    scan.add_argument("--root-list", required=True)
    scan.add_argument("--out", required=True)
    cop = sub.add_parser("copy", help="copy roots into a new archive dir")
    cop.add_argument("--root-list", required=True)
    cop.add_argument("--archive", required=True)
    ver = sub.add_parser("verify", help="compare a tree against a manifest")
    ver.add_argument("--root-list", required=True)
    ver.add_argument("--manifest", required=True)
    ver.add_argument("--payload", required=True)
    rem = sub.add_parser("remove", help="verified removal of the source roots")
    rem.add_argument("--root-list", required=True)
    rem.add_argument("--manifest", required=True)
    rem.add_argument("--expect-roots-sha256", required=True,
                     help="sha256 of the root-list file that was archived")
    args = parser.parse_args(argv)

    names = roots_from(args.root_list)

    if args.cmd == "scan":
        started = time.time()
        check_candidates(args.source, names)
        base_fd = os.open(args.source, os.O_RDONLY | os.O_DIRECTORY)
        try:
            manifest = manifest_of(base_fd, names)
        finally:
            os.close(base_fd)
        manifest["generated_unix"] = int(started)
        write_manifest(args.out, manifest)
        summary = summarize(manifest)
        summary["seconds"] = round(time.time() - started, 3)
        print(json.dumps(summary, sort_keys=True))
        return 0

    if args.cmd == "copy":
        started = time.time()
        check_candidates(args.source, names)
        files, linked = copy_tree(args.source, names, args.archive)
        print(json.dumps({"copied_files": files,
                          "hardlinked_files": linked,
                          "seconds": round(time.time() - started, 3)}))
        return 0

    if args.cmd == "verify":
        check_nested_mounts(args.payload, names)
        expected = load_manifest(args.manifest)
        base_fd = os.open(args.payload, os.O_RDONLY | os.O_DIRECTORY)
        try:
            actual = manifest_of(base_fd, names)
        finally:
            os.close(base_fd)
        compare(expected, actual, args.payload)
        print(json.dumps({"ok": True,
                          "entries": len(actual["entries"])}))
        return 0

    if args.cmd == "remove":
        expected = load_manifest(args.manifest)
        digest = hashlib.sha256(
            open(args.root_list, "rb").read()).hexdigest()
        if digest != args.expect_roots_sha256.strip().lower():
            raise Unsafe("root list sha256 does not match --expect-roots-"
                         "sha256")
        check_candidates(args.source, names)
        base_fd = os.open(args.source, os.O_RDONLY | os.O_DIRECTORY)
        removed = 0
        try:
            actual = manifest_of(base_fd, names)
            compare(expected, actual, args.source)
            # The manifest scan can be long. Re-check immediately before the
            # first unlink so a process which entered the tree after the first
            # admission check is still refused.
            check_candidates(args.source, names)
            for name in names:
                identity = expected["roots"][name]
                st = os.stat(name, dir_fd=base_fd, follow_symlinks=False)
                if (st.st_dev, st.st_ino, st.st_mode) != (identity[0],
                                                          identity[1],
                                                          identity[2]):
                    raise Unsafe("root identity changed: %s" % name)
                removed += remove_dir(base_fd, [name])
        finally:
            os.close(base_fd)
        print(json.dumps({"removed_entries": removed,
                          "roots": len(names)}))
        return 0
    return 2


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Unsafe as exc:
        print("REFUSED: %s" % exc, file=sys.stderr)
        sys.exit(1)
