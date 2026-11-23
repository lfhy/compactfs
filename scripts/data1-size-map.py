#!/usr/bin/env python3
"""Build a read-only no-atime size map for /data1 top-level entries.

Directories are opened component-by-component with O_RDONLY|O_DIRECTORY|
O_NOFOLLOW and reopened through /proc/self/fd with O_NOATIME before listdir.
Regular files and symlinks are statted with follow_symlinks=False; file and
symlink contents are never read. Nested mount points are refused, symlinks are
not followed or read, and special files are recorded and skipped.
"""

import sys

sys.dont_write_bytecode = True

import heapq
import json
import os
import re
import stat
import time

SOURCE = os.environ.get("CPFS_SIZE_MAP_SOURCE", "/data1")
OUT = "/srv/compactfs-xfs/disk4/data1-size-map-20261124/size-map.jsonl"
MAX_DEPTH = 128


class Unsafe(Exception):
    pass


def reopen_dir_noatime(path_fd):
    return os.open("/proc/self/fd/%d" % path_fd, os.O_RDONLY | os.O_NOATIME)


def iso_time(ns):
    seconds, fraction = divmod(int(ns), 1_000_000_000)
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(seconds)) + ".%09dZ" % fraction


def candidate_kind(name):
    lowered = name.lower()
    tokens = set(filter(None, re.split(r"[^a-z0-9]+", lowered)))
    markers = {
        "compactfs", "cpfs", "test", "tests", "benchmark", "benchmarks",
        "evidence", "xfstests", "compare", "comparison", "scratch", "tmp", "temp",
    }
    return bool(tokens & markers) or re.search(r"(^|[-_.])(?:ab|a-b)([-_.]|$)", lowered) is not None


def load_mount_points():
    points = set()
    with open("/proc/self/mountinfo", "r", encoding="ascii", errors="replace") as f:
        for line in f:
            parts = line.rstrip("\n").split(" ")
            if len(parts) > 4:
                points.add(os.path.abspath(parts[4]))
    return points


def safe_child(name):
    return name not in ("", ".", "..") and "/" not in name and "\x00" not in name


def walk_one_root(source_fd, source_path, name, mount_points, out):
    summary = {
        "name": name,
        "type": None,
        "allocated_bytes": 0,
        "logical_bytes": 0,
        "file_count": 0,
        "dir_count": 0,
        "symlink_count": 0,
        "special_count": 0,
        "refusals": [],
        "newest_mtime_ns": None,
        "root_dev": None,
        "root_ino": None,
    }

    def refusal(kind, rel, detail):
        detail = str(detail)
        if len(summary["refusals"]) < 1024:
            summary["refusals"].append({"kind": kind, "path": rel, "detail": detail})

    def observe(st):
        summary["allocated_bytes"] += getattr(st, "st_blocks", 0) * 512
        summary["logical_bytes"] += st.st_size
        if summary["newest_mtime_ns"] is None or st.st_mtime_ns > summary["newest_mtime_ns"]:
            summary["newest_mtime_ns"] = st.st_mtime_ns

    try:
        top = os.stat(name, dir_fd=source_fd, follow_symlinks=False)
    except OSError as exc:
        summary["type"] = "missing"
        refusal("root-stat", name, exc)
        out(summary)
        return

    summary["root_dev"] = top.st_dev
    summary["root_ino"] = top.st_ino
    if stat.S_ISDIR(top.st_mode):
        summary["type"] = "dir"
        summary["dir_count"] = 1
        observe(top)
    elif stat.S_ISREG(top.st_mode):
        summary["type"] = "file"
        summary["file_count"] = 1
        observe(top)
        out(summary)
        return
    elif stat.S_ISLNK(top.st_mode):
        summary["type"] = "symlink"
        summary["symlink_count"] = 1
        observe(top)
        out(summary)
        return
    else:
        summary["type"] = "special"
        summary["special_count"] = 1
        observe(top)
        refusal("special-root", name, stat.S_IFMT(top.st_mode))
        out(summary)
        return

    stack = [(name,)]
    while stack:
        parts = stack.pop()
        rel = "/".join(parts)
        parent_fd = None
        dir_path = os.path.join(source_path, *parts)
        try:
            parent_fd = os.dup(source_fd)
            for part in parts[:-1]:
                nxt = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
                os.close(parent_fd)
                parent_fd = nxt
            fd = os.open(parts[-1], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
            os.close(parent_fd)
            parent_fd = None
        except OSError as exc:
            if parent_fd is not None:
                os.close(parent_fd)
            refusal("open-dir", rel, exc)
            continue
        try:
            try:
                check_fd = reopen_dir_noatime(fd)
            except OSError as exc:
                refusal("noatime-dir", rel, exc)
                continue
            try:
                st = os.fstat(check_fd)
                if not stat.S_ISDIR(st.st_mode):
                    refusal("dir-changed", rel, "entry changed type")
                    continue
                if os.path.abspath(dir_path) in mount_points:
                    refusal("mountpoint", rel, "nested mount point")
                    continue
                if st.st_dev != top.st_dev:
                    refusal("device-change", rel, "directory device changed")
                    continue
                observe(st)
                try:
                    with os.scandir(check_fd) as entries:
                        names = sorted(entry.name for entry in entries)
                except OSError as exc:
                    refusal("listdir", rel, exc)
                    continue
            finally:
                os.close(check_fd)
            for child in names:
                if not safe_child(child):
                    refusal("invalid-name", rel, repr(child))
                    continue
                crel = rel + "/" + child
                try:
                    cst = os.stat(child, dir_fd=fd, follow_symlinks=False)
                except OSError as exc:
                    refusal("child-stat", crel, exc)
                    continue
                if stat.S_ISDIR(cst.st_mode):
                    if len(parts) >= MAX_DEPTH:
                        refusal("depth", crel, "maximum depth")
                        continue
                    summary["dir_count"] += 1
                    stack.append(parts + (child,))
                elif stat.S_ISREG(cst.st_mode):
                    summary["file_count"] += 1
                    observe(cst)
                elif stat.S_ISLNK(cst.st_mode):
                    summary["symlink_count"] += 1
                    observe(cst)
                else:
                    summary["special_count"] += 1
                    observe(cst)
                    refusal("special-file", crel, stat.S_IFMT(cst.st_mode))
        finally:
            os.close(fd)
    out(summary)


def main():
    source_path = os.path.abspath(SOURCE)
    if source_path != "/data1":
        raise Unsafe("source must be /data1")
    out_path = os.path.abspath(OUT)
    out_dir = os.path.dirname(out_path)
    os.makedirs(out_dir, exist_ok=True)
    if os.listdir(out_dir):
        raise Unsafe("output directory is not empty")
    mount_points = load_mount_points()
    source_fd = os.open(source_path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    started_ns = time.time_ns()
    records = []
    try:
        base_fd = reopen_dir_noatime(source_fd)
        os.close(source_fd)
        source_fd = base_fd
        top_fd = os.dup(base_fd)
        try:
            top_stat = os.fstat(top_fd)
            with os.scandir(top_fd) as entries:
                names = sorted(entry.name for entry in entries)
        finally:
            os.close(top_fd)
        tmp = out_path + ".tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as out_file:
                def emit(summary):
                    summary["candidate_like"] = candidate_kind(summary["name"])
                    summary["newest_mtime"] = None
                    if summary["newest_mtime_ns"] is not None:
                        summary["newest_mtime"] = iso_time(summary["newest_mtime_ns"])
                    out_file.write(json.dumps(summary, sort_keys=True, separators=(",", ":")) + "\n")
                    records.append(summary)
                for name in names:
                    walk_one_root(source_fd, source_path, name, mount_points, emit)
                out_file.flush()
                os.fsync(out_file.fileno())
            os.rename(tmp, out_path)
        except BaseException:
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass
            raise
    finally:
        os.close(source_fd)
    finished_ns = time.time_ns()
    totals = {
        "walk_seconds": (finished_ns - started_ns) / 1e9,
        "source": source_path,
        "output": out_path,
        "top_entries": len(records),
        "allocated_bytes": sum(r["allocated_bytes"] for r in records),
        "logical_bytes": sum(r["logical_bytes"] for r in records),
        "file_count": sum(r["file_count"] for r in records),
        "dir_count": sum(r["dir_count"] for r in records),
        "symlink_count": sum(r["symlink_count"] for r in records),
        "special_count": sum(r["special_count"] for r in records),
        "refusal_count": sum(len(r["refusals"]) for r in records),
        "source_dev": top_stat.st_dev,
        "source_ino": top_stat.st_ino,
    }
    top25 = heapq.nlargest(25, records, key=lambda r: r["allocated_bytes"])
    candidates = [r for r in records if r["candidate_like"]]
    summary = {
        "totals": totals,
        "top25": top25,
        "candidate_like": candidates,
    }
    summary_path = os.path.join(os.path.dirname(out_path), "summary.json")
    fd = os.open(summary_path + ".tmp", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, sort_keys=True)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    os.rename(summary_path + ".tmp", summary_path)

    markdown_path = os.path.join(os.path.dirname(out_path), "summary.md")
    fd = os.open(markdown_path + ".tmp", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write("# /data1 top-level size map\n\n")
        f.write("Read-only no-atime walk; symlinks were not followed or read.\n\n")
        f.write("## Totals\n\n")
        f.write("- Top-level entries: %d\n" % totals["top_entries"])
        f.write("- Allocated: %d bytes\n" % totals["allocated_bytes"])
        f.write("- Logical: %d bytes\n" % totals["logical_bytes"])
        f.write("- Files/dirs/symlinks/special: %d/%d/%d/%d\n" % (
            totals["file_count"], totals["dir_count"], totals["symlink_count"], totals["special_count"]))
        f.write("- Refusals: %d\n" % totals["refusal_count"])
        f.write("- Walk seconds: %.3f\n\n" % totals["walk_seconds"])
        f.write("## Top 25 by allocated bytes\n\n")
        f.write("| Name | Allocated | Files | Newest mtime |\n|---|---:|---:|---|\n")
        for item in top25:
            f.write("| %s | %d | %d | %s |\n" % (
                item["name"], item["allocated_bytes"], item["file_count"], item["newest_mtime"] or ""))
        f.write("\n## Candidate-like names\n\n")
        if candidates:
            f.write("| Name | Allocated | Files | Newest mtime |\n|---|---:|---:|---|\n")
            for item in sorted(candidates, key=lambda r: r["allocated_bytes"], reverse=True):
                f.write("| %s | %d | %d | %s |\n" % (
                    item["name"], item["allocated_bytes"], item["file_count"], item["newest_mtime"] or ""))
        else:
            f.write("None.\n")
        f.flush()
        os.fsync(f.fileno())
    os.rename(markdown_path + ".tmp", markdown_path)
    print(json.dumps(totals, sort_keys=True))


if __name__ == "__main__":
    main()

