#!/usr/bin/env python3
"""Isolated, real-filesystem tests of the read-only relocation planner only."""

import contextlib
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import selectors
import stat
import subprocess
import tempfile
import types
import unittest
from unittest import mock

import sys

sys.dont_write_bytecode = True
SCRIPT = Path(__file__).with_name("relocate-data1-roots.py")
SPEC = importlib.util.spec_from_file_location("data1_relocate_planner", SCRIPT)
relocate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(relocate)
REAL_READ_WORKTREES = relocate.read_worktrees


class RelocationPlannerTests(unittest.TestCase):
    def setUp(self):
        if not os.path.isdir("/dev/shm") or not os.access("/dev/shm", os.W_OK):
            self.skipTest("a second temporary filesystem is unavailable")
        self.sources_temp = tempfile.TemporaryDirectory(prefix="cpfs-reloc-src-")
        self.addCleanup(self.sources_temp.cleanup)
        self.archives_temp = tempfile.TemporaryDirectory(prefix="cpfs-reloc-dst-", dir="/dev/shm")
        self.addCleanup(self.archives_temp.cleanup)
        self.base = Path(self.sources_temp.name)
        self.archive_base = Path(self.archives_temp.name)
        if os.stat(self.base).st_dev == os.stat(self.archive_base).st_dev:
            self.skipTest("source and archive tempfile directories share a filesystem")
        self.root = self.base / "source"
        self.root.mkdir()
        self.archive = self.archive_base / "proposed"
        # Other agents may concurrently change the live repository's worktree
        # administration.  Keep fixture tests deterministic; parsing/overlap
        # and a separate CLI smoke still exercise the real interfaces.
        worktrees = mock.patch.object(relocate, "read_worktrees", return_value=["/root/compactfs"])
        worktrees.start()
        self.addCleanup(worktrees.stop)

    def plan(self, *roots):
        return relocate.plan([str(p) for p in (roots or (self.root,))], str(self.archive))

    def test_normal_two_roots_and_noatime(self):
        first = self.root / "payload"
        first.write_bytes(b"one\n")
        other = self.base / "source-two"
        other.mkdir()
        second = other / "other"
        second.write_bytes(b"two\n")
        old = 1_600_000_000_123_456_789
        for p in (first, second, self.root, other):
            os.utime(p, ns=(old, os.lstat(p).st_mtime_ns), follow_symlinks=False)
        before = {str(p): os.lstat(p).st_atime_ns for p in (first, second, self.root, other)}
        result = self.plan(self.root, other)
        self.assertEqual("INCOMPLETE_READ_ONLY", result["status"])
        self.assertFalse(result["authorization"])
        self.assertFalse(result["execute_supported"])
        self.assertEqual(4, result["unique_inodes"])
        self.assertEqual(0, result["process_snapshot"]["matches"])
        self.assertEqual(2, len(result["inventories"]))
        self.assertFalse(self.archive.exists())
        self.assertEqual(before, {str(p): os.lstat(p).st_atime_ns
                                  for p in (first, second, self.root, other)})
        record = next(x for x in result["inventories"][str(self.root)] if x["type"] == "file")
        self.assertEqual(hashlib.sha256(b"one\n").hexdigest(), record["sha256"])

    def test_hardlinks_inside_root_record_one_inode_group(self):
        (self.root / "first").write_bytes(b"payload")
        os.link(self.root / "first", self.root / "second")
        result = self.plan()
        self.assertEqual(2, result["unique_inodes"])
        self.assertEqual(1, len(result["hardlink_groups"]))
        self.assertEqual({"first", "second"},
                         {m["relative_path"] for m in result["hardlink_groups"][0]["members"]})

    def test_hardlinks_across_selected_roots_are_one_group(self):
        (self.root / "first").write_bytes(b"payload")
        other = self.base / "source-two"
        other.mkdir()
        os.link(self.root / "first", other / "second")
        result = self.plan(self.root, other)
        self.assertEqual(3, result["unique_inodes"])
        self.assertEqual(1, len(result["hardlink_groups"]))
        self.assertEqual({str(self.root), str(other)},
                         {m["source"] for m in result["hardlink_groups"][0]["members"]})

    def test_external_hardlink_refused(self):
        outside = self.base / "outside"
        outside.write_bytes(b"payload")
        os.link(outside, self.root / "inside")
        with self.assertRaisesRegex(relocate.Unsafe, "hardlink group escapes"):
            self.plan()
        self.assertTrue(outside.exists())

    def test_cross_root_directory_inode_alias_refused(self):
        def directory(dev, ino):
            return {"type": "directory", "device": dev, "inode": ino}

        inventories = {"/one": [directory(4, 8), directory(4, 9)],
                       "/two": [directory(4, 10), directory(4, 9)]}
        with self.assertRaisesRegex(relocate.Unsafe, "directory alias"):
            relocate.check_directory_aliases(inventories)

    def test_xattr_values_never_appear_in_plan(self):
        path = self.root / "payload"
        path.write_bytes(b"data")
        value = b"sensitive-xattr-value-for-test"
        try:
            os.setxattr(path, "user.relocation_fixture", value)
        except OSError as exc:
            self.skipTest("xattrs unavailable: %s" % exc)
        result = self.plan()
        record = next(x for x in result["inventories"][str(self.root)] if x["type"] == "file")
        attrs = record["xattrs_digest_only"]
        self.assertEqual(1, len(attrs))
        self.assertEqual(hashlib.sha256(value).hexdigest(), attrs[0]["value_sha256"])
        rendered = json.dumps(result)
        self.assertNotIn(value.decode(), rendered)
        self.assertNotIn("user.relocation_fixture", rendered)

    def test_internal_symlink_refused_without_readlink_or_atime_change(self):
        link = self.root / "link"
        os.symlink("somewhere", link)
        old = 1_600_000_000_123_456_789
        os.utime(link, ns=(old, old), follow_symlinks=False)
        before = os.lstat(link)
        with mock.patch.object(relocate.os, "readlink", side_effect=AssertionError("readlink used")):
            with self.assertRaisesRegex(relocate.Unsafe, "symlink refused"):
                relocate.inventory_root(str(self.root), {"entries": 0, "bytes": 0})
        after = os.lstat(link)
        self.assertEqual(before.st_atime_ns, after.st_atime_ns)
        self.assertEqual(before.st_ctime_ns, after.st_ctime_ns)

    def test_source_root_symlink_refused_without_reading_target(self):
        link = self.base / "source-link"
        os.symlink(self.root, link)
        old = 1_600_000_000_123_456_789
        os.utime(link, ns=(old, old), follow_symlinks=False)
        before = os.lstat(link)
        with self.assertRaisesRegex(relocate.Unsafe, "not a real directory"):
            relocate.inventory_root(str(link), {"entries": 0, "bytes": 0})
        self.assertEqual(before.st_atime_ns, os.lstat(link).st_atime_ns)

    def test_parent_symlink_refused(self):
        alias = self.base / "parent-link"
        os.symlink(self.root, alias)
        (self.root / "child").mkdir()
        before = os.lstat(alias)
        with self.assertRaisesRegex(relocate.Unsafe, "not a real directory"):
            relocate.inventory_root(str(alias / "child"), {"entries": 0, "bytes": 0})
        self.assertEqual(before.st_atime_ns, os.lstat(alias).st_atime_ns)

    def test_special_file_refused_without_opening_fifo(self):
        os.mkfifo(self.root / "pipe")
        with self.assertRaisesRegex(relocate.Unsafe, "special file refused"):
            relocate.inventory_root(str(self.root), {"entries": 0, "bytes": 0})

    def test_existing_target_and_dangling_target_symlink_refused(self):
        self.archive.mkdir()
        with self.assertRaisesRegex(relocate.Unsafe, "target already exists"):
            self.plan()
        self.archive.rmdir()
        os.symlink("missing", self.archive)
        old = 1_600_000_000_123_456_789
        os.utime(self.archive, ns=(old, old), follow_symlinks=False)
        before = os.lstat(self.archive)
        with self.assertRaisesRegex(relocate.Unsafe, "target already exists"):
            self.plan()
        self.assertEqual(before.st_atime_ns, os.lstat(self.archive).st_atime_ns)

    def test_source_root_overlap_and_duplicate_refused(self):
        sub = self.root / "child"
        sub.mkdir()
        for roots in ((self.root, sub), (self.root, self.root)):
            with self.subTest(roots=roots), self.assertRaisesRegex(relocate.Unsafe, "overlap"):
                self.plan(*roots)

    def test_source_and_archive_overlap_refused(self):
        with self.assertRaisesRegex(relocate.Unsafe, "overlap"):
            relocate.validate_names([str(self.root)], str(self.root / "archive"))

    def test_archive_under_data1_refused_without_io(self):
        with self.assertRaisesRegex(relocate.Unsafe, "outside /data1"):
            relocate.validate_names([str(self.root)], "/data1/not-an-archive")

    def test_same_filesystem_archive_refused(self):
        target = self.base / "another-target"
        with self.assertRaisesRegex(relocate.Unsafe, "share a filesystem"):
            relocate.plan([str(self.root)], str(target))
        self.assertFalse(target.exists())

    def test_explicit_protected_names_refused(self):
        for name in ("jcache-a", "datanext2-s3", "tiered-vgpu", "models",
                     "ai-bench", "media-gateway", "fpga-test", "qz01",
                     "compactfs-xfstests-full", "data1-archive-test", "cpfsnative",
                     "cpfspebble", "cpfs002", "cpfs423", "cpfs-multiwriter-case",
                     "cpfs-mw-evidence", "cpfs-xfs"):
            with self.subTest(name=name), self.assertRaisesRegex(relocate.Unsafe, "protected"):
                relocate.validate_names([str(self.base / name)], str(self.archive))

    def test_root_parent_traversal_and_relative_refused(self):
        for name in ("/", "/data1", "source", str(self.root) + "/..", str(self.root) + "/"):
            with self.subTest(name=name), self.assertRaises(relocate.Unsafe):
                relocate.validate_names([name], str(self.archive))

    def test_git_marker_refused(self):
        (self.root / ".git").write_text("gitdir: unused\n")
        with self.assertRaisesRegex(relocate.Unsafe, "worktree marker"):
            relocate.inventory_root(str(self.root), {"entries": 0, "bytes": 0})

    def test_registered_worktree_overlap_refused(self):
        with self.assertRaisesRegex(relocate.Unsafe, "registered worktree"):
            relocate.check_worktrees([str(self.root)], [str(self.root / "tree")])
        with self.assertRaisesRegex(relocate.Unsafe, "registered worktree"):
            relocate.check_worktrees([str(self.root / "child")], [str(self.root)])

    def test_worktree_list_requires_complete_absolute_records(self):
        complete = subprocess.CompletedProcess([], 0, stdout=b"worktree /tmp/tree\0HEAD abc\0\0", stderr=b"")
        with mock.patch.object(relocate.subprocess, "run", return_value=complete):
            self.assertEqual(["/tmp/tree"], REAL_READ_WORKTREES())
        for raw in (b"worktree /tmp/tree\0", b"worktree relative\0\0", b"\0\0"):
            with self.subTest(raw=raw):
                result = subprocess.CompletedProcess([], 0, stdout=raw, stderr=b"")
                with mock.patch.object(relocate.subprocess, "run", return_value=result):
                    with self.assertRaises(relocate.Unsafe):
                        REAL_READ_WORKTREES()

    def test_nested_mount_and_unknown_filesystem_refused(self):
        with self.assertRaisesRegex(relocate.Unsafe, "contains a mount"):
            relocate.check_mounts([str(self.root)], [("/", "xfs"), (str(self.root / "sub"), "xfs")])
        with self.assertRaisesRegex(relocate.Unsafe, "unsupported"):
            relocate.check_mounts([str(self.root)], [("/", "nfs")])

    def test_credential_like_entry_never_read(self):
        (self.root / "credentials.json").write_text("never-read-this\n")
        with mock.patch.object(relocate, "open_pinned_regular", side_effect=AssertionError("content read")):
            with self.assertRaisesRegex(relocate.Unsafe, "credential-like"):
                relocate.inventory_root(str(self.root), {"entries": 0, "bytes": 0})

    def test_protected_child_never_read(self):
        (self.root / "fpga-worker").write_bytes(b"do-not-read")
        with mock.patch.object(relocate, "open_pinned_regular", side_effect=AssertionError("content read")):
            with self.assertRaisesRegex(relocate.Unsafe, "protected source entry"):
                relocate.inventory_root(str(self.root), {"entries": 0, "bytes": 0})

    def test_credential_like_xattr_value_never_read(self):
        path = self.root / "payload"
        path.write_bytes(b"data")
        try:
            os.setxattr(path, "user.password", b"never-read-this")
        except OSError as exc:
            self.skipTest("xattrs unavailable: %s" % exc)
        with mock.patch.object(relocate.os, "getxattr", side_effect=AssertionError("xattr read")):
            with self.assertRaisesRegex(relocate.Unsafe, "credential-like extended attribute"):
                relocate.inventory_root(str(self.root), {"entries": 0, "bytes": 0})

    def test_noatime_denial_has_no_fallback(self):
        original = os.open
        attempts = []

        def deny(name, flags, *args, **kwargs):
            if name == self.root.name:
                attempts.append(flags)
                if flags & os.O_NOATIME:
                    raise PermissionError("injected O_NOATIME denial")
            return original(name, flags, *args, **kwargs)

        with mock.patch.object(relocate.os, "open", side_effect=deny):
            with self.assertRaises(PermissionError):
                relocate.inventory_root(str(self.root), {"entries": 0, "bytes": 0})
        self.assertEqual(1, len(attempts))
        self.assertTrue(attempts[0] & os.O_NOFOLLOW)
        self.assertTrue(attempts[0] & os.O_NOATIME)

    def test_noatime_absent_fails_closed(self):
        old = os.O_NOATIME
        del os.O_NOATIME
        try:
            with self.assertRaisesRegex(relocate.Unsafe, "O_NOATIME"):
                relocate.inventory_root(str(self.root), {"entries": 0, "bytes": 0})
        finally:
            os.O_NOATIME = old

    def test_entry_bound_applies_before_unbounded_enumeration(self):
        (self.root / "one").write_bytes(b"1")
        (self.root / "two").write_bytes(b"2")
        with mock.patch.object(relocate, "MAX_ENTRIES", 2):
            with mock.patch.object(relocate, "hash_file", side_effect=AssertionError("hash called")):
                with self.assertRaisesRegex(relocate.Unsafe, "entry count exceeds bound"):
                    relocate.inventory_root(str(self.root), {"entries": 0, "bytes": 0})

    def test_process_count_bound_fails_closed(self):
        with mock.patch.object(relocate, "MAX_PROCESSES", 0):
            with self.assertRaisesRegex(relocate.Unsafe, "process count exceeds bound"):
                relocate.check_processes([], {})

    def test_invisible_live_process_cwd_fails_closed(self):
        current = str(os.getpid())

        class OneProcess:
            def __enter__(self):
                return iter([types.SimpleNamespace(name=current)])

            def __exit__(self, *_):
                return False

        real_scandir = os.scandir
        real_readlink = os.readlink

        def scanned(path):
            return OneProcess() if path == "/proc" else real_scandir(path)

        def unreadable(path, *args, **kwargs):
            if path == "/proc/%s/cwd" % current:
                raise FileNotFoundError("injected missing live cwd")
            return real_readlink(path, *args, **kwargs)

        with mock.patch.object(relocate.os, "scandir", side_effect=scanned):
            with mock.patch.object(relocate.os, "readlink", side_effect=unreadable):
                with self.assertRaisesRegex(relocate.Unsafe, "live process path is not visible"):
                    relocate.check_processes([], {})

    def test_replaced_file_is_pinned_as_path_not_opened_as_fifo(self):
        path = self.root / "payload"
        path.write_bytes(b"ordinary")
        original = os.open
        attempts = []
        swapped = False

        def swap(name, flags, *args, **kwargs):
            nonlocal swapped
            if name == "payload":
                attempts.append(flags)
                if not swapped and flags & os.O_PATH:
                    swapped = True
                    os.unlink(path)
                    os.mkfifo(path)
            return original(name, flags, *args, **kwargs)

        with mock.patch.object(relocate.os, "open", side_effect=swap):
            with self.assertRaisesRegex(relocate.Unsafe, "changed before pin"):
                relocate.inventory_root(str(self.root), {"entries": 0, "bytes": 0})
        self.assertTrue(swapped)
        self.assertTrue(all(flags & os.O_PATH for flags in attempts))
        self.assertTrue(stat.S_ISFIFO(os.lstat(path).st_mode))

    def test_file_changed_during_hash_is_refused(self):
        path = self.root / "payload"
        path.write_bytes(b"original")
        original = relocate.hash_file

        def change(fd, expected):
            path.write_bytes(b"different bytes")
            return original(fd, expected)

        with mock.patch.object(relocate, "hash_file", side_effect=change):
            with self.assertRaisesRegex(relocate.Unsafe, "changed during read"):
                relocate.inventory_root(str(self.root), {"entries": 0, "bytes": 0})

    def test_parent_renamed_during_traversal_is_refused(self):
        parent = self.root / "container"
        parent.mkdir()
        child = parent / "child"
        child.mkdir()
        (child / "payload").write_bytes(b"data")
        renamed = self.root / "old-container"
        original = relocate.xattr_digests
        swapped = False

        def swap(fd):
            nonlocal swapped
            if not swapped:
                swapped = True
                os.rename(parent, renamed)
                parent.mkdir()
            return original(fd)

        with mock.patch.object(relocate, "xattr_digests", side_effect=swap):
            with self.assertRaisesRegex(relocate.Unsafe, "parent changed|path changed"):
                relocate.inventory_root(str(child), {"entries": 0, "bytes": 0})
        self.assertTrue(swapped)

    def test_oversized_sparse_file_rejected_before_hash(self):
        path = self.root / "large"
        with path.open("wb") as stream:
            stream.truncate(relocate.MAX_FILE_BYTES + 1)
        with mock.patch.object(relocate, "hash_file", side_effect=AssertionError("hash called")):
            with self.assertRaisesRegex(relocate.Unsafe, "file size exceeds bound"):
                relocate.inventory_root(str(self.root), {"entries": 0, "bytes": 0})

    def test_active_main_thread_fd_refused(self):
        path = self.root / "payload"
        path.write_bytes(b"active")
        fd = os.open(path, os.O_RDONLY | os.O_NOATIME)
        self.addCleanup(os.close, fd)
        with self.assertRaisesRegex(relocate.Unsafe, "active process reference"):
            self.plan()

    def test_other_process_main_thread_fd_refused(self):
        path = self.root / "payload"
        path.write_bytes(b"active")
        code = ("import os,sys; "
                "fd=os.open(sys.argv[1], os.O_RDONLY|os.O_NOATIME); "
                "print('ready',flush=True); sys.stdin.buffer.read(1); os.close(fd)")
        child = subprocess.Popen([sys.executable, "-B", "-c", code, str(path)],
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                 stderr=subprocess.PIPE)
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(child.stdout, selectors.EVENT_READ)
                self.assertTrue(selector.select(timeout=3), "fixture did not become ready")
            self.assertEqual(b"ready\n", child.stdout.readline())
            with self.assertRaisesRegex(relocate.Unsafe, "active process reference: pid %s" % child.pid):
                self.plan()
        finally:
            try:
                child.communicate(input=b"x", timeout=3)
            except subprocess.TimeoutExpired:
                child.kill()
                child.communicate(timeout=3)

    def test_target_created_during_planning_is_refused(self):
        (self.root / "payload").write_bytes(b"data")

        def create_target(*_):
            self.archive.mkdir()
            return {"processes_seen": 0, "main_thread_fds_seen": 0,
                    "matches": 0, "is_fence": False}

        with mock.patch.object(relocate, "check_processes", side_effect=create_target):
            with self.assertRaisesRegex(relocate.Unsafe, "target already exists"):
                self.plan()

    def test_default_cli_is_a_read_only_plan(self):
        (self.root / "payload").write_bytes(b"data")
        result = subprocess.run([sys.executable, "-B", str(SCRIPT),
                                 "--source", str(self.root), "--archive", str(self.archive)],
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                timeout=10, check=False)
        body = json.loads(result.stdout)
        if result.returncode == 0:
            self.assertEqual("INCOMPLETE_READ_ONLY", body["status"])
        else:
            # A live, concurrent Git/worktree or procfs race must refuse.
            self.assertEqual(1, result.returncode)
            self.assertEqual("INCOMPLETE_REFUSED", body["status"])
        self.assertFalse(self.archive.exists())

    def test_error_output_hides_exception_path(self):
        stream = io.StringIO()
        secret = "/private/credential-value-that-must-not-appear"
        with mock.patch.object(relocate, "plan", side_effect=PermissionError(13, "denied", secret)):
            with contextlib.redirect_stdout(stream):
                code = relocate.main(["--source", str(self.root), "--archive", str(self.archive)])
        self.assertEqual(1, code)
        self.assertNotIn(secret, stream.getvalue())
        self.assertEqual("INCOMPLETE_REFUSED", json.loads(stream.getvalue())["status"])

    def test_execute_refuses_before_opening_or_planning_any_path(self):
        stream = io.StringIO()
        with mock.patch.object(relocate, "plan", side_effect=AssertionError("plan called")):
            with mock.patch.object(relocate.os, "open", side_effect=AssertionError("source opened")):
                with contextlib.redirect_stdout(stream):
                    code = relocate.main(["--execute", "--source", "/data1/example",
                                          "--archive", str(self.archive)])
        self.assertEqual(2, code)
        self.assertEqual("EXECUTION_DISABLED", json.loads(stream.getvalue())["status"])
        self.assertFalse(self.archive.exists())
        self.assertTrue(self.root.is_dir())


if __name__ == "__main__":
    unittest.main()
