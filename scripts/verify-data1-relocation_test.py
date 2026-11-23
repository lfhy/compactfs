#!/usr/bin/env python3
"""Small, isolated tests: no real candidate, mount, or migration is touched."""

import base64
import contextlib
import errno
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
import types
import unittest
from unittest import mock

sys.dont_write_bytecode = True
SCRIPT = Path(__file__).with_name("verify-data1-relocation.py")
spec = importlib.util.spec_from_file_location("data1_relocation_verify", SCRIPT)
verify = importlib.util.module_from_spec(spec)
spec.loader.exec_module(verify)


class RelocationVerifierTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Test doubles keep all fixture I/O in tempfile; production imports the
        # SHA-pinned prior helpers, not these small substitutes.
        def entry_type(st):
            if stat.S_ISREG(st.st_mode):
                return "regular"
            if stat.S_ISDIR(st.st_mode):
                return "directory"
            if stat.S_ISLNK(st.st_mode):
                return "symlink"
            return "special"

        def read_xattrs(path):
            return {name: base64.b64encode(os.getxattr(path, name, follow_symlinks=False)).decode()
                    for name in sorted(os.listxattr(path, follow_symlinks=False))}

        def hardlink_membership(items):
            groups = {}
            for item in items.values():
                if item["type"] != "directory" and item["nlink"] > 1:
                    groups.setdefault((item["dev"], item["ino"]), []).append(item["path"])
            return {path: tuple(sorted(group)) for group in groups.values() if len(group) > 1
                    for path in group}

        def matches(value, roots):
            for root in roots:
                if value == root or value.startswith(root + "/") or value == root + " (deleted)":
                    return root
            return None

        cls.prior = types.SimpleNamespace(entry_type=entry_type, read_xattrs=read_xattrs,
                                          hardlink_membership=hardlink_membership)
        cls.prior_proc = types.SimpleNamespace(matches=matches)

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="cpfs-relocation-test-")
        self.addCleanup(self.temporary.cleanup)
        self.base = Path(self.temporary.name)
        self.root = self.base / "source"
        self.root.mkdir()

    def scan(self, root=None, full=True, mounts=()):
        return verify.scan_tree(str(root or self.root), self.prior, list(mounts), with_hash=full)

    def write_manifest(self, doc):
        path = self.base / "manifest.json"
        path.write_text(json.dumps(doc), encoding="utf-8")
        return path

    def test_manifest_is_explicit_unique_and_allowlisted(self):
        candidate = sorted(verify.ALLOWED_ROOTS)[0]
        path = self.write_manifest({"version": 1, "roots": [candidate]})
        self.assertEqual([candidate], verify.load_roots(path))
        for bad in (["/data1"], ["/data1/jcache"], [candidate, candidate],
                    [candidate + "/.."], [], [123]):
            with self.subTest(bad=bad):
                self.write_manifest({"version": 1, "roots": bad})
                with self.assertRaises(verify.Unsafe):
                    verify.load_roots(path)
        self.write_manifest({"version": True, "roots": [candidate]})
        with self.assertRaises(verify.Unsafe):
            verify.load_roots(path)

    def test_manifest_symlink_is_refused(self):
        target = self.write_manifest({"version": 1, "roots": [sorted(verify.ALLOWED_ROOTS)[0]]})
        link = self.base / "manifest-link"
        link.symlink_to(target)
        with self.assertRaises(verify.Unsafe):
            verify.load_roots(link)

    def test_manifest_fifo_is_rejected_without_blocking(self):
        path = self.base / "manifest.fifo"
        os.mkfifo(path)
        with self.assertRaisesRegex(verify.Unsafe, "bounded regular"):
            verify.load_roots(path)

    def test_manifest_read_preserves_atime_when_supported(self):
        candidate = sorted(verify.ALLOWED_ROOTS)[0]
        path = self.write_manifest({"version": 1, "roots": [candidate]})
        old_atime = 1_600_000_000_123_456_789
        st = path.stat()
        try:
            os.utime(path, ns=(old_atime, st.st_mtime_ns))
            verify.load_roots(path)
        except OSError as exc:
            self.skipTest("O_NOATIME unavailable or not permitted: " + str(exc))
        self.assertEqual(old_atime, path.stat().st_atime_ns)

    def test_manifest_noatime_denial_never_falls_back(self):
        path = self.root / "manifest.json"
        path.write_text(json.dumps({"version": 1, "roots": [sorted(verify.ALLOWED_ROOTS)[0]]}))
        old_atime = 1_600_000_000_123_456_789
        os.utime(path, ns=(old_atime, path.stat().st_mtime_ns))
        original = os.open
        attempts = []

        def deny_noatime(name, flags, *args, **kwargs):
            attempts.append((os.fspath(name), flags))
            if os.fspath(name).startswith("/proc/self/fd/"):
                raise PermissionError("injected noatime denial")
            return original(name, flags, *args, **kwargs)

        with mock.patch.object(verify.os, "open", side_effect=deny_noatime):
            with self.assertRaises(PermissionError):
                verify.load_roots(path)
        self.assertEqual(old_atime, path.stat().st_atime_ns)
        self.assertEqual(1, sum(name.startswith("/proc/self/fd/") for name, _ in attempts))
        self.assertTrue(attempts[-1][1] & os.O_NOATIME)

    def test_manifest_and_helper_fifos_timeout_safely(self):
        path = self.base / "unsafe.fifo"
        os.mkfifo(path)
        code = ("import importlib.util,sys; "
                "s=importlib.util.spec_from_file_location('v',sys.argv[1]); "
                "v=importlib.util.module_from_spec(s); s.loader.exec_module(v); "
                "\ntry:\n"
                " (v.load_roots(sys.argv[2]) if sys.argv[3]=='manifest' else "
                "v.load_prior_tool('evidence_archive.py',sys.argv[2]))\n"
                "except v.Unsafe:\n sys.exit(23)\n"
                "sys.exit(1)\n")
        for kind in ("manifest", "helper"):
            with self.subTest(kind=kind):
                result = subprocess.run([sys.executable, "-B", "-c", code, str(SCRIPT.resolve()),
                                         str(path), kind], cwd=self.base, capture_output=True,
                                        timeout=3, check=False)
                self.assertEqual(23, result.returncode, result.stderr.decode(errors="replace"))

    def test_replacement_with_fifo_never_opens_replacement_for_data(self):
        path = self.base / "manifest.json"
        path.write_text(json.dumps({"version": 1, "roots": [sorted(verify.ALLOWED_ROOTS)[0]]}))
        original = os.open
        path_opens = []

        def swap_after_pin(name, flags, *args, **kwargs):
            fd = original(name, flags, *args, **kwargs)
            if os.fspath(name) == path.name:
                path_opens.append(flags)
                if len(path_opens) == 1:
                    path.unlink()
                    os.mkfifo(path)
            return fd

        with mock.patch.object(verify.os, "open", side_effect=swap_after_pin):
            with self.assertRaises(verify.Unsafe):
                verify.load_roots(str(path))
        self.assertTrue(path_opens)
        self.assertTrue(all(flags & os.O_PATH for flags in path_opens))
        self.assertTrue(stat.S_ISFIFO(path.lstat().st_mode))

    def test_manifest_parent_symlink_is_rejected_without_reading_it(self):
        path = self.root / "manifest.json"
        path.write_text(json.dumps({"version": 1, "roots": [sorted(verify.ALLOWED_ROOTS)[0]]}))
        link = self.base / "link-to-source"
        link.symlink_to(self.root)
        before = 1_600_000_000_123_456_789
        os.utime(link, ns=(before, link.lstat().st_mtime_ns), follow_symlinks=False)
        with self.assertRaises(OSError):
            verify.load_roots(link / "manifest.json")
        self.assertEqual(before, link.lstat().st_atime_ns)

    def test_manifest_duplicate_json_keys_are_refused(self):
        path = self.base / "manifest.json"
        path.write_text('{"version":1,"roots":["/data1/jcache"],'
                        '"roots":["/data1/cpfspebble"]}', encoding="utf-8")
        with self.assertRaisesRegex(verify.Unsafe, "duplicate key"):
            verify.load_roots(path)

    def test_archive_scope_no_replace_and_dangling_symlink(self):
        target = self.base / "data1-relocate-fixture.123"
        verify.validate_archive_target(str(target), parent=str(self.base))
        for bad in (self.base / "other", self.base / ".." / "data1-relocate-escape",
                    self.base / "data1-relocate-one" / "nested"):
            with self.subTest(bad=bad), self.assertRaises(verify.Unsafe):
                verify.validate_archive_target(str(bad), parent=str(self.base))
        target.symlink_to(self.base / "absent")
        with self.assertRaises(verify.Unsafe):
            verify.validate_archive_target(str(target), parent=str(self.base))

    def test_archive_must_not_share_source_device(self):
        target = self.base / "data1-relocate-fixture"
        with self.assertRaises(verify.Unsafe):
            verify.validate_archive_target(str(target), parent=str(self.base),
                                           source_device=os.stat(self.base).st_dev)

    def test_directory_parent_symlinks_are_refused_without_reading_targets(self):
        (self.root / "nested").mkdir()
        link = self.base / "parent-link"
        link.symlink_to(self.root, target_is_directory=True)
        old_atime = 1_600_000_000_123_456_789
        os.utime(link, ns=(old_atime, os.lstat(link).st_mtime_ns), follow_symlinks=False)
        checks = (
            lambda: verify.open_pinned_directory(str(link)),
            lambda: verify.open_pinned_directory(str(link / "nested")),
            lambda: self.scan(link / "nested"),
            lambda: verify.validate_archive_target(str(link / "data1-relocate-test"),
                                                   parent=str(link)),
        )
        for check in checks:
            with self.subTest(check=check), self.assertRaises((verify.Unsafe, OSError)):
                check()
            self.assertEqual(old_atime, os.lstat(link).st_atime_ns)

    def test_directory_replaced_after_pin_is_refused_without_reading_symlink(self):
        parent = self.base / "parent"
        parent.mkdir()
        relocated = self.base / "old-parent"
        old_atime = 1_600_000_000_123_456_789
        original = os.open
        swapped = False

        def swap_after_pin(name, flags, *args, **kwargs):
            nonlocal swapped
            fd = original(name, flags, *args, **kwargs)
            if os.fspath(name) == parent.name and flags & os.O_PATH and not swapped:
                swapped = True
                os.rename(parent, relocated)
                os.symlink(relocated, parent)
                os.utime(parent, ns=(old_atime, os.lstat(parent).st_mtime_ns),
                         follow_symlinks=False)
            return fd

        with mock.patch.object(verify.os, "open", side_effect=swap_after_pin):
            with self.assertRaisesRegex(verify.Unsafe, "directory identity changed"):
                verify.open_pinned_directory(str(parent))
        self.assertTrue(swapped)
        self.assertEqual(old_atime, os.lstat(parent).st_atime_ns)

    def test_source_parent_replaced_during_inventory_is_refused_without_readlink(self):
        parent = self.base / "container"
        root = parent / "source"
        root.mkdir(parents=True)
        relocated = self.base / "old-container"
        old_atime = 1_600_000_000_123_456_789
        original = self.prior.read_xattrs
        swapped = False

        def swap_during_inventory(path):
            nonlocal swapped
            if not swapped:
                swapped = True
                os.rename(parent, relocated)
                os.symlink(relocated, parent)
                os.utime(parent, ns=(old_atime, os.lstat(parent).st_mtime_ns),
                         follow_symlinks=False)
            return original(path)

        with mock.patch.object(self.prior, "read_xattrs", side_effect=swap_during_inventory):
            with self.assertRaisesRegex(verify.Unsafe, "parent changed"):
                self.scan(root)
        self.assertTrue(swapped)
        self.assertEqual(old_atime, os.lstat(parent).st_atime_ns)

    def test_archive_parent_replaced_during_validation_is_refused_without_readlink(self):
        parent = self.base / "archive-parent"
        parent.mkdir()
        relocated = self.base / "old-archive-parent"
        target = parent / "data1-relocate-test"
        old_atime = 1_600_000_000_123_456_789
        original = os.stat
        swapped = False

        def swap_after_target_check(name, *args, **kwargs):
            nonlocal swapped
            try:
                return original(name, *args, **kwargs)
            except FileNotFoundError:
                if name == target.name and kwargs.get("dir_fd") is not None:
                    swapped = True
                    os.rename(parent, relocated)
                    os.symlink(relocated, parent)
                    os.utime(parent, ns=(old_atime, old_atime), follow_symlinks=False)
                raise

        with mock.patch.object(verify.os, "stat", side_effect=swap_after_target_check):
            with self.assertRaisesRegex(verify.Unsafe, "archive parent changed"):
                verify.validate_archive_target(str(target), parent=str(parent))
        self.assertTrue(swapped)
        self.assertEqual(old_atime, os.lstat(parent).st_atime_ns)

    def test_nested_mount_detects_same_device_bind_by_mountpoint(self):
        raw = "20 1 8:1 / / rw - xfs /dev/a rw\n21 20 8:1 / %s/sub\\040dir rw - xfs /dev/a rw\n" % self.root
        mounts = verify.parse_mountinfo(raw)
        self.assertIn(str(self.root / "sub dir"), mounts)
        with self.assertRaises(verify.Unsafe):
            verify.check_mounts([str(self.root)], mounts)
        with self.assertRaises(verify.Unsafe):
            verify.parse_mountinfo("broken\n")

    def test_worktree_registration_checks_both_overlap_directions(self):
        raw = b"worktree /one\0HEAD abc\0detached\0\0worktree /two/sub\0HEAD def\0\0"
        paths = verify.parse_worktrees(raw)
        verify.check_worktrees(["/one-suffix"], paths)
        for root in ("/one", "/one/child", "/two"):
            with self.subTest(root=root), self.assertRaises(verify.Unsafe):
                verify.check_worktrees([root], paths)
        with self.assertRaises(verify.Unsafe):
            verify.check_worktrees(["/any/child"], ["/"])
        with self.assertRaises(verify.Unsafe):
            verify.parse_worktrees(raw[:-1])

    def test_absolute_relative_and_root_symlinks_are_refused(self):
        (self.root / "entry").write_bytes(b"payload")
        for target in ("/not/present/reference", "entry"):
            link = self.root / "link"
            link.symlink_to(target)
            with self.subTest(target=target), self.assertRaisesRegex(verify.Unsafe, "symlink target"):
                self.scan()
            link.unlink()
        link = self.base / "root-link"
        link.symlink_to(self.root)
        with self.assertRaises(verify.Unsafe):
            self.scan(link)

    def test_hardlinks_inside_root_are_tracked_and_external_are_refused(self):
        (self.root / "a").write_bytes(b"same")
        os.link(self.root / "a", self.root / "b")
        records = self.scan()
        self.assertEqual(("a", "b"), self.prior.hardlink_membership(records)["a"])
        os.link(self.root / "a", self.base / "external")
        with self.assertRaisesRegex(verify.Unsafe, "hardlink escapes"):
            self.scan()

    def test_special_and_git_repositories_are_rejected(self):
        os.mkfifo(self.root / "pipe")
        with self.assertRaisesRegex(verify.Unsafe, "special"):
            self.scan()
        (self.root / "pipe").unlink()
        (self.root / ".git").write_text("gitdir: /elsewhere\n", encoding="utf-8")
        with self.assertRaisesRegex(verify.Unsafe, "Git"):
            self.scan()

    def test_bare_git_marker_is_rejected(self):
        (self.root / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
        (self.root / "objects").mkdir()
        (self.root / "refs").mkdir()
        with self.assertRaisesRegex(verify.Unsafe, "Git"):
            self.scan()

    def test_xattr_bytes_are_compared(self):
        payload = self.root / "file"
        payload.write_bytes(b"test")
        try:
            os.setxattr(payload, "user.cpfs-test", b"\x00test\xff")
        except OSError as exc:
            self.skipTest("test filesystem does not support user xattr: " + str(exc))
        records = self.scan()
        self.assertEqual(base64.b64encode(b"\x00test\xff").decode(),
                         records["file"]["xattrs"]["user.cpfs-test"])
        changed = {name: dict(item) for name, item in records.items()}
        changed["file"]["xattrs"] = {"user.cpfs-test": "different"}
        self.assertIn("file: xattrs", verify.compare_views(records, changed, self.prior))

    def test_trusted_overlay_xattr_is_not_filtered(self):
        (self.root / "upper").mkdir()
        original = self.prior.read_xattrs
        def xattrs(path):
            attrs = original(path)
            if path.endswith("/upper"):
                attrs["trusted.overlay.uuid"] = base64.b64encode(bytes.fromhex("00112233")).decode()
            return attrs
        with mock.patch.object(self.prior, "read_xattrs", side_effect=xattrs):
            records = self.scan()
        self.assertEqual("ABEiMw==", records["upper"]["xattrs"]["trusted.overlay.uuid"])

    def test_sparse_file_hash_and_allocation_is_not_a_compare_field(self):
        path = self.root / "sparse"
        with path.open("wb") as stream:
            stream.seek(65536)
            stream.write(b"z")
        records = self.scan()
        self.assertEqual(hashlib.sha256(b"\0" * 65536 + b"z").hexdigest(), records["sparse"]["sha256"])
        changed = {name: dict(item, blocks=999999) for name, item in records.items()}
        self.assertEqual([], verify.compare_views(records, changed, self.prior))

    def test_regular_and_directory_reads_preserve_atime(self):
        path = self.root / "file"
        path.write_bytes(b"test")
        old_atime = 1_600_000_000_123_456_789
        for entry in (path, self.root, self.base):
            st = os.stat(entry)
            os.utime(entry, ns=(old_atime, st.st_mtime_ns))
        self.scan()
        self.assertEqual(old_atime, os.stat(path).st_atime_ns)
        self.assertEqual(old_atime, os.stat(self.root).st_atime_ns)
        self.assertEqual(old_atime, os.stat(self.base).st_atime_ns)

    def test_inspecting_absolute_symlink_preserves_atime_in_fixture(self):
        link = self.root / "link"
        link.symlink_to("/outside")
        old_atime = 1_600_000_000_123_456_789
        st = os.lstat(link)
        os.utime(link, ns=(old_atime, st.st_mtime_ns), follow_symlinks=False)
        with self.assertRaisesRegex(verify.Unsafe, "symlink target"):
            self.scan()
        self.assertEqual(old_atime, os.lstat(link).st_atime_ns)

    def test_xattrs_do_not_follow_entry_replaced_with_symlink(self):
        old_atime = 1_600_000_000_123_456_789
        control = self.base / "readlink-control"
        control.symlink_to("target")
        os.utime(control, ns=(old_atime, old_atime), follow_symlinks=False)
        os.readlink(control)
        if os.lstat(control).st_atime_ns == old_atime:
            self.skipTest("test filesystem does not update symlink atime on readlink")
        original = self.prior.read_xattrs
        for kind in ("regular", "directory"):
            with self.subTest(kind=kind):
                root = self.base / ("source-" + kind)
                root.mkdir()
                victim = root / "victim"
                target = self.base / ("target-" + kind)
                if kind == "regular":
                    victim.write_bytes(b"original")
                    target.write_bytes(b"target")
                else:
                    victim.mkdir()
                    target.mkdir()
                try:
                    os.setxattr(target, "user.cpfs-symlink-target", b"must-not-read")
                except OSError as exc:
                    self.skipTest("test filesystem does not support user xattr: " + str(exc))
                os.utime(target, ns=(old_atime, os.stat(target).st_mtime_ns))
                parked = self.base / ("parked-" + kind)
                observed = []

                def replace_before_xattrs(path):
                    if path.endswith("/victim"):
                        os.rename(victim, parked)
                        os.symlink(target, victim)
                        os.utime(victim, ns=(old_atime, old_atime), follow_symlinks=False)
                        attrs = original(path)
                        observed.append(attrs)
                        return attrs
                    return original(path)

                with mock.patch.object(self.prior, "read_xattrs", side_effect=replace_before_xattrs):
                    expected_error = verify.Unsafe if kind == "regular" else NotADirectoryError
                    with self.assertRaises(expected_error):
                        self.scan(root)
                self.assertEqual(1, len(observed))
                self.assertNotIn("user.cpfs-symlink-target", observed[0])
                self.assertEqual(old_atime, os.lstat(victim).st_atime_ns)
                self.assertEqual(old_atime, os.lstat(target).st_atime_ns)

    def test_xattr_value_lookup_does_not_follow_replaced_symlink(self):
        victim = self.root / "victim"
        victim.write_bytes(b"original")
        target = self.base / "target"
        target.write_bytes(b"target")
        attribute = "user.cpfs-symlink-target"
        try:
            os.setxattr(target, attribute, b"must-not-read")
        except OSError as exc:
            self.skipTest("test filesystem does not support user xattr: " + str(exc))
        old_atime = 1_600_000_000_123_456_789
        os.utime(target, ns=(old_atime, os.stat(target).st_mtime_ns))
        parked = self.base / "parked"
        original_xattrs = self.prior.read_xattrs
        original_list = os.listxattr
        original_get = os.getxattr
        lookups = []

        def replace_before_xattrs(path):
            if path.endswith("/victim"):
                os.rename(victim, parked)
                os.symlink(target, victim)
                os.utime(victim, ns=(old_atime, old_atime), follow_symlinks=False)
            return original_xattrs(path)

        def force_listed_attribute(path, *, follow_symlinks=True):
            if path.endswith("/victim"):
                self.assertFalse(follow_symlinks)
                return [attribute]
            return original_list(path, follow_symlinks=follow_symlinks)

        def record_get(path, name, *, follow_symlinks=True):
            lookups.append((name, follow_symlinks))
            return original_get(path, name, follow_symlinks=follow_symlinks)

        with (mock.patch.object(self.prior, "read_xattrs", side_effect=replace_before_xattrs),
              mock.patch.object(os, "listxattr", side_effect=force_listed_attribute),
              mock.patch.object(os, "getxattr", side_effect=record_get)):
            with self.assertRaises(OSError) as caught:
                self.scan()
        self.assertEqual(errno.ENODATA, caught.exception.errno)
        self.assertEqual([(attribute, False)], lookups)
        self.assertEqual(old_atime, os.lstat(victim).st_atime_ns)
        self.assertEqual(old_atime, os.lstat(target).st_atime_ns)

    def test_same_content_changed_after_scan_fails_source_identity_check(self):
        path = self.root / "file"
        path.write_bytes(b"before")
        first = self.scan()
        path.write_bytes(b"after!")
        second = self.scan()
        problems = verify.compare_views(first, second, self.prior, same_source=True)
        self.assertTrue(any("SHA-256" in item for item in problems))
        self.assertTrue(any("ctime_ns" in item for item in problems))

    def test_change_during_hash_refuses_and_keeps_source(self):
        path = self.root / "file"
        path.write_bytes(b"before")
        original = verify.sha256_stable
        def change_after_hash(dir_fd, name, st):
            value = original(dir_fd, name, st)
            if name == "file":
                with path.open("ab") as stream:
                    stream.write(b"!")
            return value
        with mock.patch.object(verify, "sha256_stable", side_effect=change_after_hash):
            with self.assertRaisesRegex(verify.Unsafe, "changed"):
                self.scan()
        self.assertEqual(b"before!", path.read_bytes())

    def test_file_replaced_by_fifo_is_rejected_without_blocking(self):
        path = self.root / "file"
        path.write_bytes(b"original")
        expected = os.lstat(path)
        path.unlink()
        os.mkfifo(path)
        root_fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            with self.assertRaisesRegex(verify.Unsafe, "bounded regular"):
                verify.sha256_stable(root_fd, "file", expected)
        finally:
            os.close(root_fd)

    def test_mid_inventory_error_refuses_without_cleanup(self):
        (self.root / "a").write_bytes(b"a")
        (self.root / "b").write_bytes(b"b")
        original = verify.sha256_stable
        def fail_second(dir_fd, name, st):
            if name == "b":
                raise OSError("injected read error")
            return original(dir_fd, name, st)
        with mock.patch.object(verify, "sha256_stable", side_effect=fail_second):
            with self.assertRaises(OSError):
                self.scan()
        self.assertEqual({"a", "b"}, {p.name for p in self.root.iterdir()})

    def test_copy_compare_preserves_hardlink(self):
        (self.root / "a").write_bytes(b"same")
        os.link(self.root / "a", self.root / "b")
        destination = self.base / "copy"
        shutil.copytree(self.root, destination, symlinks=True, copy_function=shutil.copy2)
        (destination / "b").unlink()
        os.link(destination / "a", destination / "b")
        shutil.copystat(self.root, destination, follow_symlinks=False)
        left, right = self.scan(), self.scan(destination)
        self.assertEqual([], verify.compare_views(left, right, self.prior))
        (destination / "a").write_bytes(b"diff")
        changed = self.scan(destination)
        self.assertTrue(any("SHA-256" in p for p in verify.compare_views(left, changed, self.prior)))

    def test_hardlink_membership_and_link_target_changes_fail_comparison(self):
        for name in ("a", "c"):
            (self.root / name).write_bytes(b"same")
        os.link(self.root / "a", self.root / "b")
        os.link(self.root / "c", self.root / "d")
        records = self.scan()
        records["link"] = {"path": "link", "type": "symlink", "mode": 0o777,
                           "uid": 0, "gid": 0, "size": len("/unchanged"),
                           "atime_ns": 123, "mtime_ns": 123, "ctime_ns": 123, "nlink": 1,
                           "dev": 1, "ino": 2, "xattrs": {}, "link_target": "/unchanged"}
        crossed = {name: dict(item) for name, item in records.items()}
        crossed["b"]["ino"], crossed["c"]["ino"] = crossed["c"]["ino"], crossed["b"]["ino"]
        self.assertTrue(any("hardlink membership" in p for p in
                            verify.compare_views(records, crossed, self.prior)))
        crossed = {name: dict(item) for name, item in records.items()}
        crossed["link"]["link_target"] = "/different"
        self.assertIn("link: symlink target", verify.compare_views(records, crossed, self.prior))

    def test_missing_hash_or_entry_never_compares_equal(self):
        (self.root / "file").write_bytes(b"data")
        records = self.scan()
        changed = {name: dict(item) for name, item in records.items()}
        del changed["file"]["sha256"]
        self.assertTrue(any("missing or different SHA-256" in p for p in
                            verify.compare_views(records, changed, self.prior)))
        del changed["file"]
        self.assertIn("entry set differs", verify.compare_views(records, changed, self.prior))

    def test_missing_metadata_on_both_sides_is_not_a_match(self):
        records = {"link": {"path": "link", "type": "symlink"},
                   "other": {"path": "link", "type": "symlink", "link_target": "/target"}}
        missing = {"link": {"path": "link", "type": "symlink"},
                   "other": {"path": "link", "type": "symlink"}}
        problems = verify.compare_views(records, missing, self.prior)
        self.assertTrue(any("link: missing mode" in item for item in problems))
        self.assertTrue(any("other: symlink target" in item for item in problems))

    def test_real_inventory_missing_fields_on_both_sides_never_compares_equal(self):
        (self.root / "file").write_bytes(b"content")
        records = self.scan()
        for field in ("mode", "uid", "gid", "size", "atime_ns", "mtime_ns", "xattrs", "sha256"):
            first = {name: dict(item) for name, item in records.items()}
            second = {name: dict(item) for name, item in records.items()}
            del first["file"][field]
            del second["file"][field]
            with self.subTest(field=field):
                self.assertTrue(verify.compare_views(first, second, self.prior))

    def test_real_symlink_missing_both_targets_never_compares_equal(self):
        (self.root / "target").write_bytes(b"content")
        records = self.scan()
        link = self.root / "link"
        link.symlink_to("target")
        st = link.lstat()
        records["link"] = {"path": "link", "type": "symlink", "mode": stat.S_IMODE(st.st_mode),
                           "uid": st.st_uid, "gid": st.st_gid, "size": st.st_size,
                           "atime_ns": st.st_atime_ns, "mtime_ns": st.st_mtime_ns,
                           "ctime_ns": st.st_ctime_ns, "nlink": st.st_nlink,
                           "dev": st.st_dev, "ino": st.st_ino, "xattrs": {}}
        self.assertTrue(any("symlink target" in item for item in
                            verify.compare_views(records, records, self.prior)))

    def test_unsupported_types_missing_root_and_invalid_values_are_rejected(self):
        (self.root / "file").write_bytes(b"content")
        records = self.scan()
        self.assertTrue(verify.compare_views({}, {}, self.prior))
        for field, value in (("type", "fifo"), ("uid", None), ("mode", True),
                             ("mode", 0o10000), ("size", -1), ("sha256", "not-a-digest"),
                             ("xattrs", None), ("xattrs", {"user.test": "%%%"}),
                             ("unsupported_metadata", "unknown")):
            invalid = {name: dict(item) for name, item in records.items()}
            invalid["file"][field] = value
            with self.subTest(field=field):
                self.assertTrue(verify.compare_views(invalid, invalid, self.prior))
        incomplete = {name: dict(item) for name, item in records.items()}
        incomplete["file"]["nlink"] = 2
        self.assertIn("hardlink group is incomplete or inconsistent",
                      verify.compare_views(incomplete, incomplete, self.prior))

    def test_impossible_hierarchy_and_hardlink_content_never_compare_equal(self):
        (self.root / "a").write_bytes(b"content")
        os.link(self.root / "a", self.root / "b")
        records = self.scan()
        impossible = {name: dict(item) for name, item in records.items()}
        impossible["a/child"] = dict(impossible["a"], path="a/child", ino=1, nlink=1)
        self.assertIn("a/child: missing or nondirectory parent",
                      verify.compare_views(impossible, impossible, self.prior))
        impossible = {name: dict(item) for name, item in records.items()}
        impossible["b"]["sha256"] = "0" * 64
        self.assertIn("hardlink group has inconsistent metadata or content",
                      verify.compare_views(impossible, impossible, self.prior))

    def test_real_inventory_compares_atime_and_requires_ctime_for_source_only(self):
        path = self.root / "file"
        path.write_bytes(b"content")
        before_atime = 1_600_000_000_123_456_789
        os.utime(path, ns=(before_atime, path.stat().st_mtime_ns))
        before = self.scan()
        self.assertEqual(before_atime, before["file"]["atime_ns"])
        os.utime(path, ns=(before_atime + 1_000_000_000, path.stat().st_mtime_ns))
        after = self.scan()
        self.assertIn("file: atime_ns", verify.compare_views(before, after, self.prior))
        no_ctime = {name: dict(item) for name, item in before.items()}
        del no_ctime["file"]["ctime_ns"]
        self.assertEqual([], verify.compare_views(no_ctime, no_ctime, self.prior))
        self.assertTrue(verify.compare_views(no_ctime, no_ctime, self.prior, same_source=True))

    def test_embedded_path_mismatch_never_compares_equal(self):
        (self.root / "file").write_bytes(b"data")
        records = self.scan()
        changed = {name: dict(item) for name, item in records.items()}
        changed["file"]["path"] = "other"
        self.assertIn("file: embedded path mismatch",
                      verify.compare_views(records, changed, self.prior))

    def test_dot_and_nul_paths_never_compare_equal(self):
        (self.root / "file").write_bytes(b"data")
        records = self.scan()
        for invalid_name in (".", "bad\x00name"):
            invalid = {name: dict(item) for name, item in records.items()}
            entry = invalid.pop("file")
            entry["path"] = invalid_name
            invalid[invalid_name] = entry
            with self.subTest(name=invalid_name):
                self.assertIn(invalid_name + ": unsupported entry path",
                              verify.compare_views(invalid, invalid, self.prior))

    def test_metadata_changes_fail_cross_view_comparison(self):
        (self.root / "file").write_bytes(b"data")
        records = self.scan()
        for field in ("mode", "uid", "gid", "atime_ns", "mtime_ns", "nlink"):
            changed = {name: dict(item) for name, item in records.items()}
            changed["file"][field] += 1
            with self.subTest(field=field):
                self.assertIn("file: " + field, verify.compare_views(records, changed, self.prior))

    def test_recovery_dispositions_never_claim_automatic_rollback(self):
        self.assertIn("KEEP_SOURCE", verify.failure_disposition("before_exchange"))
        self.assertEqual("STOP_MANUAL_IDENTITY_CHECK_BEFORE_EXCHANGE_BACK",
                         verify.failure_disposition("exchanged_source_intact"))
        for phase in ("partial_retirement", "unknown"):
            self.assertEqual("STOP_PRESERVE_ALL_MANUAL_RECOVERY_REQUIRED",
                             verify.failure_disposition(phase))
        with self.assertRaises(verify.Unsafe):
            verify.failure_disposition("invented")

    def test_rejects_mutated_prior_tool(self):
        tool = self.base / "helper.py"
        tool.write_text("print('not the reviewed helper')\n", encoding="utf-8")
        with self.assertRaisesRegex(verify.Unsafe, "SHA-256"):
            verify.load_prior_tool("evidence_archive.py", str(tool))

    def test_pinned_helper_is_loaded_from_tempfile_without_pycache(self):
        tool = self.base / "fixture-helper.py"
        source = b"marker = 42\n"
        tool.write_bytes(source)
        with mock.patch.dict(verify.PRIOR_TOOLS, {"evidence_archive.py": hashlib.sha256(source).hexdigest()}):
            helper = verify.load_prior_tool("evidence_archive.py", str(tool))
        self.assertEqual(42, helper.marker)
        self.assertFalse((self.base / "__pycache__").exists())

    def make_fake_proc(self):
        proc = self.base / "proc"
        return proc, self.add_fake_process(proc, 311, 1)

    def add_fake_process(self, proc, pid, ppid):
        process = proc / str(pid)
        (process / "fd").mkdir(parents=True)
        fields = ["S", str(ppid), "1", "1", "0", "0", "0"] + ["0"] * 12 + [str(pid)]
        (process / "stat").write_text(str(pid) + " (fixture) " + " ".join(fields) + "\n", encoding="ascii")
        for kind in ("cwd", "root", "exe"):
            (process / kind).symlink_to("/")
        (process / "maps").write_bytes(b"")
        (process / "cmdline").write_bytes(b"fixture\0")
        return process

    def test_ancestor_cmdlines_and_exact_self_option_exemptions(self):
        proc, current = self.make_fake_proc()
        parent = self.add_fake_process(proc, 312, 313)
        grandparent = self.add_fake_process(proc, 313, 1)
        (current / "stat").write_text(
            "311 (fixture) " + " ".join(["S", "312", "1", "1", "0", "0", "0"] +
                                         ["0"] * 12 + ["311"]) + "\n", encoding="ascii")
        manifest = str(self.root / "manifest.json")
        archive = str(self.base / "data1-relocate-fixture")
        options = {"manifest": manifest, "archive": archive}

        def inspect():
            return verify.check_processes([str(self.root)], self.prior_proc, str(proc),
                                          self_pid=311, self_options=options, block_heavy=True)

        (current / "cmdline").write_bytes(b"python\0verify-data1-relocation.py\0--manifest\0" +
                                          os.fsencode(manifest) + b"\0--archive=" +
                                          os.fsencode(archive) + b"\0--full-scan\0")
        inspect()
        for process, value, error in (
            (parent, b"bash\0-c\0echo " + os.fsencode(self.root) + b"\0", "cmdline reference"),
            (grandparent, b"python\0scripts/benchmark-multiwriter.py\0", "benchmark is active"),
            (grandparent, b"bash\0-c\0fio --name=fixture\0", "benchmark is active"),
            (parent, b"bash\0-c\0python verify-data1-relocation.py --manifest " +
             os.fsencode(manifest) + b"; other-command\0", "cmdline reference"),
        ):
            process.joinpath("cmdline").write_bytes(value)
            with self.subTest(value=value), self.assertRaisesRegex(verify.Unsafe, error):
                inspect()
            process.joinpath("cmdline").write_bytes(b"fixture\0")
        for shell in (b"fio; echo done", b"fio>/dev/null", b"fio&&echo done", b"(fio)"):
            parent.joinpath("cmdline").write_bytes(b"bash\0-c\0" + shell + b"\0")
            with self.subTest(shell=shell), self.assertRaisesRegex(verify.Unsafe, "benchmark is active"):
                inspect()
        parent.joinpath("cmdline").write_bytes(b"fixture\0")
        original = (current / "cmdline").read_bytes()
        (current / "cmdline").write_bytes(original + b"--unknown=" + os.fsencode(self.root) + b"\0")
        with self.assertRaisesRegex(verify.Unsafe, "cmdline reference"):
            inspect()
        (current / "cmdline").write_bytes(original + b"--manifest=" + os.fsencode(manifest) + b"\0")
        with self.assertRaisesRegex(verify.Unsafe, "ambiguous verifier"):
            inspect()
        (current / "cmdline").write_bytes(original)
        (current / "fd" / "3").symlink_to(self.root / "file")
        with self.assertRaisesRegex(verify.Unsafe, "fd reference"):
            inspect()

    def test_self_cmdline_cannot_be_missing_or_use_a_different_option_value(self):
        proc, process = self.make_fake_proc()
        options = {"manifest": str(self.root / "manifest"), "archive": str(self.base / "archive")}
        with self.assertRaisesRegex(verify.Unsafe, "verifier process missing"):
            verify.check_processes([str(self.root)], self.prior_proc, str(proc),
                                   self_pid=999, self_options=options)
        (process / "cmdline").write_bytes(b"python\0--manifest=other\0--archive=" +
                                          os.fsencode(options["archive"]) + b"\0")
        with self.assertRaisesRegex(verify.Unsafe, "ambiguous verifier"):
            verify.check_processes([str(self.root)], self.prior_proc, str(proc),
                                   self_pid=311, self_options=options)

    def test_self_original_argv_mismatch_fails_without_exposing_argv(self):
        proc, process = self.make_fake_proc()
        options = {"manifest": str(self.root / "manifest"), "archive": str(self.base / "archive")}
        fake_argv = ["python", "verifier.py", "--manifest", options["manifest"],
                     "--archive", options["archive"]]
        (process / "cmdline").write_bytes(b"\0".join(os.fsencode(a) for a in fake_argv) + b"\0")
        verify.check_processes([str(self.root)], self.prior_proc, str(proc), self_pid=311,
                               self_options=options, self_argv=fake_argv)
        (process / "cmdline").write_bytes((process / "cmdline").read_bytes() + b"untrusted-secret\0")
        with self.assertRaises(verify.Unsafe) as exc:
            verify.check_processes([str(self.root)], self.prior_proc, str(proc), self_pid=311,
                                   self_options=options, self_argv=fake_argv)
        self.assertNotIn("untrusted-secret", str(exc.exception))

    def test_process_fd_and_cmdline_references_are_rejected(self):
        proc, process = self.make_fake_proc()
        roots = [str(self.root)]
        verify.check_processes(roots, self.prior_proc, str(proc))
        (process / "fd" / "8").symlink_to(self.root / "f")
        with self.assertRaisesRegex(verify.Unsafe, "fd reference"):
            verify.check_processes(roots, self.prior_proc, str(proc))
        (process / "fd" / "8").unlink()
        (process / "cmdline").write_bytes(b"fixture\0--work=" + os.fsencode(self.root) + b"/child\0")
        with self.assertRaisesRegex(verify.Unsafe, "cmdline reference"):
            verify.check_processes(roots, self.prior_proc, str(proc))

    def test_process_unreadable_is_failure_not_no_reference(self):
        proc, process = self.make_fake_proc()
        (process / "maps").unlink()
        with self.assertRaisesRegex(verify.Unsafe, "missing process maps"):
            verify.check_processes([str(self.root)], self.prior_proc, str(proc))

    def test_process_maps_reference_is_rejected(self):
        proc, process = self.make_fake_proc()
        (process / "maps").write_bytes(b"100-200 r--p 0 0:0 0 " + os.fsencode(self.root) + b"/db\n")
        with self.assertRaisesRegex(verify.Unsafe, "maps reference"):
            verify.check_processes([str(self.root)], self.prior_proc, str(proc))

    def test_full_scan_refuses_known_running_benchmark(self):
        proc, process = self.make_fake_proc()
        (process / "cmdline").write_bytes(b"python\0scripts/compare-old-singlewriter.py\0")
        verify.check_processes([str(self.root)], self.prior_proc, str(proc))
        with self.assertRaisesRegex(verify.Unsafe, "benchmark is active"):
            verify.check_processes([str(self.root)], self.prior_proc, str(proc),
                                   block_heavy=True)

    def test_clean_preflight_is_still_incomplete_with_nonzero_exit(self):
        candidate = str(self.root)
        archive = str(self.base / "data1-relocate-fixture")
        fake_mounts = "20 1 8:1 / %s rw - xfs /dev/a rw\n21 1 8:2 / /fake-disk4 rw - xfs /dev/b rw\n" % self.base
        stdout = io.StringIO()
        with (mock.patch.object(verify, "DATA1", str(self.base)),
              mock.patch.object(verify, "DISK4", "/fake-disk4"),
              mock.patch.object(verify, "load_roots", return_value=[candidate]),
              mock.patch.object(verify, "load_prior_tool", side_effect=[self.prior, self.prior_proc]),
              mock.patch.object(verify, "validate_archive_target"),
              mock.patch.object(verify, "read_worktrees", return_value=["/somewhere-else"]),
              mock.patch.object(verify, "check_processes"),
              mock.patch.object(verify.os, "geteuid", return_value=0),
              mock.patch.object(verify, "open", mock.mock_open(read_data=fake_mounts), create=True),
              contextlib.redirect_stdout(stdout)):
            result = verify.main(["--manifest", "unused", "--archive", archive])
        report = json.loads(stdout.getvalue())
        self.assertEqual(2, result)
        self.assertEqual("INCOMPLETE_READ_ONLY", report["status"])
        self.assertFalse(report["execution_allowed"])
        self.assertFalse(report["full_scan"])
        self.assertTrue(any("nonleader threads" in item for item in report["limitations"]))
        self.assertTrue(any("external unlinked hardlink" in item for item in report["limitations"]))

    def test_source_parent_replaced_during_preflight_is_refused_without_readlink(self):
        source = self.base / "filesystem"
        source.mkdir()
        root = source / "candidate"
        root.mkdir()
        relocated = self.base / "old-filesystem"
        archive = str(self.base / "data1-relocate-fixture")
        old_atime = 1_600_000_000_123_456_789
        source_dev = os.stat(source).st_dev
        fake_mounts = "20 1 8:1 / %s rw - xfs /dev/a rw\n21 1 8:2 / /fake-disk4 rw - xfs /dev/b rw\n" % source

        def replace_source(*args, **kwargs):
            os.rename(source, relocated)
            os.symlink(relocated, source)
            os.utime(source, ns=(old_atime, old_atime), follow_symlinks=False)
            return {"": {"dev": source_dev, "type": "directory"}}

        with (mock.patch.object(verify, "DATA1", str(source)),
              mock.patch.object(verify, "DISK4", "/fake-disk4"),
              mock.patch.object(verify, "load_roots", return_value=[str(root)]),
              mock.patch.object(verify, "load_prior_tool", side_effect=[self.prior, self.prior_proc]),
              mock.patch.object(verify, "validate_archive_target"),
              mock.patch.object(verify, "read_worktrees", return_value=["/somewhere-else"]),
              mock.patch.object(verify, "check_processes"),
              mock.patch.object(verify, "scan_tree", side_effect=replace_source),
              mock.patch.object(verify.os, "geteuid", return_value=0),
              mock.patch.object(verify, "open", mock.mock_open(read_data=fake_mounts), create=True)):
            with self.assertRaisesRegex(verify.Unsafe, "source parent changed"):
                verify.main(["--manifest", "unused", "--archive", archive])
        self.assertEqual(old_atime, os.lstat(source).st_atime_ns)

    def test_execute_is_always_refused_without_touching_candidates(self):
        result = subprocess.run([sys.executable, "-B", str(SCRIPT), "--execute"],
                                cwd=self.base, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                check=False, timeout=5)
        self.assertNotEqual(0, result.returncode)
        report = json.loads(result.stderr)
        self.assertEqual("INCOMPLETE_REFUSED", report["status"])
        self.assertFalse(report["execution_allowed"])
        self.assertEqual([], list(self.root.iterdir()))


if __name__ == "__main__":
    unittest.main()
