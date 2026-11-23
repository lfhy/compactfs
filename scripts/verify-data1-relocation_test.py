#!/usr/bin/env python3
"""Small, isolated tests: no real candidate, mount, or migration is touched."""

import base64
import contextlib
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
        with self.assertRaises(OSError):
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
        for entry in (path, self.root):
            st = os.stat(entry)
            os.utime(entry, ns=(old_atime, st.st_mtime_ns))
        self.scan()
        self.assertEqual(old_atime, os.stat(path).st_atime_ns)
        self.assertEqual(old_atime, os.stat(self.root).st_atime_ns)

    def test_inspecting_absolute_symlink_preserves_atime_in_fixture(self):
        link = self.root / "link"
        link.symlink_to("/outside")
        old_atime = 1_600_000_000_123_456_789
        st = os.lstat(link)
        os.utime(link, ns=(old_atime, st.st_mtime_ns), follow_symlinks=False)
        with self.assertRaisesRegex(verify.Unsafe, "symlink target"):
            self.scan()
        self.assertEqual(old_atime, os.lstat(link).st_atime_ns)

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
            with self.assertRaisesRegex(verify.Unsafe, "identity changed"):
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
                           "mtime_ns": 123, "ctime_ns": 123, "nlink": 1,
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

    def test_embedded_path_mismatch_never_compares_equal(self):
        (self.root / "file").write_bytes(b"data")
        records = self.scan()
        changed = {name: dict(item) for name, item in records.items()}
        changed["file"]["path"] = "other"
        self.assertIn("file: embedded path mismatch",
                      verify.compare_views(records, changed, self.prior))

    def test_metadata_changes_fail_cross_view_comparison(self):
        (self.root / "file").write_bytes(b"data")
        records = self.scan()
        for field in ("mode", "uid", "gid", "mtime_ns", "nlink"):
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
        process = proc / "311"
        (process / "fd").mkdir(parents=True)
        fields = ["S", "1", "1", "1", "0", "0", "0"] + ["0"] * 12 + ["123"]
        (process / "stat").write_text("311 (fixture) " + " ".join(fields) + "\n", encoding="ascii")
        for kind in ("cwd", "root", "exe"):
            (process / kind).symlink_to("/")
        (process / "maps").write_bytes(b"")
        (process / "cmdline").write_bytes(b"fixture\0")
        return proc, process

    def test_process_fd_and_cmdline_references_are_rejected(self):
        proc, process = self.make_fake_proc()
        roots = [str(self.root)]
        verify.check_processes(roots, self.prior_proc, str(proc), cmdline_exempt=[])
        (process / "fd" / "8").symlink_to(self.root / "f")
        with self.assertRaisesRegex(verify.Unsafe, "fd reference"):
            verify.check_processes(roots, self.prior_proc, str(proc), cmdline_exempt=[])
        (process / "fd" / "8").unlink()
        (process / "cmdline").write_bytes(b"fixture\0--work=" + os.fsencode(self.root) + b"/child\0")
        with self.assertRaisesRegex(verify.Unsafe, "cmdline reference"):
            verify.check_processes(roots, self.prior_proc, str(proc), cmdline_exempt=[])

    def test_process_unreadable_is_failure_not_no_reference(self):
        proc, process = self.make_fake_proc()
        (process / "maps").unlink()
        with self.assertRaisesRegex(verify.Unsafe, "missing process maps"):
            verify.check_processes([str(self.root)], self.prior_proc, str(proc), cmdline_exempt=[])

    def test_process_maps_reference_is_rejected(self):
        proc, process = self.make_fake_proc()
        (process / "maps").write_bytes(b"100-200 r--p 0 0:0 0 " + os.fsencode(self.root) + b"/db\n")
        with self.assertRaisesRegex(verify.Unsafe, "maps reference"):
            verify.check_processes([str(self.root)], self.prior_proc, str(proc), cmdline_exempt=[])

    def test_full_scan_refuses_known_running_benchmark(self):
        proc, process = self.make_fake_proc()
        (process / "cmdline").write_bytes(b"python\0scripts/compare-old-singlewriter.py\0")
        verify.check_processes([str(self.root)], self.prior_proc, str(proc), cmdline_exempt=[])
        with self.assertRaisesRegex(verify.Unsafe, "benchmark is active"):
            verify.check_processes([str(self.root)], self.prior_proc, str(proc),
                                   cmdline_exempt=[], block_heavy=True)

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
