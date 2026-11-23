#!/usr/bin/env python3
"""Regression tests for scripts/archive-data1-roots.py.

Run with: PYTHONDONTWRITEBYTECODE=1 python3 -B \
    scripts/archive-data1-roots_test.py
"""

import sys

sys.dont_write_bytecode = True

import hashlib
import json
import os
import shutil
import stat
import subprocess
import tempfile
import unittest

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                      "archive-data1-roots.py")


def run(*args, check=True):
    proc = subprocess.run([sys.executable, "-B", SCRIPT] + list(args),
                          capture_output=True, text=True)
    if check and proc.returncode != 0:
        raise AssertionError("command failed: %r\nstdout=%s\nstderr=%s" %
                             (args, proc.stdout, proc.stderr))
    return proc


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


class Fixture(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="archive-root-test.")
        self.src = os.path.join(self.tmp, "src")
        self.arch = os.path.join(self.tmp, "arch")
        self.state = os.path.join(self.tmp, "state")
        os.makedirs(self.src)
        os.makedirs(self.state)
        self.list_path = os.path.join(self.state, "roots.txt")
        self.manifest = os.path.join(self.state, "manifest.json")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def write_list(self, names):
        with open(self.list_path, "w", encoding="utf-8") as handle:
            handle.write("".join(name + "\n" for name in names))

    def make_tree(self):
        os.makedirs(os.path.join(self.src, "a1", "sub", "deep"))
        os.makedirs(os.path.join(self.src, "a2"))
        with open(os.path.join(self.src, "a1", "f1"), "wb") as handle:
            handle.write(b"hello")
        with open(os.path.join(self.src, "a1", "sub", "f2"), "wb") as handle:
            handle.write(os.urandom(300000))
        os.link(os.path.join(self.src, "a1", "f1"),
                os.path.join(self.src, "a2", "link1"))
        os.symlink("../a1/f1", os.path.join(self.src, "a2", "sym"))
        with open(os.path.join(self.src, "a1", "sub", "deep", "f3"),
                  "wb") as handle:
            handle.write(b"body")
        os.chmod(os.path.join(self.src, "a1", "f1"), 0o640)
        os.setxattr(os.path.join(self.src, "a1", "f1"), b"user.demo",
                    b"abc")
        self.write_list(["a1", "a2"])

    def scan(self):
        out = run("--source", self.src, "scan", "--root-list",
                  self.list_path, "--out", self.manifest)
        return json.loads(out.stdout)


class FullCycleTest(Fixture):
    def test_scan_copy_verify_restore_remove(self):
        self.make_tree()
        summary = self.scan()
        self.assertEqual(summary["roots"], 2)
        self.assertEqual(summary["files"], 4)
        self.assertEqual(summary["links"], 1)
        self.assertEqual(summary["hardlink_groups"], 1)

        run("--source", self.src, "copy", "--root-list", self.list_path,
            "--archive", self.arch)
        payload = os.path.join(self.arch, "data")
        run("--source", self.src, "verify", "--root-list", self.list_path,
            "--manifest", self.manifest, "--payload", payload)

        # permissions, xattr and hardlink identity survive
        mode = stat.S_IMODE(os.stat(os.path.join(payload, "a1", "f1")).st_mode)
        self.assertEqual(mode, 0o640)
        self.assertEqual(os.getxattr(os.path.join(payload, "a1", "f1"),
                                     b"user.demo"), b"abc")
        st_a = os.stat(os.path.join(payload, "a1", "f1"))
        st_b = os.stat(os.path.join(payload, "a2", "link1"))
        self.assertEqual((st_a.st_dev, st_a.st_ino),
                         (st_b.st_dev, st_b.st_ino))
        self.assertTrue(os.path.islink(os.path.join(payload, "a2", "sym")))

        # restore drill
        restore = os.path.join(self.arch, "restore")
        os.makedirs(restore)
        subprocess.run(["cp", "-a", payload + "/.", restore],
                       check=True)
        run("--source", self.src, "verify", "--root-list", self.list_path,
            "--manifest", self.manifest, "--payload", restore)

        digest = sha256_file(self.list_path)
        out = run("--source", self.src, "remove", "--root-list",
                  self.list_path, "--manifest", self.manifest,
                  "--expect-roots-sha256", digest)
        self.assertEqual(json.loads(out.stdout)["removed_entries"], 9)
        self.assertEqual(os.listdir(self.src), [])


class RefusalTest(Fixture):
    def test_payload_tamper_is_rejected(self):
        self.make_tree()
        self.scan()
        run("--source", self.src, "copy", "--root-list", self.list_path,
            "--archive", self.arch)
        payload = os.path.join(self.arch, "data")
        with open(os.path.join(payload, "a1", "sub", "f2"), "ab") as handle:
            handle.write(b"x")
        proc = run("--source", self.src, "verify", "--root-list",
                   self.list_path, "--manifest", self.manifest,
                   "--payload", payload, check=False)
        self.assertEqual(proc.returncode, 1)
        self.assertIn("REFUSED", proc.stderr)

    def test_extra_entry_is_rejected(self):
        self.make_tree()
        self.scan()
        run("--source", self.src, "copy", "--root-list", self.list_path,
            "--archive", self.arch)
        payload = os.path.join(self.arch, "data")
        with open(os.path.join(payload, "a2", "extra"), "wb") as handle:
            handle.write(b"x")
        proc = run("--source", self.src, "verify", "--root-list",
                   self.list_path, "--manifest", self.manifest,
                   "--payload", payload, check=False)
        self.assertEqual(proc.returncode, 1)

    def test_hardlink_outside_set_is_refused(self):
        self.make_tree()
        os.link(os.path.join(self.src, "a1", "f1"),
                os.path.join(self.src, "outside"))
        proc = run("--source", self.src, "scan", "--root-list",
                   self.list_path, "--out", self.manifest, check=False)
        self.assertEqual(proc.returncode, 1)
        self.assertIn("hardlink group", proc.stderr)

    def test_special_file_is_refused(self):
        self.make_tree()
        os.mkfifo(os.path.join(self.src, "a1", "fifo"))
        proc = run("--source", self.src, "scan", "--root-list",
                   self.list_path, "--out", self.manifest, check=False)
        self.assertEqual(proc.returncode, 1)
        self.assertIn("special file", proc.stderr)

    def test_root_name_traversal_is_refused(self):
        self.write_list(["../etc"])
        proc = run("--source", self.src, "scan", "--root-list",
                   self.list_path, "--out", self.manifest, check=False)
        self.assertEqual(proc.returncode, 1)

    def test_remove_requires_matching_list_hash(self):
        self.make_tree()
        self.scan()
        run("--source", self.src, "copy", "--root-list", self.list_path,
            "--archive", self.arch)
        proc = run("--source", self.src, "remove", "--root-list",
                   self.list_path, "--manifest", self.manifest,
                   "--expect-roots-sha256", "0" * 64, check=False)
        self.assertEqual(proc.returncode, 1)
        self.assertTrue(os.path.isdir(os.path.join(self.src, "a1")))

    def test_remove_refuses_changed_source(self):
        self.make_tree()
        self.scan()
        run("--source", self.src, "copy", "--root-list", self.list_path,
            "--archive", self.arch)
        with open(os.path.join(self.src, "a1", "f1"), "ab") as handle:
            handle.write(b"late")
        digest = sha256_file(self.list_path)
        proc = run("--source", self.src, "remove", "--root-list",
                   self.list_path, "--manifest", self.manifest,
                   "--expect-roots-sha256", digest, check=False)
        self.assertEqual(proc.returncode, 1)
        self.assertIn("REFUSED", proc.stderr)
        self.assertTrue(os.path.isdir(os.path.join(self.src, "a1")))


if __name__ == "__main__":
    unittest.main()
