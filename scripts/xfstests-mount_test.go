//go:build ignore

// SPDX-License-Identifier: MIT
package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestMountOptionsAppliedAndUnknownRejected(t *testing.T) {
	flags, err := mountFlags("ro,dev,suid,noexec,sync,dirsync,nodiratime", false)
	if err != nil {
		t.Fatal(err)
	}
	want := uintptr(syscall.MS_RDONLY | syscall.MS_NOEXEC | syscall.MS_SYNCHRONOUS | syscall.MS_DIRSYNC | syscall.MS_NODIRATIME | syscall.MS_NOATIME)
	if flags != want {
		t.Fatalf("flags=%#x want=%#x", flags, want)
	}
	flags, err = mountFlags("ro,rw,dev,nodev,noexec,exec,sync,async", true)
	if err != nil || flags != syscall.MS_NOSUID|syscall.MS_NODEV|syscall.MS_NOATIME {
		t.Fatalf("last option wins: %#x %v", flags, err)
	}
	for _, unsupported := range []string{"remount", "relatime", "strictatime", "atime", "uid=5", "allow_root", "bogus"} {
		if _, err := mountFlags(unsupported, false); err == nil {
			t.Errorf("accepted %q", unsupported)
		}
	}
}

func TestOwnedVolumeReuseAndRefusal(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "volume")
	external := filepath.Join(parent, "mountpoint")
	if err := os.Mkdir(external, 0o700); err != nil {
		t.Fatal(err)
	}
	identity, err := volumePaths(root, "owned-test", "bbolt", external, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = volumePaths(root, "owned-test", "bbolt", external, true); err == nil {
		t.Fatal("reuse without marker accepted")
	}
	if err = save(filepath.Join(root, "volume.json"), identity); err != nil {
		t.Fatal(err)
	}
	got, err := volumePaths(root, "owned-test", "bbolt", external, true)
	if err != nil || got != identity {
		t.Fatalf("reuse=%+v err=%v", got, err)
	}
	if _, err = volumePaths(root, "owned-test", "bbolt", external, false); err == nil {
		t.Fatal("new overwrote existing volume")
	}
	for _, mismatch := range []struct{ source, engine, target string }{
		{"different", "bbolt", external}, {"owned-test", "pebble", external}, {"owned-test", "bbolt", parent},
	} {
		if _, err = volumePaths(root, mismatch.source, mismatch.engine, mismatch.target, true); err == nil {
			t.Fatalf("accepted mismatch %+v", mismatch)
		}
	}
}

func TestReportNeverReplacesPreviousGeneration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ready.json")
	if err := save(path, map[string]int{"generation": 1}); err != nil {
		t.Fatal(err)
	}
	if err := save(path, map[string]int{"generation": 2}); err == nil {
		t.Fatal("replaced previous report")
	}
	var got map[string]int
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &got); err != nil || got["generation"] != 1 {
		t.Fatalf("data=%s err=%v", data, err)
	}
}

func TestProcessStartTicks(t *testing.T) {
	ticks, err := processStartTicks()
	if err != nil || ticks == 0 {
		t.Fatalf("ticks=%d err=%v", ticks, err)
	}
}

func TestRejectMountedTarget(t *testing.T) {
	info := []byte("25 1 0:20 / /owned\\040target rw - fuse owned-1 rw\n")
	if err := rejectMountedTarget("/owned target", info); err == nil {
		t.Fatal("mounted external target accepted")
	}
	if err := rejectMountedTarget("/new", info); err != nil {
		t.Fatal(err)
	}
}

func TestVolumeOwnerLockReleasedAtClose(t *testing.T) {
	root := t.TempDir()
	owner, err := lockVolume(root)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	probe, err := os.OpenFile(filepath.Join(root, "mount.lock"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	if err = syscall.Flock(int(probe.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatalf("second owner was not excluded: %v", err)
	}
	if err = owner.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := lockVolume(root)
	if err != nil {
		t.Fatal(err)
	}
	if err = next.Close(); err != nil {
		t.Fatal(err)
	}
}
