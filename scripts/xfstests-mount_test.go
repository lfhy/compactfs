//go:build ignore

// SPDX-License-Identifier: MIT
package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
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
	identity, err := volumePaths(root, "owned-test", "bbolt", external, false, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = volumePaths(root, "owned-test", "bbolt", external, true, false); err == nil {
		t.Fatal("reuse without marker accepted")
	}
	if err = save(filepath.Join(root, "volume.json"), identity); err != nil {
		t.Fatal(err)
	}
	got, err := volumePaths(root, "owned-test", "bbolt", external, true, false)
	if err != nil || got != identity {
		t.Fatalf("reuse=%+v err=%v", got, err)
	}
	if _, err = volumePaths(root, "owned-test", "bbolt", external, false, false); err == nil {
		t.Fatal("new overwrote existing volume")
	}
	for _, mismatch := range []struct{ source, engine, target string }{
		{"different", "bbolt", external}, {"owned-test", "pebble", external}, {"owned-test", "bbolt", parent},
	} {
		if _, err = volumePaths(root, mismatch.source, mismatch.engine, mismatch.target, true, false); err == nil {
			t.Fatalf("accepted mismatch %+v", mismatch)
		}
	}
}

func TestExclusiveMetadataCachePolicyBoundToOwnedVolume(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		parent := t.TempDir()
		root := filepath.Join(parent, "volume")
		identity, err := volumePaths(root, "owned-cache-policy", "native", "", false, enabled)
		if err != nil {
			t.Fatal(err)
		}
		if identity.ExclusiveMetadataCache != enabled {
			t.Fatal("cache policy was not saved in volume identity")
		}
		if err := save(filepath.Join(root, "volume.json"), identity); err != nil {
			t.Fatal(err)
		}
		if got, err := volumePaths(root, identity.Source, identity.Engine, "", true, enabled); err != nil || got != identity {
			t.Fatal("same policy could not reopen the owned volume", got, err)
		}
		if _, err := volumePaths(root, identity.Source, identity.Engine, "", true, !enabled); err == nil {
			t.Fatal("reopened an owned volume with a different cache policy")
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

func TestMountStatfsBoundedInterruptRetry(t *testing.T) {
	for _, test := range []struct {
		name       string
		interrupts int
		finalErr   error
		wantCalls  int
		wantErr    error
	}{
		{name: "success", wantCalls: 1},
		{name: "interrupted-then-success", interrupts: 2, wantCalls: 3},
		{name: "last-attempt-success", interrupts: 7, wantCalls: 8},
		{name: "other-error", finalErr: syscall.EACCES, wantCalls: 1, wantErr: syscall.EACCES},
		{name: "interrupted-then-other-error", interrupts: 2, finalErr: syscall.EIO, wantCalls: 3, wantErr: syscall.EIO},
		{name: "interrupts-exhausted", interrupts: 8, wantCalls: 8, wantErr: syscall.EINTR},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			mounted, attempts, err := mountStatfs("/owned/mount", func(path string, out *syscall.Statfs_t) error {
				calls++
				if path != "/owned/mount" || *out != (syscall.Statfs_t{}) {
					t.Fatalf("attempt %d reused interrupted output or wrong path: %q %+v", calls, path, *out)
				}
				if calls <= test.interrupts {
					out.Flags = syscall.MS_RDONLY // Partial results must not survive retry.
					return syscall.EINTR
				}
				if test.finalErr == nil {
					out.Flags = syscall.MS_NOATIME | syscall.MS_NOSUID
				}
				return test.finalErr
			})
			if attempts != test.wantCalls || calls != test.wantCalls || !errors.Is(err, test.wantErr) {
				t.Fatalf("attempts=%d calls=%d err=%v want calls=%d err=%v", attempts, calls, err, test.wantCalls, test.wantErr)
			}
			if test.wantErr == nil && mounted.Flags != syscall.MS_NOATIME|syscall.MS_NOSUID {
				t.Fatalf("lost successful mount flags: %+v", mounted)
			}
			if test.wantErr != nil && mounted != (syscall.Statfs_t{}) {
				t.Fatalf("failed verification retained partial flags: %+v", mounted)
			}
			if test.wantErr == syscall.EINTR && !strings.Contains(err.Error(), "after 8 attempts") {
				t.Fatalf("exhaustion did not identify bounded retry: %v", err)
			}
		})
	}
}
