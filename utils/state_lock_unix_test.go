//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package utils

import (
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
)

func TestLockStateOwnershipAndIdempotentRelease(t *testing.T) {
	path := filepath.Join(t.TempDir(), "new", "state.db")
	release, err := LockState(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(release)
	if other, err := LockState(path); err == nil {
		other()
		t.Fatal("second descriptor acquired an already owned state")
	}
	for target, mode := range map[string]os.FileMode{path + ".lock": 0600, filepath.Dir(path): 0700} {
		info, err := os.Stat(target)
		if err != nil || info.Mode().Perm() != mode {
			t.Fatalf("permissions for %s: %v %v", target, info, err)
		}
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() { defer wg.Done(); release() }()
	}
	wg.Wait()
	reacquired, err := LockState(path)
	if err != nil {
		t.Fatalf("release did not relinquish ownership: %v", err)
	}
	reacquired()
	if _, err := os.Stat(path + ".lock"); err != nil {
		t.Fatalf("release unlinked the shared lock inode: %v", err)
	}
}

func TestLockStateExcludesOtherProcesses(t *testing.T) {
	const variable = "CPFS_TEST_UTILS_STATE_LOCK"
	if path := os.Getenv(variable); path != "" {
		release, err := LockState(path)
		if err != nil {
			os.Exit(20)
		}
		release()
		return
	}
	path := filepath.Join(t.TempDir(), "state.db")
	release, err := LockState(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(release)
	child := func() error {
		command := exec.Command(os.Args[0], "-test.run=^TestLockStateExcludesOtherProcesses$")
		command.Env = append(os.Environ(), variable+"="+path)
		return command.Run()
	}
	if err := child(); err == nil {
		t.Fatal("child acquired parent-owned state")
	} else if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 20 {
		t.Fatalf("child failed without testing lock contention: %v", err)
	}
	release()
	if err := child(); err != nil {
		t.Fatalf("child could not acquire released state: %v", err)
	}
}
