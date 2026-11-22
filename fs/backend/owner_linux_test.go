//go:build linux

package backend

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

const (
	ownerChildEnv = "CPFS_TEST_OWNER_DIRECTORY_HELPER"
	ownerRootEnv  = "CPFS_TEST_OWNER_ROOT"
	ownerKeyEnv   = "CPFS_TEST_OWNER_KEY"
)

func TestOwnerDirectoryFlockHelper(t *testing.T) {
	if os.Getenv(ownerChildEnv) != "1" {
		return
	}
	b, err := NewLocal(os.Getenv(ownerRootEnv))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	name, err := b.filename(os.Getenv(ownerKeyEnv))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	dir, err := os.Open(filepath.Dir(name))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	defer dir.Close()
	if err := unix.Flock(int(dir.Fd()), unix.LOCK_EX); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	fmt.Println("locked")
	if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
}

func TestOwnerDirectoryFlockSerializesAcrossProcesses(t *testing.T) {
	root := t.TempDir()
	b, err := NewLocal(root)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	const key = "locks/object"
	lease, err := b.AcquireOwner(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestOwnerDirectoryFlockHelper$")
	cmd.Env = append(os.Environ(), ownerChildEnv+"=1", ownerRootEnv+"="+root, ownerKeyEnv+"="+key)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := false
	t.Cleanup(func() {
		if !exited {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || line != "locked\n" {
		t.Fatalf("owner lock child did not become ready: %q, %v", line, err)
	}
	short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if err := b.ReleaseOwner(short, key, lease); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("release bypassed the cross-process directory flock: %v", err)
	}
	if _, err := b.Stat(ctx, key); err != nil {
		t.Fatalf("blocked release changed the marker: %v", err)
	}
	if _, err := stdin.Write([]byte("\n")); err != nil {
		t.Fatal(err)
	}
	if err := stdin.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("owner lock child: %v", err)
	}
	exited = true
	releaseCtx, releaseCancel := context.WithTimeout(ctx, 2*time.Second)
	defer releaseCancel()
	if err := b.ReleaseOwner(releaseCtx, key, lease); err != nil {
		t.Fatal(err)
	}
}
