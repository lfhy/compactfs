//go:build linux

package backend

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

const (
	ownerChildEnv = "CPFS_TEST_OWNER_DIRECTORY_HELPER"
	ownerRootEnv  = "CPFS_TEST_OWNER_ROOT"
	ownerKeyEnv   = "CPFS_TEST_OWNER_KEY"
	ownerCrashEnv = "CPFS_TEST_OWNER_CRASH_HELPER"
	ownerHoldEnv  = "CPFS_TEST_OWNER_HOLD"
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

// AcquireOwner must also self-heal after an operator removes the member tree:
// the cached durable directory cannot be treated as present forever.
func TestOwnerAcquireRecreatesRemovedCachedDirectory(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b, err := NewLocal(root)
	if err != nil {
		t.Fatal(err)
	}
	const key = "cpfs-array/v1/parts/fingerprint/locks/object"
	lease, err := b.AcquireOwner(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.ReleaseOwner(ctx, key, lease); err != nil {
		t.Fatal(err)
	}
	directory := filepath.Join(root, filepath.FromSlash(filepath.Dir(key)))
	if err := os.RemoveAll(directory); err != nil {
		t.Fatal(err)
	}
	lease, err = b.AcquireOwner(ctx, key)
	if err != nil {
		t.Fatalf("owner acquisition after external removal: %v", err)
	}
	if err := b.ReleaseOwner(ctx, key, lease); err != nil {
		t.Fatal(err)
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
	marker, err := b.InspectOwner(ctx, key)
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
	inspectCtx, inspectCancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer inspectCancel()
	if _, err := b.InspectOwner(inspectCtx, key); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("inspection bypassed the cross-process directory flock: %v", err)
	}
	removeCtx, removeCancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer removeCancel()
	if err := b.RemoveOwnerIfUnchanged(removeCtx, key, marker); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cleanup bypassed the cross-process directory flock: %v", err)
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

func TestOwnerCrashLeftoverHelper(t *testing.T) {
	if os.Getenv(ownerCrashEnv) != "1" {
		return
	}
	b, err := NewLocal(os.Getenv(ownerRootEnv))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if _, err := b.AcquireOwner(context.Background(), os.Getenv(ownerKeyEnv)); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	fmt.Println("acquired")
	if os.Getenv(ownerHoldEnv) == "1" {
		if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
	}
}

func TestOwnerCrashLeftoverInspectionAndCleanup(t *testing.T) {
	root := t.TempDir()
	const key = "locks/crashed"
	cmd := exec.Command(os.Args[0], "-test.run=^TestOwnerCrashLeftoverHelper$")
	cmd.Env = append(os.Environ(), ownerCrashEnv+"=1", ownerHoldEnv+"=1", ownerRootEnv+"="+root, ownerKeyEnv+"="+key)
	stdout, err := cmd.StdoutPipe()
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
	if err != nil || !strings.Contains(line, "acquired") {
		t.Fatalf("crash helper did not acquire: %q, %v", line, err)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err == nil {
		t.Fatal("SIGKILLed helper exited successfully")
	}
	exited = true
	b, err := NewLocal(root)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	marker, err := b.InspectOwner(ctx, key)
	if err != nil {
		t.Fatalf("inspect crash leftover: %v", err)
	}
	if !marker.Valid() || marker.Size() != 32 {
		t.Fatalf("crash leftover marker: %+v", marker)
	}
	changed := marker
	changed.fingerprint = strings.Repeat("0", 64)
	if err := b.RemoveOwnerIfUnchanged(ctx, key, changed); !errors.Is(err, ErrOwnerChanged) {
		t.Fatalf("changed fingerprint cleanup: %v", err)
	}
	if _, err := b.InspectOwner(ctx, key); err != nil {
		t.Fatalf("rejected cleanup removed the crash leftover: %v", err)
	}
	if err := b.RemoveOwnerIfUnchanged(ctx, key, marker); err != nil {
		t.Fatalf("remove crash leftover: %v", err)
	}
	if _, err := b.InspectOwner(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("crash leftover remains: %v", err)
	}
	reacquire := exec.Command(os.Args[0], "-test.run=^TestOwnerCrashLeftoverHelper$")
	reacquire.Env = append(os.Environ(), ownerCrashEnv+"=1", ownerRootEnv+"="+root, ownerKeyEnv+"="+key)
	if output, err := reacquire.CombinedOutput(); err != nil || !strings.Contains(string(output), "acquired") {
		t.Fatalf("child re-acquisition after cleanup: %v: %s", err, output)
	}
}

func TestOwnerInspectionRejectsSymlinkMarker(t *testing.T) {
	root := t.TempDir()
	b, err := NewLocal(root)
	if err != nil {
		t.Fatal(err)
	}
	const key = "locks/symlink"
	name, err := b.filename(key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "target")
	data := bytes.Repeat([]byte{0x5a}, 32)
	if err := os.WriteFile(target, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, name); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := b.InspectOwner(ctx, key); err == nil {
		t.Fatal("symlink was accepted as an owner marker")
	}
	observed, err := inspectOwnerMarker(ctx, key, "", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if err := b.RemoveOwnerIfUnchanged(ctx, key, observed); err == nil {
		t.Fatal("symlink owner cleanup succeeded")
	}
	if got, err := os.ReadFile(target); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("failed cleanup changed symlink target: %v %x", err, got)
	}
	if info, err := os.Lstat(name); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("failed cleanup changed the symlink: %+v %v", info, err)
	}
}

func TestOwnerMaintenanceRejectsFIFOWithoutBlocking(t *testing.T) {
	root := t.TempDir()
	b, err := NewLocal(root)
	if err != nil {
		t.Fatal(err)
	}
	const key = "locks/fifo"
	name, err := b.filename(key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(name, 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := b.InspectOwner(ctx, key)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrNotOwnerMarker) {
			t.Fatalf("FIFO inspection: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("FIFO inspection blocked on open")
	}
	observed, err := inspectOwnerMarker(ctx, key, "", bytes.NewReader(bytes.Repeat([]byte{0x42}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	if err := b.RemoveOwnerIfUnchanged(ctx, key, observed); !errors.Is(err, ErrNotOwnerMarker) {
		t.Fatalf("FIFO cleanup: %v", err)
	}
	leaseToken, err := newOwnerToken()
	if err != nil {
		t.Fatal(err)
	}
	if err := b.ReleaseOwner(ctx, key, OwnerLease{value: leaseToken}); !errors.Is(err, ErrOwnerLost) {
		t.Fatalf("FIFO release: %v", err)
	}
	if info, err := os.Lstat(name); err != nil || info.Mode()&os.ModeNamedPipe == 0 {
		t.Fatalf("failed owner operation changed the FIFO: %+v %v", info, err)
	}
}
