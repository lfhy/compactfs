package array

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
)

// TestArrayLockProcessCleanupDoesNotCheckOwnerLiveness is an opt-in real CLI
// negative control: the owner marker is held by this test process, yet a
// separate compactfs process can delete it by fingerprint. That is the documented
// offline-maintenance boundary, not online fencing; the same test also proves a
// wrong fingerprint leaves the live marker intact.
func TestArrayLockProcessCleanupDoesNotCheckOwnerLiveness(t *testing.T) {
	binary := os.Getenv("CPFS_ARRAY_LOCK_BINARY")
	if binary == "" {
		t.Skip("set CPFS_ARRAY_LOCK_BINARY to an already built product compactfs binary")
	}
	fixture := newLockCLIFixture(t)
	run := func(args ...string) (string, string, error) {
		t.Helper()
		command := exec.Command(binary, append([]string{"array"}, args...)...)
		var stdout, stderr bytes.Buffer
		command.Stdout = &stdout
		command.Stderr = &stderr
		err := command.Run()
		return stdout.String(), stderr.String(), err
	}
	stdout, stderr, err := run("lock", "inspect", "-c", fixture.file, "--key", fixture.key, "--json")
	if err != nil {
		t.Fatalf("inspect live owner marker: %v\nstdout=%s\nstderr=%s", err, stdout, stderr)
	}
	var inspected struct {
		Fingerprint string `json:"fingerprint"`
		Key         string `json:"key"`
		LockKey     string `json:"lock_key"`
		Removed     bool   `json:"removed"`
	}
	if err := json.Unmarshal([]byte(stdout), &inspected); err != nil {
		t.Fatalf("decode inspect output %q: %v", stdout, err)
	}
	marker, err := fixture.leaf.InspectOwner(context.Background(), fixture.lockKey)
	if err != nil {
		t.Fatalf("inspect marker from test owner: %v", err)
	}
	if inspected.Fingerprint != marker.Fingerprint() || inspected.LockKey != fixture.lockKey || inspected.Key != fixture.key || inspected.Removed {
		t.Fatalf("CLI inspect reported %+v, marker fingerprint %s", inspected, marker.Fingerprint())
	}

	stdout, stderr, err = run("lock", "remove", "-c", fixture.file, "--key", fixture.key,
		"--fingerprint", strings.Repeat("0", 64), "--yes")
	if err == nil {
		t.Fatalf("remove with a wrong fingerprint succeeded on a live owner marker\nstdout=%s", stdout)
	}
	fixture.assertMarkerRetained(t, inspected.Fingerprint)

	stdout, stderr, err = run("lock", "remove", "-c", fixture.file, "--key", fixture.key,
		"--fingerprint", inspected.Fingerprint, "--yes", "--json")
	if err != nil {
		t.Fatalf("remove live owner marker by fingerprint: %v\nstdout=%s\nstderr=%s", err, stdout, stderr)
	}
	var removed struct {
		Fingerprint string `json:"fingerprint"`
		Removed     bool   `json:"removed"`
	}
	if err := json.Unmarshal([]byte(stdout), &removed); err != nil {
		t.Fatalf("decode remove output %q: %v", stdout, err)
	}
	if !removed.Removed || removed.Fingerprint != inspected.Fingerprint {
		t.Fatalf("CLI remove reported %+v", removed)
	}
	if _, err := fixture.leaf.InspectOwner(context.Background(), fixture.lockKey); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("live owner marker survived CLI cleanup: %v", err)
	}
	if _, _, err := run("lock", "inspect", "-c", fixture.file, "--key", fixture.key, "--json"); err == nil {
		t.Fatal("inspect after cleanup unexpectedly reported a marker")
	}
}
