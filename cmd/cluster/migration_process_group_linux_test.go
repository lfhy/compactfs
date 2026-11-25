//go:build linux

package clusterruntime

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestMigrationRolloutProcessGroupHelper is both the child process used by
// the test below and a no-op during the normal package test run.
func TestMigrationRolloutProcessGroupHelper(t *testing.T) {
	if os.Getenv("CPFS_MIGRATION_PROCESS_GROUP_CHILD") != "1" {
		return
	}
	if os.Getenv("CPFS_MIGRATION_PROCESS_GROUP_GRANDCHILD") == "1" {
		select {}
	}
	pidPath := os.Getenv("CPFS_MIGRATION_PROCESS_GROUP_PID")
	if pidPath == "" {
		t.Fatal("missing process-group pid path")
	}
	child := exec.Command(os.Args[0], "-test.run=^TestMigrationRolloutProcessGroupHelper$", "-test.v=false")
	child.Env = append(os.Environ(),
		"CPFS_MIGRATION_PROCESS_GROUP_CHILD=1",
		"CPFS_MIGRATION_PROCESS_GROUP_GRANDCHILD=1")
	child.Stdout, child.Stderr = nil, nil
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pidPath, []byte(strconv.Itoa(child.Process.Pid)), 0600); err != nil {
		_ = child.Process.Kill()
		t.Fatal(err)
	}
	select {}
}

func TestMigrationRolloutCancelsCommandProcessGroup(t *testing.T) {
	root := t.TempDir()
	pidPath := filepath.Join(root, "grandchild.pid")
	t.Setenv("CPFS_MIGRATION_PROCESS_GROUP_CHILD", "1")
	t.Setenv("CPFS_MIGRATION_PROCESS_GROUP_GRANDCHILD", "")
	t.Setenv("CPFS_MIGRATION_PROCESS_GROUP_PID", pidPath)
	r := &MigrationRollout{cfg: MigrationRolloutConfig{OperationTimeout: 150 * time.Millisecond}}
	err := r.runCommand(context.Background(), migrationRolloutState{}, []string{os.Args[0], "-test.run=^TestMigrationRolloutProcessGroupHelper$", "-test.v=false"})
	if err == nil || !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("runCommand error=%v, want rollout timeout", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	var pid int
	for time.Now().Before(deadline) {
		raw, readErr := os.ReadFile(pidPath)
		if readErr == nil {
			pid, readErr = strconv.Atoi(strings.TrimSpace(string(raw)))
			if readErr == nil {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if pid == 0 {
		t.Fatal("rollout helper never started grandchild")
	}
	if !waitLinuxProcessGone(pid, 3*time.Second) {
		t.Fatalf("grandchild %d survived rollout command cancellation", pid)
	}
}

func waitLinuxProcessGone(pid int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if linuxProcessGone(pid) {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return linuxProcessGone(pid)
}

func linuxProcessGone(pid int) bool {
	if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
		return true
	}
	raw, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if errors.Is(err, os.ErrNotExist) {
		return true
	}
	if err != nil {
		return false
	}
	fields := strings.Fields(string(raw))
	return len(fields) > 2 && fields[2] == "Z"
}
