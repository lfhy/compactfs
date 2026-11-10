//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package storage

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMountDaemonHelper(t *testing.T) {
	mode := os.Getenv("COMPACTFS_TEST_DAEMON")
	if mode == "" {
		return
	}
	file, err := takeMountReadyFile()
	if err != nil || file == nil {
		os.Exit(8)
	}
	fmt.Fprintln(os.Stderr, "daemon helper log")
	switch mode {
	case "ready":
		if err := signalMountReady(file); err != nil {
			os.Exit(9)
		}
		time.Sleep(50 * time.Millisecond)
		os.Exit(0)
	case "failed":
		os.Exit(7)
	case "timeout":
		time.Sleep(30 * time.Second)
	}
	os.Exit(10)
}

func TestMountDaemonReadinessFailureAndTimeout(t *testing.T) {
	for _, mode := range []string{"ready", "failed", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			command := exec.Command(os.Args[0], "-test.run=^TestMountDaemonHelper$")
			command.Env = append(os.Environ(), "COMPACTFS_TEST_DAEMON="+mode)
			log := filepath.Join(t.TempDir(), "private", "mount.log")
			timeout := 5 * time.Second
			if mode == "timeout" {
				timeout = 100 * time.Millisecond
			}
			pid, err := launchMountDaemon(command, log, timeout)
			if mode == "ready" {
				if err != nil || pid <= 0 {
					t.Fatalf("readiness: pid=%d %v", pid, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), log) {
				t.Fatalf("startup failure was swallowed: %v", err)
			}
			info, statErr := os.Stat(log)
			if statErr != nil || info.Mode().Perm() != 0600 {
				t.Fatalf("log file permissions: %v", statErr)
			}
			if mode != "timeout" {
				data, _ := os.ReadFile(log)
				if !strings.Contains(string(data), "daemon helper log") {
					t.Fatal("child logs not redirected")
				}
			}
		})
	}
}
