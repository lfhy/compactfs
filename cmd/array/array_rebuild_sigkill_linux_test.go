//go:build linux

package array

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	mountcli "github.com/lfhy/compactfs/cmd/mount"
	setupcli "github.com/lfhy/compactfs/cmd/setup"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
)

// The child is a real second process: it opens the same array, runs the
// product rebuild loop and is killed with SIGKILL while the durable cursor is
// mid-scan. It must never be confused with an in-process cancellation.
const arrayRebuildSIGKILLHelperEnv = "CPFS_ARRAY_REBUILD_SIGKILL_HELPER"

type arrayRebuildSIGKILLSpec struct {
	Config   string `json:"config"`
	StateDir string `json:"state_dir"`
}

type arrayRebuildStateFile struct {
	Format    string `json:"format"`
	Version   uint32 `json:"version"`
	State     string `json:"state"`
	Total     int    `json:"total"`
	Processed int    `json:"processed"`
	Repaired  int    `json:"repaired"`
	Failed    int    `json:"failed"`
	Cursor    string `json:"cursor"`
	StartedAt string `json:"started_at"`
	LastError string `json:"last_error"`
}

func TestArrayRebuildSIGKILLHelper(t *testing.T) {
	raw := os.Getenv(arrayRebuildSIGKILLHelperEnv)
	if raw == "" {
		return
	}
	var spec arrayRebuildSIGKILLSpec
	if err := json.Unmarshal([]byte(raw), &spec); err != nil {
		t.Fatalf("decode rebuild helper spec: %v", err)
	}
	command := &Command{}
	if err := command.Init("rebuild", "-c", spec.Config, "--state-dir", spec.StateDir); err != nil {
		t.Fatalf("rebuild helper init: %v", err)
	}
	if err := command.Run(); err != nil {
		t.Fatalf("rebuild helper run: %v", err)
	}
}

func arrayRebuildReadState(t *testing.T, directory string) (arrayRebuildStateFile, error) {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(directory, "array-rebuild-*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) == 0 {
		return arrayRebuildStateFile{}, os.ErrNotExist
	}
	if len(paths) != 1 {
		return arrayRebuildStateFile{}, fmt.Errorf("expected one rebuild state file, found %d", len(paths))
	}
	raw, err := os.ReadFile(paths[0])
	if err != nil {
		return arrayRebuildStateFile{}, err
	}
	var state arrayRebuildStateFile
	if err := json.Unmarshal(raw, &state); err != nil {
		return arrayRebuildStateFile{}, err
	}
	if state.Format != "compactfs-array-rebuild-state" || (state.Version != 1 && state.Version != 2) {
		return arrayRebuildStateFile{}, fmt.Errorf("unexpected rebuild state header: %+v", state)
	}
	return state, nil
}

func arrayRebuildRunWithStdout(t *testing.T, command *Command) ([]byte, error) {
	t.Helper()
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	original := os.Stdout
	os.Stdout = write
	runErr := command.Run()
	os.Stdout = original
	closeErr := write.Close()
	if closeErr != nil {
		t.Fatal(closeErr)
	}
	stdout, err := io.ReadAll(read)
	readErr := read.Close()
	if err != nil {
		t.Fatal(err)
	}
	if readErr != nil {
		t.Fatal(readErr)
	}
	return stdout, runErr
}

// TestArrayRebuildSIGKILLResumesFromDurableCursor kills a real rebuild process
// while it is scanning a RAID5 member that was replaced. The killed process may
// leave the per-object immutable owner marker behind; the next run must fail
// closed on that marker instead of stealing it or inventing a TTL. The operator
// then inspects the exact marker, conditionally removes it by fingerprint and
// resumes from the durable cursor. Every completed key is recorded before the
// cursor advances, so at most the in-flight object can be redone.
func TestArrayRebuildSIGKILLResumesFromDurableCursor(t *testing.T) {
	ctx := context.Background()
	file := filepath.Join(t.TempDir(), "array.toml")
	setup := setupcli.New()
	if err := setup.Init("-c", file, "--yes", "--config-only", "--level", "raid5", "--codec", "none", "--cache", "none"); err != nil {
		t.Fatal(err)
	}
	if err := setup.Run(); err != nil {
		t.Fatal(err)
	}
	mount := mountcli.New(conf.GatewayOptions{})
	if err := mount.Init("-c", file); err != nil {
		t.Fatal(err)
	}
	serving, err := storage.Open(mount.Profile)
	if err != nil {
		t.Fatal(err)
	}
	put := serving.Backend.(interface {
		PutImmutable(context.Context, string, io.Reader, int64) error
	})
	payloads := make(map[string][]byte)
	for i := 0; i < 160; i++ {
		key := fmt.Sprintf("chunks/sigkill-rebuild-%03d", i)
		payload := bytes.Repeat([]byte(fmt.Sprintf("sigkill rebuild %s ", key)), 2048)
		if err := put.PutImmutable(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatalf("seed %s: %v", key, err)
		}
		payloads[key] = payload
	}
	if err := serving.Close(); err != nil {
		t.Fatal(err)
	}
	member := mount.Profile.Array.Members[0].Path
	if err := os.Rename(member, member+".failed"); err != nil {
		t.Fatal(err)
	}
	stateDir := t.TempDir()

	spec, err := json.Marshal(arrayRebuildSIGKILLSpec{Config: file, StateDir: stateDir})
	if err != nil {
		t.Fatal(err)
	}
	child := exec.Command(os.Args[0], "-test.run=^TestArrayRebuildSIGKILLHelper$", "-test.v")
	child.Env = append(os.Environ(), arrayRebuildSIGKILLHelperEnv+"="+string(spec))
	logPath := filepath.Join(t.TempDir(), "rebuild-child.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	child.Stdout, child.Stderr = logFile, logFile
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() { waited <- child.Wait() }()

	var killed arrayRebuildStateFile
	deadline := time.Now().Add(90 * time.Second)
poll:
	for time.Now().Before(deadline) {
		select {
		case err := <-waited:
			_ = logFile.Close()
			log, _ := os.ReadFile(logPath)
			t.Fatalf("rebuild finished before the SIGKILL window: %v\n%s", err, log)
		default:
		}
		state, err := arrayRebuildReadState(t, stateDir)
		if err == nil && state.State == "rebuilding" && state.Processed >= 1 {
			if err := child.Process.Signal(syscall.SIGKILL); err != nil {
				t.Fatalf("signal rebuild child: %v", err)
			}
			waitErr := <-waited
			_ = logFile.Close()
			var exit *exec.ExitError
			if !errors.As(waitErr, &exit) {
				t.Fatalf("rebuild child was not killed: %v", waitErr)
			}
			status, ok := exit.Sys().(syscall.WaitStatus)
			if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
				t.Fatalf("rebuild child exit was not SIGKILL: %v", waitErr)
			}
			killed = state
			break poll
		}
		time.Sleep(2 * time.Millisecond)
	}
	if killed.Cursor == "" {
		t.Fatal("SIGKILL window never observed a committed rebuild cursor")
	}
	if killed.Processed >= killed.Total {
		t.Fatalf("killed rebuild had already processed every key: %+v", killed)
	}
	if killed.Repaired != killed.Processed {
		t.Fatalf("durable repaired count %d differs from committed progress %d", killed.Repaired, killed.Processed)
	}

	// First resume either needs the crashed owner marker cleared or, when the
	// kill landed between objects, continues directly.
	resume := &Command{}
	if err := resume.Init("rebuild", "-c", file, "--state-dir", stateDir); err != nil {
		t.Fatal(err)
	}
	resumeErr := resume.Run()
	if resumeErr != nil {
		statusCommand := &Command{}
		if err := statusCommand.Init("rebuild", "-c", file, "--state-dir", stateDir, "--status", "--json"); err != nil {
			t.Fatal(err)
		}
		stdout, statusErr := arrayRebuildRunWithStdout(t, statusCommand)
		if statusErr != nil {
			t.Fatalf("status after failed resume: %v", statusErr)
		}
		var summary struct {
			Status arrayRebuildStateFile `json:"status"`
		}
		if err := json.Unmarshal(stdout, &summary); err != nil {
			t.Fatalf("decode resume status %q: %v", stdout, err)
		}
		if summary.Status.State != "failed" || summary.Status.Processed != killed.Processed || summary.Status.Cursor != killed.Cursor {
			t.Fatalf("resume did not fail at the durable cursor: %+v", summary.Status)
		}
		staleKey, _, ok := strings.Cut(summary.Status.LastError, ": ")
		if !ok || staleKey == "" {
			t.Fatalf("failed resume did not name the stale object: %q", summary.Status.LastError)
		}
		inspect := &Command{}
		if err := inspect.Init("lock", "inspect", "-c", file, "--key", staleKey, "--json"); err != nil {
			t.Fatal(err)
		}
		inspectOut, inspectErr := arrayRebuildRunWithStdout(t, inspect)
		if inspectErr != nil {
			t.Fatalf("inspect crashed object lock %q: %v", staleKey, inspectErr)
		}
		var lock struct {
			Key         string `json:"key"`
			Fingerprint string `json:"fingerprint"`
		}
		if err := json.Unmarshal(inspectOut, &lock); err != nil {
			t.Fatalf("decode lock inspection %q: %v", inspectOut, err)
		}
		if lock.Key != staleKey || len(lock.Fingerprint) != 64 {
			t.Fatalf("unexpected crashed object lock: %+v", lock)
		}
		remove := &Command{}
		if err := remove.Init("lock", "remove", "-c", file, "--key", staleKey, "--fingerprint", lock.Fingerprint, "--yes", "--json"); err != nil {
			t.Fatal(err)
		}
		removeOut, removeErr := arrayRebuildRunWithStdout(t, remove)
		if removeErr != nil {
			t.Fatalf("remove crashed object lock %q: %v", staleKey, removeErr)
		}
		var removed struct {
			Removed bool `json:"removed"`
		}
		if err := json.Unmarshal(removeOut, &removed); err != nil || !removed.Removed {
			t.Fatalf("conditional lock removal did not report the marker removed: %s %v", removeOut, err)
		}
		resume = &Command{}
		if err := resume.Init("rebuild", "-c", file, "--state-dir", stateDir); err != nil {
			t.Fatal(err)
		}
		if err := resume.Run(); err != nil {
			t.Fatalf("rebuild after conditional lock cleanup: %v", err)
		}
	}

	final, err := arrayRebuildReadState(t, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	if final.State != "complete" || final.Processed != final.Total || final.Failed != 0 || final.LastError != "" {
		t.Fatalf("rebuild did not complete after SIGKILL: %+v", final)
	}
	if final.StartedAt != killed.StartedAt {
		t.Fatalf("resume replaced the original run identity: %q -> %q", killed.StartedAt, final.StartedAt)
	}
	redo := final.Total - killed.Processed
	if final.Repaired < redo || final.Repaired > redo+1 {
		t.Fatalf("resume redid %d objects, want at most one object beyond the %d uncommitted keys", final.Repaired, redo)
	}

	reopened, err := storage.Open(mount.Profile)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for key, payload := range payloads {
		reader, err := reopened.Backend.Get(ctx, key)
		if err != nil {
			t.Fatalf("%s after SIGKILL rebuild: %v", key, err)
		}
		got, readErr := io.ReadAll(reader)
		closeErr := reader.Close()
		if readErr != nil || closeErr != nil {
			t.Fatalf("%s read after SIGKILL rebuild: %v %v", key, readErr, closeErr)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("%s differs after SIGKILL rebuild", key)
		}
	}
}
