//go:build linux

package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

const startedRollbackTargetHookHelperEnv = "CPFS_STARTED_ROLLBACK_TARGET_HOOK_HELPER"

// startedRollbackTargetHookEvidence is append-only test evidence from one
// external Cancel/Wait helper invocation. The hook PID and start time make the
// teardown check resistant to ordinary PID reuse.
type startedRollbackTargetHookEvidence struct {
	FormatVersion         int    `json:"format_version"`
	Mode                  string `json:"mode"`
	HookPID               int    `json:"hook_pid"`
	HookStartTime         string `json:"hook_start_time"`
	TargetPID             int    `json:"target_pid"`
	TargetStartTime       string `json:"target_start_time"`
	TargetObservation     string `json:"target_observation"`
	MarkerPresent         bool   `json:"marker_present"`
	MarkerExitStatus      int    `json:"marker_exit_status"`
	StoppedMarkerSHA256   string `json:"stopped_marker_sha256,omitempty"`
	ObservedAt            string `json:"observed_at"`
	PostObservationHoldMS int64  `json:"post_observation_hold_ms"`
}

// TestStartedRollbackTargetHookHelperProcess is an external lifecycle helper
// owned by the product coordinator. Cancel verifies the exact target identity
// or its target-owned stopped evidence; Wait blocks until that exact process
// leaves /proc and then requires a clean stopped marker. A configured hold
// begins only after both observations, preserving crash windows without
// substituting a timer for target-exit evidence.
func TestStartedRollbackTargetHookHelperProcess(t *testing.T) {
	if os.Getenv(startedRollbackTargetHookHelperEnv) != "1" {
		t.Skip("started-rollback target lifecycle helper process")
	}
	args := startedRollbackArgsAfterDoubleDash(os.Args)
	if len(args) != 6 {
		t.Fatalf("started-rollback target lifecycle helper requires 6 arguments, got %d: %v", len(args), args)
	}
	mode := args[0]
	pid, err := strconv.Atoi(args[1])
	if err != nil || pid <= 1 {
		t.Fatalf("invalid target pid %q: %v", args[1], err)
	}
	hold, err := time.ParseDuration(args[5])
	if err != nil || hold < 0 {
		t.Fatalf("invalid post-observation hold %q: %v", args[5], err)
	}
	if err := runStartedRollbackTargetHook(mode, pid, args[2], args[3], args[4], hold); err != nil {
		t.Fatal(err)
	}
}

func startedRollbackArgsAfterDoubleDash(args []string) []string {
	for i, arg := range args {
		if arg == "--" {
			return append([]string(nil), args[i+1:]...)
		}
	}
	return nil
}

func startedRollbackTargetHookCommand(t *testing.T, node *metaFirstStartServingProcess, mode, markerPath, evidencePath string, hold time.Duration) []string {
	t.Helper()
	pid := node.processPID()
	if pid <= 1 {
		t.Fatalf("started-rollback %s hook target has no owned pid", mode)
	}
	startTime, err := metaRestartProcStartTime(pid)
	if err != nil {
		t.Fatalf("read started-rollback %s hook target start time for pid=%d: %v", mode, pid, err)
	}
	return startedRollbackTargetHookCommandForPID(t, pid, startTime, mode, markerPath, evidencePath, hold)
}

func startedRollbackTargetHookCommandForPID(t *testing.T, pid int, startTime, mode, markerPath, evidencePath string, hold time.Duration) []string {
	t.Helper()
	if pid <= 1 || startTime == "" {
		t.Fatalf("started-rollback %s hook target has invalid pid/start-time binding: %d %q", mode, pid, startTime)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return []string{
		executable,
		"-test.run=^TestStartedRollbackTargetHookHelperProcess$",
		"-test.count=1",
		"-test.timeout=90s",
		"--",
		mode,
		strconv.Itoa(pid),
		startTime,
		markerPath,
		evidencePath,
		hold.String(),
	}
}

func TestStartedRollbackTargetHookCancelObservesLiveTargetAndRepeats(t *testing.T) {
	t.Setenv(startedRollbackTargetHookHelperEnv, "1")
	command := exec.Command("/bin/sleep", "30")
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = command.Process.Kill()
		_ = command.Wait()
	})
	startTime, err := metaRestartProcStartTime(command.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "started-rollback-hook-unit-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	evidencePath := dir + "/cancel.jsonl"
	args := startedRollbackTargetHookCommandForPID(t, command.Process.Pid, startTime, "cancel", dir+"/missing-stopped.json", evidencePath, 0)
	for i := 0; i < 2; i++ {
		if err := runStartedRollbackCancel(context.Background(), args); err != nil {
			t.Fatalf("cancel %d of live target: %v", i+1, err)
		}
	}
	evidence := waitStartedRollbackTargetHookEvidence(t, evidencePath, "cancel", 2, time.Second)
	for _, record := range evidence {
		if record.TargetPID != command.Process.Pid || record.TargetStartTime != startTime || record.TargetObservation != "alive" || record.MarkerPresent {
			t.Fatalf("live cancel evidence lost exact target binding: %+v", record)
		}
	}
}

func runStartedRollbackTargetHook(mode string, targetPID int, targetStartTime, markerPath, evidencePath string, hold time.Duration) error {
	if !(mode == "cancel" || mode == "wait") {
		return fmt.Errorf("unsupported started-rollback target hook mode %q", mode)
	}
	if targetPID <= 1 || targetStartTime == "" || markerPath == "" || evidencePath == "" {
		return errors.New("started-rollback target hook requires pid, start time, marker and evidence paths")
	}
	observation := "alive"
	if mode == "wait" {
		if err := waitStartedRollbackProcExit(targetPID, targetStartTime, 60*time.Second); err != nil {
			return err
		}
		observation = "exited"
	} else {
		alive, err := startedRollbackProcMatches(targetPID, targetStartTime)
		if err != nil {
			return err
		}
		if !alive {
			observation = "exited"
		}
	}
	marker, raw, markerPresent, err := loadStartedRollbackCleanStoppedMarker(markerPath, mode == "wait", 10*time.Second)
	if err != nil {
		return err
	}
	if observation == "exited" && !markerPresent {
		return errors.New("started-rollback target exited without a target-owned clean stopped marker")
	}
	hookPID := os.Getpid()
	hookStartTime, err := metaRestartProcStartTime(hookPID)
	if err != nil {
		return fmt.Errorf("read started-rollback hook start time: %w", err)
	}
	record := startedRollbackTargetHookEvidence{
		FormatVersion: 1, Mode: mode, HookPID: hookPID, HookStartTime: hookStartTime,
		TargetPID: targetPID, TargetStartTime: targetStartTime, TargetObservation: observation,
		ObservedAt: time.Now().UTC().Format(time.RFC3339Nano), PostObservationHoldMS: hold.Milliseconds(),
	}
	if markerPresent {
		sum := sha256.Sum256(raw)
		record.MarkerPresent = true
		record.MarkerExitStatus = marker.ExitStatus
		record.StoppedMarkerSHA256 = hex.EncodeToString(sum[:])
	}
	if err := appendStartedRollbackTargetHookEvidence(evidencePath, record); err != nil {
		return err
	}
	if hold > 0 {
		time.Sleep(hold)
	}
	return nil
}

func waitStartedRollbackProcExit(pid int, startTime string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		alive, err := startedRollbackProcMatches(pid, startTime)
		if err != nil {
			return err
		}
		if !alive {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("started-rollback target pid=%d start=%s did not exit within %s", pid, startTime, timeout)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// startedRollbackProcMatches returns false for a missing, reused or zombie
// pid. The start-time comparison prevents treating a reused numeric pid as the
// original target; zombie state lets Wait observe exit before its parent reaps.
func startedRollbackProcMatches(pid int, startTime string) (bool, error) {
	state, actual, err := startedRollbackProcState(pid)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if actual != startTime || state == 'Z' || state == 'X' {
		return false, nil
	}
	return true, nil
}

func startedRollbackProcState(pid int) (byte, string, error) {
	body, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return 0, "", err
	}
	end := strings.LastIndexByte(string(body), ')')
	if end < 0 || end+2 >= len(body) {
		return 0, "", errors.New("malformed /proc stat")
	}
	fields := strings.Fields(string(body[end+2:]))
	if len(fields) <= 19 || len(fields[0]) != 1 {
		return 0, "", errors.New("short /proc stat")
	}
	return fields[0][0], fields[19], nil
}

func loadStartedRollbackCleanStoppedMarker(path string, wait bool, timeout time.Duration) (cm.HashiCorpTargetStopStoppedMarker, []byte, bool, error) {
	deadline := time.Now().Add(timeout)
	for {
		raw, err := os.ReadFile(path)
		if err == nil {
			marker, loadErr := cm.LoadHashiCorpTargetStopStoppedMarker(path)
			if loadErr != nil {
				return cm.HashiCorpTargetStopStoppedMarker{}, nil, false, fmt.Errorf("load target-owned stopped marker: %w", loadErr)
			}
			if marker.ExitStatus != 0 || marker.RunStatus != "returned" || marker.RunError != "" {
				return cm.HashiCorpTargetStopStoppedMarker{}, nil, false, errors.New("target-owned stopped marker is not a clean return")
			}
			return marker, raw, true, nil
		}
		if !errors.Is(err, os.ErrNotExist) || !wait || time.Now().After(deadline) {
			if errors.Is(err, os.ErrNotExist) {
				return cm.HashiCorpTargetStopStoppedMarker{}, nil, false, nil
			}
			return cm.HashiCorpTargetStopStoppedMarker{}, nil, false, fmt.Errorf("read target-owned stopped marker: %w", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func appendStartedRollbackTargetHookEvidence(path string, evidence startedRollbackTargetHookEvidence) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("open started-rollback target hook evidence: %w", err)
	}
	encoder := json.NewEncoder(file)
	if err := encoder.Encode(evidence); err != nil {
		_ = file.Close()
		return fmt.Errorf("append started-rollback target hook evidence: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sync started-rollback target hook evidence: %w", err)
	}
	return file.Close()
}

func loadStartedRollbackTargetHookEvidence(t *testing.T, path string) []startedRollbackTargetHookEvidence {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read started-rollback target hook evidence %s: %v", path, err)
	}
	evidence, err := decodeStartedRollbackTargetHookEvidence(raw)
	if err != nil {
		t.Fatalf("decode started-rollback target hook evidence %s: %v", path, err)
	}
	return evidence
}

func decodeStartedRollbackTargetHookEvidence(raw []byte) ([]startedRollbackTargetHookEvidence, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	var evidence []startedRollbackTargetHookEvidence
	for {
		var line startedRollbackTargetHookEvidence
		err := decoder.Decode(&line)
		if errors.Is(err, io.EOF) {
			return evidence, nil
		}
		if err != nil {
			return nil, err
		}
		evidence = append(evidence, line)
	}
}

func waitStartedRollbackTargetHookEvidence(t *testing.T, path, mode string, count int, timeout time.Duration) []startedRollbackTargetHookEvidence {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		_, err := os.Stat(path)
		if err == nil {
			raw, readErr := os.ReadFile(path)
			if readErr == nil {
				evidence, decodeErr := decodeStartedRollbackTargetHookEvidence(raw)
				if decodeErr == nil {
					observed := 0
					for _, line := range evidence {
						if line.Mode == mode {
							observed++
						}
					}
					if observed >= count {
						return evidence
					}
				} else {
					lastErr = decodeErr
				}
			} else {
				lastErr = readErr
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("observe started-rollback target hook evidence %s: %v", path, err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("started-rollback %s evidence %s did not reach %d entries within %s: %v", mode, path, count, timeout, lastErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func assertStartedRollbackTargetHookProcessesExited(t *testing.T, evidence []startedRollbackTargetHookEvidence) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for _, item := range evidence {
		for {
			alive, err := startedRollbackProcMatches(item.HookPID, item.HookStartTime)
			if err != nil {
				t.Fatalf("inspect started-rollback hook pid=%d: %v", item.HookPID, err)
			}
			if !alive {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("started-rollback %s hook pid=%d remained alive", item.Mode, item.HookPID)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}
