//go:build linux

package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

const mixedBatchCrashDir = "COMPACTFS_MIXED_BATCH_CRASH_DIRECTORY"
const mixedBatchCrashStage = "COMPACTFS_MIXED_BATCH_CRASH_STAGE"

type mixedBatchCrashCut struct {
	PID     int              `json:"pid"`
	Stage   string           `json:"stage"`
	Journal Status           `json:"journal"`
	Raft    raft.Status      `json:"raft"`
	Native  walOnlyTestValue `json:"native"`
}

// A real single-voter Node commits the original three-command batch. SIGKILL
// leaves its native/Authority prefix intact; a fresh Node.Start replays the
// Raft-decided tail through the ordinary native Apply+Sync implementation.
// This is not a multi-voter quorum or physical power-loss qualification.
func TestTransactBatchSIGKILLReopensCommittedNativeTail(t *testing.T) {
	for _, stage := range []string{"before-second-apply", "after-second-native-sync", "complete"} {
		t.Run(stage, func(t *testing.T) {
			directory := t.TempDir()
			executable, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			command := exec.Command(executable, "-test.run=^TestTransactBatchCrashHelper$", "-test.count=1", "-test.timeout=20s")
			command.Env = append(os.Environ(), mixedBatchCrashDir+"="+directory, mixedBatchCrashStage+"="+stage)
			var output bytes.Buffer
			command.Stdout, command.Stderr = &output, &output
			if err := command.Start(); err != nil {
				t.Fatal(err)
			}
			wait := make(chan error, 1)
			go func() { wait <- command.Wait() }()
			joined := false
			t.Cleanup(func() {
				if !joined {
					_ = command.Process.Kill()
					<-wait
				}
			})
			var cut mixedBatchCrashCut
			deadline := time.NewTimer(10 * time.Second)
			defer deadline.Stop()
			tick := time.NewTicker(time.Millisecond)
			defer tick.Stop()
			for cut.PID == 0 {
				data, readErr := os.ReadFile(filepath.Join(directory, "boundary.json"))
				if readErr == nil {
					if err := json.Unmarshal(data, &cut); err != nil {
						t.Fatal(err)
					}
				} else if !errors.Is(readErr, os.ErrNotExist) {
					t.Fatal(readErr)
				}
				if cut.PID != 0 {
					break
				}
				select {
				case err := <-wait:
					joined = true
					t.Fatalf("child exited before boundary: %v %s", err, output.String())
				case <-deadline.C:
					t.Fatalf("child did not reach boundary: %s", output.String())
				case <-tick.C:
				}
			}
			if cut.PID != command.Process.Pid || cut.Stage != stage || cut.Raft.Last != cut.Raft.Commit || cut.Raft.Commit < 3 {
				t.Fatalf("wrong owned committed boundary: %+v", cut)
			}
			if err := command.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			err = <-wait
			joined = true
			var exit *exec.ExitError
			if !errors.As(err, &exit) {
				t.Fatalf("child was not killed: %v", err)
			}
			status, ok := exit.Sys().(syscall.WaitStatus)
			if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
				t.Fatalf("wrong exit: %v", exit.Sys())
			}
			t.Logf("SIGKILL_CUT %+v", cut)
			wantApplied, wantLast, wantNative := uint64(1), uint64(2), uint64(1)
			if stage == "after-second-native-sync" {
				wantNative = 2
			}
			if stage == "complete" {
				wantApplied, wantLast, wantNative = 3, 3, 3
			}
			if cut.Journal.Applied != wantApplied || cut.Journal.Last != wantLast || cut.Native.Sequence != wantNative {
				t.Fatalf("wrong native prefix: %+v", cut)
			}
			// Inspect the cold Authority DB before Open can alter runtime state.
			db, err := bolt.Open(filepath.Join(directory, "authority", filename), 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			var cold Status
			err = db.View(func(tx *bolt.Tx) error { return json.Unmarshal(tx.Bucket(stateBucket).Get(stateKey), &cold) })
			closeErr := db.Close()
			if err != nil || closeErr != nil {
				t.Fatalf("cold read: %v close %v", err, closeErr)
			}
			if cold.Last != wantLast || cold.Committed != wantLast || cold.Applied != wantApplied || cold.Pending != (wantLast != wantApplied) || cold.DomainApplied["native"] != wantApplied {
				t.Fatalf("cold durable prefix changed: %+v", cold)
			}
			a := openApplyTestAuthority(t, filepath.Join(directory, "authority"))
			n := openMixedBatchNative(t, filepath.Join(directory, "native.db"))
			t.Cleanup(func() { _ = a.Close() })
			registerMixedBatchNative(t, a, n)
			startMixedBatch(t, a)
			s := a.journalStatus()
			value, err := n.state()
			if err != nil || s.Last != 3 || s.Committed != 3 || s.Applied != 3 || s.Pending || s.DomainApplied["native"] != 3 || value.Sequence != 3 {
				t.Fatalf("Node.Start did not replay original tail: journal=%+v native=%+v err=%v", s, value, err)
			}
			previous := ""
			for i, planned := range mixedBatchCommands(t, 1, "native", "native", "native") {
				entry, err := a.getEntry(uint64(i + 1))
				if err != nil {
					t.Fatal(err)
				}
				if entry.Domain != planned.Domain || !bytes.Equal(entry.Payload, planned.Payload) || entry.Previous != previous || entry.Hash != entryHash(entry) || entry.Decision != "commit" {
					t.Fatalf("replay changed original command: %+v", entry)
				}
				previous = entry.Hash
			}
		})
	}
}

func TestTransactBatchCrashHelper(t *testing.T) {
	directory, stage := os.Getenv(mixedBatchCrashDir), os.Getenv(mixedBatchCrashStage)
	if directory == "" {
		return
	}
	a := openApplyTestAuthority(t, filepath.Join(directory, "authority"))
	n := openMixedBatchNative(t, filepath.Join(directory, "native.db"))
	t.Cleanup(func() { _ = a.Close() })
	boundary := func() {
		value, err := n.state()
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(mixedBatchCrashCut{PID: os.Getpid(), Stage: stage, Journal: a.journalStatus(), Raft: a.RaftStatus(), Native: value})
		if err != nil {
			t.Fatal(err)
		}
		marker := filepath.Join(directory, "boundary.json")
		if err := os.WriteFile(marker+".tmp", data, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(marker+".tmp", marker); err != nil {
			t.Fatal(err)
		}
		<-make(chan struct{})
	}
	if stage == "before-second-apply" {
		n.before = func(seq uint64) {
			if seq == 2 {
				boundary()
			}
		}
	}
	if stage == "after-second-native-sync" {
		n.afterSync = func(seq uint64) {
			if seq == 2 {
				boundary()
			}
		}
	}
	registerMixedBatchNative(t, a, n)
	startMixedBatch(t, a)
	results, err := a.TransactBatch(context.Background(), func(_ context.Context, seq uint64) ([]DomainPayload, error) {
		return mixedBatchCommands(t, seq, "native", "native", "native"), nil
	})
	if err != nil || len(results) != 3 {
		t.Fatalf("batch did not complete: %v %v", results, err)
	}
	if stage != "complete" {
		t.Fatal("required native boundary was skipped")
	}
	boundary()
}
