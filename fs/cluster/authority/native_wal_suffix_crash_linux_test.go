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

const nativeWALCrashRoot = "COMPACTFS_NATIVE_WAL_CRASH_ROOT"
const nativeWALCrashStage = "COMPACTFS_NATIVE_WAL_CRASH_STAGE"
const nativeWALCrashMode = "COMPACTFS_NATIVE_WAL_CRASH_MODE"

type nativeWALCrashEvidence struct {
	PID         int
	Stage       string
	Status      Status
	Native      nativeRangeState
	WALSequence uint64
	Entries     []Entry
	Commands    []raft.Entry
}

// This is a real SIGKILL/cold-file regression at local committed-FSM edges.
// The child does not run a Raft cluster: replay of its exact original committed
// input is tested separately from the three-voter Files integration. No power
// loss, distributed failover or cross-host qualification is implied.
func TestNativeWALSuffixSIGKILLColdReplay(t *testing.T) {
	for _, mode := range []string{"scalar", "deferred"} {
		for _, stage := range []string{"before-native", "after-native-sync", "before-completion", "after-completion-before-publish", "apply-return"} {
			t.Run(mode+"/"+stage, func(t *testing.T) {
				root := t.TempDir()
				executable, err := os.Executable()
				if err != nil {
					t.Fatal(err)
				}
				cmd := exec.Command(executable, "-test.run=^TestNativeWALSuffixCrashHelper$", "-test.count=1", "-test.timeout=30s")
				cmd.Env = append(os.Environ(), nativeWALCrashRoot+"="+root, nativeWALCrashStage+"="+stage, nativeWALCrashMode+"="+mode)
				var output bytes.Buffer
				cmd.Stdout = &output
				cmd.Stderr = &output
				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}
				wait := make(chan error, 1)
				go func() { wait <- cmd.Wait() }()
				waited := false
				t.Cleanup(func() {
					if !waited {
						_ = cmd.Process.Kill()
						<-wait
					}
				})
				var evidence nativeWALCrashEvidence
				deadline := time.NewTimer(15 * time.Second)
				defer deadline.Stop()
				tick := time.NewTicker(5 * time.Millisecond)
				defer tick.Stop()
				for {
					data, readErr := os.ReadFile(filepath.Join(root, "boundary.json"))
					if readErr == nil && json.Unmarshal(data, &evidence) == nil {
						break
					}
					if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
						t.Fatal(readErr)
					}
					select {
					case err := <-wait:
						waited = true
						t.Fatalf("helper exited before %s: %v %s", stage, err, output.String())
					case <-deadline.C:
						t.Fatalf("helper timeout at %s", stage)
					case <-tick.C:
					}
				}
				if evidence.PID != cmd.Process.Pid || evidence.Stage != stage || len(evidence.Entries) != 9 || len(evidence.Commands) != 9 {
					t.Fatalf("wrong owned-child evidence: %+v", evidence)
				}
				if err := cmd.Process.Kill(); err != nil {
					t.Fatal(err)
				}
				err = <-wait
				waited = true
				var exit *exec.ExitError
				if !errors.As(err, &exit) {
					t.Fatalf("child did not exit by SIGKILL: %v %s", err, output.String())
				}
				status, ok := exit.Sys().(syscall.WaitStatus)
				if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
					t.Fatalf("wrong wait status: %v", exit.Sys())
				}
				if bytes.Contains(output.Bytes(), []byte("WARNING: DATA RACE")) {
					t.Fatalf("race before kill: %s", output.String())
				}
				previous := ""
				for i, entry := range evidence.Entries {
					if entry.Sequence != uint64(i+1) || entry.Previous != previous || entry.Hash != entryHash(entry) {
						t.Fatal("original input hash chain changed")
					}
					decoded, err := DecodeCommand(evidence.Commands[i].Data, 1<<20)
					if err != nil || decoded.Hash != entry.Hash {
						t.Fatalf("raw original command mismatch: %v", err)
					}
					previous = entry.Hash
				}
				complete := stage == "after-completion-before-publish" || stage == "apply-return"
				wantLast, wantApplied := uint64(1), uint64(0)
				if complete {
					wantLast, wantApplied = 9, 9
				} else if mode == "deferred" {
					// The deferred kernel leaves the previous applied cut untouched
					// until its single final journal transaction commits. Restart
					// therefore replays the exact original Raft-decided commands.
					wantLast, wantApplied = 0, 0
				}
				db, err := bolt.Open(filepath.Join(root, "authority", filename), 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
				if err != nil {
					t.Fatal(err)
				}
				err = db.View(func(tx *bolt.Tx) error {
					var state Status
					if err := json.Unmarshal(tx.Bucket(stateBucket).Get(stateKey), &state); err != nil {
						return err
					}
					wantPending := !complete && mode == "scalar"
					if state.Last != wantLast || state.Committed != wantLast || state.Applied != wantApplied || state.Pending != wantPending {
						t.Fatalf("cold %s cut=%+v", stage, state)
					}
					for i, entry := range evidence.Entries {
						raw := tx.Bucket(entriesBucket).Get(seqKey(entry.Sequence))
						if uint64(i+1) > wantLast {
							if raw != nil {
								t.Fatal("uncommitted suffix survived")
							}
							continue
						}
						entry.Decision = "commit"
						canonical, _ := json.Marshal(entry)
						if !bytes.Equal(raw, canonical) {
							t.Fatal("cold original journal bytes changed")
						}
					}
					return nil
				})
				closeErr := db.Close()
				if err != nil {
					t.Fatal(err)
				}
				if closeErr != nil {
					t.Fatal(closeErr)
				}
				if stage == "apply-return" {
					if evidence.Status.Applied != 9 || evidence.WALSequence != 9 {
						t.Fatal("Apply returned before RAM publication")
					}
				} else if mode == "deferred" && stage == "after-completion-before-publish" {
					if evidence.Status.Applied != 9 || evidence.WALSequence != 0 {
						t.Fatal("deferred durable cut or staged WAL publication crossed the requested edge")
					}
				} else if evidence.Status.Applied != 0 || evidence.WALSequence != 0 {
					t.Fatal("RAM published before requested edge")
				}
				for reopen := 0; reopen < 2; reopen++ {
					a := openApplyTestAuthority(t, filepath.Join(root, "authority"))
					native := openNativeRangeDomain(t, filepath.Join(root, "native.db"))
					wal := &walOnlyTestDomain{}
					if err := a.Register("namespace", native.apply); err != nil {
						t.Fatal(err)
					}
					if err := a.RegisterWALOnlyBatch("wal-memory", wal.apply, wal.stage, walBatchStage(wal)); err != nil {
						t.Fatal(err)
					}
					if err := a.RegisterNativeWALSuffix("namespace", "wal-memory"); err != nil {
						t.Fatal(err)
					}
					if mode == "deferred" {
						enableDeferredNativeWAL(t, a)
					}
					coldNative, err := native.state()
					if err != nil {
						t.Fatal(err)
					}
					if reopen == 0 {
						wantNative := uint64(1)
						if stage == "before-native" {
							wantNative = 0
						}
						if coldNative.Sequence != wantNative || coldNative.Count != wantNative {
							t.Fatalf("cold native=%+v want=%d", coldNative, wantNative)
						}
					}
					if err := a.ReplayDomain(context.Background(), "wal-memory"); err != nil {
						t.Fatal(err)
					}
					wantWAL := uint64(0)
					if complete || reopen > 0 {
						wantWAL = 9
					}
					if wal.state().Sequence != wantWAL || wal.stages.Load() != 0 {
						t.Fatalf("fresh WAL journal reconstruction=%+v stages=%d", wal.state(), wal.stages.Load())
					}
					if n, err := a.applyWeightedBatch(context.Background(), evidence.Commands); err != nil || n != 9 {
						t.Fatalf("original committed replay prefix=%d err=%v", n, err)
					}
					state, err := native.state()
					if err != nil || state.Count != 1 || state.Sequence != 1 || wal.state().Sequence != 9 || a.journalStatus().Applied != 9 || a.journalStatus().Pending {
						t.Fatalf("replayed native=%+v WAL=%+v status=%+v err=%v", state, wal.state(), a.journalStatus(), err)
					}
					assertNativeWALOriginal(t, a, evidence.Entries)
					if err := a.Close(); err != nil {
						t.Fatal(err)
					}
					if err := native.db.Close(); err != nil {
						t.Fatal(err)
					}
				}
			})
		}
	}
}

func TestNativeWALSuffixCrashHelper(t *testing.T) {
	root, stage, mode := os.Getenv(nativeWALCrashRoot), os.Getenv(nativeWALCrashStage), os.Getenv(nativeWALCrashMode)
	if root == "" || stage == "" || mode == "" {
		t.Skip("owned subprocess helper")
	}
	a := openApplyTestAuthority(t, filepath.Join(root, "authority"))
	native := openNativeRangeDomain(t, filepath.Join(root, "native.db"))
	wal := &walOnlyTestDomain{}
	if err := a.Register("namespace", native.apply); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWALOnlyBatch("wal-memory", wal.apply, wal.stage, walBatchStage(wal)); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterNativeWALSuffix("namespace", "wal-memory"); err != nil {
		t.Fatal(err)
	}
	switch mode {
	case "scalar":
	case "deferred":
		enableDeferredNativeWAL(t, a)
	default:
		t.Fatalf("unknown child mode %q", mode)
	}
	entries, commands := nativeRangeCommands(t, a, nativeWALDomains(8)...)
	boundary := func() {
		state, err := native.state()
		if err != nil {
			t.Fatal(err)
		}
		evidence := nativeWALCrashEvidence{PID: os.Getpid(), Stage: stage, Status: a.journalStatus(), Native: state, WALSequence: wal.state().Sequence, Entries: entries, Commands: commands}
		data, err := json.Marshal(evidence)
		if err != nil {
			t.Fatal(err)
		}
		file, err := os.OpenFile(filepath.Join(root, "boundary.json"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := file.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		for {
			time.Sleep(time.Hour)
		}
	}
	switch stage {
	case "before-native":
		native.before = func(uint64) { boundary() }
	case "after-native-sync":
		native.afterSync = func(uint64) { boundary() }
	case "before-completion":
		a.walOnlyCommitBefore = func() error { boundary(); return nil }
	case "after-completion-before-publish":
		a.walOnlyCommitAfter = boundary
	case "apply-return":
	default:
		t.Fatal("unknown child boundary")
	}
	if n, err := a.applyWeightedBatch(context.Background(), commands); err != nil || n != 9 {
		t.Fatalf("local Apply prefix=%d err=%v", n, err)
	}
	if stage == "apply-return" {
		boundary()
	}
	t.Fatal("owned child failed to reach boundary")
}
