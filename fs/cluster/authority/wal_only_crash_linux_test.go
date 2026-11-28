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

	"github.com/lfhy/compactfs/utils"
	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

const (
	walOnlyCrashEngineEnv = "COMPACTFS_WAL_ONLY_CRASH_ENGINE"
	walOnlyCrashStageEnv  = "COMPACTFS_WAL_ONLY_CRASH_STAGE"
	walOnlyCrashDirEnv    = "COMPACTFS_WAL_ONLY_CRASH_DIRECTORY"
)

type walOnlyCrashObservation struct {
	Engine                string  `json:"engine"`
	Stage                 string  `json:"stage"`
	PID                   int     `json:"pid"`
	RAMJournal            Status  `json:"ram_journal"`
	RAMDomainSequence     uint64  `json:"ram_domain_sequence"`
	LocalFSMApplyReturned bool    `json:"local_fsm_apply_returned"`
	Entry                 Entry   `json:"entry"`
	Entries               []Entry `json:"entries,omitempty"`
}

func walOnlyCrashConfig(t *testing.T, directory, engine string) Config {
	t.Helper()
	if engine == "hashicorp" {
		return hashicorpMarkerConfig(t, directory)
	}
	return Config{
		Directory: directory, ClusterID: "wal-only-crash", NodeID: "node-a", PeerNodeID: "node-b",
		Incarnation: "wal-only-generation", Epoch: 1, Role: Leader, Weighted: true,
		Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1,
	}
}

// This test kills a real subprocess at Authority's local bbolt/RAM boundary.
// It calls the committed weighted/HashiCorp FSM entrypoints directly, without
// running a consensus cluster or a writer RPC. The final stage proves only that
// the local FSM Apply returned successfully. The RAM fixture is rebuilt by the
// public ReplayDomain API; it is not a native DB, physical power-loss test, or a
// writerlease/three-node quorum qualification.
func TestWALOnlyJournalSIGKILLRebuildsRAMFromDurableCut(t *testing.T) {
	for _, engine := range []string{"weighted", "hashicorp", "weighted-batch"} {
		for _, stage := range []string{"before-commit", "after-commit-before-publish", "local-apply-return"} {
			t.Run(engine+"/"+stage, func(t *testing.T) {
				directory := filepath.Join(t.TempDir(), "authority")
				executable, err := os.Executable()
				if err != nil {
					t.Fatal(err)
				}
				command := exec.Command(executable, "-test.run=^TestWALOnlyJournalCrashHelper$", "-test.count=1", "-test.timeout=20s")
				command.Env = append(os.Environ(), walOnlyCrashEngineEnv+"="+engine, walOnlyCrashStageEnv+"="+stage, walOnlyCrashDirEnv+"="+directory)
				var output bytes.Buffer
				command.Stdout, command.Stderr = &output, &output
				if err = command.Start(); err != nil {
					t.Fatal(err)
				}
				wait := make(chan error, 1)
				go func() { wait <- command.Wait() }()
				waited := false
				t.Cleanup(func() {
					if !waited {
						_ = command.Process.Kill()
						<-wait
					}
				})
				marker := filepath.Join(directory, "crash-boundary.json")
				deadline := time.NewTimer(10 * time.Second)
				defer deadline.Stop()
				tick := time.NewTicker(5 * time.Millisecond)
				defer tick.Stop()
				var observation walOnlyCrashObservation
			waitForMarker:
				for {
					data, readErr := os.ReadFile(marker)
					if readErr == nil {
						if err = json.Unmarshal(data, &observation); err == nil {
							break waitForMarker
						}
					} else if !errors.Is(readErr, os.ErrNotExist) {
						t.Fatal(readErr)
					}
					select {
					case err = <-wait:
						waited = true
						t.Fatalf("helper exited before %s: err=%v output=%s", stage, err, output.String())
					case <-deadline.C:
						t.Fatalf("helper did not reach %s", stage)
					case <-tick.C:
					}
				}
				if observation.PID != command.Process.Pid || observation.Engine != engine || observation.Stage != stage {
					t.Fatalf("wrong child boundary: %+v", observation)
				}
				if err = command.Process.Kill(); err != nil {
					t.Fatal(err)
				}
				err = <-wait
				waited = true
				var exit *exec.ExitError
				if !errors.As(err, &exit) {
					t.Fatalf("helper did not die by SIGKILL: %v output=%s", err, output.String())
				}
				status, ok := exit.Sys().(syscall.WaitStatus)
				if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
					t.Fatalf("unexpected child wait status: %v", exit.Sys())
				}
				want := uint64(1)
				if engine == "weighted-batch" {
					want = 3
				}
				fullCut := want
				if stage == "before-commit" {
					want = 0
				}
				if stage == "local-apply-return" {
					if !observation.LocalFSMApplyReturned || observation.RAMDomainSequence != fullCut || observation.RAMJournal.Applied != fullCut {
						t.Fatalf("local Apply completion missing: %+v", observation)
					}
				} else if observation.LocalFSMApplyReturned || observation.RAMDomainSequence != 0 || observation.RAMJournal.Applied != 0 {
					t.Fatalf("RAM published before requested boundary: %+v", observation)
				}
				entry := observation.Entry
				if entry.Sequence != fullCut || entry.Hash != entryHash(entry) {
					t.Fatal("helper entry hash is invalid")
				}
				entries := observation.Entries
				if engine != "weighted-batch" {
					entries = []Entry{entry}
				}
				if uint64(len(entries)) != fullCut {
					t.Fatal("helper did not retain the complete original range")
				}
				previous := ""
				for i, e := range entries {
					if e.Sequence != uint64(i)+1 || e.Previous != previous || e.Hash != entryHash(e) {
						t.Fatal("invalid original helper hash chain")
					}
					previous = e.Hash
				}
				// Inspect bytes before Open performs its normal restart-state write.
				db, err := bolt.Open(filepath.Join(directory, filename), 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
				if err != nil {
					t.Fatal(err)
				}
				err = db.View(func(tx *bolt.Tx) error {
					var persisted Status
					if err := json.Unmarshal(tx.Bucket(stateBucket).Get(stateKey), &persisted); err != nil {
						return err
					}
					if persisted.Last != want || persisted.Committed != want || persisted.Applied != want || persisted.Pending || persisted.DomainApplied[entry.Domain] != want {
						t.Fatalf("non-atomic cold journal cut: %+v", persisted)
					}
					for _, e := range entries {
						raw := tx.Bucket(entriesBucket).Get(seqKey(e.Sequence))
						if want == 0 {
							if raw != nil {
								t.Fatal("uncommitted transaction survived kill")
							}
						} else {
							e.Decision = "commit"
							canonical, _ := json.Marshal(e)
							if !bytes.Equal(raw, canonical) || persisted.HeadHash != entry.Hash {
								t.Fatal("durable canonical entry/hash lost after kill")
							}
						}
					}
					watermark := tx.Bucket(fsmBucket).Get([]byte(raftFSMWatermarkKey))
					if engine == "hashicorp" && want == 1 {
						var wm raftFSMWatermark
						if err := json.Unmarshal(watermark, &wm); err != nil {
							return err
						}
						if wm.Sequence != 1 || wm.Index != 11 || wm.HeadHash != entry.Hash {
							t.Fatalf("FSM watermark not atomic: %+v", wm)
						}
					} else if len(watermark) != 0 {
						t.Fatal("unexpected FSM watermark before commit or in weighted callback")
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
				// Every reopen starts with a fresh RAM domain and replays unchanged
				// old-format journal bytes. Repeating the reopen detects reliance on
				// a surviving process-local cache after the first recovery.
				for reopen := 0; reopen < 2; reopen++ {
					a, err := Open(walOnlyCrashConfig(t, directory, engine))
					if err != nil {
						t.Fatal(err)
					}
					d := &walOnlyTestDomain{}
					if err = a.RegisterWALOnly("wal-memory", d.apply, d.stage); err != nil {
						_ = a.Close()
						t.Fatal(err)
					}
					if err = a.ReplayDomain(context.Background(), "wal-memory"); err != nil {
						_ = a.Close()
						t.Fatal(err)
					}
					if d.state().Sequence != want || d.applyCalls.Load() != want || d.stages.Load() != 0 || a.journalStatus().Applied != want {
						_ = a.Close()
						t.Fatalf("WAL did not rebuild full RAM cut: reopen=%d state=%+v calls=%d stages=%d", reopen, d.state(), d.applyCalls.Load(), d.stages.Load())
					}
					if want > 0 {
						expected, decodeErr := walOnlyDecode(want, entry.Payload)
						if decodeErr != nil || d.state() != expected {
							_ = a.Close()
							t.Fatalf("reconstructed wrong payload: %+v err=%v", d.state(), decodeErr)
						}
					}
					if err = a.Close(); err != nil {
						t.Fatal(err)
					}
				}
			})
		}
	}
}

func TestWALOnlyJournalCrashHelper(t *testing.T) {
	engine, stage, directory := os.Getenv(walOnlyCrashEngineEnv), os.Getenv(walOnlyCrashStageEnv), os.Getenv(walOnlyCrashDirEnv)
	if engine == "" || stage == "" || directory == "" {
		t.Skip("subprocess helper")
	}
	if engine != "weighted" && engine != "hashicorp" && engine != "weighted-batch" {
		t.Fatal("unknown crash engine")
	}
	a, err := Open(walOnlyCrashConfig(t, directory, engine))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	d := &walOnlyTestDomain{}
	if engine == "weighted-batch" {
		err = a.RegisterWALOnlyBatch("wal-memory", d.apply, d.stage, walBatchStage(d))
	} else {
		err = a.RegisterWALOnly("wal-memory", d.apply, d.stage)
	}
	if err != nil {
		t.Fatal(err)
	}
	entry := walOnlyEntry(t, a, "survives-real-SIGKILL")
	var entries []Entry
	var commands []raft.Entry
	if engine == "weighted-batch" {
		entries, commands = walBatchEntries(t, a, 3)
		entry = entries[len(entries)-1]
	}
	stop := func(localReturned bool) {
		observation := walOnlyCrashObservation{Engine: engine, Stage: stage, PID: os.Getpid(), RAMJournal: a.journalStatus(), RAMDomainSequence: d.state().Sequence, LocalFSMApplyReturned: localReturned, Entry: entry, Entries: entries}
		data, err := json.Marshal(observation)
		if err != nil {
			t.Fatal(err)
		}
		f, err := os.OpenFile(filepath.Join(directory, "crash-boundary.json"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.Write(data); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err = f.Sync(); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err = f.Close(); err != nil {
			t.Fatal(err)
		}
		if err = utils.SyncDir(directory); err != nil {
			t.Fatal(err)
		}
		for {
			time.Sleep(time.Second)
		}
	}
	switch stage {
	case "before-commit":
		a.walOnlyCommitBefore = func() error { stop(false); return nil }
	case "after-commit-before-publish":
		a.walOnlyCommitAfter = func() { stop(false) }
	case "local-apply-return":
	default:
		t.Fatal("unknown crash stage")
	}
	if engine == "weighted-batch" {
		var n int
		n, err = a.applyWeightedBatch(context.Background(), commands)
		if err == nil && n != len(commands) {
			t.Fatal("batch did not finish every original command")
		}
	} else {
		err = walOnlyApply(t, a, engine, context.Background(), entry)
	}
	if err != nil {
		t.Fatal(err)
	}
	if stage != "local-apply-return" {
		t.Fatal("crash hook did not run")
	}
	stop(true)
}
