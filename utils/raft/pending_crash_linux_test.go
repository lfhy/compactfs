//go:build linux

package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync"
	"syscall"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

const (
	pendingCrashModeEnv = "CPFS_RAFT_PENDING_CRASH_MODE"
	pendingCrashRootEnv = "CPFS_RAFT_PENDING_CRASH_ROOT"
	pendingCrashPayload = "pending-atomic-command-before-process-kill"
)

type pendingCrashEvidence struct {
	Stage       string            `json:"stage"`
	Before      Status            `json:"before"`
	Index       uint64            `json:"index"`
	Baseline    map[uint64]string `json:"baseline"`
	DurableACKs []string          `json:"durable_acks"`
	Proof       ProposalProof     `json:"proof"`
}

func pendingCrashConfig(directory, id string, bootstrap bool, apply func(context.Context, uint64, uint64, []byte) error) Config {
	// All voters are eligible for the remote-first pending lane.
	// Reopened nodes retain an hour-long timer so assertions inspect the exact
	// killed prefix, without a recovery election appending an unrelated noop.
	return Config{
		Directory: directory, ClusterID: "pending-crash", NodeID: id, Bootstrap: bootstrap,
		Members: []Member{{ID: "a", Weight: 1, Priority: 100}, {ID: "b", Weight: 1, Priority: 1}, {ID: "c", Weight: 1, Priority: 1}},
		Apply:   apply, ElectionTimeout: time.Hour, HeartbeatInterval: time.Minute, RPCTimeout: time.Second,
		Call: func(context.Context, string, Request) (Response, error) {
			return Response{}, errors.New("crash recovery peer is offline")
		},
	}
}

// The subprocess owns three separate real WALs and invokes the real Handle
// protocol. Its transport is in-process; SIGKILL covers local process-crash
// atomicity only, not cross-process transport or physical power loss.
func TestWeightedRaftPendingCrashHelper(t *testing.T) {
	mode := os.Getenv(pendingCrashModeEnv)
	if mode == "" {
		t.Skip("pending proposal crash subprocess")
	}
	root := os.Getenv(pendingCrashRootEnv)
	if root == "" {
		t.Fatal("missing owned pending crash root")
	}
	nodes := make(map[string]*Node)
	var ackMu sync.Mutex
	acks := make(map[string]bool)
	for _, id := range []string{"a", "b", "c"} {
		id := id
		machine := &weightedTestMachine{data: map[uint64]string{}}
		cfg := pendingCrashConfig(filepath.Join(root, id), id, true, machine.apply)
		cfg.Call = func(ctx context.Context, peer string, q Request) (Response, error) {
			response, err := nodes[peer].Handle(ctx, id, q)
			if id == "a" && err == nil && response.Success && response.VotingReady && response.Term == q.Term {
				for _, e := range q.Entries {
					if string(e.Data) == pendingCrashPayload && response.MatchIndex == e.Index {
						ackMu.Lock()
						acks[peer] = true
						ackMu.Unlock()
					}
				}
			}
			return response, err
		}
		node, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = node
	}
	for _, id := range []string{"a", "b", "c"} {
		if err := nodes[id].Start(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	leader := nodes["a"]
	leader.campaign()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if s := leader.Status(); s.Role != "leader" {
		t.Fatalf("actual three-voter election did not choose a: %+v", s)
	}
	baseline := make(map[uint64]string)
	for _, payload := range []string{"confirmed-before-kill-one", "confirmed-before-kill-two"} {
		proof, err := leader.ProposeInTermProof(ctx, leader.Status().Term, []byte(payload))
		if err != nil {
			t.Fatal(err)
		}
		baseline[proof.Index] = payload
	}
	before := leader.Status()
	if before.Last != before.Commit || before.Applied != before.Commit || !before.Ready {
		t.Fatalf("crash fixture is not an eligible stable prefix: %+v", before)
	}
	evidence := pendingCrashEvidence{Before: before, Index: before.Last + 1, Baseline: baseline}
	crash := func(stage string, proof ProposalProof) {
		evidence.Stage, evidence.Proof = stage, proof
		ackMu.Lock()
		for _, id := range []string{"b", "c"} {
			if acks[id] {
				evidence.DurableACKs = append(evidence.DurableACKs, id)
			}
		}
		ackMu.Unlock()
		if len(evidence.DurableACKs) == 0 {
			t.Fatal("pending transaction reached without any real durable remote ACK")
		}
		encoded, err := json.Marshal(evidence)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "crash-evidence.json"), encoded, 0600); err != nil {
			t.Fatal(err)
		}
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		t.Fatal("SIGKILL did not terminate pending crash subprocess")
	}
	leader.mu.Lock()
	switch mode {
	case "before-commit":
		leader.pendingCommitBefore = func() error {
			crash(mode, ProposalProof{})
			return errors.New("survived before-commit SIGKILL")
		}
	case "after-commit":
		leader.pendingCommitAfter = func() { crash(mode, ProposalProof{}) }
	case "after-ack":
	default:
		leader.mu.Unlock()
		t.Fatalf("unknown pending crash mode %q", mode)
	}
	leader.mu.Unlock()
	proof, err := leader.ProposeInTermProof(ctx, before.Term, []byte(pendingCrashPayload))
	if err != nil {
		t.Fatalf("pending proposal failed before requested crash boundary: %v", err)
	}
	if mode != "after-ack" {
		t.Fatalf("pending proposal did not execute its %s transaction hook", mode)
	}
	if proof.Index != evidence.Index || proof.Applied < proof.Index || proof.Term != before.Term || proof.Role != "leader" || !proof.Ready {
		t.Fatalf("incomplete acknowledged pending proposal: %+v", proof)
	}
	crash(mode, proof)
}

type pendingCrashDisk struct {
	hard    weightedHardState
	entries []Entry
}

func pendingCrashReadDisk(t *testing.T, directory string) pendingCrashDisk {
	t.Helper()
	db, err := bolt.Open(filepath.Join(directory, "weighted-raft.db"), 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	var disk pendingCrashDisk
	err = db.View(func(tx *bolt.Tx) error {
		if err := json.Unmarshal(tx.Bucket(weightedStateBucket).Get([]byte("hard")), &disk.hard); err != nil {
			return err
		}
		if disk.hard.Checksum != weightedHardChecksum(disk.hard) {
			return errors.New("crashed hard state checksum mismatch")
		}
		return tx.Bucket(weightedLogBucket).ForEach(func(k, v []byte) error {
			var e Entry
			if err := json.Unmarshal(v, &e); err != nil {
				return err
			}
			if e.Index != uint64(len(disk.entries)+1) || e.Checksum != weightedEntryChecksum(e) || e.Term > disk.hard.Term {
				return fmt.Errorf("invalid crashed log prefix at %d", e.Index)
			}
			disk.entries = append(disk.entries, e)
			return nil
		})
	})
	closeErr := db.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("inspect crashed WAL without Open: read=%v close=%v", err, closeErr)
	}
	return disk
}

func pendingCrashRun(t *testing.T, mode string) (string, pendingCrashEvidence) {
	t.Helper()
	root := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestWeightedRaftPendingCrashHelper$", "-test.count=1")
	cmd.Env = append(os.Environ(), pendingCrashModeEnv+"="+mode, pendingCrashRootEnv+"="+root)
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("pending crash subprocess timeout: %v\n%s", ctx.Err(), output)
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("pending crash subprocess did not exit by SIGKILL: %v\n%s", err, output)
	}
	status, ok := exit.ProcessState.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("pending crash subprocess exited without requested SIGKILL: %v\n%s", exit.ProcessState, output)
	}
	raw, err := os.ReadFile(filepath.Join(root, "crash-evidence.json"))
	if err != nil {
		t.Fatalf("subprocess never reached real transaction/ack boundary: %v\n%s", err, output)
	}
	var evidence pendingCrashEvidence
	if err := json.Unmarshal(raw, &evidence); err != nil {
		t.Fatal(err)
	}
	if evidence.Stage != mode || evidence.Index != evidence.Before.Last+1 || len(evidence.DurableACKs) == 0 {
		t.Fatalf("invalid crash boundary evidence: %+v", evidence)
	}
	return root, evidence
}

func TestWeightedRaftPendingAtomicLocalCommitSurvivesSIGKILL(t *testing.T) {
	for _, mode := range []string{"before-commit", "after-commit", "after-ack"} {
		t.Run(mode, func(t *testing.T) {
			root, evidence := pendingCrashRun(t, mode)
			disk := pendingCrashReadDisk(t, filepath.Join(root, "a"))
			wantCommit := evidence.Before.Commit
			wantData := make(map[uint64]string)
			for i, payload := range evidence.Baseline {
				wantData[i] = payload
			}
			if mode != "before-commit" {
				wantCommit = evidence.Index
				wantData[evidence.Index] = pendingCrashPayload
			}
			if disk.hard.Commit != wantCommit || uint64(len(disk.entries)) != wantCommit {
				t.Fatalf("entry and hard commit were not atomic: mode=%s hard=%+v entries=%d want=%d", mode, disk.hard, len(disk.entries), wantCommit)
			}
			gotData := make(map[uint64]string)
			for _, e := range disk.entries {
				if e.Kind == "command" {
					gotData[e.Index] = string(e.Data)
				}
			}
			if !reflect.DeepEqual(gotData, wantData) {
				t.Fatalf("crash changed confirmed prefix or candidate command: got=%v want=%v", gotData, wantData)
			}
			// The before-commit child already received real ACKs. Independently
			// inspect those voters' closed WALs rather than trusting callback counts.
			for _, id := range evidence.DurableACKs {
				peer := pendingCrashReadDisk(t, filepath.Join(root, id))
				if uint64(len(peer.entries)) < evidence.Index {
					t.Fatalf("claimed durable peer %q lacks candidate index %d", id, evidence.Index)
				}
				e := peer.entries[evidence.Index-1]
				if e.Term != evidence.Before.Term || string(e.Data) != pendingCrashPayload || e.Kind != "command" {
					t.Fatalf("ACKed voter %q contains another candidate: %+v", id, e)
				}
				if mode == "before-commit" && peer.hard.Commit >= evidence.Index {
					t.Fatalf("unpublished local commit was advertised to voter %q: %+v", id, peer.hard)
				}
			}
			for reopen := 0; reopen < 2; reopen++ {
				machine := &weightedTestMachine{data: map[uint64]string{}}
				node, err := Open(pendingCrashConfig(filepath.Join(root, "a"), "a", false, machine.apply))
				if err != nil {
					t.Fatal(err)
				}
				if err = node.Start(context.Background()); err != nil {
					_ = node.Close()
					t.Fatal(err)
				}
				s := node.Status()
				if s.Commit != wantCommit || s.Last != wantCommit || s.Applied != wantCommit || !s.Ready || !reflect.DeepEqual(machine.snapshot(), wantData) {
					_ = node.Close()
					t.Fatalf("reopen %d lost acknowledged data or replayed uncommitted command: status=%+v got=%v want=%v", reopen, s, machine.snapshot(), wantData)
				}
				if err = node.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
