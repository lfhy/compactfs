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
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
)

const (
	fenceCommitCrashDir   = "COMPACTFS_MIGRATION_FENCE_COMMIT_CRASH_DIRECTORY"
	fenceCommitCrashStage = "COMPACTFS_MIGRATION_FENCE_COMMIT_CRASH_STAGE"
)

// fenceCommitCrashBoundary is written by the child immediately before it parks
// for the SIGKILL. For the after-commit stage the fence, operation and evidence
// fields are exactly what the v3 consensus command published; the parent never
// observes the call's return value, so recovery must rely on durable bytes only.
type fenceCommitCrashBoundary struct {
	PID       int                 `json:"pid"`
	Stage     string              `json:"stage"`
	Fence     *MigrationFence     `json:"fence,omitempty"`
	Operation *MigrationOperation `json:"operation,omitempty"`
	Evidence  json.RawMessage     `json:"evidence,omitempty"`
	Status    Status              `json:"status"`
}

const fenceCommitCrashEvidence = `{"namespaces":[{"mutation_ops":0,"namespace_id":"root"}],"node_id":"weighted-source","version":1}`

// TestMigrationFenceEvidenceCommitSIGKILLRecoversExactHold proves that the
// single v3 consensus command which installs the migration fence, its exact
// hold token and the bounded owner evidence survives a real SIGKILL at the two
// sides of its durable boundary:
//
//   - before-command: the process dies before the command is proposed, so the
//     restart must see no fence, no hold and no evidence, and a fresh attempt
//     with the same identity must still succeed;
//   - after-commit: the command returned inside the child, but no acknowledgement
//     ever left the process because the parent only sees a boundary file. The
//     restart must recover the byte-identical fence, operation and evidence and
//     accept an exact retry without replacing the proved evidence.
//
// The child is a real OS process killed with SIGKILL and the recovery runs in
// the parent's process over the same weighted single-voter directory, so no
// in-memory state crosses the boundary. This is a single-voter weighted
// Authority on one host: it is not a multi-voter quorum, cross-host or physical
// power-loss qualification.
func TestMigrationFenceEvidenceCommitSIGKILLRecoversExactHold(t *testing.T) {
	for _, stage := range []string{"before-command", "after-commit"} {
		t.Run(stage, func(t *testing.T) {
			directory := t.TempDir()
			executable, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			command := exec.Command(executable, "-test.run=^TestMigrationFenceEvidenceCommitCrashHelper$", "-test.count=1", "-test.timeout=60s")
			command.Env = append(os.Environ(), fenceCommitCrashDir+"="+directory, fenceCommitCrashStage+"="+stage)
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
			boundary := waitFenceCommitCrashBoundary(t, filepath.Join(directory, "boundary.json"))
			if boundary.Stage != stage || boundary.PID != command.Process.Pid {
				t.Fatalf("boundary drift: %+v pid=%d", boundary, command.Process.Pid)
			}
			if err := command.Process.Kill(); err != nil {
				t.Fatalf("SIGKILL: %v\n%s", err, output.String())
			}
			if err := <-wait; err != nil {
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) {
					t.Fatalf("wait after kill: %v\n%s", err, output.String())
				}
			}
			joined = true
			if !command.ProcessState.Sys().(syscall.WaitStatus).Signaled() || command.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("child did not die by SIGKILL: %v\n%s", command.ProcessState, output.String())
			}

			a := openFenceCommitCrashAuthority(t, directory, stage == "before-command")
			defer func() { _ = a.Close() }()
			template := fenceCommitCrashTemplate()
			token := fenceCommitCrashToken()

			if stage == "before-command" {
				if fence, ok := a.MigrationFence(); ok {
					t.Fatalf("pre-commit SIGKILL left a durable fence: %+v", fence)
				}
				if _, _, evidence, err := a.MigrationFencedOperation(template.MigrationID, token); !errors.Is(err, ErrMigrationOperationNotFound) && len(evidence) != 0 {
					t.Fatalf("pre-commit SIGKILL left operation/evidence: %s err=%v", evidence, err)
				}
				if _, err := a.FenceAndBeginMigrationOperationWithEvidence(context.Background(), template, token, json.RawMessage(fenceCommitCrashEvidence)); err != nil {
					t.Fatalf("fresh fence install after pre-commit kill: %v", err)
				}
				fence, ok := a.MigrationFence()
				if !ok || fence.OperationToken != token {
					t.Fatalf("fresh install did not hold the exact token: %+v present=%t", fence, ok)
				}
				return
			}

			if boundary.Fence == nil || boundary.Operation == nil || len(boundary.Evidence) == 0 {
				t.Fatalf("after-commit boundary lacks the published command result: %+v evidence=%s", boundary, boundary.Evidence)
			}
			fence, ok := a.MigrationFence()
			if !ok {
				t.Fatal("committed migration fence was lost across SIGKILL")
			}
			if fence != *boundary.Fence {
				t.Fatalf("recovered fence drift:\ngot  %+v\nwant %+v", fence, *boundary.Fence)
			}
			if fence.OperationToken != token || fence.OperationToken != boundary.Operation.Token {
				t.Fatalf("recovered token drift: fence=%q operation=%q want=%q", fence.OperationToken, boundary.Operation.Token, token)
			}
			_, operation, evidence, err := a.MigrationFencedOperation(template.MigrationID, token)
			if err != nil {
				t.Fatalf("recovered operation readback: %v", err)
			}
			if operation.Token != token || operation.FenceSHA256 != boundary.Operation.FenceSHA256 {
				t.Fatalf("recovered operation drift: %+v want %+v", operation, *boundary.Operation)
			}
			if string(evidence) != fenceCommitCrashEvidence {
				t.Fatalf("recovered evidence drift: %s", evidence)
			}
			// The exact retry after restart must be accepted without ever
			// letting a later barrier replace the originally committed proof.
			if _, err := a.FenceAndBeginMigrationOperationWithEvidence(context.Background(), template, token, json.RawMessage(fenceCommitCrashEvidence)); err != nil {
				t.Fatalf("exact retry after SIGKILL: %v", err)
			}
			durable, err := a.MigrationOperationEvidence(operation)
			if err != nil || string(durable) != fenceCommitCrashEvidence {
				t.Fatalf("retry replaced the committed evidence: %s err=%v", durable, err)
			}
			// A retry that samples a different barrier must still return the
			// original bytes rather than overwrite them.
			if _, err := a.FenceAndBeginMigrationOperationWithEvidence(context.Background(), template, token, json.RawMessage(`{"node_id":"weighted-source","version":2}`)); err != nil {
				t.Fatalf("evidence-bearing retry after SIGKILL: %v", err)
			}
			durable, err = a.MigrationOperationEvidence(operation)
			if err != nil || string(durable) != fenceCommitCrashEvidence {
				t.Fatalf("retry with a later sample replaced the evidence: %s err=%v", durable, err)
			}
		})
	}
}

func TestMigrationFenceEvidenceCommitCrashHelper(t *testing.T) {
	directory, stage := os.Getenv(fenceCommitCrashDir), os.Getenv(fenceCommitCrashStage)
	if directory == "" {
		return
	}
	a := openFenceCommitCrashAuthority(t, directory, true)
	template := fenceCommitCrashTemplate()
	token := fenceCommitCrashToken()
	var fence *MigrationFence
	var operation *MigrationOperation
	if stage == "after-commit" {
		op, err := a.FenceAndBeginMigrationOperationWithEvidence(context.Background(), template, token, json.RawMessage(fenceCommitCrashEvidence))
		if err != nil {
			t.Fatalf("child fence begin: %v", err)
		}
		current, ok := a.MigrationFence()
		if !ok {
			t.Fatal("child command returned without a durable fence")
		}
		if durable, err := a.MigrationOperationEvidence(op); err != nil || string(durable) != fenceCommitCrashEvidence {
			t.Fatalf("child evidence readback: %s err=%v", durable, err)
		}
		fence, operation = &current, &op
	} else if stage != "before-command" {
		t.Fatalf("unknown crash stage %q", stage)
	}
	boundary := fenceCommitCrashBoundary{
		PID: os.Getpid(), Stage: stage, Fence: fence, Operation: operation, Status: a.journalStatus(),
	}
	if stage == "after-commit" {
		boundary.Evidence = json.RawMessage(fenceCommitCrashEvidence)
	}
	data, err := json.Marshal(boundary)
	if err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(directory, "boundary.json")
	if err := os.WriteFile(marker+".tmp", data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(marker+".tmp", marker); err != nil {
		t.Fatal(err)
	}
	<-make(chan struct{})
}

func openFenceCommitCrashAuthority(t *testing.T, directory string, activate bool) *Authority {
	t.Helper()
	root := filepath.Join(directory, "authority")
	cfg := Config{
		Directory: root, ClusterID: "fence-commit-crash", NodeID: "weighted-source",
		PeerNodeID: "raft:fence-commit-crash", Incarnation: "fence-commit-crash-generation",
		Epoch: 7, Role: Leader, Weighted: true, ReplicationTimeout: time.Second,
	}
	a, err := Open(cfg)
	if err != nil {
		t.Fatalf("open authority: %v", err)
	}
	var applied atomic.Uint64
	if err := a.Register("domain", func(_ context.Context, sequence uint64, _ []byte) error {
		applied.Store(sequence)
		return nil
	}); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("domain", func(context.Context) (uint64, error) { return applied.Load(), nil }); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.RegisterSnapshotParticipant("domain", SnapshotParticipant{
		Capture: func(context.Context, SnapshotDomain) ([]byte, error) { return []byte("domain-state"), nil },
		Restore: func(context.Context, SnapshotDomain) error { return nil },
	}); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if !activate {
		// A fenced runtime is intentionally inactive. Recovery of the v3
		// record must not depend on starting or re-electing the engine.
		return a
	}
	raftConfig := raft.Config{
		Directory: filepath.Join(root, "raft"), ClusterID: "fence-commit-crash", NodeID: "weighted-source",
		Members:           []raft.Member{{ID: "weighted-source", Weight: 1, Priority: 100}},
		ElectionTimeout:   100 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
		RPCTimeout:        100 * time.Millisecond,
	}
	if _, err := os.Stat(filepath.Join(raftConfig.Directory, "weighted-raft.db")); errors.Is(err, os.ErrNotExist) {
		if err := raft.Initialize(raftConfig); err != nil {
			_ = a.Close()
			t.Fatalf("initialize raft: %v", err)
		}
	}
	if err := a.StartWeightedRaft(context.Background(), raftConfig, func(context.Context, Status) error { return nil }); err != nil {
		_ = a.Close()
		t.Fatalf("start raft: %v", err)
	}
	waitWeightedSeedActive(t, a)
	return a
}

func fenceCommitCrashTemplate() MigrationFence {
	return NewMigrationFenceTemplate(
		"44444444444444444444444444444444",
		"55555555555555555555555555555555",
		"66666666666666666666666666666666",
		MigrationEngine{Engine: EngineWeightedRaft, Version: EngineVersionV1},
	)
}

func fenceCommitCrashToken() string {
	return "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
}

func waitFenceCommitCrashBoundary(t *testing.T, path string) fenceCommitCrashBoundary {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(path)
		if err == nil {
			var boundary fenceCommitCrashBoundary
			if err := json.Unmarshal(raw, &boundary); err != nil {
				t.Fatalf("decode child boundary: %v", err)
			}
			return boundary
		}
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("read child boundary: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("child never published its crash boundary")
	return fenceCommitCrashBoundary{}
}
