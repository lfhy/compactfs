package clusterruntime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestNewHashiCorpStartedRollbackExecutorBindsStrictAssembly(t *testing.T) {
	t.Setenv("TMPDIR", "/srv/compactfs-xfs/disk4")
	cfg, completionDirectories, intentDirectories := newHashiCorpExecutorFactoryFixture(t)
	called := 0
	assembly := HashiCorpStartedRollbackExecutorConfig{
		Rollout: cfg.rollout, CheckpointPath: cfg.checkpoint,
		OwnerDrain: func(context.Context, cm.MigrationOperation, func(context.Context) error) error { return nil },
		Begin:      func(context.Context) (cm.MigrationAdminResult, error) { return cm.MigrationAdminResult{}, nil },
		LiveStatus: func(context.Context) (cm.MigrationAdminResult, error) { return cm.MigrationAdminResult{}, nil },
		OwnerProof: func(context.Context) (MigrationStartedRollbackProof, error) {
			return MigrationStartedRollbackProof{}, nil
		},
		TargetStopAndInventory: func(context.Context) error { called++; return nil },
		QuarantineMember:       func(context.Context, MigrationStartedRollbackMemberProof) error { return nil },
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{}, nil
		},
		EndStatus:                   func(context.Context) (cm.MigrationAdminResult, error) { return cm.MigrationAdminResult{}, nil },
		TargetCompletionDirectories: completionDirectories,
		TargetIntentDirectories:     intentDirectories,
		TargetIdentity:              "target-factory", PreStopFrontierSHA256: strings.Repeat("3", 64),
	}
	executor, err := NewHashiCorpStartedRollbackExecutor(assembly)
	if err != nil {
		t.Fatal(err)
	}
	if executor.TargetProof != nil || executor.TargetCompletions == nil {
		t.Fatalf("factory target evidence callbacks=%+v", executor)
	}
	state, intent := startedRollbackTestState()
	_ = state
	intent.Destination = cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1}
	proof, err := executor.targetProof(t.Context(), intent)
	if err != nil {
		t.Fatal(err)
	}
	if called != 1 || proof.Target == nil || len(proof.Target.Members) != len(completionDirectories) {
		t.Fatalf("target callback=%d proof=%+v", called, proof.Target)
	}
	// The factory copies maps, so changing the caller-owned map cannot alter
	// the assembled executor's evidence source.
	for memberID := range completionDirectories {
		delete(completionDirectories, memberID)
		break
	}
	if _, err := executor.targetProof(t.Context(), intent); err != nil {
		t.Fatalf("copied completion map was affected by caller mutation: %v", err)
	}
}

func TestNewHashiCorpStartedRollbackExecutorRejectsIncompleteAssembly(t *testing.T) {
	t.Setenv("TMPDIR", "/srv/compactfs-xfs/disk4")
	cfg, completionDirectories, intentDirectories := newHashiCorpExecutorFactoryFixture(t)
	base := HashiCorpStartedRollbackExecutorConfig{
		Rollout: cfg.rollout, CheckpointPath: cfg.checkpoint,
		OwnerDrain: func(context.Context, cm.MigrationOperation, func(context.Context) error) error { return nil },
		Begin:      func(context.Context) (cm.MigrationAdminResult, error) { return cm.MigrationAdminResult{}, nil },
		LiveStatus: func(context.Context) (cm.MigrationAdminResult, error) { return cm.MigrationAdminResult{}, nil },
		OwnerProof: func(context.Context) (MigrationStartedRollbackProof, error) {
			return MigrationStartedRollbackProof{}, nil
		},
		TargetStopAndInventory: func(context.Context) error { return nil },
		QuarantineMember:       func(context.Context, MigrationStartedRollbackMemberProof) error { return nil },
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{}, nil
		},
		EndStatus:                   func(context.Context) (cm.MigrationAdminResult, error) { return cm.MigrationAdminResult{}, nil },
		TargetCompletionDirectories: completionDirectories,
		TargetIntentDirectories:     intentDirectories,
		TargetIdentity:              "target-factory", PreStopFrontierSHA256: strings.Repeat("3", 64),
	}
	tests := map[string]func(*HashiCorpStartedRollbackExecutorConfig){
		"owner drain":           func(c *HashiCorpStartedRollbackExecutorConfig) { c.OwnerDrain = nil },
		"begin":                 func(c *HashiCorpStartedRollbackExecutorConfig) { c.Begin = nil },
		"status":                func(c *HashiCorpStartedRollbackExecutorConfig) { c.LiveStatus = nil },
		"owner proof":           func(c *HashiCorpStartedRollbackExecutorConfig) { c.OwnerProof = nil },
		"target stop inventory": func(c *HashiCorpStartedRollbackExecutorConfig) { c.TargetStopAndInventory = nil },
		"quarantine":            func(c *HashiCorpStartedRollbackExecutorConfig) { c.QuarantineMember = nil },
		"end":                   func(c *HashiCorpStartedRollbackExecutorConfig) { c.End = nil },
		"end status":            func(c *HashiCorpStartedRollbackExecutorConfig) { c.EndStatus = nil },
		"completion map":        func(c *HashiCorpStartedRollbackExecutorConfig) { c.TargetCompletionDirectories = nil },
		"intent map":            func(c *HashiCorpStartedRollbackExecutorConfig) { c.TargetIntentDirectories = nil },
		"empty member": func(c *HashiCorpStartedRollbackExecutorConfig) {
			c.TargetCompletionDirectories = map[string]string{"target-a": ""}
		},
		"unknown member": func(c *HashiCorpStartedRollbackExecutorConfig) {
			c.TargetCompletionDirectories = map[string]string{"foreign": "/srv/compactfs-xfs/disk4/foreign"}
		},
		"frontier": func(c *HashiCorpStartedRollbackExecutorConfig) { c.PreStopFrontierSHA256 = strings.Repeat("A", 64) },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			candidate := base
			mutate(&candidate)
			if _, err := NewHashiCorpStartedRollbackExecutor(candidate); err == nil {
				t.Fatal("incomplete assembly was accepted")
			} else if !errors.Is(err, ErrMigrationRolloutState) && !errors.Is(err, ErrMigrationRolloutProof) {
				t.Fatalf("error=%v lost classification", err)
			}
		})
	}
	weighted := base
	weighted.Rollout = &MigrationRollout{cfg: func() MigrationRolloutConfig {
		c := cfg.rollout.cfg
		c.Destination.Engine = cm.EngineWeightedRaft
		return c
	}()}
	if _, err := NewHashiCorpStartedRollbackExecutor(weighted); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("weighted destination error=%v", err)
	}
}

type hashicorpExecutorFactoryFixture struct {
	rollout    *MigrationRollout
	checkpoint string
}

func newHashiCorpExecutorFactoryFixture(t *testing.T) (hashicorpExecutorFactoryFixture, map[string]string, map[string]string) {
	t.Helper()
	cfg := newMigrationRolloutFixture(t)
	root, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "compactfs-hashicorp-executor-factory-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	target, err := cm.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	completionDirectories := make(map[string]string, len(target.Members))
	intentDirectories := make(map[string]string, len(target.Members))
	for i, member := range target.Members {
		_, completionDirectory, intentDirectory := publishManifestBoundCompletion(t, root, target, member.NodeID, fmt.Sprintf("%064x", i+1), time.Date(2026, 12, 6, 15, i, 0, 0, time.UTC))
		completionDirectories[member.NodeID] = completionDirectory
		intentDirectories[member.NodeID] = intentDirectory
	}
	return hashicorpExecutorFactoryFixture{rollout: &MigrationRollout{cfg: cfg}, checkpoint: filepath.Join(root, "checkpoint.json")}, completionDirectories, intentDirectories
}
