package clusterruntime

import (
	"context"
	"errors"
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
	typedCompletionDirectories := make(map[string]string, len(completionDirectories))
	typedIntentDirectories := make(map[string]string, len(intentDirectories))
	for memberID, directory := range completionDirectories {
		typedCompletionDirectories[memberID] = directory
	}
	for memberID, directory := range intentDirectories {
		typedIntentDirectories[memberID] = directory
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

	// The typed per-member set is an equivalent, mutually exclusive assembly
	// path and supplies the canonical completion records directly.
	manifest, err := cm.LoadHashiCorpTargetManifest(cfg.rollout.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	supervisors := make(map[string]HashiCorpTargetStopSupervisor, len(manifest.Members))
	for _, member := range manifest.Members {
		completion, err := cm.LoadHashiCorpTargetStopCompletion(cm.HashiCorpTargetStopCompletionPath(typedCompletionDirectories[member.NodeID]))
		if err != nil {
			t.Fatal(err)
		}
		request, err := cm.NewHashiCorpTargetStopRequest(completion.IntentPath, completion.StopIntentSHA256, member.NodeID, completion.SupervisorID)
		if err != nil {
			t.Fatal(err)
		}
		acceptedAt, err := time.Parse(time.RFC3339, completion.AcceptedAt)
		if err != nil {
			t.Fatal(err)
		}
		acceptedMarker := cm.HashiCorpTargetStopAcceptedMarker{
			Format: "compactfs-hashicorp-target-stop-accepted-marker", FormatVersion: 1, Phase: "accepted",
			IntentPath: request.IntentPath, IntentSHA256: request.IntentSHA256,
			MemberID: request.MemberID, CallerID: request.CallerID, AcceptedAt: completion.AcceptedAt,
		}
		if err := cm.PublishHashiCorpTargetStopAcceptedMarker(typedIntentDirectories[member.NodeID], acceptedMarker); err != nil {
			t.Fatal(err)
		}
		if err := cm.PublishHashiCorpTargetStopStoppedMarker(typedIntentDirectories[member.NodeID], request, acceptedAt.Add(time.Minute), nil); err != nil {
			t.Fatal(err)
		}
		supervisors[member.NodeID] = HashiCorpTargetStopSupervisor{
			Request: request, CompletionDirectory: typedCompletionDirectories[member.NodeID], RequireInventory: true,
			CancelTarget: func(context.Context) error { return nil },
			WaitTarget:   func(context.Context) (int, error) { return 0, nil },
		}
	}
	set, err := NewHashiCorpTargetStopInventorySet(manifest, supervisors)
	if err != nil {
		t.Fatal(err)
	}
	setAssembly := assembly
	setAssembly.TargetStopAndInventory = nil
	setAssembly.TargetStopInventorySet = &set
	setAssembly.TargetCompletionDirectories = typedCompletionDirectories
	setAssembly.TargetIntentDirectories = typedIntentDirectories
	setExecutor, err := NewHashiCorpStartedRollbackExecutor(setAssembly)
	if err != nil {
		t.Fatal(err)
	}
	setProof, err := setExecutor.targetProof(t.Context(), intent)
	if err != nil || setProof.Target == nil || len(setProof.Target.Members) != len(manifest.Members) {
		t.Fatalf("typed set proof=%+v err=%v", setProof.Target, err)
	}
	// The typed factory must use the two-phase boundary even when completion
	// files already exist. Removing one stopped marker leaves an accepted-only
	// target and therefore must fail closed; the old per-member Run path would
	// incorrectly return the persisted completion without rechecking it.
	firstIntentDirectory := typedIntentDirectories[manifest.Members[0].NodeID]
	if err := os.Remove(cm.HashiCorpTargetStopStoppedMarkerPath(firstIntentDirectory)); err != nil {
		t.Fatal(err)
	}
	if _, err := setExecutor.targetProof(t.Context(), intent); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("typed factory accepted missing stopped marker: %v", err)
	}
	wrongPathSet := set
	wrongPathSet.Supervisors = copyHashiCorpTargetStopSupervisors(set.Supervisors)
	wrongPath := wrongPathSet.Supervisors[manifest.Members[0].NodeID]
	wrongPath.CompletionDirectory = filepath.Join(filepath.Dir(wrongPath.CompletionDirectory), "other-completion")
	wrongPathSet.Supervisors[manifest.Members[0].NodeID] = wrongPath
	wrongPathAssembly := setAssembly
	wrongPathAssembly.TargetStopInventorySet = &wrongPathSet
	if _, err := NewHashiCorpStartedRollbackExecutor(wrongPathAssembly); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("set path mismatch err=%v", err)
	}
	ambiguous := assembly
	ambiguous.TargetStopInventorySet = &set
	if _, err := NewHashiCorpStartedRollbackExecutor(ambiguous); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("ambiguous stop assembly err=%v", err)
	}
}

func TestNewHashiCorpStartedRollbackExecutorBindsOwnerDrainSource(t *testing.T) {
	t.Setenv("TMPDIR", "/srv/compactfs-xfs/disk4")
	cfg, completionDirectories, intentDirectories := newHashiCorpExecutorFactoryFixture(t)
	fence := testOwnerDrainFence()
	digest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	op := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: strings.Repeat("a", 64), FenceSHA256: digest}
	fence.OperationToken = op.Token
	source := &factoryOwnerDrainSource{
		begin: cm.MigrationAdminResult{Fence: &fence, Operation: &op},
		end: func() cm.MigrationAdminResult {
			ended := fence
			ended.OperationToken = ""
			return cm.MigrationAdminResult{Fence: &ended}
		},
	}
	assembly := HashiCorpStartedRollbackExecutorConfig{
		Rollout: cfg.rollout, CheckpointPath: cfg.checkpoint, OwnerDrainSource: source,
		Begin:      func(context.Context) (cm.MigrationAdminResult, error) { return cm.MigrationAdminResult{}, nil },
		LiveStatus: func(context.Context) (cm.MigrationAdminResult, error) { return cm.MigrationAdminResult{}, nil },
		OwnerProof: func(context.Context) (MigrationStartedRollbackProof, error) {
			return MigrationStartedRollbackProof{}, nil
		},
		TargetStopAndInventory:      func(context.Context) error { return nil },
		QuarantineMember:            func(context.Context, MigrationStartedRollbackMemberProof) error { return nil },
		EndStatus:                   func(context.Context) (cm.MigrationAdminResult, error) { return cm.MigrationAdminResult{}, nil },
		TargetCompletionDirectories: completionDirectories,
		TargetIntentDirectories:     intentDirectories,
		TargetIdentity:              "target-source", PreStopFrontierSHA256: strings.Repeat("4", 64),
	}
	executor, err := NewHashiCorpStartedRollbackExecutor(assembly)
	if err != nil {
		t.Fatal(err)
	}
	if executor.OwnerDrain == nil || executor.End == nil {
		t.Fatal("owner-drain source did not bind callbacks")
	}
	called := false
	if err := executor.OwnerDrain(context.Background(), op, func(context.Context) error {
		called = true
		return nil
	}); err != nil {
		t.Fatalf("owner drain: %v", err)
	}
	if !called || source.beginCalls != 1 {
		t.Fatalf("owner drain called=%t begin calls=%d", called, source.beginCalls)
	}
	if _, err := executor.End(context.Background(), op); err != nil {
		t.Fatalf("owner End: %v", err)
	}
	if source.endCalls != 1 {
		t.Fatalf("owner End calls=%d", source.endCalls)
	}

	mixed := assembly
	mixed.OwnerDrain = func(context.Context, cm.MigrationOperation, func(context.Context) error) error { return nil }
	if _, err := NewHashiCorpStartedRollbackExecutor(mixed); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("mixed OwnerDrain/source error=%v", err)
	}
	mixed = assembly
	mixed.End = func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
		return cm.MigrationAdminResult{}, nil
	}
	if _, err := NewHashiCorpStartedRollbackExecutor(mixed); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("mixed End/source error=%v", err)
	}
}

type factoryOwnerDrainSource struct {
	begin      cm.MigrationAdminResult
	end        func() cm.MigrationAdminResult
	beginCalls int
	endCalls   int
}

func (s *factoryOwnerDrainSource) Begin(context.Context, string, string) (cm.MigrationAdminResult, error) {
	s.beginCalls++
	return s.begin, nil
}

func (s *factoryOwnerDrainSource) End(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
	s.endCalls++
	return s.end(), nil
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
		"both target assemblies": func(c *HashiCorpStartedRollbackExecutorConfig) {
			c.TargetStopInventorySet = &HashiCorpTargetStopInventorySet{}
		},
		"quarantine":     func(c *HashiCorpStartedRollbackExecutorConfig) { c.QuarantineMember = nil },
		"end":            func(c *HashiCorpStartedRollbackExecutorConfig) { c.End = nil },
		"end status":     func(c *HashiCorpStartedRollbackExecutorConfig) { c.EndStatus = nil },
		"completion map": func(c *HashiCorpStartedRollbackExecutorConfig) { c.TargetCompletionDirectories = nil },
		"intent map":     func(c *HashiCorpStartedRollbackExecutorConfig) { c.TargetIntentDirectories = nil },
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
		_, completionDirectory, intentDirectory := publishManifestBoundCompletion(t, root, target, member.NodeID, strings.Repeat("f", 64), startedRollbackTestStableDigest, time.Date(2026, 12, 6, 15, i, 0, 0, time.UTC))
		completionDirectories[member.NodeID] = completionDirectory
		intentDirectories[member.NodeID] = intentDirectory
	}
	return hashicorpExecutorFactoryFixture{rollout: &MigrationRollout{cfg: cfg}, checkpoint: filepath.Join(root, "checkpoint.json")}, completionDirectories, intentDirectories
}
