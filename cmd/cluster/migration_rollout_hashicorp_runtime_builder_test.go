package clusterruntime

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestNewHashiCorpStartedRollbackRuntimeExecutorBindsExplicitMembers(t *testing.T) {
	t.Setenv("TMPDIR", "/srv/compactfs-xfs/disk4")
	fixture, completionDirectories, intentDirectories := newHashiCorpExecutorFactoryFixture(t)
	manifest, err := cm.LoadHashiCorpTargetManifest(fixture.rollout.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	fence := testOwnerDrainFence()
	fenceSHA, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	op := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: strings.Repeat("a", 64), FenceSHA256: fenceSHA}
	targets := make(map[string]HashiCorpStartedRollbackTargetRuntime, len(manifest.Members))
	for _, member := range manifest.Members {
		completion, err := cm.LoadHashiCorpTargetStopCompletion(cm.HashiCorpTargetStopCompletionPath(completionDirectories[member.NodeID]))
		if err != nil {
			t.Fatal(err)
		}
		request, err := cm.NewHashiCorpTargetStopRequest(completion.IntentPath, completion.StopIntentSHA256, member.NodeID, completion.SupervisorID)
		if err != nil {
			t.Fatal(err)
		}
		targets[member.NodeID] = HashiCorpStartedRollbackTargetRuntime{
			Endpoint: "http://127.0.0.1:1/v1/control", RPC: cluster.RPCClientConfig{ClusterID: manifest.ClusterID, AccessKeyID: "operator", SecretAccessKey: strings.Repeat("s", 32)},
			Request: request, CompletionDirectory: completionDirectories[member.NodeID],
			CancelTarget: func(context.Context) error { return nil }, WaitTarget: func(context.Context) (int, error) { return 0, nil },
		}
	}
	executor, err := NewHashiCorpStartedRollbackRuntimeExecutor(HashiCorpStartedRollbackRuntimeConfig{
		Rollout: fixture.rollout, CheckpointPath: fixture.checkpoint,
		Authority: HashiCorpStartedRollbackAuthorityRuntime{Endpoint: "http://127.0.0.1:1/v1/control", RPC: cluster.RPCClientConfig{ClusterID: manifest.ClusterID, AccessKeyID: "admin", SecretAccessKey: strings.Repeat("s", 32)}, Operation: op},
		OwnerProof: func(context.Context) (MigrationStartedRollbackProof, error) {
			return MigrationStartedRollbackProof{}, nil
		},
		QuarantineMember: func(context.Context, MigrationStartedRollbackMemberProof) error { return nil },
		TargetMembers:    targets, TargetCompletionDirectories: completionDirectories, TargetIntentDirectories: intentDirectories,
		TargetStateDirectories: fixture.rollout.cfg.HashiCorpTargetStateDirectories,
		TargetIdentity:         "runtime-target", PreStopFrontierSHA256: strings.Repeat("b", 64),
	})
	if err != nil {
		t.Fatal(err)
	}
	if executor.OwnerDrain == nil || executor.Begin == nil || executor.End == nil || executor.TargetCompletions == nil {
		t.Fatalf("runtime executor callbacks incomplete: %+v", executor)
	}
}

func TestNewHashiCorpStartedRollbackRuntimeExecutorRejectsImplicitLifecycle(t *testing.T) {
	t.Setenv("TMPDIR", "/srv/compactfs-xfs/disk4")
	fixture, completionDirectories, intentDirectories := newHashiCorpExecutorFactoryFixture(t)
	manifest, err := cm.LoadHashiCorpTargetManifest(fixture.rollout.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	fence := testOwnerDrainFence()
	fenceSHA, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	op := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: strings.Repeat("c", 64), FenceSHA256: fenceSHA}
	base := HashiCorpStartedRollbackRuntimeConfig{
		Rollout: fixture.rollout, CheckpointPath: fixture.checkpoint,
		Authority: HashiCorpStartedRollbackAuthorityRuntime{Endpoint: "http://127.0.0.1:1/v1/control", RPC: cluster.RPCClientConfig{ClusterID: manifest.ClusterID, AccessKeyID: "admin", SecretAccessKey: strings.Repeat("s", 32)}, Operation: op},
		OwnerProof: func(context.Context) (MigrationStartedRollbackProof, error) {
			return MigrationStartedRollbackProof{}, nil
		},
		QuarantineMember: func(context.Context, MigrationStartedRollbackMemberProof) error { return nil },
		TargetMembers:    map[string]HashiCorpStartedRollbackTargetRuntime{}, TargetCompletionDirectories: completionDirectories, TargetIntentDirectories: intentDirectories,
		TargetStateDirectories: fixture.rollout.cfg.HashiCorpTargetStateDirectories, TargetIdentity: "runtime-target", PreStopFrontierSHA256: strings.Repeat("b", 64),
	}
	for _, member := range manifest.Members {
		base.TargetMembers[member.NodeID] = HashiCorpStartedRollbackTargetRuntime{Endpoint: "not-an-origin", RPC: cluster.RPCClientConfig{ClusterID: manifest.ClusterID, AccessKeyID: "operator", SecretAccessKey: strings.Repeat("s", 32)}, Request: cm.HashiCorpTargetStopRequest{MemberID: member.NodeID}, CompletionDirectory: completionDirectories[member.NodeID], CancelTarget: func(context.Context) error { return nil }, WaitTarget: func(context.Context) (int, error) { return 0, nil }}
	}
	cases := []struct {
		name   string
		mutate func(*HashiCorpStartedRollbackRuntimeConfig)
	}{
		{"authority endpoint", func(c *HashiCorpStartedRollbackRuntimeConfig) { c.Authority.Endpoint = "" }},
		{"authority endpoint missing control path", func(c *HashiCorpStartedRollbackRuntimeConfig) { c.Authority.Endpoint = "http://127.0.0.1:1" }},
		{"target endpoint", func(c *HashiCorpStartedRollbackRuntimeConfig) {
			first := manifest.Members[0].NodeID
			runtime := c.TargetMembers[first]
			runtime.Endpoint = "not-an-origin"
			c.TargetMembers[first] = runtime
		}},
		{"target endpoint missing control path", func(c *HashiCorpStartedRollbackRuntimeConfig) {
			first := manifest.Members[0].NodeID
			runtime := c.TargetMembers[first]
			runtime.Endpoint = "http://127.0.0.1:1"
			c.TargetMembers[first] = runtime
		}},
		{"missing cancel", func(c *HashiCorpStartedRollbackRuntimeConfig) {
			first := manifest.Members[0].NodeID
			runtime := c.TargetMembers[first]
			runtime.CancelTarget = nil
			c.TargetMembers[first] = runtime
		}},
		{"missing member", func(c *HashiCorpStartedRollbackRuntimeConfig) { delete(c.TargetMembers, manifest.Members[0].NodeID) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			candidate := base
			candidate.TargetMembers = make(map[string]HashiCorpStartedRollbackTargetRuntime, len(base.TargetMembers))
			for memberID, runtime := range base.TargetMembers {
				candidate.TargetMembers[memberID] = runtime
			}
			tc.mutate(&candidate)
			if _, err := NewHashiCorpStartedRollbackRuntimeExecutor(candidate); err == nil {
				t.Fatal("implicit or invalid lifecycle was accepted")
			} else if !errors.Is(err, ErrMigrationRolloutState) && !errors.Is(err, ErrMigrationRolloutProof) {
				t.Fatalf("error=%v lost classification", err)
			}
		})
	}
}
