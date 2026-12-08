package server

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
)

func controlFenceFixture(t *testing.T, operation cm.MigrationOperation) cm.MigrationFence {
	t.Helper()
	fence := cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: uint32(1),
		MigrationID: operation.MigrationID, AuthorityMigrationID: strings.Repeat("2", 32),
		NativeMigrationID: strings.Repeat("3", 32),
		Destination:       cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1},
		Source: cm.MigrationCut{
			Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1,
			ClusterID: "cluster-1", NodeID: "node-1", Incarnation: "inc-1", Epoch: 1,
			Last: 1, Committed: 1, Applied: 1, HeadHash: strings.Repeat("a", 32),
		},
		OperationToken: operation.Token,
	}
	digest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatalf("fence fixture: %v", err)
	}
	if operation.FenceSHA256 != digest {
		t.Fatalf("operation fence digest mismatch: %q", operation.FenceSHA256)
	}
	return fence
}

func controlStatusFixture(t *testing.T, nodeID string, role cm.Role, term uint64, leaderID string, operation cm.MigrationOperation) cm.MigrationAdminResult {
	t.Helper()
	fence := controlFenceFixture(t, operation)
	result := cm.MigrationAdminResult{
		Status: cm.Status{
			ClusterID: "cluster-1", NodeID: nodeID, Role: role, Ready: true,
			Consensus: "hashicorp-raft", Term: term, LeaderID: leaderID,
		},
		Fence: &fence,
	}
	if role == cm.Leader {
		held := operation
		result.Operation = &held
	}
	return result
}

func TestLoadStartedRollbackRuntimeAcceptsControlMembers(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "runtime.json")
	descriptor := startedRollbackRuntimeDescriptor{
		Members: map[string]startedRollbackMemberDescriptor{
			"node-a": {Endpoint: "http://target/v1/control", AdminConfig: "admin.json"},
		},
		ControlMembers: map[string]startedRollbackControlMemberDescriptor{
			"node-a": {Endpoint: "http://control-a/v1/control", AdminConfig: "admin.json", Directory: filepath.Join(root, "control-a")},
			"node-b": {Endpoint: "http://control-b/v1/control", AdminConfig: "admin.json", Directory: filepath.Join(root, "control-b")},
		},
	}
	raw, err := json.Marshal(descriptor)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := loadStartedRollbackRuntime(path)
	if err != nil {
		t.Fatalf("control-member runtime without a single Authority was rejected: %v", err)
	}
	if len(loaded.ControlMembers) != 2 {
		t.Fatalf("control members did not round-trip: %+v", loaded)
	}

	negative := func(name string, mutate func(*startedRollbackRuntimeDescriptor)) {
		t.Helper()
		bad := descriptor
		bad.ControlMembers = make(map[string]startedRollbackControlMemberDescriptor, len(descriptor.ControlMembers))
		for id, member := range descriptor.ControlMembers {
			bad.ControlMembers[id] = member
		}
		mutate(&bad)
		raw, err := json.Marshal(bad)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadStartedRollbackRuntime(path); err == nil {
			t.Fatalf("runtime descriptor accepted %s", name)
		}
	}
	negative("a control member without an admin config", func(d *startedRollbackRuntimeDescriptor) {
		member := d.ControlMembers["node-b"]
		member.AdminConfig = ""
		d.ControlMembers["node-b"] = member
	})
	negative("a relative control directory", func(d *startedRollbackRuntimeDescriptor) {
		member := d.ControlMembers["node-b"]
		member.Directory = "control-b"
		d.ControlMembers["node-b"] = member
	})
	negative("a duplicated control endpoint", func(d *startedRollbackRuntimeDescriptor) {
		member := d.ControlMembers["node-b"]
		member.Endpoint = d.ControlMembers["node-a"].Endpoint
		d.ControlMembers["node-b"] = member
	})
	negative("a duplicated control directory", func(d *startedRollbackRuntimeDescriptor) {
		member := d.ControlMembers["node-b"]
		member.Directory = d.ControlMembers["node-a"].Directory
		d.ControlMembers["node-b"] = member
	})
	negative("a non-control endpoint path", func(d *startedRollbackRuntimeDescriptor) {
		member := d.ControlMembers["node-b"]
		member.Endpoint = "http://control-b/v1/serving"
		d.ControlMembers["node-b"] = member
	})
}

func TestBindStartedRollbackControlMembersRequiresExactCopies(t *testing.T) {
	root := t.TempDir()
	runtime := startedRollbackRuntimeDescriptor{
		Members: map[string]startedRollbackMemberDescriptor{
			"target-a": {Endpoint: "http://target/v1/control", AdminConfig: "admin.json"},
		},
		ControlMembers: map[string]startedRollbackControlMemberDescriptor{
			"node-a": {Endpoint: "http://control-a/v1/control", AdminConfig: "admin.json", Directory: filepath.Join(root, "node-a")},
			"node-b": {Endpoint: "http://control-b/v1/control", AdminConfig: "admin.json", Directory: filepath.Join(root, "node-b")},
		},
	}
	manifest := controlManifestFixture(t, root)
	if _, err := bindStartedRollbackControlMembers(runtime, manifest); err != nil {
		t.Fatalf("exact control copies rejected: %v", err)
	}

	bad := runtime
	bad.ControlMembers = map[string]startedRollbackControlMemberDescriptor{"node-a": runtime.ControlMembers["node-a"]}
	if _, err := bindStartedRollbackControlMembers(bad, manifest); err == nil {
		t.Fatal("control runtime with a missing manifest member was accepted")
	}
	bad = runtime
	bad.ControlMembers = map[string]startedRollbackControlMemberDescriptor{
		"node-a": runtime.ControlMembers["node-a"], "node-b": runtime.ControlMembers["node-b"], "node-c": runtime.ControlMembers["node-b"],
	}
	if _, err := bindStartedRollbackControlMembers(bad, manifest); err == nil {
		t.Fatal("control runtime with an extra member was accepted")
	}
	bad = runtime
	bad.ControlMembers = map[string]startedRollbackControlMemberDescriptor{
		"node-a": runtime.ControlMembers["node-a"],
		"node-b": {Endpoint: "http://control-b/v1/control", AdminConfig: "admin.json", Directory: filepath.Join(root, "elsewhere")},
	}
	if _, err := bindStartedRollbackControlMembers(bad, manifest); err == nil {
		t.Fatal("control runtime pointing at a different directory was accepted")
	}
	bad = runtime
	bad.ControlMembers = map[string]startedRollbackControlMemberDescriptor{
		"node-a": {Endpoint: "http://target/v1/control", AdminConfig: "admin.json", Directory: filepath.Join(root, "node-a")},
		"node-b": runtime.ControlMembers["node-b"],
	}
	if _, err := bindStartedRollbackControlMembers(bad, manifest); err == nil {
		t.Fatal("control runtime reusing the stopped target endpoint was accepted")
	}
}

func controlManifestFixture(t *testing.T, root string) clusterruntime.MigrationStartedRollbackControlManifest {
	t.Helper()
	return clusterruntime.MigrationStartedRollbackControlManifest{
		Format: "compactfs-migration-started-rollback-control", FormatVersion: 2,
		MigrationID: strings.Repeat("1", 32), AuthorityMigrationID: strings.Repeat("2", 32), NativeMigrationID: strings.Repeat("3", 32),
		TargetDigest: strings.Repeat("4", 64), TargetProofSHA256: strings.Repeat("5", 64), InventorySHA256: strings.Repeat("6", 64),
		CreatedAt: "2026-12-08T10:00:00Z",
		Members: []clusterruntime.MigrationStartedRollbackControlMember{
			{MemberID: "node-a", Source: "/srv/src/node-a", ControlRoot: filepath.Join(root, "node-a"), Destination: filepath.Join(root, "node-a", "hashicorp")},
			{MemberID: "node-b", Source: "/srv/src/node-b", ControlRoot: filepath.Join(root, "node-b"), Destination: filepath.Join(root, "node-b", "hashicorp")},
		},
	}
}

func TestResolveStartedRollbackControlLeader(t *testing.T) {
	operation := cm.MigrationOperation{MigrationID: strings.Repeat("1", 32), Token: strings.Repeat("a", 64)}
	fenceDigest, err := cm.MigrationFenceSHA256(cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: uint32(1),
		MigrationID: operation.MigrationID, AuthorityMigrationID: strings.Repeat("2", 32), NativeMigrationID: strings.Repeat("3", 32),
		Destination: cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1},
		Source: cm.MigrationCut{
			Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1,
			ClusterID: "cluster-1", NodeID: "node-1", Incarnation: "inc-1", Epoch: 1,
			Last: 1, Committed: 1, Applied: 1, HeadHash: strings.Repeat("a", 32),
		},
		OperationToken: operation.Token,
	})
	if err != nil {
		t.Fatal(err)
	}
	operation.FenceSHA256 = fenceDigest

	members := map[string]startedRollbackControlMemberDescriptor{
		"node-a": {Endpoint: "http://control-a/v1/control", AdminConfig: "admin.json", Directory: "/srv/a"},
		"node-b": {Endpoint: "http://control-b/v1/control", AdminConfig: "admin.json", Directory: "/srv/b"},
		"node-c": {Endpoint: "http://control-c/v1/control", AdminConfig: "admin.json", Directory: "/srv/c"},
	}
	leader := controlStatusFixture(t, "node-a", cm.Leader, 4, "node-a", operation)
	followerB := controlStatusFixture(t, "node-b", cm.Follower, 4, "node-a", operation)
	followerC := controlStatusFixture(t, "node-c", cm.Follower, 4, "node-a", operation)
	reader := func(ctx context.Context, id string, _ startedRollbackControlMemberDescriptor) (cm.MigrationAdminResult, error) {
		switch id {
		case "node-a":
			return leader, nil
		case "node-b":
			return followerB, nil
		case "node-c":
			return followerC, nil
		}
		return cm.MigrationAdminResult{}, errors.New("unknown member")
	}
	id, member, status, err := resolveStartedRollbackControlLeader(t.Context(), members, operation, "cluster-1", 500*time.Millisecond, reader)
	if err != nil {
		t.Fatalf("converged control cluster was rejected: %v", err)
	}
	if id != "node-a" || member.Endpoint != "http://control-a/v1/control" || status.Status.Term != 4 {
		t.Fatalf("resolved the wrong control leader: id=%s member=%+v status=%+v", id, member, status.Status)
	}

	reject := func(name string, mutate func(map[string]cm.MigrationAdminResult)) {
		t.Helper()
		statuses := map[string]cm.MigrationAdminResult{"node-a": leader, "node-b": followerB, "node-c": followerC}
		mutate(statuses)
		badReader := func(ctx context.Context, id string, _ startedRollbackControlMemberDescriptor) (cm.MigrationAdminResult, error) {
			result, ok := statuses[id]
			if !ok {
				return cm.MigrationAdminResult{}, errors.New("unavailable")
			}
			return result, nil
		}
		if _, _, _, err := resolveStartedRollbackControlLeader(t.Context(), members, operation, "cluster-1", 200*time.Millisecond, badReader); err == nil {
			t.Fatalf("control leader resolution accepted %s", name)
		}
	}
	reject("two ready leaders", func(statuses map[string]cm.MigrationAdminResult) {
		statuses["node-b"] = controlStatusFixture(t, "node-b", cm.Leader, 4, "node-b", operation)
	})
	reject("a follower whose leader disagrees", func(statuses map[string]cm.MigrationAdminResult) {
		statuses["node-c"] = controlStatusFixture(t, "node-c", cm.Follower, 4, "node-b", operation)
	})
	reject("a follower in a different term", func(statuses map[string]cm.MigrationAdminResult) {
		statuses["node-b"] = controlStatusFixture(t, "node-b", cm.Follower, 5, "node-a", operation)
	})
	reject("a leader without the exact hold", func(statuses map[string]cm.MigrationAdminResult) {
		other := operation
		other.Token = strings.Repeat("d", 64)
		bad := controlStatusFixture(t, "node-a", cm.Leader, 4, "node-a", operation)
		bad.Operation = &other
		statuses["node-a"] = bad
	})
	reject("a leader in a different cluster", func(statuses map[string]cm.MigrationAdminResult) {
		bad := leader
		bad.Status.ClusterID = "cluster-2"
		statuses["node-a"] = bad
	})
	reject("a weighted-raft leader", func(statuses map[string]cm.MigrationAdminResult) {
		bad := leader
		bad.Status.Consensus = "weighted-raft"
		statuses["node-a"] = bad
	})
	reject("no leader at all", func(statuses map[string]cm.MigrationAdminResult) {
		statuses["node-a"] = followerB
	})
	reject("only one member reachable without a leader", func(statuses map[string]cm.MigrationAdminResult) {
		statuses["node-a"] = followerB
		delete(statuses, "node-b")
		delete(statuses, "node-c")
	})
}
