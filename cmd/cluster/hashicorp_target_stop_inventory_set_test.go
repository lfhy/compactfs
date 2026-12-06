package clusterruntime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestHashiCorpTargetStopInventorySetRunsManifestOrderAndRetriesMarkers(t *testing.T) {
	t.Setenv("TMPDIR", "/srv/compactfs-xfs/disk4")
	cfg := newMigrationRolloutFixture(t)
	manifest, err := cm.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "compactfs-target-stop-set-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	supervisors := make(map[string]HashiCorpTargetStopSupervisor, len(manifest.Members))
	for i, member := range manifest.Members {
		completion, completionDir, intentDir := publishManifestBoundCompletion(t, root, manifest, member.NodeID, strings.Repeat(string('1'+byte(i)), 64), time.Date(2026, 12, 6, 16, i, 0, 0, time.UTC))
		request, err := cm.NewHashiCorpTargetStopRequest(completion.IntentPath, completion.StopIntentSHA256, member.NodeID, completion.SupervisorID)
		if err != nil {
			t.Fatal(err)
		}
		if request.IntentPath != cm.HashiCorpTargetStopIntentPath(intentDir) {
			t.Fatalf("intent path=%q want=%q", request.IntentPath, cm.HashiCorpTargetStopIntentPath(intentDir))
		}
		calls := 0
		supervisors[member.NodeID] = HashiCorpTargetStopSupervisor{
			Request: request, CompletionDirectory: completionDir, RequireInventory: true,
			CancelTarget: func(context.Context) error { calls++; return nil },
			WaitTarget:   func(context.Context) (int, error) { calls++; return 0, nil },
		}
	}
	set, err := NewHashiCorpTargetStopInventorySet(manifest, supervisors)
	if err != nil {
		t.Fatal(err)
	}
	got, err := set.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(manifest.Members) {
		t.Fatalf("completion count=%d want=%d", len(got), len(manifest.Members))
	}
	for i, member := range manifest.Members {
		if got[i].MemberID != member.NodeID || got[i].Identity != member.Incarnation || got[i].Completion.MemberID != member.NodeID || got[i].Completion.TargetStateInventorySHA256 == "" {
			t.Fatalf("completion[%d]=%+v member=%+v", i, got[i], member)
		}
	}
	manifest.Members[0].NodeID = "caller-mutated"
	// The constructor copies the map. Removing a caller entry cannot remove
	// the durable, idempotent supervisor used by a retry.
	delete(supervisors, manifest.Members[0].NodeID)
	retried, err := set.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, retried) {
		t.Fatalf("retry completions changed\nfirst=%+v\nretry=%+v", got, retried)
	}
}

func TestHashiCorpTargetStopInventorySetRejectsLooseBindings(t *testing.T) {
	t.Setenv("TMPDIR", "/srv/compactfs-xfs/disk4")
	cfg := newMigrationRolloutFixture(t)
	manifest, err := cm.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "compactfs-target-stop-set-negative-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	base := make(map[string]HashiCorpTargetStopSupervisor, len(manifest.Members))
	for i, member := range manifest.Members {
		completion, completionDir, _ := publishManifestBoundCompletion(t, root, manifest, member.NodeID, strings.Repeat(string('a'+byte(i)), 64), time.Date(2026, 12, 6, 17, i, 0, 0, time.UTC))
		request, err := cm.NewHashiCorpTargetStopRequest(completion.IntentPath, completion.StopIntentSHA256, member.NodeID, completion.SupervisorID)
		if err != nil {
			t.Fatal(err)
		}
		base[member.NodeID] = HashiCorpTargetStopSupervisor{
			Request: request, CompletionDirectory: completionDir, RequireInventory: true,
			CancelTarget: func(context.Context) error { return nil },
			WaitTarget:   func(context.Context) (int, error) { return 0, nil },
		}
	}
	cases := map[string]map[string]HashiCorpTargetStopSupervisor{
		"missing": func() map[string]HashiCorpTargetStopSupervisor {
			got := make(map[string]HashiCorpTargetStopSupervisor, len(base)-1)
			for id, supervisor := range base {
				if id != manifest.Members[0].NodeID {
					got[id] = supervisor
				}
			}
			return got
		}(),
		"extra": func() map[string]HashiCorpTargetStopSupervisor {
			got := make(map[string]HashiCorpTargetStopSupervisor, len(base)+1)
			for id, supervisor := range base {
				got[id] = supervisor
			}
			got["foreign"] = base[manifest.Members[0].NodeID]
			return got
		}(),
		"legacy inventory": func() map[string]HashiCorpTargetStopSupervisor {
			got := make(map[string]HashiCorpTargetStopSupervisor, len(base))
			for id, supervisor := range base {
				got[id] = supervisor
			}
			first := manifest.Members[0].NodeID
			legacy := got[first]
			legacy.RequireInventory = false
			got[first] = legacy
			return got
		}(),
	}
	for name, supervisors := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := NewHashiCorpTargetStopInventorySet(manifest, supervisors); err == nil {
				t.Fatal("loose supervisor set was accepted")
			} else if !errors.Is(err, ErrMigrationRolloutProof) {
				t.Fatalf("error=%v lost proof classification", err)
			}
		})
	}

	bad := base[manifest.Members[0].NodeID]
	bad.Request.MemberID = manifest.Members[1].NodeID
	bad.Request.IntentPath = filepath.Clean(bad.Request.IntentPath)
	if _, err := NewHashiCorpTargetStopInventorySet(manifest, func() map[string]HashiCorpTargetStopSupervisor {
		got := make(map[string]HashiCorpTargetStopSupervisor, len(base))
		for id, supervisor := range base {
			got[id] = supervisor
		}
		got[manifest.Members[0].NodeID] = bad
		return got
	}()); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("member mismatch error=%v", err)
	}
}
