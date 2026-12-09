package clusterruntime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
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
		completion, completionDir, intentDir := publishManifestBoundCompletion(t, root, manifest, member.NodeID, strings.Repeat(string('1'+byte(i)), 64), startedRollbackTestStableDigest, time.Date(2026, 12, 6, 16, i, 0, 0, time.UTC))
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
		completion, completionDir, _ := publishManifestBoundCompletion(t, root, manifest, member.NodeID, strings.Repeat(string('a'+byte(i)), 64), startedRollbackTestStableDigest, time.Date(2026, 12, 6, 17, i, 0, 0, time.UTC))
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

func TestHashiCorpTargetStopInventorySetStopsAllBeforeInventoryAndRetriesStoppedMembers(t *testing.T) {
	t.Setenv("TMPDIR", "/srv/compactfs-xfs/disk4")
	cfg := newMigrationRolloutFixture(t)
	manifest, err := cm.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "compactfs-target-stop-two-phase-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	client, cleanup := newHashiCorpTargetStopSupervisorFixture(t, cm.HashiCorpTargetStopRequest{CallerID: "operator-a", MemberID: "node-a", IntentPath: "/srv/compactfs-xfs/disk4/unused/intent.json", IntentSHA256: strings.Repeat("a", 64)})
	t.Cleanup(cleanup)
	stopped := make(map[string]bool, len(manifest.Members))
	stopAttempts := make(map[string]int, len(manifest.Members))
	var stateMu sync.Mutex
	entered := 0
	release := make(chan struct{})
	inventoryCalls := 0
	batchInventoryCalls := 0
	completionNowCalls := 0
	completionNowRelease := make(chan struct{})
	var completionNowOnce sync.Once
	lastMemberID := manifest.Members[len(manifest.Members)-1].NodeID
	injectCompletionFailure := true
	supervisors := make(map[string]HashiCorpTargetStopSupervisor, len(manifest.Members))
	for i, member := range manifest.Members {
		intent, intentDir := publishTwoPhaseIntent(t, root, manifest, member.NodeID, time.Date(2026, 12, 6, 18, i, 0, 0, time.UTC))
		intentSHA, err := cm.HashiCorpTargetStopIntentSHA256(intent)
		if err != nil {
			t.Fatal(err)
		}
		request, err := cm.NewHashiCorpTargetStopRequest(cm.HashiCorpTargetStopIntentPath(intentDir), intentSHA, member.NodeID, "operator-a")
		if err != nil {
			t.Fatal(err)
		}
		completionDir := filepath.Join(root, "completion", member.NodeID)
		if err := os.MkdirAll(completionDir, 0700); err != nil {
			t.Fatal(err)
		}
		memberID := member.NodeID
		supervisors[memberID] = HashiCorpTargetStopSupervisor{
			Client: client, Request: request, CompletionDirectory: completionDir, RequireInventory: true,
			CancelTarget: func(context.Context) error {
				accepted := cm.HashiCorpTargetStopAcceptedMarker{Format: "compactfs-hashicorp-target-stop-accepted-marker", FormatVersion: 1, Phase: "accepted", IntentPath: request.IntentPath, IntentSHA256: request.IntentSHA256, MemberID: request.MemberID, CallerID: request.CallerID, AcceptedAt: time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC).Format(time.RFC3339)}
				return cm.PublishHashiCorpTargetStopAcceptedMarker(intentDir, accepted)
			},
			WaitTarget: func(context.Context) (int, error) {
				stateMu.Lock()
				stopAttempts[memberID]++
				attempt := stopAttempts[memberID]
				stateMu.Unlock()
				if err := cm.PublishHashiCorpTargetStopStoppedMarker(intentDir, request, time.Date(2026, 12, 6, 18, i, 30, 0, time.UTC), nil); err != nil {
					return 0, err
				}
				stateMu.Lock()
				stopped[memberID] = true
				entered++
				allEntered := entered == len(manifest.Members)
				stateMu.Unlock()
				if allEntered {
					close(release)
				}
				<-release
				if memberID == manifest.Members[1].NodeID && attempt == 1 {
					return 0, errors.New("simulated second target stop failure after owner marker")
				}
				return 0, nil
			},
			InventoryDigests: func(context.Context) (cm.HashiCorpTargetStateDigests, error) {
				stateMu.Lock()
				inventoryCalls++
				missing := ""
				for _, candidate := range manifest.Members {
					if !stopped[candidate.NodeID] {
						missing = candidate.NodeID
						break
					}
				}
				stateMu.Unlock()
				if missing != "" {
					t.Fatalf("inventory started before member %s stopped", missing)
				}
				return cm.HashiCorpTargetStateDigests{InventorySHA256: strings.Repeat("b", 64), StableSHA256: strings.Repeat("d", 64)}, nil
			},
			Now: func() time.Time {
				stateMu.Lock()
				completionNowCalls++
				if completionNowCalls == len(manifest.Members) {
					completionNowOnce.Do(func() { close(completionNowRelease) })
				}
				stateMu.Unlock()
				select {
				case <-completionNowRelease:
				case <-time.After(2 * time.Second):
					t.Errorf("parallel completion barrier did not release")
				}
				stateMu.Lock()
				injectFailure := memberID == lastMemberID && injectCompletionFailure
				if injectFailure {
					injectCompletionFailure = false
				}
				stateMu.Unlock()
				if injectFailure {
					if err := os.RemoveAll(completionDir); err != nil {
						t.Errorf("remove last completion directory: %v", err)
					}
					if err := os.WriteFile(completionDir, []byte("completion-path-is-a-file"), 0600); err != nil {
						t.Errorf("create completion path failure marker: %v", err)
					}
				}
				return time.Date(2026, 12, 6, 18, 1, 30, 0, time.UTC)
			},
		}
	}
	set, err := NewHashiCorpTargetStopInventorySet(manifest, supervisors)
	if err != nil {
		t.Fatal(err)
	}
	set.ParallelStop = true
	set.ParallelComplete = true
	set.InventoryDigests = func(context.Context) (cm.HashiCorpTargetStateDigests, error) {
		stateMu.Lock()
		batchInventoryCalls++
		missing := ""
		for _, candidate := range manifest.Members {
			if !stopped[candidate.NodeID] {
				missing = candidate.NodeID
				break
			}
		}
		stateMu.Unlock()
		if missing != "" {
			t.Fatalf("batch inventory started before member %s stopped", missing)
		}
		return cm.HashiCorpTargetStateDigests{InventorySHA256: strings.Repeat("c", 64), StableSHA256: strings.Repeat("e", 64)}, nil
	}
	if _, err := set.RunAllStoppedThenInventory(context.Background()); err == nil {
		t.Fatal("first two-phase run unexpectedly succeeded")
	} else {
		t.Logf("first two-phase expected error: %v", err)
	}
	stateMu.Lock()
	gotEntered, gotInventory, gotBatchInventory := entered, inventoryCalls, batchInventoryCalls
	firstStopped, secondStopped := stopped[manifest.Members[0].NodeID], stopped[manifest.Members[1].NodeID]
	stateMu.Unlock()
	if gotEntered != len(manifest.Members) {
		t.Fatalf("parallel stop callbacks entered=%d want=%d", gotEntered, len(manifest.Members))
	}
	if gotInventory != 0 || gotBatchInventory != 0 {
		t.Fatalf("inventory calls after partial stop=%d batch=%d want=0", gotInventory, gotBatchInventory)
	}
	if !firstStopped || !secondStopped {
		t.Fatalf("partial stop state=%v", stopped)
	}
	if _, err := set.RunAllStoppedThenInventory(context.Background()); err == nil {
		t.Fatal("parallel completion with a post-callback publication failure unexpectedly succeeded")
	}
	stateMu.Lock()
	gotCompletionNow := completionNowCalls
	stateMu.Unlock()
	if gotCompletionNow != len(manifest.Members) {
		t.Fatalf("completion callbacks entered=%d want=%d before manifest-order error", gotCompletionNow, len(manifest.Members))
	}
	lastCompletionDirectory := filepath.Join(root, "completion", lastMemberID)
	if err := os.Remove(lastCompletionDirectory); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(lastCompletionDirectory, 0700); err != nil {
		t.Fatal(err)
	}
	completions, err := set.RunAllStoppedThenInventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	stateMu.Lock()
	gotInventory, gotBatchInventory = inventoryCalls, batchInventoryCalls
	stateMu.Unlock()
	if len(completions) != len(manifest.Members) || gotInventory != 0 || gotBatchInventory != 2 {
		t.Fatalf("completions=%d inventory=%d batch=%d", len(completions), gotInventory, gotBatchInventory)
	}
}

func publishTwoPhaseIntent(t *testing.T, root string, manifest cm.HashiCorpTargetManifest, memberID string, requestedAt time.Time) (cm.HashiCorpTargetStopIntent, string) {
	t.Helper()
	intentDir := filepath.Join(root, "intent", memberID)
	if err := os.MkdirAll(intentDir, 0700); err != nil {
		t.Fatal(err)
	}
	intent, err := cm.BuildHashiCorpTargetStopIntent(manifest, strings.Repeat("e", 32), strings.Repeat("f", 64), memberID, requestedAt)
	if err != nil {
		t.Fatal(err)
	}
	if err := cm.PublishHashiCorpTargetStopIntent(intentDir, intent); err != nil {
		t.Fatal(err)
	}
	return intent, intentDir
}
