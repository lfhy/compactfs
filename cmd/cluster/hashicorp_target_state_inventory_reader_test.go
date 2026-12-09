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

func TestHashiCorpTargetStateInventoryReaderBindsAndHashesReadOnlyState(t *testing.T) {
	t.Setenv("TMPDIR", "/srv/compactfs-xfs/disk4")
	cfg := newMigrationRolloutFixture(t)
	authorityManifest, err := cm.LoadAuthorityMigrationManifest(cfg.AuthorityDestinationDirectory)
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "compactfs-target-inventory-reader-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	manifestPath, _, directories := writeRolloutTargetState(t, root, authorityManifest)
	target, err := cm.LoadHashiCorpTargetManifest(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	created := time.Date(2026, 12, 6, 19, 0, 0, 0, time.UTC)
	reader, err := NewHashiCorpTargetStateInventoryReader(target, directories, func() time.Time { return created })
	if err != nil {
		t.Fatal(err)
	}
	wantInventory, err := cm.InspectHashiCorpTargetState(target, directories, created)
	if err != nil {
		t.Fatal(err)
	}
	want, err := cm.HashiCorpTargetStateInventorySHA256(target, wantInventory)
	if err != nil {
		t.Fatal(err)
	}
	wantStable, err := cm.HashiCorpTargetStateStableSHA256(target, wantInventory)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reader.Read(context.Background())
	if err != nil || got.InventorySHA256 != want || got.StableSHA256 != wantStable {
		t.Fatalf("reader digests=%+v want=%q/%q err=%v", got, want, wantStable, err)
	}
	// Construction copies the map; caller mutation cannot redirect the read.
	for memberID := range directories {
		directories[memberID] = filepath.Join(root, "missing", memberID)
		break
	}
	if retried, err := reader.Read(context.Background()); err != nil || retried.InventorySHA256 != want || retried.StableSHA256 != wantStable {
		t.Fatalf("copied reader digests=%+v want=%q/%q err=%v", retried, want, wantStable, err)
	}
	if _, err := reader.Read(nil); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("nil context error=%v", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := reader.Read(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled context error=%v", err)
	}

	first := target.Members[0].NodeID
	if err := os.WriteFile(filepath.Join(reader.directories[first], "engine-identity.json"), []byte("tampered"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Read(context.Background()); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("identity drift error=%v", err)
	}
}

func TestNewHashiCorpTargetStopInventorySetWithStateDirectoriesBindsBatchReader(t *testing.T) {
	t.Setenv("TMPDIR", "/srv/compactfs-xfs/disk4")
	cfg := newMigrationRolloutFixture(t)
	authorityManifest, err := cm.LoadAuthorityMigrationManifest(cfg.AuthorityDestinationDirectory)
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "compactfs-target-inventory-builder-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	manifestPath, _, stateDirectories := writeRolloutTargetState(t, root, authorityManifest)
	target, err := cm.LoadHashiCorpTargetManifest(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	supervisors := make(map[string]HashiCorpTargetStopSupervisor, len(target.Members))
	for _, member := range target.Members {
		intent, intentDirectory := publishTwoPhaseIntent(t, root, target, member.NodeID, time.Date(2026, 12, 6, 19, 10, 0, 0, time.UTC))
		intentSHA, err := cm.HashiCorpTargetStopIntentSHA256(intent)
		if err != nil {
			t.Fatal(err)
		}
		request, err := cm.NewHashiCorpTargetStopRequest(cm.HashiCorpTargetStopIntentPath(intentDirectory), intentSHA, member.NodeID, "operator-builder")
		if err != nil {
			t.Fatal(err)
		}
		completionDirectory := filepath.Join(root, "completion", member.NodeID)
		if err := os.MkdirAll(completionDirectory, 0700); err != nil {
			t.Fatal(err)
		}
		supervisors[member.NodeID] = HashiCorpTargetStopSupervisor{Request: request, CompletionDirectory: completionDirectory, RequireInventory: true}
	}
	now := time.Date(2026, 12, 6, 19, 11, 0, 0, time.UTC)
	set, err := NewHashiCorpTargetStopInventorySetWithStateDirectories(target, supervisors, stateDirectories, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	wantInventory, err := cm.InspectHashiCorpTargetState(target, stateDirectories, now)
	if err != nil {
		t.Fatal(err)
	}
	want, err := cm.HashiCorpTargetStateInventorySHA256(target, wantInventory)
	if err != nil {
		t.Fatal(err)
	}
	wantStable, err := cm.HashiCorpTargetStateStableSHA256(target, wantInventory)
	if err != nil {
		t.Fatal(err)
	}
	got, err := set.InventoryDigests(context.Background())
	if err != nil || got.InventorySHA256 != want || got.StableSHA256 != wantStable {
		t.Fatalf("builder batch digests=%+v want=%q/%q err=%v", got, want, wantStable, err)
	}
}

func TestNewHashiCorpTargetStateInventoryReaderRejectsLooseMaps(t *testing.T) {
	t.Setenv("TMPDIR", "/srv/compactfs-xfs/disk4")
	cfg := newMigrationRolloutFixture(t)
	authorityManifest, err := cm.LoadAuthorityMigrationManifest(cfg.AuthorityDestinationDirectory)
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "compactfs-target-inventory-reader-negative-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	manifestPath, _, directories := writeRolloutTargetState(t, root, authorityManifest)
	target, err := cm.LoadHashiCorpTargetManifest(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]map[string]string{
		"missing": func() map[string]string {
			got := make(map[string]string, len(directories)-1)
			for memberID, directory := range directories {
				if memberID != target.Members[0].NodeID {
					got[memberID] = directory
				}
			}
			return got
		}(),
		"extra": func() map[string]string {
			got := make(map[string]string, len(directories)+1)
			for memberID, directory := range directories {
				got[memberID] = directory
			}
			got["foreign"] = filepath.Join(root, "foreign")
			return got
		}(),
		"empty": func() map[string]string {
			got := make(map[string]string, len(directories))
			for memberID, directory := range directories {
				got[memberID] = directory
			}
			got[target.Members[0].NodeID] = "  "
			return got
		}(),
	}
	for name, candidate := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := NewHashiCorpTargetStateInventoryReader(target, candidate, nil); !errors.Is(err, ErrMigrationRolloutProof) {
				t.Fatalf("loose map error=%v", err)
			}
		})
	}
	if _, err := NewHashiCorpTargetStateInventoryReader(target, map[string]string{target.Members[0].NodeID: strings.Repeat("x", 2)}, nil); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("partial map error=%v", err)
	}
}
