package authority

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

func TestHashiCorpFirstStartActivationHoldReleaseNoReplace(t *testing.T) {
	f := newConversionReceiptFixture(t)
	directory := t.TempDir()
	rolloutID := strings.Repeat("a", migrationIdentityLength)
	hold, err := BuildHashiCorpFirstStartActivationHold(rolloutID, f.authority, f.target,
		strings.Repeat("b", 64), strings.Repeat("c", 64), time.Date(2026, 11, 30, 2, 3, 4, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartActivationHold(directory, hold); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartActivationHold(directory, hold); err != nil {
		t.Fatalf("exact hold retry: %v", err)
	}
	held, err := HashiCorpFirstStartActivationHeld(directory)
	if err != nil || !held {
		t.Fatalf("held=%t err=%v, want held", held, err)
	}
	releasedAt := time.Date(2026, 11, 30, 2, 4, 5, 0, time.UTC)
	if err := PublishHashiCorpFirstStartActivationRelease(directory, hold, strings.Repeat("d", 64), releasedAt); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartActivationRelease(directory, hold, strings.Repeat("d", 64), releasedAt); err != nil {
		t.Fatalf("exact release retry: %v", err)
	}
	released, err := HashiCorpFirstStartActivationReleased(directory)
	if err != nil || !released {
		t.Fatalf("released=%t err=%v, want released", released, err)
	}
	held, err = HashiCorpFirstStartActivationHeld(directory)
	if err != nil || held {
		t.Fatalf("held=%t err=%v after release", held, err)
	}
	if err := os.WriteFile(filepath.Join(directory, hashicorpFirstStartActivationReleaseFile), []byte("tampered"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := HashiCorpFirstStartActivationReleased(directory); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("tampered release accepted: %v", err)
	}
}

func TestHashiCorpFirstStartActivationReleaseRequiresHold(t *testing.T) {
	directory := t.TempDir()
	if _, err := HashiCorpFirstStartActivationReleased(directory); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("missing hold accepted: %v", err)
	}
}

func firstStartActivationFixture(t *testing.T) (conversionReceiptFixture, HashiCorpFirstStartActivationHold, HashiCorpFirstStartRestore, string) {
	t.Helper()
	f := newConversionReceiptFixture(t)
	directory := t.TempDir()
	seed := firstStartSeedInventory(f.target)
	seedDigest, err := HashiCorpAuthoritySeedInventorySHA256(f.target, seed)
	if err != nil {
		t.Fatal(err)
	}
	sidecar, err := BuildHashiCorpFirstStartRestore(f.authority, f.target, f.receipt, seed, f.target.Members[0].NodeID, time.Date(2026, 12, 1, 2, 3, 4, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartRestore(HashiCorpFirstStartRestorePath(directory), sidecar); err != nil {
		t.Fatal(err)
	}
	rolloutID := strings.Repeat("a", migrationIdentityLength)
	hold, err := BuildHashiCorpFirstStartActivationHold(rolloutID, f.authority, f.target, strings.Repeat("b", 64), seedDigest, time.Date(2026, 12, 1, 2, 3, 5, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartActivationHold(directory, hold); err != nil {
		t.Fatal(err)
	}
	return f, hold, sidecar, directory
}

func TestHashiCorpFirstStartActivationCompletionCrashWindow(t *testing.T) {
	f, hold, _, directory := firstStartActivationFixture(t)
	// Node.Start may have durably advanced this marker before the activation
	// callback. It must not clear the first-start gate by itself.
	if err := os.WriteFile(filepath.Join(directory, "bootstrap-state.json"), []byte(`{"state":"complete"}`), 0600); err != nil {
		t.Fatal(err)
	}
	pending, err := hashicorpFirstStartActivationPending(directory)
	if err != nil || !pending {
		t.Fatalf("completed bootstrap without release pending=%t err=%v, want pending", pending, err)
	}
	releasedAt := time.Date(2026, 12, 1, 2, 3, 6, 0, time.UTC)
	if err := PublishHashiCorpFirstStartActivationRelease(directory, hold, strings.Repeat("d", 64), releasedAt); err != nil {
		t.Fatal(err)
	}
	pending, err = hashicorpFirstStartActivationPending(directory)
	if err != nil || !pending {
		t.Fatalf("release before callback pending=%t err=%v, want pending", pending, err)
	}
	completed, err := HashiCorpFirstStartActivationCompleted(directory)
	if err != nil || completed {
		t.Fatalf("release before completion completed=%t err=%v, want incomplete", completed, err)
	}
	completedAt := time.Date(2026, 12, 1, 2, 3, 7, 0, time.UTC)
	if err := PublishHashiCorpFirstStartActivationComplete(directory, 9, completedAt); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartActivationComplete(directory, 9, completedAt); err != nil {
		t.Fatalf("exact completion retry: %v", err)
	}
	completed, err = HashiCorpFirstStartActivationCompleted(directory)
	if err != nil || !completed {
		t.Fatalf("completed=%t err=%v, want complete", completed, err)
	}
	validated, exists, err := loadValidatedHashiCorpFirstStartActivationComplete(directory)
	if err != nil || !exists || validated.ActivatedTerm != 9 || validated.ActivatedAt != completedAt.Format(time.RFC3339) {
		t.Fatalf("validated completion record=%+v exists=%t err=%v", validated, exists, err)
	}
	pending, err = hashicorpFirstStartActivationPending(directory)
	if err != nil || pending {
		t.Fatalf("completed marker pending=%t err=%v, want released", pending, err)
	}

	releasePath := HashiCorpFirstStartActivationReleasePath(directory)
	release, err := loadHashiCorpFirstStartActivationRelease(directory)
	if err != nil {
		t.Fatal(err)
	}
	release.CompletedInventorySHA256 = strings.Repeat("e", 64)
	releaseRaw, err := MarshalHashiCorpFirstStartActivationRelease(release)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(releasePath, releaseRaw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := HashiCorpFirstStartActivationCompleted(directory); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("drifted release accepted by completion marker: %v", err)
	}

	// A completion marker with a changed release digest is independently
	// rejected even when the release still has a valid schema.
	_, hold2, _, directory2 := firstStartActivationFixture(t)
	if err := PublishHashiCorpFirstStartActivationRelease(directory2, hold2, strings.Repeat("d", 64), releasedAt); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartActivationComplete(directory2, 9, completedAt); err != nil {
		t.Fatal(err)
	}
	completePath := HashiCorpFirstStartActivationCompletePath(directory2)
	complete, err := LoadHashiCorpFirstStartActivationComplete(completePath)
	if err != nil {
		t.Fatal(err)
	}
	complete.ReleaseSHA256 = strings.Repeat("f", 64)
	completeRaw, err := MarshalHashiCorpFirstStartActivationComplete(complete)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(completePath, completeRaw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := HashiCorpFirstStartActivationCompleted(directory2); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("tampered completion marker accepted: %v", err)
	}
	if record, exists, err := loadValidatedHashiCorpFirstStartActivationComplete(directory2); !errors.Is(err, ErrMigrationMismatch) || exists || record != (HashiCorpFirstStartActivationComplete{}) {
		t.Fatalf("tampered completion exposed an unvalidated record: record=%+v exists=%t err=%v", record, exists, err)
	}

	_ = f
}

func TestHashiCorpFirstStartActivationPendingRejectsOrphanMarkers(t *testing.T) {
	directory := t.TempDir()
	if err := os.WriteFile(HashiCorpFirstStartActivationHoldPath(directory), []byte(`orphan`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := hashicorpFirstStartActivationPending(directory); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("orphan hold marker accepted: %v", err)
	}
	if err := os.Remove(HashiCorpFirstStartActivationHoldPath(directory)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(HashiCorpFirstStartActivationCompletePath(directory), []byte(`orphan`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := hashicorpFirstStartActivationPending(directory); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("orphan completion marker accepted: %v", err)
	}
}

func TestHashiCorpFirstStartRestoreRuntimeBindsReceiptAndNode(t *testing.T) {
	f, hold, sidecar, directory := firstStartActivationFixture(t)
	if err := os.WriteFile(filepath.Join(directory, authorityMigrationFile), mustJSON(t, f.authority), 0600); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetManifest(HashiCorpTargetManifestPath(directory), f.target); err != nil {
		t.Fatal(err)
	}
	if err := PublishAuthorityConversionReceipt(AuthorityConversionReceiptPath(directory), f.receipt); err != nil {
		t.Fatal(err)
	}
	a := &Authority{cfg: Config{Directory: directory, NodeID: sidecar.NodeID}}
	if err := a.validateHashiCorpFirstStartRestoreRuntime(); err != nil {
		t.Fatalf("valid sidecar rejected: %v", err)
	}
	changed := sidecar
	changed.NodeID = "other-member"
	raw, err := json.Marshal(changed)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(HashiCorpFirstStartRestorePath(directory), raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.validateHashiCorpFirstStartRestoreRuntime(); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("NodeID-drifted sidecar accepted: %v", err)
	}
	_ = hold
}

func TestHashiCorpFirstStartRestoreRuntimeRejectsSeedStateDrift(t *testing.T) {
	f := newConversionReceiptFixture(t)
	payload, err := EncodeAuthoritySnapshotImage(f.image)
	if err != nil {
		t.Fatal(err)
	}
	memberRoots := make(map[string]string, len(f.target.Members))
	memberStates := make(map[string]string, len(f.target.Members))
	staticMembers := make([]hashicorpraft.Member, 0, len(f.target.Members))
	for _, member := range f.target.Members {
		staticMembers = append(staticMembers, hashicorpraft.Member{ID: member.NodeID, Address: member.Address})
	}
	seedMembers := make([]HashiCorpTargetStateRecord, 0, len(f.target.Members))
	for _, member := range f.target.Members {
		root := filepath.Join(t.TempDir(), member.NodeID)
		state := filepath.Join(root, hashicorpStateDirName)
		if err := os.MkdirAll(state, 0700); err != nil {
			t.Fatal(err)
		}
		if _, err := hashicorpraft.PrepareFreshStaticSnapshot(hashicorpraft.FreshSnapshotSpec{
			Dir: state,
			Identity: hashicorpraft.IdentitySpec{
				ClusterID: f.target.ClusterID, NodeID: member.NodeID, PeerNodeID: member.PeerNodeID,
				Incarnation: member.Incarnation, Epoch: member.Epoch, GroupID: f.target.GroupID,
				Generation: f.target.Generation, Members: staticMembers,
			},
			Payload: payload, PayloadSHA256: AuthoritySnapshotImageSHA256(payload),
		}); err != nil {
			t.Fatal(err)
		}
		record, err := inspectHashiCorpAuthoritySeedMember(f.target, member, state)
		if err != nil {
			t.Fatal(err)
		}
		seedMembers = append(seedMembers, record)
		memberRoots[member.NodeID], memberStates[member.NodeID] = root, state
	}
	seed := HashiCorpAuthoritySeedInventory{
		Format: hashicorpAuthoritySeedInventoryFormat, FormatVersion: hashicorpAuthoritySeedInventoryVersion,
		MigrationID: f.target.MigrationID, TargetDigest: f.target.TargetDigest, Members: seedMembers,
		CreatedAt: "2026-12-01T02:03:05Z",
	}
	seedDigest, err := HashiCorpAuthoritySeedInventorySHA256(f.target, seed)
	if err != nil {
		t.Fatal(err)
	}
	member := f.target.Members[0]
	directory := memberRoots[member.NodeID]
	if err := os.WriteFile(filepath.Join(directory, authorityMigrationFile), mustJSON(t, f.authority), 0600); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetManifest(HashiCorpTargetManifestPath(directory), f.target); err != nil {
		t.Fatal(err)
	}
	if err := PublishAuthorityConversionReceipt(AuthorityConversionReceiptPath(directory), f.receipt); err != nil {
		t.Fatal(err)
	}
	sidecar, err := BuildHashiCorpFirstStartRestore(f.authority, f.target, f.receipt, seed, member.NodeID, time.Date(2026, 12, 1, 2, 3, 6, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartRestore(HashiCorpFirstStartRestorePath(directory), sidecar); err != nil {
		t.Fatal(err)
	}
	hold, err := BuildHashiCorpFirstStartActivationHold(strings.Repeat("a", migrationIdentityLength), f.authority, f.target, strings.Repeat("b", 64), seedDigest, time.Date(2026, 12, 1, 2, 3, 7, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartActivationHold(directory, hold); err != nil {
		t.Fatal(err)
	}
	a := &Authority{cfg: Config{Directory: directory, NodeID: member.NodeID}}
	if err := a.validateHashiCorpFirstStartRestoreRuntime(); err != nil {
		t.Fatalf("valid initializing seed rejected: %v", err)
	}
	if err := os.WriteFile(filepath.Join(memberStates[member.NodeID], hashicorpStoreFileName), []byte("tampered-seed"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.validateHashiCorpFirstStartRestoreRuntime(); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("tampered initializing seed accepted: %v", err)
	}
}

func TestHashiCorpFirstStartActivationAttemptBindsRelease(t *testing.T) {
	_, hold, _, directory := firstStartActivationFixture(t)
	releasedAt := time.Date(2026, 12, 1, 2, 5, 6, 0, time.UTC)
	if err := PublishHashiCorpFirstStartActivationRelease(directory, hold, strings.Repeat("d", 64), releasedAt); err != nil {
		t.Fatal(err)
	}
	attempted, err := hashicorpFirstStartActivationAttempted(directory)
	if err != nil || attempted {
		t.Fatalf("attempted=%t err=%v before marker", attempted, err)
	}
	attemptedAt := time.Date(2026, 12, 1, 2, 5, 7, 0, time.UTC)
	if err := PublishHashiCorpFirstStartActivationAttempt(directory, attemptedAt); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartActivationAttempt(directory, attemptedAt); err != nil {
		t.Fatalf("exact attempt retry: %v", err)
	}
	attempted, err = hashicorpFirstStartActivationAttempted(directory)
	if err != nil || !attempted {
		t.Fatalf("attempted=%t err=%v after marker", attempted, err)
	}
	release, err := loadHashiCorpFirstStartActivationRelease(directory)
	if err != nil {
		t.Fatal(err)
	}
	release.CompletedInventorySHA256 = strings.Repeat("e", 64)
	releaseRaw, err := MarshalHashiCorpFirstStartActivationRelease(release)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(HashiCorpFirstStartActivationReleasePath(directory), releaseRaw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := hashicorpFirstStartActivationAttempted(directory); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("release drift accepted by attempt marker: %v", err)
	}
}
