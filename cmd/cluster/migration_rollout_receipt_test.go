package clusterruntime

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
)

func receiptBoundRolloutFixture(t *testing.T) (MigrationRolloutConfig, clusterauthority.AuthorityConversionReceipt, string) {
	t.Helper()
	cfg, membershipPath, capturePath := newWeightedMigrationRolloutFixture(t)
	root := filepath.Dir(cfg.StatePath)
	authority, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthoritySourceDirectory)
	if err != nil {
		t.Fatal(err)
	}
	target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	native, err := readNativeMigrationManifest(cfg.NativeManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	fence, err := clusterauthority.ReadMigrationFence(cfg.AuthoritySourceDirectory, strings.Repeat("a", 32))
	if err != nil {
		t.Fatal(err)
	}
	membership, err := clusterauthority.LoadWeightedSourceMembershipEvidence(membershipPath, authority)
	if err != nil {
		t.Fatal(err)
	}
	capture, err := clusterauthority.LoadMigrationSourceCapture(capturePath)
	if err != nil {
		t.Fatal(err)
	}
	image, err := clusterauthority.DecodeAuthoritySnapshotImage(capture.SourceImage)
	if err != nil {
		t.Fatal(err)
	}
	fenceRaw, err := json.Marshal(fence)
	if err != nil {
		t.Fatal(err)
	}
	fenceSum := sha256.Sum256(fenceRaw)
	membershipRaw, err := json.Marshal(membership)
	if err != nil {
		t.Fatal(err)
	}
	membershipSum := sha256.Sum256(membershipRaw)
	nativeRaw, err := json.Marshal(native)
	if err != nil {
		t.Fatal(err)
	}
	nativeSum := sha256.Sum256(nativeRaw)
	domains := make([]clusterauthority.AuthorityConversionDomain, 0, len(native.Domains))
	for _, domain := range native.Domains {
		domains = append(domains, clusterauthority.AuthorityConversionDomain{Domain: domain.Name, Applied: domain.Applied, Bytes: domain.Size, Mode: domain.Mode, SHA256: domain.SHA256})
	}
	receipt := clusterauthority.AuthorityConversionReceipt{
		Format: "compactfs-hashicorp-authority-conversion", FormatVersion: 1,
		MigrationID: strings.Repeat("c", 32), AuthorityMigrationID: authority.MigrationID, NativeMigrationID: native.MigrationID,
		SourceCutDigest: authority.SourceDigest, SourceFenceID: fence.MigrationID,
		SourceFenceDigest: hex.EncodeToString(fenceSum[:]), SourceMembershipDigest: hex.EncodeToString(membershipSum[:]), SourceConfigHash: membership.ConfigHash,
		ImageSHA256: capture.SourceImageSHA256, ImageBytes: int64(len(capture.SourceImage)), JournalEntries: image.Last, JournalHeadHash: image.HeadHash,
		NativeManifestDigest: hex.EncodeToString(nativeSum[:]), NativeDomains: domains,
		TargetDigest: target.TargetDigest, TargetGroupID: target.GroupID, TargetGeneration: target.Generation, TargetEpoch: target.Epoch, TargetMembers: target.Members,
		FreshAppliedIndex: 1, FreshAppliedTerm: 1, Phase: "prepared", CreatedAt: "2026-12-03T01:02:03Z",
	}
	receiptPath := filepath.Join(root, "conversion-receipt.json")
	if err := clusterauthority.PublishAuthorityConversionReceipt(receiptPath, receipt); err != nil {
		t.Fatal(err)
	}
	// Receipt promotion requires one distinct prepared Authority root per target
	// member. Only the canonical migration manifest is needed before Step.
	authorityRaw, err := os.ReadFile(filepath.Join(cfg.AuthoritySourceDirectory, "authority-migration.json"))
	if err != nil {
		t.Fatal(err)
	}
	destinations := make(map[string]string, len(target.Members))
	quarantines := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		destination := filepath.Join(root, "receipt-authority", member.NodeID)
		if err := os.MkdirAll(destination, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(destination, "authority-migration.json"), authorityRaw, 0600); err != nil {
			t.Fatal(err)
		}
		destinations[member.NodeID] = destination
		quarantines[member.NodeID] = filepath.Join(root, "receipt-quarantine", member.NodeID)
	}
	primary := target.Members[0].NodeID
	destinations[primary] = cfg.AuthorityDestinationDirectory
	quarantines[primary] = cfg.AuthorityQuarantineDirectory
	if err := clusterauthority.PublishHashiCorpTargetManifest(clusterauthority.HashiCorpTargetManifestPath(cfg.AuthorityDestinationDirectory), target); err != nil {
		t.Fatal(err)
	}
	cfg.HashiCorpConversionReceiptPath = receiptPath
	cfg.HashiCorpAuthorityDestinationDirectories = destinations
	cfg.HashiCorpAuthorityQuarantineDirectories = quarantines
	return cfg, receipt, capturePath
}

// This fixture exercises the source-fence identity binding with a real
// weighted fence, membership sidecar and native manifest. Its conversion
// payload fields are intentionally synthetic; it is not conversion evidence.
func TestMigrationRolloutSyntheticReceiptSourceFenceBindsInitialStateID(t *testing.T) {
	cfg, receipt, capturePath := receiptBoundRolloutFixture(t)
	cfg.HashiCorpSourceCapturePath = capturePath
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := r.Step(t.Context()); err != nil || done {
		t.Fatalf("synthetic receipt source-fence Step: done=%t err=%v", done, err)
	}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("valid receipt state exists=%t err=%v", exists, err)
	}
	if state.MigrationID != receipt.SourceFenceID {
		t.Fatalf("initial rollout ID=%q want durable source fence=%q", state.MigrationID, receipt.SourceFenceID)
	}
	if state.FormatVersion != migrationRolloutSourceCaptureReceiptVersion || state.HashiCorpSourceCaptureSHA256 == "" {
		t.Fatalf("source capture receipt lane did not persist v10 identity: %+v", state)
	}
	if state.Phase != migrationRolloutPhaseReady {
		t.Fatalf("initial phase=%q", state.Phase)
	}
}

func TestMigrationRolloutSyntheticReceiptSourceFenceRejectsBeforeStateAndCommand(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*clusterauthority.AuthorityConversionReceipt)
	}{
		{name: "fence-digest", mutate: func(receipt *clusterauthority.AuthorityConversionReceipt) {
			receipt.SourceFenceDigest = strings.Repeat("0", 64)
		}},
		{name: "native-id", mutate: func(receipt *clusterauthority.AuthorityConversionReceipt) {
			receipt.NativeMigrationID = strings.Repeat("d", 32)
		}},
		{name: "membership-digest", mutate: func(receipt *clusterauthority.AuthorityConversionReceipt) {
			receipt.SourceMembershipDigest = strings.Repeat("e", 64)
		}},
		{name: "capture-image", mutate: func(receipt *clusterauthority.AuthorityConversionReceipt) {
			receipt.ImageSHA256 = strings.Repeat("0", 64)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, receipt, capturePath := receiptBoundRolloutFixture(t)
			if tc.name == "capture-image" {
				cfg.HashiCorpSourceCapturePath = capturePath
			}
			tc.mutate(&receipt)
			if err := os.Remove(cfg.HashiCorpConversionReceiptPath); err != nil {
				t.Fatal(err)
			}
			if err := clusterauthority.PublishAuthorityConversionReceipt(cfg.HashiCorpConversionReceiptPath, receipt); err != nil {
				t.Fatal(err)
			}
			r, err := NewMigrationRollout(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRollout) {
				t.Fatalf("tampered %s accepted: %v", tc.name, err)
			}
			if _, err := os.Stat(cfg.StatePath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("tampered %s wrote state: %v", tc.name, err)
			}
			if raw, readErr := os.ReadFile(os.Getenv("CPFS_MIGRATION_TEST_LOG")); readErr == nil && len(raw) != 0 {
				t.Fatalf("tampered %s invoked external command: %q", tc.name, raw)
			}
		})
	}
}

func TestMigrationRolloutReceiptStateIDMismatchBlocksStepButStatusAndRollbackRemainAvailable(t *testing.T) {
	cfg, _, _ := receiptBoundRolloutFixture(t)
	r, err := NewMigrationRollout(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, _, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	state.MigrationID = strings.Repeat("9", 32)
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Step(t.Context()); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("mismatched receipt rollout ID advanced: %v", err)
	}
	status, exists, err := r.Status()
	if err != nil || !exists || status.MigrationID != strings.Repeat("9", 32) {
		t.Fatalf("Status unavailable after mismatch: exists=%t status=%+v err=%v", exists, status, err)
	}
	// Rollback remains governed by its existing proof/quarantine gates; this
	// assertion only verifies the new Step-only check does not block entry.
	if err := r.Rollback(t.Context()); err == nil {
		t.Fatal("synthetic mismatched receipt rollback unexpectedly completed")
	}
}

func TestMigrationRolloutConversionReceiptRejectsPairedSource(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	cfg.HashiCorpConversionReceiptPath = filepath.Join(filepath.Dir(cfg.StatePath), "paired-receipt.json")
	authority, err := clusterauthority.LoadAuthorityMigrationManifest(cfg.AuthoritySourceDirectory)
	if err != nil {
		t.Fatal(err)
	}
	target, err := clusterauthority.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	native, err := readNativeMigrationManifest(cfg.NativeManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	r := &MigrationRollout{cfg: cfg}
	if _, _, err := r.bindHashiCorpConversionReceipt(authority, target, native.MigrationID); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("paired source conversion receipt was accepted: %v", err)
	}
}
