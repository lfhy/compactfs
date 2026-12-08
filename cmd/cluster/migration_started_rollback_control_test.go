package clusterruntime

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func startedRollbackControlFixture(t *testing.T) (MigrationRolloutConfig, cm.HashiCorpTargetManifest, string) {
	t.Helper()
	cfg := newMigrationRolloutFixture(t)
	target, err := cm.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := cm.InspectHashiCorpTargetState(target, cfg.HashiCorpTargetStateDirectories, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	digest, err := cm.HashiCorpTargetStateInventorySHA256(target, inventory)
	if err != nil {
		t.Fatal(err)
	}
	return cfg, target, digest
}

func TestPrepareStartedRollbackControlCopiesIsExactAndIdempotent(t *testing.T) {
	cfg, target, digest := startedRollbackControlFixture(t)
	root := t.TempDir()
	controls := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		controls[member.NodeID] = filepath.Join(root, "control", member.NodeID)
	}
	manifestPath := filepath.Join(root, "control-manifest.json")
	copyCfg := StartedRollbackControlCopyConfig{
		Target: target, MigrationID: strings.Repeat("1", 32), AuthorityMigrationID: strings.Repeat("2", 32),
		NativeMigrationID: strings.Repeat("3", 32), TargetProofSHA256: strings.Repeat("4", 64),
		SourceDirectories: cfg.HashiCorpTargetStateDirectories, ControlDirectories: controls,
		ExpectedInventorySHA256: digest, ManifestPath: manifestPath,
		Now: func() time.Time { return time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC) },
	}
	manifest, err := PrepareStartedRollbackControlCopies(t.Context(), copyCfg)
	if err != nil {
		t.Fatalf("prepare control copies: %v", err)
	}
	firstDigest, err := MigrationStartedRollbackControlManifestSHA256(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if manifest.InventorySHA256 != digest || len(manifest.Members) != len(target.Members) {
		t.Fatalf("control manifest does not bind the proved inventory: %+v", manifest)
	}
	for _, member := range manifest.Members {
		if member.Source != cfg.HashiCorpTargetStateDirectories[member.MemberID] || member.Destination != controls[member.MemberID] {
			t.Fatalf("control manifest member paths drifted: %+v", member)
		}
	}
	loaded, err := LoadMigrationStartedRollbackControlManifest(manifestPath)
	if err != nil {
		t.Fatalf("reload control manifest: %v", err)
	}
	loadedDigest, err := MigrationStartedRollbackControlManifestSHA256(loaded)
	if err != nil || loadedDigest != firstDigest {
		t.Fatalf("control manifest digest drift: %s != %s err=%v", loadedDigest, firstDigest, err)
	}
	copied, err := cm.InspectHashiCorpTargetState(target, controls, time.Now().UTC())
	if err != nil {
		t.Fatalf("inspect copied control roots: %v", err)
	}
	copiedDigest, err := cm.HashiCorpTargetStateInventorySHA256(target, copied)
	if err != nil || copiedDigest != digest {
		t.Fatalf("control copies do not reproduce the stopped digest: %s != %s err=%v", copiedDigest, digest, err)
	}
	original, err := cm.InspectHashiCorpTargetState(target, cfg.HashiCorpTargetStateDirectories, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if originalDigest, err := cm.HashiCorpTargetStateInventorySHA256(target, original); err != nil || originalDigest != digest {
		t.Fatalf("copying changed the stopped originals: %s != %s err=%v", originalDigest, digest, err)
	}

	// The same config must be retryable without rewriting the record or
	// duplicating bytes.
	retry, err := PrepareStartedRollbackControlCopies(t.Context(), copyCfg)
	if err != nil {
		t.Fatalf("retry control copies: %v", err)
	}
	retryDigest, err := MigrationStartedRollbackControlManifestSHA256(retry)
	if err != nil || retryDigest != firstDigest {
		t.Fatalf("retry control manifest changed: %s != %s err=%v", retryDigest, firstDigest, err)
	}
}

func TestPrepareStartedRollbackControlCopiesRejectsDrift(t *testing.T) {
	cfg, target, digest := startedRollbackControlFixture(t)
	root := t.TempDir()
	controls := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		controls[member.NodeID] = filepath.Join(root, "control", member.NodeID)
	}
	base := StartedRollbackControlCopyConfig{
		Target: target, MigrationID: strings.Repeat("1", 32), AuthorityMigrationID: strings.Repeat("2", 32),
		NativeMigrationID: strings.Repeat("3", 32), TargetProofSHA256: strings.Repeat("4", 64),
		SourceDirectories: cfg.HashiCorpTargetStateDirectories, ControlDirectories: controls,
		ExpectedInventorySHA256: digest, ManifestPath: filepath.Join(root, "manifest.json"),
	}
	t.Run("wrong inventory", func(t *testing.T) {
		bad := base
		bad.ExpectedInventorySHA256 = strings.Repeat("a", 64)
		if _, err := PrepareStartedRollbackControlCopies(t.Context(), bad); err == nil {
			t.Fatal("control copy accepted a different post-stop inventory")
		}
	})
	t.Run("source and control overlap", func(t *testing.T) {
		bad := base
		bad.ControlDirectories = map[string]string{}
		for member, source := range cfg.HashiCorpTargetStateDirectories {
			bad.ControlDirectories[member] = filepath.Join(source, "control-copy")
		}
		if _, err := PrepareStartedRollbackControlCopies(t.Context(), bad); err == nil {
			t.Fatal("control copy accepted destinations inside the stopped roots")
		}
	})
	t.Run("destination exists with different bytes", func(t *testing.T) {
		bad := base
		bad.ControlDirectories = map[string]string{}
		for member := range cfg.HashiCorpTargetStateDirectories {
			destination := filepath.Join(root, "existing", member)
			if err := os.MkdirAll(destination, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(destination, "raft.db"), []byte("different"), 0o600); err != nil {
				t.Fatal(err)
			}
			bad.ControlDirectories[member] = destination
		}
		if _, err := PrepareStartedRollbackControlCopies(t.Context(), bad); err == nil {
			t.Fatal("control copy overwrote a different existing destination")
		}
	})
	t.Run("tampered source", func(t *testing.T) {
		bad := base
		bad.ControlDirectories = map[string]string{}
		for member := range cfg.HashiCorpTargetStateDirectories {
			bad.ControlDirectories[member] = filepath.Join(root, "tampered", member)
		}
		for member, source := range cfg.HashiCorpTargetStateDirectories {
			if err := os.WriteFile(filepath.Join(source, "raft.db"), []byte("tampered-after-proof-"+member), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := PrepareStartedRollbackControlCopies(t.Context(), bad); err == nil {
			t.Fatal("control copy accepted a source that drifted after target proof")
		}
	})
}

func TestStartedRollbackControlManifestCodecRejectsDrift(t *testing.T) {
	manifest := MigrationStartedRollbackControlManifest{
		Format: startedRollbackControlFormat, FormatVersion: startedRollbackControlVersion,
		MigrationID: strings.Repeat("1", 32), AuthorityMigrationID: strings.Repeat("2", 32),
		NativeMigrationID: strings.Repeat("3", 32), TargetDigest: strings.Repeat("4", 64),
		TargetProofSHA256: strings.Repeat("5", 64), InventorySHA256: strings.Repeat("6", 64),
		Members:   []MigrationStartedRollbackControlMember{{MemberID: "member-a", Source: "/src/a", Destination: "/control/a"}},
		CreatedAt: time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC).Format(time.RFC3339),
	}
	raw, err := EncodeMigrationStartedRollbackControlManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeMigrationStartedRollbackControlManifest(raw); err != nil {
		t.Fatalf("round trip control manifest: %v", err)
	}
	unknown := []byte(strings.Replace(string(raw), `"format_version":1`, `"format_version":1,"unknown":1`, 1))
	if _, err := DecodeMigrationStartedRollbackControlManifest(unknown); err == nil {
		t.Fatal("control manifest accepted an unknown field")
	}
	duplicate := []byte(strings.Replace(string(raw), `"migration_id":"`, `"migration_id":"`+strings.Repeat("1", 32)+`","migration_id":"`, 1))
	if _, err := DecodeMigrationStartedRollbackControlManifest(duplicate); err == nil {
		t.Fatal("control manifest accepted a duplicate key")
	}
	unsorted := manifest
	unsorted.Members = []MigrationStartedRollbackControlMember{
		{MemberID: "member-b", Source: "/src/b", Destination: "/control/b"},
		{MemberID: "member-a", Source: "/src/a", Destination: "/control/a"},
	}
	if _, err := EncodeMigrationStartedRollbackControlManifest(unsorted); err == nil {
		t.Fatal("control manifest accepted unsorted members")
	}
	if _, err := MigrationStartedRollbackControlManifestSHA256(manifest); err != nil {
		t.Fatal(err)
	}
}
