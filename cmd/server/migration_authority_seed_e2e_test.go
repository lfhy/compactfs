package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

func TestMigrationAuthoritySeedCLIExecutesWeightedSeedAndFailsClosedWithoutMembership(t *testing.T) {
	fixture := newSeedCLIWeightedFixture(t)

	valid := fixture.command(t, filepath.Join(fixture.root, "dest-valid"), filepath.Join(fixture.root, "valid-inventory.json"), fixture.membershipPath)
	var output bytes.Buffer
	if err := valid.run(&output); err != nil {
		t.Fatalf("CLI seed failed: %v", err)
	}
	var summary struct {
		Action       string `json:"action"`
		Members      int    `json:"members"`
		MigrationID  string `json:"migration_id"`
		TargetDigest string `json:"target_digest"`
	}
	if err := json.Unmarshal(output.Bytes(), &summary); err != nil {
		t.Fatalf("decode CLI summary %q: %v", output.String(), err)
	}
	if summary.Action != "prepare" || summary.Members != 1 || summary.MigrationID == "" || summary.TargetDigest == "" {
		t.Fatalf("unexpected CLI summary: %+v", summary)
	}
	if _, err := authority.LoadHashiCorpAuthoritySeedInventory(filepath.Join(fixture.root, "valid-inventory.json"), fixture.target); err != nil {
		t.Fatalf("load published seed inventory: %v", err)
	}
	rollback := *valid
	rollback.action = "rollback"
	rollback.authoritySource = ""
	rollback.sourceFenceID = ""
	rollback.sourceMembership = ""
	rollback.conversionReceipt = ""
	rollback.imageDirectory = ""
	rollback.quarantine = filepath.Join(fixture.root, "valid-rollback-quarantine")
	var rollbackOutput bytes.Buffer
	if err := rollback.run(&rollbackOutput); err != nil {
		t.Fatalf("CLI seed rollback failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(fixture.root, "dest-valid", "member-a")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("seed destination remains after CLI rollback: %v", err)
	}
	entries, err := os.ReadDir(rollback.quarantine)
	if err != nil || len(entries) != 1 {
		t.Fatalf("CLI rollback quarantine entries=%d err=%v", len(entries), err)
	}

	missing := fixture.command(t, filepath.Join(fixture.root, "dest-missing-membership"), "", "")
	if err := missing.run(&bytes.Buffer{}); !errors.Is(err, authority.ErrMigrationMismatch) {
		t.Fatalf("missing membership was not rejected: %v", err)
	}
	if _, err := os.Stat(filepath.Join(fixture.root, "dest-missing-membership", "member-a")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing-membership rejection created destination: %v", err)
	}
}

type seedCLIWeightedFixture struct {
	root           string
	source         string
	manifest       authority.AuthorityMigrationManifest
	target         authority.HashiCorpTargetManifest
	membershipPath string
}

func (f seedCLIWeightedFixture) command(t *testing.T, destination, inventory, membership string) *migrationAuthoritySeedCommand {
	t.Helper()
	directoryMap := filepath.Join(f.root, filepath.Base(destination)+"-map.json")
	raw, err := json.Marshal(map[string]string{"member-a": filepath.Join(destination, "member-a")})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(directoryMap, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return &migrationAuthoritySeedCommand{
		action: "prepare", authoritySource: f.source,
		targetManifest: filepath.Join(f.root, "target-manifest.json"), sourceFenceID: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		sourceMembership: membership, imageDirectory: filepath.Join(f.root, "image"), destinationDirs: directoryMap,
		quarantine: filepath.Join(f.root, filepath.Base(destination)+"-quarantine"), inventory: inventory,
	}
}

func newSeedCLIWeightedFixture(t *testing.T) seedCLIWeightedFixture {
	t.Helper()
	root := t.TempDir()
	source := filepath.Join(root, "source")
	cfg := authority.Config{
		Directory: source, ClusterID: "seed-cli-cluster", NodeID: "source-a", PeerNodeID: "raft:seed-cli",
		Incarnation: "seed-cli-incarnation", Epoch: 1, Role: authority.Leader, Weighted: true,
		ReplicationTimeout: time.Second,
	}
	a, err := authority.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var nativeSeq atomic.Uint64
	registerSeedCLIState(t, a, &nativeSeq)
	raftConfig := raft.Config{Directory: filepath.Join(source, "raft"), ClusterID: "seed-cli-cluster", NodeID: "source-a", Members: []raft.Member{{ID: "source-a", Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err := raft.Initialize(raftConfig); err != nil {
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(context.Background(), raftConfig, func(context.Context, authority.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !a.Status().Active && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !a.Status().Active {
		t.Fatalf("weighted source did not activate: %+v", a.Status())
	}
	if _, err := a.Commit(context.Background(), "domain", []byte(`{"key":"value"}`)); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for a.Status().Applied != 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if a.Status().Applied != 1 {
		t.Fatalf("weighted source did not apply entry: %+v", a.Status())
	}
	image, err := a.CaptureAuthoritySnapshotImage(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	manifest, err := authority.PlanAuthorityMigrationTo(source, authority.EngineHashiCorpRaft, time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("plan weighted-to-HashiCorp migration: %v", err)
	}
	a, err = authority.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	registerSeedCLIState(t, a, &nativeSeq)
	if err := a.StartWeightedRaft(context.Background(), raftConfig, func(context.Context, authority.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for !a.Status().Active && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !a.Status().Active {
		t.Fatalf("weighted source did not reactivate after planning: %+v", a.Status())
	}
	fence := authority.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", AuthorityMigrationID: manifest.MigrationID,
		NativeMigrationID: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", Destination: authority.MigrationEngine{Engine: authority.EngineWeightedRaft, Version: 1},
		Source: manifest.Source,
	}
	evidence, err := a.CaptureWeightedSourceMembershipEvidence(context.Background(), manifest, fence.MigrationID, time.Date(2026, 11, 29, 12, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := authority.PublishWeightedSourceMembershipEvidence(filepath.Join(source, "membership.json"), manifest, evidence); err != nil {
		t.Fatal(err)
	}
	if err := a.InstallMigrationFence(context.Background(), fence); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	imageDir := filepath.Join(root, "image")
	if err := os.Mkdir(imageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := authority.PublishAuthoritySnapshotImageArtifact(imageDir, manifest, image, time.Date(2026, 11, 29, 12, 0, 2, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	target, err := authority.NewHashiCorpTargetManifest(manifest, manifest.Source.ClusterID, "seed-cli-target", 1, manifest.Source.Epoch, []authority.HashiCorpTargetMember{{NodeID: "member-a", Address: "127.0.0.1:19401", PeerNodeID: "raft:member-a", Incarnation: "seed-cli-target-inc", Epoch: manifest.Source.Epoch, CertificateFingerprint: strings.Repeat("a", 64)}}, time.Date(2026, 11, 29, 12, 0, 3, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	targetPath := filepath.Join(root, "target-manifest.json")
	if err := authority.PublishHashiCorpTargetManifest(targetPath, target); err != nil {
		t.Fatal(err)
	}
	return seedCLIWeightedFixture{root: root, source: source, manifest: manifest, target: target, membershipPath: filepath.Join(source, "membership.json")}
}

func registerSeedCLIState(t *testing.T, a *authority.Authority, nativeSeq *atomic.Uint64) {
	t.Helper()
	if err := a.Register("domain", func(_ context.Context, seq uint64, _ []byte) error {
		nativeSeq.Store(seq)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("domain", func(context.Context) (uint64, error) { return nativeSeq.Load(), nil }); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterSnapshotParticipant("domain", authority.SnapshotParticipant{
		Capture: func(context.Context, authority.SnapshotDomain) ([]byte, error) {
			return []byte(`{"value":"seed"}`), nil
		},
		Restore: func(context.Context, authority.SnapshotDomain) error { return nil },
	}); err != nil {
		t.Fatal(err)
	}
}
