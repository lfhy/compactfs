package authority

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
)

func TestCaptureWeightedSourceMembershipEvidenceUsesFreshView(t *testing.T) {
	directory := t.TempDir()
	a, err := Open(Config{Directory: filepath.Join(directory, "authority"), ClusterID: "capture-cluster", NodeID: "a", PeerNodeID: "raft:capture", Incarnation: "capture-generation", Epoch: 1, Role: Leader, Weighted: true, ReplicationTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err := a.Register("domain", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("domain", func(context.Context) (uint64, error) { return 0, nil }); err != nil {
		t.Fatal(err)
	}
	cfg := raft.Config{Directory: filepath.Join(directory, "authority", "raft"), ClusterID: "capture-cluster", NodeID: "a", Members: []raft.Member{{ID: "a", Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err := raft.Initialize(cfg); err != nil {
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(context.Background(), cfg, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !a.Status().Active && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !a.Status().Active {
		t.Fatalf("weighted authority did not activate: %+v", a.Status())
	}
	status := a.Status()
	cut := MigrationCut{
		Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1,
		ClusterID: status.ClusterID, NodeID: status.NodeID, Incarnation: status.Incarnation,
		Epoch: status.Epoch, Last: status.Last, Committed: status.Committed, Applied: status.Applied,
		HeadHash: status.HeadHash,
	}
	digest, err := migrationSourceDigest(cut)
	if err != nil {
		t.Fatal(err)
	}
	manifest := AuthorityMigrationManifest{
		Format: authorityMigrationFormat, FormatVersion: authorityMigrationFormatVer,
		Sequence: currentMigrationSequence, Source: cut, SourceDigest: digest,
		Destination: MigrationEngine{Engine: EngineHashiCorpRaft, Version: EngineVersionV1},
		CreatedAt:   "2026-11-29T09:00:00Z",
	}
	manifest.MigrationID = migrationIdentity(cut, manifest.destinationEngine())
	fenceID := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	evidence, err := a.CaptureWeightedSourceMembershipEvidence(context.Background(), manifest, fenceID, time.Date(2026, 11, 29, 9, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateWeightedSourceMembershipEvidence(manifest, evidence); err != nil {
		t.Fatal(err)
	}
	if evidence.SourceFenceID != fenceID || evidence.ConfigHash != a.RaftStatus().ConfigHash {
		t.Fatalf("captured evidence=%+v raft=%+v", evidence, a.RaftStatus())
	}
	if len(evidence.Members) != 1 || evidence.Members[0].ID != "a" {
		t.Fatalf("captured members=%+v", evidence.Members)
	}

	wrong := manifest
	wrong.Source.HeadHash = "00000000000000000000000000000000"
	wrong.SourceDigest, err = migrationSourceDigest(wrong.Source)
	if err != nil {
		t.Fatal(err)
	}
	wrong.MigrationID = migrationIdentity(wrong.Source, wrong.destinationEngine())
	if _, err := a.CaptureWeightedSourceMembershipEvidence(context.Background(), wrong, fenceID, time.Time{}); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("changed live cut accepted: %v", err)
	}
}
