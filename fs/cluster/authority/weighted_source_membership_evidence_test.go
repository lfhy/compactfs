package authority

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

func weightedMembershipManifest(t *testing.T) AuthorityMigrationManifest {
	t.Helper()
	cut := MigrationCut{
		Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1,
		ClusterID: "membership-cluster", NodeID: "node-a", Incarnation: "generation-a", Epoch: 7,
	}
	digest, err := migrationSourceDigest(cut)
	if err != nil {
		t.Fatal(err)
	}
	manifest := AuthorityMigrationManifest{
		Format: authorityMigrationFormat, FormatVersion: authorityMigrationFormatVer,
		Sequence: currentMigrationSequence, Source: cut, SourceDigest: digest,
		Destination: MigrationEngine{Engine: EngineHashiCorpRaft, Version: EngineVersionV1},
		CreatedAt:   "2026-11-29T04:05:06Z",
	}
	manifest.MigrationID = migrationIdentity(cut, manifest.destinationEngine())
	return manifest
}

func weightedMembershipEvidenceFixture(t *testing.T) (string, AuthorityMigrationManifest, WeightedSourceMembershipEvidence) {
	t.Helper()
	manifest := weightedMembershipManifest(t)
	source := t.TempDir()
	members := []raft.Member{{ID: "node-a", Weight: 2, Priority: 10}, {ID: "node-b", Weight: 1, Priority: 1}}
	if err := raft.Initialize(raft.Config{Directory: filepath.Join(source, "raft"), ClusterID: manifest.Source.ClusterID, NodeID: manifest.Source.NodeID, Members: members}); err != nil {
		t.Fatal(err)
	}
	fenceID := seedDurableMigrationFence(t, source, manifest)
	evidence := WeightedSourceMembershipEvidence{
		Format: weightedSourceMembershipEvidenceFormat, FormatVersion: weightedSourceMembershipEvidenceVersion,
		MigrationID: manifest.MigrationID, SourceDigest: manifest.SourceDigest, SourceFenceID: fenceID,
		ClusterID: manifest.Source.ClusterID, NodeID: manifest.Source.NodeID,
		ConfigHash: raft.ConfigHashForMembers(manifest.Source.ClusterID, members), Members: members,
		CreatedAt: "2026-11-29T04:05:07Z",
	}
	return source, manifest, evidence
}

func TestWeightedSourceMembershipEvidencePublishLoadAndBind(t *testing.T) {
	source, manifest, evidence := weightedMembershipEvidenceFixture(t)
	path := filepath.Join(t.TempDir(), "source-membership.json")
	if err := PublishWeightedSourceMembershipEvidence(path, manifest, evidence); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadWeightedSourceMembershipEvidence(path, manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateWeightedSourceMembershipEvidenceAtSource(source, manifest, loaded); err != nil {
		t.Fatal(err)
	}
	later := evidence
	later.CreatedAt = "2026-11-29T05:05:07Z"
	if err := PublishWeightedSourceMembershipEvidence(path, manifest, later); err != nil {
		t.Fatalf("same identity retry: %v", err)
	}
}

func TestWeightedSourceMembershipEvidenceRejectsTamperingAndMalformedSet(t *testing.T) {
	source, manifest, evidence := weightedMembershipEvidenceFixture(t)
	if err := ValidateWeightedSourceMembershipEvidenceAtSource(source, manifest, evidence); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		edit func(*WeightedSourceMembershipEvidence)
	}{
		{name: "source digest", edit: func(v *WeightedSourceMembershipEvidence) { v.SourceDigest = strings.Repeat("0", 64) }},
		{name: "fence", edit: func(v *WeightedSourceMembershipEvidence) { v.SourceFenceID = strings.Repeat("f", 32) }},
		{name: "member weight", edit: func(v *WeightedSourceMembershipEvidence) { v.Members[0].Weight++ }},
		{name: "member order", edit: func(v *WeightedSourceMembershipEvidence) { v.Members[0], v.Members[1] = v.Members[1], v.Members[0] }},
		{name: "duplicate member", edit: func(v *WeightedSourceMembershipEvidence) { v.Members[1].ID = v.Members[0].ID }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			candidate := evidence
			candidate.Members = append([]raft.Member(nil), evidence.Members...)
			tc.edit(&candidate)
			if err := ValidateWeightedSourceMembershipEvidenceAtSource(source, manifest, candidate); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("tampered evidence err=%v", err)
			}
		})
	}

	path := filepath.Join(t.TempDir(), "source-membership.json")
	if err := PublishWeightedSourceMembershipEvidence(path, manifest, evidence); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append([]byte(" "), raw...), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadWeightedSourceMembershipEvidence(path, manifest); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("non-canonical evidence err=%v", err)
	}

	path = filepath.Join(t.TempDir(), "source-membership.json")
	if err := PublishWeightedSourceMembershipEvidence(path, manifest, evidence); err != nil {
		t.Fatal(err)
	}
	var changed WeightedSourceMembershipEvidence
	changed = evidence
	changed.ConfigHash = strings.Repeat("0", 32)
	changedRaw, err := json.Marshal(changed)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, changedRaw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadWeightedSourceMembershipEvidence(path, manifest); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("changed config hash err=%v", err)
	}
}

func TestWeightedSourceMembershipEvidenceRejectsDurableHashTamper(t *testing.T) {
	source, manifest, evidence := weightedMembershipEvidenceFixture(t)
	path := filepath.Join(source, "raft", "weighted-raft.db")
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte("weighted-raft-state-v1"))
		raw := append([]byte(nil), bucket.Get([]byte("hard"))...)
		var state map[string]any
		if err := json.Unmarshal(raw, &state); err != nil {
			return err
		}
		state["config_hash"] = strings.Repeat("1", 32)
		changed, err := json.Marshal(state)
		if err != nil {
			return err
		}
		return bucket.Put([]byte("hard"), changed)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ValidateWeightedSourceMembershipEvidenceAtSource(source, manifest, evidence); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("durable config tamper err=%v", err)
	}
}
