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

func TestHashiCorpTargetManifestMigrationGate(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	authorityManifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 25, 12, 13, 14, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	a := &Authority{cfg: Config{Directory: source}}
	path := HashiCorpTargetManifestPath(source)
	if err := os.WriteFile(path, []byte(`{}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.validateHashiCorpTargetManifestIfPresent(); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("malformed target manifest err=%v", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "target-group", 9, authorityManifest.Source.Epoch, targetManifestMembers(), time.Date(2026, 11, 25, 12, 13, 15, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetManifest(path, target); err != nil {
		t.Fatal(err)
	}
	if err := a.validateHashiCorpTargetManifestIfPresent(); err != nil {
		t.Fatalf("valid target manifest rejected: %v", err)
	}
	target.MigrationID = strings.Repeat("a", 32)
	raw, err := json.Marshal(target)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.validateHashiCorpTargetManifestIfPresent(); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("cross-migration target manifest err=%v", err)
	}
}

func TestHashiCorpTargetManifestRuntimePreflight(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	authorityManifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 25, 12, 13, 14, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "target-group", 9, authorityManifest.Source.Epoch, targetManifestMembers(), time.Date(2026, 11, 25, 12, 13, 15, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	a := &Authority{cfg: Config{
		Directory: source, ClusterID: authorityManifest.Source.ClusterID, NodeID: "node-a", PeerNodeID: "raft:a",
		Incarnation: "inc-generation", Epoch: target.Epoch, Engine: EngineHashiCorpRaft,
		Hashicorp: &HashicorpConfig{GroupID: target.GroupID, Generation: target.Generation, Advertise: "10.0.0.1:17410", Members: []hashicorpraft.Member{
			{ID: "node-a", Address: "10.0.0.1:17410"}, {ID: "node-b", Address: "10.0.0.2:17410"}, {ID: "node-c", Address: "10.0.0.3:17410"},
		}},
	}}
	if err := validateHashiCorpTargetManifestForRuntime(target, a.cfg); err != nil {
		t.Fatalf("matching runtime rejected: %v", err)
	}
	cases := []struct {
		name string
		edit func(*HashiCorpTargetManifest, *Config)
	}{
		{name: "group", edit: func(m *HashiCorpTargetManifest, _ *Config) { m.GroupID = "other-group" }},
		{name: "generation", edit: func(m *HashiCorpTargetManifest, _ *Config) { m.Generation++ }},
		{name: "member address", edit: func(m *HashiCorpTargetManifest, _ *Config) { m.Members[0].Address = "10.0.0.99:17410" }},
		{name: "local advertise", edit: func(_ *HashiCorpTargetManifest, cfg *Config) { cfg.Hashicorp.Advertise = "10.0.0.99:17410" }},
		{name: "peer node id", edit: func(m *HashiCorpTargetManifest, _ *Config) { m.Members[0].PeerNodeID = "raft:shared" }},
		{name: "local incarnation", edit: func(m *HashiCorpTargetManifest, _ *Config) { m.Members[0].Incarnation = "other-incarnation" }},
		{name: "member set", edit: func(m *HashiCorpTargetManifest, _ *Config) { m.Members = m.Members[:2] }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			candidate := target
			candidate.Members = append([]HashiCorpTargetMember(nil), target.Members...)
			cfg := a.cfg
			cfg.Hashicorp = &HashicorpConfig{GroupID: a.cfg.Hashicorp.GroupID, Generation: a.cfg.Hashicorp.Generation, Advertise: a.cfg.Hashicorp.Advertise, Members: append([]hashicorpraft.Member(nil), a.cfg.Hashicorp.Members...)}
			tc.edit(&candidate, &cfg)
			if err := validateHashiCorpTargetManifestForRuntime(candidate, cfg); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("mismatch accepted: %v", err)
			}
		})
	}
}

func TestHashiCorpTargetManifestRuntimePreflightRejectsRemoteCertificatePinMismatch(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	authorityManifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 25, 12, 13, 14, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "target-group", 9, authorityManifest.Source.Epoch, targetManifestMembers(), time.Date(2026, 11, 25, 12, 13, 15, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		Directory: source, ClusterID: authorityManifest.Source.ClusterID, NodeID: "node-a", PeerNodeID: "raft:a",
		Incarnation: "inc-generation", Epoch: target.Epoch, Engine: EngineHashiCorpRaft,
		Hashicorp: &HashicorpConfig{
			GroupID: target.GroupID, Generation: target.Generation, Advertise: "10.0.0.1:17410",
			Members: []hashicorpraft.Member{
				{ID: "node-a", Address: "10.0.0.1:17410"}, {ID: "node-b", Address: "10.0.0.2:17410"}, {ID: "node-c", Address: "10.0.0.3:17410"},
			},
			Transport: &hashicorpraft.SecureTransport{PeerCertificates: map[string]string{
				"node-a": strings.Repeat("a", 64), "node-b": strings.Repeat("b", 64), "node-c": strings.Repeat("c", 64),
			}},
		},
	}
	if err := validateHashiCorpTargetManifestForRuntime(target, cfg); err != nil {
		t.Fatalf("matching remote certificate pins rejected: %v", err)
	}
	candidate := target
	candidate.Members = append([]HashiCorpTargetMember(nil), target.Members...)
	candidate.Members[1].CertificateFingerprint = strings.Repeat("9", 64)
	candidate.TargetDigest, err = hashicorpTargetDigest(candidate)
	if err != nil {
		t.Fatal(err)
	}
	if err := validateHashiCorpTargetManifestForRuntime(candidate, cfg); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("remote certificate pin mismatch accepted: %v", err)
	}
}

func targetManifestMembers() []HashiCorpTargetMember {
	return []HashiCorpTargetMember{
		{NodeID: "node-c", Address: "10.0.0.3:17410", PeerNodeID: "raft:c", Incarnation: "inc-generation", Epoch: 7, CertificateFingerprint: strings.Repeat("c", 64)},
		{NodeID: "node-a", Address: "10.0.0.1:17410", PeerNodeID: "raft:a", Incarnation: "inc-generation", Epoch: 7, CertificateFingerprint: strings.Repeat("a", 64)},
		{NodeID: "node-b", Address: "10.0.0.2:17410", PeerNodeID: "raft:b", Incarnation: "inc-generation", Epoch: 7, CertificateFingerprint: strings.Repeat("b", 64)},
	}
}

func TestHashiCorpTargetManifestBindsAndPublishesStaticIdentities(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	authorityManifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 25, 12, 13, 14, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "target-group", 9, authorityManifest.Source.Epoch, targetManifestMembers(), time.Date(2026, 11, 25, 12, 13, 15, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if got := target.Members[0].NodeID; got != "node-a" {
		t.Fatalf("members not sorted: first=%q", got)
	}
	if err := PublishHashiCorpTargetManifest(HashiCorpTargetManifestPath(source), target); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadHashiCorpTargetManifest(HashiCorpTargetManifestPath(source))
	if err != nil {
		t.Fatal(err)
	}
	if loaded.TargetDigest != target.TargetDigest || loaded.MigrationID != authorityManifest.MigrationID || len(loaded.Members) != 3 {
		t.Fatalf("loaded target=%+v want=%+v", loaded, target)
	}
	if err := PublishHashiCorpTargetManifest(HashiCorpTargetManifestPath(source), target); err != nil {
		t.Fatalf("idempotent publish: %v", err)
	}
}

func TestHashiCorpTargetManifestRejectsIdentityTampering(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	authorityManifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "target-group", 9, authorityManifest.Source.Epoch, targetManifestMembers(), time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	target.Members[1].Address = "10.0.0.99:17410"
	if err := ValidateHashiCorpTargetManifest(target); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("tampered member accepted: %v", err)
	}
	target, err = NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "target-group", 9, authorityManifest.Source.Epoch, targetManifestMembers(), time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	target.Members[1].Epoch++
	if err := ValidateHashiCorpTargetManifest(target); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("wrong member epoch accepted: %v", err)
	}
	if err := ValidateHashiCorpTargetManifestForAuthority(target, authorityManifest); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("invalid target accepted for Authority: %v", err)
	}
}

func TestHashiCorpTargetManifestFileIsStrictAndNoReplacement(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	authorityManifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "target-group", 9, authorityManifest.Source.Epoch, targetManifestMembers(), time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "target.json")
	if err := PublishHashiCorpTargetManifest(path, target); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(raw[:len(raw)-1], []byte(",\"unknown\":true}")...), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadHashiCorpTargetManifest(path); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("unknown field accepted: %v", err)
	}
	if err := os.WriteFile(path, []byte(`{"format":"compactfs-hashicorp-target","format_version":1,"format_version":1}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadHashiCorpTargetManifest(path); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("duplicate field accepted: %v", err)
	}
	if err := os.Symlink(filepath.Base(path), path+"-link"); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetManifest(path+"-link", target); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("symlink publish accepted: %v", err)
	}
}
