package authority

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
)

type conversionReceiptFixture struct {
	receipt   AuthorityConversionReceipt
	authority AuthorityMigrationManifest
	fence     MigrationFence
	members   WeightedSourceMembershipEvidence
	artifact  AuthoritySnapshotImageArtifact
	image     AuthoritySnapshotImage
	domains   []AuthorityConversionDomain
	target    HashiCorpTargetManifest
}

func newConversionReceiptFixture(t *testing.T) conversionReceiptFixture {
	t.Helper()
	image := neutralSnapshotImageFixture(t)
	authority := migrationManifestForSnapshotImage(t, image)
	targetMembers := targetManifestMembers()
	for i := range targetMembers {
		targetMembers[i].Epoch = image.SourceEpoch
		targetMembers[i].Incarnation = image.SourceIncarnation
	}
	target, err := NewHashiCorpTargetManifest(authority, authority.Source.ClusterID, "conversion-group", 12, image.SourceEpoch, targetMembers, time.Date(2026, 11, 30, 1, 2, 3, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	fence := MigrationFence{
		Format: migrationFenceFormat, FormatVersion: migrationFenceVersion,
		MigrationID: strings.Repeat("f", 32), AuthorityMigrationID: authority.MigrationID,
		NativeMigrationID: strings.Repeat("e", 32), Destination: authority.Destination, Source: authority.Source,
	}
	sourceMembers := []raft.Member{{ID: authority.Source.NodeID, Weight: 2, Priority: 10}, {ID: "weighted-peer", Weight: 1, Priority: 1}}
	members := WeightedSourceMembershipEvidence{
		Format: weightedSourceMembershipEvidenceFormat, FormatVersion: weightedSourceMembershipEvidenceVersion,
		MigrationID: authority.MigrationID, SourceDigest: authority.SourceDigest, SourceFenceID: fence.MigrationID,
		ClusterID: authority.Source.ClusterID, NodeID: authority.Source.NodeID,
		ConfigHash: raft.ConfigHashForMembers(authority.Source.ClusterID, sourceMembers), Members: sourceMembers,
		CreatedAt: "2026-11-30T01:02:04Z",
	}
	payload, err := EncodeAuthoritySnapshotImage(image)
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := newAuthoritySnapshotImageArtifact(authority, payload, time.Date(2026, 11, 30, 1, 2, 5, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	domains := make([]AuthorityConversionDomain, 0, len(image.DomainApplied))
	keys := make([]string, 0, len(image.DomainApplied))
	for domain := range image.DomainApplied {
		keys = append(keys, domain)
	}
	sort.Strings(keys)
	for _, domain := range keys {
		domains = append(domains, AuthorityConversionDomain{Domain: domain, Applied: image.DomainApplied[domain], Bytes: 1, Mode: 0600, SHA256: strings.Repeat("a", 64)})
	}
	receipt, err := NewAuthorityConversionReceipt(authority, fence, members, artifact, image, strings.Repeat("b", 64), domains, target, time.Date(2026, 11, 30, 1, 2, 6, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	return conversionReceiptFixture{receipt: receipt, authority: authority, fence: fence, members: members, artifact: artifact, image: image, domains: domains, target: target}
}

func (f conversionReceiptFixture) validate(t *testing.T, receipt AuthorityConversionReceipt) error {
	t.Helper()
	return ValidateAuthorityConversionReceipt(receipt, f.authority, f.fence, f.members, f.artifact, f.image, strings.Repeat("b", 64), f.domains, f.target)
}

func TestAuthorityConversionReceiptCanonicalRoundTripAndNoReplace(t *testing.T) {
	f := newConversionReceiptFixture(t)
	raw, err := MarshalAuthorityConversionReceipt(f.receipt)
	if err != nil {
		t.Fatal(err)
	}
	var decoded AuthorityConversionReceipt
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, mustJSON(t, decoded)) {
		t.Fatal("receipt marshal is not canonical")
	}
	if err := f.validate(t, decoded); err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(t.TempDir(), "conversion.json")
	if err := PublishAuthorityConversionReceipt(path, f.receipt); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadAuthorityConversionReceipt(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(loaded, f.receipt) || !bytes.Equal(raw, mustRead(t, path)) {
		t.Fatalf("receipt round trip mismatch: %+v", loaded)
	}
	if err := PublishAuthorityConversionReceipt(path, f.receipt); err != nil {
		t.Fatalf("exact retry failed: %v", err)
	}
	changed := f.receipt
	changed.TargetGroupID = "changed-group"
	if err := PublishAuthorityConversionReceipt(path, changed); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("changed receipt was accepted: %v", err)
	}
}

func TestAuthorityConversionReceiptRejectsMalformedAndDrift(t *testing.T) {
	f := newConversionReceiptFixture(t)
	path := filepath.Join(t.TempDir(), "conversion.json")
	canonical, err := MarshalAuthorityConversionReceipt(f.receipt)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		raw  []byte
	}{
		{name: "duplicate", raw: []byte(`{"format":"compactfs-hashicorp-authority-conversion","format":"compactfs-hashicorp-authority-conversion"}`)},
		{name: "unknown", raw: append(append([]byte(nil), canonical[:len(canonical)-1]...), []byte(`,"unknown":1}`)...)},
		{name: "trailing", raw: append(append([]byte(nil), canonical...), []byte(` {}`)...)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, tc.raw, 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadAuthorityConversionReceipt(path); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("malformed receipt accepted: %v", err)
			}
		})
	}
	version := f.receipt
	version.FormatVersion++
	if err := os.WriteFile(path, mustJSON(t, version), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAuthorityConversionReceipt(path); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("wrong version accepted: %v", err)
	}

	casesDrift := []struct {
		name string
		edit func(*AuthorityConversionReceipt)
	}{
		{name: "fresh index", edit: func(v *AuthorityConversionReceipt) { v.FreshAppliedIndex = 2 }},
		{name: "source digest", edit: func(v *AuthorityConversionReceipt) { v.SourceCutDigest = strings.Repeat("0", 64) }},
		{name: "member duplicate", edit: func(v *AuthorityConversionReceipt) { v.TargetMembers[1].NodeID = v.TargetMembers[0].NodeID }},
		{name: "domain removed", edit: func(v *AuthorityConversionReceipt) { v.NativeDomains = v.NativeDomains[:len(v.NativeDomains)-1] }},
	}
	for _, tc := range casesDrift {
		t.Run(tc.name, func(t *testing.T) {
			candidate := f.receipt
			candidate.TargetMembers = append([]HashiCorpTargetMember(nil), f.receipt.TargetMembers...)
			candidate.NativeDomains = append([]AuthorityConversionDomain(nil), f.receipt.NativeDomains...)
			tc.edit(&candidate)
			if err := f.validate(t, candidate); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("drift accepted: %v", err)
			}
		})
	}
}

func TestHashiCorpConversionEvidenceGateRequiresCompleteInventory(t *testing.T) {
	f := newConversionReceiptFixture(t)
	withoutTarget := t.TempDir()
	if err := PublishAuthorityConversionReceipt(AuthorityConversionReceiptPath(withoutTarget), f.receipt); err != nil {
		t.Fatal(err)
	}
	if _, err := (&Authority{cfg: Config{Directory: withoutTarget}}).hashicorpSnapshotPeersIfPresent(); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("receipt without target manifest was accepted: %v", err)
	}

	directory := t.TempDir()
	if err := os.WriteFile(filepath.Join(directory, authorityMigrationFile), mustJSON(t, f.authority), 0600); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetManifest(HashiCorpTargetManifestPath(directory), f.target); err != nil {
		t.Fatal(err)
	}
	if err := PublishAuthorityConversionReceipt(AuthorityConversionReceiptPath(directory), f.receipt); err != nil {
		t.Fatal(err)
	}
	a := &Authority{cfg: Config{Directory: directory}, state: Status{Last: f.image.Last, Committed: f.image.Committed, Applied: f.image.Applied, HeadHash: f.image.HeadHash, DomainApplied: cloneDomainApplied(f.image.DomainApplied)}}
	if err := a.validateHashiCorpConversionEvidence(f.authority, f.target); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("missing conversion inventory was accepted: %v", err)
	}

	members := make([]HashiCorpTargetStateRecord, 0, len(f.target.Members))
	for _, member := range f.target.Members {
		identity, raftStore, bootstrap, snapshots := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64), strings.Repeat("d", 64)
		members = append(members, HashiCorpTargetStateRecord{NodeID: member.NodeID, IdentitySHA256: identity, RaftStoreSHA256: raftStore, BootstrapSHA256: bootstrap, SnapshotsSHA256: snapshots, SnapshotFiles: 1, SnapshotBytes: 1, StateSHA256: combinedStateDigest(identity, raftStore, bootstrap, snapshots)})
	}
	inventory := HashiCorpTargetStateInventory{Format: hashicorpStateInventoryFormat, FormatVersion: hashicorpStateInventoryVersion, MigrationID: f.target.MigrationID, TargetDigest: f.target.TargetDigest, Members: members, CreatedAt: "2026-11-30T01:03:00Z"}
	if err := PublishHashiCorpTargetStateInventory(AuthorityConversionInventoryPath(directory), f.target, inventory); err != nil {
		t.Fatal(err)
	}
	if err := a.validateHashiCorpConversionEvidence(f.authority, f.target); err != nil {
		t.Fatalf("complete conversion inventory rejected: %v", err)
	}
	advanced := &Authority{cfg: Config{Directory: directory}, state: Status{Last: f.image.Last + 1, Committed: f.image.Committed + 1, Applied: f.image.Applied + 1, HeadHash: strings.Repeat("f", len(f.image.HeadHash)), DomainApplied: cloneDomainApplied(f.image.DomainApplied)}}
	if err := advanced.validateHashiCorpConversionEvidenceWithCut(f.authority, f.target, false); err != nil {
		t.Fatalf("static conversion evidence rejected after a later term advanced the cut: %v", err)
	}
	for name, mutate := range map[string]func(*Authority){
		"journal head":      func(v *Authority) { v.state.HeadHash = strings.Repeat("0", len(f.image.HeadHash)) },
		"applied watermark": func(v *Authority) { v.state.Applied++ },
		"native watermark":  func(v *Authority) { v.state.DomainApplied[f.domains[0].Domain]++ },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := &Authority{cfg: Config{Directory: directory}, state: Status{Last: f.image.Last, Committed: f.image.Committed, Applied: f.image.Applied, HeadHash: f.image.HeadHash, DomainApplied: cloneDomainApplied(f.image.DomainApplied)}}
			mutate(candidate)
			if err := candidate.validateHashiCorpConversionEvidence(f.authority, f.target); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("conversion cut drift accepted: %v", err)
			}
		})
	}
	if err := os.WriteFile(AuthorityConversionInventoryPath(directory), []byte(`{"format":"tampered"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.validateHashiCorpConversionEvidence(f.authority, f.target); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("tampered conversion inventory was accepted: %v", err)
	}
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
