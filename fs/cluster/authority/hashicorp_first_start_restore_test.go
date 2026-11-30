package authority

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func firstStartSeedInventory(target HashiCorpTargetManifest) HashiCorpAuthoritySeedInventory {
	members := make([]HashiCorpTargetStateRecord, 0, len(target.Members))
	for _, member := range target.Members {
		identity, raftStore, bootstrap, snapshots := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64), strings.Repeat("d", 64)
		members = append(members, HashiCorpTargetStateRecord{
			NodeID: member.NodeID, IdentitySHA256: identity, RaftStoreSHA256: raftStore,
			BootstrapSHA256: bootstrap, SnapshotsSHA256: snapshots,
			StateSHA256: combinedStateDigest(identity, raftStore, bootstrap, snapshots),
		})
	}
	return HashiCorpAuthoritySeedInventory{
		Format: hashicorpAuthoritySeedInventoryFormat, FormatVersion: hashicorpAuthoritySeedInventoryVersion,
		MigrationID: target.MigrationID, TargetDigest: target.TargetDigest, Members: members,
		CreatedAt: "2026-11-30T01:02:07Z",
	}
}

func TestHashiCorpFirstStartRestoreCanonicalNoReplace(t *testing.T) {
	f := newConversionReceiptFixture(t)
	seed := firstStartSeedInventory(f.target)
	sidecar, err := BuildHashiCorpFirstStartRestore(f.authority, f.target, f.receipt, seed, f.target.Members[0].NodeID, time.Date(2026, 11, 30, 1, 3, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpFirstStartRestore(sidecar, f.authority, f.target, f.receipt, seed, sidecar.NodeID); err != nil {
		t.Fatal(err)
	}
	path := HashiCorpFirstStartRestorePath(t.TempDir())
	if err := PublishHashiCorpFirstStartRestore(path, sidecar); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadHashiCorpFirstStartRestore(path)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := MarshalHashiCorpFirstStartRestore(sidecar)
	if err != nil {
		t.Fatal(err)
	}
	if loaded != sidecar || !bytes.Equal(raw, mustRead(t, path)) {
		t.Fatalf("sidecar round trip mismatch: loaded=%+v want=%+v", loaded, sidecar)
	}
	if err := PublishHashiCorpFirstStartRestore(path, sidecar); err != nil {
		t.Fatalf("exact retry failed: %v", err)
	}
	changed := sidecar
	changed.SeedStateSHA256 = strings.Repeat("e", 64)
	if err := PublishHashiCorpFirstStartRestore(path, changed); !errors.Is(err, ErrMigrationFork) {
		t.Fatalf("changed sidecar accepted: %v", err)
	}
	canonical, err := MarshalHashiCorpFirstStartRestore(sidecar)
	if err != nil {
		t.Fatal(err)
	}
	for name, raw := range map[string][]byte{
		"trailing whitespace": append(append([]byte(nil), canonical...), '\n'),
		"unknown field":       append(append([]byte(nil), canonical[:len(canonical)-1]...), []byte(`,"unknown":1}`)...),
	} {
		t.Run(name, func(t *testing.T) {
			bad := filepath.Join(t.TempDir(), "bad.json")
			if err := os.WriteFile(bad, raw, 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadHashiCorpFirstStartRestore(bad); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("malformed sidecar accepted: %v", err)
			}
		})
	}
}

func TestHashiCorpFirstStartRestoreRejectsReceiptSeedAndMemberDrift(t *testing.T) {
	f := newConversionReceiptFixture(t)
	seed := firstStartSeedInventory(f.target)
	sidecar, err := BuildHashiCorpFirstStartRestore(f.authority, f.target, f.receipt, seed, f.target.Members[0].NodeID, time.Date(2026, 11, 30, 1, 3, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		call func() error
	}{
		{name: "receipt drift", call: func() error {
			receipt := f.receipt
			receipt.TargetDigest = strings.Repeat("e", 64)
			return ValidateHashiCorpFirstStartRestore(sidecar, f.authority, f.target, receipt, seed, sidecar.NodeID)
		}},
		{name: "seed member drift", call: func() error {
			changed := seed
			changed.Members = append([]HashiCorpTargetStateRecord(nil), seed.Members...)
			changed.Members[0].IdentitySHA256 = strings.Repeat("e", 64)
			changed.Members[0].StateSHA256 = combinedStateDigest(changed.Members[0].IdentitySHA256, changed.Members[0].RaftStoreSHA256, changed.Members[0].BootstrapSHA256, changed.Members[0].SnapshotsSHA256)
			return ValidateHashiCorpFirstStartRestore(sidecar, f.authority, f.target, f.receipt, changed, sidecar.NodeID)
		}},
		{name: "member drift", call: func() error {
			changed := sidecar
			changed.NodeID = "missing-member"
			return ValidateHashiCorpFirstStartRestore(changed, f.authority, f.target, f.receipt, seed, sidecar.NodeID)
		}},
		{name: "target drift", call: func() error {
			changed := sidecar
			changed.TargetDigest = strings.Repeat("e", 64)
			return ValidateHashiCorpFirstStartRestore(changed, f.authority, f.target, f.receipt, seed, sidecar.NodeID)
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.call(); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("drift accepted or wrong error: %v", err)
			}
		})
	}
}

func TestHashiCorpFirstStartRestoreRejectsCompletedInventory(t *testing.T) {
	f := newConversionReceiptFixture(t)
	seed := firstStartSeedInventory(f.target)
	seed.Format = hashicorpStateInventoryFormat
	seed.FormatVersion = hashicorpStateInventoryVersion
	if _, err := BuildHashiCorpFirstStartRestore(f.authority, f.target, f.receipt, seed, f.target.Members[0].NodeID, time.Date(2026, 11, 30, 1, 3, 0, 0, time.UTC)); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("completed inventory accepted for first-start restore: %v", err)
	}
}
