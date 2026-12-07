package clusterruntime

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestHashiCorpStartedRollbackQuarantineSetBindsProofAndResumes(t *testing.T) {
	t.Setenv("TMPDIR", "/srv/compactfs-xfs/disk4")
	f, rollout, inventory := syntheticOpenedWholeRootRollbackFixture(t)
	if err := clusterauthority.PublishHashiCorpTargetStateInventory(f.cfg.HashiCorpTargetRollbackInventoryPath, f.target, inventory); err != nil {
		t.Fatal(err)
	}
	quarantineSet, err := NewHashiCorpStartedRollbackQuarantineSet(rollout)
	if err != nil {
		t.Fatalf("bind quarantine set: %v", err)
	}

	first := f.target.Members[0].NodeID
	if err := os.MkdirAll(filepath.Dir(f.cfg.HashiCorpAuthorityQuarantineDirectories[first]), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(f.cfg.HashiCorpAuthorityDestinationDirectories[first], f.cfg.HashiCorpAuthorityQuarantineDirectories[first]); err != nil {
		t.Fatal(err)
	}
	proof := func(memberID string) MigrationStartedRollbackMemberProof {
		return MigrationStartedRollbackMemberProof{MemberID: memberID, Stopped: true}
	}
	if err := quarantineSet.Member(t.Context(), proof(first)); err != nil {
		t.Fatalf("resume partial quarantine: %v", err)
	}
	for _, member := range f.target.Members {
		if _, err := os.Lstat(f.cfg.HashiCorpAuthorityDestinationDirectories[member.NodeID]); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("member %q destination remains: %v", member.NodeID, err)
		}
		if _, err := os.Lstat(f.cfg.HashiCorpAuthorityQuarantineDirectories[member.NodeID]); err != nil {
			t.Errorf("member %q quarantine missing: %v", member.NodeID, err)
		}
	}
	if err := quarantineSet.Member(t.Context(), proof(f.target.Members[1].NodeID)); err != nil {
		t.Fatalf("idempotent quarantine retry: %v", err)
	}
	if err := quarantineSet.Member(t.Context(), MigrationStartedRollbackMemberProof{MemberID: first, Stopped: true, AcceptedWrites: 1}); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("accepted-write proof accepted: %v", err)
	}
	if err := quarantineSet.Member(t.Context(), MigrationStartedRollbackMemberProof{MemberID: first, Stopped: true, Serving: true}); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("serving proof accepted: %v", err)
	}
	if err := quarantineSet.Member(t.Context(), MigrationStartedRollbackMemberProof{MemberID: "unknown", Stopped: true}); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("unknown member proof accepted: %v", err)
	}
}

func TestHashiCorpStartedRollbackQuarantineSetBatchesPendingMembers(t *testing.T) {
	t.Setenv("TMPDIR", "/srv/compactfs-xfs/disk4")
	f, rollout, inventory := syntheticOpenedWholeRootRollbackFixture(t)
	if err := clusterauthority.PublishHashiCorpTargetStateInventory(f.cfg.HashiCorpTargetRollbackInventoryPath, f.target, inventory); err != nil {
		t.Fatal(err)
	}
	quarantineSet, err := NewHashiCorpStartedRollbackQuarantineSet(rollout)
	if err != nil {
		t.Fatalf("bind quarantine set: %v", err)
	}
	proofs := make([]MigrationStartedRollbackMemberProof, 0, len(f.target.Members))
	for _, member := range f.target.Members {
		proofs = append(proofs, MigrationStartedRollbackMemberProof{MemberID: member.NodeID, Stopped: true})
	}
	if err := quarantineSet.Members(t.Context(), proofs); err != nil {
		t.Fatalf("batch quarantine: %v", err)
	}
	for _, member := range f.target.Members {
		if _, err := os.Lstat(f.cfg.HashiCorpAuthorityDestinationDirectories[member.NodeID]); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("member %q destination remains after batch: %v", member.NodeID, err)
		}
		if _, err := os.Lstat(f.cfg.HashiCorpAuthorityQuarantineDirectories[member.NodeID]); err != nil {
			t.Errorf("member %q quarantine missing after batch: %v", member.NodeID, err)
		}
	}
	if err := quarantineSet.Members(t.Context(), proofs); err != nil {
		t.Fatalf("idempotent batch retry: %v", err)
	}
}
