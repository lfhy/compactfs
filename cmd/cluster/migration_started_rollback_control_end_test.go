package clusterruntime

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// startedRollbackControlEndFixture builds a real control-copy manifest from the
// fixture target roots plus a target proof whose digests are the fixture's own
// post-stop inventory and member set. Nothing here fabricates an inventory
// value: the digest comes from InspectHashiCorpTargetState over the fixture.
func startedRollbackControlEndFixture(t *testing.T) (MigrationStartedRollbackControlManifest, MigrationStartedRollbackProof, cm.MigrationOperation, cm.HashiCorpTargetManifest) {
	t.Helper()
	cfg, target, digest := startedRollbackControlFixture(t)
	root := t.TempDir()
	// The started-rollback rollout identity is a separate namespace from the
	// HashiCorp conversion target identity; the fixture must not collapse them.
	rolloutID := strings.Repeat("a", 32)
	sourceRoots, sources := startedRollbackControlSourceRoots(t, cfg, target)
	controls := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		controls[member.NodeID] = filepath.Join(root, "control", member.NodeID)
	}
	manifest, err := PrepareStartedRollbackControlCopies(t.Context(), StartedRollbackControlCopyConfig{
		Target: target, MigrationID: rolloutID,
		AuthorityMigrationID: strings.Repeat("2", 32), NativeMigrationID: strings.Repeat("3", 32),
		TargetProofSHA256: strings.Repeat("4", 64),
		SourceDirectories: sources, SourceRoots: sourceRoots, ControlRoots: controls,
		ExpectedInventorySHA256: digest, ManifestPath: filepath.Join(root, "control-manifest.json"),
		Now: func() time.Time { return time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("prepare control copies: %v", err)
	}
	memberIDs := make([]string, 0, len(target.Members))
	members := make([]MigrationStartedRollbackMemberProof, 0, len(target.Members))
	for _, member := range target.Members {
		memberIDs = append(memberIDs, member.NodeID)
		members = append(members, MigrationStartedRollbackMemberProof{
			MemberID: member.NodeID, Identity: member.NodeID + "-identity", Stopped: true,
			ExitEvidenceSHA256: strings.Repeat("5", 64),
		})
	}
	memberSet, err := MigrationStartedRollbackMemberSetSHA256(memberIDs)
	if err != nil {
		t.Fatal(err)
	}
	operation := cm.MigrationOperation{
		MigrationID: rolloutID, Token: strings.Repeat("a", 64), FenceSHA256: strings.Repeat("b", 64),
	}
	proof := MigrationStartedRollbackProof{
		Format: startedRollbackProofFormat, FormatVersion: startedRollbackProofVersion,
		Kind: startedRollbackProofTarget, MigrationID: rolloutID,
		AuthorityMigrationID: strings.Repeat("2", 32), NativeMigrationID: strings.Repeat("3", 32),
		Destination:    cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1},
		OperationToken: operation.Token, SourceFenceSHA256: operation.FenceSHA256, OperationFenceSHA256: operation.FenceSHA256,
		Target: &MigrationStartedRollbackTarget{
			TargetIdentity: "target-group", MemberSetSHA256: memberSet, Stopped: true,
			PreStopFrontierSHA256: strings.Repeat("6", 64), PostStopInventorySHA256: digest,
			DestinationMapSHA256: strings.Repeat("7", 64), QuarantineMapSHA256: strings.Repeat("8", 64),
			Members: members,
		},
	}
	proofDigest, err := MigrationStartedRollbackProofSHA256(proof)
	if err != nil {
		t.Fatal(err)
	}
	manifest.TargetProofSHA256 = proofDigest
	return manifest, proof, operation, target
}

func TestValidateStartedRollbackControlManifestForEnd(t *testing.T) {
	manifest, proof, operation, target := startedRollbackControlEndFixture(t)
	if err := ValidateStartedRollbackControlManifestForEnd(manifest, proof, operation, target); err != nil {
		t.Fatalf("valid control-copy manifest rejected: %v", err)
	}
}

func TestValidateStartedRollbackControlManifestForEndRejectsDrift(t *testing.T) {
	manifest, proof, operation, target := startedRollbackControlEndFixture(t)

	badProof := proof
	badProof.Target = &MigrationStartedRollbackTarget{}
	*badProof.Target = *proof.Target
	badProof.Target.PostStopInventorySHA256 = strings.Repeat("9", 64)
	if err := ValidateStartedRollbackControlManifestForEnd(manifest, badProof, operation, target); err == nil {
		t.Fatal("control manifest accepted a proof with a different post-stop inventory")
	}

	badManifest := manifest
	badManifest.InventorySHA256 = strings.Repeat("9", 64)
	if err := ValidateStartedRollbackControlManifestForEnd(badManifest, proof, operation, target); err == nil {
		t.Fatal("control manifest accepted a drifted inventory digest")
	}

	badManifest = manifest
	badManifest.TargetProofSHA256 = strings.Repeat("9", 64)
	if err := ValidateStartedRollbackControlManifestForEnd(badManifest, proof, operation, target); err == nil {
		t.Fatal("control manifest accepted a drifted target proof digest")
	}

	badOperation := operation
	badOperation.Token = strings.Repeat("c", 64)
	if err := ValidateStartedRollbackControlManifestForEnd(manifest, proof, badOperation, target); err == nil {
		t.Fatal("control manifest accepted a different held token")
	}

	// The manifest must carry the rollout migration identity, never the
	// conversion target identity. A manifest that silently substituted the
	// target id must be rejected even though every digest still matches.
	badManifest = manifest
	badManifest.MigrationID = target.MigrationID
	if err := ValidateStartedRollbackControlManifestForEnd(badManifest, proof, operation, target); err == nil {
		t.Fatal("control manifest accepted the conversion target identity as the rollout identity")
	}

	badManifest = manifest
	badManifest.Members = append([]MigrationStartedRollbackControlMember(nil), manifest.Members[1:]...)
	if err := ValidateStartedRollbackControlManifestForEnd(badManifest, proof, operation, target); err == nil {
		t.Fatal("control manifest accepted an incomplete member set")
	}

	servingProof := proof
	servingTarget := *proof.Target
	servingTarget.Serving = true
	servingProof.Target = &servingTarget
	if err := ValidateStartedRollbackControlManifestForEnd(manifest, servingProof, operation, target); err == nil {
		t.Fatal("control manifest accepted a still-serving target proof")
	}
}
