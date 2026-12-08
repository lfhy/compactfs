package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
	weightedraft "github.com/lfhy/compactfs/utils/raft"

	bolt "go.etcd.io/bbolt"
)

func seedStableMigrationEntry(t *testing.T, cfg Config) {
	t.Helper()
	path := filepath.Join(cfg.Directory, authorityDatabaseFileName)
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	entry := Entry{Sequence: 1, Epoch: cfg.Epoch, Incarnation: cfg.Incarnation, Domain: "domain", Payload: []byte(`{"key":"value"}`), Decision: "commit"}
	entry.Hash = entryHash(entry)
	err = db.Update(func(tx *bolt.Tx) error {
		encoded, err := json.Marshal(entry)
		if err != nil {
			return err
		}
		if err := tx.Bucket(entriesBucket).Put(seqKey(entry.Sequence), encoded); err != nil {
			return err
		}
		var status Status
		if err := json.Unmarshal(tx.Bucket(stateBucket).Get(stateKey), &status); err != nil {
			return err
		}
		status.Last, status.Committed, status.Applied = 1, 1, 1
		status.HeadHash = entry.Hash
		status.DomainApplied = map[string]uint64{"domain": 1}
		return putState(tx, status)
	})
	if err == nil {
		err = db.Sync()
	}
	err = errors.Join(err, db.Close())
	if err != nil {
		t.Fatal(err)
	}
}

func seedDurableMigrationFence(t *testing.T, directory string, manifest AuthorityMigrationManifest) string {
	t.Helper()
	fence := MigrationFence{
		Format: migrationFenceFormat, FormatVersion: migrationFenceVersion,
		MigrationID:          "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		AuthorityMigrationID: manifest.MigrationID,
		NativeMigrationID:    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		Destination:          MigrationEngine{Engine: manifest.Source.Engine, Version: manifest.Source.EngineVersion},
		Source:               manifest.Source,
	}
	raw, err := json.Marshal(fence)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(filepath.Join(directory, authorityDatabaseFileName), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucketIfNotExists(migrationFenceBucket)
		if err != nil {
			return err
		}
		return bucket.Put(migrationFenceKey, raw)
	})
	err = errors.Join(err, db.Sync(), db.Close())
	if err != nil {
		t.Fatal(err)
	}
	return fence.MigrationID
}

func seedWeightedSourceMembershipEvidence(t *testing.T, directory string, manifest AuthorityMigrationManifest, fenceID string) string {
	t.Helper()
	members := []weightedraft.Member{{ID: manifest.Source.NodeID, Weight: 1, Priority: 100}}
	if err := weightedraft.Initialize(weightedraft.Config{
		Directory: filepath.Join(directory, "raft"), ClusterID: manifest.Source.ClusterID,
		NodeID: manifest.Source.NodeID, Members: members,
	}); err != nil {
		t.Fatal(err)
	}
	evidence := WeightedSourceMembershipEvidence{
		Format: weightedSourceMembershipEvidenceFormat, FormatVersion: weightedSourceMembershipEvidenceVersion,
		MigrationID: manifest.MigrationID, SourceDigest: manifest.SourceDigest, SourceFenceID: fenceID,
		ClusterID: manifest.Source.ClusterID, NodeID: manifest.Source.NodeID,
		ConfigHash: weightedraft.ConfigHashForMembers(manifest.Source.ClusterID, members), Members: members,
		CreatedAt: "2026-11-29T03:04:05Z",
	}
	path := filepath.Join(directory, "source-membership.json")
	if err := PublishWeightedSourceMembershipEvidence(path, manifest, evidence); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestExecuteAuthorityMigrationKeepsSourceAndPublishesIndependentDestination(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 24, 4, 5, 6, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "authority-destination")
	got, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft)
	if err != nil {
		t.Fatal(err)
	}
	if !sameMigrationIdentity(got, manifest) {
		t.Fatalf("manifest=%+v want=%+v", got, manifest)
	}
	sourceMarker, exists, err := readEngineIdentity(source)
	if err != nil || !exists {
		t.Fatalf("source marker: %v %t", err, exists)
	}
	if sourceMarker.Engine != EnginePairedAuthority {
		t.Fatalf("source marker changed to %q", sourceMarker.Engine)
	}
	sourceStatus, err := readAuthorityStatus(filepath.Join(source, authorityDatabaseFileName))
	if err != nil {
		t.Fatal(err)
	}
	if sourceStatus.Consensus != "" {
		t.Fatalf("source consensus changed to %q", sourceStatus.Consensus)
	}
	destinationStatus, stamp, err := readAuthorityStatusAndStamp(filepath.Join(destination, authorityDatabaseFileName))
	if err != nil {
		t.Fatal(err)
	}
	if destinationStatus.Consensus != string(EngineHashiCorpRaft) || stamp.MigrationID != manifest.MigrationID {
		t.Fatalf("destination status=%+v stamp=%+v", destinationStatus, stamp)
	}
	if _, err := os.Stat(filepath.Join(destination, "raft")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("destination unexpectedly contains weighted raft state: %v", err)
	}
	if err := ensureConsensusEngineOwnership(destination, hashicorpConsensusEngine, nil); err != nil {
		t.Fatalf("destination marker gate: %v", err)
	}
	marker, _, err := readEngineIdentity(destination)
	if err != nil || marker.Engine != EngineHashiCorpRaft {
		t.Fatalf("destination marker after gate=%+v err=%v", marker, err)
	}
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatalf("idempotent execution: %v", err)
	}
}

func TestPrepareHashiCorpAuthoritySeedMaterializesEveryMemberAndIsIdempotent(t *testing.T) {
	image := neutralSnapshotImageFixture(t)
	authorityManifest := migrationManifestForSnapshotImage(t, image)
	payload := encodeNeutralImageForTest(t, image)
	imageDirectory := t.TempDir()
	if _, err := PublishAuthoritySnapshotImageArtifact(imageDirectory, authorityManifest, payload, time.Date(2026, 11, 29, 1, 2, 3, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	members := []HashiCorpTargetMember{
		{NodeID: "seed-a", Address: "127.0.0.1:18101", PeerNodeID: "raft:seed-a", Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch, CertificateFingerprint: strings.Repeat("a", 64)},
		{NodeID: "seed-b", Address: "127.0.0.1:18102", PeerNodeID: "raft:seed-b", Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch, CertificateFingerprint: strings.Repeat("b", 64)},
		{NodeID: "seed-c", Address: "127.0.0.1:18103", PeerNodeID: "raft:seed-c", Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch, CertificateFingerprint: strings.Repeat("c", 64)},
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, image.ClusterID, "seed-group", 4, image.SourceEpoch, members, time.Date(2026, 11, 29, 1, 2, 4, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	sourceDirectory := filepath.Join(root, "source")
	sourceFenceID := seedDurableMigrationFence(t, sourceDirectory, authorityManifest)
	sourceMembershipPath := seedWeightedSourceMembershipEvidence(t, sourceDirectory, authorityManifest, sourceFenceID)
	destinations := map[string]string{
		"seed-a": filepath.Join(root, "a"),
		"seed-b": filepath.Join(root, "b"),
		"seed-c": filepath.Join(root, "c"),
	}
	inventoryPath := filepath.Join(root, "inventory.json")
	spec := HashiCorpAuthoritySeedSpec{
		Authority: authorityManifest, Target: target, SourceDirectory: sourceDirectory, SourceFenceID: sourceFenceID, SourceMembershipPath: sourceMembershipPath, ImageDir: imageDirectory,
		Destinations: destinations, Quarantine: filepath.Join(root, "quarantine"), Inventory: inventoryPath,
	}
	missingMembership := spec
	missingMembership.SourceMembershipPath = ""
	if _, err := PrepareHashiCorpAuthoritySeed(missingMembership); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("missing weighted source membership evidence accepted: %v", err)
	}
	for node, destination := range destinations {
		if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("missing membership gate wrote destination %q: %v", node, err)
		}
	}
	inventory, err := PrepareHashiCorpAuthoritySeed(spec)
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory.Members) != len(members) {
		t.Fatalf("inventory members=%d want=%d", len(inventory.Members), len(members))
	}
	if err := ValidateHashiCorpAuthoritySeedInventory(target, inventory); err != nil {
		t.Fatalf("seed inventory validation: %v", err)
	}
	for _, member := range target.Members {
		if _, err := inspectHashiCorpAuthoritySeedMember(target, member, destinations[member.NodeID]); err != nil {
			t.Fatalf("seed member %q: %v", member.NodeID, err)
		}
	}
	if _, err := os.Stat(inventoryPath); err != nil {
		t.Fatalf("published inventory: %v", err)
	}
	later := inventory
	later.CreatedAt = time.Date(2026, 11, 29, 2, 2, 3, 0, time.UTC).Format(time.RFC3339)
	if err := PublishHashiCorpAuthoritySeedInventory(inventoryPath, target, later); err != nil {
		t.Fatalf("idempotent inventory publication with a later observation time: %v", err)
	}
	markerPath := filepath.Join(destinations["seed-a"], "bootstrap-state.json")
	markerRaw, err := os.ReadFile(markerPath)
	if err != nil {
		t.Fatal(err)
	}
	completeMarker := strings.Replace(string(markerRaw), `"state":"initializing"`, `"state":"complete"`, 1)
	if completeMarker == string(markerRaw) {
		t.Fatal("seed marker did not contain initializing state")
	}
	if err := os.WriteFile(markerPath, []byte(completeMarker), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := PrepareHashiCorpAuthoritySeed(spec); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("completed seed marker was accepted: %v", err)
	}
	if err := os.WriteFile(markerPath, markerRaw, 0600); err != nil {
		t.Fatal(err)
	}
	retry, err := PrepareHashiCorpAuthoritySeed(spec)
	if err != nil {
		t.Fatalf("idempotent seed: %v", err)
	}
	if retry.CreatedAt != inventory.CreatedAt {
		t.Fatalf("idempotent inventory timestamp changed: first=%q retry=%q", inventory.CreatedAt, retry.CreatedAt)
	}
	if len(inventory.Members) != len(retry.Members) {
		t.Fatalf("idempotent inventory changed: first=%+v retry=%+v", inventory, retry)
	}
	for i := range inventory.Members {
		if inventory.Members[i] != retry.Members[i] {
			t.Fatalf("idempotent inventory changed: first=%+v retry=%+v", inventory, retry)
		}
	}
	// A retry with the same target identity but a different CPFSAIM1 artifact
	// must not accept the already-present directories as an idempotent success.
	// The seed inventory covers member files, while the fresh snapshot payload
	// remains bound to the artifact supplied by this invocation.
	changedImage := cloneAuthoritySnapshotImage(image)
	changedImage.Domains[0].Payload = append(changedImage.Domains[0].Payload, '!')
	changedPayload, err := EncodeAuthoritySnapshotImage(changedImage)
	if err != nil {
		t.Fatal(err)
	}
	changedImageDirectory := filepath.Join(root, "image-changed")
	if err := os.Mkdir(changedImageDirectory, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := PublishAuthoritySnapshotImageArtifact(changedImageDirectory, authorityManifest, changedPayload, time.Date(2026, 11, 29, 1, 2, 5, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	beforeMembers := append([]HashiCorpTargetStateRecord(nil), inventory.Members...)
	inventoryBytesBefore, err := os.ReadFile(inventoryPath)
	if err != nil {
		t.Fatal(err)
	}
	changedSpec := spec
	changedSpec.ImageDir = changedImageDirectory
	if _, err := PrepareHashiCorpAuthoritySeed(changedSpec); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("changed image was accepted by all-present retry: %v", err)
	}
	after, err := inspectHashiCorpAuthoritySeed(target, destinations, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if !slicesEqual(beforeMembers, after.Members) {
		t.Fatalf("changed-image retry modified seed member state: before=%+v after=%+v", beforeMembers, after.Members)
	}
	inventoryBytesAfter, err := os.ReadFile(inventoryPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(inventoryBytesBefore, inventoryBytesAfter) {
		t.Fatal("changed-image retry rewrote seed inventory")
	}
}

func TestPrepareHashiCorpAuthoritySeedBindsSourceCaptureBeforeWriting(t *testing.T) {
	image := neutralSnapshotImageFixture(t)
	authorityManifest := migrationManifestForSnapshotImage(t, image)
	payload := encodeNeutralImageForTest(t, image)
	root := t.TempDir()
	sourceDirectory := filepath.Join(root, "source")
	sourceFenceID := seedDurableMigrationFence(t, sourceDirectory, authorityManifest)
	fence, err := ReadMigrationFence(sourceDirectory, sourceFenceID)
	if err != nil {
		t.Fatal(err)
	}
	fence.Destination = authorityManifest.Destination
	fenceRaw, err := json.Marshal(fence)
	if err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(filepath.Join(sourceDirectory, authorityDatabaseFileName), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error { return tx.Bucket(migrationFenceBucket).Put(migrationFenceKey, fenceRaw) })
	err = errors.Join(err, db.Sync(), db.Close())
	if err != nil {
		t.Fatal(err)
	}
	groupID := "seed-capture-group"
	members := []weightedraft.Member{{ID: image.SourceNodeID, Weight: 1, Priority: 100}}
	if err := weightedraft.Initialize(weightedraft.Config{Directory: filepath.Join(sourceDirectory, "raft"), ClusterID: groupID, NodeID: image.SourceNodeID, Members: members}); err != nil {
		t.Fatal(err)
	}
	membership := WeightedSourceMembershipEvidence{Format: weightedSourceMembershipEvidenceFormat, FormatVersion: weightedSourceMembershipEvidenceGroupVersion,
		MigrationID: authorityManifest.MigrationID, SourceDigest: authorityManifest.SourceDigest, SourceFenceID: sourceFenceID,
		ClusterID: image.ClusterID, RaftGroupID: groupID, NodeID: image.SourceNodeID,
		ConfigHash: weightedraft.ConfigHashForMembers(groupID, members), Members: members, CreatedAt: authorityManifest.CreatedAt}
	membershipPath := filepath.Join(root, "membership.json")
	if err := PublishWeightedSourceMembershipEvidence(membershipPath, authorityManifest, membership); err != nil {
		t.Fatal(err)
	}
	live := Status{Version: Version, ClusterID: image.ClusterID, NodeID: image.SourceNodeID, PeerNodeID: "raft:" + groupID,
		Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch, Role: Leader, Last: image.Last, Committed: image.Committed,
		Applied: image.Applied, HeadHash: image.HeadHash, Ready: true, Active: true, Consensus: string(EngineWeightedRaft),
		Term: 1, LeaderID: image.SourceNodeID, Activation: 1, DomainApplied: cloneDomainApplied(image.DomainApplied)}
	capture := MigrationSourceCapture{Version: MigrationSourceCaptureVersion, AuthorityService: "meta", SourceFenceID: sourceFenceID,
		MaxImageBytes: SourceCaptureMaxImageBytes, Live: live, Authority: authorityManifest, Membership: membership,
		SourceImage: payload, SourceImageSHA256: AuthoritySnapshotImageSHA256(payload), QuiesceEvidence: json.RawMessage(`{"fixture":"seed"}`)}
	capture.SHA256, err = migrationSourceCaptureDigest(capture)
	if err != nil {
		t.Fatal(err)
	}
	capturePath := filepath.Join(root, "source-capture.json")
	captureRaw, err := MarshalMigrationSourceCapture(capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(capturePath, captureRaw, 0600); err != nil {
		t.Fatal(err)
	}
	imageDirectory := filepath.Join(root, "image")
	if err := os.MkdirAll(imageDirectory, 0700); err != nil {
		t.Fatal(err)
	}
	artifact, err := PublishAuthoritySnapshotImageArtifact(imageDirectory, authorityManifest, payload, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	targetMembers := []HashiCorpTargetMember{{NodeID: image.SourceNodeID, Address: "127.0.0.1:19101", PeerNodeID: "raft:" + image.SourceNodeID,
		Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch, CertificateFingerprint: strings.Repeat("a", 64)}}
	target, err := NewHashiCorpTargetManifest(authorityManifest, image.ClusterID, groupID, 1, image.SourceEpoch, targetMembers, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	destinations := map[string]string{image.SourceNodeID: filepath.Join(root, "destination")}
	spec := HashiCorpAuthoritySeedSpec{Authority: authorityManifest, Target: target, SourceDirectory: sourceDirectory, SourceFenceID: sourceFenceID,
		SourceMembershipPath: membershipPath, SourceCapturePath: capturePath, ImageDir: imageDirectory, Destinations: destinations,
		Quarantine: filepath.Join(root, "quarantine")}
	if _, err := PrepareHashiCorpAuthoritySeed(spec); err != nil {
		t.Fatalf("source-capture-bound seed rejected: %v", err)
	}
	if _, err := os.Stat(destinations[image.SourceNodeID]); err != nil {
		t.Fatalf("source-capture-bound seed did not publish destination: %v", err)
	}
	if artifact.ImageSHA256 != capture.SourceImageSHA256 || artifact.ImageBytes != int64(len(capture.SourceImage)) {
		t.Fatalf("artifact/capture image identity differs: artifact=%+v capture=%s/%d", artifact, capture.SourceImageSHA256, len(capture.SourceImage))
	}
	changed := capture
	changedImage := cloneAuthoritySnapshotImage(image)
	changedImage.Domains[0].Payload = append(changedImage.Domains[0].Payload, '!')
	changed.SourceImage, err = EncodeAuthoritySnapshotImage(changedImage)
	if err != nil {
		t.Fatal(err)
	}
	changed.SourceImageSHA256 = AuthoritySnapshotImageSHA256(changed.SourceImage)
	changed.SHA256, err = migrationSourceCaptureDigest(changed)
	if err != nil {
		t.Fatal(err)
	}
	changedRaw, err := MarshalMigrationSourceCapture(changed)
	if err != nil {
		t.Fatal(err)
	}
	changedPath := filepath.Join(root, "changed-capture.json")
	if err := os.WriteFile(changedPath, changedRaw, 0600); err != nil {
		t.Fatal(err)
	}
	changedSpec := spec
	changedSpec.SourceCapturePath = changedPath
	changedSpec.Destinations = map[string]string{image.SourceNodeID: filepath.Join(root, "changed-destination")}
	if _, err := PrepareHashiCorpAuthoritySeed(changedSpec); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("source-capture image drift accepted: %v", err)
	}
	if _, err := os.Stat(changedSpec.Destinations[image.SourceNodeID]); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("source-capture image drift wrote destination: %v", err)
	}
}

func TestRollbackHashiCorpAuthoritySeedStateQuarantinesAndRejectsCompletedInventory(t *testing.T) {
	image := neutralSnapshotImageFixture(t)
	authorityManifest := migrationManifestForSnapshotImage(t, image)
	payload := encodeNeutralImageForTest(t, image)
	imageDirectory := t.TempDir()
	if _, err := PublishAuthoritySnapshotImageArtifact(imageDirectory, authorityManifest, payload, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, image.ClusterID, "seed-rollback-group", 7, image.SourceEpoch, []HashiCorpTargetMember{
		{NodeID: "seed-rollback-a", Address: "127.0.0.1:18301", PeerNodeID: "raft:seed-rollback-a", Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch, CertificateFingerprint: strings.Repeat("a", 64)},
		{NodeID: "seed-rollback-b", Address: "127.0.0.1:18302", PeerNodeID: "raft:seed-rollback-b", Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch, CertificateFingerprint: strings.Repeat("b", 64)},
	}, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	sourceDirectory := filepath.Join(root, "source")
	sourceFenceID := seedDurableMigrationFence(t, sourceDirectory, authorityManifest)
	sourceMembershipPath := seedWeightedSourceMembershipEvidence(t, sourceDirectory, authorityManifest, sourceFenceID)
	destinations := map[string]string{
		"seed-rollback-a": filepath.Join(root, "a"),
		"seed-rollback-b": filepath.Join(root, "b"),
	}
	seedInventoryPath := filepath.Join(root, "seed-inventory.json")
	seedInventory, err := PrepareHashiCorpAuthoritySeed(HashiCorpAuthoritySeedSpec{
		Authority: authorityManifest, Target: target, SourceDirectory: sourceDirectory, SourceFenceID: sourceFenceID,
		SourceMembershipPath: sourceMembershipPath, ImageDir: imageDirectory, Destinations: destinations,
		Quarantine: filepath.Join(root, "seed-quarantine"), Inventory: seedInventoryPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	quarantine := filepath.Join(root, "rollback-quarantine")
	// Simulate a crash after the first directory rename. The retry must verify
	// the existing quarantine member and move only the remaining destination.
	if err := os.MkdirAll(quarantine, 0700); err != nil {
		t.Fatal(err)
	}
	firstQuarantine := filepath.Join(quarantine, hashicorpStateNodeSuffix(target.Members[0].NodeID))
	if err := os.Rename(destinations[target.Members[0].NodeID], firstQuarantine); err != nil {
		t.Fatal(err)
	}
	originalRaft, err := os.ReadFile(filepath.Join(firstQuarantine, "raft.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(firstQuarantine, "raft.db"), []byte("tampered-seed"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetManifest(filepath.Join(root, "target.json"), target); err != nil {
		t.Fatal(err)
	}
	if err := RollbackHashiCorpAuthoritySeedState(filepath.Join(root, "target.json"), seedInventoryPath, destinations, quarantine); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("tampered quarantined seed accepted: %v", err)
	}
	if err := os.WriteFile(filepath.Join(firstQuarantine, "raft.db"), originalRaft, 0600); err != nil {
		t.Fatal(err)
	}
	if err := RollbackHashiCorpAuthoritySeedState(filepath.Join(root, "target.json"), seedInventoryPath, destinations, quarantine); err != nil {
		t.Fatal(err)
	}
	for _, member := range target.Members {
		if _, err := os.Lstat(destinations[member.NodeID]); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("seed destination %q remains after rollback: %v", member.NodeID, err)
		}
		if _, err := os.Lstat(filepath.Join(quarantine, hashicorpStateNodeSuffix(member.NodeID))); err != nil {
			t.Fatalf("seed quarantine %q missing: %v", member.NodeID, err)
		}
	}
	if err := RollbackHashiCorpAuthoritySeedState(filepath.Join(root, "target.json"), seedInventoryPath, destinations, quarantine); err != nil {
		t.Fatalf("idempotent seed rollback: %v", err)
	}
	completedPath := filepath.Join(root, "completed-inventory.json")
	completed := HashiCorpTargetStateInventory{Format: hashicorpStateInventoryFormat, FormatVersion: hashicorpStateInventoryVersion,
		MigrationID: target.MigrationID, TargetDigest: target.TargetDigest, CreatedAt: seedInventory.CreatedAt}
	for _, record := range seedInventory.Members {
		completed.Members = append(completed.Members, HashiCorpTargetStateRecord(record))
	}
	if err := PublishHashiCorpTargetStateInventory(completedPath, target, completed); err != nil {
		t.Fatal(err)
	}
	if err := RollbackHashiCorpAuthoritySeedState(filepath.Join(root, "target.json"), completedPath, destinations, filepath.Join(root, "completed-quarantine")); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("completed inventory accepted as seed rollback: %v", err)
	}
}

func TestPrepareHashiCorpAuthoritySeedBindsConversionReceiptBeforeWriting(t *testing.T) {
	image := neutralSnapshotImageFixture(t)
	authorityManifest := migrationManifestForSnapshotImage(t, image)
	payload := encodeNeutralImageForTest(t, image)
	imageDirectory := t.TempDir()
	artifact, err := PublishAuthoritySnapshotImageArtifact(imageDirectory, authorityManifest, payload, time.Date(2026, 11, 29, 3, 2, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	members := []HashiCorpTargetMember{
		{NodeID: "receipt-a", Address: "127.0.0.1:18301", PeerNodeID: "raft:receipt-a", Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch, CertificateFingerprint: strings.Repeat("a", 64)},
		{NodeID: "receipt-b", Address: "127.0.0.1:18302", PeerNodeID: "raft:receipt-b", Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch, CertificateFingerprint: strings.Repeat("b", 64)},
		{NodeID: "receipt-c", Address: "127.0.0.1:18303", PeerNodeID: "raft:receipt-c", Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch, CertificateFingerprint: strings.Repeat("c", 64)},
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, image.ClusterID, "receipt-seed-group", 6, image.SourceEpoch, members, time.Date(2026, 11, 29, 3, 2, 2, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	sourceDirectory := filepath.Join(root, "source")
	sourceFenceID := seedDurableMigrationFence(t, sourceDirectory, authorityManifest)
	sourceMembershipPath := seedWeightedSourceMembershipEvidence(t, sourceDirectory, authorityManifest, sourceFenceID)
	fence, err := ReadMigrationFence(sourceDirectory, sourceFenceID)
	if err != nil {
		t.Fatal(err)
	}
	membership, err := LoadWeightedSourceMembershipEvidence(sourceMembershipPath, authorityManifest)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		t.Fatal(err)
	}
	domains := make([]AuthorityConversionDomain, 0, len(decoded.DomainApplied))
	keys := make([]string, 0, len(decoded.DomainApplied))
	for domain := range decoded.DomainApplied {
		keys = append(keys, domain)
	}
	sort.Strings(keys)
	for _, domain := range keys {
		domains = append(domains, AuthorityConversionDomain{Domain: domain, Applied: decoded.DomainApplied[domain], Bytes: 1, Mode: 0o600, SHA256: strings.Repeat("d", 64)})
	}
	receiptFence := fence
	receiptFence.Destination = authorityManifest.Destination
	receipt, err := NewAuthorityConversionReceipt(authorityManifest, receiptFence, membership, artifact, decoded, strings.Repeat("e", 64), domains, target, time.Date(2026, 11, 29, 3, 2, 3, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	receiptPath := filepath.Join(root, "conversion-receipt.json")
	if err := PublishAuthorityConversionReceipt(receiptPath, receipt); err != nil {
		t.Fatal(err)
	}
	destinations := map[string]string{"receipt-a": filepath.Join(root, "a"), "receipt-b": filepath.Join(root, "b"), "receipt-c": filepath.Join(root, "c")}
	spec := HashiCorpAuthoritySeedSpec{Authority: authorityManifest, Target: target, SourceDirectory: sourceDirectory, SourceFenceID: sourceFenceID, SourceMembershipPath: sourceMembershipPath, ConversionReceiptPath: receiptPath, ImageDir: imageDirectory, Destinations: destinations, Quarantine: filepath.Join(root, "quarantine")}
	if _, err := PrepareHashiCorpAuthoritySeed(spec); err != nil {
		t.Fatalf("receipt-bound seed rejected: %v", err)
	}
	for node, destination := range destinations {
		if _, err := os.Stat(destination); err != nil {
			t.Fatalf("receipt-bound seed did not publish %q: %v", node, err)
		}
	}
	changed := receipt
	changed.ImageSHA256 = strings.Repeat("0", 64)
	changedReceiptPath := filepath.Join(root, "changed-receipt.json")
	if err := PublishAuthorityConversionReceipt(changedReceiptPath, changed); err != nil {
		t.Fatal(err)
	}
	changedSpec := spec
	changedSpec.ConversionReceiptPath = changedReceiptPath
	changedSpec.Destinations = map[string]string{"receipt-a": filepath.Join(root, "changed-a"), "receipt-b": filepath.Join(root, "changed-b"), "receipt-c": filepath.Join(root, "changed-c")}
	if _, err := PrepareHashiCorpAuthoritySeed(changedSpec); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("drifted conversion receipt accepted: %v", err)
	}
	for node, destination := range changedSpec.Destinations {
		if _, statErr := os.Stat(destination); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("drifted receipt wrote destination %q: %v", node, statErr)
		}
	}
}

func TestPrepareHashiCorpAuthoritySeedQuarantinesPartialState(t *testing.T) {
	image := neutralSnapshotImageFixture(t)
	authorityManifest := migrationManifestForSnapshotImage(t, image)
	payload := encodeNeutralImageForTest(t, image)
	imageDirectory := t.TempDir()
	if _, err := PublishAuthoritySnapshotImageArtifact(imageDirectory, authorityManifest, payload, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	members := []HashiCorpTargetMember{
		{NodeID: "seed-a", Address: "127.0.0.1:18201", PeerNodeID: "raft:seed-a", Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch, CertificateFingerprint: strings.Repeat("a", 64)},
		{NodeID: "seed-b", Address: "127.0.0.1:18202", PeerNodeID: "raft:seed-b", Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch, CertificateFingerprint: strings.Repeat("b", 64)},
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, image.ClusterID, "seed-group-fail", 5, image.SourceEpoch, members, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	sourceDirectory := filepath.Join(root, "source")
	sourceFenceID := seedDurableMigrationFence(t, sourceDirectory, authorityManifest)
	sourceMembershipPath := seedWeightedSourceMembershipEvidence(t, sourceDirectory, authorityManifest, sourceFenceID)
	destinations := map[string]string{"seed-a": filepath.Join(root, "a"), "seed-b": filepath.Join(root, "b")}
	stageB := destinations["seed-b"] + ".compactfs-hashicorp-seed-" + target.MigrationID + "-" + hashicorpStateNodeSuffix("seed-b")
	if err := os.MkdirAll(stageB, 0700); err != nil {
		t.Fatal(err)
	}
	quarantine := filepath.Join(root, "quarantine")
	if _, err := PrepareHashiCorpAuthoritySeed(HashiCorpAuthoritySeedSpec{
		Authority: authorityManifest, Target: target, SourceDirectory: sourceDirectory, SourceFenceID: sourceFenceID, SourceMembershipPath: sourceMembershipPath, ImageDir: imageDirectory,
		Destinations: destinations, Quarantine: quarantine,
	}); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("staging collision err=%v", err)
	}
	if _, err := os.Stat(destinations["seed-a"]); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial destination survived: %v", err)
	}
	if _, err := os.Stat(filepath.Join(quarantine, hashicorpStateNodeSuffix("seed-a"))); err != nil {
		t.Fatalf("partial state was not quarantined: %v", err)
	}
	if _, err := os.Stat(stageB); err != nil {
		t.Fatalf("pre-existing staging sentinel was removed: %v", err)
	}
}

func TestPublishHashiCorpDirectoryNoReplacePreservesExistingDestination(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("atomic directory no-replace publication is Linux-only")
	}
	root := t.TempDir()
	stage := filepath.Join(root, "stage")
	destination := filepath.Join(root, "destination")
	if err := os.MkdirAll(filepath.Join(stage, "snapshots"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stage, "marker"), []byte("staged"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(destination, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(destination, "sentinel"), []byte("serving"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := publishHashiCorpDirectoryNoReplace(stage, destination); !errors.Is(err, os.ErrExist) {
		t.Fatalf("existing destination publish err=%v, want os.ErrExist", err)
	}
	if _, err := os.Stat(filepath.Join(stage, "marker")); err != nil {
		t.Fatalf("staged directory was consumed: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(destination, "sentinel"))
	if err != nil || string(got) != "serving" {
		t.Fatalf("existing destination changed: bytes=%q err=%v", got, err)
	}
}

func TestValidatePreparedAuthorityMigrationWithSnapshotImageBindsPreparedCut(t *testing.T) {
	source, sourceCfg, _ := newMigrationFixture(t)
	seedStableMigrationEntry(t, sourceCfg)
	manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 28, 2, 3, 4, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "authority-destination")
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
	entry := Entry{Sequence: 1, Epoch: sourceCfg.Epoch, Incarnation: sourceCfg.Incarnation, Domain: "domain", Payload: []byte(`{"key":"value"}`), Decision: "commit"}
	entry.Hash = entryHash(entry)
	image := AuthoritySnapshotImage{
		AuthorityVersion: Version, ClusterID: sourceCfg.ClusterID, SourceNodeID: sourceCfg.NodeID,
		SourceIncarnation: sourceCfg.Incarnation, SourceEpoch: sourceCfg.Epoch,
		Last: 1, Committed: 1, Applied: 1, HeadHash: entry.Hash,
		DomainApplied: map[string]uint64{"domain": 1}, Journal: []Entry{entry},
		Domains: []SnapshotDomain{{Version: SnapshotDomainVersion, Domain: "domain", Applied: 1}},
	}
	payload, err := EncodeAuthoritySnapshotImage(image)
	if err != nil {
		t.Fatal(err)
	}
	imageDirectory := t.TempDir()
	if _, err := PublishAuthoritySnapshotImageArtifact(imageDirectory, manifest, payload, time.Date(2026, 11, 28, 2, 3, 5, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	got, loaded, err := ValidatePreparedAuthorityMigrationWithSnapshotImage(source, destination, EngineHashiCorpRaft, imageDirectory)
	if err != nil {
		t.Fatal(err)
	}
	if !sameMigrationIdentity(got, manifest) || string(loaded) != string(payload) {
		t.Fatalf("validated artifact mismatch: manifest=%+v payload=%d", got, len(loaded))
	}
	if err := os.WriteFile(AuthoritySnapshotImageArtifactPath(imageDirectory), []byte(`{"format":"compactfs-authority-snapshot-image-artifact"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ValidatePreparedAuthorityMigrationWithSnapshotImage(source, destination, EngineHashiCorpRaft, imageDirectory); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("tampered image artifact was accepted: %v", err)
	}
}

func TestMigratedHashiCorpAuthorityBootstrapsFreshStaticGroup(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	sourceCfg := hashicorpMarkerConfig(t, source)
	sourceCfg.Engine = EnginePairedAuthority
	sourceCfg.Hashicorp = nil
	sourceCfg.Role = Leader
	writeLegacyAuthorityDatabase(t, sourceCfg, "")
	if err := writeEngineIdentity(source, engineIdentityFor(pairedConsensusEngine), nil); err != nil {
		t.Fatal(err)
	}
	seedStableMigrationEntry(t, sourceCfg)
	manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 25, 10, 11, 12, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(root, "destination")
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
	cfg := hashicorpMarkerConfig(t, destination)
	cfg.Role = Leader
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	registerApplied := uint64(1)
	if err := a.Register("domain", func(_ context.Context, sequence uint64, _ []byte) error {
		registerApplied = sequence
		return nil
	}); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("domain", func(context.Context) (uint64, error) { return registerApplied, nil }); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.StartHashiCorpRaft(context.Background(), func(context.Context, Status) error { return nil }); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	defer a.Close()
	deadline := time.Now().Add(5 * time.Second)
	for !a.Status().Active && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if status := a.Status(); !status.Active {
		t.Fatalf("migrated HashiCorp target did not activate: %+v", status)
	}
	result, err := a.Commit(context.Background(), "domain", []byte(`{"key":"post-cut"}`))
	if err != nil {
		t.Fatal(err)
	}
	if result.Sequence != manifest.Source.Applied+1 || registerApplied != result.Sequence {
		t.Fatalf("post-cut result=%+v applied=%d source=%+v", result, registerApplied, manifest.Source)
	}
	for _, name := range []string{hashicorpEngineMarkerFileName, hashicorpStoreFileName, hashicorpBootstrapFile} {
		if _, err := os.Stat(filepath.Join(destination, hashicorpStateDirName, name)); err != nil {
			t.Fatalf("missing bootstrapped HashiCorp state %s: %v", name, err)
		}
	}
}

// TestRollbackAuthorityMigrationRejectsStartedHashiCorpDestination closes the
// offline rollback window: once the prepared destination has bootstrapped
// HashiCorp Raft and committed a post-cut entry, its authority database no
// longer matches the source cut. Rollback must fail closed before creating a
// quarantine directory, leaving the started destination intact.
func TestRollbackAuthorityMigrationRejectsStartedHashiCorpDestination(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	sourceCfg := hashicorpMarkerConfig(t, source)
	sourceCfg.Engine = EnginePairedAuthority
	sourceCfg.Hashicorp = nil
	sourceCfg.Role = Leader
	writeLegacyAuthorityDatabase(t, sourceCfg, "")
	if err := writeEngineIdentity(source, engineIdentityFor(pairedConsensusEngine), nil); err != nil {
		t.Fatal(err)
	}
	seedStableMigrationEntry(t, sourceCfg)
	manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(root, "destination")
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
	cfg := hashicorpMarkerConfig(t, destination)
	cfg.Role = Leader
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	applied := uint64(1)
	if err := a.Register("domain", func(_ context.Context, sequence uint64, _ []byte) error {
		applied = sequence
		return nil
	}); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("domain", func(context.Context) (uint64, error) { return applied, nil }); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.StartHashiCorpRaft(context.Background(), func(context.Context, Status) error { return nil }); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !a.Status().Active && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if status := a.Status(); !status.Active {
		_ = a.Close()
		t.Fatalf("migrated HashiCorp target did not activate: %+v", status)
	}
	result, err := a.Commit(context.Background(), "domain", []byte(`{"key":"started-before-rollback"}`))
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if result.Sequence != manifest.Source.Applied+1 || applied != result.Sequence {
		_ = a.Close()
		t.Fatalf("post-cut result=%+v applied=%d source=%+v", result, applied, manifest.Source)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{hashicorpEngineMarkerFileName, hashicorpStoreFileName, hashicorpBootstrapFile} {
		if _, err := os.Stat(filepath.Join(destination, hashicorpStateDirName, name)); err != nil {
			t.Fatalf("started destination lacks HashiCorp state %s: %v", name, err)
		}
	}
	quarantine := filepath.Join(root, "quarantine")
	if _, err := RollbackAuthorityMigration(destination, quarantine); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("rollback accepted a started HashiCorp destination: %v", err)
	}
	if _, err := os.Lstat(quarantine); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed rollback created or mutated quarantine: %v", err)
	}
	if _, err := os.Stat(filepath.Join(destination, "authority.db")); err != nil {
		t.Fatalf("failed rollback removed the started destination: %v", err)
	}
}

func TestMigratedHashiCorpAuthorityRunsTargetRuntimePreflightBeforeOpen(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	sourceCfg := hashicorpMarkerConfig(t, source)
	sourceCfg.Engine = EnginePairedAuthority
	sourceCfg.Hashicorp = nil
	sourceCfg.Role = Leader
	writeLegacyAuthorityDatabase(t, sourceCfg, "")
	if err := writeEngineIdentity(source, engineIdentityFor(pairedConsensusEngine), nil); err != nil {
		t.Fatal(err)
	}
	seedStableMigrationEntry(t, sourceCfg)
	manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 25, 10, 11, 12, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(root, "destination")
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
	cfg := hashicorpMarkerConfig(t, destination)
	cfg.Role = Leader
	members := []HashiCorpTargetMember{{
		NodeID: "authority-1", Address: cfg.Hashicorp.Advertise, PeerNodeID: "raft:wrong",
		Incarnation: cfg.Incarnation, Epoch: cfg.Epoch,
		CertificateFingerprint: cfg.Hashicorp.Transport.PeerCertificates["authority-1"],
	}}
	target, err := NewHashiCorpTargetManifest(manifest, cfg.ClusterID, cfg.Hashicorp.GroupID, cfg.Hashicorp.Generation, cfg.Epoch, members, time.Date(2026, 11, 25, 10, 11, 13, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetManifest(HashiCorpTargetManifestPath(destination), target); err != nil {
		t.Fatal(err)
	}
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.StartHashiCorpRaft(context.Background(), func(context.Context, Status) error { return nil }); !errors.Is(err, ErrMigrationMismatch) {
		_ = a.Close()
		t.Fatalf("runtime PeerNodeID mismatch reached Raft start: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(destination, hashicorpStateDirName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("preflight mismatch created HashiCorp state: %v", err)
	}
}

func TestMigratedHashiCorpAuthorityRejectsMultiMemberFreshBootstrap(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	sourceCfg := hashicorpMarkerConfig(t, source)
	sourceCfg.Engine = EnginePairedAuthority
	sourceCfg.Hashicorp = nil
	sourceCfg.Role = Leader
	writeLegacyAuthorityDatabase(t, sourceCfg, "")
	if err := writeEngineIdentity(source, engineIdentityFor(pairedConsensusEngine), nil); err != nil {
		t.Fatal(err)
	}
	seedStableMigrationEntry(t, sourceCfg)
	if _, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(root, "destination")
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
	cfg := hashicorpMarkerConfig(t, destination)
	cfg.Role = Leader
	cfg.Hashicorp.Members = append(cfg.Hashicorp.Members,
		hashicorpraft.Member{ID: "authority-2", Address: "127.0.0.1:23002"},
		hashicorpraft.Member{ID: "authority-3", Address: "127.0.0.1:23003"})
	cfg.Hashicorp.Transport.PeerCertificates["authority-2"] = strings.Repeat("a", 64)
	cfg.Hashicorp.Transport.PeerCertificates["authority-3"] = strings.Repeat("b", 64)
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err := a.Register("domain", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("domain", func(context.Context) (uint64, error) { return 1, nil }); err != nil {
		t.Fatal(err)
	}
	if err := a.StartHashiCorpRaft(context.Background(), func(context.Context, Status) error { return nil }); err == nil || !strings.Contains(err.Error(), "requires durable state for 3 static members") {
		t.Fatalf("multi-member fresh bootstrap err=%v", err)
	}
}

func TestMigratedHashiCorpAuthorityRejectsPartialBootstrapState(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	sourceCfg := hashicorpMarkerConfig(t, source)
	sourceCfg.Engine = EnginePairedAuthority
	sourceCfg.Hashicorp = nil
	sourceCfg.Role = Leader
	writeLegacyAuthorityDatabase(t, sourceCfg, "")
	if err := writeEngineIdentity(source, engineIdentityFor(pairedConsensusEngine), nil); err != nil {
		t.Fatal(err)
	}
	seedStableMigrationEntry(t, sourceCfg)
	if _, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(root, "destination")
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
	cfg := hashicorpMarkerConfig(t, destination)
	cfg.Role = Leader
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Register("domain", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("domain", func(context.Context) (uint64, error) { return 1, nil }); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.StartHashiCorpRaft(context.Background(), func(context.Context, Status) error { return nil }); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(destination, hashicorpStateDirName, hashicorpStoreFileName)); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.Register("domain", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := reopened.RegisterWatermark("domain", func(context.Context) (uint64, error) { return 1, nil }); err != nil {
		t.Fatal(err)
	}
	if err := reopened.StartHashiCorpRaft(context.Background(), func(context.Context, Status) error { return nil }); err == nil {
		t.Fatal("partial HashiCorp bootstrap state was accepted")
	}
}

func TestValidatePreparedAuthorityMigrationRechecksBothDirectories(t *testing.T) {
	t.Run("matching source and destination", func(t *testing.T) {
		source, _, _ := newMigrationFixture(t)
		manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 25, 7, 8, 9, 0, time.UTC))
		if err != nil {
			t.Fatal(err)
		}
		destination := filepath.Join(t.TempDir(), "authority-destination")
		if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
			t.Fatal(err)
		}
		got, err := ValidatePreparedAuthorityMigration(source, destination, EngineHashiCorpRaft)
		if err != nil {
			t.Fatal(err)
		}
		if !sameMigrationIdentity(got, manifest) {
			t.Fatalf("validated manifest=%+v want=%+v", got, manifest)
		}
	})
	t.Run("source cut changed", func(t *testing.T) {
		source, paired, _ := newMigrationFixture(t)
		if _, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
		destination := filepath.Join(t.TempDir(), "authority-destination")
		if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
			t.Fatal(err)
		}
		convertFixtureDatabase(t, paired, "", nil, func(status *Status) { status.Last++ })
		if _, err := ValidatePreparedAuthorityMigration(source, destination, EngineHashiCorpRaft); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("changed source accepted: %v", err)
		}
	})
	t.Run("destination cut changed", func(t *testing.T) {
		source, _, _ := newMigrationFixture(t)
		if _, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
		destination := filepath.Join(t.TempDir(), "authority-destination")
		if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
			t.Fatal(err)
		}
		destinationCfg := engineTestConfig(destination, hashicorpConsensusEngine)
		convertFixtureDatabase(t, destinationCfg, string(EngineHashiCorpRaft), nil, func(status *Status) { status.Last++ })
		if _, err := ValidatePreparedAuthorityMigration(source, destination, EngineHashiCorpRaft); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("changed destination accepted: %v", err)
		}
	})
}

func TestExecuteAuthorityMigrationDoesNotCopySiblingNativeDomains(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	nativeRoot := filepath.Join(filepath.Dir(source), "native-domains")
	if err := os.Mkdir(nativeRoot, 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"namespace.db", "placement.db", "writerlease.db"} {
		if err := os.WriteFile(filepath.Join(nativeRoot, name), []byte("operator-owned-native-state"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 24, 4, 5, 6, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "authority-destination")
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(destination, "native-domains")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("executor copied sibling native directory: %v", err)
	}
	for _, name := range []string{"namespace.db", "placement.db", "writerlease.db"} {
		got, err := os.ReadFile(filepath.Join(nativeRoot, name))
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != "operator-owned-native-state" {
			t.Fatalf("executor changed sibling native file %s", name)
		}
	}
	if manifest.MigrationID == "" {
		t.Fatal("migration manifest has no identity")
	}
}

func TestExecuteAuthorityMigrationRejectsMissingManifestAndExistingDestination(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	destination := filepath.Join(t.TempDir(), "authority-destination")
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("missing manifest err=%v", err)
	}
	if err := os.Mkdir(destination, 0700); err != nil {
		t.Fatal(err)
	}
	manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err == nil || !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("unplayable existing destination err=%v manifest=%v", err, manifest)
	}
}

func TestAuthorityMigrationRejectsOverlappingAndSymlinkedPaths(t *testing.T) {
	t.Run("destination nested under source", func(t *testing.T) {
		source, _, _ := newMigrationFixture(t)
		if _, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
		destination := filepath.Join(source, "nested-destination")
		if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("nested destination accepted: %v", err)
		}
		if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("nested destination was created: %v", err)
		}
	})

	t.Run("destination parent symlink", func(t *testing.T) {
		source, _, _ := newMigrationFixture(t)
		if _, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
		root := t.TempDir()
		outside := t.TempDir()
		link := filepath.Join(root, "link")
		if err := os.Symlink(outside, link); err != nil {
			t.Fatal(err)
		}
		destination := filepath.Join(link, "destination")
		if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("symlinked destination parent accepted: %v", err)
		}
		if _, err := os.Stat(filepath.Join(outside, "destination")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("symlink target was modified: %v", err)
		}
	})
}

func TestRollbackAuthorityMigrationRetainsDestinationAndSource(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 24, 5, 6, 7, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "authority-destination")
	if _, err = ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
	if err = ensureConsensusEngineOwnership(destination, hashicorpConsensusEngine, nil); err != nil {
		t.Fatal(err)
	}
	quarantine := filepath.Join(t.TempDir(), "authority-rollback")
	got, err := RollbackAuthorityMigration(destination, quarantine)
	if err != nil {
		t.Fatal(err)
	}
	if !sameMigrationIdentity(got, manifest) {
		t.Fatalf("rollback manifest=%+v want=%+v", got, manifest)
	}
	if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("destination remains after rollback: %v", err)
	}
	if _, err := os.Stat(filepath.Join(quarantine, authorityDatabaseFileName)); err != nil {
		t.Fatalf("quarantine lost destination database: %v", err)
	}
	if _, err := os.Stat(filepath.Join(source, authorityDatabaseFileName)); err != nil {
		t.Fatalf("rollback lost source database: %v", err)
	}
}

func TestValidateQuarantinedAuthorityMigrationBindsDestinationBytes(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 24, 6, 7, 8, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "authority-destination")
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
	quarantine := filepath.Join(t.TempDir(), "authority-quarantine")
	if _, err := RollbackAuthorityMigration(destination, quarantine); err != nil {
		t.Fatal(err)
	}
	got, err := ValidateQuarantinedAuthorityMigration(quarantine)
	if err != nil {
		t.Fatalf("validate intact quarantine: %v", err)
	}
	if !sameMigrationIdentity(got, manifest) {
		t.Fatalf("quarantined manifest=%+v want=%+v", got, manifest)
	}
	// A directory that still has the manifest but lost the migration stamp is
	// not evidence that the prepared destination was preserved.
	db, err := bolt.Open(filepath.Join(quarantine, authorityDatabaseFileName), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	updateErr := db.Update(func(tx *bolt.Tx) error {
		return tx.DeleteBucket([]byte(migrationStampBucket))
	})
	err = errors.Join(updateErr, db.Sync(), db.Close())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ValidateQuarantinedAuthorityMigration(quarantine); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("unstamped quarantine err=%v", err)
	}
}

func TestValidateQuarantinedAuthorityMigrationRequiresManifestAndDirectory(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent")
	if _, err := ValidateQuarantinedAuthorityMigration(missing); err == nil {
		t.Fatal("missing quarantine directory was accepted")
	}
	empty := t.TempDir()
	if _, err := ValidateQuarantinedAuthorityMigration(empty); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("empty quarantine directory err=%v", err)
	}
}

func TestAuthorityMigrationRejectsUnstableSourceCut(t *testing.T) {
	t.Run("plan rejects pending tail", func(t *testing.T) {
		source, paired, _ := newMigrationFixture(t)
		convertFixtureDatabase(t, paired, "", nil, func(status *Status) {
			status.Last = 3
			status.Committed = 2
			status.Applied = 2
			status.Pending = true
		})
		if _, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC()); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("unstable plan err=%v", err)
		}
	})

	t.Run("execute rechecks source after planning", func(t *testing.T) {
		source, paired, _ := newMigrationFixture(t)
		manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC())
		if err != nil {
			t.Fatal(err)
		}
		convertFixtureDatabase(t, paired, "", nil, func(status *Status) {
			status.Last = 1
			status.Committed = 0
			status.Applied = 0
			status.Pending = true
		})
		if _, err := ExecuteAuthorityMigration(source, filepath.Join(t.TempDir(), "destination"), EngineHashiCorpRaft); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("unstable execute err=%v manifest=%+v", err, manifest)
		}
	})
}
