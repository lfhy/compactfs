package authority

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

type preStartPackageFixture struct {
	spec        HashiCorpPreStartExecutorSpec
	root        string
	ids         []string
	capturePath string
}

func newPreStartPackageFixture(t *testing.T) preStartPackageFixture {
	t.Helper()
	root := t.TempDir()
	manifest, imagePayload := seedProcessMigrationImage(t)
	image, err := DecodeAuthoritySnapshotImage(imagePayload)
	if err != nil {
		t.Fatal(err)
	}
	imageDir := filepath.Join(root, "image")
	if err := os.Mkdir(imageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := PublishAuthoritySnapshotImageArtifact(imageDir, manifest, imagePayload, time.Date(2026, 12, 5, 1, 0, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(root, "source")
	seedHashiCorpRootSetSource(t, source, manifest, image)
	fenceID := seedDurableMigrationFence(t, source, manifest)
	db, err := bolt.Open(filepath.Join(source, authorityDatabaseFileName), 0o600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		var fence MigrationFence
		if err := json.Unmarshal(tx.Bucket(migrationFenceBucket).Get(migrationFenceKey), &fence); err != nil {
			return err
		}
		fence.Destination = manifest.Destination
		raw, err := json.Marshal(fence)
		if err != nil {
			return err
		}
		return tx.Bucket(migrationFenceBucket).Put(migrationFenceKey, raw)
	})
	err = errors.Join(err, db.Sync(), db.Close())
	if err != nil {
		t.Fatal(err)
	}
	membershipPath := seedWeightedSourceMembershipEvidence(t, source, manifest, fenceID)
	membership, err := LoadWeightedSourceMembershipEvidence(membershipPath, manifest)
	if err != nil {
		t.Fatal(err)
	}
	membership.FormatVersion = weightedSourceMembershipEvidenceGroupVersion
	membership.RaftGroupID = membership.ClusterID
	membership.CreatedAt = manifest.CreatedAt
	if err := os.Remove(membershipPath); err != nil {
		t.Fatal(err)
	}
	if err := PublishWeightedSourceMembershipEvidence(membershipPath, manifest, membership); err != nil {
		t.Fatal(err)
	}
	ids := []string{"prestart-1", "prestart-2", "prestart-3"}
	members := make([]HashiCorpTargetMember, len(ids))
	for i, id := range ids {
		members[i] = HashiCorpTargetMember{NodeID: id, Address: "127.0.0.1:" + []string{"19101", "19102", "19103"}[i], PeerNodeID: "raft:" + id, Incarnation: manifest.Source.Incarnation, Epoch: manifest.Source.Epoch, CertificateFingerprint: strings.Repeat(string('a'+byte(i)), 64)}
	}
	target, err := NewHashiCorpTargetManifest(manifest, manifest.Source.ClusterID, "prestart-group", 4, manifest.Source.Epoch, members, time.Date(2026, 12, 5, 1, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	artifact, _, err := LoadAuthoritySnapshotImageArtifact(imageDir, manifest)
	if err != nil {
		t.Fatal(err)
	}
	nativeDomains := make([]AuthorityConversionDomain, 0, len(image.DomainApplied))
	for _, domain := range []string{"inode-attributes", "namespace", "writer-lease"} {
		nativeDomains = append(nativeDomains, AuthorityConversionDomain{Domain: domain, Applied: image.DomainApplied[domain], Bytes: 1, Mode: 0o600, SHA256: strings.Repeat("b", 64)})
	}
	fence := MigrationFence{Format: migrationFenceFormat, FormatVersion: migrationFenceVersion, MigrationID: fenceID, AuthorityMigrationID: manifest.MigrationID, NativeMigrationID: strings.Repeat("b", 32), Destination: manifest.Destination, Source: manifest.Source}
	receipt, err := NewAuthorityConversionReceipt(manifest, fence, membership, artifact, image, strings.Repeat("d", 64), nativeDomains, target, time.Date(2026, 12, 5, 1, 0, 2, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	receiptPath := filepath.Join(root, "receipt.json")
	if err := PublishAuthorityConversionReceipt(receiptPath, receipt); err != nil {
		t.Fatal(err)
	}
	roots := make(map[string]string, len(ids))
	states := make(map[string]string, len(ids))
	quarantines := make(map[string]string, len(ids))
	for _, id := range ids {
		roots[id] = filepath.Join(root, "authority", id)
		states[id] = filepath.Join(roots[id], hashicorpStateDirName)
		quarantines[id] = filepath.Join(root, "authority-quarantine", id)
	}
	if err := PrepareHashiCorpAuthorityRootSet(source, target, roots, filepath.Join(root, "root-set-quarantine")); err != nil {
		t.Fatal(err)
	}
	seedPath := filepath.Join(root, "seed.json")
	if _, err := PrepareHashiCorpAuthoritySeed(HashiCorpAuthoritySeedSpec{Authority: manifest, Target: target, SourceDirectory: source, SourceFenceID: fenceID, SourceMembershipPath: membershipPath, ConversionReceiptPath: receiptPath, ImageDir: imageDir, Destinations: states, Quarantine: filepath.Join(root, "seed-quarantine"), Inventory: seedPath}); err != nil {
		t.Fatal(err)
	}
	seed, err := LoadHashiCorpAuthoritySeedInventory(seedPath, target)
	if err != nil {
		t.Fatal(err)
	}
	sidecars := make(map[string]HashiCorpFirstStartRestore, len(ids))
	for _, id := range ids {
		sidecar, buildErr := BuildHashiCorpFirstStartRestore(manifest, target, receipt, seed, id, time.Date(2026, 12, 5, 1, 0, 3, 0, time.UTC))
		if buildErr != nil {
			t.Fatal(buildErr)
		}
		sidecars[id] = sidecar
		if err := PublishHashiCorpFirstStartRestore(HashiCorpFirstStartRestorePath(roots[id]), sidecar); err != nil {
			t.Fatal(err)
		}
	}
	bundle, err := BuildHashiCorpFirstStartRestoreBundle(manifest, target, receipt, seed, sidecars, time.Date(2026, 12, 5, 1, 0, 4, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	bundlePath := filepath.Join(root, "bundle.json")
	if err := PublishHashiCorpFirstStartRestoreBundle(bundlePath, bundle); err != nil {
		t.Fatal(err)
	}
	capture := MigrationSourceCapture{
		Version: MigrationSourceCaptureVersion, AuthorityService: "meta", SourceFenceID: fenceID,
		MaxImageBytes: SourceCaptureMaxImageBytes, Live: Status{
			Version: Version, ClusterID: image.ClusterID, NodeID: image.SourceNodeID, PeerNodeID: "raft:" + image.ClusterID,
			Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch, Role: Leader, Term: 1, Activation: 1,
			LeaderID: image.SourceNodeID, Last: image.Last, Committed: image.Committed, Applied: image.Applied, Consensus: string(EngineWeightedRaft),
			HeadHash: image.HeadHash, Ready: true, Active: true, DomainApplied: image.DomainApplied,
		}, Authority: manifest, Membership: membership, SourceImage: imagePayload,
		SourceImageSHA256: AuthoritySnapshotImageSHA256(imagePayload), QuiesceEvidence: json.RawMessage(`{"fixture":true}`),
	}
	capture.SHA256, err = migrationSourceCaptureDigest(capture)
	if err != nil {
		t.Fatal(err)
	}
	capturePath := filepath.Join(root, "source-capture.json")
	captureRaw, err := MarshalMigrationSourceCapture(capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(capturePath, captureRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	return preStartPackageFixture{root: root, ids: ids, spec: HashiCorpPreStartExecutorSpec{
		SourceDirectory: source, Authority: manifest, Target: target, ReceiptPath: receiptPath, SourceMembershipPath: membershipPath, SourceCapturePath: capturePath, SeedInventoryPath: seedPath, RestoreBundlePath: bundlePath,
		AuthorityDirectories: roots, StateDirectories: states, AuthorityQuarantines: quarantines, SeedQuarantineRoot: filepath.Join(root, "seed-quarantine-result"),
		PlanPath: filepath.Join(root, "pre-start-plan.json"), CheckpointPath: filepath.Join(root, "pre-start-checkpoint.json"), Now: time.Date(2026, 12, 5, 1, 0, 5, 0, time.UTC),
	}, capturePath: capturePath}
}

func TestHashiCorpPreStartPlanCheckpointInspectAndRollback(t *testing.T) {
	f := newPreStartPackageFixture(t)
	plan, err := PrepareHashiCorpPreStartPlan(f.spec)
	if err != nil {
		t.Fatal(err)
	}
	if plan.FormatVersion != hashicorpPreStartPlanVersionV2 || plan.SourceCapturePath == "" || plan.SourceCaptureSHA256 == "" {
		t.Fatalf("source capture was not bound into v2 pre-start plan: %+v", plan)
	}
	retry, err := PrepareHashiCorpPreStartPlan(f.spec)
	if err != nil || !reflect.DeepEqual(retry, plan) {
		t.Fatalf("plan retry changed immutable plan: retry=%+v err=%v", retry, err)
	}
	fork := plan
	fork.TargetDigest = strings.Repeat("e", 64)
	if err := PublishHashiCorpPreStartPlan(f.spec.PlanPath, fork); !errors.Is(err, ErrMigrationFork) {
		t.Fatalf("changed plan bytes were accepted: %v", err)
	}
	checkpoint, err := CheckpointHashiCorpPreStartPlan(f.spec)
	if err != nil {
		t.Fatal(err)
	}
	if checkpoint.Phase != hashicorpPreStartCheckpointPhase {
		t.Fatalf("checkpoint phase=%q", checkpoint.Phase)
	}
	planSHA, err := HashiCorpPreStartPlanSHA256(plan)
	if err != nil {
		t.Fatal(err)
	}
	if checkpoint.PlanSHA256 != planSHA {
		t.Fatalf("checkpoint plan digest=%q want=%q", checkpoint.PlanSHA256, planSHA)
	}
	if err := ValidateHashiCorpPreStartCheckpoint(plan, checkpoint); err != nil {
		t.Fatalf("exported checkpoint binding rejected valid plan: %v", err)
	}
	forkCheckpoint := checkpoint
	forkCheckpoint.PlanSHA256 = strings.Repeat("f", 64)
	if err := PublishHashiCorpPreStartCheckpoint(f.spec.CheckpointPath, forkCheckpoint); !errors.Is(err, ErrMigrationFork) {
		t.Fatalf("changed checkpoint bytes were accepted: %v", err)
	}
	originalCheckpoint, err := os.ReadFile(f.spec.CheckpointPath)
	if err != nil {
		t.Fatal(err)
	}
	checkpointRaw, err := json.Marshal(forkCheckpoint)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.spec.CheckpointPath, checkpointRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := RollbackHashiCorpPreStartPlan(f.spec); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("checkpoint bound to another plan was accepted: %v", err)
	}
	if err := os.WriteFile(f.spec.CheckpointPath, originalCheckpoint, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectHashiCorpPreStartPlan(f.spec); err != nil {
		t.Fatalf("fresh package inspection failed: %v", err)
	}
	captureRaw, err := os.ReadFile(f.capturePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.capturePath, append(append([]byte(nil), captureRaw...), '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectHashiCorpPreStartPlan(f.spec); err == nil {
		t.Fatalf("drifted source capture was accepted: %v", err)
	}
	if err := os.WriteFile(f.capturePath, captureRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	missingCapture := f.spec
	missingCapture.SourceCapturePath = f.capturePath + ".missing"
	if _, err := InspectHashiCorpPreStartPlan(missingCapture); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("missing source capture was accepted: %v", err)
	}
	first := f.spec.AuthorityDirectories[f.ids[0]]
	raw, err := os.ReadFile(HashiCorpFirstStartRestorePath(first))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(HashiCorpFirstStartRestorePath(first), append(raw, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectHashiCorpPreStartPlan(f.spec); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("drifted sidecar was accepted: %v", err)
	}
	if err := os.WriteFile(HashiCorpFirstStartRestorePath(first), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := RollbackHashiCorpPreStartPlan(f.spec); err != nil {
		t.Fatalf("unstarted package rollback failed: %v", err)
	}
	for _, id := range f.ids {
		if _, err := os.Lstat(f.spec.AuthorityDirectories[id]); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("Authority root %q remains after rollback: %v", id, err)
		}
		if _, err := os.Lstat(f.spec.StateDirectories[id]); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("seed state %q remains after rollback: %v", id, err)
		}
	}
	if err := RollbackHashiCorpPreStartPlan(f.spec); err != nil {
		t.Fatalf("completed pre-start rollback was not idempotent: %v", err)
	}
}

func TestHashiCorpPreStartRollbackResumesMixedSeedAndRootQuarantine(t *testing.T) {
	f := newPreStartPackageFixture(t)
	if _, err := CheckpointHashiCorpPreStartPlan(f.spec); err != nil {
		t.Fatal(err)
	}
	seedQuarantine := f.spec.SeedQuarantineRoot
	if err := os.MkdirAll(seedQuarantine, 0700); err != nil {
		t.Fatal(err)
	}
	for _, id := range f.ids {
		state := f.spec.StateDirectories[id]
		quarantined := filepath.Join(seedQuarantine, hashicorpStateNodeSuffix(id))
		if err := os.Rename(state, quarantined); err != nil {
			t.Fatal(err)
		}
	}
	first := f.ids[0]
	if err := os.MkdirAll(filepath.Dir(f.spec.AuthorityQuarantines[first]), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(f.spec.AuthorityDirectories[first], f.spec.AuthorityQuarantines[first]); err != nil {
		t.Fatal(err)
	}
	if err := RollbackHashiCorpPreStartPlan(f.spec); err != nil {
		t.Fatalf("mixed seed/root rollback did not resume: %v", err)
	}
	for _, id := range f.ids {
		if _, err := os.Lstat(f.spec.AuthorityDirectories[id]); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("Authority root %q remains after resumed rollback: %v", id, err)
		}
		if _, err := os.Lstat(filepath.Join(seedQuarantine, hashicorpStateNodeSuffix(id))); err != nil {
			t.Fatalf("seed quarantine %q missing after resumed rollback: %v", id, err)
		}
	}
	if err := RollbackHashiCorpPreStartPlan(f.spec); err != nil {
		t.Fatalf("resumed rollback retry was not idempotent: %v", err)
	}
}

func TestHashiCorpPreStartRollbackRejectsOpenedMarker(t *testing.T) {
	f := newPreStartPackageFixture(t)
	if _, err := CheckpointHashiCorpPreStartPlan(f.spec); err != nil {
		t.Fatal(err)
	}
	root := f.spec.AuthorityDirectories[f.ids[0]]
	if err := os.WriteFile(filepath.Join(root, authorityEngineFile), []byte("opened"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := RollbackHashiCorpPreStartPlan(f.spec); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("opened root rollback was accepted: %v", err)
	}
	if err := os.Remove(filepath.Join(root, authorityEngineFile)); err != nil {
		t.Fatal(err)
	}
	for _, marker := range []string{authorityConversionInventoryFile, filepath.Base(HashiCorpFirstStartServingHoldPath("."))} {
		if err := os.WriteFile(filepath.Join(root, marker), []byte("completed"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := RollbackHashiCorpPreStartPlan(f.spec); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("started marker %q rollback was accepted: %v", marker, err)
		}
		if err := os.Remove(filepath.Join(root, marker)); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range f.ids {
		if _, err := os.Lstat(f.spec.AuthorityDirectories[id]); err != nil {
			t.Fatalf("rollback moved root %q after opened-marker rejection: %v", id, err)
		}
	}
}
