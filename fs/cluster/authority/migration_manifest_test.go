package authority

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils"
	bolt "go.etcd.io/bbolt"
)

func newMigrationFixture(t *testing.T) (string, Config, Config) {
	t.Helper()
	dir := t.TempDir()
	paired := engineTestConfig(dir, pairedConsensusEngine)
	writeLegacyAuthorityDatabase(t, paired, "")
	if err := writeEngineIdentity(dir, engineIdentityFor(pairedConsensusEngine), nil); err != nil {
		t.Fatal(err)
	}
	weighted := engineTestConfig(dir, weightedConsensusEngine)
	return dir, paired, weighted
}

// convertFixtureDatabase simulates the offline executor: the destination engine
// publishes a database that carries the same cut, its own consensus marker and
// the migration stamp.
func convertFixtureDatabase(t *testing.T, cfg Config, consensus string, stamp *migrationStamp, mutate func(*Status)) {
	t.Helper()
	path := filepath.Join(cfg.Directory, authorityDatabaseFileName)
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		raw := tx.Bucket(stateBucket).Get(stateKey)
		var status Status
		if err := json.Unmarshal(raw, &status); err != nil {
			return err
		}
		status.Consensus = consensus
		if mutate != nil {
			mutate(&status)
		}
		if err := putState(tx, status); err != nil {
			return err
		}
		if stamp != nil {
			bucket, err := tx.CreateBucketIfNotExists([]byte(migrationStampBucket))
			if err != nil {
				return err
			}
			raw, err := json.Marshal(*stamp)
			if err != nil {
				return err
			}
			return bucket.Put([]byte(migrationStampKey), raw)
		}
		return nil
	})
	if err == nil {
		err = db.Sync()
	}
	err = errors.Join(err, db.Close())
	if err != nil {
		t.Fatal(err)
	}
	if err := utils.SyncDir(cfg.Directory); err != nil {
		t.Fatal(err)
	}
}

func stampForManifest(manifest AuthorityMigrationManifest) *migrationStamp {
	return &migrationStamp{
		Format:        migrationStampFormat,
		FormatVersion: migrationStampFormatVer,
		MigrationID:   manifest.MigrationID,
		SourceDigest:  manifest.SourceDigest,
		Destination:   manifest.Destination,
	}
}

func migrationManifestForSnapshotImage(t *testing.T, image AuthoritySnapshotImage) AuthorityMigrationManifest {
	t.Helper()
	cut := MigrationCut{
		Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1,
		ClusterID: image.ClusterID, NodeID: image.SourceNodeID,
		Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch,
		Last: image.Last, Committed: image.Committed, Applied: image.Applied,
		HeadHash: image.HeadHash,
	}
	digest, err := migrationSourceDigest(cut)
	if err != nil {
		t.Fatal(err)
	}
	destination := consensusEngine{ID: EngineHashiCorpRaft, Version: EngineVersionV1}
	manifest := AuthorityMigrationManifest{
		Format: authorityMigrationFormat, FormatVersion: authorityMigrationFormatVer,
		Sequence: currentMigrationSequence, Source: cut, SourceDigest: digest,
		Destination: MigrationEngine{Engine: destination.ID, Version: destination.Version},
		CreatedAt:   "2026-11-28T00:00:00Z",
	}
	manifest.MigrationID = migrationIdentity(cut, destination)
	return manifest
}

func TestValidateAuthoritySnapshotImageAtMigrationCut(t *testing.T) {
	image := neutralSnapshotImageFixture(t)
	manifest := migrationManifestForSnapshotImage(t, image)
	if err := ValidateAuthoritySnapshotImageAtMigrationCut(image, manifest); err != nil {
		t.Fatalf("matching snapshot image rejected: %v", err)
	}

	cases := []struct {
		name string
		edit func(*AuthoritySnapshotImage)
	}{
		{name: "cluster", edit: func(candidate *AuthoritySnapshotImage) { candidate.ClusterID = "other" }},
		{name: "source node", edit: func(candidate *AuthoritySnapshotImage) { candidate.SourceNodeID = "other" }},
		{name: "incarnation", edit: func(candidate *AuthoritySnapshotImage) { candidate.SourceIncarnation = "other" }},
		{name: "epoch", edit: func(candidate *AuthoritySnapshotImage) { candidate.SourceEpoch++ }},
		{name: "last", edit: func(candidate *AuthoritySnapshotImage) { candidate.Last++ }},
		{name: "committed", edit: func(candidate *AuthoritySnapshotImage) { candidate.Committed++ }},
		{name: "applied", edit: func(candidate *AuthoritySnapshotImage) { candidate.Applied++ }},
		{name: "head hash", edit: func(candidate *AuthoritySnapshotImage) { candidate.HeadHash = "00000000000000000000000000000000" }},
		{name: "invalid image", edit: func(candidate *AuthoritySnapshotImage) { candidate.Journal = nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			candidate := cloneAuthoritySnapshotImage(image)
			tc.edit(&candidate)
			if err := ValidateAuthoritySnapshotImageAtMigrationCut(candidate, manifest); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("snapshot mismatch accepted: %v", err)
			}
		})
	}

	badManifest := manifest
	badManifest.SourceDigest = strings.Repeat("0", migrationDigestHexLength)
	if err := ValidateAuthoritySnapshotImageAtMigrationCut(image, badManifest); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("invalid manifest accepted: %v", err)
	}
}

func TestAuthorityMigrationManifestCanonicalAndStrict(t *testing.T) {
	dir, _, _ := newMigrationFixture(t)
	manifest, err := PlanAuthorityMigration(dir, weightedConsensusEngine, time.Date(2026, 11, 24, 1, 2, 3, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Source.Engine != EnginePairedAuthority || manifest.Destination.Engine != EngineWeightedRaft {
		t.Fatalf("unexpected manifest engines: %+v", manifest)
	}
	if manifest.SourceDigest == "" || manifest.MigrationID == "" {
		t.Fatalf("manifest lacks identity: %+v", manifest)
	}
	path := filepath.Join(dir, authorityMigrationFile)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var canonical map[string]any
	if err := json.Unmarshal(raw, &canonical); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("manifest mode=%v want 0600", info.Mode().Perm())
	}
	if _, err := decodeAuthorityMigration(raw); err != nil {
		t.Fatalf("decode canonical manifest: %v", err)
	}

	// A mutated payload must not decode: digest, unknown field, duplicate key,
	// and non-canonical bytes all fail closed.
	var tampered AuthorityMigrationManifest
	if err := json.Unmarshal(raw, &tampered); err != nil {
		t.Fatal(err)
	}
	tampered.Source.Applied++
	tamperedRaw, err := json.Marshal(tampered)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeAuthorityMigration(tamperedRaw); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("tampered digest err=%v", err)
	}
	unknown := append([]byte(nil), raw[:len(raw)-1]...)
	unknown = append(unknown, []byte(`,"extra":1}`)...)
	if _, err := decodeAuthorityMigration(unknown); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("unknown field err=%v", err)
	}
	duplicate := strings.Replace(string(raw), `{"format":`, `{"format":"x","format":`, 1)
	if _, err := decodeAuthorityMigration([]byte(duplicate)); !errors.Is(err, ErrMigrationMismatch) || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("duplicate field err=%v", err)
	}
	pretty := append([]byte(nil), raw...)
	pretty = []byte(strings.Replace(string(pretty), `,`, ",\n", 1))
	if _, err := decodeAuthorityMigration(pretty); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("non-canonical err=%v", err)
	}

	// A symlink with the same name is refused without reading its target.
	other := filepath.Join(t.TempDir(), "other.json")
	if err := os.WriteFile(other, raw, 0600); err != nil {
		t.Fatal(err)
	}
	symlinkDir := t.TempDir()
	if err := os.Symlink(other, filepath.Join(symlinkDir, authorityMigrationFile)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readAuthorityMigration(symlinkDir); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("symlink manifest err=%v", err)
	}
}

func TestAuthorityMigrationManifestRequiresHeadHashForNonEmptyCut(t *testing.T) {
	dir, _, _ := newMigrationFixture(t)
	manifest, err := PlanAuthorityMigration(dir, weightedConsensusEngine, time.Date(2026, 11, 24, 1, 2, 3, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	manifest.Source.Last = 1
	manifest.Source.Committed = 1
	manifest.Source.Applied = 1
	manifest.Source.HeadHash = ""
	manifest.SourceDigest, err = migrationSourceDigest(manifest.Source)
	if err != nil {
		t.Fatal(err)
	}
	manifest.MigrationID = migrationIdentity(manifest.Source, manifest.destinationEngine())
	if err := manifest.validate(); !errors.Is(err, ErrMigrationMismatch) || !strings.Contains(err.Error(), "requires") {
		t.Fatalf("missing non-empty head hash err=%v", err)
	}
}

func TestAuthorityMigrationManifestAcceptsRuntimeHeadHashWidth(t *testing.T) {
	dir, _, _ := newMigrationFixture(t)
	manifest, err := PlanAuthorityMigration(dir, weightedConsensusEngine, time.Date(2026, 11, 24, 1, 2, 3, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	for _, head := range []string{strings.Repeat("a", migrationHeadHashHexLength), strings.Repeat("b", migrationDigestHexLength)} {
		candidate := manifest
		candidate.Source.Last, candidate.Source.Committed, candidate.Source.Applied = 1, 1, 1
		candidate.Source.HeadHash = head
		candidate.SourceDigest, err = migrationSourceDigest(candidate.Source)
		if err != nil {
			t.Fatal(err)
		}
		candidate.MigrationID = migrationIdentity(candidate.Source, candidate.destinationEngine())
		if err := candidate.validate(); err != nil {
			t.Fatalf("head hash length %d rejected: %v", len(head), err)
		}
	}
}

func TestAuthorityMigrationManifestRejectsInvalidRuntimeHeadHashWidth(t *testing.T) {
	dir, _, _ := newMigrationFixture(t)
	manifest, err := PlanAuthorityMigration(dir, weightedConsensusEngine, time.Date(2026, 11, 24, 1, 2, 3, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	for _, head := range []string{strings.Repeat("a", migrationHeadHashHexLength-1), strings.Repeat("b", migrationDigestHexLength-1), strings.Repeat("c", migrationDigestHexLength+1)} {
		candidate := manifest
		candidate.Source.Last, candidate.Source.Committed, candidate.Source.Applied = 1, 1, 1
		candidate.Source.HeadHash = head
		candidate.SourceDigest, err = migrationSourceDigest(candidate.Source)
		if err != nil {
			t.Fatal(err)
		}
		candidate.MigrationID = migrationIdentity(candidate.Source, candidate.destinationEngine())
		if err := candidate.validate(); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("head hash length %d accepted: %v", len(head), err)
		}
	}
}

func TestAuthorityMigrationManifestRejectsHeadHashOnEmptyCut(t *testing.T) {
	dir, _, _ := newMigrationFixture(t)
	manifest, err := PlanAuthorityMigration(dir, weightedConsensusEngine, time.Date(2026, 11, 24, 1, 2, 3, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	manifest.Source.Last = 0
	manifest.Source.Committed = 0
	manifest.Source.Applied = 0
	manifest.Source.HeadHash = strings.Repeat("0", migrationDigestHexLength)
	manifest.SourceDigest, err = migrationSourceDigest(manifest.Source)
	if err != nil {
		t.Fatal(err)
	}
	manifest.MigrationID = migrationIdentity(manifest.Source, manifest.destinationEngine())
	if err := manifest.validate(); !errors.Is(err, ErrMigrationMismatch) || !strings.Contains(err.Error(), "must not") {
		t.Fatalf("empty cut head hash err=%v", err)
	}
}

func TestAuthorityMigrationPublishIdempotentAndFork(t *testing.T) {
	dir, _, _ := newMigrationFixture(t)
	first, err := PlanAuthorityMigration(dir, weightedConsensusEngine, time.Date(2026, 11, 24, 1, 2, 3, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(filepath.Join(dir, authorityMigrationFile))
	if err != nil {
		t.Fatal(err)
	}
	// Re-planning the same logical migration is idempotent even though the
	// wall-clock timestamp differs; the published file stays unchanged.
	second, err := PlanAuthorityMigration(dir, weightedConsensusEngine, time.Date(2026, 11, 24, 2, 3, 4, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(filepath.Join(dir, authorityMigrationFile))
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatalf("idempotent republish changed the manifest")
	}
	if first.MigrationID != second.MigrationID || first.SourceDigest != second.SourceDigest {
		t.Fatalf("logical identity changed: %+v vs %+v", first, second)
	}

	// A different destination for the same cut is a fork, not a silent update.
	if _, err := PlanAuthorityMigration(dir, pairedConsensusEngine, time.Now()); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("identical-engine plan err=%v", err)
	}
	// A second manifest describing a different cut of the same directory is a
	// fork even though it is internally consistent.
	alternate := first
	alternate.Source.Applied++
	alternate.Source.Committed++
	alternate.Source.Last++
	alternate.Source.HeadHash = strings.Repeat("0", migrationDigestHexLength)
	digest, err := migrationSourceDigest(alternate.Source)
	if err != nil {
		t.Fatal(err)
	}
	alternate.SourceDigest = digest
	alternate.MigrationID = migrationIdentity(alternate.Source, alternate.destinationEngine())
	if err := alternate.validate(); err != nil {
		t.Fatalf("alternate manifest invalid: %v", err)
	}
	if err := publishAuthorityMigration(dir, alternate, nil); !errors.Is(err, ErrMigrationFork) {
		t.Fatalf("fork publish err=%v", err)
	}
}

func TestAuthorityEngineMigrationGate(t *testing.T) {
	dir, paired, weighted := newMigrationFixture(t)

	if err := ensureConsensusEngineOwnership(dir, weightedConsensusEngine, &weighted); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("no-manifest err=%v", err)
	}
	if _, err := PlanAuthorityMigration(dir, weightedConsensusEngine, time.Now()); err != nil {
		t.Fatal(err)
	}
	manifest, _, err := readAuthorityMigration(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := ensureConsensusEngineOwnership(dir, weightedConsensusEngine, &weighted); !errors.Is(err, ErrMigrationPending) {
		t.Fatalf("pending err=%v", err)
	}
	// The source engine still opens while the migration is pending.
	if err := ensureConsensusEngineOwnership(dir, pairedConsensusEngine, &paired); err != nil {
		t.Fatalf("source engine open during pending migration: %v", err)
	}

	// A flipped consensus label without the executor's stamp is not a migration.
	convertFixtureDatabase(t, paired, "weighted-raft", nil, nil)
	if err := ensureConsensusEngineOwnership(dir, weightedConsensusEngine, &weighted); !errors.Is(err, ErrMigrationPending) {
		t.Fatalf("unstamped destination err=%v", err)
	}
	convertFixtureDatabase(t, paired, "weighted-raft", stampForManifest(manifest), nil)
	if err := ensureConsensusEngineOwnership(dir, weightedConsensusEngine, &weighted); err != nil {
		t.Fatalf("migration gate: %v", err)
	}
	identity, exists, err := readEngineIdentity(dir)
	if err != nil || !exists {
		t.Fatalf("read marker: %v exists=%v", err, exists)
	}
	got, err := identity.consensusEngine()
	if err != nil {
		t.Fatal(err)
	}
	if got != weightedConsensusEngine {
		t.Fatalf("marker engine=%s want weighted", got.ID)
	}
	// Idempotent reopen, and the old engine is now refused.
	if err := ensureConsensusEngineOwnership(dir, weightedConsensusEngine, &weighted); err != nil {
		t.Fatalf("reopen weighted: %v", err)
	}
	if err := ensureConsensusEngineOwnership(dir, pairedConsensusEngine, &paired); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("paired reopen err=%v", err)
	}
}

func TestAuthorityMigrationCutAndDestinationMismatch(t *testing.T) {
	dir, paired, weighted := newMigrationFixture(t)
	if _, err := PlanAuthorityMigration(dir, weightedConsensusEngine, time.Now()); err != nil {
		t.Fatal(err)
	}
	// Destination database claims the destination engine but a different cut.
	manifest, _, err := readAuthorityMigration(dir)
	if err != nil {
		t.Fatal(err)
	}
	convertFixtureDatabase(t, paired, "weighted-raft", stampForManifest(manifest), func(status *Status) {
		status.Applied++
		status.Committed++
		status.Last++
	})
	if err := ensureConsensusEngineOwnership(dir, weightedConsensusEngine, &weighted); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("cut mismatch err=%v", err)
	}
	identity, _, err := readEngineIdentity(dir)
	if err != nil {
		t.Fatal(err)
	}
	if identity.Engine != EnginePairedAuthority {
		t.Fatalf("marker changed on cut mismatch: %s", identity.Engine)
	}
}

func TestLoadAuthorityMigrationManifestRequiresCanonicalPublishedFile(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	if _, err := LoadAuthorityMigrationManifest(source); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("missing manifest err=%v", err)
	}
	want, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 25, 6, 7, 8, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	got, err := LoadAuthorityMigrationManifest(source)
	if err != nil {
		t.Fatal(err)
	}
	if !sameMigrationIdentity(got, want) {
		t.Fatalf("loaded manifest=%+v want=%+v", got, want)
	}
}

func TestPlanAuthorityMigrationToUsesPublicEngineID(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	want, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 25, 7, 8, 9, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(source, authorityMigrationFile)); err != nil {
		t.Fatal(err)
	}
	got, err := PlanAuthorityMigrationTo(source, EngineHashiCorpRaft, time.Date(2026, 11, 25, 7, 8, 9, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if !sameMigrationIdentity(got, want) {
		t.Fatalf("public plan=%+v want=%+v", got, want)
	}
	if _, err := PlanAuthorityMigrationTo(source, EngineID("unknown"), time.Now().UTC()); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("unknown engine accepted: %v", err)
	}
}

func TestPlanAuthorityMigrationAllowsWeightedSourceRaftDirectory(t *testing.T) {
	directory, _, weighted := newMigrationFixture(t)
	convertFixtureDatabase(t, weighted, string(EngineWeightedRaft), nil, nil)
	if err := os.Remove(filepath.Join(directory, authorityEngineFile)); err != nil {
		t.Fatal(err)
	}
	if err := writeEngineIdentity(directory, engineIdentityFor(weightedConsensusEngine), nil); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(directory, "raft"), 0700); err != nil {
		t.Fatal(err)
	}
	manifest, err := PlanAuthorityMigrationTo(directory, EngineHashiCorpRaft, time.Date(2026, 11, 29, 13, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("weighted source with raft directory was rejected: %v", err)
	}
	if manifest.Source.Engine != EngineWeightedRaft || manifest.Destination.Engine != EngineHashiCorpRaft {
		t.Fatalf("unexpected migration engines: source=%s destination=%s", manifest.Source.Engine, manifest.Destination.Engine)
	}
}

func TestPlanAuthorityMigrationStillRejectsPairedSourceRaftDirectory(t *testing.T) {
	directory, _, _ := newMigrationFixture(t)
	if err := os.Mkdir(filepath.Join(directory, "raft"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := PlanAuthorityMigrationTo(directory, EngineHashiCorpRaft, time.Date(2026, 11, 29, 13, 0, 1, 0, time.UTC)); !errors.Is(err, ErrEngineConflict) {
		t.Fatalf("paired source with foreign raft directory returned %v", err)
	}
}

func TestAuthorityMigrationRecoversStaleTempAndPostLinkCrash(t *testing.T) {
	dir, _, weighted := newMigrationFixture(t)
	if _, err := PlanAuthorityMigration(dir, weightedConsensusEngine, time.Now()); err != nil {
		t.Fatal(err)
	}
	manifest, _, err := readAuthorityMigration(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a crash before the hard link: a stale temp file remains.
	stale := filepath.Join(dir, authorityMigrationTemp+"stale")
	if err := os.WriteFile(stale, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	convertFixtureDatabase(t, engineTestConfig(dir, pairedConsensusEngine), "weighted-raft", stampForManifest(manifest), nil)
	if err := cleanupMigrationTemps(dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale temp survived: %v", err)
	}
	// Crash after link but before the directory fsync is equivalent to a normal
	// published manifest: the gate still validates it once.
	if err := ensureConsensusEngineOwnership(dir, weightedConsensusEngine, &weighted); err != nil {
		t.Fatalf("post-link recovery: %v", err)
	}
}

func TestAuthorityMigrationConcurrentPublishers(t *testing.T) {
	dir, _, _ := newMigrationFixture(t)
	manifest, err := PlanAuthorityMigration(dir, weightedConsensusEngine, time.Date(2026, 11, 24, 3, 4, 5, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, authorityMigrationFile)); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- publishAuthorityMigration(dir, manifest, nil)
		}()
	}
	wg.Wait()
	close(errs)
	failures := 0
	for err := range errs {
		if err != nil {
			failures++
		}
	}
	if failures != 0 {
		t.Fatalf("identical concurrent publishers failed %d times", failures)
	}
	if _, exists, err := readAuthorityMigration(dir); err != nil || !exists {
		t.Fatalf("published manifest missing: %v %v", err, exists)
	}
}
