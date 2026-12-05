package authority

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func migrationFenceFixture(t *testing.T, directory string) *Authority {
	t.Helper()
	cfg := hashicorpMarkerConfig(t, directory)
	cfg.Role = Leader
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var applied atomic.Uint64
	if err := a.Register("domain", func(_ context.Context, sequence uint64, _ []byte) error { applied.Store(sequence); return nil }); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("domain", func(context.Context) (uint64, error) { return applied.Load(), nil }); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.RegisterSnapshotParticipant("domain", SnapshotParticipant{
		Capture: func(context.Context, SnapshotDomain) ([]byte, error) { return []byte("domain-state"), nil },
		Restore: func(context.Context, SnapshotDomain) error { return nil },
	}); err != nil {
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
	if !a.Status().Active {
		_ = a.Close()
		t.Fatalf("HashiCorp fixture did not activate: %+v", a.Status())
	}
	return a
}

func testMigrationFence() MigrationFence {
	return MigrationFence{
		Format: migrationFenceFormat, FormatVersion: migrationFenceVersion,
		MigrationID:          "11111111111111111111111111111111",
		AuthorityMigrationID: "22222222222222222222222222222222",
		NativeMigrationID:    "33333333333333333333333333333333",
		Destination:          MigrationEngine{Engine: EngineHashiCorpRaft, Version: EngineVersionV1},
		Source: MigrationCut{Engine: EngineHashiCorpRaft, EngineVersion: EngineVersionV1,
			ClusterID: "hashicorp-marker", NodeID: "authority-1", Incarnation: "marker-generation", Epoch: 3},
	}
}

func TestMigrationFenceHashiCorpSnapshotCarriesFence(t *testing.T) {
	a := migrationFenceFixture(t, filepath.Join(t.TempDir(), "authority"))
	defer a.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := a.Commit(ctx, "domain", []byte("value")); err != nil {
		t.Fatal(err)
	}
	status := a.Status()
	fence := testMigrationFence()
	fence.Source = MigrationCut{Engine: EngineHashiCorpRaft, EngineVersion: EngineVersionV1,
		ClusterID: status.ClusterID, NodeID: status.NodeID, Incarnation: status.Incarnation,
		Epoch: status.Epoch, Last: status.Last, Committed: status.Committed,
		Applied: status.Applied, HeadHash: status.HeadHash}
	if err := a.InstallMigrationFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	if err := a.CreateHashiCorpSnapshot(ctx); err != nil {
		t.Fatalf("fenced HashiCorp snapshot err=%v", err)
	}
}

func TestMigrationFenceSurvivesHashiCorpRestartAndRequiresExplicitClear(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "authority")
	a := migrationFenceFixture(t, directory)
	fence := testMigrationFence()
	if err := a.InstallMigrationFence(context.Background(), fence); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if got, ok := a.MigrationFence(); !ok || got != fence {
		_ = a.Close()
		t.Fatalf("fence=%+v present=%t want=%+v", got, ok, fence)
	}
	if err := a.Check(context.Background()); !errors.Is(err, ErrMigrationFenced) {
		t.Fatalf("fenced check err=%v", err)
	}
	if _, err := a.Commit(context.Background(), "domain", []byte("blocked")); !errors.Is(err, ErrMigrationFenced) {
		t.Fatalf("fenced commit err=%v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := migrationFenceFixtureOpen(t, directory)
	defer reopened.Close()
	if reopened.Status().Active {
		t.Fatalf("durable fence reactivated target: %+v", reopened.Status())
	}
	if err := reopened.Check(context.Background()); !errors.Is(err, ErrMigrationFenced) {
		t.Fatalf("reopened fenced check err=%v", err)
	}
	if err := reopened.ClearMigrationFence(context.Background(), fence.MigrationID); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !reopened.Status().Active && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !reopened.Status().Active {
		t.Fatalf("target did not reactivate after explicit clear: %+v", reopened.Status())
	}
	if _, err := reopened.Commit(context.Background(), "domain", []byte("allowed")); err != nil {
		t.Fatalf("post-clear commit: %v", err)
	}
}

func TestMigrationOperationHoldSurvivesRestartAndBlocksFenceClear(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "authority")
	a := migrationFenceFixture(t, directory)
	fence := testMigrationFence()
	if _, err := a.Commit(context.Background(), "domain", []byte("operation-hold")); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	status := a.Status()
	fence.Source = MigrationCut{Engine: EngineHashiCorpRaft, EngineVersion: EngineVersionV1,
		ClusterID: status.ClusterID, NodeID: status.NodeID, Incarnation: status.Incarnation,
		Epoch: status.Epoch, Last: status.Last, Committed: status.Committed, Applied: status.Applied, HeadHash: status.HeadHash}
	if err := a.InstallMigrationFence(context.Background(), fence); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	token := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	operation, err := a.BeginMigrationOperation(context.Background(), fence.MigrationID, token)
	if err != nil {
		_ = a.Close()
		t.Fatalf("begin operation: %v", err)
	}
	if operation.Token != token || operation.MigrationID != fence.MigrationID || operation.FenceSHA256 == "" {
		_ = a.Close()
		t.Fatalf("operation=%+v", operation)
	}
	if err := ValidateMigrationOperationBeginResult(migrationAdminResult(a), operation); err != nil {
		_ = a.Close()
		t.Fatalf("live begin response validation: %v", err)
	}
	if current, ok := a.MigrationFence(); !ok || current.OperationToken != token {
		_ = a.Close()
		t.Fatalf("durable operation token current=%+v present=%t", current, ok)
	}
	if err := a.ClearMigrationFence(context.Background(), fence.MigrationID); !errors.Is(err, ErrMigrationOperationHeld) {
		_ = a.Close()
		t.Fatalf("clear while held: %v", err)
	}
	var beforeClose MigrationFence
	if err := a.db.View(func(tx *bolt.Tx) error {
		return decodeDurableMigrationFence(tx.Bucket(migrationFenceBucket).Get(migrationFenceKey), &beforeClose)
	}); err != nil || beforeClose.OperationToken != token {
		t.Fatalf("open durable operation token fence=%+v err=%v", beforeClose, err)
	}
	if err := a.CreateHashiCorpSnapshot(context.Background()); err != nil {
		t.Fatalf("snapshot while operation held: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if durable, readErr := ReadMigrationFence(directory, fence.MigrationID); readErr != nil || durable.OperationToken != token {
		t.Fatalf("closed durable operation token fence=%+v err=%v", durable, readErr)
	}

	reopened := migrationFenceFixtureOpen(t, directory)
	defer reopened.Close()
	reopenedFence, reopenedOK := reopened.MigrationFence()
	if !reopenedOK || reopenedFence.OperationToken != token {
		t.Fatalf("reopened operation token current=%+v present=%t", reopenedFence, reopenedOK)
	}
	engine, _ := consensusEngineFromStatus(reopened.Status())
	retained := reopenedFence
	matched, matchErr := reopened.migrationFenceControlMatches(migrationFenceCommand{Format: migrationFenceCommandFormat, Version: migrationFenceCommandVersion, Operation: migrationFenceCommandInstall, Fence: &retained, HoldToken: token}, engine)
	if !matched || matchErr != nil {
		t.Fatalf("reopened operation control matched=%t err=%v engine=%+v", matched, matchErr, engine)
	}
	wrong := operation
	wrong.Token = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
	if err := reopened.EndMigrationOperation(context.Background(), wrong); !errors.Is(err, ErrMigrationOperationHeld) {
		t.Fatalf("wrong token end: %v", err)
	}
	if err := reopened.EndMigrationOperation(context.Background(), operation); err != nil {
		t.Fatalf("end operation: %v", err)
	}
	if err := ValidateMigrationOperationEndResult(migrationAdminResult(reopened), operation); err != nil {
		t.Fatalf("live end response validation: %v", err)
	}
	if current, ok := reopened.MigrationFence(); !ok || current.OperationToken != "" {
		t.Fatalf("operation token remained after end current=%+v present=%t", current, ok)
	}
	if err := reopened.ClearMigrationFence(context.Background(), fence.MigrationID); err != nil {
		t.Fatalf("clear after end: %v", err)
	}
}

func TestMigrationFenceSHA256ExcludesOperationToken(t *testing.T) {
	fence := testMigrationFence()
	base, err := MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	fence.OperationToken = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	withHold, err := MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	if withHold != base {
		t.Fatalf("operation token changed fence digest: base=%q held=%q", base, withHold)
	}
	if len(base) != 64 {
		t.Fatalf("unexpected fence digest %q", base)
	}
}

func migrationFenceFixtureOpen(t *testing.T, directory string) *Authority {
	t.Helper()
	cfg := hashicorpMarkerConfig(t, directory)
	cfg.Role = Leader
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var applied atomic.Uint64
	if err := a.Register("domain", func(_ context.Context, sequence uint64, _ []byte) error { applied.Store(sequence); return nil }); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("domain", func(context.Context) (uint64, error) { return applied.Load(), nil }); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.RegisterSnapshotParticipant("domain", SnapshotParticipant{
		Capture: func(context.Context, SnapshotDomain) ([]byte, error) { return []byte("domain-state"), nil },
		Restore: func(context.Context, SnapshotDomain) error { return nil },
	}); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.StartHashiCorpRaft(context.Background(), func(context.Context, Status) error { return nil }); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for a.Status().Role != Leader && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if a.Status().Role != Leader {
		_ = a.Close()
		t.Fatalf("fenced HashiCorp target did not elect a leader: %+v", a.Status())
	}
	return a
}

func TestMigrationFenceRejectsNonCanonicalDurableRecord(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "authority")
	a := migrationFenceFixture(t, directory)
	if err := a.InstallMigrationFence(context.Background(), testMigrationFence()); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(filepath.Join(directory, filename), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(migrationFenceBucket)
		raw := append([]byte(nil), bucket.Get(migrationFenceKey)...)
		return bucket.Put(migrationFenceKey, append(raw, '\n'))
	})
	if closeErr := db.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(hashicorpMarkerConfig(t, directory)); err == nil {
		t.Fatal("non-canonical migration fence was accepted")
	}
	if _, err := os.Stat(filepath.Join(directory, filename)); err != nil {
		t.Fatal(err)
	}
}

func TestMigrationFenceRejectsDuplicateDurableFieldsOnOpen(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "authority")
	a := migrationFenceFixture(t, directory)
	if err := a.InstallMigrationFence(context.Background(), testMigrationFence()); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(filepath.Join(directory, filename), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(migrationFenceBucket)
		raw := bucket.Get(migrationFenceKey)
		dup := bytes.Replace(raw, []byte(`,"format_version":`), []byte(`,"format":"compactfs-authority-migration-fence","format_version":`), 1)
		return bucket.Put(migrationFenceKey, dup)
	})
	if closeErr := db.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(hashicorpMarkerConfig(t, directory)); err == nil {
		t.Fatal("duplicate migration fence field was accepted")
	}
}

func TestMigrationFenceRetryRevalidatesLiveLeaderAndCut(t *testing.T) {
	t.Run("source cut drift", func(t *testing.T) {
		a := migrationFenceFixture(t, filepath.Join(t.TempDir(), "authority"))
		defer a.Close()
		fence := testMigrationFence()
		if err := a.InstallMigrationFence(context.Background(), fence); err != nil {
			t.Fatal(err)
		}
		// Simulate a durable source status that advanced after the original
		// fence response was lost. A same-fence retry must not trust the local
		// record without checking the current source cut.
		a.mu.Lock()
		a.state.Last++
		a.mu.Unlock()
		if err := a.InstallMigrationFence(context.Background(), fence); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("advanced source cut accepted on same-fence retry: %v", err)
		}
	})

	t.Run("runtime unavailable", func(t *testing.T) {
		a := migrationFenceFixture(t, filepath.Join(t.TempDir(), "authority"))
		defer a.Close()
		fence := testMigrationFence()
		if err := a.InstallMigrationFence(context.Background(), fence); err != nil {
			t.Fatal(err)
		}
		a.mu.RLock()
		runtime := a.hashicorp
		a.mu.RUnlock()
		if runtime == nil {
			t.Fatal("HashiCorp runtime disappeared before retry")
		}
		if err := runtime.node.Shutdown(context.Background()); err != nil {
			t.Fatalf("shutdown runtime: %v", err)
		}
		if err := a.InstallMigrationFence(context.Background(), fence); err == nil {
			t.Fatal("same-fence retry succeeded without a live quorum runtime")
		}
	})
}
