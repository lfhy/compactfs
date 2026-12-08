package authority

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	bolt "go.etcd.io/bbolt"
)

func TestFenceAndBeginMigrationOperationInstallsAtOneStableCut(t *testing.T) {
	a := migrationFenceFixture(t, filepath.Join(t.TempDir(), "authority"))
	defer a.Close()
	ctx := context.Background()
	if _, err := a.Commit(ctx, "domain", []byte("fenced-operation-cut")); err != nil {
		t.Fatal(err)
	}
	before := a.Status()
	template := testMigrationFence()
	template.Source = MigrationCut{}
	token := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	operation, err := a.FenceAndBeginMigrationOperation(ctx, template, token)
	if err != nil {
		t.Fatalf("fence and begin: %v", err)
	}
	if operation.MigrationID != template.MigrationID || operation.Token != token || operation.FenceSHA256 == "" {
		t.Fatalf("operation drift: %+v", operation)
	}
	fence, ok := a.MigrationFence()
	if !ok || fence.OperationToken != token {
		t.Fatalf("durable fence=%+v present=%t", fence, ok)
	}
	if fence.Source.Last != before.Last || fence.Source.Committed != before.Committed ||
		fence.Source.Applied != before.Applied || fence.Source.HeadHash != before.HeadHash ||
		fence.Source.Engine != EngineHashiCorpRaft || fence.Source.Incarnation != before.Incarnation {
		t.Fatalf("fence source cut %+v does not match pre-install status %+v", fence.Source, before)
	}
	after := a.Status()
	if after.Last != before.Last || after.Applied != before.Applied || after.HeadHash != before.HeadHash {
		t.Fatalf("fenced begin advanced the authority cut: before=%+v after=%+v", before, after)
	}
	if after.Active {
		t.Fatalf("fenced authority stayed active: %+v", after)
	}
	if err := ValidateMigrationOperationBeginResult(migrationAdminResult(a), operation); err != nil {
		t.Fatalf("live begin response validation: %v", err)
	}
	// The durable control marker must have been produced from one versioned
	// install+hold command, not from an install followed by a separate Begin.
	var marker migrationFenceControlRecord
	if err := a.db.View(func(tx *bolt.Tx) error {
		return json.Unmarshal(tx.Bucket(migrationControlBucket).Get(migrationControlKey), &marker)
	}); err != nil {
		t.Fatal(err)
	}
	atomic := migrationFenceCommand{Format: migrationFenceCommandFormat, Version: migrationFenceCommandHoldVersion,
		Operation: migrationFenceCommandInstall, Fence: &fence, HoldToken: token}
	atomicRaw, err := encodeMigrationFenceCommand(atomic)
	if err != nil {
		t.Fatal(err)
	}
	if marker.PayloadSHA256 != migrationFencePayloadDigest(atomicRaw) {
		t.Fatalf("fence+begin was not applied as one atomic command: marker=%+v", marker)
	}

	retried, err := a.FenceAndBeginMigrationOperation(ctx, template, token)
	if err != nil {
		t.Fatalf("idempotent retry: %v", err)
	}
	if retried != operation {
		t.Fatalf("retry returned a different operation: %+v vs %+v", retried, operation)
	}

	other := template
	other.NativeMigrationID = "44444444444444444444444444444444"
	if _, err := a.FenceAndBeginMigrationOperation(ctx, other, token); !errors.Is(err, ErrMigrationFenced) {
		t.Fatalf("different fence identity: %v", err)
	}
	withCut := template
	withCut.Source = MigrationCut{Engine: EngineHashiCorpRaft, EngineVersion: EngineVersionV1,
		ClusterID: before.ClusterID, NodeID: before.NodeID, Incarnation: before.Incarnation,
		Epoch: before.Epoch, Last: before.Last, Committed: before.Committed, Applied: before.Applied, HeadHash: before.HeadHash}
	if _, err := a.FenceAndBeginMigrationOperation(ctx, withCut, token); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("template with source cut: %v", err)
	}
	if err := a.EndMigrationOperation(ctx, operation); err != nil {
		t.Fatalf("end operation: %v", err)
	}
	if err := a.ClearMigrationFence(ctx, template.MigrationID); err != nil {
		t.Fatalf("clear fence: %v", err)
	}
}
