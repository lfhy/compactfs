package authority

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

func TestViewBarrierReadsUnderExactMigrationFenceButNeverWrites(t *testing.T) {
	a := migrationFenceFixture(t, filepath.Join(t.TempDir(), "authority"))
	defer a.Close()
	fence := testMigrationFence()
	if err := a.InstallMigrationFence(context.Background(), fence); err != nil {
		t.Fatal(err)
	}
	view := func(ctx context.Context) error {
		return a.ViewBarrier(ctx, func(Status) error { return nil })
	}
	if err := view(context.Background()); !errors.Is(err, ErrMigrationFenced) {
		t.Fatalf("unscoped view admitted under fence: %v", err)
	}
	if err := view(WithMigrationFenceRead(context.Background(), strings.Repeat("b", 32))); !errors.Is(err, ErrMigrationFenced) {
		t.Fatalf("foreign migration id admitted under fence: %v", err)
	}
	var cut Status
	if err := a.ViewBarrier(WithMigrationFenceRead(context.Background(), fence.MigrationID), func(status Status) error {
		cut = status
		return nil
	}); err != nil {
		t.Fatalf("exact fenced owner-drain read: %v", err)
	}
	if cut.Role != Leader || cut.Active || cut.Last != cut.Committed || cut.Committed != cut.Applied {
		t.Fatalf("fenced read did not expose the stable inactive leader cut: %+v", cut)
	}
	if _, err := a.Transact(WithMigrationFenceRead(context.Background(), fence.MigrationID), "fenced-read-unit", func(context.Context, uint64) ([]byte, error) {
		return []byte("must-not-write"), nil
	}); !errors.Is(err, ErrMigrationFenced) {
		t.Fatalf("scoped read context authorized a write: %v", err)
	}
}
