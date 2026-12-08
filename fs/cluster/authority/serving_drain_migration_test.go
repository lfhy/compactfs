package authority

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

// TestBeginServingDrainUnderMigrationRequiresExactAppliedHold covers the
// supervisor-drain composition boundary: once an operator-held migration fence
// has retired the serving generation, the ordinary active-leader lane must stay
// closed, while the exact applied hold (migration id, operation token and fence
// digest) may record a drain at that retired cut. The drain is a control record:
// it consumes no application sequence, it does not reactivate serving, and the
// contacted leader can still release exactly its own record.
func TestBeginServingDrainUnderMigrationRequiresExactAppliedHold(t *testing.T) {
	a := migrationFenceFixture(t, filepath.Join(t.TempDir(), "authority"))
	defer a.Close()
	ctx := context.Background()
	if _, err := a.Commit(ctx, "domain", []byte("drain-under-hold")); err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("ab", 32)
	template := testMigrationFence()
	template.Source = MigrationCut{}
	operation, err := a.FenceAndBeginMigrationOperation(ctx, template, token)
	if err != nil {
		t.Fatalf("fence and begin: %v", err)
	}
	fenced := a.Status()
	if fenced.Active || fenced.Role != Leader || !fenced.Ready || fenced.Activation == 0 {
		t.Fatalf("fixture is not a retired stable leader: %+v", fenced)
	}

	// The ordinary lane keeps refusing an inactive member: this method is the
	// only hold-aware path, and it still requires the exact durable hold.
	if _, err := a.BeginServingDrain(ctx, nil); !errors.Is(err, ErrNotReady) {
		t.Fatalf("ordinary drain on a fenced member err=%v", err)
	}
	if _, ok := a.ServingDrain(fenced.NodeID); ok {
		t.Fatal("refused ordinary drain wrote a record")
	}
	for _, wrong := range []MigrationOperation{
		{MigrationID: operation.MigrationID, Token: strings.Repeat("cd", 32)},
		{MigrationID: strings.Repeat("ef", 16), Token: operation.Token},
	} {
		if _, err := a.BeginServingDrainUnderMigration(ctx, wrong, nil); !errors.Is(err, ErrMigrationOperationNotFound) {
			t.Fatalf("wrong hold %+v err=%v", wrong, err)
		}
	}
	if _, ok := a.ServingDrain(fenced.NodeID); ok {
		t.Fatal("refused hold wrote a record")
	}

	before := a.Status()
	drain, err := a.BeginServingDrainUnderMigration(ctx, operation, nil)
	if err != nil {
		t.Fatalf("drain under hold: %v", err)
	}
	if drain.NodeID != before.NodeID || drain.Incarnation != before.Incarnation ||
		drain.ConsensusEpoch != before.Epoch || drain.Term != before.Term ||
		drain.Activation != before.Activation || drain.Applied != before.Applied ||
		drain.HeadHash != before.HeadHash {
		t.Fatalf("drain %+v does not bind the retired cut %+v", drain, before)
	}
	after := a.Status()
	if after.Last != before.Last || after.Applied != before.Applied || after.HeadHash != before.HeadHash || after.Active {
		t.Fatalf("drain under hold changed the retired serving cut: before=%+v after=%+v", before, after)
	}
	if _, err := a.BeginServingDrainUnderMigration(ctx, operation, nil); !errors.Is(err, ErrServingDrained) {
		t.Fatalf("repeat drain under hold err=%v", err)
	}
	if err := a.EndServingDrain(ctx, drain.NodeID, drain.ID, drain.Epoch); err != nil {
		t.Fatalf("self end under hold: %v", err)
	}
	if _, ok := a.ServingDrain(drain.NodeID); ok {
		t.Fatal("self end left the drain active")
	}
}

// TestBeginServingDrainUnderMigrationWeightedEngine runs the same composition
// on the weighted engine. The fence retires the weighted activation term while
// leaving a stable leader, so the hold-aware lane must record a drain there too
// instead of silently depending on the HashiCorp adapter's suspension state.
func TestBeginServingDrainUnderMigrationWeightedEngine(t *testing.T) {
	ctx := context.Background()
	node := openLocalSnapshotNode(t, ctx, t.TempDir(), true, false)
	defer node.authority.Close()
	a := node.authority
	commitLocalSnapshotValue(t, ctx, a, "alpha", "one")
	token := strings.Repeat("12", 32)
	template := testMigrationFence()
	template.Source = MigrationCut{}
	operation, err := a.FenceAndBeginMigrationOperation(ctx, template, token)
	if err != nil {
		t.Fatalf("weighted fence and begin: %v", err)
	}
	status := a.Status()
	if status.Active || status.Role != Leader || !status.Ready {
		t.Fatalf("weighted fixture is not a retired stable leader: %+v", status)
	}
	if _, err := a.BeginServingDrain(ctx, nil); !errors.Is(err, ErrNotReady) {
		t.Fatalf("ordinary weighted drain on a fenced member err=%v", err)
	}
	drain, err := a.BeginServingDrainUnderMigration(ctx, operation, nil)
	if err != nil {
		t.Fatalf("weighted drain under hold: %v", err)
	}
	if drain.Term == 0 || drain.Activation == 0 || drain.Applied != status.Applied || drain.HeadHash != status.HeadHash {
		t.Fatalf("weighted drain %+v does not bind the retired cut %+v", drain, status)
	}
	if err := a.EndServingDrain(ctx, drain.NodeID, drain.ID, drain.Epoch); err != nil {
		t.Fatalf("weighted self end under hold: %v", err)
	}
	if _, ok := a.ServingDrain(drain.NodeID); ok {
		t.Fatal("weighted self end left the drain active")
	}
}
