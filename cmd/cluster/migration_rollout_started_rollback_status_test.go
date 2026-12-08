package clusterruntime

import (
	"context"
	"errors"
	"testing"
)

// Status must stop re-reading the abandoned initialization intent once a
// durable started rollback has retired serving. Quarantine legitimately moves
// the target roots the intent was captured from, so the old byte-for-byte
// target check would turn a successful quarantine into a CLI failure. The gate
// is intentionally narrow: without HoldStarted the same state still fails.
func TestInitializationTransitionStatusSkipsMovedRootsOnlyForHeldStartedRollback(t *testing.T) {
	rollout := &MigrationRollout{}
	state := migrationRolloutState{
		HashiCorpInitializationTransition: &MigrationHashiCorpInitializationTransitionState{},
	}
	if err := rollout.validateInitializationTransitionStatus(context.Background(), state); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("status without started rollback must still validate the intent, got %v", err)
	}
	state.StartedRollbackIntent = &MigrationStartedRollbackIntent{HoldStarted: true}
	if err := rollout.validateInitializationTransitionStatus(context.Background(), state); err != nil {
		t.Fatalf("held started rollback status must not require the moved target roots: %v", err)
	}
}
