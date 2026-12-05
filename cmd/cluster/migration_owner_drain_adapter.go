package clusterruntime

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// MigrationOwnerDrainAdapter binds one durable Authority operation to a
// caller-owned local mutation barrier. The barrier callback encloses the
// complete executor attempt, including Begin/status, proof producers,
// quarantine retries, and End. It is a local scope adapter; it does not
// provide target stop/readback, quarantine, or distributed lease semantics.
type MigrationOwnerDrainAdapter struct {
	// Quiesce must hold the local service's mutation barrier until its callback
	// returns. Files.Server.Quiesce and auth.Server.QuiesceForAuthorityMigration
	// satisfy this shape.
	Quiesce func(context.Context, func() error) error
}

// Bind returns the StartedRollbackExecutor OwnerDrain callback bound to the
// exact durable operation. A callback with a different operation is rejected
// before entering the local barrier.
func (a MigrationOwnerDrainAdapter) Bind(operation cm.MigrationOperation) func(context.Context, cm.MigrationOperation, func(context.Context) error) error {
	return func(ctx context.Context, got cm.MigrationOperation, run func(context.Context) error) error {
		if ctx == nil {
			return fmt.Errorf("%w: owner drain context is nil", ErrMigrationRolloutState)
		}
		if err := validateMigrationOwnerDrainOperation(operation); err != nil {
			return err
		}
		if got != operation {
			return fmt.Errorf("%w: owner drain operation differs from bound operation", ErrMigrationRolloutProof)
		}
		if a.Quiesce == nil {
			return fmt.Errorf("%w: owner drain quiesce callback is required", ErrMigrationRolloutState)
		}
		if run == nil {
			return fmt.Errorf("%w: owner drain run callback is required", ErrMigrationRolloutState)
		}
		return a.Quiesce(ctx, func() error { return run(ctx) })
	}
}

func validateMigrationOwnerDrainOperation(operation cm.MigrationOperation) error {
	if len(operation.MigrationID) != 32 || !isLowerHex(operation.MigrationID) {
		return fmt.Errorf("%w: owner drain migration ID is invalid", ErrMigrationRolloutState)
	}
	if len(operation.Token) != 64 || !isLowerHex(operation.Token) {
		return fmt.Errorf("%w: owner drain operation token is invalid", ErrMigrationRolloutState)
	}
	if len(operation.FenceSHA256) != 64 || !isLowerHex(operation.FenceSHA256) {
		return fmt.Errorf("%w: owner drain fence digest is invalid", ErrMigrationRolloutState)
	}
	return nil
}

func isLowerHex(value string) bool {
	_, err := hex.DecodeString(value)
	return err == nil && value == strings.ToLower(value)
}
