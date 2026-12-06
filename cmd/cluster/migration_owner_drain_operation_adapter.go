package clusterruntime

import (
	"context"
	"fmt"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// MigrationOwnerDrainOperationSource is the Begin/End surface implemented by
// both MigrationOwnerDrainSession and MigrationOwnerDrainRegistry. Begin owns
// the local barrier; End releases it only after the durable operation succeeds.
type MigrationOwnerDrainOperationSource interface {
	Begin(context.Context, string, string) (cm.MigrationAdminResult, error)
	End(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error)
}

// MigrationOwnerDrainOperationAdapter binds a Begin-backed owner drain to the
// StartedRollbackExecutor callback. A failed run deliberately retains the
// operation and local barrier for a later retry. End remains an explicit
// callback owned by the rollback executor; this adapter never claims End.
type MigrationOwnerDrainOperationAdapter struct {
	Source MigrationOwnerDrainOperationSource
}

// Bind returns an OwnerDrain callback. It validates the expected operation
// before Begin, then validates the complete authenticated Begin response
// before running any rollback work. A successful run still retains the
// operation until the caller explicitly invokes End.
func (a MigrationOwnerDrainOperationAdapter) Bind() func(context.Context, cm.MigrationOperation, func(context.Context) error) error {
	return func(ctx context.Context, expected cm.MigrationOperation, run func(context.Context) error) error {
		if ctx == nil {
			return fmt.Errorf("%w: owner drain operation context is nil", ErrMigrationRolloutState)
		}
		if a.Source == nil {
			return fmt.Errorf("%w: owner drain operation source is required", ErrMigrationRolloutState)
		}
		if err := validateMigrationOwnerDrainOperation(expected); err != nil {
			return err
		}
		if run == nil {
			return fmt.Errorf("%w: owner drain operation run callback is required", ErrMigrationRolloutState)
		}
		begun, err := a.Source.Begin(ctx, expected.MigrationID, expected.Token)
		if err != nil {
			return err
		}
		if begun.Operation == nil || *begun.Operation != expected {
			return fmt.Errorf("%w: owner drain begin operation differs from expected", ErrMigrationRolloutProof)
		}
		if err := cm.ValidateMigrationOperationBeginResult(begun, expected); err != nil {
			return fmt.Errorf("%w: validate owner drain begin response: %v", ErrMigrationRolloutProof, err)
		}
		return run(ctx)
	}
}

// End explicitly clears one exact operation and validates the durable
// response. It is separate from Bind so retryable rollback failures retain the
// Authority token and local barrier.
func (a MigrationOwnerDrainOperationAdapter) End(ctx context.Context, operation cm.MigrationOperation) (cm.MigrationAdminResult, error) {
	var zero cm.MigrationAdminResult
	if ctx == nil {
		return zero, fmt.Errorf("%w: owner drain operation context is nil", ErrMigrationRolloutState)
	}
	if a.Source == nil {
		return zero, fmt.Errorf("%w: owner drain operation source is required", ErrMigrationRolloutState)
	}
	if err := validateMigrationOwnerDrainOperation(operation); err != nil {
		return zero, err
	}
	result, err := a.Source.End(ctx, operation)
	if err != nil {
		return result, err
	}
	if err := cm.ValidateMigrationOperationEndResult(result, operation); err != nil {
		return result, fmt.Errorf("%w: validate owner drain end response: %v", ErrMigrationRolloutProof, err)
	}
	return result, nil
}
