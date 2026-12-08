package authority

import (
	"context"
	"encoding/json"
	"fmt"
)

// validateMigrationFenceTemplate accepts the immutable identity of a fence
// whose source cut is not known yet. FenceAndBeginMigrationOperation fills the
// cut from one stable leader status sample; callers that already hold an
// operator-owned cut must use InstallMigrationFence instead.
func validateMigrationFenceTemplate(fence MigrationFence) error {
	if fence.Format != migrationFenceFormat || fence.FormatVersion != migrationFenceVersion {
		return fmt.Errorf("%w: unsupported migration fence format", ErrMigrationMismatch)
	}
	if !migrationIDPattern.MatchString(fence.MigrationID) || !migrationIDPattern.MatchString(fence.AuthorityMigrationID) || !migrationIDPattern.MatchString(fence.NativeMigrationID) {
		return fmt.Errorf("%w: invalid migration fence identity", ErrMigrationMismatch)
	}
	if err := validatePlayableEngine(consensusEngine{ID: fence.Destination.Engine, Version: fence.Destination.Version}); err != nil {
		return err
	}
	if fence.Source != (MigrationCut{}) {
		return fmt.Errorf("%w: migration fence template must not carry a source cut", ErrMigrationMismatch)
	}
	if fence.OperationToken != "" {
		return fmt.Errorf("%w: migration fence template must not carry an operation token", ErrMigrationMismatch)
	}
	return nil
}

func migrationFenceIdentityEqual(a, b MigrationFence) bool {
	a.Source, b.Source = MigrationCut{}, MigrationCut{}
	a.OperationToken, b.OperationToken = "", ""
	return a == b
}

// FenceAndBeginMigrationOperation installs a target-owned migration fence at
// the current stable Authority cut and begins the exact caller-owned operation
// token in the same call. It exists so a Files owner barrier can drain and
// flush first, then retire the runtime through the fence and install the hold
// before the serving generation is released.
//
// The fence argument carries only the immutable identity; its Source cut is
// sampled here and must not be supplied by the caller. A process that already
// holds the same fence retries the hold instead of re-sampling, because a
// fenced runtime is intentionally inactive. A different installed fence fails
// closed. The method takes no Authority gate across the two durable commands:
// each one performs its own quorum barrier.
func (a *Authority) FenceAndBeginMigrationOperation(ctx context.Context, template MigrationFence, token string) (MigrationOperation, error) {
	return a.FenceAndBeginMigrationOperationWithEvidence(ctx, template, token, nil)
}

// FenceAndBeginMigrationOperationWithEvidence is the owner-barrier form of
// FenceAndBeginMigrationOperation. The canonical evidence sampled inside the
// caller's drain barrier is persisted in the same versioned consensus entry as
// the fence and hold, so a lost Begin response can be resumed by reading the
// durable record instead of re-sampling a retired serving generation.
// A retry with the same token may upgrade an existing token-only hold to the
// evidence-bearing shape; a different token or fence fails closed.
func (a *Authority) FenceAndBeginMigrationOperationWithEvidence(ctx context.Context, template MigrationFence, token string, evidence json.RawMessage) (MigrationOperation, error) {
	var zero MigrationOperation
	if err := validateMigrationFenceTemplate(template); err != nil {
		return zero, err
	}
	if err := validateMigrationOperationToken(token); err != nil {
		return zero, err
	}
	if len(evidence) != 0 {
		if err := validateMigrationFenceEvidence(evidence); err != nil {
			return zero, err
		}
	}
	fence := template
	if existing, ok := a.MigrationFence(); ok {
		if !migrationFenceIdentityEqual(existing, template) {
			return zero, fmt.Errorf("%w: a different migration fence is already active", ErrMigrationFenced)
		}
		// The fence already owns its source cut. Begin (or upgrade an existing
		// token with) the exact evidence-bearing hold through the fenced-cut
		// barrier instead of re-sampling an inactive leader.
		return a.beginMigrationOperation(ctx, existing.MigrationID, token, evidence)
	}
	status := a.Status()
	if status.Role != Leader || !status.Active || status.Pending || status.Last != status.Committed || status.Committed != status.Applied {
		return zero, fmt.Errorf("%w: fenced operation begin requires an active stable leader cut", ErrNotReady)
	}
	engine, err := consensusEngineFromStatus(status)
	if err != nil {
		return zero, err
	}
	fence.Source = MigrationCut{
		Engine: engine.ID, EngineVersion: engine.Version,
		ClusterID: status.ClusterID, NodeID: status.NodeID, Incarnation: status.Incarnation,
		Epoch: status.Epoch, Last: status.Last, Committed: status.Committed, Applied: status.Applied,
		HeadHash: status.HeadHash,
	}
	// One versioned consensus entry installs the fence and its exact hold
	// token together, so a crash cannot strand a fenced cut without a token.
	if err := a.installMigrationFence(ctx, fence, token, evidence); err != nil {
		return zero, err
	}
	current, ok := a.migrationFenceSnapshot()
	if !ok || current.OperationToken != token {
		return zero, fmt.Errorf("%w: atomic fence hold did not publish the requested token", ErrIndeterminate)
	}
	return migrationOperationForFence(current)
}

// NewMigrationFenceTemplate returns the immutable identity of a target-owned
// fence. Its Source cut is intentionally empty until a serving owner barrier
// samples it at drain time.
func NewMigrationFenceTemplate(migrationID, authorityMigrationID, nativeMigrationID string, destination MigrationEngine) MigrationFence {
	return MigrationFence{
		Format: migrationFenceFormat, FormatVersion: migrationFenceVersion,
		MigrationID: migrationID, AuthorityMigrationID: authorityMigrationID,
		NativeMigrationID: nativeMigrationID, Destination: destination,
	}
}

// ValidateMigrationFenceTemplate exposes the identity-only fence check to
// owner-barrier assemblers that must reject a malformed request before
// draining their local filesystem.
func ValidateMigrationFenceTemplate(fence MigrationFence) error {
	return validateMigrationFenceTemplate(fence)
}

// MigrationFenceIdentityEqual compares the immutable identity fields of two
// fences and ignores the source cut and operation token.
func MigrationFenceIdentityEqual(a, b MigrationFence) bool {
	return migrationFenceIdentityEqual(a, b)
}
