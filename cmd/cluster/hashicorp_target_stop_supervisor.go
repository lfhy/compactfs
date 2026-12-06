package clusterruntime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// ErrHashiCorpTargetStopAlreadyStopping is returned by an idempotent
// CancelTarget callback when the target has already received the accepted stop
// callback and is entering Run cleanup. It is the only cancellation error the
// supervisor treats as success; unrelated cancellation failures remain fatal.
var ErrHashiCorpTargetStopAlreadyStopping = errors.New("HashiCorp target is already stopping")

// HashiCorpTargetStopSupervisor owns the lifecycle after the target accepted
// a durable stop intent. CancelTarget and WaitTarget are caller-owned hooks and
// run outside the RPC handler; the optional inventory hook runs only after
// WaitTarget returns. The completion marker records this local orchestration
// boundary and never claims distributed drain or serving authorization.
type HashiCorpTargetStopSupervisor struct {
	Client              HashiCorpTargetStopRPC
	Request             cm.HashiCorpTargetStopRequest
	CompletionDirectory string
	CancelTarget        func(context.Context) error
	WaitTarget          func(context.Context) (int, error)
	InventorySHA256     func(context.Context) (string, error)
	// RequireInventory makes this supervisor produce a completion marker that
	// can be consumed by the started-rollback proof adapter. It is opt-in so
	// existing stop-only callers retain their legacy completion format; when
	// enabled, a persisted completion and every new callback result must carry
	// a canonical lower-case SHA-256 inventory digest.
	RequireInventory bool
	Now              func() time.Time
}

// Run executes the strict accepted -> cancel -> wait -> optional inventory ->
// durable completion sequence. A previously persisted completion with the
// same request binding is returned idempotently before invoking lifecycle
// callbacks again.
func (s HashiCorpTargetStopSupervisor) Run(ctx context.Context) (cm.HashiCorpTargetStopCompletion, error) {
	var zero cm.HashiCorpTargetStopCompletion
	if ctx == nil {
		return zero, fmt.Errorf("%w: target stop supervisor context is nil", ErrMigrationRolloutState)
	}
	if s.CancelTarget == nil || s.WaitTarget == nil {
		return zero, fmt.Errorf("%w: target stop supervisor requires cancel and wait callbacks", ErrMigrationRolloutState)
	}
	if s.CompletionDirectory == "" {
		return zero, fmt.Errorf("%w: target stop supervisor completion directory is empty", ErrMigrationRolloutState)
	}
	if err := cm.ValidateHashiCorpTargetStopRequest(s.Request); err != nil {
		return zero, fmt.Errorf("%w: validate target stop request: %v", ErrMigrationRolloutProof, err)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	completionPath := cm.HashiCorpTargetStopCompletionPath(s.CompletionDirectory)
	if existing, loadErr := cm.LoadHashiCorpTargetStopCompletion(completionPath); loadErr == nil {
		if !hashiCorpTargetStopCompletionMatchesRequest(existing, s.Request) {
			return zero, fmt.Errorf("%w: target stop completion already has another binding", cm.ErrMigrationFork)
		}
		if s.RequireInventory {
			if err := validateSHA256Digest("target post-stop inventory", existing.TargetStateInventorySHA256); err != nil {
				return zero, fmt.Errorf("%w: persisted target completion lacks required inventory: %v", ErrMigrationRolloutProof, err)
			}
		}
		return existing, nil
	} else if !errors.Is(loadErr, os.ErrNotExist) {
		return zero, loadErr
	}
	if s.RequireInventory && s.InventorySHA256 == nil {
		return zero, fmt.Errorf("%w: target stop supervisor requires an inventory callback", ErrMigrationRolloutProof)
	}
	accepted, err := s.Client.Request(ctx, s.Request)
	if err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := s.CancelTarget(ctx); err != nil && !errors.Is(err, ErrHashiCorpTargetStopAlreadyStopping) {
		return zero, fmt.Errorf("target cancel: %w", errors.Join(ErrMigrationRollout, err))
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	exitStatus, err := s.WaitTarget(ctx)
	if err != nil {
		return zero, fmt.Errorf("target wait: %w", errors.Join(ErrMigrationRollout, err))
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	var inventory string
	if s.InventorySHA256 != nil {
		inventory, err = s.InventorySHA256(ctx)
		if err != nil {
			return zero, fmt.Errorf("target post-stop inventory: %w", errors.Join(ErrMigrationRolloutProof, err))
		}
		if err := ctx.Err(); err != nil {
			return zero, err
		}
	}
	if s.RequireInventory {
		if err := validateSHA256Digest("target post-stop inventory", inventory); err != nil {
			return zero, fmt.Errorf("%w: target post-stop inventory callback returned invalid digest: %v", ErrMigrationRolloutProof, err)
		}
	}
	now := time.Time{}
	if s.Now != nil {
		now = s.Now()
	}
	completion, err := cm.BuildHashiCorpTargetStopCompletionFromAccepted(s.Request, accepted, exitStatus, now, inventory)
	if err != nil {
		return zero, fmt.Errorf("%w: build target stop completion: %v", ErrMigrationRolloutProof, err)
	}
	if err := cm.PublishHashiCorpTargetStopCompletion(s.CompletionDirectory, completion); err != nil {
		return zero, fmt.Errorf("%w: publish target stop completion: %v", ErrMigrationRollout, err)
	}
	return completion, nil
}

func hashiCorpTargetStopCompletionMatchesRequest(completion cm.HashiCorpTargetStopCompletion, request cm.HashiCorpTargetStopRequest) bool {
	return completion.IntentPath != "" && completion.IntentPath == request.IntentPath && completion.StopIntentSHA256 == request.IntentSHA256 && completion.MemberID == request.MemberID && completion.SupervisorID == request.CallerID
}
