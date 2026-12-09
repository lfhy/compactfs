package clusterruntime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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
	// InventoryDigests returns the full and stable digests from one inventory
	// pass. The stable projection excludes volatile Raft bytes so a stop
	// completion can bind the prepare-time target state.
	InventoryDigests func(context.Context) (cm.HashiCorpTargetStateDigests, error)
	// RequireInventory makes this supervisor produce a version 2 completion
	// marker that can be consumed by the started-rollback proof adapter. It is
	// opt-in so existing stop-only callers retain their legacy completion
	// format; when enabled, a persisted completion and every new callback
	// result must carry canonical lower-case SHA-256 inventory and
	// stable-projection digests.
	RequireInventory bool
	Now              func() time.Time
}

// Stop performs only the target-owned stop boundary. It accepts a request,
// cancels and waits for the target, then requires the target-owned stopped
// marker. If that marker already exists, it is recovered without dialing or
// invoking CancelTarget/WaitTarget. Inventory and completion are deliberately
// left to Complete so a caller can stop every manifest member first.
func (s HashiCorpTargetStopSupervisor) Stop(ctx context.Context) (cm.HashiCorpTargetStopAccepted, int, error) {
	var zero cm.HashiCorpTargetStopAccepted
	if ctx == nil {
		return zero, 0, fmt.Errorf("%w: target stop supervisor context is nil", ErrMigrationRolloutState)
	}
	if err := cm.ValidateHashiCorpTargetStopRequest(s.Request); err != nil {
		return zero, 0, fmt.Errorf("%w: validate target stop request: %v", ErrMigrationRolloutProof, err)
	}
	if err := ctx.Err(); err != nil {
		return zero, 0, err
	}
	if accepted, stopped, recovered, err := loadHashiCorpTargetStopStoppedRecovery(s.Request); err != nil {
		return zero, 0, err
	} else if recovered {
		return accepted, stopped.ExitStatus, nil
	}
	if s.CancelTarget == nil || s.WaitTarget == nil {
		return zero, 0, fmt.Errorf("%w: target stop supervisor requires cancel and wait callbacks", ErrMigrationRolloutState)
	}
	accepted, err := s.Client.Request(ctx, s.Request)
	if err != nil {
		return zero, 0, err
	}
	if err := cm.ValidateHashiCorpTargetStopAccepted(accepted, s.Request); err != nil {
		return zero, 0, fmt.Errorf("%w: validate target stop acceptance: %v", ErrMigrationRolloutProof, err)
	}
	if err := ctx.Err(); err != nil {
		return zero, 0, err
	}
	if err := s.CancelTarget(ctx); err != nil && !errors.Is(err, ErrHashiCorpTargetStopAlreadyStopping) {
		return zero, 0, fmt.Errorf("target cancel: %w", errors.Join(ErrMigrationRollout, err))
	}
	if err := ctx.Err(); err != nil {
		return zero, 0, err
	}
	exitStatus, err := s.WaitTarget(ctx)
	if err != nil {
		return zero, 0, fmt.Errorf("target wait: %w", errors.Join(ErrMigrationRollout, err))
	}
	if err := ctx.Err(); err != nil {
		return zero, 0, err
	}
	observed, stopped, recovered, err := loadHashiCorpTargetStopStoppedRecovery(s.Request)
	if err != nil {
		return zero, 0, err
	}
	if !recovered || observed != accepted || stopped.ExitStatus != exitStatus {
		return zero, 0, fmt.Errorf("%w: target-owned stopped marker does not match the completed stop", ErrMigrationRolloutProof)
	}
	return accepted, exitStatus, nil
}

// Complete consumes a previously verified target stop and performs only the
// caller-owned post-stop inventory and completion publication. It requires the
// target-owned stopped marker again, so a retry never turns an accepted-only
// marker into completion evidence.
func (s HashiCorpTargetStopSupervisor) Complete(ctx context.Context, accepted cm.HashiCorpTargetStopAccepted, exitStatus int) (cm.HashiCorpTargetStopCompletion, error) {
	return s.complete(ctx, accepted, exitStatus, nil)
}

// CompleteWithInventory consumes a previously verified target stop using a
// caller-provided batch inventory digest. It is used by a manifest set that
// inspects the whole target once after all members have stopped, avoiding one
// full state-tree scan per member while retaining the same stopped-marker and
// completion bindings.
func (s HashiCorpTargetStopSupervisor) CompleteWithInventory(ctx context.Context, accepted cm.HashiCorpTargetStopAccepted, exitStatus int, digests cm.HashiCorpTargetStateDigests) (cm.HashiCorpTargetStopCompletion, error) {
	return s.complete(ctx, accepted, exitStatus, &digests)
}

func (s HashiCorpTargetStopSupervisor) complete(ctx context.Context, accepted cm.HashiCorpTargetStopAccepted, exitStatus int, inventoryOverride *cm.HashiCorpTargetStateDigests) (cm.HashiCorpTargetStopCompletion, error) {
	var zero cm.HashiCorpTargetStopCompletion
	if ctx == nil {
		return zero, fmt.Errorf("%w: target stop supervisor context is nil", ErrMigrationRolloutState)
	}
	if s.CompletionDirectory == "" {
		return zero, fmt.Errorf("%w: target stop supervisor completion directory is empty", ErrMigrationRolloutState)
	}
	if err := cm.ValidateHashiCorpTargetStopRequest(s.Request); err != nil {
		return zero, fmt.Errorf("%w: validate target stop request: %v", ErrMigrationRolloutProof, err)
	}
	if err := cm.ValidateHashiCorpTargetStopAccepted(accepted, s.Request); err != nil {
		return zero, fmt.Errorf("%w: validate target stop acceptance: %v", ErrMigrationRolloutProof, err)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	observed, stopped, recovered, err := loadHashiCorpTargetStopStoppedRecovery(s.Request)
	if err != nil {
		return zero, err
	}
	if !recovered || observed != accepted || stopped.ExitStatus != exitStatus {
		return zero, fmt.Errorf("%w: target-owned stopped marker does not match completion input", ErrMigrationRolloutProof)
	}
	if existing, loadErr := cm.LoadHashiCorpTargetStopCompletion(cm.HashiCorpTargetStopCompletionPath(s.CompletionDirectory)); loadErr == nil {
		if !hashiCorpTargetStopCompletionMatchesRequest(existing, s.Request) {
			return zero, fmt.Errorf("%w: target stop completion already has another binding", cm.ErrMigrationFork)
		}
		if s.RequireInventory {
			if err := validateTargetStateDigests("persisted target completion", cm.HashiCorpTargetStateDigests{
				InventorySHA256: existing.TargetStateInventorySHA256, StableSHA256: existing.TargetStateStableSHA256,
			}); err != nil {
				return zero, fmt.Errorf("%w: persisted target completion lacks required inventory: %v", ErrMigrationRolloutProof, err)
			}
		}
		return existing, nil
	} else if !errors.Is(loadErr, os.ErrNotExist) {
		return zero, loadErr
	}
	if inventoryOverride != nil {
		if err := validateTargetStateDigests("batch target post-stop", *inventoryOverride); err != nil {
			return zero, fmt.Errorf("%w: batch target post-stop inventory is invalid: %v", ErrMigrationRolloutProof, err)
		}
		return s.finishHashiCorpTargetStopWithInventory(ctx, s.Request, accepted, exitStatus, *inventoryOverride)
	}
	if s.RequireInventory && s.InventoryDigests == nil {
		return zero, fmt.Errorf("%w: target stop supervisor requires an inventory callback", ErrMigrationRolloutProof)
	}
	return s.finishHashiCorpTargetStop(ctx, s.Request, accepted, exitStatus)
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
			if err := validateTargetStateDigests("persisted target completion", cm.HashiCorpTargetStateDigests{
				InventorySHA256: existing.TargetStateInventorySHA256, StableSHA256: existing.TargetStateStableSHA256,
			}); err != nil {
				return zero, fmt.Errorf("%w: persisted target completion lacks required inventory: %v", ErrMigrationRolloutProof, err)
			}
		}
		return existing, nil
	} else if !errors.Is(loadErr, os.ErrNotExist) {
		return zero, loadErr
	}
	if s.RequireInventory && s.InventoryDigests == nil {
		return zero, fmt.Errorf("%w: target stop supervisor requires an inventory callback", ErrMigrationRolloutProof)
	}
	if accepted, stopped, recovered, err := loadHashiCorpTargetStopStoppedRecovery(s.Request); err != nil {
		return zero, err
	} else if recovered {
		return s.finishHashiCorpTargetStop(ctx, s.Request, accepted, stopped.ExitStatus)
	}
	if s.CancelTarget == nil || s.WaitTarget == nil {
		return zero, fmt.Errorf("%w: target stop supervisor requires cancel and wait callbacks", ErrMigrationRolloutState)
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
	return s.finishHashiCorpTargetStop(ctx, s.Request, accepted, exitStatus)
}

func (s HashiCorpTargetStopSupervisor) finishHashiCorpTargetStop(ctx context.Context, request cm.HashiCorpTargetStopRequest, accepted cm.HashiCorpTargetStopAccepted, exitStatus int) (cm.HashiCorpTargetStopCompletion, error) {
	var zero cm.HashiCorpTargetStopCompletion
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	var digests cm.HashiCorpTargetStateDigests
	if s.InventoryDigests != nil {
		var err error
		digests, err = s.InventoryDigests(ctx)
		if err != nil {
			return zero, fmt.Errorf("target post-stop inventory: %w", errors.Join(ErrMigrationRolloutProof, err))
		}
		if err := ctx.Err(); err != nil {
			return zero, err
		}
	}
	if s.RequireInventory {
		if err := validateTargetStateDigests("target post-stop", digests); err != nil {
			return zero, fmt.Errorf("%w: target post-stop inventory callback returned invalid digest: %v", ErrMigrationRolloutProof, err)
		}
	}
	return s.finishHashiCorpTargetStopWithInventory(ctx, request, accepted, exitStatus, digests)
}

func validateTargetStateDigests(label string, digests cm.HashiCorpTargetStateDigests) error {
	if err := validateSHA256Digest(label+" inventory", digests.InventorySHA256); err != nil {
		return err
	}
	return validateSHA256Digest(label+" stable projection", digests.StableSHA256)
}

func (s HashiCorpTargetStopSupervisor) finishHashiCorpTargetStopWithInventory(ctx context.Context, request cm.HashiCorpTargetStopRequest, accepted cm.HashiCorpTargetStopAccepted, exitStatus int, digests cm.HashiCorpTargetStateDigests) (cm.HashiCorpTargetStopCompletion, error) {
	var zero cm.HashiCorpTargetStopCompletion
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	now := time.Time{}
	if s.Now != nil {
		now = s.Now()
	}
	var completion cm.HashiCorpTargetStopCompletion
	var err error
	if s.RequireInventory {
		completion, err = cm.BuildHashiCorpTargetStopCompletionFromAcceptedWithDigests(request, accepted, exitStatus, now, digests)
	} else {
		completion, err = cm.BuildHashiCorpTargetStopCompletionFromAccepted(request, accepted, exitStatus, now, digests.InventorySHA256)
	}
	if err != nil {
		return zero, fmt.Errorf("%w: build target stop completion: %v", ErrMigrationRolloutProof, err)
	}
	if err := cm.PublishHashiCorpTargetStopCompletion(s.CompletionDirectory, completion); err != nil {
		return zero, fmt.Errorf("%w: publish target stop completion: %v", ErrMigrationRollout, err)
	}
	return completion, nil
}

func loadHashiCorpTargetStopStoppedRecovery(request cm.HashiCorpTargetStopRequest) (cm.HashiCorpTargetStopAccepted, cm.HashiCorpTargetStopStoppedMarker, bool, error) {
	var zeroAccepted cm.HashiCorpTargetStopAccepted
	var zeroStopped cm.HashiCorpTargetStopStoppedMarker
	directory := filepath.Dir(request.IntentPath)
	stopped, stoppedErr := cm.LoadHashiCorpTargetStopStoppedMarker(cm.HashiCorpTargetStopStoppedMarkerPath(directory))
	if stoppedErr != nil {
		if !errors.Is(stoppedErr, os.ErrNotExist) {
			return zeroAccepted, zeroStopped, false, fmt.Errorf("%w: load target-owned stopped marker: %v", ErrMigrationRolloutProof, stoppedErr)
		}
		acceptedPath := cm.HashiCorpTargetStopAcceptedMarkerPath(directory)
		if _, acceptedErr := cm.LoadHashiCorpTargetStopAcceptedMarker(acceptedPath); acceptedErr == nil {
			return zeroAccepted, zeroStopped, false, fmt.Errorf("%w: target-owned accepted marker exists without stopped marker", ErrMigrationRolloutProof)
		} else if !errors.Is(acceptedErr, os.ErrNotExist) {
			return zeroAccepted, zeroStopped, false, fmt.Errorf("%w: load target-owned accepted marker: %v", ErrMigrationRolloutProof, acceptedErr)
		}
		return zeroAccepted, zeroStopped, false, nil
	}
	if stopped.RunStatus != "returned" || stopped.ExitStatus != 0 || stopped.RunError != "" {
		return zeroAccepted, zeroStopped, false, fmt.Errorf("%w: target-owned stopped marker is not a clean return", ErrMigrationRolloutProof)
	}
	accepted, acceptedErr := cm.LoadHashiCorpTargetStopAcceptedMarker(cm.HashiCorpTargetStopAcceptedMarkerPath(directory))
	if acceptedErr != nil {
		return zeroAccepted, zeroStopped, false, fmt.Errorf("%w: stopped marker has no accepted marker: %v", ErrMigrationRolloutProof, acceptedErr)
	}
	if err := cm.ValidateHashiCorpTargetStopAccepted(accepted.Accepted(), request); err != nil {
		return zeroAccepted, zeroStopped, false, fmt.Errorf("%w: stopped marker accepted binding differs: %v", ErrMigrationRolloutProof, err)
	}
	digest, err := cm.HashiCorpTargetStopAcceptedMarkerSHA256(accepted)
	if err != nil || digest != stopped.AcceptedMarkerSHA256 {
		return zeroAccepted, zeroStopped, false, fmt.Errorf("%w: stopped marker accepted digest differs", ErrMigrationRolloutProof)
	}
	if stopped.IntentPath != request.IntentPath || stopped.IntentSHA256 != request.IntentSHA256 || stopped.MemberID != request.MemberID || stopped.CallerID != request.CallerID || stopped.AcceptedAt != accepted.AcceptedAt {
		return zeroAccepted, zeroStopped, false, fmt.Errorf("%w: stopped marker request binding differs", ErrMigrationRolloutProof)
	}
	return accepted.Accepted(), stopped, true, nil
}

func hashiCorpTargetStopCompletionMatchesRequest(completion cm.HashiCorpTargetStopCompletion, request cm.HashiCorpTargetStopRequest) bool {
	return completion.IntentPath != "" && completion.IntentPath == request.IntentPath && completion.StopIntentSHA256 == request.IntentSHA256 && completion.MemberID == request.MemberID && completion.SupervisorID == request.CallerID
}
