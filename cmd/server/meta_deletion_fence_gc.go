package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// deletionFenceEndTimeout bounds only the cleanup RPC. It is deliberately
// independent of the GC request context: a cancelled sweep must still try to
// clear its exact fence, and a failed clear must be reported loudly rather than
// silently leaving writes frozen.
const deletionFenceEndTimeout = 30 * time.Second

// freezeWithDeletionFence installs the replicated publication fence before the
// process-local Quiesce and clears the exact fence after the sweep. The local
// Quiesce alone is not cross-Meta proof: a partitioned Meta with the old
// activation could still publish. End always runs, even when the callback
// fails, so the normal failure path does not leave the cluster frozen. If End
// itself fails, the error states that the fence remains active and requires an
// explicit operator recovery; there is no TTL or automatic release.
func freezeWithDeletionFence(authority *cm.Authority, minAge time.Duration, quiesce func(context.Context, func() error) error) func(context.Context, func() error) error {
	if minAge <= 0 {
		minAge = 24 * time.Hour
	}
	return func(ctx context.Context, fn func() error) (result error) {
		if authority == nil {
			return errors.New("deletion fence requires a replicated Authority")
		}
		if quiesce == nil {
			return errors.New("deletion fence requires the local Files quiesce")
		}
		fence, err := authority.BeginDeletionFence(ctx, minAge)
		if err != nil {
			return err
		}
		defer func() {
			endCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), deletionFenceEndTimeout)
			defer cancel()
			endErr := endDeletionFenceWithRetry(endCtx, authority, fence)
			if endErr != nil {
				result = errors.Join(result, fmt.Errorf(
					"deletion fence %s epoch %d remains active; writes stay frozen until an explicit operator end: %w",
					fence.ID, fence.Epoch, endErr))
			}
		}()
		return quiesce(ctx, fn)
	}
}

// endDeletionFenceWithRetry only retries the transient changing-cut refusal.
// A mismatch, a lost leader, a deactivated Authority or a closed journal
// remains a hard failure: the operator must inspect the original fence rather
// than let a stale process release it. Treating every ErrNotReady as transient
// would keep this goroutine (and the RPC handler that owns it) alive for the
// whole cleanup deadline after the Meta has already lost leadership.
func endDeletionFenceWithRetry(ctx context.Context, authority *cm.Authority, fence cm.DeletionFence) error {
	delay := 10 * time.Millisecond
	for {
		err := authority.EndDeletionFence(ctx, fence.ID, fence.Epoch)
		if err == nil || !errors.Is(err, cm.ErrUnstableCut) {
			return err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return err
		case <-timer.C:
		}
		if delay < 250*time.Millisecond {
			delay *= 2
		}
	}
}
