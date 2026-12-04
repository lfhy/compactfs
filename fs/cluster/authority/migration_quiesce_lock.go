package authority

import (
	"context"
	"fmt"
)

// Migration callbacks may already hold native mutation/apply barriers. Waiting
// for Authority ownership in that order can deadlock with the FSM or a native
// verifier that owns Authority and is waiting for that native barrier. Refuse
// local contention instead. This grants no admission: all original leadership,
// fresh quorum, exact-cut, native watermark and durability checks still run.
// Ordinary requests and the FSM retain their original blocking ownership.
func (a *Authority) acquireMigrationQuiesce(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-a.gate:
	default:
		return fmt.Errorf("%w: Authority gate is busy during migration quiesce", ErrNotReady)
	}
	if err := ctx.Err(); err != nil {
		a.release()
		return err
	}
	a.mu.RLock()
	closed := a.closed
	a.mu.RUnlock()
	if closed {
		a.release()
		return ErrClosed
	}
	return nil
}

// A native-held caller must never wait for the FSM/native verifier Apply lock.
// TryLock is only a local ownership test; it cannot replace the quorum barrier.
func (a *Authority) lockMigrationApply(ctx context.Context, nativeQuiesced bool) error {
	if !nativeQuiesced {
		a.raftApplyMu.Lock()
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !a.raftApplyMu.TryLock() {
		return fmt.Errorf("%w: Authority Apply is busy during migration quiesce", ErrNotReady)
	}
	if err := ctx.Err(); err != nil {
		a.raftApplyMu.Unlock()
		return err
	}
	return nil
}
