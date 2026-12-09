package files

import (
	"context"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

// leaseCleanupWindow bounds how long the worker holds the first queued
// release while later releases arrive. It delays only asynchronous cleanup;
// a write acknowledgement never waits for it and every lease keeps its
// original expiry/fence authority. Without the window the worker usually
// starts a one-record range before a concurrent writer can queue its release.
var leaseCleanupWindow = 25 * time.Millisecond

type leaseCleanup struct {
	record   writerlease.Record
	deadline time.Time
	// coalesce is set only for leases created by create-with-lease for a new
	// file, and only while another create still owns a cleanup permit (see
	// releaseDurableLeaseMode). Those reservations belong to distinct new inodes
	// and are not reacquired as an ordinary rewrite, so batching their cleanup
	// costs no rewrite latency. Every lease acquired by begin or append keeps
	// immediate release, and a lone create is dispatched without any window.
	coalesce bool
}

// runLeaseCleanup owns no server/file lock. It waits one bounded window for
// concurrent releases, then drains whatever is already queued up to the
// manager's batch limit. Without optional lease turnover it still attempts
// isolated work; turnover retains this worker's original budget.
// The queue is sealed after the final producer joins; server cancellation must
// not discard cleanup added by Close itself.
func (s *Server) runLeaseCleanup() {
	defer close(s.cleanupWorkerDone)
	var tasks [writerlease.MaxReleaseBatch]leaseCleanup
	var records [writerlease.MaxReleaseBatch]writerlease.Record
	for first := range s.cleanupQueue {
		count := 1
		tasks[0] = first
		if count < len(tasks) && first.coalesce {
			timer := time.NewTimer(leaseCleanupWindow)
			var done <-chan struct{}
			if s.ctx != nil {
				done = s.ctx.Done()
			}
		wait:
			for count < len(tasks) {
				select {
				case next, ok := <-s.cleanupQueue:
					if !ok {
						break wait
					}
					tasks[count] = next
					count++
					if !next.coalesce {
						break wait
					}
				case <-timer.C:
					break wait
				case <-done:
					break wait
				}
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
	drain:
		for count < len(tasks) {
			select {
			case next, ok := <-s.cleanupQueue:
				if !ok {
					break drain
				}
				tasks[count] = next
				count++
			default:
				break drain
			}
		}
		now := time.Now()
		var deadline time.Time
		valid := 0
		for _, task := range tasks[:count] {
			if !now.Before(task.deadline) {
				continue
			}
			records[valid] = task.record
			valid++
			if deadline.IsZero() || task.deadline.Before(deadline) {
				deadline = task.deadline
			}
		}
		if valid != 0 {
			ctx, cancel := context.WithDeadline(context.Background(), deadline)
			_ = s.cleanupBatch.ReleaseBatch(ctx, records[:valid])
			cancel()
		}
		for i := 0; i < count; i++ {
			// Every record owns one pre-Acquire permit and one task count,
			// including errors, cancellation and already expired work.
			<-s.cleanupSlots
			s.releaseWG.Done()
			tasks[i] = leaseCleanup{}
		}
		clear(records[:valid])
	}
}
