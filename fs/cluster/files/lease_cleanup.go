package files

import (
	"context"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

type leaseCleanup struct {
	record   writerlease.Record
	deadline time.Time
}

// runLeaseCleanup owns no server/file lock. It combines only records already
// queued while another attempt ran. Without optional lease turnover it attempts
// isolated work immediately; turnover retains this worker's original budget.
// The queue is sealed after the final producer joins; server cancellation must
// not discard cleanup added by Close itself.
func (s *Server) runLeaseCleanup() {
	defer close(s.cleanupWorkerDone)
	var tasks [writerlease.MaxReleaseBatch]leaseCleanup
	var records [writerlease.MaxReleaseBatch]writerlease.Record
	for first := range s.cleanupQueue {
		count := 1
		tasks[0] = first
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
