package clusterruntime

import (
	"context"
	"errors"
	"fmt"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

var ErrHashiCorpTargetStopQueueFull = errors.New("HashiCorp target stop queue is full")

// RunWithHashiCorpTargetStop gives a product process a bounded, caller-owned
// bridge from the authenticated target-stop callback to its Run context. The
// callback only enqueues a validated request; a separate goroutine cancels the
// child context after the callback has returned. The caller waits for run to
// return and owns any process-level completion or inventory evidence.
func RunWithHashiCorpTargetStop(ctx context.Context, run func(context.Context, func(cm.HashiCorpTargetStopRequest) error) error) error {
	if ctx == nil {
		return fmt.Errorf("%w: target stop lifecycle context is nil", ErrMigrationRolloutState)
	}
	if run == nil {
		return fmt.Errorf("%w: target stop lifecycle runner is nil", ErrMigrationRolloutState)
	}
	life, cancel := context.WithCancel(ctx)
	defer cancel()
	accepted := make(chan cm.HashiCorpTargetStopRequest, 1)
	stopWatcherDone := make(chan struct{})
	go func() {
		defer close(stopWatcherDone)
		select {
		case <-accepted:
			cancel()
		case <-life.Done():
		}
	}()
	enqueue := func(request cm.HashiCorpTargetStopRequest) error {
		if err := cm.ValidateHashiCorpTargetStopRequest(request); err != nil {
			return fmt.Errorf("%w: validate target stop request: %v", ErrMigrationRolloutProof, err)
		}
		select {
		case <-life.Done():
			return life.Err()
		default:
		}
		select {
		case accepted <- request:
			return nil
		default:
			return ErrHashiCorpTargetStopQueueFull
		}
	}
	err := run(life, enqueue)
	cancel()
	<-stopWatcherDone
	return err
}
