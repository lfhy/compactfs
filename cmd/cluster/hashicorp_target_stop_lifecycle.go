package clusterruntime

import (
	"context"
	"errors"
	"fmt"

	"github.com/lfhy/compactfs/fs/cluster"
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
	return runHashiCorpTargetStop(ctx, func(life context.Context, enqueue func(context.Context, cm.HashiCorpTargetStopRequest) error) error {
		return run(life, func(request cm.HashiCorpTargetStopRequest) error { return enqueue(nil, request) })
	})
}

// RunWithHashiCorpTargetStopResponse is the response-aware product bridge.
// The callback receives the RPC call context; cancellation waits until the
// RPC server has queued its Accepted response, eliminating an EOF race when
// shutting down a WebSocket-backed product listener.
func RunWithHashiCorpTargetStopResponse(ctx context.Context, run func(context.Context, func(context.Context, cm.HashiCorpTargetStopRequest) error) error) error {
	if ctx == nil {
		return fmt.Errorf("%w: target stop lifecycle context is nil", ErrMigrationRolloutState)
	}
	if run == nil {
		return fmt.Errorf("%w: target stop lifecycle runner is nil", ErrMigrationRolloutState)
	}
	return runHashiCorpTargetStop(ctx, run)
}

func runHashiCorpTargetStop(ctx context.Context, run func(context.Context, func(context.Context, cm.HashiCorpTargetStopRequest) error) error) error {
	life, cancel := context.WithCancel(ctx)
	defer cancel()
	type acceptedSignal struct{ responseQueued <-chan struct{} }
	accepted := make(chan acceptedSignal, 1)
	stopWatcherDone := make(chan struct{})
	go func() {
		defer close(stopWatcherDone)
		select {
		case signal := <-accepted:
			if signal.responseQueued != nil {
				select {
				case <-signal.responseQueued:
				case <-life.Done():
				}
			}
			cancel()
		case <-life.Done():
		}
	}()
	enqueue := func(callCtx context.Context, request cm.HashiCorpTargetStopRequest) error {
		if err := cm.ValidateHashiCorpTargetStopRequest(request); err != nil {
			return fmt.Errorf("%w: validate target stop request: %v", ErrMigrationRolloutProof, err)
		}
		select {
		case <-life.Done():
			return life.Err()
		default:
		}
		select {
		case accepted <- acceptedSignal{responseQueued: cluster.RPCResponseQueued(callCtx)}:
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
