package clusterruntime

import (
	"context"
	"errors"
	"fmt"
	"sync"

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
	}, nil)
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
	return runHashiCorpTargetStop(ctx, run, nil)
}

// RunWithHashiCorpTargetStopResponseAndStopped is the target-owner lifecycle
// bridge. onStopped runs only after the same target runner has returned cleanly
// and the cancellation watcher has joined. It receives the exact accepted
// request and a nil runner error; it must persist any stopped evidence before
// returning.
// No inventory, Authority End or serving permission is inferred here.
func RunWithHashiCorpTargetStopResponseAndStopped(ctx context.Context, run func(context.Context, func(context.Context, cm.HashiCorpTargetStopRequest) error) error, onStopped func(cm.HashiCorpTargetStopRequest, error) error) error {
	if ctx == nil {
		return fmt.Errorf("%w: target stop lifecycle context is nil", ErrMigrationRolloutState)
	}
	if run == nil {
		return fmt.Errorf("%w: target stop lifecycle runner is nil", ErrMigrationRolloutState)
	}
	if onStopped == nil {
		return fmt.Errorf("%w: target stop stopped callback is nil", ErrMigrationRolloutState)
	}
	return runHashiCorpTargetStop(ctx, run, onStopped)
}

func runHashiCorpTargetStop(ctx context.Context, run func(context.Context, func(context.Context, cm.HashiCorpTargetStopRequest) error) error, onStopped func(cm.HashiCorpTargetStopRequest, error) error) error {
	life, cancel := context.WithCancel(ctx)
	defer cancel()
	type acceptedSignal struct {
		request         cm.HashiCorpTargetStopRequest
		responseQueued  <-chan struct{}
		responseWritten <-chan struct{}
	}
	accepted := make(chan acceptedSignal, 1)
	stopWatcherDone := make(chan struct{})
	var acceptedMu sync.Mutex
	var acceptedRequest *cm.HashiCorpTargetStopRequest
	go func() {
		defer close(stopWatcherDone)
		consume := func(signal acceptedSignal) {
			responseDone := signal.responseWritten
			if responseDone == nil {
				responseDone = signal.responseQueued
			}
			if responseDone != nil {
				select {
				case <-responseDone:
				case <-life.Done():
				}
			}
			cancel()
		}
		select {
		case signal := <-accepted:
			consume(signal)
		case <-life.Done():
			// run may have returned and canceled life immediately after a
			// successful enqueue. Prefer the buffered accepted signal so the
			// target-owned stopped marker is not lost to select randomness.
			select {
			case signal := <-accepted:
				consume(signal)
			default:
			}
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
		case accepted <- acceptedSignal{request: request, responseQueued: cluster.RPCResponseQueued(callCtx), responseWritten: cluster.RPCResponseWritten(callCtx)}:
			acceptedMu.Lock()
			if acceptedRequest == nil {
				copy := request
				acceptedRequest = &copy
			}
			acceptedMu.Unlock()
			return nil
		default:
			return ErrHashiCorpTargetStopQueueFull
		}
	}
	err := run(life, enqueue)
	cancel()
	<-stopWatcherDone
	acceptedMu.Lock()
	stoppedRequest := acceptedRequest
	acceptedMu.Unlock()
	if onStopped != nil && stoppedRequest != nil && err == nil {
		if stoppedErr := onStopped(*stoppedRequest, err); stoppedErr != nil {
			return errors.Join(err, ErrMigrationRolloutProof, fmt.Errorf("persist target stopped evidence: %w", stoppedErr))
		}
	}
	return err
}
