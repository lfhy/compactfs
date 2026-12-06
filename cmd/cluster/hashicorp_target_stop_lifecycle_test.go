package clusterruntime

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func targetStopLifecycleRequest(t *testing.T) cm.HashiCorpTargetStopRequest {
	t.Helper()
	request, err := cm.NewHashiCorpTargetStopRequest("/srv/compactfs-xfs/disk4/lifecycle/intent.json", strings.Repeat("a", 64), "target-a", "operator-a")
	if err != nil {
		t.Fatal(err)
	}
	return request
}

func TestRunWithHashiCorpTargetStopCancelsRunnerAfterBoundedEnqueue(t *testing.T) {
	request := targetStopLifecycleRequest(t)
	started := make(chan struct{})
	returned := make(chan struct{})
	err := RunWithHashiCorpTargetStop(context.Background(), func(ctx context.Context, enqueue func(cm.HashiCorpTargetStopRequest) error) error {
		close(started)
		if err := enqueue(request); err != nil {
			t.Errorf("enqueue target stop: %v", err)
		}
		close(returned)
		<-ctx.Done()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	default:
		t.Fatal("runner did not start")
	}
	select {
	case <-returned:
	default:
		t.Fatal("runner callback did not return")
	}
}

func TestRunWithHashiCorpTargetStopRejectsSecondRequestAfterFirstStop(t *testing.T) {
	request := targetStopLifecycleRequest(t)
	err := RunWithHashiCorpTargetStop(context.Background(), func(ctx context.Context, enqueue func(cm.HashiCorpTargetStopRequest) error) error {
		if err := enqueue(request); err != nil {
			return err
		}
		deadline := time.NewTimer(time.Second)
		defer deadline.Stop()
		for ctx.Err() == nil {
			select {
			case <-deadline.C:
				return errors.New("target stop cancellation did not arrive")
			default:
			}
		}
		if err := enqueue(request); err == nil {
			return errors.New("second target stop request was accepted after cancellation")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRunWithHashiCorpTargetStopRejectsInvalidRequest(t *testing.T) {
	err := RunWithHashiCorpTargetStop(context.Background(), func(_ context.Context, enqueue func(cm.HashiCorpTargetStopRequest) error) error {
		err := enqueue(cm.HashiCorpTargetStopRequest{})
		if !errors.Is(err, ErrMigrationRolloutProof) {
			t.Fatalf("invalid request err=%v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRunWithHashiCorpTargetStopResponseAndStoppedPublishesAfterCleanReturn(t *testing.T) {
	request := targetStopLifecycleRequest(t)
	started, returned, callback := make(chan struct{}), make(chan struct{}), make(chan struct{})
	err := RunWithHashiCorpTargetStopResponseAndStopped(context.Background(), func(ctx context.Context, enqueue func(context.Context, cm.HashiCorpTargetStopRequest) error) error {
		close(started)
		if err := enqueue(ctx, request); err != nil {
			t.Fatal(err)
		}
		<-ctx.Done()
		close(returned)
		return nil
	}, func(got cm.HashiCorpTargetStopRequest, runErr error) error {
		if got != request || runErr != nil {
			t.Fatalf("stopped callback got=%+v err=%v", got, runErr)
		}
		select {
		case <-returned:
		default:
			t.Fatal("stopped callback ran before runner returned")
		}
		close(callback)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("runner did not start")
	}
	select {
	case <-callback:
	case <-time.After(time.Second):
		t.Fatal("stopped callback did not run")
	}
}

func TestRunWithHashiCorpTargetStopResponseAndStoppedDoesNotPublishWithoutCleanAcceptedRun(t *testing.T) {
	called := false
	if err := RunWithHashiCorpTargetStopResponseAndStopped(context.Background(), func(_ context.Context, _ func(context.Context, cm.HashiCorpTargetStopRequest) error) error {
		return errors.New("runner failed")
	}, func(cm.HashiCorpTargetStopRequest, error) error {
		called = true
		return nil
	}); err == nil {
		t.Fatal("runner error was lost")
	}
	if called {
		t.Fatal("stopped callback ran without accepted request")
	}
	called = false
	if err := RunWithHashiCorpTargetStopResponseAndStopped(context.Background(), func(_ context.Context, _ func(context.Context, cm.HashiCorpTargetStopRequest) error) error {
		return nil
	}, func(cm.HashiCorpTargetStopRequest, error) error {
		called = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if called {
		t.Fatal("stopped callback ran without accepted request")
	}
}

func TestRunWithHashiCorpTargetStopResponseAndStoppedPropagatesPublishError(t *testing.T) {
	request := targetStopLifecycleRequest(t)
	publishErr := errors.New("stopped marker disk failure")
	err := RunWithHashiCorpTargetStopResponseAndStopped(context.Background(), func(ctx context.Context, enqueue func(context.Context, cm.HashiCorpTargetStopRequest) error) error {
		if err := enqueue(ctx, request); err != nil {
			return err
		}
		<-ctx.Done()
		return nil
	}, func(cm.HashiCorpTargetStopRequest, error) error { return publishErr })
	if !errors.Is(err, publishErr) || !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("publish error=%v", err)
	}
}
