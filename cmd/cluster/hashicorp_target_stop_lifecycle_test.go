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
