package files

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestAcquireDirectFinalBoundsWaiters(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &Server{directFinalSlots: make(chan struct{}, 1)}
	release, err := s.acquireDirectFinal(ctx)
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	acquired := make(chan func(), 1)
	go func() {
		next, err := s.acquireDirectFinal(ctx)
		if err != nil {
			acquired <- nil
			return
		}
		acquired <- next
	}()
	select {
	case <-acquired:
		t.Fatal("second final acquired a full slot")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	select {
	case next := <-acquired:
		if next == nil {
			t.Fatal("second acquire failed after release")
		}
		next()
	case <-time.After(time.Second):
		t.Fatal("second final did not acquire the released slot")
	}
}

func TestAcquireDirectFinalHonorsCancellation(t *testing.T) {
	s := &Server{directFinalSlots: make(chan struct{}, 1)}
	hold, err := s.acquireDirectFinal(context.Background())
	if err != nil {
		t.Fatalf("hold: %v", err)
	}
	defer hold()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	release, err := s.acquireDirectFinal(ctx)
	if release != nil {
		t.Fatal("canceled acquire returned a release function")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled acquire error=%v", err)
	}
}

func TestDirectFinalConcurrencyDisabledIsNoop(t *testing.T) {
	s := &Server{}
	release, err := s.acquireDirectFinal(context.Background())
	if err != nil || release == nil {
		t.Fatalf("disabled gate release is nil=%t err=%v", release == nil, err)
	}
	release()
	release() // idempotent local no-op
}
