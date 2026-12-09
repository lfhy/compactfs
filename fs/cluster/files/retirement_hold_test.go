package files

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A control handler registers its retirement hold before proposing a record
// that retires this Files generation. Close must wait at that barrier; the
// handler releases only after its response reaches the RPC writer. This unit
// test covers the barrier and idempotent release; the external-supervisor
// product lifecycle covers the real apply/ack/retire ordering.
func TestRetirementHoldDefersCloseBarrier(t *testing.T) {
	s := &Server{}
	release := s.HoldRetirement()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.awaitRetirementHolds(ctx) }()
	select {
	case err := <-done:
		t.Fatalf("close barrier returned while the hold was active: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	release()
	release() // idempotent: a duplicated response watcher must not double-count
	if err := <-done; err != nil {
		t.Fatalf("close barrier after release: %v", err)
	}
}

func TestRetirementHoldAfterCloseStartsIsNoop(t *testing.T) {
	s := &Server{}
	s.retirementMu.Lock()
	s.retirementClosing = true
	s.retirementMu.Unlock()
	release := s.HoldRetirement()
	release()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := s.awaitRetirementHolds(ctx); err != nil {
		t.Fatalf("closed server acquired a retirement hold: %v", err)
	}
}

func TestRetirementHoldHonorsDeadline(t *testing.T) {
	s := &Server{}
	release := s.HoldRetirement()
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := s.awaitRetirementHolds(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("held retirement ignored its deadline: %v", err)
	}
}
