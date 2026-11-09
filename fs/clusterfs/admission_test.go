package clusterfs

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAdmissionSharesBoundAndCancelsQueuedNamespace(t *testing.T) {
	a, err := NewAdmission(2)
	if err != nil {
		t.Fatal(err)
	}
	_ = a.Configure("a", 1, 1)
	_ = a.Configure("b", 3, 2)
	held, err := a.Acquire(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err = a.Acquire(ctx, "a"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("queued admission ignored context: %v", err)
	}
	var max, active atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, err := a.Acquire(context.Background(), "b")
			if err != nil {
				t.Error(err)
				return
			}
			n := active.Add(1)
			for {
				old := max.Load()
				if n <= old || max.CompareAndSwap(old, n) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			active.Add(-1)
			release()
			release()
		}()
	}
	wg.Wait()
	held()
	if max.Load() != 1 {
		t.Fatalf("global/shared permit was exceeded: %d", max.Load())
	}
	release, err := a.Acquire(context.Background(), "a")
	if err != nil {
		t.Fatal("cancelled waiter leaked a permit:", err)
	}
	release()
}

func TestAdmissionAppliesAuthPolicyUnderGlobalCeiling(t *testing.T) {
	a, err := NewAdmission(2)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Configure("large-policy", 1000000, 65536); err != nil {
		t.Fatal("valid Auth policy rejected:", err)
	}
	first, err := a.Acquire(context.Background(), "large-policy")
	if err != nil {
		t.Fatal(err)
	}
	defer first()
	second, err := a.Acquire(context.Background(), "large-policy")
	if err != nil {
		t.Fatal(err)
	}
	defer second()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err = a.Acquire(ctx, "large-policy"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("namespace policy bypassed global cap: %v", err)
	}
	if err = a.Configure("invalid", 1000001, 1); err == nil {
		t.Fatal("weight outside Auth policy range accepted")
	}
}
