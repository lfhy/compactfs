package taskqueue

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
)

func TestCloseCompletesQueuedOwnershipAndConcurrentAdmission(t *testing.T) {
	p, err := New(context.Background(), 1, 32)
	if err != nil {
		t.Fatal(err)
	}
	var completed atomic.Int64
	if err := p.Submit(func(ctx context.Context) error { <-ctx.Done(); completed.Add(1); return nil }); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 16; i++ {
		if err := p.Submit(func(ctx context.Context) error { completed.Add(1); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _ = p.Submit(func(ctx context.Context) error { return nil }) }()
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if completed.Load() != 17 {
		t.Fatalf("queued ownership abandoned: %d", completed.Load())
	}
	if err := p.Submit(func(context.Context) error { return nil }); err == nil {
		t.Fatal("closed pool accepted work")
	}
}
