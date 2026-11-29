package files

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

type turnoverReleaseFunc func(context.Context, []writerlease.Record) error

func (f turnoverReleaseFunc) ReleaseBatch(ctx context.Context, records []writerlease.Record) error {
	return f(ctx, records)
}

func waitTurnoverPending(t *testing.T, c *leaseTurnover) *turnoverCleanup {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		c.mu.Lock()
		batch := c.pending
		c.mu.Unlock()
		if batch != nil {
			return batch
		}
		if time.Now().After(deadline) {
			t.Fatal("cleanup worker did not offer its exact token batch")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestLeaseTurnoverDefiniteCancelReturnsCleanupToWorker(t *testing.T) {
	old, cancelOld := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelOld()
	deadline, _ := old.Deadline()
	entered, releaseEntered, releaseFinish := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(releaseFinish) }) }
	defer unblock()
	want := []writerlease.Record{{ID: "exact", Epoch: 9, Fence: 3, Expires: time.Now().Add(time.Minute)}}
	c := &leaseTurnover{leases: newTestWriterLeases()}
	c.cleanup = turnoverReleaseFunc(func(ctx context.Context, got []writerlease.Record) error {
		if ctx.Err() != nil {
			t.Errorf("new caller canceled the independent old cleanup: %v", ctx.Err())
		}
		if d, _ := ctx.Deadline(); d != deadline || !reflect.DeepEqual(got, want) {
			t.Errorf("cleanup lost original deadline/token: %v %+v", d, got)
		}
		close(releaseEntered)
		<-releaseFinish
		return nil
	})
	c.acquire = func(ctx context.Context, _ writerlease.Request, got []writerlease.Record) (writerlease.Record, error) {
		if !reflect.DeepEqual(got, want) {
			t.Error("borrower changed exact cleanup token")
		}
		close(entered)
		<-ctx.Done()
		return writerlease.Record{}, ctx.Err()
	}
	worker := make(chan error, 1)
	go func() { worker <- c.ReleaseBatch(old, want) }()
	waitTurnoverPending(t, c)
	caller, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { _, err := c.Acquire(caller, writerlease.Request{}); done <- err }()
	<-entered
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("new canceled caller waited for the old independent release")
	}
	<-releaseEntered
	select {
	case <-worker:
		t.Fatal("worker returned ownership while old cleanup still uses the tokens")
	default:
	}
	// Keep the worker owner alive until independent cleanup actually finishes.
	unblock()
	if err := <-worker; err != nil {
		t.Fatal(err)
	}
}

func TestLeaseTurnoverUnknownAndPanicNeverReplay(t *testing.T) {
	for _, outcome := range []string{"success", "unknown", "panic"} {
		t.Run(outcome, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var cleanup atomic.Int32
			c := &leaseTurnover{leases: newTestWriterLeases(), cleanup: turnoverReleaseFunc(func(context.Context, []writerlease.Record) error { cleanup.Add(1); return nil })}
			planned := writerlease.Record{ID: "new-planned", Epoch: 12, Fence: 4}
			c.acquire = func(context.Context, writerlease.Request, []writerlease.Record) (writerlease.Record, error) {
				switch outcome {
				case "panic":
					panic("transport returned without known outcome")
				case "unknown":
					return planned, authority.ErrIndeterminate
				default:
					return planned, nil
				}
			}
			worker := make(chan error, 1)
			go func() { worker <- c.ReleaseBatch(ctx, []writerlease.Record{{ID: "old"}}) }()
			waitTurnoverPending(t, c)
			record, err := c.Acquire(ctx, writerlease.Request{})
			if outcome == "success" {
				if err != nil || record != planned {
					t.Fatalf("success = %+v %v", record, err)
				}
			} else if !errors.Is(err, authority.ErrIndeterminate) || outcome == "unknown" && record != planned {
				t.Fatalf("unknown ownership = %+v %v", record, err)
			}
			if err := <-worker; outcome == "success" && err != nil || outcome != "success" && !errors.Is(err, authority.ErrIndeterminate) {
				t.Fatalf("worker lost callback result: %v", err)
			}
			c.seal()
			if cleanup.Load() != 0 {
				t.Fatal("completed or unknown batch was implicitly replayed")
			}
		})
	}
}

func TestLeaseTurnoverOriginalDeadlineAndFlushReserve(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		calls := make(chan time.Time, 1)
		c := &leaseTurnover{leases: newTestWriterLeases(), cleanup: turnoverReleaseFunc(func(ctx context.Context, _ []writerlease.Record) error {
			deadline, _ := ctx.Deadline()
			if deadline != start.Add(5*time.Second) || ctx.Err() != nil {
				t.Errorf("independent flush changed original budget: %v %v", deadline, ctx.Err())
			}
			calls <- time.Now()
			return nil
		})}
		done := make(chan error, 1)
		go func() { done <- c.ReleaseBatch(ctx, []writerlease.Record{{ID: "exact"}}) }()
		synctest.Wait()
		time.Sleep(4*time.Second - time.Nanosecond)
		select {
		case <-calls:
			t.Fatal("flush cut ignored its reserved original budget")
		default:
		}
		time.Sleep(time.Nanosecond)
		if at := <-calls; at != start.Add(4*time.Second) {
			t.Fatalf("flush at %v want original deadline minus one second", at)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestLeaseTurnoverBorrowUsesEarlierDeadlineAndJoinsOldCancel(t *testing.T) {
	for _, earlier := range []string{"new", "old", "explicit-old-cancel"} {
		t.Run(earlier, func(t *testing.T) {
			old, cancelOld := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancelOld()
			caller, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if earlier == "new" {
				cancel()
				caller, cancel = context.WithTimeout(t.Context(), 2*time.Second)
				defer cancel()
			}
			oldDeadline, _ := old.Deadline()
			wantDeadline, _ := caller.Deadline()
			if oldDeadline.Before(wantDeadline) {
				wantDeadline = oldDeadline
			}
			entered, finish := make(chan struct{}), make(chan struct{})
			var cleanup atomic.Int32
			c := &leaseTurnover{leases: newTestWriterLeases(), cleanup: turnoverReleaseFunc(func(context.Context, []writerlease.Record) error { cleanup.Add(1); return nil })}
			c.acquire = func(ctx context.Context, _ writerlease.Request, _ []writerlease.Record) (writerlease.Record, error) {
				if deadline, _ := ctx.Deadline(); deadline != wantDeadline {
					t.Errorf("borrow deadline %v want %v", deadline, wantDeadline)
				}
				close(entered)
				if earlier == "explicit-old-cancel" {
					<-ctx.Done()
				} else {
					<-finish
				}
				// Unknown must never be retried even after cancellation.
				return writerlease.Record{}, authority.ErrIndeterminate
			}
			worker := make(chan error, 1)
			go func() { worker <- c.ReleaseBatch(old, []writerlease.Record{{ID: "old"}}) }()
			waitTurnoverPending(t, c)
			done := make(chan error, 1)
			go func() { _, err := c.Acquire(caller, writerlease.Request{}); done <- err }()
			<-entered
			if earlier == "explicit-old-cancel" {
				cancelOld()
			} else {
				close(finish)
			}
			if err := <-done; !errors.Is(err, authority.ErrIndeterminate) {
				t.Fatal(err)
			}
			if err := <-worker; !errors.Is(err, authority.ErrIndeterminate) || cleanup.Load() != 0 {
				t.Fatalf("unknown retried after linked cancellation: %v count=%d", err, cleanup.Load())
			}
		})
	}
}

func TestLeaseTurnoverFlushSealAndFullNeverBorrow(t *testing.T) {
	for _, trigger := range []string{"flush", "seal", "full", "short", "unbounded", "prior-flush"} {
		t.Run(trigger, func(t *testing.T) {
			ctx := t.Context()
			if trigger != "unbounded" {
				var cancel context.CancelFunc
				duration := 5 * time.Second
				if trigger == "short" {
					duration = leaseTurnoverFlushReserve
				}
				ctx, cancel = context.WithTimeout(ctx, duration)
				defer cancel()
			}
			records := []writerlease.Record{{ID: "old"}}
			if trigger == "full" {
				records = make([]writerlease.Record, writerlease.MaxReleaseBatch)
			}
			entered, finish := make(chan struct{}), make(chan struct{})
			c := &leaseTurnover{leases: newTestWriterLeases(), cleanup: turnoverReleaseFunc(func(context.Context, []writerlease.Record) error {
				close(entered)
				<-finish
				return nil
			})}
			c.acquire = func(context.Context, writerlease.Request, []writerlease.Record) (writerlease.Record, error) {
				t.Error("flushed/full/unbounded work was borrowed")
				return writerlease.Record{}, nil
			}
			if trigger == "prior-flush" {
				c.flush()
			}
			done := make(chan error, 1)
			go func() { done <- c.ReleaseBatch(ctx, records) }()
			if trigger == "flush" || trigger == "seal" {
				waitTurnoverPending(t, c)
				if trigger == "flush" {
					c.flush()
				} else {
					c.seal()
				}
			}
			<-entered
			_, _ = c.Acquire(t.Context(), writerlease.Request{ID: "new", FileID: 1, End: 1})
			close(finish)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}
