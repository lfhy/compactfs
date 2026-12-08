package server

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// Pausing only the initial worker makes arrival order deterministic. Calls still
// use the production Do, queue, seal, gate invocation and cancellation paths.
func pausedMetaFileGate(t *testing.T, actual func(context.Context) error) (*metaFileGate, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	g := &metaFileGate{ctx: ctx, cancel: cancel, gate: actual, done: make(chan struct{}), wake: make(chan struct{}, 1), space: make(chan struct{})}
	var once sync.Once
	start := func() { once.Do(func() { go g.run() }) }
	t.Cleanup(func() {
		start()
		if err := g.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return g, start
}

func metaFileGateCall(g *metaFileGate, ctx context.Context) <-chan error {
	done := make(chan error, 1)
	go func() { done <- g.Do(ctx) }()
	return done
}

func unblockMetaFileGateTest(ch chan struct{}) {
	select {
	case <-ch:
	default:
		close(ch)
	}
}

func metaFileGateResult(t *testing.T, done <-chan error, want error) {
	t.Helper()
	select {
	case err := <-done:
		if !errors.Is(err, want) {
			t.Fatalf("gate result=%v, want %v", err, want)
		}
	case <-time.After(time.Second):
		t.Fatal("gate owner did not return")
	}
}

func TestMetaFileGatePrequeuedShareFreshRound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		var g *metaFileGate
		g, start := pausedMetaFileGate(t, func(ctx context.Context) error {
			// The scheduling mutex must never span the real gate callback.
			stats := g.Stats()
			if stats.Active != 16 || stats.Queued != 0 {
				t.Errorf("sealed round stats=%+v", stats)
			}
			calls.Add(1)
			return ctx.Err()
		})
		var owners [16]<-chan error
		for i := range owners {
			owners[i] = metaFileGateCall(g, t.Context())
		}
		synctest.Wait()
		if stats := g.Stats(); stats.Queued != 16 || stats.Calls != 0 {
			t.Fatalf("prequeued stats=%+v", stats)
		}
		start()
		for _, owner := range owners {
			metaFileGateResult(t, owner, nil)
		}
		synctest.Wait()
		if stats := g.Stats(); stats.Attempts != 16 || stats.Calls != 1 || stats.Requests != 16 || stats.MaxGroup != 16 || stats.Queued != 0 || stats.Active != 0 || calls.Load() != 1 {
			t.Fatalf("shared round stats=%+v actual=%d", stats, calls.Load())
		}
	})
}

type metaFileGateProofAuthority struct {
	mu      sync.Mutex
	status  cm.Status
	views   atomic.Int64
	proved  chan struct{}
	release chan struct{}
}

func (a *metaFileGateProofAuthority) Status() cm.Status {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.status
}

func (a *metaFileGateProofAuthority) DeletionFenceState() (cm.DeletionFence, bool) {
	return cm.DeletionFence{}, false
}

func (a *metaFileGateProofAuthority) ViewBarrier(ctx context.Context, check func(cm.Status) error) error {
	n := a.views.Add(1)
	if err := check(a.Status()); err != nil {
		return err
	}
	if n == 1 {
		close(a.proved)
		// This represents a gate that has obtained its proof but whose
		// callback has not returned. Later requests still need a new proof.
		select {
		case <-a.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func TestMetaFileGateLateArrivalAfterProofNeedsNextGenerationCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &metaFileGateProofAuthority{status: testMetaServingStatus(), proved: make(chan struct{}), release: make(chan struct{})}
		defer unblockMetaFileGateTest(a.release)
		generation := metaServiceGeneration{authority: a, expected: a.status}
		g := newMetaFileGate(t.Context(), generation.Gate)
		t.Cleanup(func() { _ = g.Close(context.Background()) })
		first := metaFileGateCall(g, t.Context())
		<-a.proved
		late := metaFileGateCall(g, t.Context())
		synctest.Wait()
		if stats := g.Stats(); stats.Active != 1 || stats.Queued != 1 || stats.Calls != 1 {
			t.Fatalf("late arrival joined an already-proved round: %+v", stats)
		}
		select {
		case err := <-late:
			t.Fatalf("late request returned before its own gate: %v", err)
		default:
		}
		a.mu.Lock()
		a.status.Activation++
		a.mu.Unlock()
		close(a.release)
		metaFileGateResult(t, first, nil)
		metaFileGateResult(t, late, syscall.ESTALE)
		if stats := g.Stats(); stats.Calls != 2 || stats.Requests != 2 || stats.MaxGroup != 1 || a.views.Load() != 2 {
			t.Fatalf("later request did not take fresh generation gate: %+v views=%d", stats, a.views.Load())
		}
	})
}

func TestMetaFileGateSingletonHasNoLingerAndNeverCachesFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		failure := errors.New("fresh quorum unavailable")
		var calls int
		g := newMetaFileGate(t.Context(), func(context.Context) error {
			calls++
			if calls == 2 {
				return failure
			}
			return nil
		})
		t.Cleanup(func() { _ = g.Close(context.Background()) })
		before := time.Now()
		for _, want := range []error{nil, failure, nil} {
			if err := g.Do(t.Context()); !errors.Is(err, want) {
				t.Fatalf("fresh singleton error=%v, want %v", err, want)
			}
		}
		if elapsed := time.Since(before); elapsed != 0 {
			t.Fatalf("singleton acquired fixed delay: %v", elapsed)
		}
		if stats := g.Stats(); stats.Calls != 3 || stats.Requests != 3 || stats.MaxGroup != 1 || calls != 3 {
			t.Fatalf("singleton checks were cached: %+v actual=%d", stats, calls)
		}
	})
}

func TestMetaFileGateCancellationOwnsOnlyItsCaller(t *testing.T) {
	for _, all := range []bool{false, true} {
		t.Run(map[bool]string{false: "one", true: "all"}[all], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started := make(chan context.Context, 1)
				release := make(chan struct{})
				defer unblockMetaFileGateTest(release)
				var calls atomic.Int64
				g, start := pausedMetaFileGate(t, func(ctx context.Context) error {
					if calls.Add(1) > 1 {
						return nil
					}
					started <- ctx
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				})
				firstCtx, cancelFirst := context.WithCancel(t.Context())
				defer cancelFirst()
				secondCtx, cancelSecond := context.WithCancel(t.Context())
				defer cancelSecond()
				first := metaFileGateCall(g, firstCtx)
				second := metaFileGateCall(g, secondCtx)
				synctest.Wait()
				start()
				roundCtx := <-started
				cancelFirst()
				metaFileGateResult(t, first, context.Canceled)
				synctest.Wait()
				if roundCtx.Err() != nil || g.Stats().Active != 2 {
					t.Fatalf("first caller canceled shared round or released owned active slot: err=%v stats=%+v", roundCtx.Err(), g.Stats())
				}
				if all {
					cancelSecond()
					metaFileGateResult(t, second, context.Canceled)
					synctest.Wait()
					if !errors.Is(roundCtx.Err(), context.Canceled) || g.Stats().Active != 0 {
						t.Fatalf("all canceled callers did not cancel and release round: err=%v stats=%+v", roundCtx.Err(), g.Stats())
					}
				} else {
					close(release)
					metaFileGateResult(t, second, nil)
				}
				if err := g.Do(t.Context()); err != nil || calls.Load() != 2 {
					t.Fatalf("next admission did not use fresh successful round: err=%v calls=%d", err, calls.Load())
				}
			})
		})
	}
}

func TestMetaFileGateCanceledQueuedSlotReleasedOnlyWhenConsumed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		g, start := pausedMetaFileGate(t, func(context.Context) error { calls.Add(1); return nil })
		ctx, cancel := context.WithCancel(t.Context())
		owner := metaFileGateCall(g, ctx)
		synctest.Wait()
		cancel()
		metaFileGateResult(t, owner, context.Canceled)
		if stats := g.Stats(); stats.Queued != 1 || stats.Calls != 0 {
			t.Fatalf("canceled owner freed queued slot before consumption: %+v", stats)
		}
		start()
		synctest.Wait()
		if stats := g.Stats(); stats.Queued != 0 || stats.Active != 0 || stats.Calls != 0 || calls.Load() != 0 {
			t.Fatalf("pre-canceled request invoked gate or retained slot: %+v", stats)
		}
	})
}

func TestMetaFileGateCloseTimeoutKeepsLateWorkerForRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		defer unblockMetaFileGateTest(release)
		g := newMetaFileGate(t.Context(), func(context.Context) error {
			close(entered)
			<-release // A late callback deliberately ignores cancellation.
			return nil
		})
		t.Cleanup(func() { _ = g.Close(context.Background()) })
		first := metaFileGateCall(g, t.Context())
		<-entered
		second := metaFileGateCall(g, t.Context())
		synctest.Wait()
		closeCtx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
		defer cancel()
		if err := g.Close(closeCtx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close abandoned or prematurely joined late gate: %v", err)
		}
		metaFileGateResult(t, first, errMetaFileGateClosed)
		metaFileGateResult(t, second, errMetaFileGateClosed)
		if stats := g.Stats(); stats.Active != 1 || stats.Queued != 1 {
			t.Fatalf("Close timeout discarded worker-owned slots: %+v", stats)
		}
		select {
		case <-g.done:
			t.Fatal("worker reported done while callback was active")
		default:
		}
		if err := g.Do(t.Context()); !errors.Is(err, errMetaFileGateClosed) {
			t.Fatalf("Close admitted new request: %v", err)
		}
		close(release)
		if err := g.Close(t.Context()); err != nil {
			t.Fatalf("retry Close did not join late callback: %v", err)
		}
		if stats := g.Stats(); stats.Active != 0 || stats.Queued != 0 || stats.Calls != 1 || stats.Requests != 1 {
			t.Fatalf("Close did not drain exact owned work: %+v", stats)
		}
	})
}

func TestMetaFileGateFixedQueueAndActiveLimitsBackpressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		defer unblockMetaFileGateTest(release)
		var calls atomic.Int64
		g, start := pausedMetaFileGate(t, func(context.Context) error {
			if calls.Add(1) == 1 {
				close(entered)
				<-release
			}
			return nil
		})
		var first, second [metaFileGateLimit]<-chan error
		for i := range first {
			first[i] = metaFileGateCall(g, t.Context())
		}
		synctest.Wait()
		fullCtx, cancelFull := context.WithCancel(t.Context())
		overflow := metaFileGateCall(g, fullCtx)
		synctest.Wait()
		if stats := g.Stats(); stats.Attempts != 65 || stats.Queued != 64 || stats.Active != 0 || stats.Limit != 64 {
			t.Fatalf("pre-start queue exceeded hard limit: %+v", stats)
		}
		cancelFull()
		metaFileGateResult(t, overflow, context.Canceled)
		start()
		<-entered
		for i := range second {
			second[i] = metaFileGateCall(g, t.Context())
		}
		synctest.Wait()
		waiting := metaFileGateCall(g, t.Context())
		synctest.Wait()
		if stats := g.Stats(); stats.Queued != 64 || stats.Active != 64 || stats.Calls != 1 || stats.Attempts != 130 {
			t.Fatalf("active+queued exceeded bounds: %+v", stats)
		}
		close(release)
		for _, owner := range first {
			metaFileGateResult(t, owner, nil)
		}
		for _, owner := range second {
			metaFileGateResult(t, owner, nil)
		}
		metaFileGateResult(t, waiting, nil)
		synctest.Wait()
		if stats := g.Stats(); stats.Queued != 0 || stats.Active != 0 || stats.Calls != 3 || stats.Requests != 129 || stats.MaxGroup != 64 {
			t.Fatalf("backpressured owner was lost or admitted to wrong round: %+v", stats)
		}
	})
}

func TestMetaFileGatePanicCompletesEveryOwnerAndWorkerContinues(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		g, start := pausedMetaFileGate(t, func(context.Context) error {
			if calls.Add(1) == 1 {
				panic("injected gate panic")
			}
			return nil
		})
		var owners [3]<-chan error
		for i := range owners {
			owners[i] = metaFileGateCall(g, t.Context())
		}
		synctest.Wait()
		start()
		for _, owner := range owners {
			if err := <-owner; err == nil || !strings.Contains(err.Error(), "injected gate panic") {
				t.Fatalf("panic lost or falsely admitted owner: %v", err)
			}
		}
		if err := g.Do(t.Context()); err != nil {
			t.Fatalf("panic killed worker or poisoned later fresh round: %v", err)
		}
		if stats := g.Stats(); stats.Calls != 2 || stats.Requests != 4 || stats.MaxGroup != 3 {
			t.Fatalf("panic attempt stats=%+v", stats)
		}
	})
}

func TestMetaFileGateServiceCancelDrainsQueueWithoutExplicitClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, start := pausedMetaFileGate(t, func(context.Context) error { t.Error("closed service called gate"); return nil })
		owner := metaFileGateCall(g, t.Context())
		synctest.Wait()
		g.cancel()
		metaFileGateResult(t, owner, errMetaFileGateClosed)
		start()
		<-g.done
		if err := g.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if stats := g.Stats(); stats.Queued != 0 || stats.Active != 0 || stats.Calls != 0 {
			t.Fatalf("service cancellation retained queued work: %+v", stats)
		}
	})
}

func TestMetaFileGateCloseWakesFullQueueBackpressureOwners(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, start := pausedMetaFileGate(t, func(context.Context) error { t.Error("closed service called gate"); return nil })
		var owners [metaFileGateLimit + 1]<-chan error
		for i := 0; i < metaFileGateLimit; i++ {
			owners[i] = metaFileGateCall(g, t.Context())
		}
		synctest.Wait()
		owners[metaFileGateLimit] = metaFileGateCall(g, t.Context())
		synctest.Wait()
		closed := make(chan error, 1)
		go func() { closed <- g.Close(t.Context()) }()
		for _, owner := range owners {
			metaFileGateResult(t, owner, errMetaFileGateClosed)
		}
		if stats := g.Stats(); stats.Queued != 64 || stats.Active != 0 || stats.Attempts != 65 {
			t.Fatalf("Close dropped bounded queued owners before worker consumed them: %+v", stats)
		}
		start()
		metaFileGateResult(t, closed, nil)
		if stats := g.Stats(); stats.Queued != 0 || stats.Active != 0 || stats.Calls != 0 {
			t.Fatalf("Close did not consume all queued slots: %+v", stats)
		}
	})
}
