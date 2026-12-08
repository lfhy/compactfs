package authority

import (
	"context"
	"errors"
	"testing"
	"time"
)

// waitGroupQueued waits until the collector has at least one request buffered.
// Channel length is safe to observe; this keeps the two-caller tests
// deterministic instead of relying on a wall-clock race.
func waitGroupQueued(t *testing.T, g *groupCommitter) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for len(g.queue) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("second caller never reached the group queue")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestGroupCommitMergesConcurrentCallersIntoOneRange(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	firstCollected := make(chan struct{})
	release := make(chan struct{})
	a.groupFirstHook = func() {
		close(firstCollected)
		<-release
	}
	if err := a.EnableGroupCommit(20*time.Millisecond, 8); err != nil {
		t.Fatal(err)
	}

	type answer struct {
		results []Result
		err     error
	}
	run := func(name string) <-chan answer {
		ch := make(chan answer, 1)
		go func() {
			results, err := a.TransactBatch(f.ctx, func(_ context.Context, seq uint64) ([]DomainPayload, error) {
				return mixedBatchCommands(t, seq, name, name), nil
			})
			ch <- answer{results, err}
		}()
		return ch
	}
	calls, entries := a.ProposalCount()
	first := run("alpha")
	<-firstCollected
	second := run("beta")
	waitGroupQueued(t, a.groupCommit())
	close(release)
	one, two := <-first, <-second
	if one.err != nil || two.err != nil {
		t.Fatalf("grouped callers failed: first=%v second=%v", one.err, two.err)
	}
	if len(one.results) != 2 || len(two.results) != 2 {
		t.Fatalf("grouped results=%v/%v", one.results, two.results)
	}
	if two.results[0].Sequence != one.results[1].Sequence+1 {
		t.Fatalf("callers were not contiguous: %v then %v", one.results, two.results)
	}
	afterCalls, afterEntries := a.ProposalCount()
	if afterCalls-calls != 1 || afterEntries-entries != 4 {
		t.Fatalf("grouped proposal calls=%d entries=%d, want 1/4", afterCalls-calls, afterEntries-entries)
	}
	// Both callers can only return after the complete shared range applied.
	if got := f.nodes["a"].domains["alpha"].state().Sequence; got != one.results[1].Sequence {
		t.Fatalf("alpha applied %d, want %d", got, one.results[1].Sequence)
	}
	if got := f.nodes["a"].domains["beta"].state().Sequence; got != two.results[1].Sequence {
		t.Fatalf("beta applied %d, want %d", got, two.results[1].Sequence)
	}
}

func TestGroupCommitDropsOnlyTheFailingCaller(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	firstCollected := make(chan struct{})
	release := make(chan struct{})
	a.groupFirstHook = func() {
		close(firstCollected)
		<-release
	}
	if err := a.EnableGroupCommit(20*time.Millisecond, 8); err != nil {
		t.Fatal(err)
	}
	rejected := errors.New("caller-owned admission refusal")
	first := make(chan error, 1)
	go func() {
		_, err := a.TransactBatch(f.ctx, func(context.Context, uint64) ([]DomainPayload, error) {
			return nil, rejected
		})
		first <- err
	}()
	<-firstCollected
	var results []Result
	survivor := make(chan error, 1)
	go func() {
		var err error
		results, err = a.TransactBatch(f.ctx, func(_ context.Context, seq uint64) ([]DomainPayload, error) {
			return mixedBatchCommands(t, seq, "alpha", "beta"), nil
		})
		survivor <- err
	}()
	waitGroupQueued(t, a.groupCommit())
	close(release)
	if err := <-first; !errors.Is(err, rejected) {
		t.Fatalf("failing caller error=%v", err)
	}
	if err := <-survivor; err != nil {
		t.Fatalf("survivor failed with the sibling's refusal: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("survivor results=%v", results)
	}
	if got := f.nodes["a"].domains["beta"].state().Sequence; got != results[1].Sequence {
		t.Fatalf("survivor was not applied: beta=%d want %d", got, results[1].Sequence)
	}
}

func TestGroupCommitCancelledCallerNeverPrepares(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	firstCollected := make(chan struct{})
	release := make(chan struct{})
	a.groupFirstHook = func() {
		close(firstCollected)
		<-release
	}
	if err := a.EnableGroupCommit(20*time.Millisecond, 8); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(f.ctx)
	prepared := make(chan struct{}, 1)
	abandoned := make(chan error, 1)
	go func() {
		_, err := a.TransactBatch(ctx, func(context.Context, uint64) ([]DomainPayload, error) {
			prepared <- struct{}{}
			return nil, errors.New("abandoned caller must not prepare")
		})
		abandoned <- err
	}()
	<-firstCollected
	cancel()
	if err := <-abandoned; !errors.Is(err, context.Canceled) {
		t.Fatalf("abandoned caller error=%v", err)
	}
	survivor := make(chan error, 1)
	go func() {
		_, err := a.TransactBatch(f.ctx, func(_ context.Context, seq uint64) ([]DomainPayload, error) {
			return mixedBatchCommands(t, seq, "alpha", "beta"), nil
		})
		survivor <- err
	}()
	waitGroupQueued(t, a.groupCommit())
	close(release)
	if err := <-survivor; err != nil {
		t.Fatalf("survivor failed after sibling cancellation: %v", err)
	}
	select {
	case <-prepared:
		t.Fatal("cancelled caller's prepare ran")
	default:
	}
}

func TestEnableGroupCommitRejectsNonWeightedAuthority(t *testing.T) {
	a := &Authority{}
	if err := a.EnableGroupCommit(time.Millisecond, 8); err == nil {
		t.Fatal("paired authority accepted the weighted-only coalescer")
	}
	if err := a.EnableGroupCommit(0, 8); err == nil {
		t.Fatal("zero window accepted")
	}
}
