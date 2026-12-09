package authority

import (
	"context"
	"errors"
	"sync/atomic"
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

// Two callers planning the same state-reading domain must not share a range:
// both prepares see the same applied state, and the first application would
// invalidate the second plan. The later caller is refused before any of its
// commands is encoded, then retried alone, while the earlier caller still
// commits normally. The retry is safe because the refusal is definite and
// pre-proposal.
func TestGroupCommitRetriesSharedDomainInOwnRange(t *testing.T) {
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
	run := func() <-chan answer {
		ch := make(chan answer, 1)
		go func() {
			var calls atomic.Int32
			results, err := a.TransactBatchHinted(f.ctx, []string{"alpha"}, func(_ context.Context, seq uint64) ([]DomainPayload, error) {
				if calls.Add(1) != 1 {
					return nil, errors.New("hinted prepare ran more than once")
				}
				return mixedBatchCommands(t, seq, "alpha"), nil
			})
			ch <- answer{results, err}
		}()
		return ch
	}
	calls, entries := a.ProposalCount()
	first := run()
	<-firstCollected
	second := run()
	waitGroupQueued(t, a.groupCommit())
	close(release)
	one, two := <-first, <-second
	if one.err != nil || len(one.results) != 1 {
		t.Fatalf("first caller results=%+v err=%v", one.results, one.err)
	}
	if two.err != nil || len(two.results) != 1 {
		t.Fatalf("shared-domain caller did not retry successfully: results=%+v err=%v", two.results, two.err)
	}
	afterCalls, afterEntries := a.ProposalCount()
	if afterCalls-calls != 2 || afterEntries-entries != 2 {
		t.Fatalf("shared-domain retry proposals=%d entries=%d, want 2/2", afterCalls-calls, afterEntries-entries)
	}
}

// A caller that passes domain validation but is refused later in planning (here
// by the encoded byte limit) never contributes a command to the range, so it
// must not reserve its domains against later callers. Reserving before the
// caller's own encoding completes would turn one oversize plan into a spurious
// shared-domain refusal for an unrelated, admissible caller.
func TestTransactBatchFailedCallerDoesNotReserveDomain(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	f.transact(t, "alpha") // elect and prove the leader is ready
	// A full MaxTransactBatchBytes payload is still within MaxEntryBytes, but
	// exceeds the range bytes left after this caller's first command. The
	// failure happens in planning after the domain pre-check, before either
	// command is encoded or proposed.
	oversize := make([]byte, MaxTransactBatchBytes)
	out := a.transactBatchMany(f.ctx, []batchCaller{
		{ctx: f.ctx, prepare: func(_ context.Context, seq uint64) ([]DomainPayload, error) {
			return append(mixedBatchCommands(t, seq, "alpha"), DomainPayload{Domain: "alpha", Payload: oversize}), nil
		}},
		{ctx: f.ctx, prepare: func(_ context.Context, seq uint64) ([]DomainPayload, error) {
			return mixedBatchCommands(t, seq, "alpha"), nil
		}},
	})
	if out[0].err == nil || len(out[0].results) != 0 {
		t.Fatalf("oversize caller was not refused before proposal: results=%+v err=%v", out[0].results, out[0].err)
	}
	if out[1].err != nil || len(out[1].results) != 1 {
		t.Fatalf("same-domain caller after a refused oversize caller: results=%+v err=%v", out[1].results, out[1].err)
	}
}

// Unhinted prepare is documented as at-most-once. When two callers share a
// domain, the later caller must get a definite pre-proposal refusal instead of
// Authority calling its prepare a second time.
func TestGroupCommitUnhintedConflictDoesNotRetryPrepare(t *testing.T) {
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
	var secondCalls atomic.Int32
	run := func(second bool) <-chan struct {
		results []Result
		err     error
	} {
		ch := make(chan struct {
			results []Result
			err     error
		}, 1)
		go func() {
			results, err := a.TransactBatch(f.ctx, func(_ context.Context, seq uint64) ([]DomainPayload, error) {
				if second && secondCalls.Add(1) != 1 {
					return nil, errors.New("unhinted prepare ran more than once")
				}
				return mixedBatchCommands(t, seq, "alpha"), nil
			})
			ch <- struct {
				results []Result
				err     error
			}{results, err}
		}()
		return ch
	}
	first := run(false)
	<-firstCollected
	second := run(true)
	waitGroupQueued(t, a.groupCommit())
	close(release)
	one, two := <-first, <-second
	if one.err != nil || len(one.results) != 1 {
		t.Fatalf("first caller results=%+v err=%v", one.results, one.err)
	}
	if !errors.Is(two.err, ErrGroupCommitDomainConflict) || len(two.results) != 0 {
		t.Fatalf("unhinted shared-domain caller results=%+v err=%v, want definite conflict", two.results, two.err)
	}
	if got := secondCalls.Load(); got != 1 {
		t.Fatalf("unhinted prepare calls=%d, want 1", got)
	}
}

// A hint is a conservative superset. A plan returning an undeclared domain is a
// planning error and must never be proposed.
func TestTransactBatchHintedRejectsUndeclaredDomain(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	f.transact(t, "alpha")
	out := a.transactBatchMany(f.ctx, []batchCaller{{
		ctx: f.ctx, domains: []string{"alpha"},
		prepare: func(_ context.Context, seq uint64) ([]DomainPayload, error) {
			return mixedBatchCommands(t, seq, "beta"), nil
		},
	}})
	if out[0].err == nil || len(out[0].results) != 0 {
		t.Fatalf("undeclared domain was proposed: results=%+v err=%v", out[0].results, out[0].err)
	}
}
