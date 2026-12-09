package authority

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

func TestTransactBatchWithPostCommitProofBindsExactAppliedRange(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	var planned []DomainPayload
	results, proof, err := a.TransactBatchWithPostCommitProof(f.ctx, func(_ context.Context, seq uint64) ([]DomainPayload, error) {
		planned = mixedBatchCommands(t, seq, "alpha", "beta")
		return planned, nil
	})
	if err != nil || proof == nil || len(results) != 2 {
		t.Fatalf("batch results=%+v proof=%t err=%v", results, proof != nil, err)
	}
	defer proof.Revoke()
	if domain, sequence, ok := proof.RangeTail(); !ok || domain != "beta" || sequence != results[1].Sequence {
		t.Fatalf("range tail=%q/%d/%t results=%+v", domain, sequence, ok, results)
	}
	if sequence, ok := proof.RangeDomainSequence("alpha"); !ok || sequence != results[0].Sequence {
		t.Fatalf("range alpha sequence=%d/%t results=%+v", sequence, ok, results)
	}
	if _, ok := proof.RangeDomainSequence("absent"); ok {
		t.Fatal("proof reported a domain outside its exact range")
	}
	cut := proof.state.rangeCut
	if cut == nil || cut.FirstSequence != results[0].Sequence || cut.LastSequence != results[1].Sequence ||
		cut.FirstRaftIndex == 0 || cut.FirstRaftIndex > cut.LastRaftIndex || cut.TailHash != proof.state.status.HeadHash {
		t.Fatalf("proof range cut=%+v status=%+v", cut, proof.state.status)
	}
	if got := f.nodes["a"].domains["alpha"].state(); got.Sequence != results[0].Sequence {
		t.Fatalf("alpha did not apply before batch return: %+v", got)
	}
	if got := f.nodes["a"].domains["beta"].state(); got.Sequence != results[1].Sequence {
		t.Fatalf("beta did not apply before batch return: %+v", got)
	}
	reads := f.reads["b"].Load()
	var calls atomic.Int32
	used, err := a.TryViewAfterCommit(f.ctx, proof, func(status Status) error {
		calls.Add(1)
		if status.Last != results[1].Sequence || status.DomainApplied["beta"] != results[1].Sequence || status.Pending {
			t.Fatalf("proof callback saw unrelated cut: %+v", status)
		}
		return nil
	})
	if err != nil || !used || calls.Load() != 1 {
		t.Fatalf("exact proof used=%t calls=%d err=%v", used, calls.Load(), err)
	}
	if after := f.reads["b"].Load(); after != reads {
		t.Fatalf("exact batch proof took a fresh read quorum: %d -> %d", reads, after)
	}
	used, err = a.TryViewAfterCommit(f.ctx, proof, func(Status) error {
		t.Error("consumed proof callback ran")
		return nil
	})
	if err != nil || used {
		t.Fatalf("second proof use used=%t err=%v", used, err)
	}
	if f.reads["b"].Load() != reads {
		t.Fatal("consumed proof silently took a fresh read inside TryViewAfterCommit")
	}
}

func TestTransactBatchPostCommitProofCannotCrossReopenedRuntime(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	_, proof, err := a.TransactBatchWithPostCommitProof(f.ctx, func(_ context.Context, seq uint64) ([]DomainPayload, error) {
		return mixedBatchCommands(t, seq, "alpha", "beta"), nil
	})
	if err != nil || proof == nil {
		t.Fatalf("batch proof=%t err=%v", proof != nil, err)
	}
	cfg := a.cfg
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var called atomic.Bool
	used, err := reopened.TryViewAfterCommit(f.ctx, proof, func(Status) error {
		called.Store(true)
		return nil
	})
	if err != nil || used || called.Load() {
		t.Fatalf("reopened runtime admitted an in-memory range proof: used=%t called=%t err=%v", used, called.Load(), err)
	}
}

func TestTransactBatchPostCommitProofBecomesStaleAfterLaterCommit(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	_, proof, err := a.TransactBatchWithPostCommitProof(f.ctx, func(_ context.Context, seq uint64) ([]DomainPayload, error) {
		return mixedBatchCommands(t, seq, "alpha", "beta"), nil
	})
	if err != nil || proof == nil {
		t.Fatalf("batch proof=%t err=%v", proof != nil, err)
	}
	defer proof.Revoke()
	if _, err := a.Transact(f.ctx, "alpha", postCommitPrepare("later")); err != nil {
		t.Fatal(err)
	}
	before := f.reads["b"].Load()
	used, err := a.TryViewAfterCommit(f.ctx, proof, func(Status) error {
		t.Error("stale callback ran")
		return nil
	})
	if err != nil || used {
		t.Fatalf("stale proof used=%t err=%v", used, err)
	}
	if f.reads["b"].Load() != before {
		t.Fatal("TryViewAfterCommit silently fell back to a read instead of reporting false")
	}
	if err := a.ViewAfterCommit(f.ctx, proof, func(Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
}

func TestTransactBatchPostCommitProofErrorsRemainClosed(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	_, proof, err := a.TransactBatchWithPostCommitProof(f.ctx, func(_ context.Context, seq uint64) ([]DomainPayload, error) {
		return mixedBatchCommands(t, seq, "alpha", "beta"), nil
	})
	if err != nil || proof == nil {
		t.Fatalf("batch proof=%t err=%v", proof != nil, err)
	}
	defer proof.Revoke()
	fail := errors.New("proof callback failure")
	used, err := a.TryViewAfterCommit(f.ctx, proof, func(Status) error { return fail })
	if !used || !errors.Is(err, fail) {
		t.Fatalf("callback used=%t err=%v", used, err)
	}
	if used, err := a.TryViewAfterCommit(f.ctx, proof, nil); used || err == nil {
		t.Fatalf("nil callback used=%t err=%v", used, err)
	}
}
