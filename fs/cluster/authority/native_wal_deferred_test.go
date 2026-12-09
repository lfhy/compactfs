package authority

import (
	"context"
	"errors"
	"testing"

	bolt "go.etcd.io/bbolt"
)

func enableDeferredNativeWAL(t *testing.T, a *Authority) {
	t.Helper()
	if err := a.EnableDeferredNativeWALJournal(); err != nil {
		t.Fatal(err)
	}
}

func TestDeferredNativeWALJournalIsWeightedPreConsensusOnly(t *testing.T) {
	for _, mode := range []string{"weighted", "active", "non-weighted", "raft", "hashicorp", "closed"} {
		t.Run(mode, func(t *testing.T) {
			a, _, _ := nativeWALFixture(t, true)
			defer func() { a.raft, a.hashicorp = nil, nil }()
			switch mode {
			case "active":
				a.state.Active = true
			case "non-weighted":
				a.cfg.Weighted = false
			case "raft":
				a.raft = &authorityRaft{}
			case "hashicorp":
				a.hashicorp = &authorityHashiCorpRaft{}
			case "closed":
				if err := a.Close(); err != nil {
					t.Fatal(err)
				}
			}
			err := a.EnableDeferredNativeWALJournal()
			if mode == "weighted" {
				if err != nil || !a.deferredNativeWALJournalEnabled() {
					t.Fatalf("weighted pre-consensus enable err=%v enabled=%t", err, a.deferredNativeWALJournalEnabled())
				}
			} else if err == nil || a.deferredNativeWALJournalEnabled() {
				t.Fatalf("%s mode accepted deferred journal: %v", mode, err)
			}
		})
	}
}

func TestDeferredNativeWALSuffixUsesOneAuthorityTransaction(t *testing.T) {
	a, native, wal := nativeWALFixture(t, true)
	enableDeferredNativeWAL(t, a)
	entries, commands := nativeRangeCommands(t, a, nativeWALDomains(8)...)
	before := authorityWriteTxID(t, a)
	var nativeBefore, nativeAfter uint64
	if err := native.db.View(func(tx *bolt.Tx) error { nativeBefore = uint64(tx.ID()); return nil }); err != nil {
		t.Fatal(err)
	}
	n, err := a.applyWeightedBatch(context.Background(), commands)
	if err != nil || n != 9 || authorityWriteTxID(t, a)-before != 1 {
		t.Fatalf("deferred prefix=%d err=%v AuthorityTx=%d", n, err, authorityWriteTxID(t, a)-before)
	}
	if err := native.db.View(func(tx *bolt.Tx) error { nativeAfter = uint64(tx.ID()); return nil }); err != nil {
		t.Fatal(err)
	}
	if nativeAfter-nativeBefore != 1 || native.syncs.Load() != 1 {
		t.Fatalf("native transactions=%d syncs=%d", nativeAfter-nativeBefore, native.syncs.Load())
	}
	if wal.stages.Load() != 1 || wal.publishes.Load() != 1 || wal.discards.Load() != 0 || wal.state().Sequence != 9 {
		t.Fatalf("WAL stage=%d publish=%d discard=%d seq=%d", wal.stages.Load(), wal.publishes.Load(), wal.discards.Load(), wal.state().Sequence)
	}
	status := walOnlyPersisted(t, a)
	if status.Pending || status.Last != 9 || status.Applied != 9 || status.DomainApplied["namespace"] != 1 || status.DomainApplied["wal-memory"] != 9 {
		t.Fatalf("deferred status=%+v", status)
	}
	state, err := native.state()
	if err != nil || state.Sequence != 1 || state.Count != 1 {
		t.Fatalf("native state=%+v err=%v", state, err)
	}
	assertNativeWALOriginal(t, a, entries)
	// Duplicate replay retains original Apply/Sync and adds no journal Tx.
	before = authorityWriteTxID(t, a)
	if n, err := a.applyWeightedBatch(context.Background(), commands); err != nil || n != 9 || authorityWriteTxID(t, a) != before || native.syncs.Load() != 2 || wal.applyCalls.Load() != 8 {
		t.Fatalf("duplicate prefix=%d err=%v tx=%d syncs=%d walApply=%d", n, err, authorityWriteTxID(t, a)-before, native.syncs.Load(), wal.applyCalls.Load())
	}
}

func TestDeferredNativeRangeWALSuffixUsesOneAuthorityTransaction(t *testing.T) {
	a, primary, suffix, wal := nativeRangeWALSFix(t, true)
	enableDeferredNativeWAL(t, a)
	entries, commands := nativeRangeCommands(t, a, nativeRangeWALSDomains(8)...)
	before := authorityWriteTxID(t, a)
	primaryBefore, suffixBefore := nativeRangeWALSDBTx(t, primary.db), nativeRangeWALSDBTx(t, suffix.db)
	n, err := a.applyWeightedBatch(context.Background(), commands)
	if err != nil || n != 10 || authorityWriteTxID(t, a)-before != 1 {
		t.Fatalf("deferred range prefix=%d err=%v AuthorityTx=%d", n, err, authorityWriteTxID(t, a)-before)
	}
	if nativeRangeWALSDBTx(t, primary.db)-primaryBefore != 1 || nativeRangeWALSDBTx(t, suffix.db)-suffixBefore != 1 {
		t.Fatal("native range domains did not each retain one Sync transaction")
	}
	status := walOnlyPersisted(t, a)
	if status.Pending || status.Last != 10 || status.Applied != 10 || status.DomainApplied["primary"] != 1 || status.DomainApplied["suffix"] != 2 || status.DomainApplied["wal-memory"] != 10 {
		t.Fatalf("deferred range status=%+v", status)
	}
	if wal.stages.Load() != 1 || wal.publishes.Load() != 1 || wal.state().Sequence != 10 {
		t.Fatalf("WAL stage=%d publish=%d seq=%d", wal.stages.Load(), wal.publishes.Load(), wal.state().Sequence)
	}
	assertNativeWALOriginal(t, a, entries)
	before = authorityWriteTxID(t, a)
	if n, err := a.applyWeightedBatch(context.Background(), commands); err != nil || n != 10 || authorityWriteTxID(t, a) != before {
		t.Fatalf("duplicate range prefix=%d err=%v tx=%d", n, err, authorityWriteTxID(t, a)-before)
	}
}

func TestDeferredNativeWALSuffixFailurePrefixesAndReplay(t *testing.T) {
	for _, mode := range []string{"native-apply", "stage", "rollback"} {
		t.Run(mode, func(t *testing.T) {
			a, native, wal := nativeWALFixture(t, true)
			enableDeferredNativeWAL(t, a)
			entries, commands := nativeRangeCommands(t, a, nativeWALDomains(8)...)
			fault := errors.New("deferred fixture failure")
			switch mode {
			case "native-apply":
				native.fail = "apply"
			case "stage":
				wal.stageError = fault
			case "rollback":
				a.walOnlyCommitBefore = func() error { return fault }
			}
			before := authorityWriteTxID(t, a)
			n, err := a.applyWeightedBatch(context.Background(), commands)
			status := walOnlyPersisted(t, a)
			if err == nil || authorityWriteTxID(t, a)-before != 1 {
				t.Fatalf("failure prefix=%d err=%v AuthorityTx=%d", n, err, authorityWriteTxID(t, a)-before)
			}
			switch mode {
			case "native-apply":
				if n != 0 || status.Last != 9 || status.Applied != 0 || !status.Pending || wal.stages.Load() != 0 {
					t.Fatalf("native failure prefix=%d status=%+v", n, status)
				}
			case "stage":
				if n != 1 || status.Last != 9 || status.Applied != 1 || !status.Pending || wal.publishes.Load() != 0 || wal.discards.Load() != 1 {
					t.Fatalf("stage failure prefix=%d status=%+v", n, status)
				}
			case "rollback":
				if n != 1 || status.Last != 9 || status.Applied != 1 || !status.Pending || wal.publishes.Load() != 0 || wal.discards.Load() != 1 {
					t.Fatalf("rollback prefix=%d status=%+v", n, status)
				}
			}
			native.fail, wal.stageError = "", nil
			a.walOnlyCommitBefore = nil
			if n, err := a.applyWeightedBatch(context.Background(), commands); err != nil || n != 9 {
				t.Fatalf("replay prefix=%d err=%v", n, err)
			}
			status = walOnlyPersisted(t, a)
			if status.Pending || status.Applied != 9 || wal.state().Sequence != 9 {
				t.Fatalf("replay status=%+v wal=%+v", status, wal.state())
			}
			assertNativeWALOriginal(t, a, entries)
		})
	}
}

func TestDeferredNativeRangeWALSuffixFailurePrefixesAndReplay(t *testing.T) {
	for _, mode := range []string{"primary-apply", "suffix-apply", "stage", "rollback"} {
		t.Run(mode, func(t *testing.T) {
			a, primary, suffix, wal := nativeRangeWALSFix(t, true)
			enableDeferredNativeWAL(t, a)
			entries, commands := nativeRangeCommands(t, a, nativeRangeWALSDomains(8)...)
			fault := errors.New("deferred range fixture failure")
			switch mode {
			case "primary-apply":
				primary.fail = "apply"
			case "suffix-apply":
				suffix.fail = "apply"
			case "stage":
				wal.stageError = fault
			case "rollback":
				a.walOnlyCommitBefore = func() error { return fault }
			}
			before := authorityWriteTxID(t, a)
			n, err := a.applyWeightedBatch(context.Background(), commands)
			if err == nil || authorityWriteTxID(t, a)-before != 1 {
				t.Fatalf("failure prefix=%d err=%v AuthorityTx=%d", n, err, authorityWriteTxID(t, a)-before)
			}
			status := walOnlyPersisted(t, a)
			if status.Last != entries[len(entries)-1].Sequence || !status.Pending {
				t.Fatalf("failure status=%+v", status)
			}
			switch mode {
			case "primary-apply", "suffix-apply":
				if n != 0 || status.Applied != 0 || wal.stages.Load() != 0 {
					t.Fatalf("native failure prefix=%d status=%+v stages=%d", n, status, wal.stages.Load())
				}
			case "stage", "rollback":
				if n != 2 || status.Applied != entries[1].Sequence || wal.publishes.Load() != 0 || wal.discards.Load() != 1 {
					t.Fatalf("suffix failure prefix=%d status=%+v publish=%d discard=%d", n, status, wal.publishes.Load(), wal.discards.Load())
				}
			}
			primary.fail, suffix.fail, wal.stageError = "", "", nil
			a.walOnlyCommitBefore = nil
			if n, err := a.applyWeightedBatch(context.Background(), commands); err != nil || n != 10 {
				t.Fatalf("replay prefix=%d err=%v", n, err)
			}
			status = walOnlyPersisted(t, a)
			if status.Pending || status.Applied != entries[len(entries)-1].Sequence || wal.state().Sequence != entries[len(entries)-1].Sequence {
				t.Fatalf("replay status=%+v wal=%+v", status, wal.state())
			}
			assertNativeWALOriginal(t, a, entries)
		})
	}
}

func assertDeferredApplyWindow(t *testing.T, a *Authority, entries []Entry) {
	t.Helper()
	if a.raftApplyMu.TryLock() {
		a.raftApplyMu.Unlock()
		t.Fatal("snapshot/apply barrier was not held inside the deferred native window")
	}
	status := a.journalStatus()
	if !status.Pending || status.Last != 0 || status.Applied != 0 {
		t.Fatalf("deferred window did not mark the in-memory committed cut pending: %+v", status)
	}
	if _, _, err := a.deferredCommittedRange(entries, status); !errors.Is(err, ErrSequence) {
		t.Fatalf("a second proposal planned against the moving deferred cut: %v", err)
	}
}

func TestDeferredNativeWALSuffixHoldsSnapshotBarrierAndPendingCut(t *testing.T) {
	a, native, _ := nativeWALFixture(t, true)
	enableDeferredNativeWAL(t, a)
	entries, commands := nativeRangeCommands(t, a, nativeWALDomains(8)...)
	observed := false
	native.afterSync = func(uint64) {
		assertDeferredApplyWindow(t, a, entries)
		observed = true
	}
	if n, err := a.applyWeightedBatch(context.Background(), commands); err != nil || n != 9 || !observed {
		t.Fatalf("deferred native window prefix=%d observed=%t err=%v", n, observed, err)
	}
}

func TestDeferredNativeRangeWALSuffixHoldsSnapshotBarrierAndPendingCut(t *testing.T) {
	a, _, suffix, _ := nativeRangeWALSFix(t, true)
	enableDeferredNativeWAL(t, a)
	entries, commands := nativeRangeCommands(t, a, nativeRangeWALSDomains(8)...)
	observed := false
	suffix.afterSync = func(uint64) {
		assertDeferredApplyWindow(t, a, entries)
		observed = true
	}
	if n, err := a.applyWeightedBatch(context.Background(), commands); err != nil || n != 10 || !observed {
		t.Fatalf("deferred range window prefix=%d observed=%t err=%v", n, observed, err)
	}
}
