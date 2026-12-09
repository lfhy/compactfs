package authority

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	bolt "go.etcd.io/bbolt"
)

func nativeRangeWALSFix(t *testing.T, opt bool) (*Authority, *nativeRangeDomain, *nativeRangeDomain, *walOnlyTestDomain) {
	t.Helper()
	root := t.TempDir()
	a := openApplyTestAuthority(t, filepath.Join(root, "authority"))
	primary := openNativeRangeDomain(t, filepath.Join(root, "primary.db"))
	suffix := openNativeRangeDomain(t, filepath.Join(root, "suffix.db"))
	wal := &walOnlyTestDomain{}
	for domain, native := range map[string]*nativeRangeDomain{"primary": primary, "suffix": suffix} {
		if err := a.RegisterNativeBatch(domain, native.apply, native.batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.RegisterWALOnlyBatch("wal-memory", wal.apply, wal.stage, walBatchStage(wal)); err != nil {
		t.Fatal(err)
	}
	if opt {
		if err := a.RegisterNativeRangeWALSuffix([]string{"primary", "suffix"}, "wal-memory"); err != nil {
			t.Fatal(err)
		}
	}
	return a, primary, suffix, wal
}

func nativeRangeWALSDomains(count int) []string {
	domains := make([]string, 0, count+2)
	domains = append(domains, "primary", "suffix")
	for i := 0; i < count; i++ {
		domains = append(domains, "wal-memory")
	}
	return domains
}

func nativeRangeWALSDBTx(t *testing.T, db *bolt.DB) uint64 {
	t.Helper()
	var id uint64
	if err := db.View(func(tx *bolt.Tx) error { id = uint64(tx.ID()); return nil }); err != nil {
		t.Fatal(err)
	}
	return id
}

func nativeRangeWALSPending(t *testing.T, a *Authority, applied, last uint64) {
	t.Helper()
	a.mu.RLock()
	defer a.mu.RUnlock()
	if !a.state.Pending || a.state.Applied != applied || a.state.Last != last {
		t.Fatalf("pending state=%+v want applied=%d last=%d", a.state, applied, last)
	}
}

func TestNativeRangeWALSuffixRegistrationIsExplicitOwnedAndBounded(t *testing.T) {
	for _, pattern := range [][]string{
		nil, {"primary"}, {"primary", "primary"}, {"primary", "missing"},
		{"primary", "wal-memory"}, {"missing", "suffix"}, make([]string, 64),
	} {
		a, _, _, _ := nativeRangeWALSFix(t, false)
		if err := a.RegisterNativeRangeWALSuffix(pattern, "wal-memory"); err == nil {
			t.Fatalf("invalid native pattern accepted: %v", pattern)
		}
	}
	walOnly := func(context.Context, uint64, []byte) error { return nil }
	for _, wal := range []string{"", "primary", "missing", "wal-single"} {
		a, _, _, _ := nativeRangeWALSFix(t, false)
		if err := a.RegisterWALOnly("wal-single", walOnly, func(context.Context, uint64, []byte) (StagedApply, error) {
			return StagedApply{}, errors.New("unused")
		}); err != nil {
			t.Fatal(err)
		}
		if err := a.RegisterNativeRangeWALSuffix([]string{"primary", "suffix"}, wal); err == nil {
			t.Fatalf("invalid WAL suffix domain accepted: %q", wal)
		}
	}
	a, _, _, _ := nativeRangeWALSFix(t, false)
	if err := a.RegisterNativeRangeWALSuffix([]string{"primary", "suffix"}, "wal-memory"); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterNativeRangeWALSuffix([]string{"primary", "suffix"}, "wal-memory"); err == nil {
		t.Fatal("duplicate registration accepted")
	}
	other, _, _, _ := nativeRangeWALSFix(t, false)
	if err := other.RegisterNativeWALSuffix("primary", "wal-memory"); err != nil {
		t.Fatal(err)
	}
	if err := other.RegisterNativeRangeWALSuffix([]string{"primary", "suffix"}, "wal-memory"); err == nil {
		t.Fatal("overlapping first-domain registration accepted")
	}
	for _, mode := range []string{"active", "unsupported", "closed"} {
		t.Run(mode, func(t *testing.T) {
			other, _, _, _ := nativeRangeWALSFix(t, false)
			switch mode {
			case "active":
				other.state.Active = true
			case "unsupported":
				other.cfg.Weighted = false
			case "closed":
				if err := other.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if err := other.RegisterNativeRangeWALSuffix([]string{"primary", "suffix"}, "wal-memory"); err == nil {
				t.Fatalf("%s registration accepted", mode)
			}
		})
	}
}

func TestNativeRangeWALSuffixSharesRegisteredNativePrefix(t *testing.T) {
	for _, nativeFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("native-first-%t", nativeFirst), func(t *testing.T) {
			a, _, _, _ := nativeRangeWALSFix(t, false)
			registerNative := func() {
				if err := a.RegisterNativeRange("primary", "suffix"); err != nil {
					t.Fatal(err)
				}
			}
			registerMixed := func() {
				if err := a.RegisterNativeRangeWALSuffix([]string{"primary", "suffix"}, "wal-memory"); err != nil {
					t.Fatal(err)
				}
			}
			if nativeFirst {
				registerNative()
				registerMixed()
			} else {
				registerMixed()
				registerNative()
			}
			_, commands := nativeRangeCommands(t, a, "primary", "suffix")
			if _, _, ok := a.nativeRangeWALSuffixEntries(commands); ok {
				t.Fatal("native-only range matched the WAL suffix pattern")
			}
			if _, _, ok := a.nativeRangeEntries(commands); !ok {
				t.Fatal("native-only range did not match the shared native prefix")
			}
			_, commands = nativeRangeCommands(t, a, "primary", "suffix", "wal-memory")
			if _, _, ok := a.nativeRangeWALSuffixEntries(commands); !ok {
				t.Fatal("mixed range did not match the range/WAL suffix pattern")
			}
			if _, _, ok := a.nativeRangeEntries(commands); ok {
				t.Fatal("mixed range incorrectly matched the native-only pattern")
			}
		})
	}
}

func TestNativeRangeWALSuffixSplitsMultiCommandNativeRuns(t *testing.T) {
	a, primary, suffix, wal := nativeRangeWALSFix(t, true)
	entries, commands := nativeRangeCommands(t, a, "primary", "primary", "primary", "suffix", "wal-memory", "wal-memory")
	if n, err := a.applyWeightedBatch(context.Background(), commands); err != nil || n != len(commands) {
		t.Fatalf("apply count=%d err=%v want=%d", n, err, len(commands))
	}
	if got, err := primary.state(); err != nil || got.Count != 3 {
		t.Fatalf("primary native state=%+v err=%v want count 3", got, err)
	}
	if got, err := suffix.state(); err != nil || got.Count != 1 {
		t.Fatalf("suffix native state=%+v err=%v want count 1", got, err)
	}
	if got := wal.state(); got.Sequence != entries[len(entries)-1].Sequence || got.Value != "wal-memory-value" {
		t.Fatalf("WAL suffix state=%+v want tail sequence/value", got)
	}
	if wal.publishes.Load() != 1 || wal.discards.Load() != 0 || wal.applyCalls.Load() != 0 {
		t.Fatalf("WAL suffix publish/discard/scalar=%d/%d/%d", wal.publishes.Load(), wal.discards.Load(), wal.applyCalls.Load())
	}
}

func TestNativeRangeWALSuffixSharesCompletionAndPreservesOriginalCommands(t *testing.T) {
	for _, count := range []int{1, 8, 62} {
		for _, opt := range []bool{false, true} {
			t.Run(fmt.Sprintf("K%d/opt%t", count, opt), func(t *testing.T) {
				a, primary, suffix, wal := nativeRangeWALSFix(t, opt)
				domains := nativeRangeWALSDomains(count)
				entries, commands := nativeRangeCommands(t, a, domains...)
				before := authorityWriteTxID(t, a)
				primaryBefore, suffixBefore := nativeRangeWALSDBTx(t, primary.db), nativeRangeWALSDBTx(t, suffix.db)
				n, err := a.applyWeightedBatch(context.Background(), commands)
				wantTx := uint64(5)
				if opt {
					wantTx = 2
				}
				if err != nil || n != len(commands) || authorityWriteTxID(t, a)-before != wantTx {
					t.Fatalf("prefix=%d err=%v AuthorityTx=%d want=%d", n, err, authorityWriteTxID(t, a)-before, wantTx)
				}
				if got := nativeRangeWALSDBTx(t, primary.db) - primaryBefore; got != 1 {
					t.Fatalf("primary native tx delta=%d", got)
				}
				if got := nativeRangeWALSDBTx(t, suffix.db) - suffixBefore; got != 1 {
					t.Fatalf("suffix native tx delta=%d", got)
				}
				last := entries[len(entries)-1]
				a.mu.RLock()
				if a.state.Applied != last.Sequence || a.state.Last != last.Sequence || a.state.Pending ||
					a.state.DomainApplied["primary"] != entries[0].Sequence ||
					a.state.DomainApplied["suffix"] != entries[1].Sequence ||
					a.state.DomainApplied["wal-memory"] != last.Sequence {
					t.Fatalf("applied state=%+v", a.state)
				}
				a.mu.RUnlock()
				if got := wal.state(); got.Sequence != last.Sequence || got.Value != "wal-memory-value" {
					t.Fatalf("published WAL suffix=%+v", got)
				}
				if wal.publishes.Load() != 1 || wal.discards.Load() != 0 {
					t.Fatalf("WAL publishes=%d discards=%d", wal.publishes.Load(), wal.discards.Load())
				}
				assertNativeWALOriginal(t, a, entries)
			})
		}
	}
}

func TestNativeRangeWALSuffixNativeFailureKeepsWholeRangePendingAndReplays(t *testing.T) {
	a, primary, _, wal := nativeRangeWALSFix(t, true)
	entries, commands := nativeRangeCommands(t, a, nativeRangeWALSDomains(4)...)
	primary.fail = "apply"
	n, err := a.applyWeightedBatch(context.Background(), commands)
	if err == nil || n != 0 {
		t.Fatalf("prefix=%d err=%v", n, err)
	}
	nativeRangeWALSPending(t, a, 0, entries[len(entries)-1].Sequence)
	if wal.publishes.Load() != 0 || wal.state().Sequence != 0 {
		t.Fatalf("WAL suffix published after native failure: %+v", wal.state())
	}
	for _, entry := range entries {
		got, getErr := a.getEntry(entry.Sequence)
		if getErr != nil || got.Decision != "commit" {
			t.Fatalf("journal entry %d: %+v %v", entry.Sequence, got, getErr)
		}
	}
	primary.fail = ""
	n, err = a.applyWeightedBatch(context.Background(), commands)
	if err != nil || n != len(commands) {
		t.Fatalf("replay prefix=%d err=%v", n, err)
	}
	if got := wal.state(); got.Sequence != entries[len(entries)-1].Sequence {
		t.Fatalf("replayed WAL suffix=%+v", got)
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.state.Pending || a.state.Applied != entries[len(entries)-1].Sequence {
		t.Fatalf("replayed state=%+v", a.state)
	}
}

func TestNativeRangeWALSuffixStageFailurePublishesNativePrefixAndReplays(t *testing.T) {
	a, _, _, wal := nativeRangeWALSFix(t, true)
	entries, commands := nativeRangeCommands(t, a, nativeRangeWALSDomains(3)...)
	wal.stageError = errors.New("fixture WAL suffix stage failed")
	n, err := a.applyWeightedBatch(context.Background(), commands)
	if err == nil || n != 2 {
		t.Fatalf("prefix=%d err=%v", n, err)
	}
	nativeRangeWALSPending(t, a, entries[1].Sequence, entries[len(entries)-1].Sequence)
	if wal.publishes.Load() != 0 || wal.discards.Load() != 1 || wal.state().Sequence != 0 {
		t.Fatalf("WAL publishes=%d discards=%d state=%+v", wal.publishes.Load(), wal.discards.Load(), wal.state())
	}
	wal.stageError = nil
	n, err = a.applyWeightedBatch(context.Background(), commands)
	if err != nil || n != len(commands) {
		t.Fatalf("replay prefix=%d err=%v", n, err)
	}
	if got := wal.state(); got.Sequence != entries[len(entries)-1].Sequence {
		t.Fatalf("replayed WAL suffix=%+v", got)
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.state.Pending || a.state.Applied != entries[len(entries)-1].Sequence {
		t.Fatalf("replayed state=%+v", a.state)
	}
}

func TestNativeRangeWALSuffixIneligibleShapesKeepScalarPrefix(t *testing.T) {
	a, _, _, _ := nativeRangeWALSFix(t, true)
	cases := map[string][]string{
		"native-only":      {"primary", "suffix"},
		"too-short":        {"primary", "wal-memory"},
		"wal-in-middle":    {"primary", "wal-memory", "suffix"},
		"native-after-wal": {"primary", "suffix", "wal-memory", "suffix"},
		"wrong-wal-domain": {"primary", "suffix", "wal-other"},
	}
	for name, domains := range cases {
		t.Run(name, func(t *testing.T) {
			_, commands := nativeRangeCommands(t, a, domains...)
			if _, _, ok := a.nativeRangeWALSuffixEntries(commands); ok {
				t.Fatalf("ineligible shape %s matched the mixed range", name)
			}
		})
	}
	oversized := nativeRangeWALSDomains(63)
	_, commands := nativeRangeCommands(t, a, oversized...)
	if _, _, ok := a.nativeRangeWALSuffixEntries(commands); ok {
		t.Fatal("65-entry range matched the 64-entry bound")
	}
}
