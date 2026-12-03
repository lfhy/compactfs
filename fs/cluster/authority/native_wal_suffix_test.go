package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	bolt "go.etcd.io/bbolt"
)

func nativeWALFixture(t *testing.T, opt bool) (*Authority, *nativeRangeDomain, *walOnlyTestDomain) {
	t.Helper()
	root := t.TempDir()
	a := openApplyTestAuthority(t, filepath.Join(root, "authority"))
	native := openNativeRangeDomain(t, filepath.Join(root, "native.db"))
	wal := &walOnlyTestDomain{}
	if err := a.Register("namespace", native.apply); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWALOnlyBatch("wal-memory", wal.apply, wal.stage, walBatchStage(wal)); err != nil {
		t.Fatal(err)
	}
	if opt {
		if err := a.RegisterNativeWALSuffix("namespace", "wal-memory"); err != nil {
			t.Fatal(err)
		}
	}
	return a, native, wal
}

func nativeWALDomains(count int) []string {
	domains := make([]string, count+1)
	domains[0] = "namespace"
	for i := 1; i < len(domains); i++ {
		domains[i] = "wal-memory"
	}
	return domains
}

func assertNativeWALOriginal(t *testing.T, a *Authority, entries []Entry) {
	t.Helper()
	for _, entry := range entries {
		got, err := a.getEntry(entry.Sequence)
		if err != nil {
			t.Fatal(err)
		}
		entry.Decision = "commit"
		wantBytes, _ := json.Marshal(entry)
		gotBytes, _ := json.Marshal(got)
		if !bytes.Equal(wantBytes, gotBytes) {
			t.Fatalf("original journal changed at %d", entry.Sequence)
		}
	}
}

func TestNativeWALSuffixRegistrationIsExplicitAndWeighted(t *testing.T) {
	a, _, _ := nativeWALFixture(t, false)
	for _, domains := range [][2]string{{"", "wal-memory"}, {"namespace", "missing"}, {"wal-memory", "wal-memory"}, {"wal-memory", "namespace"}, {"namespace", "namespace"}} {
		if err := a.RegisterNativeWALSuffix(domains[0], domains[1]); err == nil {
			t.Fatalf("invalid pair accepted: %v", domains)
		}
	}
	// The existing native-only API still forbids WAL-only domains.
	if err := a.RegisterNativeRange("namespace", "wal-memory"); err == nil {
		t.Fatal("existing native range accepted a WAL-only suffix")
	}
	if err := a.RegisterNativeWALSuffix("namespace", "wal-memory"); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterNativeWALSuffix("namespace", "wal-memory"); err == nil {
		t.Fatal("duplicate registration accepted")
	}
	for _, mode := range []string{"active", "unsupported", "closed"} {
		t.Run(mode, func(t *testing.T) {
			other, _, _ := nativeWALFixture(t, false)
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
			if err := other.RegisterNativeWALSuffix("namespace", "wal-memory"); err == nil {
				t.Fatalf("%s registration accepted", mode)
			}
		})
	}
}

func TestNativeWALSuffixSharesCompletionAndPreservesOriginalCommands(t *testing.T) {
	for _, count := range []int{1, 8, 63} {
		for _, opt := range []bool{false, true} {
			t.Run(fmt.Sprintf("K%d/opt%t", count, opt), func(t *testing.T) {
				a, native, wal := nativeWALFixture(t, opt)
				entries, commands := nativeRangeCommands(t, a, nativeWALDomains(count)...)
				before := authorityWriteTxID(t, a)
				var nativeBefore, nativeAfter uint64
				if err := native.db.View(func(tx *bolt.Tx) error { nativeBefore = uint64(tx.ID()); return nil }); err != nil {
					t.Fatal(err)
				}
				n, err := a.applyWeightedBatch(context.Background(), commands)
				wantTx := uint64(3)
				if opt {
					wantTx = 2
				}
				if err != nil || n != len(commands) || authorityWriteTxID(t, a)-before != wantTx {
					t.Fatalf("prefix=%d err=%v AuthorityTx=%d want=%d", n, err, authorityWriteTxID(t, a)-before, wantTx)
				}
				if err := native.db.View(func(tx *bolt.Tx) error { nativeAfter = uint64(tx.ID()); return nil }); err != nil {
					t.Fatal(err)
				}
				if nativeAfter-nativeBefore != 1 {
					t.Fatalf("native transaction delta=%d", nativeAfter-nativeBefore)
				}
				state, err := native.state()
				status := walOnlyPersisted(t, a)
				if err != nil || state.Sequence != 1 || state.Count != 1 || native.calls.Load() != 1 || native.syncs.Load() != 1 || wal.stages.Load() != 1 || wal.publishes.Load() != 1 || wal.discards.Load() != 0 || wal.state().Sequence != uint64(count+1) || status.Pending || status.Applied != uint64(count+1) || status.DomainApplied["namespace"] != 1 || status.DomainApplied["wal-memory"] != uint64(count+1) {
					t.Fatalf("native=%+v status=%+v err=%v callbacks=%d/%d", state, status, err, native.calls.Load(), native.syncs.Load())
				}
				assertNativeWALOriginal(t, a, entries)
				// Duplicate replay retains original Apply+Sync and no extra journal Tx.
				before = authorityWriteTxID(t, a)
				if n, err := a.applyWeightedBatch(context.Background(), commands); err != nil || n != len(commands) || authorityWriteTxID(t, a) != before || native.syncs.Load() != 2 || wal.applyCalls.Load() != uint64(count) {
					t.Fatalf("duplicate prefix=%d err=%v", n, err)
				}
				t.Logf("K=%d opt=%t AuthorityTx=%d nativeTx=1 nativeSync=1 originalEntries=%d", count, opt, wantTx, len(entries))
			})
		}
	}
}

func TestNativeWALSuffixErrorsRetainOrderedPrefixAndReplay(t *testing.T) {
	for _, mode := range []string{"native-apply", "native-sync", "stage", "rollback", "stage-cancel", "cancel-after-durable"} {
		t.Run(mode, func(t *testing.T) {
			a, native, wal := nativeWALFixture(t, true)
			entries, commands := nativeRangeCommands(t, a, nativeWALDomains(8)...)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			fault := errors.New("native/WAL injected failure")
			switch mode {
			case "native-apply":
				native.fail = "apply"
			case "native-sync":
				native.fail = "sync"
			case "stage":
				wal.stageError = fault
			case "rollback":
				a.walOnlyCommitBefore = func() error { return fault }
			case "stage-cancel":
				wal.afterStage = func(context.Context) { cancel() }
			case "cancel-after-durable":
				a.walOnlyCommitAfter = func() {
					persisted := walOnlyPersisted(t, a)
					if persisted.Applied != 9 || a.journalStatus().Applied != 0 || wal.state().Sequence != 0 {
						t.Fatal("durable-before-Publish boundary skipped")
					}
					cancel()
				}
			}
			n, err := a.applyWeightedBatch(ctx, commands)
			status := walOnlyPersisted(t, a)
			switch mode {
			case "native-apply", "native-sync":
				if n != 0 || err == nil || status.Applied != 0 || status.Last != 1 || !status.Pending || wal.stages.Load() != 0 {
					t.Fatalf("native failure prefix=%d status=%+v err=%v", n, status, err)
				}
			case "stage", "stage-cancel":
				if n != 1 || err == nil || status.Applied != 1 || status.Last != 9 || !status.Pending || wal.publishes.Load() != 0 || wal.discards.Load() != 1 {
					t.Fatalf("stage failure prefix=%d status=%+v err=%v", n, status, err)
				}
			case "rollback":
				if n != 1 || !errors.Is(err, fault) || status.Applied != 1 || status.Last != 1 || status.Pending || wal.publishes.Load() != 0 || wal.discards.Load() != 1 {
					t.Fatalf("rollback prefix=%d status=%+v err=%v", n, status, err)
				}
			case "cancel-after-durable":
				if n != 9 || err != nil || status.Applied != 9 || status.Pending || wal.publishes.Load() != 1 || wal.discards.Load() != 0 {
					t.Fatalf("durable cancellation prefix=%d status=%+v err=%v", n, status, err)
				}
			}
			// Retry the original committed commands with a live runtime: every old
			// prefix stays scalar, native Sync repeats, accounting remains exact.
			native.fail, wal.stageError, wal.afterStage = "", nil, nil
			a.walOnlyCommitBefore, a.walOnlyCommitAfter = nil, nil
			if n, err = a.applyWeightedBatch(context.Background(), commands); err != nil || n != 9 {
				t.Fatalf("replay prefix=%d err=%v", n, err)
			}
			state, err := native.state()
			if err != nil || state.Count != 1 || wal.state().Sequence != 9 || a.journalStatus().Applied != 9 || a.journalStatus().Pending {
				t.Fatalf("replay state=%+v err=%v status=%+v", state, err, a.journalStatus())
			}
			assertNativeWALOriginal(t, a, entries)
		})
	}
}

func TestNativeWALSuffixRequiresEntireFreshExactSlice(t *testing.T) {
	for _, mode := range []string{"native-singleton", "native-native", "extra-native", "abort", "malformed-command", "oversized"} {
		t.Run(mode, func(t *testing.T) {
			a, _, _ := nativeWALFixture(t, true)
			domains := nativeWALDomains(2)
			switch mode {
			case "native-singleton":
				domains = domains[:1]
			case "native-native":
				domains[1] = "namespace"
			case "extra-native":
				domains = append(domains, "namespace")
			case "oversized":
				domains = nativeWALDomains(64)
			}
			_, commands := nativeRangeCommands(t, a, domains...)
			if mode == "malformed-command" {
				commands[1].Data = []byte(`{"invalid":`)
			}
			if mode == "abort" {
				e, err := a.decodeWeightedEntry(commands[1].Data)
				if err != nil {
					t.Fatal(err)
				}
				e.Decision = "abort"
				commands[1].Data, err = encodeLegacyCommand(e)
				if err != nil {
					t.Fatal(err)
				}
			}
			before := authorityWriteTxID(t, a)
			if _, _, ok := a.nativeWALSuffixEntries(commands); ok || authorityWriteTxID(t, a) != before || a.journalStatus().Last != 0 {
				t.Fatal("ineligible slice selected or mutated state")
			}
		})
	}
}
