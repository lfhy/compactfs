package authority

import (
	"bytes"
	"context"
	"fmt"
	"testing"
)

func TestJournalStatusApplyClonesBeforePublishingDomainWatermarks(t *testing.T) {
	a := openApplyBenchmarkAuthority(t)
	if err := a.Register("namespace", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	a.mu.Lock()
	a.state.DomainApplied = map[string]uint64{"other": 7}
	a.mu.Unlock()
	borrowed := a.state.DomainApplied
	s := a.journalStatusApply()
	e := Entry{Sequence: 1, Epoch: 1, Incarnation: "generation-1", Domain: "namespace", Payload: []byte("value"), Decision: "commit"}
	e.Hash = entryHash(e)
	if err := a.applyEntryTxWithStatus(context.Background(), e, nil, s); err != nil {
		t.Fatal(err)
	}
	if borrowed["namespace"] != 0 || borrowed["other"] != 7 {
		t.Fatalf("apply mutated borrowed domain map: %#v", borrowed)
	}
	status := a.journalStatus()
	if status.DomainApplied["namespace"] != 1 || status.DomainApplied["other"] != 7 {
		t.Fatalf("published domain watermarks=%#v", status.DomainApplied)
	}
}

// BenchmarkJournalStatusDomainMap isolates the map-copy saved by the
// serialized apply snapshot. It is a local allocation diagnostic, not an
// end-to-end durability or throughput qualification.
func BenchmarkJournalStatusDomainMap(b *testing.B) {
	for _, domains := range []int{2, 8, 32, 128} {
		b.Run(fmt.Sprintf("domains_%d", domains), func(b *testing.B) {
			a := openApplyBenchmarkAuthority(b)
			a.mu.Lock()
			a.state.DomainApplied = make(map[string]uint64, domains)
			for i := 0; i < domains; i++ {
				a.state.DomainApplied[fmt.Sprintf("domain-%d", i)] = uint64(i + 1)
			}
			a.mu.Unlock()
			var sink Status
			b.ReportAllocs()
			b.Run("deep", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					sink = a.journalStatus()
				}
			})
			b.Run("apply_shallow", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					sink = a.journalStatusApply()
				}
			})
			if sink.DomainApplied == nil {
				b.Fatal("status snapshot lost domain map")
			}
		})
	}
}

// BenchmarkCommittedStoreHashValidation isolates the normal serialized
// committed-apply write. Both variants hash the same entry once while setting
// up each iteration; the checked form hashes it a second time inside the
// storage helper, while the validated form reuses the caller's proof.
func BenchmarkCommittedStoreHashValidation(b *testing.B) {
	for _, size := range []int{128, 1 << 20, 64 << 20} {
		b.Run(fmt.Sprintf("checked_%dB", size), func(b *testing.B) {
			benchmarkCommittedStoreHashValidation(b, size, false)
		})
		b.Run(fmt.Sprintf("validated_%dB", size), func(b *testing.B) {
			benchmarkCommittedStoreHashValidation(b, size, true)
		})
	}
}

func benchmarkCommittedStoreHashValidation(b *testing.B, size int, validated bool) {
	b.Helper()
	a := openApplyBenchmarkAuthority(b)
	payload := bytes.Repeat([]byte("p"), size)
	entry := Entry{Epoch: 1, Incarnation: "generation-1", Domain: "namespace", Payload: payload, Decision: "commit"}
	b.SetBytes(int64(size))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		status := a.journalStatus()
		entry.Sequence = status.Last + 1
		entry.Previous = status.HeadHash
		entry.Hash = entryHash(entry)
		var err error
		if validated {
			_, err = a.storeCommittedEntryWithStatusValidated(entry, status)
		} else {
			_, err = a.storeCommittedEntryWithStatus(entry, status)
		}
		if err != nil {
			b.Fatal(err)
		}
	}
}

func openApplyBenchmarkAuthority(b testing.TB) *Authority {
	b.Helper()
	a, err := Open(Config{
		Directory: b.TempDir(), ClusterID: "entry-hash-benchmark", NodeID: "node-a", PeerNodeID: "node-b",
		Incarnation: "generation-1", Epoch: 1, Role: Leader, Weighted: true,
		Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1,
		MaxEntryBytes: 64 << 20,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = a.Close() })
	return a
}
