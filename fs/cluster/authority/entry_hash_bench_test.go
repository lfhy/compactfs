package authority

import (
	"bytes"
	"fmt"
	"testing"
)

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
