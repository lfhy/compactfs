package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"

	bolt "go.etcd.io/bbolt"
)

// Keep a checked uncached reader matching the pre-cache production path, so
// the benchmark compares complete reads, including bbolt and integrity work.
func readEntryCacheBenchmarkUncached(node *Node, index uint64) (Entry, error) {
	var entry Entry
	err := node.db.View(func(tx *bolt.Tx) error {
		if err := json.Unmarshal(tx.Bucket(weightedLogBucket).Get(weightedKey(index)), &entry); err != nil {
			return err
		}
		if entry.Index != index {
			return ErrSequence
		}
		return node.validateEntry(entry)
	})
	return entry, err
}

var entryCacheBenchmarkResult Entry

// Use a fixed iteration count when running these benchmarks. For example,
// -benchtime=10000x -count=5 runs 900,000 measured reads across all 18 cases,
// below the repository's one-million-operation ceiling. Cold reads cycle nine
// real WAL values so the eight-entry cache naturally misses; they do not clear
// or otherwise edit the cache inside the measured loop.
func BenchmarkWeightedRaftEntryRead(b *testing.B) {
	for _, size := range []int{256, 4096, 65536} {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			for _, mode := range []string{"checked-decode", "db-checked-hot", "db-warm-cache", "db-checked-cycle9", "db-cold-cycle9", "db-raw-range9"} {
				b.Run(mode, func(b *testing.B) {
					payloads := make([][]byte, 9)
					for i := range payloads {
						payloads[i] = bytes.Repeat([]byte("d"), size)
					}
					node := newEntryCacheTestNode(b, payloads...)
					raw := marshalEntryCacheTestEntry(b, readEntryCacheTestEntry(b, node, 1))
					if mode == "db-cold-cycle9" {
						for index := uint64(1); index <= 9; index++ {
							readEntryCacheTestEntry(b, node, index)
						}
					}
					node.mu.Lock()
					defer node.mu.Unlock()
					var entry Entry
					var err error
					b.ReportAllocs()
					b.SetBytes(int64(size))
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						index := uint64(1)
						if mode == "db-checked-cycle9" || mode == "db-cold-cycle9" {
							index += uint64(i % 9)
						}
						switch mode {
						case "checked-decode":
							entry = Entry{}
							err = json.Unmarshal(raw, &entry)
							if err == nil && entry.Index != index {
								err = ErrSequence
							}
							if err == nil {
								err = node.validateEntry(entry)
							}
						case "db-checked-hot", "db-checked-cycle9":
							entry, err = readEntryCacheBenchmarkUncached(node, index)
						case "db-raw-range9":
							rawEntries, rangeErr := node.rawEntriesRangeLocked(1, 9, 9, node.cfg.MaxBatchBytes)
							if rangeErr != nil || len(rawEntries) != 9 {
								b.Fatalf("raw range: entries=%d err=%v", len(rawEntries), rangeErr)
							}
							for _, rawEntry := range rawEntries {
								entry, err = node.decodeEntryLocked(rawEntry.index, rawEntry.raw)
								if err != nil {
									break
								}
							}
						default:
							var found bool
							entry, found, err = node.entryOptionalLocked(index)
							if err == nil && !found {
								err = ErrSequence
							}
						}
						if err != nil {
							b.Fatal(err)
						}
					}
					b.StopTimer()
					if len(entry.Data) != size {
						b.Fatalf("payload changed: got=%d want=%d", len(entry.Data), size)
					}
					entryCacheBenchmarkResult = entry
				})
			}
		})
	}
}
