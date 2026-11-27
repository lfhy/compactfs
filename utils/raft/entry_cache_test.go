package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func newEntryCacheTestNode(t testing.TB, payloads ...[]byte) *Node {
	t.Helper()
	node, err := Open(Config{
		Directory: t.TempDir(), ClusterID: "entry-cache-test", NodeID: "a", Bootstrap: true,
		Apply: func(context.Context, uint64, uint64, []byte) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := node.Close(); err != nil {
			t.Error(err)
		}
	})
	entries := make([]Entry, len(payloads))
	for i, payload := range payloads {
		entries[i] = Entry{Index: uint64(i + 1), Term: 1, Kind: "command", Data: bytes.Clone(payload)}
		entries[i].Checksum = weightedEntryChecksum(entries[i])
	}
	node.mu.Lock()
	node.state.Term = 1
	err = node.persistLocked(entries, 0)
	node.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func readEntryCacheTestEntry(t testing.TB, node *Node, index uint64) Entry {
	t.Helper()
	node.mu.Lock()
	entry, found, err := node.entryOptionalLocked(index)
	node.mu.Unlock()
	if err != nil || !found {
		t.Fatalf("read entry %d: found=%v err=%v", index, found, err)
	}
	return entry
}

func writeEntryCacheTestRaw(t testing.TB, node *Node, index uint64, raw []byte) {
	t.Helper()
	node.mu.Lock()
	err := node.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(weightedLogBucket)
		if raw == nil {
			return bucket.Delete(weightedKey(index))
		}
		return bucket.Put(weightedKey(index), raw)
	})
	node.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
}

func marshalEntryCacheTestEntry(t testing.TB, entry Entry) []byte {
	t.Helper()
	raw, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestWeightedRaftEntryCacheOwnsColdAndWarmData(t *testing.T) {
	node := newEntryCacheTestNode(t, []byte("original-entry"))
	if node.entryCache.count != 0 {
		t.Fatal("persist warmed an entry before a validated read")
	}
	first := readEntryCacheTestEntry(t, node, 1)
	first.Data[0] = '!'
	second := readEntryCacheTestEntry(t, node, 1)
	if string(second.Data) != "original-entry" {
		t.Fatalf("cold read data aliases cache: %q", second.Data)
	}
	second.Data[0] = '?'
	third := readEntryCacheTestEntry(t, node, 1)
	if string(third.Data) != "original-entry" {
		t.Fatalf("warm read data aliases cache: %q", third.Data)
	}
	node.mu.Lock()
	var durable Entry
	err := node.db.View(func(tx *bolt.Tx) error {
		return json.Unmarshal(tx.Bucket(weightedLogBucket).Get(weightedKey(1)), &durable)
	})
	node.mu.Unlock()
	if err != nil || string(durable.Data) != "original-entry" {
		t.Fatalf("returned data changed WAL: %+v err=%v", durable, err)
	}

	// The transaction's raw buffer and the caller's decoded Data are both
	// borrowed inputs to remember; subsequent mutations cannot alter it.
	var cache entryDecodeCache
	entry := Entry{Index: 1, Term: 1, Kind: "command", Data: []byte("owned")}
	entry.Checksum = weightedEntryChecksum(entry)
	raw := marshalEntryCacheTestEntry(t, entry)
	original := bytes.Clone(raw)
	cache.remember(1, raw, entry)
	raw[0] = '!'
	entry.Data[0] = '!'
	cached, ok := cache.lookup(1, original)
	if !ok || string(cached.Data) != "owned" {
		t.Fatalf("remember retained borrowed input: %+v hit=%v", cached, ok)
	}
}

func TestWeightedRaftEntryCacheReadsCurrentWAL(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(Entry) []byte
		valid  bool
	}{
		{"overwrite", func(entry Entry) []byte {
			entry.Term = 2
			entry.Data = []byte("replacement")
			entry.Checksum = weightedEntryChecksum(entry)
			return marshalEntryCacheTestEntry(t, entry)
		}, true},
		{"different-json-same-entry", func(entry Entry) []byte {
			raw, err := json.MarshalIndent(entry, "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			return raw
		}, true},
		{"bitrot", func(entry Entry) []byte {
			entry.Data[0] ^= 1
			return marshalEntryCacheTestEntry(t, entry)
		}, false},
		{"wrong-index", func(entry Entry) []byte {
			entry.Index++
			entry.Checksum = weightedEntryChecksum(entry)
			return marshalEntryCacheTestEntry(t, entry)
		}, false},
		{"invalid-kind-with-valid-checksum", func(entry Entry) []byte {
			entry.Kind = "unknown"
			entry.Checksum = weightedEntryChecksum(entry)
			return marshalEntryCacheTestEntry(t, entry)
		}, false},
		{"malformed-json", func(Entry) []byte { return []byte("{") }, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			node := newEntryCacheTestNode(t, []byte("original"))
			original := readEntryCacheTestEntry(t, node, 1)
			raw := test.mutate(original)
			writeEntryCacheTestRaw(t, node, 1, raw)
			node.mu.Lock()
			entry, found, err := node.entryOptionalLocked(1)
			node.mu.Unlock()
			if !found || (err == nil) != test.valid {
				t.Fatalf("current WAL ignored: found=%v entry=%+v err=%v", found, entry, err)
			}
			if test.valid {
				var expected Entry
				if err = json.Unmarshal(raw, &expected); err != nil {
					t.Fatal(err)
				}
				if entry.Term != expected.Term || !bytes.Equal(entry.Data, expected.Data) {
					t.Fatalf("stale decoded entry: got=%+v want=%+v", entry, expected)
				}
				if node.entryCache.count != 1 || !bytes.Equal(node.entryCache.entries[0].raw, raw) {
					t.Fatal("changed raw was not fully decoded and remembered")
				}
			} else if node.entryCache.count != 0 {
				t.Fatal("invalid replacement retained a successful cache entry")
			}
		})
	}
	t.Run("missing", func(t *testing.T) {
		node := newEntryCacheTestNode(t, []byte("removed"))
		readEntryCacheTestEntry(t, node, 1)
		writeEntryCacheTestRaw(t, node, 1, nil)
		node.mu.Lock()
		_, found, err := node.entryOptionalLocked(1)
		_, requiredErr := node.entryLocked(1)
		node.mu.Unlock()
		if err != nil || found || requiredErr == nil {
			t.Fatalf("cache resurrected missing entry: found=%v optional=%v required=%v", found, err, requiredErr)
		}
	})
	t.Run("closed", func(t *testing.T) {
		node := newEntryCacheTestNode(t, []byte("closed"))
		readEntryCacheTestEntry(t, node, 1)
		if err := node.Close(); err != nil {
			t.Fatal(err)
		}
		node.mu.Lock()
		_, found, err := node.entryOptionalLocked(1)
		node.mu.Unlock()
		if !errors.Is(err, bolt.ErrDatabaseNotOpen) || found {
			t.Fatalf("cache hid closed database: found=%v err=%v", found, err)
		}
	})
}

func TestWeightedRaftEntryCacheBounds(t *testing.T) {
	t.Run("count", func(t *testing.T) {
		payloads := make([][]byte, entryDecodeCacheEntries+1)
		for i := range payloads {
			payloads[i] = []byte(fmt.Sprintf("entry-%d", i))
		}
		node := newEntryCacheTestNode(t, payloads...)
		for index := uint64(1); index <= uint64(len(payloads)); index++ {
			readEntryCacheTestEntry(t, node, index)
		}
		if node.entryCache.count != entryDecodeCacheEntries || node.entryCache.entries[0].index != 2 {
			t.Fatalf("entry count not bounded: %+v", node.entryCache)
		}
		readEntryCacheTestEntry(t, node, 1)
		if node.entryCache.count != entryDecodeCacheEntries || node.entryCache.entries[0].index != 3 {
			t.Fatal("evicted entry did not miss and re-enter the bounded cache")
		}
	})
	t.Run("raw-plus-data-bytes", func(t *testing.T) {
		payload := bytes.Repeat([]byte("b"), 200<<10)
		node := newEntryCacheTestNode(t, payload, payload, payload)
		for index := uint64(1); index <= 3; index++ {
			readEntryCacheTestEntry(t, node, index)
		}
		if node.entryCache.count != 2 || node.entryCache.entries[0].index != 2 {
			t.Fatalf("combined raw/Data budget did not evict oldest: count=%d", node.entryCache.count)
		}
		actual := 0
		for _, entry := range node.entryCache.entries {
			actual += len(entry.raw) + len(entry.entry.Data)
		}
		if actual != node.entryCache.bytes || actual > entryDecodeCacheBytes {
			t.Fatalf("unaccounted payload: actual=%d accounting=%d limit=%d", actual, node.entryCache.bytes, entryDecodeCacheBytes)
		}
	})
	t.Run("legal-oversized-entry-bypasses", func(t *testing.T) {
		payload := bytes.Repeat([]byte("x"), 500<<10)
		node := newEntryCacheTestNode(t, payload, []byte("small"))
		readEntryCacheTestEntry(t, node, 2)
		for i := 0; i < 2; i++ {
			entry := readEntryCacheTestEntry(t, node, 1)
			if !bytes.Equal(entry.Data, payload) {
				t.Fatal("oversized legal entry changed")
			}
			entry.Data[0] = '!'
		}
		if node.entryCache.count != 1 || node.entryCache.entries[0].index != 2 {
			t.Fatal("oversized entry consumed cache budget or evicted a cacheable entry")
		}
	})
}

func TestWeightedRaftEntryCacheAppendConflictAndRejectedBatch(t *testing.T) {
	node := openSnapshotInstallAuditNode(t, snapshotInstallAuditConfig(t.TempDir(), true, newSnapshotTestFSM()), true)
	defer closeSnapshotInstallAuditNode(t, node)
	appendSnapshotInstallAuditEntries(t, node, "a", 1, 0, 0, 0,
		Entry{Index: 1, Term: 1, Kind: "command", Data: []byte("old-one")},
		Entry{Index: 2, Term: 1, Kind: "command", Data: []byte("old-two")})
	readEntryCacheTestEntry(t, node, 1)
	readEntryCacheTestEntry(t, node, 2)
	good := Entry{Index: 1, Term: 2, Kind: "command", Data: []byte("not-persisted")}
	good.Checksum = weightedEntryChecksum(good)
	bad := Entry{Index: 2, Term: 2, Kind: "command", Data: []byte("bad-final-checksum")}
	response, err := handleSnapshotInstallAuditRequest(t, node, "a", Request{
		Operation: "append", ClusterID: node.cfg.ClusterID, ConfigHash: node.Status().ConfigHash,
		NodeID: "a", Term: 2, Entries: []Entry{good, bad},
	})
	if err == nil || response.Success {
		t.Fatalf("invalid final entry accepted: %+v err=%v", response, err)
	}
	if entry := readEntryCacheTestEntry(t, node, 1); string(entry.Data) != "old-one" {
		t.Fatalf("rejected batch prewarmed or persisted entry: %+v", entry)
	}
	appendSnapshotInstallAuditEntries(t, node, "a", 2, 0, 0, 0,
		Entry{Index: 1, Term: 2, Kind: "command", Data: []byte("new-one")})
	if entry := readEntryCacheTestEntry(t, node, 1); entry.Term != 2 || string(entry.Data) != "new-one" {
		t.Fatalf("Append overwrite reused old entry: %+v", entry)
	}
	node.mu.Lock()
	_, found, err := node.entryOptionalLocked(2)
	node.mu.Unlock()
	if err != nil || found {
		t.Fatalf("Append truncation resurrected cached tail: found=%v err=%v", found, err)
	}
}

func TestWeightedRaftBatchDurableVerifierStopsAtFirstProposalMismatch(t *testing.T) {
	node := newEntryCacheTestNode(t, []byte("first"))
	node.mu.Lock()
	second := Entry{Index: 2, Term: 1, Kind: "command", Data: []byte("second")}
	second.Checksum = weightedEntryChecksum(second)
	third := Entry{Index: 3, Term: 1, Kind: "command", Data: []byte("third")}
	third.Checksum = weightedEntryChecksum(third)
	if err := node.persistLocked([]Entry{second, third}, 0); err != nil {
		node.mu.Unlock()
		t.Fatal(err)
	}
	node.mu.Unlock()
	if err := node.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(weightedLogBucket).Put(weightedKey(third.Index), []byte("{"))
	}); err != nil {
		t.Fatal(err)
	}
	second.Checksum = "proposal-mismatch"
	node.mu.Lock()
	matched, err := node.verifyEntriesRangeLocked([]Entry{second, third})
	fatal := node.fatal
	node.mu.Unlock()
	if err != nil || matched || fatal != nil {
		t.Fatalf("later corruption changed first proposal mismatch semantics: matched=%v err=%v fatal=%v", matched, err, fatal)
	}
}

func TestWeightedRaftEntryCacheSnapshotInstallRemovesWarmTail(t *testing.T) {
	node := openSnapshotInstallAuditNode(t, snapshotInstallAuditConfig(t.TempDir(), true, newSnapshotTestFSM()), true)
	defer closeSnapshotInstallAuditNode(t, node)
	appendSnapshotInstallAuditEntries(t, node, "a", 1, 0, 0, 0,
		Entry{Index: 1, Term: 1, Kind: "command", Data: []byte("prefix")},
		Entry{Index: 2, Term: 1, Kind: "command", Data: []byte("conflicting-snapshot-base")},
		Entry{Index: 3, Term: 1, Kind: "command", Data: []byte("conflicting-tail")})
	readEntryCacheTestEntry(t, node, 2)
	readEntryCacheTestEntry(t, node, 3)
	payload := snapshotInstallAuditPayload(t, 1, 2)
	response, err := handleSnapshotInstallAuditRequest(t, node, "a",
		snapshotInstallAuditRequest(node, "a", 2, 1, 2, 1, payload))
	if err != nil || !response.Success {
		t.Fatalf("install: %+v err=%v", response, err)
	}
	for _, index := range []uint64{2, 3} {
		node.mu.Lock()
		_, found, err := node.entryOptionalLocked(index)
		node.mu.Unlock()
		if err != nil || found {
			t.Fatalf("installed snapshot resurrected cached index %d: found=%v err=%v", index, found, err)
		}
	}
	appendSnapshotInstallAuditEntries(t, node, "a", 2, 2, 1, 3,
		Entry{Index: 3, Term: 2, Kind: "command", Data: []byte("new-tail")})
	if entry := readEntryCacheTestEntry(t, node, 3); entry.Term != 2 || string(entry.Data) != "new-tail" {
		t.Fatalf("snapshot tail replacement reused old cache: %+v", entry)
	}
}

func TestWeightedRaftEntryCacheCompactionRollbackAndDeletion(t *testing.T) {
	directory := t.TempDir()
	machine := &weightedTestMachine{data: map[uint64]string{}}
	node := openCompactionNode(t, directory, machine, true)
	weightedPropose(t, node, "prefix")
	snapshot := createCompactionSnapshot(t, node, machine)
	weightedPropose(t, node, "tail")
	closeCompactionNode(t, node)
	node = openCompactionNode(t, directory, &weightedTestMachine{data: map[uint64]string{}}, false)
	defer closeCompactionNode(t, node)
	before := readEntryCacheTestEntry(t, node, snapshot.LastIncludedIndex)
	injected := errors.New("rollback deletion after warming cache")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err := node.compactWAL(ctx, func() error { return injected })
	cancel()
	if !errors.Is(err, injected) {
		t.Fatalf("transaction rollback: %v", err)
	}
	after := readEntryCacheTestEntry(t, node, snapshot.LastIncludedIndex)
	if after.Checksum != before.Checksum || !bytes.Equal(after.Data, before.Data) {
		t.Fatal("rolled-back transaction changed cached or durable entry")
	}
	ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
	err = node.CompactWAL(ctx)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	node.mu.Lock()
	_, found, err := node.entryOptionalLocked(snapshot.LastIncludedIndex)
	node.mu.Unlock()
	if err != nil || found {
		t.Fatalf("compacted prefix resurrected: found=%v err=%v", found, err)
	}
	if entry := readEntryCacheTestEntry(t, node, snapshot.LastIncludedIndex+1); string(entry.Data) != "tail" {
		t.Fatalf("compaction lost retained tail: %+v", entry)
	}
}

func TestWeightedRaftEntryCacheReopenValidatesWAL(t *testing.T) {
	node := newEntryCacheTestNode(t, []byte("durable"))
	readEntryCacheTestEntry(t, node, 1)
	cfg := node.cfg
	cfg.Bootstrap = false
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := reopened.Close(); err != nil {
			t.Error(err)
		}
	})
	if reopened.entryCache.count != 0 {
		t.Fatal("cache crossed process lifetime")
	}
	if entry := readEntryCacheTestEntry(t, reopened, 1); string(entry.Data) != "durable" {
		t.Fatalf("reopened entry changed: %+v", entry)
	}
	if err = reopened.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(filepath.Join(cfg.Directory, "weighted-raft.db"), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(weightedLogBucket).Put(weightedKey(1), []byte("{broken"))
	})
	closeErr := db.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("corrupt closed WAL: update=%v close=%v", err, closeErr)
	}
	invalid, err := Open(cfg)
	if err == nil {
		_ = invalid.Close()
		t.Fatal("Open skipped durable WAL validation after a warm previous lifetime")
	}
}
