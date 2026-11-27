package raft

import (
	"testing"

	bolt "go.etcd.io/bbolt"
)

func TestPersistStateTailFastPathKeepsTailAndHardStateIntegrityCheck(t *testing.T) {
	node := newEntryCacheTestNode(t, []byte("first"))

	node.mu.Lock()
	entry := Entry{Index: 2, Term: 1, Kind: "command", Data: []byte("second")}
	entry.Checksum = weightedEntryChecksum(entry)
	if err := node.persistLocked([]Entry{entry}, 0); err != nil {
		node.mu.Unlock()
		t.Fatal(err)
	}
	if node.last != entry.Index || node.lastTerm != entry.Term {
		node.mu.Unlock()
		t.Fatalf("contiguous suffix did not publish tail: last=%d/%d want=%d/%d", node.last, node.lastTerm, entry.Index, entry.Term)
	}

	// Hard-state-only persistence must retain the existing fail-closed tail
	// verification; otherwise a damaged WAL could remain usable until a later
	// entry read happens to touch the corrupted value.
	err := node.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(weightedLogBucket).Put(weightedKey(entry.Index), []byte("{"))
	})
	if err != nil {
		node.mu.Unlock()
		t.Fatal(err)
	}
	node.state.Term++
	err = node.persistLocked(nil, 0)
	fatal := node.fatal
	ready := node.ready
	node.mu.Unlock()
	if err == nil || fatal == nil || ready {
		t.Fatalf("hard-state persistence accepted damaged tail: err=%v fatal=%v ready=%v", err, fatal, ready)
	}
}
