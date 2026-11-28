package raft

import (
	"encoding/json"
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

func TestPersistStateTailFastPathRejectsValidJSONCorruption(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*bolt.Tx, Entry) error
	}{
		{
			name: "checksum",
			mutate: func(tx *bolt.Tx, entry Entry) error {
				entry.Checksum = "00000000000000000000000000000000"
				body, err := json.Marshal(entry)
				if err != nil {
					return err
				}
				return tx.Bucket(weightedLogBucket).Put(weightedKey(entry.Index), body)
			},
		},
		{
			name: "key-index",
			mutate: func(tx *bolt.Tx, entry Entry) error {
				entry.Index++
				entry.Checksum = weightedEntryChecksum(entry)
				body, err := json.Marshal(entry)
				if err != nil {
					return err
				}
				return tx.Bucket(weightedLogBucket).Put(weightedKey(2), body)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			node := newEntryCacheTestNode(t, []byte("first"))
			defer node.Close()
			node.mu.Lock()
			entry := Entry{Index: 2, Term: 1, Kind: "command", Data: []byte("second")}
			entry.Checksum = weightedEntryChecksum(entry)
			if err := node.persistLocked([]Entry{entry}, 0); err != nil {
				node.mu.Unlock()
				t.Fatal(err)
			}
			node.mu.Unlock()
			if err := node.db.Update(func(tx *bolt.Tx) error { return test.mutate(tx, entry) }); err != nil {
				t.Fatal(err)
			}
			node.mu.Lock()
			beforeTerm := node.state.Term
			node.state.Term++
			err := node.persistLocked(nil, 0)
			fatal, ready := node.fatal, node.ready
			node.mu.Unlock()
			if err == nil || fatal == nil || ready {
				t.Fatalf("accepted valid JSON WAL corruption: err=%v fatal=%v ready=%v", err, fatal, ready)
			}
			var disk weightedHardState
			if err := node.db.View(func(tx *bolt.Tx) error {
				return json.Unmarshal(tx.Bucket(weightedStateBucket).Get([]byte("hard")), &disk)
			}); err != nil {
				t.Fatal(err)
			}
			if disk.Term != beforeTerm {
				t.Fatalf("hard state changed across rolled-back tail validation: got=%d want=%d", disk.Term, beforeTerm)
			}
		})
	}
}

func TestAdvanceCommitRangeReadFailsClosedOnCorruptTail(t *testing.T) {
	node := newEntryCacheTestNode(t, []byte("tail"))
	if err := node.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(weightedLogBucket).Put(weightedKey(node.last), []byte("corrupt"))
	}); err != nil {
		t.Fatal(err)
	}
	node.mu.Lock()
	node.role = "leader"
	node.peerVoting[node.cfg.NodeID] = true
	node.match[node.cfg.NodeID] = node.last
	node.advanceCommitLocked()
	fatal, ready, commit := node.fatal, node.ready, node.state.Commit
	node.mu.Unlock()
	if fatal == nil || ready || commit != 0 {
		t.Fatalf("corrupt commit probe did not fail closed: fatal=%v ready=%v commit=%d", fatal, ready, commit)
	}
}
