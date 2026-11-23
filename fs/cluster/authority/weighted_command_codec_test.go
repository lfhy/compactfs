package authority_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

func TestWeightedAuthorityTransactionKeepsLegacyRaftCommandBytes(t *testing.T) {
	f := newWeightedAuthorityCluster(t, true)
	leader := f.leader("a", "b", "c")
	payload, err := json.Marshal(map[string]any{"version": 1, "key": "codec/bytes", "delete": true, "identity": "weighted-shared-backend"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	result, err := leader.authority.Commit(ctx, "placement", payload)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	id := leader.authority.Status().NodeID
	f.stop(id)

	db, err := bolt.Open(filepath.Join(f.root, id, "authority", "raft", "weighted-raft.db"), 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var command []byte
	var entry cm.Entry
	err = db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte("weighted-raft-log-v1"))
		if bucket == nil {
			return errors.New("weighted Raft command bucket is missing")
		}
		return bucket.ForEach(func(_, value []byte) error {
			var wire raft.Entry
			if err := json.Unmarshal(value, &wire); err != nil {
				return err
			}
			if wire.Kind != "command" {
				return nil
			}
			var candidate cm.Entry
			if err := json.Unmarshal(wire.Data, &candidate); err != nil {
				return err
			}
			if candidate.Sequence != result.Sequence {
				return nil
			}
			command = append([]byte(nil), wire.Data...)
			entry = candidate
			return nil
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(command) == 0 {
		t.Fatal("committed weighted command was not found in the Raft WAL")
	}
	if !bytes.Equal(entry.Payload, payload) {
		t.Fatalf("Raft command payload=%s, want %s", entry.Payload, payload)
	}
	if entry.Sequence != result.Sequence || entry.Epoch != result.Epoch || entry.Incarnation != result.Incarnation {
		t.Fatalf("Raft command identity: %+v result=%+v", entry, result)
	}
	legacy, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(command, legacy) {
		t.Fatalf("weighted transaction changed legacy bytes\n got=%s\nwant=%s", command, legacy)
	}
	if bytes.Contains(command, []byte(`"format"`)) || bytes.Contains(command, []byte(`"version":1,"entry"`)) {
		t.Fatalf("weighted transaction emitted the versioned envelope: %s", command)
	}
	if _, err := cm.DecodeCommand(command, 1<<20); err != nil {
		t.Fatalf("legacy weighted command is not backward-decodable: %v", err)
	}
}
