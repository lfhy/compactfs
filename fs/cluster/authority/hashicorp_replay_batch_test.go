package authority

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	bolt "go.etcd.io/bbolt"
)

func openReplayBatchFixture(t *testing.T, count int) *Authority {
	t.Helper()
	a, err := Open(Config{
		Directory: filepath.Join(t.TempDir(), "authority"), ClusterID: "replay-batch-cluster",
		NodeID: "node", PeerNodeID: "peer", Incarnation: "incarnation", Epoch: 1,
		Role: Leader, Engine: EnginePairedAuthority, EngineVersion: EngineVersionV1,
	})
	if err != nil {
		t.Fatal(err)
	}
	err = a.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(entriesBucket)
		for sequence := 1; sequence <= count; sequence++ {
			entry := Entry{Sequence: uint64(sequence), Epoch: 1, Incarnation: "incarnation", Domain: "domain", Decision: "commit", Payload: []byte(fmt.Sprintf("payload-%d", sequence))}
			entry.Hash = entryHash(entry)
			raw, err := json.Marshal(entry)
			if err != nil {
				return err
			}
			if err := bucket.Put(seqKey(entry.Sequence), raw); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	return a
}

func TestGetEntryBatchReadsContiguousBoundedWindows(t *testing.T) {
	a := openReplayBatchFixture(t, 300)
	defer a.Close()
	first, err := a.getEntryBatch(1, 300)
	if err != nil {
		t.Fatal(err)
	}
	if len(first) == 0 || len(first) >= 300 {
		t.Fatalf("first replay window length=%d, want a bounded partial window", len(first))
	}
	for i, entry := range first {
		if entry.Sequence != uint64(i+1) {
			t.Fatalf("first window entry[%d]=%d, want %d", i, entry.Sequence, i+1)
		}
	}
	sequence := first[len(first)-1].Sequence + 1
	read := len(first)
	for sequence <= 300 {
		window, err := a.getEntryBatch(sequence, 300)
		if err != nil {
			t.Fatal(err)
		}
		for i, entry := range window {
			want := sequence + uint64(i)
			if entry.Sequence != want {
				t.Fatalf("window entry=%d, want %d", entry.Sequence, want)
			}
		}
		read += len(window)
		sequence = window[len(window)-1].Sequence + 1
	}
	if read != 300 {
		t.Fatalf("replay read %d entries, want 300", read)
	}
}

func TestGetEntryBatchFailsClosedOnMissingOrCorruptEntry(t *testing.T) {
	t.Run("missing", func(t *testing.T) {
		a := openReplayBatchFixture(t, 32)
		defer a.Close()
		if err := a.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(entriesBucket).Delete(seqKey(17)) }); err != nil {
			t.Fatal(err)
		}
		if _, err := a.getEntryBatch(1, 32); !errors.Is(err, ErrSequence) {
			t.Fatalf("missing entry error=%v, want ErrSequence", err)
		}
	})
	t.Run("corrupt", func(t *testing.T) {
		a := openReplayBatchFixture(t, 32)
		defer a.Close()
		if err := a.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(entriesBucket).Put(seqKey(17), []byte("{")) }); err != nil {
			t.Fatal(err)
		}
		if _, err := a.getEntryBatch(1, 32); err == nil {
			t.Fatal("corrupt entry unexpectedly decoded")
		}
	})
}
