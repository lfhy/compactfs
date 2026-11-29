package raft

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func durableConfigFixture(t *testing.T) (string, Config) {
	t.Helper()
	directory := t.TempDir()
	cfg := Config{
		Directory: directory, ClusterID: "durable-config-cluster", NodeID: "node-a",
		Members: []Member{{ID: "node-a", Weight: 2, Priority: 10}, {ID: "node-b", Weight: 1, Priority: 1}},
	}
	if err := Initialize(cfg); err != nil {
		t.Fatal(err)
	}
	return directory, cfg
}

func TestInspectDurableConfigReadOnlyAndHash(t *testing.T) {
	directory, cfg := durableConfigFixture(t)
	got, err := InspectDurableConfig(directory)
	if err != nil {
		t.Fatal(err)
	}
	if got.ClusterID != cfg.ClusterID || got.NodeID != cfg.NodeID || got.ConfigHash != ConfigHashForMembers(cfg.ClusterID, cfg.Members) {
		t.Fatalf("durable identity=%+v", got)
	}
	if err := ValidateConfigHash(cfg.ClusterID, cfg.Members, got.ConfigHash); err != nil {
		t.Fatal(err)
	}
	if err := ValidateConfigHash(cfg.ClusterID, []Member{{ID: "node-a", Weight: 1, Priority: 10}}, got.ConfigHash); err == nil {
		t.Fatal("different membership accepted")
	}
	if _, err := os.Stat(filepath.Join(directory, "weighted-raft.db")); err != nil {
		t.Fatal(err)
	}
}

func TestInspectDurableConfigRejectsNonCanonicalAndBadChecksum(t *testing.T) {
	directory, _ := durableConfigFixture(t)
	path := filepath.Join(directory, "weighted-raft.db")
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(weightedStateBucket)
		raw := append([]byte(nil), bucket.Get([]byte("hard"))...)
		var state weightedHardState
		if err := json.Unmarshal(raw, &state); err != nil {
			return err
		}
		state.ConfigHash = ConfigHashForMembers(state.ClusterID, []Member{{ID: state.NodeID, Weight: 1, Priority: 1}})
		changed, err := json.Marshal(state)
		if err != nil {
			return err
		}
		return bucket.Put([]byte("hard"), changed)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectDurableConfig(directory); err == nil {
		t.Fatal("bad hard-state checksum accepted")
	}

	directory, _ = durableConfigFixture(t)
	path = filepath.Join(directory, "weighted-raft.db")
	db, err = bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(weightedStateBucket)
		raw := append([]byte(nil), bucket.Get([]byte("hard"))...)
		return bucket.Put([]byte("hard"), append([]byte(" "), raw...))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectDurableConfig(directory); err == nil {
		t.Fatal("non-canonical hard state accepted")
	}
}

func TestInspectDurableConfigRejectsMissingHardStateBucket(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "weighted-raft.db")
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectDurableConfig(directory); err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing bucket error=%v", err)
	}
}
