package server

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

const (
	reverseCLIStateBucket   = "authority-state-v1"
	reverseCLIEntriesBucket = "authority-entries-v1"
	reverseCLIStateKey      = "state"
)

func reverseCLISequenceKey(sequence uint64) []byte {
	var key [8]byte
	binary.BigEndian.PutUint64(key[:], sequence)
	return key[:]
}

func reverseCLIEntryHash(entry authority.Entry) string {
	entry.Hash = ""
	entry.Decision = ""
	body, _ := json.Marshal(entry)
	sum := xxh3.Hash128(body).Bytes()
	return hex.EncodeToString(sum[:])
}

func writeReverseCLISource(t *testing.T, path string) {
	t.Helper()
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	previous := ""
	entries := make([]authority.Entry, 0, 3)
	for sequence := uint64(1); sequence <= 3; sequence++ {
		entry := authority.Entry{
			Sequence: sequence, Epoch: 4, Incarnation: "hashicorp-source", Domain: "namespace",
			Previous: previous, Payload: []byte(fmt.Sprintf("payload-%d", sequence)), Decision: "commit",
		}
		entry.Hash = reverseCLIEntryHash(entry)
		previous = entry.Hash
		entries = append(entries, entry)
	}
	status := authority.Status{
		Version: authority.Version, ClusterID: "reverse-cli-cluster", NodeID: "hashicorp-a",
		PeerNodeID: "raft:hashicorp-a", Incarnation: "hashicorp-source", Epoch: 4,
		Role: authority.Follower, Last: 3, Committed: 3, Applied: 3, HeadHash: previous,
		Consensus: string(authority.EngineHashiCorpRaft), DomainApplied: map[string]uint64{"namespace": 3},
	}
	body, err := json.Marshal(status)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		state, err := tx.CreateBucket([]byte(reverseCLIStateBucket))
		if err != nil {
			return err
		}
		if err := state.Put([]byte(reverseCLIStateKey), body); err != nil {
			return err
		}
		journal, err := tx.CreateBucket([]byte(reverseCLIEntriesBucket))
		if err != nil {
			return err
		}
		for _, entry := range entries {
			raw, err := json.Marshal(entry)
			if err != nil {
				return err
			}
			if err := journal.Put(reverseCLISequenceKey(entry.Sequence), raw); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		err = db.Sync()
	}
	err = errors.Join(err, db.Close())
	if err != nil {
		t.Fatal(err)
	}
}

func TestMigrationAuthorityReverseCLIPrepareAndRollback(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "hashicorp", "authority.db")
	if err := os.MkdirAll(filepath.Dir(source), 0700); err != nil {
		t.Fatal(err)
	}
	writeReverseCLISource(t, source)
	destination := filepath.Join(root, "weighted-genesis")
	quarantine := filepath.Join(root, "weighted-quarantine")
	prepare := &migrationAuthorityReverseCommand{
		action: "prepare", source: source, destination: destination,
		clusterID: "reverse-cli-cluster", nodeID: "reverse-a", peerNodeID: "raft:reverse-a",
		incarnation: "reverse-generation", epoch: 9, raftClusterID: "reverse-raft",
		members: "reverse-c:1:20,reverse-a:1:100,reverse-b:1:30",
	}
	var output bytes.Buffer
	if err := prepare.run(&output); err != nil {
		t.Fatal(err)
	}
	var prepared migrationAuthorityReverseResult
	if err := json.Unmarshal(output.Bytes(), &prepared); err != nil {
		t.Fatal(err)
	}
	if prepared.Action != "prepare" || prepared.Mode != "hashicorp-to-weighted-reverse-genesis" ||
		!prepared.WALConverted || prepared.NativeCopied || prepared.ServingStarted ||
		prepared.ManifestSHA256 == "" || prepared.Manifest.Digest != prepared.ManifestSHA256 ||
		prepared.Manifest.Cut.Applied != 3 || prepared.Manifest.Destination.NodeID != "reverse-a" {
		t.Fatalf("unexpected prepare result: %+v", prepared)
	}
	if len(prepared.Manifest.Destination.Members) != 3 ||
		prepared.Manifest.Destination.Members[0].ID != "reverse-a" ||
		prepared.Manifest.Destination.Members[1].ID != "reverse-b" ||
		prepared.Manifest.Destination.Members[2].ID != "reverse-c" {
		t.Fatalf("unexpected normalized members: %+v", prepared.Manifest.Destination.Members)
	}
	if _, err := os.Stat(filepath.Join(destination, "authority.db")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(destination, "namespace.db")); !os.IsNotExist(err) {
		t.Fatalf("reverse prepare copied a native database: %v", err)
	}

	rollback := &migrationAuthorityReverseCommand{action: "rollback", destination: destination, quarantine: quarantine}
	output.Reset()
	if err := rollback.run(&output); err != nil {
		t.Fatal(err)
	}
	var rolled migrationAuthorityReverseResult
	if err := json.Unmarshal(output.Bytes(), &rolled); err != nil {
		t.Fatal(err)
	}
	if rolled.Action != "rollback" || !rolled.Quarantined || rolled.ManifestSHA256 != prepared.ManifestSHA256 {
		t.Fatalf("unexpected rollback result: %+v", rolled)
	}
	if _, err := os.Lstat(destination); !os.IsNotExist(err) {
		t.Fatalf("destination remains after rollback: %v", err)
	}
	if _, err := os.Stat(filepath.Join(quarantine, "authority.db")); err != nil {
		t.Fatalf("quarantine lost authority database: %v", err)
	}
	output.Reset()
	if err := rollback.run(&output); err == nil {
		t.Fatal("repeated rollback succeeded")
	}
	if _, err := os.Stat(filepath.Join(quarantine, "authority.db")); err != nil {
		t.Fatalf("repeated rollback changed quarantine: %v", err)
	}
}

func TestMigrationAuthorityReverseCLIParsesStrictLifecycle(t *testing.T) {
	root := t.TempDir()
	var command Command
	args := []string{
		"migration-authority-reverse", "prepare", "--config=",
		"--source", filepath.Join(root, "authority.db"), "--destination", filepath.Join(root, "destination"),
		"--node-id", "reverse-a", "--peer-node-id", "raft:reverse-a", "--incarnation", "reverse-generation",
		"--epoch", "9", "--raft-cluster-id", "reverse-raft", "--members", "reverse-a:1:100",
	}
	if err := command.Init(args...); err != nil {
		t.Fatal(err)
	}
	if command.migrationAuthorityReverse == nil || command.migrationAuthorityReverse.action != "prepare" {
		t.Fatalf("unexpected command: %+v", command.migrationAuthorityReverse)
	}
	if err := command.Init("migration-authority-reverse", "prepare", "--config=", "--source", filepath.Join(root, "authority.db")); err == nil {
		t.Fatal("prepare accepted missing destination identity")
	}
	if err := command.Init(append(args, "--quarantine", filepath.Join(root, "quarantine"))...); err == nil {
		t.Fatal("prepare accepted rollback-only quarantine")
	}
	if err := command.Init("migration-authority-reverse", "rollback", "--config=", "--destination", filepath.Join(root, "destination"), "--quarantine", filepath.Join(root, "quarantine"), "--epoch", "9"); err == nil {
		t.Fatal("rollback accepted prepare-only epoch")
	}
	if _, err := parseMigrationAuthorityReverseMembers("only-id"); err == nil {
		t.Fatal("malformed member accepted")
	}
	if members, err := parseMigrationAuthorityReverseMembers("a:2:100,b:1:20"); err != nil || len(members) != 2 || members[0].Weight != 2 || members[1].Priority != 20 {
		t.Fatalf("members=%+v err=%v", members, err)
	}
}
