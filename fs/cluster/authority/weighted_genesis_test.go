package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

func genesisJournal(t *testing.T, pending bool) ([]byte, []Entry) {
	t.Helper()
	a, err := Open(Config{Directory: t.TempDir(), ClusterID: "application", NodeID: "old-a", PeerNodeID: "old-b", Epoch: 8, Incarnation: "restored-generation", Role: Leader, Weighted: true, Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err = a.Register("namespace", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	var entries []Entry
	for i := uint64(1); i <= 7; i++ {
		e := Entry{Sequence: i, Epoch: 7, Incarnation: "original-generation", Domain: "namespace", Previous: a.Status().HeadHash, Payload: bytes.Repeat([]byte{byte(i)}, 128)}
		e.Hash = entryHash(e)
		if err = a.storeEntry(e); err != nil {
			t.Fatal(err)
		}
		if pending && i == 7 {
			break
		}
		e.Decision = "commit"
		if i == 3 {
			e.Decision = "abort"
		}
		if err = a.storeEntry(e); err == nil {
			err = a.applyEntry(context.Background(), e)
		}
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, e)
	}
	var image bytes.Buffer
	if err = a.Export(&image); err != nil {
		t.Fatal(err)
	}
	return image.Bytes(), entries
}

func TestWeightedGenesisPreservesFullCommittedAndAbortedChain(t *testing.T) {
	image, expected := genesisJournal(t, false)
	var replicaEntries []Entry
	for _, id := range []string{"a", "b"} {
		cfg := raft.Config{Directory: t.TempDir(), ClusterID: "new-group", NodeID: id, Members: []raft.Member{{ID: "a", Weight: 1, Priority: 100}, {ID: "b", Weight: 1, Priority: 80}}, MaxBatchEntries: 2, MaxBatchBytes: 1024}
		if err := InitializeWeightedRaftFromAuthority(cfg, bytes.NewReader(image)); err != nil {
			t.Fatal(err)
		}
		var actual []Entry
		cfg.Apply = func(_ context.Context, index, term uint64, data []byte) error {
			var command Entry
			if err := json.Unmarshal(data, &command); err != nil {
				return err
			}
			if index != uint64(len(actual)+1) || term != 1 {
				return errors.New("genesis changed command index or term")
			}
			actual = append(actual, command)
			return nil
		}
		cfg.Call = func(context.Context, string, raft.Request) (raft.Response, error) {
			return raft.Response{}, errors.New("offline")
		}
		n, err := raft.Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		status := n.Status()
		if status.Term != 1 || status.Commit != uint64(len(expected)) || status.Last != status.Commit || status.Applied != 0 || status.Ready || !status.VotingReady {
			t.Fatal("offline genesis has incorrect hard state", status)
		}
		if err = n.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		want := append([]Entry(nil), expected...)
		for i := range want {
			if want[i].Decision == "commit" {
				want[i].Decision = ""
			}
		}
		if !reflect.DeepEqual(actual, want) {
			t.Fatal("genesis changed application sequence, decision or hash link")
		}
		if replicaEntries != nil && !reflect.DeepEqual(replicaEntries, actual) {
			t.Fatal("members provisioned different committed commands")
		}
		replicaEntries = actual
		if err = n.Close(); err != nil {
			t.Fatal(err)
		}
		if err = InitializeWeightedRaftFromAuthority(cfg, bytes.NewReader(image)); !errors.Is(err, os.ErrExist) {
			t.Fatal("existing voter image overwritten", err)
		}
	}
}

func TestWeightedGenesisRejectsIncompleteCorruptAndOversizedWithoutPublishing(t *testing.T) {
	valid, _ := genesisJournal(t, false)
	pending, _ := genesisJournal(t, true)
	corrupt := append([]byte(nil), valid...)
	path := filepath.Join(t.TempDir(), "corrupt.db")
	if err := os.WriteFile(path, corrupt, 0600); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Update(func(tx *bolt.Tx) error {
		var e Entry
		if err := json.Unmarshal(tx.Bucket(entriesBucket).Get(seqKey(2)), &e); err != nil {
			return err
		}
		e.Payload = []byte("corrupt")
		body, err := json.Marshal(e)
		if err != nil {
			return err
		}
		return tx.Bucket(entriesBucket).Put(seqKey(2), body)
	}); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	corrupt, _ = os.ReadFile(path)
	for _, testcase := range []struct {
		name  string
		image []byte
		max   int
	}{{"pending", pending, 0}, {"corrupt", corrupt, 0}, {"empty", nil, 0}, {"entry-limit", valid, 64}} {
		t.Run(testcase.name, func(t *testing.T) {
			directory := filepath.Join(t.TempDir(), "unpublished")
			cfg := raft.Config{Directory: directory, ClusterID: "new-group", NodeID: "a", MaxEntryBytes: testcase.max}
			if err := InitializeWeightedRaftFromAuthority(cfg, bytes.NewReader(testcase.image)); err == nil {
				t.Fatal("invalid authority accepted")
			}
			if _, err := os.Stat(filepath.Join(directory, "weighted-raft.db")); !os.IsNotExist(err) {
				t.Fatal("failed genesis published initial voting state", err)
			}
		})
	}
}

func TestWeightedGenesisReplayPreservesAbortWithoutNativeApply(t *testing.T) {
	image, _ := genesisJournal(t, false)
	directory := t.TempDir()
	cfg := raft.Config{Directory: filepath.Join(directory, "raft"), ClusterID: "new-group", NodeID: "a"}
	if err := InitializeWeightedRaftFromAuthority(cfg, bytes.NewReader(image)); err != nil {
		t.Fatal(err)
	}
	a, err := Open(Config{Directory: directory, ClusterID: "application", NodeID: "a", PeerNodeID: "raft:new-group", Epoch: 8, Incarnation: "restored-generation", Role: Follower, Weighted: true})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	var marker atomic.Uint64
	var applied []uint64
	if err = a.Register("namespace", func(_ context.Context, seq uint64, _ []byte) error {
		applied = append(applied, seq)
		marker.Store(seq)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = a.RegisterWatermark("namespace", func(context.Context) (uint64, error) { return marker.Load(), nil }); err != nil {
		t.Fatal(err)
	}
	if err = a.StartWeightedRaft(context.Background(), cfg, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	for {
		if err = a.Check(ctx); err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("restored authority did not activate", a.Status())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !reflect.DeepEqual(applied, []uint64{1, 2, 4, 5, 6, 7}) || a.Status().Applied != 7 || a.Status().DomainApplied["namespace"] != 7 {
		t.Fatal("aborted history was applied to native state or broke watermarks", applied, a.Status())
	}
}
