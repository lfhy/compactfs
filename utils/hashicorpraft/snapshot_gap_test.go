//go:build linux

package hashicorpraft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"hash/crc64"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	hclog "github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
	bolt "go.etcd.io/bbolt"
)

type gapState struct {
	mu       sync.Mutex
	commands []string
	restores int
	cut      uint64
}

func (s *gapState) hooks() Hooks {
	return Hooks{
		Apply: func(_ context.Context, log *raft.Log) any {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.commands = append(s.commands, string(log.Data))
			return nil
		},
		Capture: func(context.Context) ([]byte, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			return json.Marshal(s.commands)
		},
		Restore: func(_ context.Context, meta SnapshotMeta, raw []byte) error {
			var commands []string
			if err := json.Unmarshal(raw, &commands); err != nil {
				return err
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			s.commands = commands
			s.restores++
			s.cut = meta.AppliedIndex
			return nil
		},
	}
}

func waitGapLeader(t *testing.T, node *Node) {
	t.Helper()
	until := time.Now().Add(5 * time.Second)
	for node.Status().State != "Leader" {
		if time.Now().After(until) {
			t.Fatalf("no leader: %+v", node.Status())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type gapFixture struct {
	opts     Options
	identity Identity
	meta     *raft.SnapshotMeta
	raw      []byte
	files    *raft.FileSnapshotStore
}

// Produce a real committed snapshot and a later committed command, then model
// upstream InstallSnapshot's legal retained-old-tail + covered gap + new tail.
// Only this test's owned stopped store is modified.
func makeGapFixture(t *testing.T) gapFixture {
	t.Helper()
	dir := t.TempDir()
	if os.Getenv("CPFS_KEEP_SNAPSHOT_GAP") == "1" {
		var err error
		dir, err = os.MkdirTemp("", "snapshot-gap-")
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("retained stopped fixture: %s", dir)
	}
	opts := bootstrapTestOptions(dir, testTCPAddr(t))
	opts.RetainSnapshots = 2
	state := &gapState{}
	node, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	if err := node.Start(t.Context(), state.hooks()); err != nil {
		t.Fatal(err)
	}
	waitGapLeader(t, node)
	for _, body := range []string{"one", "two", "three"} {
		if _, err := node.Propose(t.Context(), []byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := node.Snapshot(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := node.Propose(t.Context(), []byte("tail")); err != nil {
		t.Fatal(err)
	}
	identity := node.Identity()
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	files, err := raft.NewFileSnapshotStoreWithLogger(filepath.Join(dir, snapshotsDirName), 2, hclog.NewNullLogger())
	if err != nil {
		t.Fatal(err)
	}
	list, err := files.List()
	if err != nil || len(list) != 1 {
		t.Fatalf("snapshots=%v err=%v", list, err)
	}
	meta, reader, err := files.Open(list[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	raw, readErr := io.ReadAll(reader)
	if err := errors.Join(readErr, reader.Close()); err != nil {
		t.Fatal(err)
	}
	store, err := raftstore.Open(filepath.Join(dir, storeFileName))
	if err != nil {
		t.Fatal(err)
	}
	last, err := store.LastIndex()
	if err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if meta.Index < 3 || last <= meta.Index {
		_ = store.Close()
		t.Fatalf("cut=%d last=%d", meta.Index, last)
	}
	if err := store.DeleteRange(2, meta.Index+1); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("retained configuration=1 snapshot=%d covered missing=[2,%d] later tail=%d", meta.Index, meta.Index, last)
	return gapFixture{opts: opts, identity: identity, meta: meta, raw: raw, files: files}
}

func requireGapRecovery(t *testing.T, f gapFixture) {
	t.Helper()
	identityBefore, err := os.ReadFile(filepath.Join(f.opts.Dir, identityFile))
	if err != nil {
		t.Fatal(err)
	}
	markerBefore, err := os.ReadFile(filepath.Join(f.opts.Dir, bootstrapStateFile))
	if err != nil {
		t.Fatal(err)
	}
	recovered := &gapState{}
	node, err := Open(f.opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = node.Close() }()
	if err := node.Start(t.Context(), recovered.hooks()); err != nil {
		t.Fatalf("Start rejected a gap wholly covered by a valid durable snapshot: %v", err)
	}
	waitGapLeader(t, node)
	if _, err := node.Propose(t.Context(), []byte("after-restart")); err != nil {
		t.Fatal(err)
	}
	recovered.mu.Lock()
	defer recovered.mu.Unlock()
	want := []string{"one", "two", "three", "tail", "after-restart"}
	if !reflect.DeepEqual(recovered.commands, want) || recovered.restores != 1 || recovered.cut != f.meta.Index {
		t.Fatalf("recovery commands=%v restores=%d cut=%d want=%v cut=%d", recovered.commands, recovered.restores, recovered.cut, want, f.meta.Index)
	}
	for name, before := range map[string][]byte{identityFile: identityBefore, bootstrapStateFile: markerBefore} {
		after, err := os.ReadFile(filepath.Join(f.opts.Dir, name))
		if err != nil || !bytes.Equal(after, before) {
			t.Fatalf("%s changed: err=%v", name, err)
		}
	}
}

func TestStartAcceptsValidatedSnapshotCoveredLogGap(t *testing.T) {
	requireGapRecovery(t, makeGapFixture(t))
}

func editGapSnapshot(t *testing.T, f gapFixture, raw []byte, updateCRC bool, editMeta func(map[string]json.RawMessage)) {
	t.Helper()
	root := filepath.Join(f.opts.Dir, snapshotsDirName, "snapshots", f.meta.ID)
	metaPath := filepath.Join(root, "meta.json")
	metaBytes, err := os.ReadFile(metaPath)
	if err != nil {
		t.Fatal(err)
	}
	var metadata map[string]json.RawMessage
	if err := json.Unmarshal(metaBytes, &metadata); err != nil {
		t.Fatal(err)
	}
	if updateCRC {
		hash := crc64.New(crc64.MakeTable(crc64.ECMA))
		_, _ = hash.Write(raw)
		metadata["CRC"], err = json.Marshal(hash.Sum(nil))
		if err != nil {
			t.Fatal(err)
		}
		metadata["Size"], err = json.Marshal(int64(len(raw)))
		if err != nil {
			t.Fatal(err)
		}
	}
	if editMeta != nil {
		editMeta(metadata)
	}
	metaBytes, err = json.Marshal(metadata)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "state.bin"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, metaBytes, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestStartRejectsUncoveredOrUntrustedSnapshotLogGap(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*testing.T, gapFixture)
	}{
		{"missing-snapshot", func(t *testing.T, f gapFixture) {
			from := filepath.Join(f.opts.Dir, snapshotsDirName, "snapshots", f.meta.ID)
			if err := os.Rename(from, filepath.Join(f.opts.Dir, "retained-missing-snapshot")); err != nil {
				t.Fatal(err)
			}
		}},
		{"invalid-identity", func(t *testing.T, f gapFixture) {
			meta, payload, err := decodeSnapshot(bytes.NewReader(f.raw), 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			meta.GroupID = "foreign-group"
			raw, err := encodeSnapshot(meta, payload)
			if err != nil {
				t.Fatal(err)
			}
			editGapSnapshot(t, f, raw, true, nil)
		}},
		{"invalid-file-crc", func(t *testing.T, f gapFixture) {
			raw := bytes.Clone(f.raw)
			raw[len(raw)-1] ^= 1
			editGapSnapshot(t, f, raw, false, nil)
		}},
		{"invalid-payload-checksum-with-valid-crc", func(t *testing.T, f gapFixture) {
			raw := bytes.Clone(f.raw)
			raw[len(raw)-1] ^= 1
			editGapSnapshot(t, f, raw, true, nil)
		}},
		{"invalid-static-configuration", func(t *testing.T, f gapFixture) {
			editGapSnapshot(t, f, f.raw, false, func(metadata map[string]json.RawMessage) {
				cfg := raftConfiguration([]Member{{ID: "node-1", Address: "127.0.0.1:12345"}})
				metadata["Configuration"], _ = json.Marshal(cfg)
			})
		}},
		{"invalid-configuration-index", func(t *testing.T, f gapFixture) {
			editGapSnapshot(t, f, f.raw, false, func(metadata map[string]json.RawMessage) {
				metadata["ConfigurationIndex"] = json.RawMessage("0")
			})
		}},
		{"unverified-list-cut", func(t *testing.T, f gapFixture) {
			editGapSnapshot(t, f, f.raw, false, func(metadata map[string]json.RawMessage) {
				metadata["Index"], _ = json.Marshal(f.meta.Index + 100)
			})
		}},
		{"wrong-historical-config-below-cut", func(t *testing.T, f gapFixture) {
			store, err := raftstore.Open(filepath.Join(f.opts.Dir, storeFileName))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = store.Close() }()
			wrong := raftConfiguration([]Member{{ID: "node-1", Address: "127.0.0.1:12345"}})
			if err := store.StoreLog(&raft.Log{Index: 1, Term: 1, Type: raft.LogConfiguration, Data: raft.EncodeConfiguration(wrong)}); err != nil {
				t.Fatal(err)
			}
		}},
		{"malformed-existing-record-below-cut", func(t *testing.T, f gapFixture) {
			store, err := raftstore.Open(filepath.Join(f.opts.Dir, storeFileName))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = store.Close() }()
			if err := store.DB().Update(func(tx *bolt.Tx) error {
				return tx.Bucket([]byte("raft-logs-v1")).Put([]byte{0, 0, 0, 0, 0, 0, 0, 1}, []byte("broken-json"))
			}); err != nil {
				t.Fatal(err)
			}
		}},
		{"missing-above-cut", func(t *testing.T, f gapFixture) {
			store, err := raftstore.Open(filepath.Join(f.opts.Dir, storeFileName))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = store.Close() }()
			if err := store.StoreLog(&raft.Log{Index: f.meta.Index + 3, Term: f.meta.Term, Type: raft.LogCommand, Data: []byte("uncovered-tail")}); err != nil {
				t.Fatal(err)
			}
		}},
		{"missing-prefix-above-cut", func(t *testing.T, f gapFixture) {
			store, err := raftstore.Open(filepath.Join(f.opts.Dir, storeFileName))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = store.Close() }()
			if err := store.DeleteRange(1, f.meta.Index+2); err != nil {
				t.Fatal(err)
			}
			if err := store.StoreLog(&raft.Log{Index: f.meta.Index + 2, Term: f.meta.Term, Type: raft.LogCommand, Data: []byte("uncovered-prefix")}); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := makeGapFixture(t)
			tc.mutate(t, f)
			state := &gapState{}
			node, err := Open(f.opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = node.Close() }()
			if err := node.Start(t.Context(), state.hooks()); !errors.Is(err, ErrConfiguration) {
				t.Fatalf("untrusted/uncovered gap Start err=%v", err)
			} else {
				t.Logf("rejected before native Restore: %v", err)
			}
			state.mu.Lock()
			defer state.mu.Unlock()
			if state.restores != 0 || len(state.commands) != 0 {
				t.Fatalf("callback ran on invalid startup: %+v", state)
			}
			// A failed Start must release its database owner before returning.
			store, err := raftstore.Open(filepath.Join(f.opts.Dir, storeFileName))
			if err != nil {
				t.Fatalf("failed startup retained database ownership: %v", err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestStartValidatesHugeSnapshotGapByPersistedRecords(t *testing.T) {
	f := makeGapFixture(t)
	const cut = uint64(1 << 40)
	meta, payload, err := decodeSnapshot(bytes.NewReader(f.raw), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	meta.AppliedIndex = cut
	raw, err := encodeSnapshot(meta, payload)
	if err != nil {
		t.Fatal(err)
	}
	_, transport := raft.NewInmemTransport("huge-gap-snapshot")
	defer func() { _ = transport.Close() }()
	sink, err := f.files.Create(1, cut, f.meta.Term, f.meta.Configuration, f.meta.ConfigurationIndex, transport)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := raftstore.Open(filepath.Join(f.opts.Dir, storeFileName))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteRange(2, f.meta.Index+2); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.StoreLog(&raft.Log{Index: cut + 1, Term: f.meta.Term, Type: raft.LogCommand, Data: []byte("tail")}); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	recovered := &gapState{}
	node, err := Open(f.opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = node.Close() }()
	started := time.Now()
	if err := node.Start(t.Context(), recovered.hooks()); err != nil {
		t.Fatal(err)
	}
	t.Logf("validated two physical logs across 2^40 snapshot cut in %s", time.Since(started))
	waitGapLeader(t, node)
	if _, err := node.Propose(t.Context(), []byte("after-restart")); err != nil {
		t.Fatal(err)
	}
	recovered.mu.Lock()
	defer recovered.mu.Unlock()
	if recovered.cut != cut || !reflect.DeepEqual(recovered.commands, []string{"one", "two", "three", "tail", "after-restart"}) {
		t.Fatalf("huge gap recovery cut=%d commands=%v", recovered.cut, recovered.commands)
	}
}

// Deliberately bypass publication preflight only to construct fully CRC-valid
// durable inputs for startup validation. No native Restore callback runs here.
func publishGapTestSnapshot(t *testing.T, f gapFixture, index, term uint64, corruptPayload bool) {
	t.Helper()
	meta, payload, err := decodeSnapshot(bytes.NewReader(f.raw), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	meta.AppliedIndex, meta.AppliedTerm = index, term
	raw, err := encodeSnapshot(meta, payload)
	if err != nil {
		t.Fatal(err)
	}
	if corruptPayload {
		raw[len(raw)-1] ^= 1
	}
	_, transport := raft.NewInmemTransport("test-only-snapshot-publisher")
	defer func() { _ = transport.Close() }()
	sink, err := f.files.Create(1, index, term, f.meta.Configuration, f.meta.ConfigurationIndex, transport)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStartSnapshotCutFollowsUpstreamRestorePriority(t *testing.T) {
	f := makeGapFixture(t)
	oldHigherIndex := f.meta.Index + 100
	publishGapTestSnapshot(t, f, oldHigherIndex, f.meta.Term, false)
	publishGapTestSnapshot(t, f, f.meta.Index, f.meta.Term+1, false)
	list, err := f.files.List()
	if err != nil || len(list) != 2 || list[0].Index != f.meta.Index || list[0].Term != f.meta.Term+1 || list[1].Index != oldHigherIndex {
		t.Fatalf("upstream priority=%+v err=%v", list, err)
	}
	store, err := raftstore.Open(filepath.Join(f.opts.Dir, storeFileName))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteRange(2, f.meta.Index+2); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.StoreLog(&raft.Log{Index: oldHigherIndex + 1, Term: f.meta.Term + 1, Type: raft.LogCommand, Data: []byte("tail")}); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	state := &gapState{}
	node, err := Open(f.opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = node.Close() }()
	if err := node.Start(t.Context(), state.hooks()); !errors.Is(err, ErrConfiguration) || !errors.Is(err, raft.ErrLogNotFound) {
		t.Fatalf("old high-index snapshot masked gap after preferred snapshot: %v", err)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.restores != 0 {
		t.Fatal("Restore ran before uncovered preferred-snapshot tail was rejected")
	}
}

func TestStartSnapshotGapFallsBackOnlyToValidatedOlderFile(t *testing.T) {
	t.Run("corrupt-newer-valid-older", func(t *testing.T) {
		f := makeGapFixture(t)
		publishGapTestSnapshot(t, f, f.meta.Index+100, f.meta.Term+1, true)
		requireGapRecovery(t, f)
	})
	t.Run("corrupt-newer-cannot-cover-gap-after-valid-older", func(t *testing.T) {
		f := makeGapFixture(t)
		publishGapTestSnapshot(t, f, f.meta.Index+100, f.meta.Term+1, true)
		store, err := raftstore.Open(filepath.Join(f.opts.Dir, storeFileName))
		if err != nil {
			t.Fatal(err)
		}
		if err := store.StoreLog(&raft.Log{Index: f.meta.Index + 3, Term: f.meta.Term, Type: raft.LogCommand}); err != nil {
			_ = store.Close()
			t.Fatal(err)
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		state := &gapState{}
		node, err := Open(f.opts)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = node.Close() }()
		if err := node.Start(t.Context(), state.hooks()); !errors.Is(err, ErrConfiguration) || !errors.Is(err, raft.ErrLogNotFound) {
			t.Fatalf("corrupt newer List index authorized gap: %v", err)
		}
		state.mu.Lock()
		defer state.mu.Unlock()
		if state.restores != 0 {
			t.Fatal("Restore called for uncovered tail")
		}
	})
}
