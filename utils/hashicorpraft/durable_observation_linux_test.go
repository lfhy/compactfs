//go:build linux

package hashicorpraft

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc64"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// A real singleton snapshots committed callbacks and compacts its actual owned
// store. This fixture makes no Authority/native/quorum qualification claim.
func durableObservationNode(t *testing.T) *Node {
	t.Helper()
	opts := bootstrapTestOptions(t.TempDir(), testTCPAddr(t))
	opts.TrailingLogs = 1
	opts.RetainSnapshots = 3
	opts.SnapshotThreshold = 1 << 20
	opts.SnapshotInterval = time.Hour
	opts.SnapshotPeerNodeIDs = map[string]string{opts.NodeID: opts.PeerNodeID}
	n, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := n.Close(); err != nil {
			t.Error(err)
		}
	})
	state := &gapState{}
	if err := n.Start(t.Context(), state.hooks()); err != nil {
		t.Fatal(err)
	}
	waitGapLeader(t, n)
	for _, value := range []string{"one", "two", "three", "four", "five", "six"} {
		if _, err := n.Propose(t.Context(), []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	if err := n.ReadBarrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := n.Snapshot(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Propose(t.Context(), []byte("tail")); err != nil {
		t.Fatal(err)
	}
	return n
}

func requireZeroDurable(t *testing.T, out DurableStateObservation, err, want error) {
	t.Helper()
	if err == nil || want != nil && !errors.Is(err, want) || !reflect.DeepEqual(out, DurableStateObservation{}) {
		t.Fatalf("durable observation=%+v err=%v want zero/%v", out, err, want)
	}
}

func TestObserveDurableStateActualSnapshotsCompactionOwnershipAndBounds(t *testing.T) {
	n := durableObservationNode(t)
	if err := n.Snapshot(t.Context()); err != nil {
		t.Fatal(err)
	}
	partial := filepath.Join(n.snapshotRoot.Name(), "owned-inflight.tmp")
	if err := os.Mkdir(partial, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(partial, "not-published"), []byte("partial bytes are not a snapshot"), 0600); err != nil {
		t.Fatal(err)
	}
	before, err := n.ObserveDurableState(t.Context(), observeNodeLimits)
	if err != nil {
		t.Fatal(err)
	}
	if before.Version != 1 || before.Identity != n.identity || len(before.Snapshots) != 2 || !reflect.DeepEqual(before.Temporary, []string{"owned-inflight.tmp"}) || len(before.Store.Store.Logs) == 0 || before.Store.Store.Logs[0].Index <= 1 {
		t.Fatalf("actual snapshots/compaction absent: %+v", before)
	}
	for _, image := range before.Snapshots {
		if image.ID != image.Meta.ID || image.Meta.Index != image.Envelope.AppliedIndex || image.Meta.Term != image.Envelope.AppliedTerm || image.PayloadSHA256 != sha256Hex(image.Payload) || len(image.MetadataSHA256) != 64 || len(image.StateSHA256) != 64 {
			t.Fatalf("unbound actual snapshot: %+v", image)
		}
		var commands []string
		if err := json.Unmarshal(image.Payload, &commands); err != nil || len(commands) < 6 {
			t.Fatalf("wrong actual capture: %s %v", image.Payload, err)
		}
	}
	whole := before.SHA256
	before.SHA256 = ""
	raw, err := json.Marshal(before)
	if err != nil {
		t.Fatal(err)
	}
	if whole != sha256Hex(append([]byte("compactfs-hashicorp-durable-observation-v1\x00"), raw...)) {
		t.Fatal("whole observation digest failed")
	}
	before.SHA256 = whole
	limits := raftstore.ObservationLimits{Records: before.Records, Bytes: before.Bytes}
	exact, err := n.ObserveDurableState(t.Context(), limits)
	if err != nil || !reflect.DeepEqual(before, exact) {
		t.Fatalf("exact bounds failed: %v", err)
	}
	before.Snapshots[0].Payload[0] ^= 1
	before.Snapshots[0].Meta.Configuration.Servers[0].Address = "mutated"
	before.Configuration.Servers[0].ID = "mutated"
	before.Store.Store.Logs[0].Index = 999
	own, err := n.ObserveDurableState(t.Context(), observeNodeLimits)
	if err != nil || !reflect.DeepEqual(own, exact) {
		t.Fatalf("output mutation changed owned state: %v", err)
	}
	for _, small := range []raftstore.ObservationLimits{{}, {Records: limits.Records - 1, Bytes: limits.Bytes}, {Records: limits.Records, Bytes: limits.Bytes - 1}, {Records: raftstore.MaxObservationRecords + 1, Bytes: 1}} {
		out, err := n.ObserveDurableState(t.Context(), small)
		requireZeroDurable(t, out, err, raftstore.ErrObservationLimit)
	}
}

func TestObserveDurableStateRejectsPublishedTampering(t *testing.T) {
	n := durableObservationNode(t)
	valid, err := n.ObserveDurableState(t.Context(), observeNodeLimits)
	if err != nil {
		t.Fatal(err)
	}
	image := valid.Snapshots[0]
	directory := filepath.Join(n.snapshotRoot.Name(), image.ID)
	metaPath, statePath := filepath.Join(directory, "meta.json"), filepath.Join(directory, "state.bin")
	metaRaw, err := os.ReadFile(metaPath)
	if err != nil {
		t.Fatal(err)
	}
	stateRaw, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	writeMeta := func(t *testing.T, mutate func(*persistedFreshSnapshotMeta)) {
		t.Helper()
		var m persistedFreshSnapshotMeta
		if err := json.Unmarshal(metaRaw, &m); err != nil {
			t.Fatal(err)
		}
		mutate(&m)
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		raw = append(raw, '\n')
		if err := os.WriteFile(metaPath, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	writeState := func(t *testing.T, raw []byte) {
		t.Helper()
		if err := os.WriteFile(statePath, raw, 0600); err != nil {
			t.Fatal(err)
		}
		writeMeta(t, func(m *persistedFreshSnapshotMeta) {
			m.Size = int64(len(raw))
			h := crc64.New(crc64.MakeTable(crc64.ECMA))
			_, _ = h.Write(raw)
			m.CRC = h.Sum(nil)
		})
	}
	cases := []struct {
		name   string
		want   error
		mutate func(*testing.T) func()
	}{
		{"temporary-invalid-utf8-ff", ErrSnapshotIntegrity, func(t *testing.T) func() {
			p := filepath.Join(n.snapshotRoot.Name(), string([]byte{0xff, '.', 't', 'm', 'p'}))
			if err := os.Mkdir(p, 0700); err != nil {
				t.Fatal(err)
			}
			return func() {
				if err := os.Remove(p); err != nil {
					t.Error(err)
				}
			}
		}},
		{"temporary-invalid-utf8-fe", ErrSnapshotIntegrity, func(t *testing.T) func() {
			p := filepath.Join(n.snapshotRoot.Name(), string([]byte{0xfe, '.', 't', 'm', 'p'}))
			if err := os.Mkdir(p, 0700); err != nil {
				t.Fatal(err)
			}
			return func() {
				if err := os.Remove(p); err != nil {
					t.Error(err)
				}
			}
		}},
		{"missing-state", nil, func(t *testing.T) func() {
			if err := os.Remove(statePath); err != nil {
				t.Fatal(err)
			}
			return nil
		}},
		{"state-symlink", ErrSnapshotIntegrity, func(t *testing.T) func() {
			outside := filepath.Join(t.TempDir(), "state")
			if err := os.WriteFile(outside, stateRaw, 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(statePath); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(outside, statePath); err != nil {
				t.Fatal(err)
			}
			return nil
		}},
		{"extra-file", ErrSnapshotIntegrity, func(t *testing.T) func() {
			p := filepath.Join(directory, "extra")
			if err := os.WriteFile(p, []byte("x"), 0600); err != nil {
				t.Fatal(err)
			}
			return func() { _ = os.Remove(p) }
		}},
		{"root-unknown-file", ErrSnapshotIntegrity, func(t *testing.T) func() {
			p := filepath.Join(n.snapshotRoot.Name(), "unknown")
			if err := os.WriteFile(p, []byte("x"), 0600); err != nil {
				t.Fatal(err)
			}
			return func() { _ = os.Remove(p) }
		}},
		{"metadata-unknown", ErrSnapshotIntegrity, func(t *testing.T) func() {
			raw := append(bytes.Clone(metaRaw[:len(metaRaw)-2]), []byte(",\"unknown\":true}\n")...)
			if err := os.WriteFile(metaPath, raw, 0600); err != nil {
				t.Fatal(err)
			}
			return nil
		}},
		{"metadata-duplicate", ErrSnapshotIntegrity, func(t *testing.T) func() {
			raw := append([]byte("{\"Version\":1,"), metaRaw[1:]...)
			if err := os.WriteFile(metaPath, raw, 0600); err != nil {
				t.Fatal(err)
			}
			return nil
		}},
		{"metadata-omitted", ErrSnapshotIntegrity, func(t *testing.T) func() {
			var m map[string]any
			if err := json.Unmarshal(metaRaw, &m); err != nil {
				t.Fatal(err)
			}
			delete(m, "Peers")
			raw, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(metaPath, append(raw, '\n'), 0600); err != nil {
				t.Fatal(err)
			}
			return nil
		}},
		{"metadata-size", ErrSnapshotIntegrity, func(t *testing.T) func() { writeMeta(t, func(m *persistedFreshSnapshotMeta) { m.Size++ }); return nil }},
		{"metadata-crc", ErrSnapshotIntegrity, func(t *testing.T) func() {
			writeMeta(t, func(m *persistedFreshSnapshotMeta) { m.CRC[0] ^= 1 })
			return nil
		}},
		{"metadata-configuration", ErrConfiguration, func(t *testing.T) func() {
			writeMeta(t, func(m *persistedFreshSnapshotMeta) { m.Configuration.Servers[0].Address = "127.0.0.1:1" })
			return nil
		}},
		{"metadata-configuration-index-future", ErrSnapshotIntegrity, func(t *testing.T) func() {
			writeMeta(t, func(m *persistedFreshSnapshotMeta) { m.ConfigurationIndex = m.Index + 1 })
			return nil
		}},
		{"metadata-configuration-known-command", ErrSnapshotIntegrity, func(t *testing.T) func() {
			writeMeta(t, func(m *persistedFreshSnapshotMeta) { m.ConfigurationIndex = m.Index })
			return nil
		}},
		{"envelope-producer", ErrSnapshotIdentity, func(t *testing.T) func() {
			m, p, err := decodeSnapshot(bytes.NewReader(stateRaw), n.opts.MaxSnapshotBytes)
			if err != nil {
				t.Fatal(err)
			}
			m.NodeID = "foreign"
			raw, err := encodeSnapshot(m, p)
			if err != nil {
				t.Fatal(err)
			}
			writeState(t, raw)
			return nil
		}},
		{"envelope-term", ErrSnapshotIntegrity, func(t *testing.T) func() {
			m, p, err := decodeSnapshot(bytes.NewReader(stateRaw), n.opts.MaxSnapshotBytes)
			if err != nil {
				t.Fatal(err)
			}
			m.AppliedTerm++
			raw, err := encodeSnapshot(m, p)
			if err != nil {
				t.Fatal(err)
			}
			writeState(t, raw)
			return nil
		}},
		{"envelope-duplicate", ErrSnapshotIntegrity, func(t *testing.T) func() {
			size := binary.BigEndian.Uint64(stateRaw[:8])
			header := append([]byte("{\"engine\":\""+EngineName+"\","), stateRaw[9:8+size]...)
			raw := make([]byte, 8)
			binary.BigEndian.PutUint64(raw, uint64(len(header)))
			raw = append(raw, header...)
			raw = append(raw, stateRaw[8+size:]...)
			writeState(t, raw)
			return nil
		}},
		{"payload-checksum", ErrSnapshotIntegrity, func(t *testing.T) func() {
			raw := bytes.Clone(stateRaw)
			raw[len(raw)-1] ^= 1
			writeState(t, raw)
			return nil
		}},
		{"state-trailing", ErrSnapshotIntegrity, func(t *testing.T) func() { writeState(t, append(bytes.Clone(stateRaw), 'x')); return nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(func() {
				_ = os.Remove(metaPath)
				_ = os.Remove(statePath)
				if err := os.WriteFile(metaPath, metaRaw, 0600); err != nil {
					t.Error(err)
				}
				if err := os.WriteFile(statePath, stateRaw, 0600); err != nil {
					t.Error(err)
				}
			})
			if cleanup := tc.mutate(t); cleanup != nil {
				t.Cleanup(cleanup)
			}
			out, err := n.ObserveDurableState(t.Context(), observeNodeLimits)
			requireZeroDurable(t, out, err, tc.want)
		})
	}
	// A malformed actual persisted configuration is rejected even when it is
	// later than the snapshot; bypass only the test-owned static write wrapper.
	last := valid.Store.Store.Logs[len(valid.Store.Store.Logs)-1]
	bad := last
	bad.Type = raft.LogConfiguration
	bad.Data = raft.EncodeConfiguration(raft.Configuration{Servers: []raft.Server{{Suffrage: raft.Voter, ID: "foreign", Address: "127.0.0.1:1"}}})
	if err := n.store.StoreLog(&bad); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := n.store.StoreLog(&last); err != nil {
			t.Error(err)
		}
	}()
	out, err := n.ObserveDurableState(t.Context(), observeNodeLimits)
	requireZeroDurable(t, out, err, ErrConfiguration)
}

func TestObserveDurableStateCancellationLifecycleAndFilePairDrift(t *testing.T) {
	n := durableObservationNode(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	out, err := n.ObserveDurableState(ctx, observeNodeLimits)
	requireZeroDurable(t, out, err, context.Canceled)
	out, err = n.ObserveDurableState(nil, observeNodeLimits)
	requireZeroDurable(t, out, err, nil)
	valid, err := n.ObserveDurableState(t.Context(), observeNodeLimits)
	if err != nil {
		t.Fatal(err)
	}
	image := valid.Snapshots[0]
	directory, err := n.snapshotRoot.OpenRoot(image.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = directory.Close() })
	info, err := n.snapshotRoot.Lstat(image.ID)
	if err != nil {
		t.Fatal(err)
	}
	metaPath := filepath.Join(n.snapshotRoot.Name(), image.ID, "meta.json")
	metaRaw, err := os.ReadFile(metaPath)
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	charge := func(key string, size int64) error {
		if key == image.ID+"/state.bin" && size > 0 {
			once.Do(func() {
				replacement := metaPath + ".owned-replacement"
				if err := os.WriteFile(replacement, metaRaw, 0600); err != nil {
					t.Error(err)
				}
				if err := os.Rename(replacement, metaPath); err != nil {
					t.Error(err)
				}
			})
		}
		return nil
	}
	_, err = observeDurableSnapshot(t.Context(), directory, image.ID, info, n.fsm, charge, make(map[string]os.FileInfo))
	if err == nil || !errors.Is(err, ErrSnapshotIntegrity) {
		t.Fatalf("metadata replacement during state read accepted: %v", err)
	}
	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}
	// The exact existing pause fixture blocks inside the owned live bbolt read
	// transaction. Shutdown must join the entire new observation's lifetime.
	paused := &pausedObservationContext{Context: t.Context(), guard: &n.startMu, db: n.store.DB(), entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(paused.release) }) }
	defer release()
	observed := make(chan error, 1)
	go func() { _, err := n.ObserveDurableState(paused, observeNodeLimits); observed <- err }()
	select {
	case <-paused.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("observation did not borrow actual store")
	}
	ownedRoot := n.snapshotRoot
	stopped := make(chan error, 1)
	go func() { stopped <- n.Close() }()
	select {
	case err := <-stopped:
		t.Fatalf("Close passed owned observation: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	release()
	if err := <-observed; err != nil {
		t.Fatal(err)
	}
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	out, err = n.ObserveDurableState(t.Context(), observeNodeLimits)
	requireZeroDurable(t, out, err, ErrClosed)
	if n.snapshotRoot != nil {
		t.Fatal("closed node retained snapshot root pointer")
	}
	if _, err := ownedRoot.Open("."); err == nil {
		t.Fatal("closed node retained snapshot root")
	}
}
