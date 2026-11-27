//go:build linux

package hashicorpraft

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

func bootstrapTestOptions(dir, addr string) Options {
	return Options{
		Dir:              dir,
		ClusterID:        "bootstrap-test-cluster",
		NodeID:           "node-1",
		PeerNodeID:       "raft:bootstrap-test-cluster",
		Incarnation:      "incarnation-1",
		Epoch:            7,
		GroupID:          "bootstrap-test-group",
		Generation:       1,
		Bind:             addr,
		Members:          []Member{{ID: "node-1", Address: addr}},
		HeartbeatTimeout: 100 * time.Millisecond,
		ElectionTimeout:  100 * time.Millisecond,
		LeaderLease:      50 * time.Millisecond,
		CommitTimeout:    10 * time.Millisecond,
	}
}

func bootstrapTestHooks() Hooks {
	return Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return []byte("state"), nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error { return nil },
	}
}

func requireBootstrapState(t *testing.T, dir string, identity Identity) bootstrapMarker {
	t.Helper()
	marker, present, err := loadBootstrapMarker(dir, identity)
	if err != nil {
		t.Fatal(err)
	}
	if !present {
		t.Fatal("bootstrap marker is missing")
	}
	return marker
}

func TestStartRejectsCompletedBootstrapWithoutRaftState(t *testing.T) {
	dir := t.TempDir()
	opts := bootstrapTestOptions(dir, testTCPAddr(t))
	node, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Start(t.Context(), bootstrapTestHooks()); err != nil {
		t.Fatal(err)
	}
	identity := node.Identity()
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	if marker := requireBootstrapState(t, dir, identity); marker.State != bootstrapStateCompleted {
		t.Fatalf("marker state=%q", marker.State)
	}
	if err := os.Remove(filepath.Join(dir, storeFileName)); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(filepath.Join(dir, snapshotsDirName)); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	if err := reopened.Start(t.Context(), bootstrapTestHooks()); !errors.Is(err, ErrBootstrapState) {
		t.Fatalf("Start with complete marker and missing state err=%v", err)
	}
}

func TestStartRejectsSnapshotDirectorySymlink(t *testing.T) {
	dir := t.TempDir()
	opts := bootstrapTestOptions(dir, testTCPAddr(t))
	node, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = node.Close() }()
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(dir, snapshotsDirName)); err != nil {
		t.Fatal(err)
	}
	if err := node.Start(t.Context(), bootstrapTestHooks()); err == nil {
		t.Fatal("snapshot directory symlink was accepted")
	}
	if entries, err := os.ReadDir(outside); err != nil {
		t.Fatal(err)
	} else if len(entries) != 0 {
		t.Fatalf("snapshot state was created through symlink: %v", entries)
	}
}

func TestStartRejectsCompletedMarkerWithSnapshotButLostRaftTerm(t *testing.T) {
	dir := t.TempDir()
	opts := bootstrapTestOptions(dir, testTCPAddr(t))
	node, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Start(t.Context(), bootstrapTestHooks()); err != nil {
		t.Fatal(err)
	}
	identity := node.Identity()
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	// Keep the snapshots container (and thus any snapshot) but remove the
	// durable term/log database. A snapshot alone must not silently rewind the
	// node to term zero.
	if err := os.Remove(filepath.Join(dir, storeFileName)); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, snapshotsDirName, "snapshots"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, snapshotsDirName, "snapshots", "ghost"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	if err := reopened.Start(t.Context(), bootstrapTestHooks()); !errors.Is(err, ErrBootstrapState) {
		t.Fatalf("Start with complete marker and lost raft.db err=%v", err)
	}
	if marker := requireBootstrapState(t, dir, identity); marker.State != bootstrapStateCompleted {
		t.Fatalf("failed Start changed marker state to %q", marker.State)
	}
}

func TestStartAcceptsCompletedMarkerWithSnapshotOnlyState(t *testing.T) {
	dir := t.TempDir()
	opts := bootstrapTestOptions(dir, testTCPAddr(t))
	var restoreCalls atomic.Int64
	hooks := Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return []byte("snapshot-only-state"), nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error {
			restoreCalls.Add(1)
			return nil
		},
	}
	node, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Start(t.Context(), hooks); err != nil {
		t.Fatal(err)
	}
	identity := node.Identity()
	deadline := time.Now().Add(10 * time.Second)
	for node.Status().State != "Leader" {
		if time.Now().After(deadline) {
			_ = node.Close()
			t.Fatalf("leader election timeout: %+v", node.Status())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := node.Propose(t.Context(), []byte("snapshot-trigger")); err != nil {
		_ = node.Close()
		t.Fatal(err)
	}
	if err := node.Snapshot(t.Context()); err != nil {
		_ = node.Close()
		t.Fatal(err)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}

	// Model a valid fully compacted log: CurrentTerm and a durable snapshot
	// remain, while LastIndex becomes zero because every log entry was removed.
	store, err := raftstore.Open(filepath.Join(dir, storeFileName))
	if err != nil {
		t.Fatal(err)
	}
	term, termErr := store.GetUint64(currentTermKey)
	last, lastErr := store.LastIndex()
	if err := errors.Join(termErr, lastErr); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if term == 0 || last == 0 {
		_ = store.Close()
		t.Fatalf("precondition term=%d last=%d", term, last)
	}
	if err := store.DeleteRange(1, last+1); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	requireBootstrapState(t, dir, identity)

	restarted, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = restarted.Close() }()
	if err := restarted.Start(t.Context(), hooks); err != nil {
		t.Fatalf("Start with term and snapshot but no log tail: %v", err)
	}
	if restoreCalls.Load() == 0 {
		t.Fatal("startup did not consume the durable snapshot")
	}
}

func TestStartRecoversTermOnlyBootstrapWindow(t *testing.T) {
	dir := t.TempDir()
	opts := bootstrapTestOptions(dir, testTCPAddr(t))
	node, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	identity := node.Identity()
	store, err := raftstore.Open(filepath.Join(dir, storeFileName))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetUint64(currentTermKey, 1); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := writeBootstrapMarker(dir, identity, bootstrapStateInitial); err != nil {
		t.Fatal(err)
	}

	if err := node.Start(t.Context(), bootstrapTestHooks()); err != nil {
		t.Fatalf("recover term-only bootstrap: %v", err)
	}
	defer func() { _ = node.Close() }()
	if marker := requireBootstrapState(t, dir, identity); marker.State != bootstrapStateCompleted {
		t.Fatalf("marker state=%q", marker.State)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = raftstore.Open(filepath.Join(dir, storeFileName))
	if err != nil {
		t.Fatal(err)
	}
	term, termErr := store.GetUint64(currentTermKey)
	last, lastErr := store.LastIndex()
	var entry raft.Log
	entryErr := store.GetLog(1, &entry)
	_ = store.Close()
	if err := errors.Join(termErr, lastErr, entryErr); err != nil {
		t.Fatal(err)
	}
	if term < 1 || last < 1 || entry.Type != raft.LogConfiguration {
		t.Fatalf("recovered bootstrap term=%d last=%d entry=%+v", term, last, entry)
	}
}

func TestStartRepairsInitializingMarkerWithConfigurationLog(t *testing.T) {
	dir := t.TempDir()
	opts := bootstrapTestOptions(dir, testTCPAddr(t))
	node, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	identity := node.Identity()
	configuration := raftConfiguration(opts.Members)
	store, err := raftstore.Open(filepath.Join(dir, storeFileName))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetUint64(currentTermKey, 1); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.StoreLog(&raft.Log{
		Index: 1,
		Term:  1,
		Type:  raft.LogConfiguration,
		Data:  raft.EncodeConfiguration(configuration),
	}); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := writeBootstrapMarker(dir, identity, bootstrapStateInitial); err != nil {
		t.Fatal(err)
	}

	if err := node.Start(t.Context(), bootstrapTestHooks()); err != nil {
		t.Fatalf("repair initializing configuration: %v", err)
	}
	defer func() { _ = node.Close() }()
	if marker := requireBootstrapState(t, dir, identity); marker.State != bootstrapStateCompleted {
		t.Fatalf("marker state=%q", marker.State)
	}
	deadline := time.Now().Add(10 * time.Second)
	for node.Status().State != "Leader" {
		if time.Now().After(deadline) {
			t.Fatalf("leader election timeout: %+v", node.Status())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := node.Propose(t.Context(), []byte("after-repair")); err != nil {
		t.Fatalf("proposal after bootstrap repair: %v", err)
	}
}

func TestStartRejectsInitializingConfigurationMismatch(t *testing.T) {
	dir := t.TempDir()
	opts := bootstrapTestOptions(dir, testTCPAddr(t))
	node, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	identity := node.Identity()
	wrong := raft.Configuration{Servers: []raft.Server{{
		Suffrage: raft.Voter, ID: "node-1", Address: "127.0.0.1:1",
	}}}
	store, err := raftstore.Open(filepath.Join(dir, storeFileName))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetUint64(currentTermKey, 1); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.StoreLog(&raft.Log{
		Index: 1, Term: 1, Type: raft.LogConfiguration,
		Data: raft.EncodeConfiguration(wrong),
	}); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := writeBootstrapMarker(dir, identity, bootstrapStateInitial); err != nil {
		t.Fatal(err)
	}

	if err := node.Start(t.Context(), bootstrapTestHooks()); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("mismatched initializing configuration err=%v", err)
	}
	if marker := requireBootstrapState(t, dir, identity); marker.State != bootstrapStateInitial {
		t.Fatalf("failed validation completed marker: %q", marker.State)
	}
}

func TestStartRejectsRaftStateWithoutBootstrapMarker(t *testing.T) {
	dir := t.TempDir()
	opts := bootstrapTestOptions(dir, testTCPAddr(t))
	node, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	store, err := raftstore.Open(filepath.Join(dir, storeFileName))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetUint64(currentTermKey, 1); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := node.Start(t.Context(), bootstrapTestHooks()); !errors.Is(err, ErrBootstrapState) {
		t.Fatalf("state without marker err=%v", err)
	}
	_ = node.Close()
}

func TestStartRejectsBootstrapMarkerStaticBindingMismatch(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*bootstrapMarker)
	}{
		{"cluster", func(marker *bootstrapMarker) { marker.ClusterID = "other-cluster" }},
		{"node", func(marker *bootstrapMarker) { marker.NodeID = "other-node" }},
		{"peer", func(marker *bootstrapMarker) { marker.PeerNodeID = "raft:other-cluster" }},
		{"incarnation", func(marker *bootstrapMarker) { marker.Incarnation = "other-incarnation" }},
		{"epoch", func(marker *bootstrapMarker) { marker.Epoch++ }},
		{"group", func(marker *bootstrapMarker) { marker.GroupID = "other-group" }},
		{"generation", func(marker *bootstrapMarker) { marker.Generation++ }},
		{"configuration", func(marker *bootstrapMarker) {
			marker.ConfigurationSHA256 = strings.Repeat("0", 64)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := bootstrapTestOptions(dir, testTCPAddr(t))
			node, err := Open(opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = node.Close() }()
			identity := node.Identity()
			if err := writeBootstrapMarker(dir, identity, bootstrapStateInitial); err != nil {
				t.Fatal(err)
			}
			marker, present, err := loadBootstrapMarker(dir, identity)
			if err != nil || !present {
				t.Fatalf("load marker present=%v err=%v", present, err)
			}
			tc.mutate(&marker)
			raw, err := json.Marshal(marker)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, bootstrapStateFile), raw, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := node.Start(t.Context(), bootstrapTestHooks()); !errors.Is(err, ErrBootstrapState) {
				t.Fatalf("Start with mismatched %s err=%v", tc.name, err)
			}
		})
	}
}

func TestBootstrapMarkerRejectsOverReadLimit(t *testing.T) {
	dir := t.TempDir()
	identity := snapshotTestIdentity("node-1")
	identity.GroupID = strings.Repeat("g", maxBootstrapStateBytes)
	if err := writeBootstrapMarker(dir, identity, bootstrapStateInitial); err == nil {
		t.Fatal("oversized bootstrap marker was published")
	}
	if _, err := os.Lstat(filepath.Join(dir, bootstrapStateFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("oversized bootstrap marker left a file: %v", err)
	}
}

func TestStartRejectsHistoricalWrongConfigurationEvenWhenLatestMatches(t *testing.T) {
	dir := t.TempDir()
	opts := bootstrapTestOptions(dir, testTCPAddr(t))
	node, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = node.Close() }()
	identity := node.Identity()
	good := raftConfiguration(opts.Members)
	wrong := raftConfiguration([]Member{{ID: "node-1", Address: "127.0.0.1:54321"}})

	store, err := raftstore.Open(filepath.Join(dir, storeFileName))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetUint64(currentTermKey, 1); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	for index, configuration := range []raft.Configuration{good, wrong, good} {
		if err := store.StoreLog(&raft.Log{
			Index: uint64(index + 1), Term: 1, Type: raft.LogConfiguration,
			Data: raft.EncodeConfiguration(configuration),
		}); err != nil {
			_ = store.Close()
			t.Fatal(err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := writeBootstrapMarker(dir, identity, bootstrapStateCompleted); err != nil {
		t.Fatal(err)
	}
	if err := node.Start(t.Context(), bootstrapTestHooks()); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("Start with historical wrong configuration err=%v", err)
	}
}

func TestStartRejectsCorruptBootstrapMarker(t *testing.T) {
	cases := []string{
		`{"engine":"hashicorp-raft-v1","format_version":1,"cluster_id":"bootstrap-test-cluster","node_id":"node-1","state":"unknown"}`,
		`{"engine":"hashicorp-raft-v1","format_version":1,"cluster_id":"other","node_id":"node-1","state":"initializing"}`,
		`{"engine":"hashicorp-raft-v1","format_version":1,"cluster_id":"bootstrap-test-cluster","node_id":"node-1","state":"initializing","extra":true}`,
		`not-json`,
	}
	for i, raw := range cases {
		t.Run(string(rune('a'+i)), func(t *testing.T) {
			dir := t.TempDir()
			opts := bootstrapTestOptions(dir, testTCPAddr(t))
			node, err := Open(opts)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, bootstrapStateFile), []byte(raw), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := node.Start(t.Context(), bootstrapTestHooks()); !errors.Is(err, ErrBootstrapState) {
				t.Fatalf("corrupt marker err=%v", err)
			}
			_ = node.Close()
		})
	}
}
