package raftstore_test

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

func newDiscardLogger() hclog.Logger {
	return hclog.New(&hclog.LoggerOptions{Output: io.Discard, Level: hclog.Error})
}

type command struct {
	Key   string
	Value string
}

func encodeCommand(c command) []byte {
	return []byte(c.Key + "=" + c.Value)
}

type recordingFSM struct {
	mu      sync.Mutex
	applied []string
}

func (f *recordingFSM) Apply(entry *raft.Log) any {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.applied = append(f.applied, string(entry.Data))
	return len(f.applied)
}

func (f *recordingFSM) Snapshot() (raft.FSMSnapshot, error) { return snapshotFSM{f}, nil }

func (f *recordingFSM) Restore(reader io.ReadCloser) error { return reader.Close() }

func (f *recordingFSM) entries() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.applied...)
}

type snapshotFSM struct{ fsm *recordingFSM }

func (s snapshotFSM) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write([]byte("snapshot")); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s snapshotFSM) Release() {}

type node struct {
	dir     string
	store   *raftstore.Store
	raft    *raft.Raft
	fsm     *recordingFSM
	address string
}

func newNode(t *testing.T, dir, id, bind string) *node {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	store, err := raftstore.Open(filepath.Join(dir, "raft.db"))
	if err != nil {
		t.Fatal(err)
	}
	if bind == "" {
		bind = "127.0.0.1:0"
	}
	transport, err := raft.NewTCPTransportWithLogger(bind, nil, 3, 10*time.Second,
		newDiscardLogger())
	if err != nil {
		t.Fatal(err)
	}
	snapshots, err := raft.NewFileSnapshotStoreWithLogger(dir, 1, newDiscardLogger())
	if err != nil {
		t.Fatal(err)
	}
	config := raft.DefaultConfig()
	config.LocalID = raft.ServerID(id)
	config.Logger = newDiscardLogger()
	config.HeartbeatTimeout = 150 * time.Millisecond
	config.ElectionTimeout = 150 * time.Millisecond
	config.LeaderLeaseTimeout = 100 * time.Millisecond
	config.CommitTimeout = 10 * time.Millisecond
	config.SnapshotInterval = time.Hour
	config.SnapshotThreshold = 1 << 20
	fsm := &recordingFSM{}
	engine, err := raft.NewRaft(config, fsm, store, store, snapshots, transport)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = engine.Shutdown().Error()
		_ = transport.Close()
		_ = store.Close()
	})
	return &node{dir: dir, store: store, raft: engine, fsm: fsm,
		address: string(transport.LocalAddr())}
}

func (n *node) stop() {
	_ = n.raft.Shutdown().Error()
	_ = n.store.Close()
}

func waitFor(t *testing.T, what string, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func waitLeader(t *testing.T, nodes []*node) *node {
	t.Helper()
	var leader *node
	waitFor(t, "leader", 15*time.Second, func() bool {
		for _, candidate := range nodes {
			if candidate.raft.State() == raft.Leader {
				leader = candidate
				return true
			}
		}
		return false
	})
	return leader
}

// TestHashicorpRaftElectionCommitAndRestart runs three real HashiCorp Raft
// servers over loopback TCP with the bbolt store, commits through the leader,
// kills the leader, and reopens it from the same durable store.
func TestHashicorpRaftElectionCommitAndRestart(t *testing.T) {
	root := t.TempDir()
	ids := []string{"meta-1", "meta-2", "meta-3"}
	nodes := make([]*node, 0, 3)
	for _, id := range ids {
		nodes = append(nodes, newNode(t, filepath.Join(root, id), id, ""))
	}
	configuration := raft.Configuration{}
	for _, n := range nodes {
		index := len(configuration.Servers)
		configuration.Servers = append(configuration.Servers, raft.Server{
			Suffrage: raft.Voter,
			ID:       raft.ServerID(ids[index]),
			Address:  raft.ServerAddress(n.address),
		})
	}
	if err := nodes[0].raft.BootstrapCluster(configuration).Error(); err != nil {
		t.Fatal(err)
	}
	leader := waitLeader(t, nodes)
	for _, n := range nodes {
		waitFor(t, "follower contact", 10*time.Second, func() bool {
			return n.raft.Leader() != ""
		})
	}

	for i := 0; i < 5; i++ {
		future := leader.raft.Apply(encodeCommand(command{Key: fmt.Sprintf("k%d", i),
			Value: fmt.Sprintf("v%d", i)}), 10*time.Second)
		if err := future.Error(); err != nil {
			t.Fatalf("apply %d: %v", i, err)
		}
	}
	want := 5
	waitFor(t, "fsm replication", 10*time.Second, func() bool {
		for _, n := range nodes {
			if len(n.fsm.entries()) != want {
				return false
			}
		}
		return true
	})
	if term, err := leader.store.GetUint64([]byte("CurrentTerm")); err != nil || term == 0 {
		t.Fatalf("durable term=%d err=%v", term, err)
	}
	lastIndex, err := leader.store.LastIndex()
	if err != nil || lastIndex == 0 {
		t.Fatalf("durable last index=%d err=%v", lastIndex, err)
	}
	restartDir := leader.dir
	restartID := ""
	for index, candidate := range nodes {
		if candidate == leader {
			restartID = ids[index]
		}
	}

	leader.stop()
	survivors := make([]*node, 0, 2)
	for _, n := range nodes {
		if n != leader {
			survivors = append(survivors, n)
		}
	}
	newLeader := waitLeader(t, survivors)
	future := newLeader.raft.Apply(encodeCommand(command{Key: "after-restart", Value: "ok"}),
		10*time.Second)
	if err := future.Error(); err != nil {
		t.Fatalf("apply after leader loss: %v", err)
	}

	reopened := newNode(t, restartDir, restartID, leader.address)
	nodes = append(nodes, reopened)
	waitFor(t, "restarted node catches up", 20*time.Second, func() bool {
		return len(reopened.fsm.entries()) >= want+1
	})
	if state := reopened.raft.State(); state != raft.Follower && state != raft.Leader {
		t.Fatalf("restarted node state %s", state)
	}
	if got, err := reopened.store.GetUint64([]byte("CurrentTerm")); err != nil || got == 0 {
		t.Fatalf("reopened term=%d err=%v", got, err)
	}
}

func TestStoreSatisfiesUpstreamInterfaces(t *testing.T) {
	var store any = &raftstore.Store{}
	if _, ok := store.(raft.LogStore); !ok {
		t.Fatal("Store does not implement raft.LogStore")
	}
	if _, ok := store.(raft.StableStore); !ok {
		t.Fatal("Store does not implement raft.StableStore")
	}
}
