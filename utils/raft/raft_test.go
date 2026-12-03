package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

type weightedTestMachine struct {
	mu         sync.Mutex
	data       map[uint64]string
	order      []uint64
	calls      int
	restores   int
	restoreErr error
	fail       bool
	block      <-chan struct{}
	entered    chan<- struct{}
}

func (m *weightedTestMachine) apply(ctx context.Context, index, term uint64, data []byte) error {
	m.mu.Lock()
	m.calls++
	block := m.block
	entered := m.entered
	fail := m.fail
	m.mu.Unlock()
	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if fail {
		return errors.New("injected native apply failure")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if old, ok := m.data[index]; ok && old != string(data) {
		return errors.New("non-idempotent native replay")
	}
	m.data[index] = string(data)
	m.order = append(m.order, index)
	return nil
}
func (m *weightedTestMachine) snapshot() map[uint64]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[uint64]string{}
	for k, v := range m.data {
		out[k] = v
	}
	return out
}

func (m *weightedTestMachine) appliedOrder() []uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]uint64(nil), m.order...)
}

func (m *weightedTestMachine) capture(_ context.Context, meta Snapshot) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data := map[uint64]string{}
	for index, value := range m.data {
		if index <= meta.LastIncludedIndex {
			data[index] = value
		}
	}
	return json.Marshal(data)
}

func (m *weightedTestMachine) restore(_ context.Context, snapshot Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.restores++
	if m.restoreErr != nil {
		return m.restoreErr
	}
	var data map[uint64]string
	if err := json.Unmarshal(snapshot.Payload, &data); err != nil {
		return err
	}
	for index := range data {
		if index > snapshot.LastIncludedIndex {
			return errors.New("installed snapshot contains a future command")
		}
	}
	m.data = data
	return nil
}

func (m *weightedTestMachine) restoreCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.restores
}

type weightedHTTPCluster struct {
	responseHook       func(context.Context, string, string, Request, Response) (Response, error)
	requestHook        func(context.Context, string, string, Request) (Request, error)
	t                  testing.TB
	mu                 sync.Mutex
	members            []Member
	nodes              map[string]*Node
	machines           map[string]*weightedTestMachine
	dirs               map[string]string
	servers            map[string]*httptest.Server
	blocked            map[string]bool
	client             *http.Client
	maxEntry, maxBatch int
	maxSnapshotChunk   int
	capabilities       map[string][]Capability
	configure          func(*Config)
	rpcDelay           time.Duration
	batches            map[string][][]int
	installChunks      map[string][]int
	ctx                context.Context
	cancel             context.CancelFunc
}

func newWeightedHTTPCluster(t testing.TB, members []Member) *weightedHTTPCluster {
	return newWeightedHTTPClusterLimits(t, members, 0, 0)
}
func newWeightedHTTPClusterLimits(t testing.TB, members []Member, maxEntry, maxBatch int) *weightedHTTPCluster {
	return newWeightedHTTPClusterLimitsSnapshot(t, members, maxEntry, maxBatch, 0)
}
func newWeightedHTTPClusterSnapshot(t testing.TB, members []Member, maxSnapshotChunk int) *weightedHTTPCluster {
	return newWeightedHTTPClusterLimitsSnapshot(t, members, 0, 0, maxSnapshotChunk)
}
func newWeightedHTTPClusterLimitsSnapshot(t testing.TB, members []Member, maxEntry, maxBatch, maxSnapshotChunk int) *weightedHTTPCluster {
	return newWeightedHTTPClusterOptions(t, members, maxEntry, maxBatch, maxSnapshotChunk, nil)
}

// Configure each owned Node before Open/Start, including cold reopens.
func newWeightedHTTPClusterConfigured(t testing.TB, members []Member, configure func(*Config)) *weightedHTTPCluster {
	return newWeightedHTTPClusterOptions(t, members, 0, 0, 0, configure)
}

func newWeightedHTTPClusterOptions(t testing.TB, members []Member, maxEntry, maxBatch, maxSnapshotChunk int, configure func(*Config)) *weightedHTTPCluster {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	c := &weightedHTTPCluster{configure: configure, maxEntry: maxEntry, maxBatch: maxBatch, maxSnapshotChunk: maxSnapshotChunk, capabilities: map[string][]Capability{}, batches: map[string][][]int{}, installChunks: map[string][]int{}, t: t, members: members, nodes: map[string]*Node{}, machines: map[string]*weightedTestMachine{}, dirs: map[string]string{}, servers: map[string]*httptest.Server{}, blocked: map[string]bool{}, client: &http.Client{Timeout: time.Second}, ctx: ctx, cancel: cancel}
	for _, m := range members {
		id := m.ID
		c.dirs[id] = filepath.Join(t.TempDir(), id)
		c.servers[id] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
			c.mu.Lock()
			n := c.nodes[id]
			c.mu.Unlock()
			if n == nil {
				http.Error(w, "offline", 503)
				return
			}
			var req Request
			if err := json.NewDecoder(io.LimitReader(q.Body, 16<<20)).Decode(&req); err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			resp, err := n.Handle(q.Context(), q.Header.Get("X-Test-From"), req)
			if err != nil {
				http.Error(w, err.Error(), 503)
				return
			}
			_ = json.NewEncoder(w).Encode(resp)
		}))
	}
	t.Cleanup(func() {
		cancel()
		for _, m := range members {
			c.mu.Lock()
			n := c.nodes[m.ID]
			c.mu.Unlock()
			if n != nil {
				_ = n.Close()
			}
		}
		for _, s := range c.servers {
			s.Close()
		}
		c.client.CloseIdleConnections()
	})
	for _, m := range members {
		c.start(m.ID, false)
	}
	return c
}
func (c *weightedHTTPCluster) start(id string, fresh bool) {
	c.t.Helper()
	if fresh {
		if err := os.RemoveAll(c.dirs[id]); err != nil {
			c.t.Fatal(err)
		}
	}
	machine := &weightedTestMachine{data: map[uint64]string{}}
	cfg := Config{Bootstrap: !fresh, Directory: c.dirs[id], ClusterID: "weighted-test", NodeID: id, Members: c.members, Apply: machine.apply, RestoreSnapshot: machine.restore, ElectionTimeout: 180 * time.Millisecond, HeartbeatInterval: 25 * time.Millisecond, RPCTimeout: 100 * time.Millisecond, MaxBatchEntries: 3, MaxEntryBytes: c.maxEntry, MaxBatchBytes: c.maxBatch, MaxSnapshotChunkBytes: c.maxSnapshotChunk}
	c.mu.Lock()
	cfg.Capabilities = cloneCapabilities(c.capabilities[id])
	c.mu.Unlock()
	if c.maxBatch > 0 {
		cfg.MaxBatchEntries = 64
	}
	cfg.Call = func(ctx context.Context, target string, req Request) (Response, error) {
		c.mu.Lock()
		blocked := c.blocked[id+":"+target]
		delay := c.rpcDelay
		responseHook := c.responseHook
		requestHook := c.requestHook
		server := c.servers[target]
		if !blocked && req.Operation == "append" && len(req.Entries) > 0 {
			sizes := []int{}
			for _, entry := range req.Entries {
				sizes = append(sizes, len(entry.Data))
			}
			c.batches[target] = append(c.batches[target], sizes)
		}
		if !blocked && req.Operation == "install_snapshot" && req.Snapshot != nil {
			c.installChunks[target] = append(c.installChunks[target], len(req.Snapshot.Data))
		}
		c.mu.Unlock()
		if blocked {
			return Response{}, errors.New("partition")
		}
		if requestHook != nil {
			var err error
			req, err = requestHook(ctx, id, target, req)
			if err != nil {
				return Response{}, err
			}
		}
		if delay > 0 {
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return Response{}, ctx.Err()
			case <-timer.C:
			}
		}
		b, _ := json.Marshal(req)
		q, err := http.NewRequestWithContext(ctx, "POST", server.URL, bytes.NewReader(b))
		if err != nil {
			return Response{}, err
		}
		q.Header.Set("X-Test-From", id)
		resp, err := c.client.Do(q)
		if err != nil {
			return Response{}, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			return Response{}, fmt.Errorf("peer status %d", resp.StatusCode)
		}
		var response Response
		err = json.NewDecoder(resp.Body).Decode(&response)
		if err == nil && responseHook != nil {
			return responseHook(ctx, id, target, req, response)
		}
		return response, err
	}
	if c.configure != nil {
		c.configure(&cfg)
	}
	n, err := Open(cfg)
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.nodes[id] = n
	c.machines[id] = machine
	c.mu.Unlock()
	if err = n.Start(c.ctx); err != nil {
		c.t.Fatal(err)
	}
}
func (c *weightedHTTPCluster) stop(id string) {
	c.mu.Lock()
	n := c.nodes[id]
	c.nodes[id] = nil
	c.mu.Unlock()
	if n != nil {
		if err := n.Close(); err != nil {
			c.t.Fatal(err)
		}
	}
}
func (c *weightedHTTPCluster) partition(groups ...[]string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.blocked = map[string]bool{}
	for i, a := range groups {
		for j, b := range groups {
			if i == j {
				continue
			}
			for _, x := range a {
				for _, y := range b {
					c.blocked[x+":"+y] = true
				}
			}
		}
	}
}
func (c *weightedHTTPCluster) heal() { c.mu.Lock(); c.blocked = map[string]bool{}; c.mu.Unlock() }
func weightedWait(t testing.TB, condition func() bool) {
	t.Helper()
	deadline := time.NewTimer(8 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		if condition() {
			return
		}
		select {
		case <-deadline.C:
			t.Fatal("weighted raft condition timed out")
		case <-tick.C:
		}
	}
}
func (c *weightedHTTPCluster) leader(ids ...string) *Node {
	c.t.Helper()
	var leader *Node
	weightedWait(c.t, func() bool {
		for _, id := range ids {
			c.mu.Lock()
			n := c.nodes[id]
			c.mu.Unlock()
			if n != nil && n.Status().Role == "leader" {
				ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
				err := n.ReadBarrier(ctx)
				cancel()
				if err == nil {
					leader = n
					return true
				}
			}
		}
		return false
	})
	return leader
}
func weightedPropose(t *testing.T, n *Node, payload string) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	index, err := n.Propose(ctx, []byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	return index
}

func TestWeightedRaftHTTPQuorumAndEmptyDiskRebuild(t *testing.T) {
	c := newWeightedHTTPCluster(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}})
	leader := c.leader("a", "b", "c")
	for i := 0; i < 14; i++ {
		weightedPropose(t, leader, fmt.Sprintf("object-%02d", i))
	}
	var follower string
	for _, id := range []string{"a", "b", "c"} {
		if c.nodes[id] != leader {
			follower = id
			break
		}
	}
	expected := c.machines[leader.cfg.NodeID].snapshot()
	weightedWait(t, func() bool { return reflect.DeepEqual(expected, c.machines[follower].snapshot()) })
	c.stop(follower)
	c.start(follower, true)
	weightedWait(t, func() bool {
		return c.nodes[follower].Status().VotingReady && reflect.DeepEqual(expected, c.machines[follower].snapshot())
	})
	recovered := c.nodes[follower]
	recovered.mu.Lock()
	vote := recovered.state.VotedFor
	certified := recovered.leader
	recovered.mu.Unlock()
	if vote == "" || vote != certified {
		t.Fatal("recovered voter forgot certified leader vote")
	}
	var candidate string
	for _, m := range c.members {
		if m.ID != follower && m.ID != certified {
			candidate = m.ID
		}
	}
	q := Request{Operation: "vote", ClusterID: recovered.cfg.ClusterID, ConfigHash: recovered.Status().ConfigHash, NodeID: candidate, Term: recovered.Status().Term, LastLogIndex: recovered.Status().Last, LastLogTerm: recovered.Status().Term}
	response, voteErr := recovered.Handle(context.Background(), candidate, q)
	if voteErr != nil || response.VoteGranted {
		t.Fatalf("recovered voter double-voted within certified term: %v %v", response, voteErr)
	}

	// Reopen retained WAL with an empty native machine: every committed command
	// must replay even though an earlier process applied it before stopping.
	c.stop(follower)
	c.start(follower, false)
	weightedWait(t, func() bool { return reflect.DeepEqual(expected, c.machines[follower].snapshot()) })
	stableTerm := leader.Status().Term
	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		if err := leader.ReadBarrier(ctx); err != nil {
			t.Fatal(err)
		}
		cancel()
	}
	if leader.Status().Term != stableTerm {
		t.Fatal("stable leader term changed")
	}
}

func TestWeightedRaftFollowerApplyPrefetchKeepsOrderedPrefix(t *testing.T) {
	c := newWeightedHTTPCluster(t, []Member{{"a", 1, 1}, {"b", 1, 1}, {"c", 1, 1}})
	leader := c.leader("a", "b", "c")
	leaderID := leader.cfg.NodeID
	var follower string
	for _, member := range c.members {
		if member.ID != leaderID {
			follower = member.ID
			break
		}
	}
	var peers []string
	for _, member := range c.members {
		if member.ID != follower {
			peers = append(peers, member.ID)
		}
	}
	c.partition([]string{follower}, peers)
	const commands = 11
	for i := 0; i < commands; i++ {
		weightedPropose(t, leader, fmt.Sprintf("prefetch-%02d", i))
	}
	c.heal()
	weightedWait(t, func() bool {
		return len(c.machines[follower].snapshot()) == commands
	})
	order := c.machines[follower].appliedOrder()
	if len(order) != commands {
		t.Fatalf("follower applied %d commands, want %d", len(order), commands)
	}
	first := order[0]
	for i, index := range order {
		want := first + uint64(i)
		if index != want {
			t.Fatalf("follower apply order[%d] = %d, want %d", i, index, want)
		}
	}
}

func TestWeightedRaftWeightsOverrideNodeCountAndPriorityZero(t *testing.T) {
	c := newWeightedHTTPCluster(t, []Member{{"heavy", 5, 1}, {"b", 1, 20}, {"c", 1, 0}})
	leader := c.leader("heavy", "b")
	weightedPropose(t, leader, "before-partition")
	c.partition([]string{"heavy"}, []string{"b", "c"})
	heavy := c.leader("heavy")
	weightedPropose(t, heavy, "weighted-majority")
	for _, id := range []string{"b", "c"} {
		ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		index, err := c.nodes[id].Propose(ctx, []byte("forbidden"))
		cancel()
		if err == nil {
			t.Fatalf("two low-weight nodes committed index %d", index)
		}
	}
	if c.nodes["c"].Status().Role == "leader" {
		t.Fatal("priority zero campaigned")
	}
	expected := c.machines["heavy"].snapshot()
	c.heal()
	weightedWait(t, func() bool {
		return reflect.DeepEqual(expected, c.machines["b"].snapshot()) && reflect.DeepEqual(expected, c.machines["c"].snapshot())
	})
}
func TestWeightedRaftPartitionedLeaderCannotReadAndConflictingTailReplaced(t *testing.T) {
	c := newWeightedHTTPCluster(t, []Member{{"a", 1, 1}, {"b", 1, 1}, {"c", 1, 1}})
	old := c.leader("a", "b", "c")
	weightedPropose(t, old, "committed")
	oldID := old.cfg.NodeID
	var others []string
	for _, m := range c.members {
		if m.ID != oldID {
			others = append(others, m.ID)
		}
	}
	c.partition([]string{oldID}, others)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Millisecond)
	index, err := old.Propose(ctx, []byte("uncommitted-tail"))
	cancel()
	if index == 0 || !errors.Is(err, ErrIndeterminate) {
		t.Fatalf("timeout outcome %d %v", index, err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 150*time.Millisecond)
	err = old.ReadBarrier(ctx)
	cancel()
	if err == nil {
		t.Fatal("partitioned leader passed linearizable read barrier")
	}
	next := c.leader(others...)
	weightedPropose(t, next, "majority-survives")
	expected := c.machines[next.cfg.NodeID].snapshot()
	c.heal()
	weightedWait(t, func() bool { return reflect.DeepEqual(expected, c.machines[oldID].snapshot()) })
	if c.nodes[oldID].Status().Term <= 1 {
		t.Fatal("old leader did not learn new term")
	}
	for _, value := range c.machines[oldID].snapshot() {
		if value == "uncommitted-tail" {
			t.Fatal("uncommitted old leader tail applied")
		}
	}
}
func TestWeightedRaftApplyFailureFailsClosedAndCloseCancels(t *testing.T) {
	c := newWeightedHTTPCluster(t, []Member{{"a", 1, 1}})
	leader := c.leader("a")
	machine := c.machines["a"]
	machine.mu.Lock()
	machine.fail = true
	machine.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	_, err := leader.Propose(ctx, []byte("bad-native"))
	cancel()
	if err == nil {
		t.Fatal("native apply error acknowledged")
	}
	if leader.Status().Ready || leader.Status().Error == "" {
		t.Fatal("native failure did not close admission")
	}
	d := newWeightedHTTPCluster(t, []Member{{"a", 1, 1}})
	node := d.leader("a")
	blocked := make(chan struct{})
	entered := make(chan struct{}, 1)
	m := d.machines["a"]
	m.mu.Lock()
	m.block = blocked
	m.entered = entered
	m.mu.Unlock()
	result := make(chan error, 1)
	go func() { _, err := node.Propose(context.Background(), []byte("cancel-codec")); result <- err }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("apply never entered")
	}
	done := make(chan error, 1)
	go func() { done <- node.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not cancel owned Apply")
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("cancelled apply succeeded")
		}
	case <-time.After(time.Second):
		t.Fatal("proposal leaked on Close")
	}
}
func TestWeightedRaftConfigurationAndCorruptWALRejected(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Bootstrap: true, Directory: dir, ClusterID: "disk", NodeID: "a", Members: []Member{{"a", 1, 1}}, Apply: func(context.Context, uint64, uint64, []byte) error { return nil }, ElectionTimeout: 60 * time.Millisecond, HeartbeatInterval: 10 * time.Millisecond}
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = n.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	weightedWait(t, func() bool { return n.Status().Role == "leader" })
	weightedPropose(t, n, "persisted")
	if err = n.Close(); err != nil {
		t.Fatal(err)
	}
	wrong := cfg
	wrong.Members = []Member{{"a", 2, 1}}
	if x, err := Open(wrong); err == nil {
		_ = x.Close()
		t.Fatal("changed weights accepted old log")
	}
	db, err := bolt.Open(filepath.Join(dir, "weighted-raft.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(weightedLogBucket)
		k, v := b.Cursor().Last()
		var e Entry
		if err := json.Unmarshal(v, &e); err != nil {
			return err
		}
		e.Data = []byte("tampered")
		data, _ := json.Marshal(e)
		return b.Put(k, data)
	}); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	if x, err := Open(cfg); err == nil {
		_ = x.Close()
		t.Fatal("corrupt WAL silently rebuilt")
	}
}

func TestWeightedRaftPersistentVoteAndCommittedPrefixProtection(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Bootstrap: true, Directory: dir, ClusterID: "votes", NodeID: "a", Members: []Member{{"a", 1, 1}, {"b", 1, 1}, {"c", 1, 1}}, Apply: func(context.Context, uint64, uint64, []byte) error { return nil }, Call: func(context.Context, string, Request) (Response, error) {
		return Response{}, errors.New("offline")
	}, ElectionTimeout: time.Hour, HeartbeatInterval: time.Minute}
	open := func() *Node {
		n, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err = n.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		return n
	}
	n := open()
	request := func(from, operation string, term uint64) Request {
		return Request{Operation: operation, ClusterID: cfg.ClusterID, ConfigHash: n.Status().ConfigHash, NodeID: from, Term: term}
	}
	resp, err := n.Handle(context.Background(), "b", request("b", "vote", 1))
	if err != nil || !resp.VoteGranted {
		t.Fatalf("first vote %v %v", resp, err)
	}
	if err = n.Close(); err != nil {
		t.Fatal(err)
	}
	n = open()
	defer n.Close()
	resp, err = n.Handle(context.Background(), "c", request("c", "vote", 1))
	if err != nil || resp.VoteGranted {
		t.Fatalf("double vote after restart %v %v", resp, err)
	}
	_, err = n.Handle(context.Background(), "c", request("c", "pre_vote", 100))
	if err != nil || n.Status().Term != 1 {
		t.Fatal("pre-vote changed durable term")
	}
	entry := Entry{Index: 1, Term: 2, Kind: "command", Data: []byte("committed")}
	entry.Checksum = weightedEntryChecksum(entry)
	appendRequest := request("b", "append", 2)
	appendRequest.Entries = []Entry{entry}
	appendRequest.LeaderCommit = 1
	resp, err = n.Handle(context.Background(), "b", appendRequest)
	if err != nil || !resp.Success {
		t.Fatalf("append %v %v", resp, err)
	}
	weightedWait(t, func() bool { return n.Status().Applied == 1 })
	second := Entry{Index: 2, Term: 2, Kind: "command", Data: []byte("unchanged-commit")}
	second.Checksum = weightedEntryChecksum(second)
	appendRequest = request("b", "append", 2)
	appendRequest.Entries = []Entry{second}
	appendRequest.PrevLogIndex, appendRequest.PrevLogTerm = 1, 2
	appendRequest.LeaderCommit = 1
	resp, err = n.Handle(context.Background(), "b", appendRequest)
	if err != nil || !resp.Success || resp.Commit != 1 || resp.CommitTerm != 2 {
		t.Fatalf("append with unchanged commit lost validated term: %v %v", resp, err)
	}
	// Even a higher-term authenticated member cannot replace a committed slot.
	entry.Term = 3
	entry.Data = []byte("overwrite")
	entry.Checksum = weightedEntryChecksum(entry)
	appendRequest = request("c", "append", 3)
	appendRequest.Entries = []Entry{entry}
	appendRequest.LeaderCommit = 1
	resp, err = n.Handle(context.Background(), "c", appendRequest)
	if !errors.Is(err, ErrDiverged) || resp.Success {
		t.Fatalf("committed entry overwritten: %v %v", resp, err)
	}
	n.mu.Lock()
	persisted, getErr := n.entryLocked(1)
	n.mu.Unlock()
	if getErr != nil || string(persisted.Data) != "committed" || n.Status().Commit != 1 {
		t.Fatal("committed prefix changed")
	}
	before := n.Status()
	bad := request("b", "vote", before.Term+99)
	bad.ConfigHash = "wrong-config"
	_, err = n.Handle(context.Background(), "b", bad)
	if !errors.Is(err, ErrDiverged) || n.Status().Term != before.Term {
		t.Fatal("configuration mismatch affected durable term")
	}
	// A damaged committed entry must not be hidden by the same-index term reuse.
	if err = n.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(weightedLogBucket).Put(weightedKey(1), []byte("corrupt"))
	}); err != nil {
		t.Fatal(err)
	}
	appendRequest = request("b", "append", 3)
	appendRequest.PrevLogIndex, appendRequest.PrevLogTerm = 1, 2
	resp, err = n.Handle(context.Background(), "b", appendRequest)
	if err == nil || resp.Success || n.Status().Ready {
		t.Fatalf("corrupt committed entry was hidden by response reuse: %v %v ready=%v", resp, err, n.Status().Ready)
	}
}

func TestWeightedRaftReadBarrierWaitsForNativeApply(t *testing.T) {
	c := newWeightedHTTPCluster(t, []Member{{"a", 1, 1}})
	n := c.leader("a")
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	machine := c.machines["a"]
	machine.mu.Lock()
	machine.block = release
	machine.entered = entered
	machine.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	write := make(chan error, 1)
	go func() { _, err := n.Propose(ctx, []byte("native-not-durable-yet")); write <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("native apply did not begin")
	}
	if n.Status().Commit <= n.Status().Applied {
		t.Fatal("test did not create committed/native gap")
	}
	read := make(chan error, 1)
	go func() { read <- n.ReadBarrier(ctx) }()
	// Synchronize with proposal gate admission, rather than assuming a scheduler
	// delay means the read has waited for the write.
	n.mu.Lock()
	target := n.last
	n.mu.Unlock()
	if target == 0 {
		t.Fatal("missing command")
	}
	select {
	case err := <-read:
		t.Fatalf("barrier passed outstanding native apply: %v", err)
	default:
	}
	close(release)
	if err := <-write; err != nil {
		t.Fatal(err)
	}
	if err := <-read; err != nil {
		t.Fatal(err)
	}
	if n.Status().Applied != n.Status().Last {
		t.Fatal("read barrier did not cover whole local prefix")
	}
}

func TestWeightedRaftLearnerNeverVotes(t *testing.T) {
	cfg := Config{Bootstrap: true, Directory: t.TempDir(), ClusterID: "learner", NodeID: "learner", Members: []Member{{"voter", 1, 1}, {"learner", 0, 100}}, Apply: func(context.Context, uint64, uint64, []byte) error { return nil }, Call: func(context.Context, string, Request) (Response, error) {
		return Response{}, errors.New("offline")
	}, ElectionTimeout: time.Hour, HeartbeatInterval: time.Minute}
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if err = n.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	q := Request{Operation: "vote", ClusterID: cfg.ClusterID, ConfigHash: n.Status().ConfigHash, NodeID: "voter", Term: 1}
	resp, err := n.Handle(context.Background(), "voter", q)
	if err != nil || resp.VoteGranted {
		t.Fatalf("learner voted: %v %v", resp, err)
	}
	q.Operation = "pre_vote"
	q.Term = 2
	resp, err = n.Handle(context.Background(), "voter", q)
	if err != nil || resp.VoteGranted {
		t.Fatalf("learner pre-voted: %v %v", resp, err)
	}
}

func TestWeightedRaftErasedHeavyVoterCannotCreateAQuorum(t *testing.T) {
	c := newWeightedHTTPCluster(t, []Member{{"heavy", 5, 1}, {"b", 1, 1}, {"c", 1, 1}})
	leader := c.leader("heavy", "b", "c")
	weightedPropose(t, leader, "before-disk-loss")
	c.stop("heavy")
	c.start("heavy", true)
	n := c.nodes["heavy"]
	ctx, cancel := context.WithTimeout(context.Background(), 650*time.Millisecond)
	defer cancel()
	// A fresh, excluded identity cannot vote even if a member asks for a newer
	// term; no timeout can turn its missing durable votes into voting authority.
	q := Request{Operation: "vote", ClusterID: n.cfg.ClusterID, ConfigHash: n.Status().ConfigHash, NodeID: "b", Term: n.Status().Term + 1}
	resp, err := n.Handle(context.Background(), "b", q)
	if err != nil || resp.VoteGranted {
		t.Fatalf("erased voter granted vote: %v %v", resp, err)
	}
	select {
	case <-ctx.Done():
	}
	if n.Status().VotingReady || n.Status().Role == "leader" {
		t.Fatal("erased heavy voter manufactured weighted quorum")
	}
	for _, id := range []string{"heavy", "b", "c"} {
		attempt, stop := context.WithTimeout(context.Background(), 100*time.Millisecond)
		err := c.nodes[id].ReadBarrier(attempt)
		stop()
		if err == nil {
			t.Fatalf("%s admitted read after majority durable state was lost", id)
		}
	}
}

func TestInitializeWeightedRaftOfflineAndConcurrentClose(t *testing.T) {
	cfg := Config{Directory: t.TempDir(), ClusterID: "initial", NodeID: "a", Members: []Member{{"a", 1, 1}}}
	if err := Initialize(cfg); err != nil {
		t.Fatal(err)
	}
	if err := Initialize(cfg); !errors.Is(err, os.ErrExist) {
		t.Fatalf("bootstrap overwritten: %v", err)
	}
	cfg.Apply = func(context.Context, uint64, uint64, []byte) error { return nil }
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !n.Status().VotingReady || n.Status().Ready {
		t.Fatal("offline identity not provisioned or elected before Start")
	}
	var wg sync.WaitGroup
	errs := make(chan error, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); errs <- n.Close() }()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestWeightedRaftHTTPBatchBytesAndSingleLargeEntry(t *testing.T) {
	c := newWeightedHTTPClusterLimits(t, []Member{{"a", 1, 10}, {"b", 1, 1}, {"c", 1, 1}}, 64<<10, 256)
	leader := c.leader("a", "b", "c")
	follower := ""
	var majority []string
	for _, m := range c.members {
		if m.ID != leader.cfg.NodeID && follower == "" {
			follower = m.ID
		} else {
			majority = append(majority, m.ID)
		}
	}
	c.partition(majority, []string{follower})
	weightedPropose(t, leader, string(bytes.Repeat([]byte("L"), 1024)))
	for i := 0; i < 14; i++ {
		weightedPropose(t, leader, fmt.Sprintf("%02d%s", i, string(bytes.Repeat([]byte("s"), 98))))
	}
	expected := c.machines[leader.cfg.NodeID].snapshot()
	c.mu.Lock()
	c.batches[follower] = nil
	c.mu.Unlock()
	c.heal()
	weightedWait(t, func() bool { return reflect.DeepEqual(expected, c.machines[follower].snapshot()) })
	c.mu.Lock()
	batches := append([][]int(nil), c.batches[follower]...)
	c.mu.Unlock()
	large, multi := false, false
	for _, sizes := range batches {
		total := 0
		for _, size := range sizes {
			total += size
		}
		if total > 256 {
			if len(sizes) != 1 || total > 64<<10 {
				t.Fatalf("unbounded batch: %v", sizes)
			}
			large = true
		}
		if len(sizes) > 1 {
			multi = true
			if total > 256 {
				t.Fatalf("multi-entry byte limit bypassed: %v", sizes)
			}
		}
	}
	if !large || !multi {
		t.Fatalf("did not exercise large and bounded multiple entries: %v", batches)
	}
}
