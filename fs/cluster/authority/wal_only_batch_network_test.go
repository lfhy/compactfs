package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

const walBatchNetworkDomain = "lease-equivalent-ram"

// This fixture uses three authenticated TCP/WebSocket voters and independent
// synchronous Authority databases in one process. Its synthetic acquisitions
// test ordered original commands, not production lease policy, cross-host
// durability, SIGKILL recovery, or throughput.
type walBatchNetworkEvent struct {
	Sequence uint64 `json:"sequence"`
	Key      string `json:"key"`
}

type walBatchNetworkState struct {
	Sequence uint64            `json:"sequence"`
	Keys     map[string]uint64 `json:"keys"`
}

type walBatchNetworkDomainState struct {
	mu        sync.Mutex
	value     atomic.Pointer[walBatchNetworkState]
	stages    atomic.Uint64
	publishes atomic.Uint64
	discards  atomic.Uint64
	fail      bool // Fixed before starting consensus.
}

func (d *walBatchNetworkDomainState) state() walBatchNetworkState {
	if p := d.value.Load(); p != nil {
		return *p // Published maps are immutable.
	}
	return walBatchNetworkState{}
}

func walBatchNetworkApply(state *walBatchNetworkState, sequence uint64, payload []byte) error {
	var e walBatchNetworkEvent
	if err := json.Unmarshal(payload, &e); err != nil {
		return err
	}
	if e.Sequence != sequence || e.Key == "" {
		return errors.New("invalid synthetic acquisition")
	}
	if sequence <= state.Sequence {
		return nil
	}
	if _, exists := state.Keys[e.Key]; exists {
		return errors.New("duplicate synthetic acquisition")
	}
	if state.Keys == nil {
		state.Keys = make(map[string]uint64)
	}
	state.Keys[e.Key], state.Sequence = sequence, sequence
	return nil
}

func (d *walBatchNetworkDomainState) stage(_ context.Context, commands []BatchCommand) (StagedApply, error) {
	d.mu.Lock()
	d.stages.Add(1)
	old := d.state()
	next := walBatchNetworkState{Sequence: old.Sequence, Keys: make(map[string]uint64, len(old.Keys)+len(commands))}
	for k, v := range old.Keys {
		next.Keys[k] = v
	}
	finish := StagedApply{
		Publish: func() { d.value.Store(&next); d.publishes.Add(1); d.mu.Unlock() },
		Discard: func() { d.discards.Add(1); d.mu.Unlock() },
	}
	for _, command := range commands {
		if err := walBatchNetworkApply(&next, command.Sequence, command.Payload); err != nil {
			return finish, err
		}
	}
	if d.fail {
		return finish, errors.New("synthetic batch stage failure")
	}
	return finish, nil
}

func (d *walBatchNetworkDomainState) apply(ctx context.Context, seq uint64, payload []byte) error {
	p, err := d.stage(ctx, []BatchCommand{{Sequence: seq, Payload: payload}})
	if err != nil {
		p.Discard()
		return err
	}
	p.Publish()
	return nil
}

func (d *walBatchNetworkDomainState) register(a *Authority, batch bool) error {
	var err error
	if batch {
		err = a.RegisterWALOnlyBatch(walBatchNetworkDomain, d.apply, func(ctx context.Context, seq uint64, p []byte) (StagedApply, error) {
			return d.stage(ctx, []BatchCommand{{Sequence: seq, Payload: p}})
		}, d.stage)
	} else {
		// Reopen deliberately registers only the pre-batch scalar Apply API.
		err = a.Register(walBatchNetworkDomain, d.apply)
	}
	if err != nil {
		return err
	}
	if err := a.RegisterWatermark(walBatchNetworkDomain, func(context.Context) (uint64, error) { return d.state().Sequence, nil }); err != nil {
		return err
	}
	return a.RegisterSnapshotParticipant(walBatchNetworkDomain, SnapshotParticipant{
		Capture: func(_ context.Context, cut SnapshotDomain) ([]byte, error) {
			s := d.state()
			if s.Sequence != cut.Applied {
				return nil, errors.New("synthetic snapshot cut mismatch")
			}
			return json.Marshal(s)
		},
		Restore: func(_ context.Context, image SnapshotDomain) error {
			var s walBatchNetworkState
			if err := json.Unmarshal(image.Payload, &s); err != nil {
				return err
			}
			if s.Sequence != image.Applied {
				return errors.New("synthetic snapshot watermark mismatch")
			}
			d.value.Store(&s)
			return nil
		},
	})
}

type walBatchNetworkNode struct {
	a      *Authority
	d      *walBatchNetworkDomainState
	config Config
}

type walBatchNetworkFixture struct {
	ctx     context.Context
	nodes   map[string]*walBatchNetworkNode
	servers map[string]*httptest.Server
	rpc     map[string]*cluster.RPCServer
	links   map[string]*postCommitTestLink
	acks    atomic.Uint64
}

func newWALBatchNetworkFixture(t *testing.T, failLeader bool) *walBatchNetworkFixture {
	t.Helper()
	return newWALBatchNetworkFixtureWithDomains(t, failLeader, nil)
}

// register runs before consensus starts, so additional tests can supply real
// native participants without replacing the existing WAL-only fixture domain.
func newWALBatchNetworkFixtureWithDomains(t *testing.T, failLeader bool, register func(*Authority)) *walBatchNetworkFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	f := &walBatchNetworkFixture{ctx: ctx, nodes: map[string]*walBatchNetworkNode{}, servers: map[string]*httptest.Server{},
		rpc: map[string]*cluster.RPCServer{}, links: map[string]*postCommitTestLink{}}
	t.Cleanup(func() {
		cancel()
		for _, n := range f.nodes {
			if err := n.a.Close(); err != nil {
				t.Error(err)
			}
		}
		for _, link := range f.links {
			link.mu.Lock()
			if link.client != nil {
				_ = link.client.Close()
			}
			link.mu.Unlock()
		}
		for id, rpc := range f.rpc {
			stop, done := context.WithTimeout(context.Background(), time.Second)
			if err := rpc.Close(stop); err != nil {
				t.Error(err)
			}
			done()
			f.servers[id].Close()
		}
	})
	root := t.TempDir()
	members := []raft.Member{{ID: "a", Weight: 1, Priority: 10}, {ID: "b", Weight: 1}, {ID: "c", Weight: 1}}
	keys := map[string]cluster.Identity{}
	for _, m := range members {
		id := m.ID
		keys[id+"-ak"] = cluster.Identity{Principal: id, SecretAccessKey: postCommitTestSecret + id, Roles: []string{"meta"}}
		cfg := Config{Directory: filepath.Join(root, id), ClusterID: "wal-batch-authority", NodeID: id,
			PeerNodeID: "raft:wal-batch", Incarnation: "wal-batch-generation", Epoch: 7, Role: Follower, Weighted: true,
			Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1, ReplicationTimeout: 2 * time.Second}
		a, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		d := &walBatchNetworkDomainState{fail: id == "a" && failLeader}
		f.nodes[id] = &walBatchNetworkNode{a: a, d: d, config: cfg}
		if err := d.register(a, true); err != nil {
			t.Fatal(err)
		}
		if err := a.Register("native-control", func(context.Context, uint64, []byte) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if err := a.RegisterWatermark("native-control", func(context.Context) (uint64, error) { return 0, nil }); err != nil {
			t.Fatal(err)
		}
		if register != nil {
			register(a)
		}
	}
	for _, m := range members {
		id := m.ID
		rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "wal-batch-authority", NodeID: "meta", Keys: keys,
			Handler: func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
				var q raft.Request
				batch := method == "authority.raft" && json.Unmarshal(raw, &q) == nil && q.Operation == "append" && len(q.Entries) == 3
				result, err := f.nodes[id].a.HandleRPC(ctx, p, method, raw)
				if err == nil && batch {
					if response, ok := result.(raft.Response); ok && response.Success && response.MatchIndex == q.Entries[2].Index && response.Term == q.Term {
						f.acks.Add(1)
					}
				}
				return result, err
			}})
		if err != nil {
			t.Fatal(err)
		}
		f.rpc[id], f.servers[id] = rpc, httptest.NewServer(rpc)
		for _, other := range members {
			if other.ID != id {
				f.links[id+":"+other.ID] = &postCommitTestLink{}
			}
		}
	}
	for _, m := range members {
		id := m.ID
		cfg := raft.Config{Directory: filepath.Join(root, id, "raft"), ClusterID: "wal-batch", NodeID: id, Members: members,
			ElectionTimeout: 300 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 200 * time.Millisecond,
			Call: func(ctx context.Context, target string, q raft.Request) (raft.Response, error) {
				return f.call(ctx, id, target, q)
			}}
		if err := raft.Initialize(cfg); err != nil {
			t.Fatal(err)
		}
		if err := f.nodes[id].a.StartWeightedRaft(ctx, cfg, func(context.Context, Status) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	postCommitWait(t, ctx, func() bool { return f.nodes["a"].a.Status().Active }, "three-voter activation")
	return f
}

func (f *walBatchNetworkFixture) call(ctx context.Context, from, target string, q raft.Request) (raft.Response, error) {
	link := f.links[from+":"+target]
	link.mu.Lock()
	defer link.mu.Unlock()
	if link.client == nil {
		client, err := cluster.DialRPC(ctx, f.servers[target].URL, cluster.RPCClientConfig{ClusterID: "wal-batch-authority", NodeID: "meta",
			AccessKeyID: from + "-ak", SecretAccessKey: postCommitTestSecret + from})
		if err != nil {
			return raft.Response{}, err
		}
		link.client = client
	}
	var response raft.Response
	err := link.client.Call(ctx, "authority.raft", q, &response)
	if err != nil {
		select {
		case <-link.client.Done():
			link.client = nil
		default:
		}
	}
	return response, err
}

func walBatchNetworkPrepare(_ context.Context, start uint64) ([][]byte, error) {
	payloads := make([][]byte, 3)
	for i := range payloads {
		var err error
		payloads[i], err = json.Marshal(walBatchNetworkEvent{Sequence: start + uint64(i), Key: fmt.Sprintf("independent-key-%d", i)})
		if err != nil {
			return nil, err
		}
	}
	return payloads, nil
}

func walBatchNetworkAssertState(t *testing.T, d *walBatchNetworkDomainState) {
	t.Helper()
	s := d.state()
	if s.Sequence != 3 || len(s.Keys) != 3 {
		t.Fatalf("independent original events were not fully published: %+v", s)
	}
	for i := 0; i < 3; i++ {
		if s.Keys[fmt.Sprintf("independent-key-%d", i)] != uint64(i+1) {
			t.Fatalf("original event %d was lost or reordered: %+v", i, s)
		}
	}
}

func TestWALOnlyBatchNetworkThreeVotersOneAuthorityTransactionAndScalarReopen(t *testing.T) {
	f := newWALBatchNetworkFixture(t, false)
	before := map[string]uint64{}
	for id, n := range f.nodes {
		before[id] = authorityWriteTxID(t, n.a)
	}
	results, err := f.nodes["a"].a.TransactWALOnlyBatch(f.ctx, walBatchNetworkDomain, walBatchNetworkPrepare)
	if err != nil || len(results) != 3 {
		t.Fatalf("batch results=%+v err=%v", results, err)
	}
	for i, result := range results {
		if result.Sequence != uint64(i+1) || result.Epoch != 7 || result.Incarnation != "wal-batch-generation" {
			t.Fatalf("original result %d: %+v", i, result)
		}
	}
	for id, n := range f.nodes {
		postCommitWait(t, f.ctx, func() bool { return n.a.journalStatus().Applied == 3 }, id+" batch Apply")
		if delta := authorityWriteTxID(t, n.a) - before[id]; delta != 1 {
			t.Fatalf("%s Authority write transactions=%d, want 1 for 3 commands", id, delta)
		}
		walBatchNetworkAssertState(t, n.d)
		if n.d.stages.Load() != 1 || n.d.publishes.Load() != 1 || n.d.discards.Load() != 0 {
			t.Fatalf("%s did not finish exactly one batch owner", id)
		}
		t.Logf("%s: Authority Tx+1, original commands=3, batch Stage/Publish=1/1", id)
	}
	if f.acks.Load() == 0 {
		t.Fatal("no authenticated remote exact whole-tail durable Append ACK observed")
	}
	// Close every runtime before opening the exact durable bytes through only
	// the original scalar registration and offline replay path.
	for _, n := range f.nodes {
		if err := n.a.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for id, n := range f.nodes {
		reopened, err := Open(n.config)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reopened.Close() })
		d := &walBatchNetworkDomainState{}
		if err := d.register(reopened, false); err != nil {
			t.Fatal(err)
		}
		if err := reopened.ReplayDomain(f.ctx, walBatchNetworkDomain); err != nil {
			t.Fatal(err)
		}
		walBatchNetworkAssertState(t, d)
		if err := reopened.db.View(func(tx *bolt.Tx) error {
			previous := ""
			for seq := uint64(1); seq <= 3; seq++ {
				raw := tx.Bucket(entriesBucket).Get(seqKey(seq))
				var e Entry
				if err := json.Unmarshal(raw, &e); err != nil {
					return err
				}
				canonical, err := json.Marshal(e)
				if err != nil || !bytes.Equal(raw, canonical) || e.Sequence != seq || e.Previous != previous || e.Hash != entryHash(e) || e.Decision != "commit" || e.Domain != walBatchNetworkDomain {
					return errors.New("batch changed canonical independent scalar journal format")
				}
				previous = e.Hash
			}
			return nil
		}); err != nil {
			t.Fatalf("%s original scalar journal: %v", id, err)
		}
	}
}

func TestWALOnlyBatchNetworkStageFailureRetainsWholeCommittedRange(t *testing.T) {
	f := newWALBatchNetworkFixture(t, true)
	a, d := f.nodes["a"].a, f.nodes["a"].d
	results, err := a.TransactWALOnlyBatch(f.ctx, walBatchNetworkDomain, walBatchNetworkPrepare)
	if !errors.Is(err, ErrIndeterminate) || len(results) != 0 {
		t.Fatalf("committed failed Stage must be indeterminate: results=%+v err=%v", results, err)
	}
	s := walOnlyPersisted(t, a)
	if s.Last != 3 || s.Committed != 3 || s.Applied != 0 || !s.Pending || s.DomainApplied[walBatchNetworkDomain] != 0 {
		t.Fatalf("whole committed range was not retained pending: %+v", s)
	}
	if d.state().Sequence != 0 || len(d.state().Keys) != 0 || d.stages.Load() != 1 || d.publishes.Load() != 0 || d.discards.Load() != 1 {
		t.Fatal("failed batch published partial domain state or leaked staged ownership")
	}
	for seq := uint64(1); seq <= 3; seq++ {
		e, err := a.getEntry(seq)
		if err != nil || e.Sequence != seq || e.Decision != "commit" || e.Hash != entryHash(e) {
			t.Fatalf("original committed event %d missing: %+v err=%v", seq, e, err)
		}
	}
	if f.acks.Load() == 0 {
		t.Fatal("failure fixture did not actually observe a remote whole-tail ACK")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(f.nodes["a"].config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	replayed := &walBatchNetworkDomainState{}
	if err := replayed.register(reopened, false); err != nil {
		t.Fatal(err)
	}
	if err := reopened.ReplayDomain(f.ctx, walBatchNetworkDomain); err != nil {
		t.Fatal(err)
	}
	walBatchNetworkAssertState(t, replayed)
	if after := reopened.journalStatus(); !after.Pending || after.Applied != 0 || after.Committed != 3 {
		t.Fatalf("offline reconstruction improperly advanced persistent Apply: %+v", after)
	}
}

func TestWALOnlyBatchNetworkAdmissionRejectsBeforeProposal(t *testing.T) {
	f := newWALBatchNetworkFixture(t, false)
	a := f.nodes["a"].a
	fault := errors.New("prepare fixture failure")
	for _, tc := range []struct {
		name    string
		domain  string
		prepare PrepareBatchFunc
		wantErr error
		calls   int
	}{
		{name: "empty", prepare: func(context.Context, uint64) ([][]byte, error) { return nil, nil }, calls: 1},
		{name: "65-entries", prepare: func(context.Context, uint64) ([][]byte, error) { return make([][]byte, 65), nil }, calls: 1},
		{name: "encoded-byte-limit", prepare: func(context.Context, uint64) ([][]byte, error) {
			// Each payload fits MaxEntryBytes and the sum of payload bytes is
			// below 8 MiB, but original JSON/base64 commands exceed 8 MiB.
			return [][]byte{make([]byte, 3<<20), make([]byte, 3<<20)}, nil
		}, calls: 1},
		{name: "prepare-error", prepare: func(context.Context, uint64) ([][]byte, error) { return nil, fault }, wantErr: fault, calls: 1},
		{name: "unregistered", domain: "missing", prepare: walBatchNetworkPrepare},
		{name: "native-domain", domain: "native-control", prepare: walBatchNetworkPrepare},
		{name: "nil-prepare"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before, calls := authorityWriteTxID(t, a), 0
			domain := tc.domain
			if domain == "" {
				domain = walBatchNetworkDomain
			}
			var prepare PrepareBatchFunc
			if tc.prepare != nil {
				prepare = func(ctx context.Context, seq uint64) ([][]byte, error) { calls++; return tc.prepare(ctx, seq) }
			}
			results, err := a.TransactWALOnlyBatch(f.ctx, domain, prepare)
			if err == nil || len(results) != 0 || (tc.wantErr != nil && !errors.Is(err, tc.wantErr)) || calls != tc.calls {
				t.Fatalf("rejection results=%+v err=%v prepare=%d want=%d", results, err, calls, tc.calls)
			}
			if a.journalStatus().Last != 0 || authorityWriteTxID(t, a) != before || a.RaftStatus().Last != a.RaftStatus().Commit {
				t.Fatal("rejected plan appended or persisted application commands")
			}
		})
	}
	for _, phase := range []string{"before-admission", "during-prepare"} {
		t.Run("cancel-"+phase, func(t *testing.T) {
			ctx, cancel := context.WithCancel(f.ctx)
			defer cancel()
			calls, before := 0, authorityWriteTxID(t, a)
			if phase == "before-admission" {
				cancel()
			}
			results, err := a.TransactWALOnlyBatch(ctx, walBatchNetworkDomain, func(ctx context.Context, seq uint64) ([][]byte, error) {
				calls++
				cancel()
				return walBatchNetworkPrepare(ctx, seq)
			})
			want := 1
			if phase == "before-admission" {
				want = 0
			}
			if !errors.Is(err, context.Canceled) || len(results) != 0 || calls != want || authorityWriteTxID(t, a) != before || a.journalStatus().Last != 0 {
				t.Fatalf("cancel reached proposal: results=%+v err=%v prepares=%d", results, err, calls)
			}
		})
	}
	for _, id := range []string{"b", "c"} {
		calls := 0
		_, err := f.nodes[id].a.TransactWALOnlyBatch(f.ctx, walBatchNetworkDomain, func(ctx context.Context, seq uint64) ([][]byte, error) {
			calls++
			return walBatchNetworkPrepare(ctx, seq)
		})
		if !errors.Is(err, ErrNotLeader) || calls != 0 {
			t.Fatalf("follower %s ran prepare: err=%v prepares=%d", id, err, calls)
		}
	}
	t.Run("term-changed-before-prepare", func(t *testing.T) {
		// Deliver an authenticated higher-term vote request while the real
		// client attempt is paused at its admission boundary. b is a static
		// voter with zero campaign priority: it cannot win this vote, but the
		// received higher term still retires a's previous activation.
		old := a.RaftStatus()
		before, calls := authorityWriteTxID(t, a), 0
		a.afterTransactStatus = func(Status) {
			response, err := f.call(f.ctx, "b", "a", raft.Request{Operation: "vote", ClusterID: "wal-batch",
				ConfigHash: old.ConfigHash, NodeID: "b", Term: old.Term + 1, LastLogIndex: old.Last, LastLogTerm: old.Term})
			if err != nil || response.Term != old.Term+1 || response.VoteGranted {
				t.Fatalf("higher term was not actually received: response=%+v err=%v", response, err)
			}
		}
		defer func() { a.afterTransactStatus = nil }()
		results, err := a.TransactWALOnlyBatch(f.ctx, walBatchNetworkDomain, func(ctx context.Context, seq uint64) ([][]byte, error) {
			calls++
			return walBatchNetworkPrepare(ctx, seq)
		})
		if !errors.Is(err, ErrNotLeader) || len(results) != 0 || calls != 0 || authorityWriteTxID(t, a) != before || a.journalStatus().Last != 0 {
			t.Fatalf("stale activated term reached prepare: results=%+v err=%v prepares=%d", results, err, calls)
		}
	})
}

func TestWALOnlyBatchNetworkUnstartedAndNonWeightedRejectBeforePrepare(t *testing.T) {
	for _, weighted := range []bool{true, false} {
		t.Run(fmt.Sprintf("weighted-%t", weighted), func(t *testing.T) {
			a, err := Open(Config{Directory: t.TempDir(), ClusterID: "batch-no-runtime", NodeID: "a", PeerNodeID: "b",
				Incarnation: "batch-no-runtime-generation", Epoch: 1, Role: Leader, Weighted: weighted})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = a.Close() })
			calls, before := 0, authorityWriteTxID(t, a)
			_, err = a.TransactWALOnlyBatch(t.Context(), walBatchNetworkDomain, func(context.Context, uint64) ([][]byte, error) {
				calls++
				return nil, nil
			})
			if !errors.Is(err, ErrNotReady) || calls != 0 || authorityWriteTxID(t, a) != before {
				t.Fatalf("unsupported runtime ran prepare: weighted=%t err=%v prepares=%d", weighted, err, calls)
			}
		})
	}
}
