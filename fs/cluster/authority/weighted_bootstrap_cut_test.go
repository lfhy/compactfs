package authority

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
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

// These tests exercise actual weighted Raft and original native Apply/Sync.
// Channels pause existing transaction/callback boundaries, never manufacture
// a quorum, Status, activeTerm, or persisted entry. They are same-process
// correctness regressions, not product, physical failure, or throughput tests.
type weightedBootstrapNativeFixture struct {
	a     *Authority
	db    *bolt.DB
	calls atomic.Uint64
}

func newWeightedBootstrapNativeFixture(t *testing.T, activate func(context.Context, *Authority) error) *weightedBootstrapNativeFixture {
	t.Helper()
	root := t.TempDir()
	a, err := Open(Config{
		Directory: filepath.Join(root, "authority"), ClusterID: "bootstrap-cut", NodeID: "a", PeerNodeID: "raft:bootstrap-cut",
		Incarnation: "bootstrap-generation", Epoch: 1, Role: Follower, Weighted: true,
		Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1, ReplicationTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	f := &weightedBootstrapNativeFixture{a: a}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
		if f.db != nil {
			if err := f.db.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	f.db, err = bolt.Open(filepath.Join(root, "native.db"), 0600, &bolt.Options{NoSync: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Register("native-bootstrap", func(ctx context.Context, seq uint64, payload []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		f.calls.Add(1)
		if err := f.db.Update(func(tx *bolt.Tx) error {
			b, err := tx.CreateBucketIfNotExists([]byte("native"))
			if err != nil {
				return err
			}
			if previous := b.Get([]byte("seq")); len(previous) == 8 && binary.BigEndian.Uint64(previous) >= seq {
				return nil
			}
			var encoded [8]byte
			binary.BigEndian.PutUint64(encoded[:], seq)
			if err := b.Put([]byte("seq"), encoded[:]); err != nil {
				return err
			}
			return b.Put([]byte("payload"), payload)
		}); err != nil {
			return err
		}
		return f.db.Sync()
	}); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("native-bootstrap", func(context.Context) (uint64, error) {
		seq, _, err := f.readNative()
		return seq, err
	}); err != nil {
		t.Fatal(err)
	}
	cfg := raft.Config{
		Directory: filepath.Join(a.cfg.Directory, "raft"), ClusterID: "bootstrap-cut", NodeID: "a",
		Members:         []raft.Member{{ID: "a", Weight: 1, Priority: 1}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
	}
	if err := raft.Initialize(cfg); err != nil {
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(t.Context(), cfg, func(ctx context.Context, _ Status) error {
		if activate != nil {
			return activate(ctx, a)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *weightedBootstrapNativeFixture) readNative() (uint64, string, error) {
	var seq uint64
	var payload string
	err := f.db.View(func(tx *bolt.Tx) error {
		if b := tx.Bucket([]byte("native")); b != nil {
			if value := b.Get([]byte("seq")); len(value) == 8 {
				seq = binary.BigEndian.Uint64(value)
			}
			payload = string(b.Get([]byte("payload")))
		}
		return nil
	})
	return seq, payload, err
}

func weightedBootstrapWait(t *testing.T, label string, fn func() bool) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for !fn() {
		select {
		case <-deadline.C:
			t.Fatalf("fixture timeout waiting for %s", label)
		case <-tick.C:
		}
	}
}

func weightedBootstrapLogCut(t *testing.T, f *weightedBootstrapNativeFixture, stage string, extra any) {
	t.Helper()
	var disk Status
	if err := f.a.db.View(func(tx *bolt.Tx) error { return json.Unmarshal(tx.Bucket(stateBucket).Get(stateKey), &disk) }); err != nil {
		t.Fatal(err)
	}
	seq, payload, err := f.readNative()
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(map[string]any{
		"stage": stage, "journal_ram": f.a.journalStatus(), "journal_disk": disk, "raft": f.a.RaftStatus(),
		"native_seq": seq, "native_payload": payload, "native_calls": f.calls.Load(), "extra": extra,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("BOOTSTRAP_CUT %s", data)
}

func weightedBootstrapPauseFirstJournal(t *testing.T, a *Authority) (<-chan struct{}, func()) {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var calls atomic.Uint64
	unblock := func() { once.Do(func() { close(release) }) }
	a.afterJournalTxBeforeRAM = func() {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
	}
	t.Cleanup(unblock)
	return entered, unblock
}

func weightedBootstrapReceive(t *testing.T, done <-chan error, label string) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("fixture timeout waiting for %s", label)
		return nil
	}
}

func weightedBootstrapAssertFirst(t *testing.T, f *weightedBootstrapNativeFixture) {
	t.Helper()
	s := f.a.journalStatus()
	seq, payload, err := f.readNative()
	if err != nil || s.Last != 1 || s.Committed != 1 || s.Applied != 1 || s.Pending ||
		seq != 1 || payload != "first-payload" || f.calls.Load() != 1 {
		t.Errorf("first committed seed changed: journal=%+v native=%d/%q calls=%d error=%v", s, seq, payload, f.calls.Load(), err)
	}
}

func TestWeightedBootstrapRejectsCutChangedDuringReactivation(t *testing.T) {
	f := newWeightedBootstrapNativeFixture(t, nil)
	weightedBootstrapWait(t, "initial real activation", func() bool { return f.a.Status().Active })
	initial := f.a.Status()
	entered, releaseFirst := weightedBootstrapPauseFirstJournal(t, f.a)
	firstCtx, cancelFirst := context.WithCancel(t.Context())
	defer cancelFirst()
	first := make(chan error, 1)
	go func() { _, err := f.a.Commit(firstCtx, "native-bootstrap", []byte("first-payload")); first <- err }()
	select {
	case <-entered:
	case err := <-first:
		t.Fatalf("first escaped journal gate: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("fixture did not reach journal gate")
	}
	cancelFirst()
	if err := weightedBootstrapReceive(t, first, "cancelled first caller"); !errors.Is(err, context.Canceled) || !errors.Is(err, ErrIndeterminate) {
		t.Fatalf("first caller did not leave an actual committed FSM: %v", err)
	}
	captured, releaseStatus := make(chan Status, 1), make(chan struct{})
	var statusOnce sync.Once
	unblockStatus := func() { statusOnce.Do(func() { close(releaseStatus) }) }
	t.Cleanup(unblockStatus)
	f.a.afterTransactStatus = func(s Status) { captured <- s; <-releaseStatus }
	secondCtx, cancelSecond := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancelSecond()
	second := make(chan error, 1)
	go func() { second <- f.a.Bootstrap(secondCtx, "native-bootstrap", []byte("different-bootstrap-seed")) }()
	var old Status
	select {
	case old = <-captured:
	case err := <-second:
		t.Fatalf("Bootstrap escaped status capture: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("fixture did not capture Bootstrap cut")
	}
	if old.Last != 0 || old.Committed != 0 || old.Applied != 0 {
		t.Fatalf("fixture did not capture old zero cut: %+v", old)
	}
	releaseFirst()
	weightedBootstrapWait(t, "actual first FSM and same-term reactivation", func() bool {
		s, v := f.a.Status(), f.a.RaftStatus()
		return s.Active && s.Term == initial.Term && s.Activation > initial.Activation && s.Last == 1 && s.Applied == 1 && v.Commit == v.Applied
	})
	before := f.a.RaftStatus()
	weightedBootstrapLogCut(t, f, "stale-zero-before-resume", old)
	unblockStatus()
	err := weightedBootstrapReceive(t, second, "stale Bootstrap")
	after := f.a.RaftStatus()
	weightedBootstrapLogCut(t, f, "stale-zero-returned", map[string]any{"error": reentryErrString(err), "before": before, "captured": old})
	if !errors.Is(err, ErrNotReady) {
		t.Errorf("stale Bootstrap must reject before proposal: error=%v", err)
	}
	if after.Last != before.Last || after.Commit != before.Commit || after.Applied != before.Applied || after.Error != "" {
		t.Errorf("stale Bootstrap appended a conflicting sequence after actual reactivation: before=%+v after=%+v", before, after)
	}
	weightedBootstrapAssertFirst(t, f)
	if after.Error != "" {
		return // Keep the real poisoned old-source evidence; no fictional recovery.
	}
	f.a.afterTransactStatus = nil
	if err := f.a.Bootstrap(secondCtx, "native-bootstrap", []byte("existing-history-no-op")); err != nil {
		t.Errorf("fresh existing history Bootstrap: %v", err)
	}
	if v := f.a.RaftStatus(); v.Last != before.Last || v.Commit != before.Commit || v.Applied != before.Applied {
		t.Errorf("existing history appended another seed: %+v", v)
	}
}

func TestWeightedBootstrapRejectsUnchangedCutWithCommittedApplyGap(t *testing.T) {
	activationEntered, releaseActivation := make(chan struct{}), make(chan struct{})
	var activationOnce sync.Once
	unblockActivation := func() { activationOnce.Do(func() { close(releaseActivation) }) }
	var enteredOnce sync.Once
	f := newWeightedBootstrapNativeFixture(t, func(ctx context.Context, _ *Authority) error {
		enteredOnce.Do(func() { close(activationEntered) })
		select {
		case <-releaseActivation:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	t.Cleanup(unblockActivation)
	select {
	case <-activationEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("fixture activation callback did not enter after actual barrier")
	}
	// The real callback owns no Raft proposal token here. Keep it pending so
	// the background activation loop cannot take a barrier ahead of Bootstrap.
	if s := f.a.Status(); s.Active || !s.Ready || s.Role != Leader {
		t.Fatalf("fixture must be a real Ready leader before Active: %+v", s)
	}
	entered, releaseFirst := weightedBootstrapPauseFirstJournal(t, f.a)
	firstCtx, cancelFirst := context.WithCancel(t.Context())
	defer cancelFirst()
	first := make(chan error, 1)
	go func() { first <- f.a.Bootstrap(firstCtx, "native-bootstrap", []byte("first-payload")) }()
	select {
	case <-entered:
	case err := <-first:
		t.Fatalf("legitimate pre-Active Bootstrap never reached original native path: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("fixture did not reach first Bootstrap journal gate")
	}
	cancelFirst()
	if err := weightedBootstrapReceive(t, first, "first pre-Active Bootstrap cancellation"); !errors.Is(err, context.Canceled) || !errors.Is(err, ErrIndeterminate) {
		t.Fatalf("first Bootstrap error: %v", err)
	}
	before := f.a.RaftStatus()
	s := f.a.transactStatus()
	if before.Role != "leader" || !before.Ready || before.Commit <= before.Applied || s.Last != 0 || s.Committed != 0 || s.Applied != 0 {
		t.Fatalf("fixture lacks unchanged zero cut with actual committed Apply gap: journal=%+v raft=%+v", s, before)
	}
	weightedBootstrapLogCut(t, f, "committed-gap-before-second", nil)
	secondCtx, cancelSecond := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancelSecond()
	second := make(chan error, 1)
	go func() { second <- f.a.Bootstrap(secondCtx, "native-bootstrap", []byte("different-bootstrap-seed")) }()
	var err error
	returned, appended := false, false
	weightedBootstrapWait(t, "second rejection or actual appended duplicate", func() bool {
		select {
		case err = <-second:
			returned = true
		default:
		}
		appended = f.a.RaftStatus().Last > before.Last
		return returned || appended
	})
	during := f.a.RaftStatus()
	weightedBootstrapLogCut(t, f, "committed-gap-while-first-still-blocked", map[string]any{"returned": returned, "appended": appended, "error": reentryErrString(err)})
	if s := f.a.transactStatus(); s.Last != 0 || s.Committed != 0 || s.Applied != 0 {
		t.Fatalf("fixture released first FSM too soon: %+v", s)
	}
	releaseFirst()
	if !returned {
		err = weightedBootstrapReceive(t, second, "appended old Bootstrap after first FSM release")
	}
	weightedBootstrapLogCut(t, f, "committed-gap-second-returned", map[string]any{"error": reentryErrString(err), "during": during})
	if !returned || !errors.Is(err, ErrNotReady) {
		t.Errorf("incomplete prefix must reject before first FSM release: returned=%t appended=%t error=%v", returned, appended, err)
	}
	if during.Last != before.Last || during.Commit != before.Commit {
		t.Errorf("unchanged Authority scalars admitted a duplicate seed behind committed Apply: before=%+v during=%+v", before, during)
	}
	if f.a.RaftStatus().Error != "" {
		weightedBootstrapAssertFirst(t, f)
		return
	}
	unblockActivation()
	weightedBootstrapWait(t, "original first seed completion and activation", func() bool { return f.a.Status().Active })
	weightedBootstrapAssertFirst(t, f)
	if err := f.a.Check(secondCtx); err != nil {
		t.Errorf("original proposal/read quorum path no longer usable: %v", err)
	}
}

// Like the existing WAL-only network fixture, this uses three independent
// databases and actual authenticated TCP/WebSocket RPC. Only its initial
// activation callback is paused, after its real quorum barrier has completed.
func newWeightedBootstrapTailFixture(t *testing.T) (*walBatchNetworkFixture, map[string]raft.Config, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	f := &walBatchNetworkFixture{ctx: ctx, nodes: map[string]*walBatchNetworkNode{}, servers: map[string]*httptest.Server{},
		rpc: map[string]*cluster.RPCServer{}, links: map[string]*postCommitTestLink{}}
	entered, release := make(chan struct{}), make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(func() {
		unblock()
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
		cfg := Config{Directory: filepath.Join(root, id), ClusterID: "wal-batch-authority", NodeID: id, PeerNodeID: "raft:wal-batch",
			Incarnation: "wal-batch-generation", Epoch: 7, Role: Follower, Weighted: true,
			Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1, ReplicationTimeout: 10 * time.Second}
		a, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		d := &walBatchNetworkDomainState{}
		f.nodes[id] = &walBatchNetworkNode{a: a, d: d, config: cfg}
		if err := d.register(a, true); err != nil {
			t.Fatal(err)
		}
	}
	for _, m := range members {
		id := m.ID
		rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "wal-batch-authority", NodeID: "meta", Keys: keys,
			Handler: func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
				return f.nodes[id].a.HandleRPC(ctx, p, method, raw)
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
	configs := map[string]raft.Config{}
	for _, m := range members {
		id := m.ID
		cfg := raft.Config{Directory: filepath.Join(root, id, "raft"), ClusterID: "wal-batch", NodeID: id, Members: members,
			ElectionTimeout: 300 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
			Call: func(ctx context.Context, target string, q raft.Request) (raft.Response, error) {
				return f.call(ctx, id, target, q)
			}}
		configs[id] = cfg
		if err := raft.Initialize(cfg); err != nil {
			t.Fatal(err)
		}
		if err := f.nodes[id].a.StartWeightedRaft(ctx, cfg, func(ctx context.Context, _ Status) error {
			if id != "a" {
				return nil
			}
			enterOnce.Do(func() { close(entered) })
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("fixture did not complete initial actual three-voter quorum")
	}
	return f, configs, unblock
}

func TestWeightedBootstrapRejectsPreservedUncommittedTail(t *testing.T) {
	f, configs, releaseActivation := newWeightedBootstrapTailFixture(t)
	a := f.nodes["a"].a
	initial := a.RaftStatus()
	if initial.Role != "leader" || !initial.Ready || initial.Last != initial.Commit || initial.Commit != initial.Applied || a.Status().Active {
		t.Fatalf("fixture lacks actual complete pre-Active leader: %+v", initial)
	}
	for _, id := range []string{"b", "c"} {
		stop, done := context.WithTimeout(t.Context(), 2*time.Second)
		err := f.rpc[id].Close(stop)
		done()
		if err != nil {
			t.Fatal(err)
		}
		f.servers[id].Close()
	}
	encode := func(key string) []byte {
		data, err := json.Marshal(walBatchNetworkEvent{Sequence: 1, Key: key})
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	firstCtx, cancelFirst := context.WithTimeout(t.Context(), 200*time.Millisecond)
	err := a.Bootstrap(firstCtx, walBatchNetworkDomain, encode("uncommitted-first"))
	cancelFirst()
	if !errors.Is(err, ErrIndeterminate) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first actual no-majority proposal did not leave through cancellation: %v", err)
	}
	before, journal := a.RaftStatus(), a.journalStatus()
	if before.Role != "leader" || !before.Ready || before.Last <= before.Commit || before.Commit != before.Applied ||
		journal.Last != 0 || journal.Committed != 0 || journal.Applied != 0 {
		t.Fatalf("fixture did not preserve a real uncommitted tail: journal=%+v raft=%+v", journal, before)
	}
	secondCtx, cancelSecond := context.WithTimeout(t.Context(), 500*time.Millisecond)
	err = a.Bootstrap(secondCtx, walBatchNetworkDomain, encode("different-uncommitted-seed"))
	cancelSecond()
	after := a.RaftStatus()
	data, marshalErr := json.Marshal(map[string]any{"before": before, "after": after, "error": reentryErrString(err), "journal": a.journalStatus(), "applied_calls": f.nodes["a"].d.stages.Load()})
	if marshalErr != nil {
		t.Fatal(marshalErr)
	}
	t.Logf("BOOTSTRAP_UNCOMMITTED_TAIL %s", data)
	if !errors.Is(err, ErrNotReady) {
		t.Errorf("Bootstrap behind retained uncommitted tail must reject before proposal: %v", err)
	}
	if after.Last != before.Last || after.Commit != before.Commit || after.Applied != before.Applied {
		t.Errorf("Bootstrap actually appended another uncommitted sequence1 seed: before=%+v after=%+v", before, after)
	}
	if s := a.journalStatus(); s.Last != 0 || s.Committed != 0 || s.Applied != 0 || f.nodes["a"].d.stages.Load() != 0 {
		t.Errorf("no-quorum seed reached application journal or Apply: %+v", s)
	}
	releaseActivation()
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen the actual stopped WAL through its public owner, without Start or
	// elections, so durable Last/Commit evidence does not rely on RAM Status.
	reopened, err := raft.Open(a.weightedRaftConfig(configs["a"]))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Error(err)
		}
	}()
	persisted := reopened.Status()
	t.Logf("BOOTSTRAP_UNCOMMITTED_REOPEN before=%+v after=%+v reopened=%+v", before, after, persisted)
	if persisted.Last != after.Last || persisted.Commit != after.Commit || persisted.Last <= persisted.Commit {
		t.Errorf("actual closed/reopened WAL lost the retained tail: before=%+v after=%+v reopened=%+v", before, after, persisted)
	}
}

func TestWeightedBootstrapActivationBeforeActiveAndExistingHistoryNoop(t *testing.T) {
	type activationResult struct {
		before Status
		err    error
	}
	result := make(chan activationResult, 1)
	f := newWeightedBootstrapNativeFixture(t, func(ctx context.Context, a *Authority) error {
		before := a.Status()
		err := a.Bootstrap(ctx, "native-bootstrap", []byte("first-payload"))
		select {
		case result <- activationResult{before: before, err: err}:
		default:
		}
		return err
	})
	select {
	case r := <-result:
		if r.before.Active || !r.before.Ready || r.before.Role != Leader || r.err != nil {
			t.Fatalf("actual activation callback Bootstrap failed before Active: before=%+v err=%v", r.before, r.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("fixture activation Bootstrap never returned")
	}
	weightedBootstrapWait(t, "post-bootstrap actual activation barrier", func() bool { return f.a.Status().Active })
	weightedBootstrapAssertFirst(t, f)
	before := f.a.RaftStatus()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := f.a.Bootstrap(ctx, "native-bootstrap", []byte("must-remain-no-op")); err != nil {
		t.Errorf("existing-history Bootstrap failed: %v", err)
	}
	if after := f.a.RaftStatus(); after.Last != before.Last || after.Commit != before.Commit || after.Applied != before.Applied {
		t.Errorf("existing-history Bootstrap appended another seed: before=%+v after=%+v", before, after)
	}
	weightedBootstrapAssertFirst(t, f)
	res, err := f.a.Commit(ctx, "native-bootstrap", []byte("ordinary-after-bootstrap"))
	if err != nil || res.Sequence != 2 {
		t.Fatalf("ordinary quorum proposal after Bootstrap: result=%+v error=%v", res, err)
	}
	seq, payload, err := f.readNative()
	if err != nil || seq != 2 || payload != "ordinary-after-bootstrap" || f.calls.Load() != 2 {
		t.Errorf("original native Apply/Sync lost: seq=%d payload=%q calls=%d error=%v", seq, payload, f.calls.Load(), err)
	}
	if err := f.a.Check(ctx); err != nil {
		t.Errorf("actual read-quorum admission after native seed: %v", err)
	}
	weightedBootstrapLogCut(t, f, "activation-positive-complete", nil)
}
