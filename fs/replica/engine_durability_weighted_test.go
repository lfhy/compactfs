package replica

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils/raft"
)

var (
	errWeightedDurabilitySync = errors.New("injected weighted Bolt Sync failure")
)

type weightedSyncStep struct {
	check   func(context.Context) error
	entered chan struct{}
	release <-chan struct{}
	err     error
}

// blockingBoltEngine wraps a real BoltEngine. Its explicit Sync is the
// ApplyReplication durability edge; steps let a test hold that edge open after
// the batch transaction is visible and before the underlying database fsync.
// A step that injects an error simulates fsync failure without writing a
// corrupt database; otherwise every step delegates to the real BoltEngine.Sync,
// so the success assertions exercise the actual bbolt fsync edge.
type blockingBoltEngine struct {
	*meta.BoltEngine
	mu    sync.Mutex
	steps []weightedSyncStep
	syncs atomic.Int32
}

func (e *blockingBoltEngine) enqueue(steps ...weightedSyncStep) {
	e.mu.Lock()
	e.steps = append(e.steps, steps...)
	e.mu.Unlock()
}

func (e *blockingBoltEngine) Sync(ctx context.Context) error {
	e.syncs.Add(1)
	e.mu.Lock()
	if len(e.steps) == 0 {
		e.mu.Unlock()
		return e.BoltEngine.Sync(ctx)
	}
	step := e.steps[0]
	e.steps = e.steps[1:]
	e.mu.Unlock()
	if step.check != nil {
		if err := step.check(ctx); err != nil {
			return err
		}
	}
	if step.entered != nil {
		close(step.entered)
	}
	if step.release != nil {
		select {
		case <-step.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if step.err != nil {
		return step.err
	}
	return e.BoltEngine.Sync(ctx)
}

type weightedDurabilityNode struct {
	ctx       context.Context
	cancel    context.CancelFunc
	root      string
	authority *clustermeta.Authority
	base      *blockingBoltEngine
	engine    *Engine
	closeOnce sync.Once
	closeErr  error
}

func (n *weightedDurabilityNode) Close() error {
	if n == nil {
		return nil
	}
	n.closeOnce.Do(func() {
		// Stop Raft/Apply before closing its borrowed native engine.
		authorityErr := n.authority.Close()
		engineErr := n.engine.Close()
		n.cancel()
		n.closeErr = errors.Join(authorityErr, engineErr)
	})
	return n.closeErr
}

func newWeightedDurabilityNode(t testing.TB) *weightedDurabilityNode {
	t.Helper()
	// Benchmarks and durability tests may block several real Sync calls. The
	// caller's cleanup cancels this context; the finite bound only prevents a
	// leaked test node from running forever on failure.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	root := t.TempDir()
	const clusterID = "namespace-durability"
	const nodeID = "meta"
	authority, err := clustermeta.Open(clustermeta.Config{
		Directory:          filepath.Join(root, "authority"),
		ClusterID:          clusterID,
		NodeID:             nodeID,
		PeerNodeID:         "raft:" + clusterID,
		Incarnation:        "generation",
		Epoch:              1,
		Role:               clustermeta.Follower,
		Weighted:           true,
		ReplicationTimeout: 2 * time.Second,
	})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	bolt, err := meta.OpenBolt(filepath.Join(root, "namespace.db"), meta.BoltOptions{
		SyncPolicy:   meta.SyncInterval,
		SyncInterval: time.Hour,
	})
	if err != nil {
		cancel()
		_ = authority.Close()
		t.Fatal(err)
	}
	base := &blockingBoltEngine{BoltEngine: bolt}
	engine, err := NewEngine(base, authority, "namespace")
	if err != nil {
		cancel()
		_ = bolt.Close()
		_ = authority.Close()
		t.Fatal(err)
	}
	raftConfig := raft.Config{
		Directory:         filepath.Join(root, "raft"),
		ClusterID:         clusterID,
		NodeID:            nodeID,
		Members:           []raft.Member{{ID: nodeID, Weight: 1, Priority: 100}},
		ElectionTimeout:   100 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
		RPCTimeout:        100 * time.Millisecond,
	}
	if err = raft.Initialize(raftConfig); err != nil {
		cancel()
		_ = engine.Close()
		_ = authority.Close()
		t.Fatal(err)
	}
	if err = authority.StartWeightedRaft(ctx, raftConfig, func(context.Context, clustermeta.Status) error { return nil }); err != nil {
		cancel()
		_ = engine.Close()
		_ = authority.Close()
		t.Fatal(err)
	}
	node := &weightedDurabilityNode{ctx: ctx, cancel: cancel, root: root, authority: authority, base: base, engine: engine}
	t.Cleanup(func() {
		if err := node.Close(); err != nil {
			t.Error(err)
		}
	})
	for !authority.Status().Active {
		select {
		case <-ctx.Done():
			t.Fatal("weighted Authority never became active")
		case <-time.After(10 * time.Millisecond):
		}
	}
	return node
}

func checkWeightedDurabilityState(ctx context.Context, engine meta.Engine, wantSeq uint64, wantValue []byte, observed *atomic.Uint64) error {
	sequence, err := meta.ReadReplicatedSequence(ctx, engine, "namespace")
	if err != nil {
		return fmt.Errorf("read replay marker before Sync: %w", err)
	}
	if sequence == 0 {
		return errors.New("replay marker not committed before Sync")
	}
	if wantSeq != 0 && sequence != wantSeq {
		return fmt.Errorf("replay marker=%d want=%d before Sync", sequence, wantSeq)
	}
	if observed != nil {
		observed.Store(sequence)
	}
	return engine.View(ctx, func(tx meta.ReadTx) error {
		value, err := tx.Get([]byte("durability"), []byte("key"))
		if err != nil {
			return fmt.Errorf("read batch target before Sync: %w", err)
		}
		if string(value) != string(wantValue) {
			return fmt.Errorf("batch target=%q want=%q before Sync", value, wantValue)
		}
		return nil
	})
}

func weightedDurabilityPayload(t *testing.T, engine meta.Engine) []byte {
	t.Helper()
	payload, err := meta.PrepareReplication(t.Context(), engine, func(tx meta.Tx) error {
		return tx.Put([]byte("durability"), []byte("key"), []byte("value"))
	})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func closeWeightedRelease(once *sync.Once, release chan struct{}) {
	once.Do(func() { close(release) })
}

func TestWeightedRaftUpdateWaitsForCommittedBoltSync(t *testing.T) {
	node := newWeightedDurabilityNode(t)
	if !node.engine.DurableReplicatedCommit() {
		t.Fatal("real Bolt-backed replica engine did not advertise durability")
	}
	entered, release, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var releaseOnce sync.Once
	defer closeWeightedRelease(&releaseOnce, release)
	var observed atomic.Uint64
	node.base.enqueue(weightedSyncStep{
		check: func(ctx context.Context) error {
			select {
			case err := <-result:
				return fmt.Errorf("Update returned before committed Bolt Sync: %v", err)
			default:
			}
			return checkWeightedDurabilityState(ctx, node.base.BoltEngine, 0, []byte("value"), &observed)
		},
		entered: entered,
		release: release,
	})
	go func() {
		result <- node.engine.Update(node.ctx, func(tx meta.Tx) error {
			return tx.Put([]byte("durability"), []byte("key"), []byte("value"))
		})
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("Update did not reach ApplyReplication native Sync")
	}
	select {
	case err := <-result:
		t.Fatalf("Update returned while native Sync was blocked: %v", err)
	default:
	}
	closeWeightedRelease(&releaseOnce, release)
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Update did not return after native Sync")
	}
	sequence := observed.Load()
	if sequence == 0 || node.base.syncs.Load() != 1 {
		t.Fatalf("marker=%d sync calls=%d want one committed Apply Sync", sequence, node.base.syncs.Load())
	}
	if err := checkWeightedDurabilityState(node.ctx, node.base.BoltEngine, sequence, []byte("value"), nil); err != nil {
		t.Fatal(err)
	}
}

func TestWeightedRaftSameSequenceReplayWaitsForCommittedBoltSync(t *testing.T) {
	node := newWeightedDurabilityNode(t)
	if !node.engine.DurableReplicatedCommit() {
		t.Fatal("real Bolt-backed replica engine did not advertise durability")
	}
	payload := weightedDurabilityPayload(t, node.base)
	committed, err := node.authority.Commit(node.ctx, "namespace", payload)
	if err != nil {
		t.Fatalf("initial replicated apply: %v", err)
	}
	if committed.Sequence == 0 {
		t.Fatal("initial replicated apply returned zero sequence")
	}
	sequence := committed.Sequence
	if got := node.base.syncs.Load(); got != 1 {
		t.Fatalf("initial apply sync calls=%d want=1", got)
	}
	if err := checkWeightedDurabilityState(node.ctx, node.base.BoltEngine, sequence, []byte("value"), nil); err != nil {
		t.Fatal(err)
	}

	// Reapplying the exact durable payload/sequence must take the idempotent
	// branch without rewriting edits, but still enter and complete a real bbolt
	// Sync before Apply returns. A previous Sync failure is not assumed here;
	// this is the live-node replay contract.
	entered, release, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var releaseOnce sync.Once
	defer closeWeightedRelease(&releaseOnce, release)
	node.base.enqueue(weightedSyncStep{
		check: func(ctx context.Context) error {
			select {
			case err := <-result:
				return fmt.Errorf("same-seq Apply returned before committed Bolt Sync: %v", err)
			default:
			}
			return checkWeightedDurabilityState(ctx, node.base.BoltEngine, sequence, []byte("value"), nil)
		},
		entered: entered,
		release: release,
	})
	go func() { result <- node.engine.Apply(node.ctx, sequence, payload) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("same-seq Apply did not reach ApplyReplication native Sync")
	}
	select {
	case err := <-result:
		t.Fatalf("same-seq Apply returned while native Sync was blocked: %v", err)
	default:
	}
	closeWeightedRelease(&releaseOnce, release)
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("same-seq Apply after native Sync: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("same-seq Apply did not return after native Sync")
	}
	if got := node.base.syncs.Load(); got != 2 {
		t.Fatalf("same-seq replay sync calls=%d want=2", got)
	}
	if err := checkWeightedDurabilityState(node.ctx, node.base.BoltEngine, sequence, []byte("value"), nil); err != nil {
		t.Fatal(err)
	}
}

func TestWeightedRaftSyncFailureFailsClosed(t *testing.T) {
	node := newWeightedDurabilityNode(t)
	entered, release, firstResult := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var releaseOnce sync.Once
	defer closeWeightedRelease(&releaseOnce, release)
	var observed atomic.Uint64
	node.base.enqueue(weightedSyncStep{
		check: func(ctx context.Context) error {
			return checkWeightedDurabilityState(ctx, node.base.BoltEngine, 0, []byte("value"), &observed)
		},
		entered: entered,
		release: release,
		err:     errWeightedDurabilitySync,
	})
	go func() {
		firstResult <- node.engine.Update(node.ctx, func(tx meta.Tx) error {
			return tx.Put([]byte("durability"), []byte("key"), []byte("value"))
		})
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("failed Update did not reach ApplyReplication native Sync")
	}
	select {
	case err := <-firstResult:
		t.Fatalf("failed Update returned while native Sync was blocked: %v", err)
	default:
	}
	closeWeightedRelease(&releaseOnce, release)
	select {
	case err := <-firstResult:
		if !errors.Is(err, clustermeta.ErrIndeterminate) {
			t.Fatalf("failed Update error=%v want ErrIndeterminate", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("failed Update did not return after native Sync error")
	}
	sequence := observed.Load()
	if sequence == 0 || node.base.syncs.Load() != 1 {
		t.Fatalf("marker=%d sync calls=%d after failed Update", sequence, node.base.syncs.Load())
	}
	// The native edits/marker remain visible, but a failed Apply has canceled
	// the Raft runtime. Direct engine.Apply would bypass Raft and is not a
	// recovery path; the node must be restarted before another proposal.
	if err := checkWeightedDurabilityState(node.ctx, node.base.BoltEngine, sequence, []byte("value"), nil); err != nil {
		t.Fatal(err)
	}
	status := node.authority.Status()
	if status.Active || status.Ready || status.Role != clustermeta.Follower {
		t.Fatalf("failed Sync did not fail closed: %+v", status)
	}
	raftStatus := node.authority.RaftStatus()
	if raftStatus.Ready || raftStatus.Error == "" {
		t.Fatalf("failed Sync left Raft available: %+v", raftStatus)
	}
	if !strings.Contains(raftStatus.Error, errWeightedDurabilitySync.Error()) {
		t.Fatalf("Raft failure=%q does not retain Sync cause %q", raftStatus.Error, errWeightedDurabilitySync)
	}
	if !node.engine.DurableReplicatedCommit() {
		t.Fatal("failed Apply changed the constructor-stable durability capability")
	}
}

func TestWeightedRaftDurableUpdateDoesNotReplaceLaterSync(t *testing.T) {
	node := newWeightedDurabilityNode(t)
	scoped, err := meta.Scope(node.engine, "team")
	if err != nil {
		t.Fatal(err)
	}
	if !node.engine.DurableReplicatedCommit() {
		t.Fatal("weighted Bolt engine must advertise durable replicated commits")
	}
	if err := scoped.Update(node.ctx, func(tx meta.Tx) error {
		return tx.Put([]byte("durability"), []byte("key"), []byte("value"))
	}); err != nil {
		t.Fatal(err)
	}

	// The update above already performed a real Bolt Sync. A later error is a
	// distinct event: the Authority read barrier does not call the base Sync,
	// while an explicit Sync must still surface its own native failure.
	node.base.syncs.Store(0)
	node.base.enqueue(weightedSyncStep{err: errWeightedDurabilitySync})
	if err := scoped.(meta.Barrier).Barrier(node.ctx); err != nil {
		t.Fatalf("read barrier unexpectedly failed: %v", err)
	}
	if got := node.base.syncs.Load(); got != 0 {
		t.Fatalf("read barrier unexpectedly called native Sync %d times", got)
	}
	if err := scoped.(meta.Syncer).Sync(node.ctx); !errors.Is(err, errWeightedDurabilitySync) {
		t.Fatalf("subsequent Sync error=%v want injected native failure", err)
	}
	if got := node.base.syncs.Load(); got != 1 {
		t.Fatalf("failed explicit Sync calls=%d want=1", got)
	}
	if err := scoped.(meta.Syncer).Sync(node.ctx); err != nil {
		t.Fatalf("retry explicit Sync: %v", err)
	}
	if got := node.base.syncs.Load(); got != 2 {
		t.Fatalf("retried explicit Sync calls=%d want=2", got)
	}
	if err := scoped.View(node.ctx, func(tx meta.ReadTx) error {
		value, err := tx.Get([]byte("durability"), []byte("key"))
		if err != nil {
			return err
		}
		if string(value) != "value" {
			return fmt.Errorf("committed value=%q want value", value)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
