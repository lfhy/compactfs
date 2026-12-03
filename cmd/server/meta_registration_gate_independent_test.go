package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
	bolt "go.etcd.io/bbolt"
)

// These tests use a real elected single-voter Authority, native bbolt Apply/Sync,
// and Registry.Handle. Wrapper channels only establish arrival/lifetime order;
// durable LogBarrier records and actual leases establish the effects. They do
// not claim a network quorum, RF3, power-loss, or throughput qualification.
type registrationCohortFixture struct {
	ctx          context.Context
	cancel       context.CancelFunc
	authority    *cm.Authority
	native       *bolt.DB
	directory    string
	registry     *cluster.Registry
	applyEntered chan struct{}
	applyRelease chan struct{}
	syncEntered  chan struct{}
	syncRelease  chan struct{}
	synced       chan struct{}
	releaseApply sync.Once
	releaseSync  sync.Once
	callers      sync.WaitGroup
}

func newRegistrationCohortFixture(t *testing.T) *registrationCohortFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	f := &registrationCohortFixture{ctx: ctx, cancel: cancel, directory: t.TempDir(), applyEntered: make(chan struct{}), applyRelease: make(chan struct{}), syncEntered: make(chan struct{}), syncRelease: make(chan struct{}), synced: make(chan struct{})}
	var err error
	f.native, err = bolt.Open(filepath.Join(f.directory, "native.db"), 0600, nil)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.native.Close(); err != nil {
			t.Error(err)
		}
	})
	if err = f.native.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucket([]byte("native")); return err }); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	address := listener.Addr().String()
	transport := placementBatchRegistrationTLS(t, "meta-1")
	transport.Listen = func(string, string) (net.Listener, error) { return listener, nil }
	cfg := cm.Config{Directory: filepath.Join(f.directory, "authority"), ClusterID: "registration-cohort", NodeID: "meta-1", PeerNodeID: "raft:registration-cohort", Incarnation: "registration-generation", Epoch: 1, Role: cm.Follower, Engine: cm.EngineHashiCorpRaft, EngineVersion: cm.EngineVersionV1, ReplicationTimeout: 5 * time.Second,
		Hashicorp: &cm.HashicorpConfig{GroupID: "registration-cohort", Generation: 1, Bind: address, Advertise: address, Members: []hashicorpraft.Member{{ID: "meta-1", Address: address}}, Transport: transport, Heartbeat: 100 * time.Millisecond, Election: 100 * time.Millisecond, LeaderLease: 50 * time.Millisecond}}
	f.authority, err = cm.Open(cfg)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		f.cancel()
		f.unblockApply()
		f.unblockSync()
		if err := f.authority.Close(); err != nil {
			t.Error(err)
		}
		f.callers.Wait()
	})
	err = f.authority.Register("native", func(_ context.Context, seq uint64, payload []byte) error {
		close(f.applyEntered)
		<-f.applyRelease // Retain the real native borrower even on cancellation.
		if err := f.native.Update(func(tx *bolt.Tx) error {
			b := tx.Bucket([]byte("native"))
			var raw [8]byte
			binary.BigEndian.PutUint64(raw[:], seq)
			if err := b.Put([]byte("sequence"), raw[:]); err != nil {
				return err
			}
			return b.Put([]byte("payload"), payload)
		}); err != nil {
			return err
		}
		close(f.syncEntered)
		<-f.syncRelease
		if err := f.native.Sync(); err != nil {
			return err
		}
		close(f.synced)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = f.authority.RegisterWatermark("native", f.sequence); err != nil {
		t.Fatal(err)
	}
	if err = f.authority.StartHashiCorpRaft(ctx, func(context.Context, cm.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	registrationCohortUntil(t, ctx, "real activation", func() bool { return f.authority.Status().Active })
	f.registry, err = cluster.NewRegistry(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *registrationCohortFixture) unblockApply() {
	f.releaseApply.Do(func() { close(f.applyRelease) })
}
func (f *registrationCohortFixture) unblockSync() { f.releaseSync.Do(func() { close(f.syncRelease) }) }
func (f *registrationCohortFixture) sequence(context.Context) (uint64, error) {
	var seq uint64
	err := f.native.View(func(tx *bolt.Tx) error {
		raw := tx.Bucket([]byte("native")).Get([]byte("sequence"))
		if len(raw) != 0 {
			if len(raw) != 8 {
				return errors.New("invalid native marker")
			}
			seq = binary.BigEndian.Uint64(raw)
		}
		return nil
	})
	return seq, err
}
func (f *registrationCohortFixture) call(fn func() error) <-chan error {
	ch := make(chan error, 1)
	f.callers.Add(1)
	go func() { defer f.callers.Done(); ch <- fn() }()
	return ch
}
func (f *registrationCohortFixture) register(g *metaFileGate, ctx context.Context, id string) <-chan error {
	return f.call(func() error {
		if err := g.Do(ctx); err != nil {
			return err
		}
		n := cluster.NodeRegistration{NodeID: id, StorageIncarnation: "disk-1", Endpoints: []string{"http://127.0.0.1:7441"}}
		raw, err := json.Marshal(n)
		if err != nil {
			return err
		}
		_, err = f.registry.Handle(ctx, cluster.Principal{ID: id, Roles: []string{"node"}}, "node.heartbeat", raw)
		return err
	})
}
func registrationCohortUntil(t *testing.T, ctx context.Context, what string, condition func() bool) {
	t.Helper()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for !condition() {
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", what, ctx.Err())
		case <-tick.C:
		}
	}
}
func registrationCohortResult(t *testing.T, ctx context.Context, ch <-chan error, want error) {
	t.Helper()
	select {
	case err := <-ch:
		if !errors.Is(err, want) {
			t.Fatalf("result=%v want=%v", err, want)
		}
	case <-ctx.Done():
		t.Fatalf("operation did not join: %v", ctx.Err())
	}
}
func registrationCohortSignal(t *testing.T, ctx context.Context, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatalf("waiting for %s: %v", what, ctx.Err())
	}
}
func registrationCohortNotReturned(t *testing.T, ch <-chan error) {
	t.Helper()
	select {
	case err := <-ch:
		t.Fatalf("operation returned before actual native Sync: %v", err)
	default:
	}
}
func (f *registrationCohortFixture) absent(t *testing.T, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if n, ok := f.registry.Lookup(id); ok {
			t.Fatalf("registry renewed %s before admission: %+v", id, n)
		}
	}
}
func (f *registrationCohortFixture) inspectBarriers(t *testing.T, first, last uint64) {
	t.Helper()
	if err := f.authority.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := raftstore.OpenReadOnly(filepath.Join(f.directory, "authority", "hashicorp", "raft.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()
	for index := first; index <= last; index++ {
		var log raft.Log
		if err := store.GetLog(index, &log); err != nil {
			t.Fatal(err)
		}
		if log.Index != index || log.Type != raft.LogBarrier || len(log.Data) != 0 {
			t.Fatalf("index %d is not an actual payload-free durable barrier: %+v", index, log)
		}
	}
}

func TestMetaRegistrationGateRealPrequeuedAndLateHaveSeparateDurableBarriers(t *testing.T) {
	f := newRegistrationCohortFixture(t)
	firstEntered, firstRelease := make(chan struct{}), make(chan struct{})
	secondEntered, secondRelease := make(chan struct{}), make(chan struct{})
	var firstOnce, secondOnce sync.Once
	releaseFirst := func() { firstOnce.Do(func() { close(firstRelease) }) }
	releaseSecond := func() { secondOnce.Do(func() { close(secondRelease) }) }
	var rounds atomic.Int32
	g := newMetaRegistrationGate(f.ctx, func(ctx context.Context) error {
		if err := f.authority.LeaderBarrier(ctx); err != nil {
			return err
		}
		switch rounds.Add(1) {
		case 1:
			close(firstEntered)
			<-firstRelease
		case 2:
			close(secondEntered)
			<-secondRelease
		}
		return nil
	})
	t.Cleanup(func() {
		releaseFirst()
		releaseSecond()
		if err := g.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	before := f.authority.Status()
	previous := f.authority.RaftStatus().Last
	warm := f.register(g, f.ctx, "warm")
	registrationCohortSignal(t, f.ctx, firstEntered, "warmup real barrier")
	var group [4]<-chan error
	for i := range group {
		group[i] = f.register(g, f.ctx, string(rune('a'+i)))
	}
	registrationCohortUntil(t, f.ctx, "four prequeued registrations", func() bool { return g.Stats().Queued == len(group) })
	releaseFirst()
	registrationCohortResult(t, f.ctx, warm, nil)
	registrationCohortSignal(t, f.ctx, secondEntered, "sealed cohort real barrier")
	f.absent(t, "a", "b", "c", "d")
	late := f.register(g, f.ctx, "late")
	registrationCohortUntil(t, f.ctx, "late registration queued for next round", func() bool { return g.Stats().Queued == 1 })
	registrationCohortNotReturned(t, late)
	releaseSecond()
	for _, ch := range group {
		registrationCohortResult(t, f.ctx, ch, nil)
	}
	registrationCohortResult(t, f.ctx, late, nil)
	registrationCohortUntil(t, f.ctx, "coordinator idle", func() bool { return g.Stats().Active == 0 })
	if rounds.Load() != 3 || g.Stats().Calls != 3 {
		t.Fatalf("rounds=%d stats=%+v", rounds.Load(), g.Stats())
	}
	if current := f.authority.RaftStatus(); current.Last != previous+3 || current.Commit != previous+3 {
		t.Fatalf("expected warmup/cohort/late exact durable barriers: previous=%d current=%+v", previous, current)
	}
	for _, id := range []string{"warm", "a", "b", "c", "d", "late"} {
		if n, ok := f.registry.Lookup(id); !ok || !time.Now().Before(n.Expires) {
			t.Fatalf("real registry lease missing: id=%s value=%+v", id, n)
		}
	}
	after := f.authority.Status()
	if before.Last != after.Last || before.Committed != after.Committed || before.Applied != after.Applied || before.HeadHash != after.HeadHash {
		t.Fatalf("registration changed application journal: before=%+v after=%+v", before, after)
	}
	if seq, err := f.sequence(f.ctx); err != nil || seq != 0 {
		t.Fatalf("registration changed native marker: %d %v", seq, err)
	}
	if err := g.Close(f.ctx); err != nil {
		t.Fatal(err)
	}
	f.inspectBarriers(t, previous+1, previous+3)
}

func TestMetaRegistrationGateRealNativeSyncAndCallerCancellation(t *testing.T) {
	for _, allCanceled := range []bool{false, true} {
		t.Run(map[bool]string{false: "one-survivor", true: "all-canceled"}[allCanceled], func(t *testing.T) {
			f := newRegistrationCohortFixture(t)
			warmEntered, warmRelease := make(chan struct{}), make(chan struct{})
			var releaseWarm sync.Once
			unblockWarm := func() { releaseWarm.Do(func() { close(warmRelease) }) }
			var rounds atomic.Int32
			g := newMetaRegistrationGate(f.ctx, func(ctx context.Context) error {
				if rounds.Add(1) == 1 {
					if err := f.authority.LeaderBarrier(ctx); err != nil {
						return err
					}
					close(warmEntered)
					<-warmRelease
					return nil
				}
				return f.authority.LeaderBarrier(ctx)
			})
			t.Cleanup(func() {
				unblockWarm()
				f.unblockApply()
				f.unblockSync()
				if err := g.Close(context.Background()); err != nil {
					t.Error(err)
				}
			})
			warm := f.call(func() error { return g.Do(f.ctx) })
			registrationCohortSignal(t, f.ctx, warmEntered, "warmup barrier")
			canceledCtx, cancelFirst := context.WithCancel(f.ctx)
			defer cancelFirst()
			survivorCtx, cancelSecond := context.WithCancel(f.ctx)
			defer cancelSecond()
			baselineRaw, err := json.Marshal(cluster.NodeRegistration{NodeID: "second", StorageIncarnation: "disk-1", Endpoints: []string{"http://127.0.0.1:7441"}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = f.registry.Handle(f.ctx, cluster.Principal{ID: "second", Roles: []string{"node"}}, "node.register", baselineRaw); err != nil {
				t.Fatal(err)
			}
			baseline, ok := f.registry.Lookup("second")
			if !ok {
				t.Fatal("initial real registry lease missing")
			}
			unchangedLease := func() {
				t.Helper()
				f.absent(t, "canceled")
				n, ok := f.registry.Lookup("second")
				if !ok || !n.Expires.Equal(baseline.Expires) {
					t.Fatalf("lease changed before surviving admission: before=%+v after=%+v exists=%v", baseline, n, ok)
				}
			}
			first := f.register(g, canceledCtx, "canceled")
			second := f.register(g, survivorCtx, "second")
			registrationCohortUntil(t, f.ctx, "prequeued native-wait registrations", func() bool { return g.Stats().Queued == 2 })
			old, cancelOld := context.WithCancel(f.ctx)
			defer cancelOld()
			commit := f.call(func() error {
				_, err := f.authority.Commit(old, "native", []byte("registration must wait for this payload"))
				return err
			})
			registrationCohortSignal(t, f.ctx, f.applyEntered, "committed native Apply")
			previous := f.authority.RaftStatus().Last
			cancelOld()
			select {
			case err := <-commit:
				if !errors.Is(err, context.Canceled) || !errors.Is(err, cm.ErrIndeterminate) {
					t.Fatalf("accepted canceled commit lost unknown outcome: %v", err)
				}
			case <-f.ctx.Done():
				t.Fatal(f.ctx.Err())
			}
			unblockWarm()
			registrationCohortResult(t, f.ctx, warm, nil)
			registrationCohortUntil(t, f.ctx, "real committed read barrier behind paused native Apply", func() bool { return g.Stats().Calls == 2 && f.authority.RaftStatus().Commit > previous })
			firstSeq, err := f.sequence(f.ctx)
			if err != nil || firstSeq != 0 {
				t.Fatalf("native completed before explicit release: %d %v", firstSeq, err)
			}
			unchangedLease()
			registrationCohortNotReturned(t, first)
			registrationCohortNotReturned(t, second)
			cancelFirst()
			registrationCohortResult(t, f.ctx, first, context.Canceled)
			if allCanceled {
				cancelSecond()
				registrationCohortResult(t, f.ctx, second, context.Canceled)
			}
			f.unblockApply()
			registrationCohortSignal(t, f.ctx, f.syncEntered, "native Update before explicit Sync")
			if seq, err := f.sequence(f.ctx); err != nil || seq != 1 {
				t.Fatalf("native update marker=%d err=%v", seq, err)
			}
			unchangedLease()
			if !allCanceled {
				registrationCohortNotReturned(t, second)
			}
			f.unblockSync()
			registrationCohortSignal(t, f.ctx, f.synced, "actual native Sync")
			if !allCanceled {
				registrationCohortResult(t, f.ctx, second, nil)
				if n, ok := f.registry.Lookup("second"); !ok || !n.Expires.After(baseline.Expires) {
					t.Fatalf("surviving caller did not renew after full native completion: baseline=%+v current=%+v", baseline, n)
				}
			}
			registrationCohortUntil(t, f.ctx, "canceled cohort worker joined its round", func() bool { return g.Stats().Active == 0 })
			f.absent(t, "canceled")
			if allCanceled {
				unchangedLease()
			}
			if err := g.Close(f.ctx); err != nil {
				t.Fatal(err)
			}
			if seq, err := f.sequence(f.ctx); err != nil || seq != 1 {
				t.Fatalf("cancellation lost committed native prefix: %d %v", seq, err)
			}
			var payload []byte
			if err := f.native.View(func(tx *bolt.Tx) error {
				payload = bytes.Clone(tx.Bucket([]byte("native")).Get([]byte("payload")))
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(payload, []byte("registration must wait for this payload")) {
				t.Fatalf("native payload changed: %q", payload)
			}
		})
	}
}

func TestMetaRegistrationGateRealAuthorityOwnerIsRetainedUntilWorkerJoin(t *testing.T) {
	f := newRegistrationCohortFixture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	var ownerClosed atomic.Bool
	var closeCalls atomic.Int32
	g := newMetaRegistrationGate(f.ctx, func(ctx context.Context) error {
		if err := f.authority.LeaderBarrier(ctx); err != nil {
			return err
		}
		close(entered)
		<-release // A real borrowed owner's slow tail intentionally ignores cancellation.
		if ownerClosed.Load() {
			t.Error("Authority/native owner closed before canceled worker returned")
		}
		if s := f.authority.Status(); s.Last != 0 || s.ClusterID == "" {
			t.Errorf("borrowed Authority unavailable or changed: %+v", s)
		}
		if _, err := f.sequence(context.Background()); err != nil {
			return err
		}
		return f.native.Sync()
	})
	t.Cleanup(func() {
		unblock()
		if err := g.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	caller := f.register(g, f.ctx, "closed-caller")
	registrationCohortSignal(t, f.ctx, entered, "real LeaderBarrier before retained owner tail")
	closeOwner := func() error {
		closeCalls.Add(1)
		select {
		case <-g.done:
		default:
			t.Error("owner close preceded actual worker join")
		}
		ownerClosed.Store(true)
		return f.authority.Close()
	}
	attempt, cancel := context.WithTimeout(f.ctx, 25*time.Millisecond)
	err := closeMetaFileRuntime(attempt, g, closeOwner)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("close did not preserve retryable borrower: %v", err)
	}
	registrationCohortResult(t, f.ctx, caller, errMetaFileGateClosed)
	if closeCalls.Load() != 0 || ownerClosed.Load() {
		t.Fatalf("timed-out join released owner: calls=%d closed=%v", closeCalls.Load(), ownerClosed.Load())
	}
	f.absent(t, "closed-caller")
	if seq, err := f.sequence(f.ctx); err != nil || seq != 0 {
		t.Fatalf("owner unavailable before worker join: %d %v", seq, err)
	}
	unblock()
	if err := closeMetaFileRuntime(f.ctx, g, closeOwner); err != nil {
		t.Fatal(err)
	}
	if closeCalls.Load() != 1 || !ownerClosed.Load() {
		t.Fatalf("retry failed exact close: calls=%d closed=%v", closeCalls.Load(), ownerClosed.Load())
	}
	if err := g.Do(f.ctx); !errors.Is(err, errMetaFileGateClosed) {
		t.Fatalf("retired registration gate admitted work: %v", err)
	}
	f.absent(t, "closed-caller")
}
