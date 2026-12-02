package placement

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

type publicationAuthorityFixture struct {
	a      *clustermeta.Authority
	store  *Store
	top    *topology
	config clustermeta.Config
	raft   raft.Config
	batch  func(*Store) clustermeta.NativeBatchApplyFunc
}

func newPublicationAuthorityFixture(t *testing.T) *publicationAuthorityFixture {
	return newPublicationAuthorityFixtureWithBatch(t, nil)
}

func newPublicationAuthorityFixtureWithBatch(t *testing.T, wrap func(*Store) clustermeta.NativeBatchApplyFunc) *publicationAuthorityFixture {
	t.Helper()
	top := newTopology(t, 3)
	root := t.TempDir()
	cfg := clustermeta.Config{Directory: filepath.Join(root, "authority"), ClusterID: "publication-batch", NodeID: "a", PeerNodeID: "raft:publication-batch", Incarnation: "generation", Epoch: 1, Role: clustermeta.Follower, Weighted: true, ReplicationTimeout: 2 * time.Second}
	s, err := Open(Config{Path: filepath.Join(root, "placement.db"), Nodes: top.Members, Client: top.client, MaxObjectBytes: 64 << 10, DataVolumeBytes: 64 << 10, DataVolumeObjects: 16, DataVolumeSlots: 1})
	if err != nil {
		t.Fatal(err)
	}
	f := &publicationAuthorityFixture{store: s, top: top, config: cfg, batch: wrap, raft: raft.Config{Directory: filepath.Join(cfg.Directory, "raft"), ClusterID: "publication-batch", NodeID: "a", Members: []raft.Member{{ID: "a", Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}}
	if err := raft.Initialize(f.raft); err != nil {
		t.Fatal(err)
	}
	f.open(t)
	t.Cleanup(func() { _ = f.a.Close(); _ = f.store.Close() })
	return f
}
func (f *publicationAuthorityFixture) open(t *testing.T) {
	t.Helper()
	a, err := clustermeta.Open(f.config)
	if err != nil {
		t.Fatal(err)
	}
	f.a = a
	batch := f.store.ApplyBatch
	if f.batch != nil {
		batch = f.batch(f.store)
	}
	if err := a.RegisterNativeBatch("placement", f.store.Apply, batch); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("placement", f.store.AppliedSequence); err != nil {
		t.Fatal(err)
	}
	f.store.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		_, err := a.Transact(ctx, "placement", prepare)
		return err
	})
	f.store.SetBatchCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
		_, err := a.TransactBatch(ctx, func(call context.Context, first uint64) ([]clustermeta.DomainPayload, error) {
			p, err := prepare(call, first)
			if err != nil {
				return nil, err
			}
			return p, nil
		})
		return err
	})
	if err := a.StartWeightedRaft(t.Context(), f.raft, func(context.Context, clustermeta.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	publicationWait(t, func() bool { return a.Status().Active }, "single-voter activation")
}
func publicationWait(t *testing.T, fn func() bool, why string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !fn() {
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting for " + why)
		}
		time.Sleep(time.Millisecond)
	}
}
func publicationNativeMarker(t *testing.T, s *Store) uint64 {
	t.Helper()
	var seq uint64
	if err := s.db.View(func(tx *bolt.Tx) error {
		raw := tx.Bucket(formatBucket).Get([]byte("authority-sequence"))
		if len(raw) != 8 {
			return fmt.Errorf("invalid marker size %d", len(raw))
		}
		seq = binary.BigEndian.Uint64(raw)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return seq
}

func publicationNativeMarkerOrZero(t *testing.T, s *Store) uint64 {
	t.Helper()
	var seq uint64
	if err := s.db.View(func(tx *bolt.Tx) error {
		raw := tx.Bucket(formatBucket).Get([]byte("authority-sequence"))
		if len(raw) == 8 {
			seq = binary.BigEndian.Uint64(raw)
		} else if len(raw) != 0 {
			return fmt.Errorf("invalid marker size %d", len(raw))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return seq
}
func fixturePublications(t *testing.T, f *publicationAuthorityFixture) []Publication {
	t.Helper()
	out := make([]Publication, 3)
	for i := range out {
		out[i] = preparePublication(t, f.store, f.top, fmt.Sprintf("publication-%d", i), []byte(fmt.Sprintf("complete RF3 payload %d", i)))
	}
	return out
}
func TestPublishBatchAuthorityUnknownLateApplyOwnsPayloadAndReservations(t *testing.T) {
	f := newPublicationAuthorityFixture(t)
	input := fixturePublications(t, f)
	sibling := preparePublication(t, f.store, f.top, input[0].Prepared.Key, []byte("complete RF3 payload 0"))
	protected := f.store.prepared[sibling.Prepared.Record.Descriptor.ObjectID].expires
	before := f.a.Status()
	originalSync := f.store.syncIndex
	entered, proceed, release := publicationSyncGate(t)
	var once sync.Once
	f.store.syncIndex = func() error { once.Do(func() { close(entered); <-proceed }); return originalSync() }
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	type result struct {
		records []Record
		err     error
	}
	done := make(chan result, 1)
	go func() { r, err := f.store.PublishBatch(ctx, input); done <- result{r, err} }()
	publicationAwait(t, entered, "native Sync entry")
	cancel()
	out := publicationAwait(t, done, "batch result")
	if !errors.Is(out.err, clustermeta.ErrIndeterminate) || out.records != nil {
		release()
		t.Fatalf("unknown was confirmed: %v %v", out.records, out.err)
	}
	f.store.reservationMu.Lock()
	count := len(f.store.reservations)
	_, retained := f.store.reservations[sibling.Prepared.UploadID]
	f.store.reservationMu.Unlock()
	if count != 1 || !retained {
		release()
		t.Fatalf("unknown stole sibling or leaked own reservations: %d %t", count, retained)
	}
	if !f.store.prepared[sibling.Prepared.Record.Descriptor.ObjectID].expires.Equal(protected) {
		release()
		t.Fatal("unknown changed GC protection deadline")
	}
	assertPublicationLocksFree(t, f.store)
	// The call has returned; caller-owned input storage is immediately reusable.
	for i := range input {
		input[i].Prepared.Record.Replicas[0].NodeID = "caller reused"
		input[i].Receipts[0].NodeID = "caller reused"
	}
	release()
	publicationWait(t, func() bool { s := f.a.Status(); return s.Applied == before.Applied+3 && !s.Pending }, "late original group Apply")
	if publicationNativeMarker(t, f.store) != before.Applied+3 {
		t.Fatal("late native marker missing")
	}
	for i := 0; i < 3; i++ {
		r, err := f.store.Lookup(t.Context(), fmt.Sprintf("publication-%d", i))
		if err != nil || r.Replicas[0].NodeID == "caller reused" {
			t.Fatalf("late payload ownership: %+v %v", r, err)
		}
	}
	f.store.ReleasePrepared(sibling.Prepared)
}
func TestPublishBatchAuthorityNativeSyncErrorAppliesAllOrNothingAndReopens(t *testing.T) {
	f := newPublicationAuthorityFixture(t)
	input := fixturePublications(t, f)
	before := f.a.Status()
	var calls atomic.Int64
	sentinel := errors.New("injected native batch Sync")
	f.store.syncIndex = func() error {
		calls.Add(1)
		return sentinel
	}
	out, err := f.store.PublishBatch(t.Context(), input)
	if out != nil || !errors.Is(err, clustermeta.ErrIndeterminate) {
		t.Fatalf("failed native batch confirmed: %v %v", out, err)
	}
	state := f.a.Status()
	if state.Applied != before.Applied || !state.Pending || publicationNativeMarker(t, f.store) != before.Applied+3 || calls.Load() != 1 {
		t.Fatalf("all-or-nothing prefix/marker mismatch: %+v native=%d calls=%d", state, publicationNativeMarker(t, f.store), calls.Load())
	}
	if _, err := f.store.Lookup(t.Context(), input[0].Prepared.Key); err == nil {
		t.Fatal("native Sync failure did not fail routes closed")
	}
	if len(f.store.reservations) != 0 {
		t.Fatal("own reservations leaked")
	}
	assertPublicationLocksFree(t, f.store)
	for _, publication := range input {
		for _, node := range f.top.nodes {
			if _, err := node.b.Stat(t.Context(), clusterdata.ObjectKey(publication.Prepared.Record.Descriptor)); err != nil {
				t.Fatalf("failed publication deleted uploaded entity: %v", err)
			}
		}
	}
	path := f.store.cfg.Path
	cfg := f.store.cfg
	if err := f.a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	f.store = reopened
	if reopened.cfg.Path != path {
		t.Fatal("reopen used another path")
	}
	f.open(t)
	publicationWait(t, func() bool { s := f.a.Status(); return s.Applied == before.Applied+3 && !s.Pending }, "cold native and Authority tail replay")
	for _, publication := range input {
		if _, err := f.store.Lookup(t.Context(), publication.Prepared.Key); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPublishBatchAuthorityPostNativeFailureReplaysWithoutDoubleAccounting(t *testing.T) {
	sentinel := errors.New("injected failure after complete native Sync")
	var calls atomic.Int64
	f := newPublicationAuthorityFixtureWithBatch(t, func(store *Store) clustermeta.NativeBatchApplyFunc {
		return func(ctx context.Context, commands []clustermeta.BatchCommand) error {
			if err := store.ApplyBatch(ctx, commands); err != nil {
				return err
			}
			if calls.Add(1) == 1 {
				// This is the exact pre-applied-marker boundary: the whole
				// native range is durable, but Authority records no prefix.
				return sentinel
			}
			return nil
		}
	})
	input := fixturePublications(t, f)
	before := f.a.Status()
	out, err := f.store.PublishBatch(t.Context(), input)
	if out != nil || err == nil || errors.Is(err, clustermeta.ErrNotReady) {
		t.Fatalf("post-native failure was confirmed: %v %v", out, err)
	}
	state := f.a.Status()
	if state.Applied != before.Applied || !state.Pending || publicationNativeMarker(t, f.store) != before.Applied+3 || calls.Load() != 1 {
		t.Fatalf("native-synced committed range was claimed applied: %+v marker=%d calls=%d", state, publicationNativeMarker(t, f.store), calls.Load())
	}
	for _, publication := range input {
		if _, err := f.store.Lookup(t.Context(), publication.Prepared.Key); err != nil {
			t.Fatalf("natively synced range lost %q before replay: %v", publication.Prepared.Key, err)
		}
	}
	if err := f.a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(f.store.cfg)
	if err != nil {
		t.Fatal(err)
	}
	f.store = reopened
	f.open(t)
	publicationWait(t, func() bool {
		s := f.a.Status()
		return s.Applied == before.Applied+3 && s.DomainApplied[SnapshotDomain] == s.Applied && !s.Pending
	}, "scalar prefix replay after post-native failure")
	volume, err := f.store.ResolveVolume(t.Context(), input[0].Prepared.Record.DataVolumeID)
	if err != nil || volume.Objects != 3 {
		t.Fatalf("scalar replay double-accounted native volume: %+v err=%v", volume, err)
	}
	for _, publication := range input {
		if _, err := f.store.Lookup(t.Context(), publication.Prepared.Key); err != nil {
			t.Fatalf("scalar replay lost %q: %v", publication.Prepared.Key, err)
		}
	}
}

func TestPublishBatchAuthorityCloseJoinsAdmittedRange(t *testing.T) {
	f := newPublicationAuthorityFixture(t)
	input := fixturePublications(t, f)
	before := f.a.Status()
	originalSync := f.store.syncIndex
	entered, proceed, release := publicationSyncGate(t)
	var once sync.Once
	f.store.syncIndex = func() error { once.Do(func() { close(entered); <-proceed }); return originalSync() }
	done := make(chan error, 1)
	go func() { _, err := f.store.PublishBatch(t.Context(), input); done <- err }()
	publicationAwait(t, entered, "native Sync entry")
	closed := make(chan error, 1)
	go func() { closed <- f.store.Close() }()
	publicationWait(t, func() bool { return f.store.operationMu.replacementInProgress() }, "Close writer intent")
	if _, err := f.store.Lookup(t.Context(), "publication-0"); !errors.Is(err, ErrActiveSnapshotBusy) {
		release()
		t.Fatalf("new operation crossed writer intent: %v", err)
	}
	select {
	case err := <-closed:
		release()
		t.Fatalf("Close ended before admitted Apply: %v", err)
	default:
	}
	release()
	if err := publicationAwait(t, done, "batch result"); err != nil {
		t.Fatal(err)
	}
	if err := publicationAwait(t, closed, "Close completion"); err != nil {
		t.Fatal(err)
	}
	if f.a.Status().Applied != before.Applied+3 {
		t.Fatal("Close interrupted an admitted range")
	}
}
func TestPublishBatchAuthorityCloseDoesNotSplitNativeRange(t *testing.T) {
	f := newPublicationAuthorityFixture(t)
	input := fixturePublications(t, f)
	before := f.a.Status()
	originalSync := f.store.syncIndex
	entered, proceed, release := publicationSyncGate(t)
	var once sync.Once
	f.store.syncIndex = func() error { once.Do(func() { close(entered); <-proceed }); return originalSync() }
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := f.store.PublishBatch(ctx, input); done <- err }()
	publicationAwait(t, entered, "native Sync entry")
	cancel()
	if err := publicationAwait(t, done, "batch result"); !errors.Is(err, clustermeta.ErrIndeterminate) {
		release()
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() { closed <- f.store.Close() }()
	publicationWait(t, func() bool { return f.store.operationMu.replacementInProgress() }, "Close after unknown")
	release()
	if err := publicationAwait(t, closed, "Close completion"); err != nil {
		t.Fatal(err)
	}
	publicationWait(t, func() bool {
		s := f.a.Status()
		return f.a.RaftStatus().Error != "" || s.Applied == before.Applied+3
	}, "native range terminal result")
	state := f.a.Status()
	allApplied := state.Applied == before.Applied+3
	if err := f.a.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(f.store.cfg)
	if err != nil {
		t.Fatal(err)
	}
	f.store = reopened
	marker := publicationNativeMarker(t, reopened)
	if allApplied {
		if state.Pending || marker != state.Applied {
			t.Fatalf("complete native range was not published atomically: %+v marker=%d", state, marker)
		}
	} else if state.Applied != before.Applied || !state.Pending || marker != before.Applied {
		t.Fatalf("failed native range exposed a partial prefix: %+v marker=%d", state, marker)
	}
	if marker != state.Applied {
		t.Fatalf("native atomic cut=%d differs from Authority applied=%d", marker, state.Applied)
	}
	for _, publication := range input {
		_, err := reopened.Lookup(t.Context(), publication.Prepared.Key)
		if allApplied && err != nil {
			t.Fatalf("applied native range lost %q: %v", publication.Prepared.Key, err)
		}
		if !allApplied && !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("failed native range exposed %q: %v", publication.Prepared.Key, err)
		}
	}
	f.open(t)
	publicationWait(t, func() bool { return f.a.Status().Applied == before.Applied+3 && !f.a.Status().Pending }, "reopen completes the native range")
}

// Every paused native operation is released before the fixture's Authority
// cleanup, even if an expected event never arrives or an assertion fails.
func publicationSyncGate(t *testing.T) (chan struct{}, chan struct{}, func()) {
	t.Helper()
	entered, proceed := make(chan struct{}), make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(proceed) }) }
	t.Cleanup(release)
	return entered, proceed, release
}
func publicationAwait[T any](t *testing.T, ch <-chan T, why string) T {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case value := <-ch:
		return value
	case <-timer.C:
		t.Fatal("timeout waiting for " + why)
		var zero T
		return zero
	}
}
