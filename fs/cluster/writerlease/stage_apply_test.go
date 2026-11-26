package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

func stageLeaseRecord(id string, file, epoch uint64) Record {
	return Record{ID: id, NamespaceID: "ns", FileID: file, WriterID: "writer-" + id,
		SessionID: "session-" + id, HandleID: "handle-" + id, Start: 0, End: 100,
		Fence: 2, Epoch: epoch, Expires: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func stageLeaseManager() *Manager {
	a, b := stageLeaseRecord("a", 1, 3), stageLeaseRecord("b", 2, 4)
	return &Manager{max: 2, now: func() time.Time { return a.Expires.Add(-time.Hour) },
		state: state{leases: map[string]Record{a.ID: a, b.ID: b}, fence: 2, epoch: 4, applied: 10}}
}

func stageLeasePayload(t *testing.T, e event) []byte {
	t.Helper()
	payload, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func requireStageLeaseState(t *testing.T, m *Manager, want SnapshotState) {
	t.Helper()
	if !m.mu.TryLock() {
		t.Fatal("staging finish or validation error retained the manager lock")
	}
	m.mu.Unlock()
	if got := m.SnapshotState(); !reflect.DeepEqual(got, want) {
		t.Fatalf("lease state changed: got=%+v want=%+v", got, want)
	}
}

func TestStageApplyInvalidEventsNeverRemoveEarlierTargets(t *testing.T) {
	a, b := stageLeaseRecord("a", 1, 3), stageLeaseRecord("b", 2, 4)
	replacement := stageLeaseRecord("replacement", 1, 5)
	acquire := event{Version: eventVersion, Operation: "acquire", Fence: 2, Epoch: 5,
		Record: replacement, Remove: []string{a.ID, a.ID, "missing"}}
	for _, test := range []struct {
		name string
		edit func(*event)
	}{
		{"invalid-record", func(e *event) { e.Record.ID = "" }},
		{"zero-expiry", func(e *event) { e.Record.Expires = time.Time{} }},
		{"wrong-record-fence", func(e *event) { e.Record.Fence++ }},
		{"remaining-conflict", func(e *event) { e.Record.FileID = b.FileID }},
		{"different-owner-same-id", func(e *event) { e.Record.ID = b.ID; e.Record.FileID = 99 }},
		{"missing-removes-do-not-free-capacity", func(e *event) { e.Remove = []string{"missing", "missing"}; e.Record.FileID = 99 }},
		{"event-epoch", func(e *event) { e.Epoch++ }},
		{"event-fence", func(e *event) { e.Fence++ }},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := stageLeaseManager()
			before := m.SnapshotState()
			e := acquire
			test.edit(&e)
			// Exercise the ordinary Apply entry point too: malformed committed
			// input must not leave Remove effects behind before returning error.
			if err := m.apply(context.Background(), 11, stageLeasePayload(t, e)); err == nil {
				t.Fatal("accepted invalid acquisition")
			}
			requireStageLeaseState(t, m, before)
		})
	}
	for _, test := range []struct {
		name    string
		targets []Record
	}{
		{"later-stale-target", []Record{a, func() Record { r := b; r.Epoch++; return r }()}},
		{"later-wrong-owner", []Record{a, func() Record { r := b; r.WriterID = "forged"; return r }()}},
		{"duplicate-target", []Record{a, a}},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := stageLeaseManager()
			before := m.SnapshotState()
			e := event{Version: revokeEventVersion, Operation: "revoke", Fence: 2, Epoch: 5, Targets: test.targets, Reason: "cleanup"}
			if _, err := m.stageApply(context.Background(), 11, stageLeasePayload(t, e)); err == nil {
				t.Fatal("accepted invalid multi-target revocation")
			}
			requireStageLeaseState(t, m, before)
		})
	}
}

func TestStageApplyFinishOwnsLeaseVisibilityForEveryOperation(t *testing.T) {
	a, b := stageLeaseRecord("a", 1, 3), stageLeaseRecord("b", 2, 4)
	replacement := stageLeaseRecord("replacement", 1, 5)
	renewed := b
	renewed.Epoch, renewed.Expires = 5, b.Expires.Add(time.Minute)
	for _, test := range []struct {
		name  string
		event event
		want  []Record
		fence uint64
	}{
		{"acquire-duplicate-removes", event{Version: 1, Operation: "acquire", Fence: 2, Epoch: 5, Record: replacement, Remove: []string{a.ID, a.ID, "missing"}}, []Record{b, replacement}, 2},
		{"renew", event{Version: 1, Operation: "renew", Fence: 2, Epoch: 5, Record: renewed}, []Record{a, renewed}, 2},
		{"release", event{Version: 1, Operation: "release", Fence: 2, Epoch: 5, Record: a}, []Record{b}, 2},
		{"batch-revoke", event{Version: 2, Operation: "revoke", Fence: 2, Epoch: 5, Targets: []Record{a, b}, Reason: "cleanup"}, []Record{}, 2},
		{"fence", event{Version: 1, Operation: "fence", Fence: 3, Epoch: 5}, []Record{}, 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, publish := range []bool{false, true} {
				m := stageLeaseManager()
				before := m.SnapshotState()
				staged, err := m.stageApply(context.Background(), 11, stageLeasePayload(t, test.event))
				if err != nil {
					t.Fatal(err)
				}
				// This goroutine owns the lent lock until its finish. Inspecting
				// state here proves staging has made no partial map mutation.
				if m.state.fence != before.Fence || m.state.epoch != before.Epoch || m.state.applied != before.Applied ||
					len(m.state.leases) != len(before.Leases) || m.state.leases[a.ID] != a || m.state.leases[b.ID] != b {
					staged.Discard()
					t.Fatal("Stage changed visible tokens or watermarks before durability")
				}
				if m.mu.TryRLock() {
					m.mu.RUnlock()
					staged.Discard()
					t.Fatal("Stage did not retain exclusive visibility ownership")
				}
				if !publish {
					staged.Discard()
					requireStageLeaseState(t, m, before)
					continue
				}
				staged.Publish()
				want := SnapshotState{Version: snapshotVersion, Leases: test.want, Fence: test.fence, Epoch: 5, Applied: 11}
				requireStageLeaseState(t, m, want)
			}
		})
	}
}

func TestStageApplyDuplicateRemovesCannotInventCapacity(t *testing.T) {
	m := stageLeaseManager()
	m.max = 1 // A recovered over-capacity state must not be made larger.
	before := m.SnapshotState()
	e := event{Version: 1, Operation: "acquire", Fence: 2, Epoch: 5,
		Record: stageLeaseRecord("new", 99, 5), Remove: []string{"a", "a", "missing"}}
	if _, err := m.stageApply(context.Background(), 11, stageLeasePayload(t, e)); !errors.Is(err, ErrCapacity) {
		t.Fatalf("duplicate/missing removals invented a free slot: %v", err)
	}
	requireStageLeaseState(t, m, before)

	// Removing the existing same ID also removes its old ownership before
	// replacement. This is the existing expired-token event semantics.
	m = stageLeaseManager()
	r := stageLeaseRecord("a", 1, 5)
	r.WriterID = "replacement-owner"
	e.Record, e.Remove = r, []string{"a", "a"}
	if err := m.apply(context.Background(), 11, stageLeasePayload(t, e)); err != nil {
		t.Fatalf("removed old ID prevented valid replacement: %v", err)
	}
	if got := m.SnapshotState(); len(got.Leases) != 2 || got.Leases[0] != r {
		t.Fatalf("replacement did not preserve exact new token: %+v", got)
	}
}

func TestStageApplyBboltRollbackDiscardsLeaseChange(t *testing.T) {
	// Authority's own tests exercise its actual transaction and finish hooks.
	// This test lends a real manager delta across a real bbolt rollback to
	// verify that its finish does not rely on a successful journal write.
	db, err := bolt.Open(filepath.Join(t.TempDir(), "stage.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	m := stageLeaseManager()
	before := m.SnapshotState()
	e := event{Version: 2, Operation: "revoke", Fence: 2, Epoch: 5,
		Targets: before.Leases, Reason: "cleanup"}
	payload := stageLeasePayload(t, e)
	staged, err := m.stageApply(context.Background(), 11, payload)
	if err != nil {
		t.Fatal(err)
	}
	injected := errors.New("journal write rejected")
	err = db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucket([]byte("journal"))
		if err != nil {
			return err
		}
		if err := bucket.Put([]byte("entry"), payload); err != nil {
			return err
		}
		return injected
	})
	staged.Discard()
	if !errors.Is(err, injected) {
		t.Fatalf("expected actual transaction rollback: %v", err)
	}
	requireStageLeaseState(t, m, before)
	if err := db.View(func(tx *bolt.Tx) error {
		if tx.Bucket([]byte("journal")) != nil {
			t.Error("rolled back journal bucket became visible")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestOrdinaryLeaseApplyPublishesDespiteCanceledCaller(t *testing.T) {
	m := stageLeaseManager()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	e := event{Version: 1, Operation: "release", Fence: 2, Epoch: 5, Record: stageLeaseRecord("a", 1, 3)}
	if err := m.apply(ctx, 11, stageLeasePayload(t, e)); err != nil {
		t.Fatalf("already-decided ordinary Apply observed caller cancellation: %v", err)
	}
	if got := m.SnapshotState(); got.Applied != 11 || got.Epoch != 5 || len(got.Leases) != 1 || got.Leases[0].ID != "b" {
		t.Fatalf("already-decided release was suppressed: %+v", got)
	}
}

func TestWALOnlyLeaseReopensOrdinaryJournalAndSnapshotTail(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	directory := t.TempDir()
	// Register only the original ApplyFunc to create the pre-optimization
	// two-transaction journal shape, then reopen with New's WAL-only path.
	a, err := authority.Open(authority.Config{Directory: filepath.Join(directory, "authority"),
		ClusterID: "writerlease", NodeID: "meta", PeerNodeID: "raft:writerlease", Incarnation: "generation",
		Epoch: 1, Role: authority.Follower, Weighted: true, ReplicationTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	clock := newRatchetLeaseClock(newSystemLeaseTimeSource())
	m := &Manager{authority: a, max: 64, now: clock.Now, state: state{leases: make(map[string]Record)}}
	t.Cleanup(func() { _ = a.Close() })
	if err := a.Register(Domain, m.apply); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark(Domain, m.AppliedSequence); err != nil {
		t.Fatal(err)
	}
	cfg := raft.Config{Directory: filepath.Join(directory, "raft"), ClusterID: "writerlease", NodeID: "meta",
		Members: []raft.Member{{ID: "meta", Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err := raft.Initialize(cfg); err != nil {
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(ctx, cfg, func(context.Context, authority.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	for !a.Status().Active {
		select {
		case <-ctx.Done():
			t.Fatal("ordinary Authority never activated")
		case <-time.After(10 * time.Millisecond):
		}
	}
	if _, err := m.FenceAll(ctx, "ordinary journal"); err != nil {
		t.Fatal(err)
	}
	old, err := m.Acquire(ctx, leaseRequest("ordinary", 20, 0, 100))
	if err != nil {
		t.Fatal(err)
	}
	renewed, err := m.Renew(ctx, old.ID, old.Epoch, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	want := m.SnapshotState()
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	f := openLeaseFixture(t, ctx, directory, false)
	t.Cleanup(func() { _ = f.authority.Close() })
	requireStageLeaseState(t, f.manager, want)
	if err := f.manager.Validate(ctx, renewed); err != nil {
		t.Fatalf("ordinary journal lost current token on WAL-only reopen: %v", err)
	}
	if _, err := f.authority.CreateLocalSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.manager.ReleaseBatch(ctx, []Record{renewed}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.manager.Acquire(ctx, leaseRequest("snapshot-tail", 21, 0, 100)); err != nil {
		t.Fatal(err)
	}
	want = f.manager.SnapshotState()
	if err := f.authority.Close(); err != nil {
		t.Fatal(err)
	}
	f = openLeaseSnapshotFixture(t, ctx, directory, false, true)
	requireStageLeaseState(t, f.manager, want)
	if err := f.manager.Validate(ctx, renewed); !errors.Is(err, ErrStale) {
		t.Fatalf("snapshot tail revived released ordinary token: %v", err)
	}
}
