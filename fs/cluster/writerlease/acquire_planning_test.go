package writerlease

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

// Frozen from 490267e manager.go:283-293,519-524 and acquire_batch.go:142-172.
// Keep the clone and owner/conflict predicates independent of production helpers.
// This oracle and every test remain usable if a planning optimization is withdrawn.
func frozenAcquirePlanning(s state, req Request, now time.Time, max int) (event, error) {
	leases := make(map[string]Record, len(s.leases))
	for id, record := range s.leases {
		leases[id] = record
	}
	record := Record{ID: req.ID, NamespaceID: req.NamespaceID, FileID: req.FileID,
		WriterID: req.WriterID, SessionID: req.SessionID, HandleID: req.HandleID,
		Start: req.Start, End: req.End, Exclusive: req.Exclusive, Expires: now.Add(req.TTL)}
	remove := make([]string, 0)
	reused := false
	for id, held := range leases {
		if !now.Before(held.Expires) {
			remove = append(remove, id)
			continue
		}
		if id == record.ID {
			owner := record.ID == held.ID && record.NamespaceID == held.NamespaceID && record.FileID == held.FileID &&
				record.WriterID == held.WriterID && record.SessionID == held.SessionID && record.HandleID == held.HandleID &&
				record.Start == held.Start && record.End == held.End && record.Exclusive == held.Exclusive
			if !owner {
				return event{}, fmt.Errorf("%w: lease ID belongs to another owner", ErrConflict)
			}
			reused = true
			continue
		}
		if record.NamespaceID == held.NamespaceID && record.FileID == held.FileID &&
			(record.Exclusive || held.Exclusive || record.Start < held.End && held.Start < record.End) {
			return event{}, fmt.Errorf("%w: held by %s until %s", ErrConflict, held.ID, held.Expires.Format(time.RFC3339Nano))
		}
	}
	if !reused && len(leases)-len(remove) >= max {
		return event{}, ErrCapacity
	}
	if s.epoch == ^uint64(0) {
		return event{}, fmt.Errorf("%w: lease epoch exhausted", ErrInvalid)
	}
	record.Fence, record.Epoch = s.fence, s.epoch+1
	return event{Version: 1, Operation: "acquire", Fence: s.fence,
		Epoch: record.Epoch, Record: record, Remove: remove}, nil
}

func TestAcquirePlanningFrozenOracleAndOwnedResult(t *testing.T) {
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	held := stageLeaseRecord("held", 7, 3)
	held.Expires = now.Add(time.Minute)
	expired := held
	expired.Expires = now
	justLive, justExpired := held, held
	justLive.Expires, justExpired.Expires = now.Add(time.Nanosecond), now.Add(-time.Nanosecond)
	adjacent := leaseRequest("new", 7, 100, 200)
	overlap := leaseRequest("new", 7, 50, 150)
	exclusive := adjacent
	exclusive.Exclusive = true
	reuse := leaseRequest("held", 7, 0, 100)
	foreign := reuse
	foreign.WriterID = "other"
	otherNamespace := overlap
	otherNamespace.NamespaceID = "other"
	for _, tc := range []struct {
		name    string
		req     Request
		records []Record
		max     int
		epoch   uint64
		err     error
	}{
		{"empty", adjacent, nil, 1, 3, nil},
		{"adjacent", adjacent, []Record{held}, 2, 3, nil},
		{"overlap", overlap, []Record{held}, 2, 3, ErrConflict},
		{"exclusive", exclusive, []Record{held}, 2, 3, ErrConflict},
		{"namespace", otherNamespace, []Record{held}, 2, 3, nil},
		{"same-id-at-capacity", reuse, []Record{held}, 1, 3, nil},
		{"foreign-active-id", foreign, []Record{held}, 1, 3, ErrConflict},
		{"expired-id-new-owner", foreign, []Record{expired}, 1, 3, nil},
		{"expired-frees-capacity", adjacent, []Record{expired}, 1, 3, nil},
		{"just-expired-capacity", adjacent, []Record{justExpired}, 1, 3, nil},
		{"not-yet-expired-capacity", adjacent, []Record{justLive}, 1, 3, ErrCapacity},
		{"live-capacity", adjacent, []Record{held}, 1, 3, ErrCapacity},
		{"epoch-exhausted", adjacent, nil, 1, ^uint64(0), ErrInvalid},
		{"last-legal-epoch", adjacent, nil, 1, ^uint64(0) - 1, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := state{leases: make(map[string]Record), fence: 2, epoch: tc.epoch, applied: 9}
			before := state{leases: make(map[string]Record), fence: 2, epoch: tc.epoch, applied: 9}
			for _, record := range tc.records {
				s.leases[record.ID], before.leases[record.ID] = record, record
			}
			request := tc.req
			want, wantErr := frozenAcquirePlanning(s, request, now, tc.max)
			got, gotErr := planAcquisition(s, request, now, tc.max)
			if !errors.Is(gotErr, tc.err) || !errors.Is(wantErr, tc.err) {
				t.Fatalf("error category: got=%v oracle=%v want=%v", gotErr, wantErr, tc.err)
			}
			// Map iteration does not promise an ordering for expired IDs.
			sort.Strings(got.Remove)
			sort.Strings(want.Remove)
			if !reflect.DeepEqual(got, want) || tc.req != request {
				t.Fatalf("planning differs or changed request: got=%+v want=%+v", got, want)
			}
			got.Record.WriterID = "changed-output"
			for i := range got.Remove {
				got.Remove[i] = "changed-output"
			}
			if !reflect.DeepEqual(s, before) {
				t.Fatal("planning/error/output mutation changed the borrowed input")
			}
		})
	}
}

func TestScalarAcquireConcurrentRangesCancelAndReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	directory := t.TempDir()
	f := openLeaseFixture(t, ctx, directory, true)
	defer func() { _ = f.authority.Close() }()
	before := f.authority.Status().Last
	stopped, stop := context.WithCancel(ctx)
	stop()
	if record, err := f.manager.Acquire(stopped, leaseRequest("cancelled", 7, 0, 100)); !errors.Is(err, context.Canceled) || record != (Record{}) {
		t.Fatalf("already-cancelled Acquire: record=%+v error=%v", record, err)
	}
	if f.authority.Status().Last != before || len(f.manager.Snapshot()) != 0 {
		t.Fatal("definitely unproposed cancellation changed the journal or leases")
	}
	type outcome struct {
		record Record
		err    error
	}
	results := make(chan outcome, 8)
	start := make(chan struct{})
	var callers sync.WaitGroup
	for i := range 8 {
		callers.Add(1)
		go func() {
			defer callers.Done()
			<-start
			req := leaseRequest(fmt.Sprintf("writer-%d", i), 7, int64(i*100), int64((i+1)*100))
			req.TTL = time.Minute
			record, err := f.manager.Acquire(ctx, req)
			results <- outcome{record, err}
		}()
	}
	close(start)
	callers.Wait() // Join every public caller before inspecting results/closing storage.
	close(results)
	records := make([]Record, 0, 8)
	epochs := make(map[uint64]bool)
	for result := range results {
		if result.err != nil || epochs[result.record.Epoch] {
			t.Fatalf("concurrent scalar result: %+v repeated=%v", result, epochs[result.record.Epoch])
		}
		epochs[result.record.Epoch] = true
		records = append(records, result.record)
	}
	for _, record := range records {
		if err := f.manager.Validate(ctx, record); err != nil {
			t.Fatal(err)
		}
	}
	cut, image := f.authority.Status().Last, f.manager.SnapshotState()
	if _, err := f.manager.Acquire(ctx, leaseRequest("overlap", 7, 0, 800)); !errors.Is(err, ErrConflict) {
		t.Fatalf("overlapping ninth writer: %v", err)
	}
	if f.authority.Status().Last != cut || !reflect.DeepEqual(f.manager.SnapshotState(), image) {
		t.Fatal("rejected conflict appended or pruned applied state")
	}
	renewed, err := f.manager.Renew(ctx, records[0].ID, records[0].Epoch, 2*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.manager.Release(ctx, records[1].ID, records[1].Epoch); err != nil {
		t.Fatal(err)
	}
	image = f.manager.SnapshotState()
	if err := f.authority.Close(); err != nil {
		t.Fatal(err)
	}
	f = openLeaseFixture(t, ctx, directory, false)
	requireStageLeaseState(t, f.manager, image)
	if err := f.manager.Validate(ctx, renewed); err != nil {
		t.Fatal(err)
	}
	for _, old := range records[:2] {
		if err := f.manager.Validate(ctx, old); !errors.Is(err, ErrStale) {
			t.Fatalf("replay revived old token: %v", err)
		}
	}
}

func waitAcquirePlanning(t *testing.T, ctx context.Context, condition func() bool) {
	t.Helper()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for !condition() {
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("lease boundary did not complete: %v", ctx.Err())
		}
	}
}

func TestScalarAcquireCommittedCancellationFinishesAndReplays(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	directory := t.TempDir()
	a, err := authority.Open(authority.Config{Directory: filepath.Join(directory, "authority"),
		ClusterID: "writerlease", NodeID: "meta", PeerNodeID: "raft:writerlease", Incarnation: "generation",
		Epoch: 1, Role: authority.Follower, Weighted: true, ReplicationTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	clock := newRatchetLeaseClock(newSystemLeaseTimeSource())
	m := &Manager{authority: a, max: 64, now: clock.Now, state: state{leases: make(map[string]Record)}}
	entered, release := make(chan uint64, 1), make(chan struct{})
	var releaseOnce, pauseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	var callers sync.WaitGroup
	defer func() { unblock(); cancel(); callers.Wait(); _ = a.Close() }()
	// Wrap the first registration, not an already-registered New manager. The
	// pause precedes the real Stage lock; all durable behavior remains original.
	stage := func(call context.Context, sequence uint64, payload []byte) (authority.StagedApply, error) {
		pauseOnce.Do(func() { entered <- sequence; <-release })
		return m.stageApply(call, sequence, payload)
	}
	if err := a.RegisterWALOnlyBatch(Domain, m.apply, stage, m.stageBatchApply); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark(Domain, m.AppliedSequence); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterSnapshotParticipant(Domain, authority.SnapshotParticipant{Capture: m.CaptureSnapshot, Restore: m.RestoreSnapshot}); err != nil {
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
	waitAcquirePlanning(t, ctx, func() bool { return a.Status().Active })
	beforeCommit, before := a.RaftStatus().Commit, m.SnapshotState()
	call, stop := context.WithCancel(ctx)
	defer stop()
	type outcome struct {
		record Record
		err    error
	}
	done := make(chan outcome, 1)
	req := leaseRequest("late-scalar", 9, 0, 100)
	req.TTL = time.Minute
	callers.Add(1)
	go func() { defer callers.Done(); record, err := m.Acquire(call, req); done <- outcome{record, err} }()
	var sequence uint64
	select {
	case sequence = <-entered:
	case <-ctx.Done():
		t.Fatal("real scalar Stage never entered")
	}
	if a.RaftStatus().Commit <= beforeCommit || sequence != before.Applied+1 {
		t.Fatal("pause was not after the new command's real Raft commit")
	}
	stop()
	select {
	case result := <-done:
		if !errors.Is(result.err, context.Canceled) || !errors.Is(result.err, authority.ErrIndeterminate) || result.record != (Record{}) {
			t.Fatalf("cancelled committed scalar outcome changed: %+v", result)
		}
	case <-ctx.Done():
		t.Fatal("cancelled proposal caller did not return")
	}
	callers.Wait()
	if !reflect.DeepEqual(m.SnapshotState(), before) {
		t.Fatal("Stage pause published a token early")
	}
	unblock()
	waitAcquirePlanning(t, ctx, func() bool { s := a.Status(); return s.Active && !s.Pending && s.Applied == sequence })
	image := m.SnapshotState()
	if len(image.Leases) != 1 || image.Leases[0].ID != req.ID || image.Epoch != before.Epoch+1 || image.Applied != sequence {
		t.Fatalf("late committed lease was lost/duplicated: %+v", image)
	}
	late := image.Leases[0]
	renewed, err := m.Renew(ctx, late.ID, late.Epoch, 2*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.ReleaseBatch(ctx, []Record{late}); err != nil {
		t.Fatal(err)
	}
	if err := m.Validate(ctx, renewed); err != nil {
		t.Fatalf("old cleanup revoked renewed owner: %v", err)
	}
	image = m.SnapshotState()
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	f := openLeaseFixture(t, ctx, directory, false)
	a, m = f.authority, f.manager
	requireStageLeaseState(t, m, image)
	if err := m.Validate(ctx, late); !errors.Is(err, ErrStale) {
		t.Fatalf("replay revived pre-renew token: %v", err)
	}
	if err := m.Validate(ctx, renewed); err != nil {
		t.Fatal(err)
	}
}
