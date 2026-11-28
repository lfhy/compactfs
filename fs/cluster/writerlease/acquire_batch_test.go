package writerlease

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

func leaseBatchRequests(requests ...Request) []AcquireRequest {
	result := make([]AcquireRequest, len(requests))
	for i, request := range requests {
		result[i].Request = request // nil Context deliberately inherits the group.
	}
	return result
}

func TestAcquireBatchDurableRangesRemainV1AndReplayWithScalarEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	directory := t.TempDir()
	f := openLeaseFixture(t, ctx, directory, true)
	t.Cleanup(func() { _ = f.authority.Close() })
	old, err := f.manager.Acquire(ctx, leaseRequest("scalar-before", 10, 0, 100))
	if err != nil {
		t.Fatal(err)
	}
	before := f.authority.Status()
	requests := leaseBatchRequests(leaseRequest("window-a", 7, 0, 100),
		leaseRequest("window-b", 7, 100, 200), leaseRequest("window-c", 7, 200, 300))
	requests[1].Request.ID = "" // generated IDs belong to the returned result.
	input := append([]AcquireRequest(nil), requests...)
	records, err := f.manager.AcquireBatch(ctx, requests)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 3 || !reflect.DeepEqual(requests, input) || records[1].ID == "" {
		t.Fatalf("lost ordered records or mutated caller input: records=%+v", records)
	}
	after := f.authority.Status()
	if after.Last != before.Last+3 || after.Committed != after.Last || after.Applied != after.Last || after.Pending {
		t.Fatalf("batch did not commit/apply all original event slots: before=%+v after=%+v", before, after)
	}
	for i, record := range records {
		if record.Start != int64(i*100) || record.Epoch != old.Epoch+uint64(i)+1 {
			t.Fatalf("wrong virtual order: record=%+v", record)
		}
		if err := f.manager.Validate(ctx, record); err != nil {
			t.Fatalf("batch token not active: %v", err)
		}
	}
	renewed, err := f.manager.Renew(ctx, records[0].ID, records[0].Epoch, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.manager.ReleaseBatch(ctx, records[1:]); err != nil {
		t.Fatal(err)
	}
	if err := f.authority.Close(); err != nil {
		t.Fatal(err)
	}
	// The group occupies three unchanged v1 journal slots, so an ordinary
	// scalar replay consumer can read it without a new command decoder.
	offline, err := authority.Open(authority.Config{Directory: filepath.Join(directory, "authority"),
		ClusterID: "writerlease", NodeID: "meta", PeerNodeID: "raft:writerlease", Incarnation: "generation",
		Epoch: 1, Role: authority.Follower, Weighted: true})
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	if err := offline.Register(Domain, func(_ context.Context, sequence uint64, payload []byte) error {
		if sequence <= before.Last || sequence > before.Last+uint64(len(records)) {
			return nil
		}
		e, err := decodeLeaseEvent(payload)
		if err != nil {
			return err
		}
		if e.Version != 1 || e.Operation != "acquire" || e.Record != records[seen] {
			return fmt.Errorf("batch changed scalar journal event: %+v", e)
		}
		seen++
		return nil
	}); err != nil {
		_ = offline.Close()
		t.Fatal(err)
	}
	err = offline.ReplayDomain(ctx, Domain)
	closeErr := offline.Close()
	if err != nil || closeErr != nil || seen != len(records) {
		t.Fatalf("ordinary replay did not observe all original v1 slots: seen=%d replay=%v close=%v", seen, err, closeErr)
	}
	f = openLeaseFixture(t, ctx, directory, false)
	for _, record := range []Record{old, renewed} {
		if err := f.manager.Validate(ctx, record); err != nil {
			t.Fatalf("mixed scalar/batch journal replay lost token %s: %v", record.ID, err)
		}
	}
	for _, record := range records {
		if err := f.manager.Validate(ctx, record); !errors.Is(err, ErrStale) {
			t.Fatalf("replay revived superseded batch token %s: %v", record.ID, err)
		}
	}
}

func TestAcquireBatchWholeGroupValidationNeverPrunesOrPublishesPartialState(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	source := &testLeaseTimeSource{wall: time.Now().UTC()}
	f := openLeaseClockFixture(t, ctx, t.TempDir(), true, source)
	defer f.authority.Close()
	if _, err := f.manager.Acquire(ctx, leaseRequest("expired", 9, 0, 100)); err != nil {
		t.Fatal(err)
	}
	source.advance(11 * time.Second)
	before, cut := f.manager.SnapshotState(), f.authority.Status()
	exclusive := leaseRequest("exclusive", 7, 100, 200)
	exclusive.Exclusive = true
	for _, requests := range [][]AcquireRequest{
		leaseBatchRequests(leaseRequest("first", 7, 0, 100), leaseRequest("conflict", 7, 50, 150)),
		leaseBatchRequests(leaseRequest("first", 7, 0, 100), exclusive),
		leaseBatchRequests(exclusive, leaseRequest("second", 7, 0, 100)),
	} {
		records, err := f.manager.AcquireBatch(ctx, requests)
		if !errors.Is(err, ErrConflict) || records != nil {
			t.Fatalf("partially accepted conflicting group: records=%+v err=%v", records, err)
		}
		requireStageLeaseState(t, f.manager, before)
		if got := f.authority.Status(); got.Last != cut.Last || got.HeadHash != cut.HeadHash {
			t.Fatalf("rejected prepare appended or pruned: before=%+v after=%+v", cut, got)
		}
	}
}

func TestAcquireBatchBoundsCapacityAndExpiredCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	source := &testLeaseTimeSource{wall: time.Now().UTC()}
	f := openLeaseClockFixture(t, ctx, t.TempDir(), true, source)
	defer f.authority.Close()
	requests := make([]AcquireRequest, MaxAcquireBatch)
	for i := range requests {
		requests[i].Request = leaseRequest(fmt.Sprintf("lease-%02d", i), 1+uint64(i), 0, 100)
	}
	cut := f.authority.Status()
	if records, err := f.manager.AcquireBatch(ctx, append(append([]AcquireRequest(nil), requests...), requests[0])); !errors.Is(err, ErrInvalid) || records != nil || f.authority.Status().Last != cut.Last {
		t.Fatalf("oversized group admitted: records=%+v error=%v", records, err)
	}
	if records, err := f.manager.AcquireBatch(ctx, requests); err != nil || len(records) != MaxAcquireBatch {
		t.Fatalf("exactly 64 acquisitions failed: count=%d error=%v", len(records), err)
	}
	cut = f.authority.Status()
	if records, err := f.manager.AcquireBatch(ctx, leaseBatchRequests(leaseRequest("over-capacity", 999, 0, 100))); !errors.Is(err, ErrCapacity) || records != nil || f.authority.Status().Last != cut.Last {
		t.Fatalf("capacity error changed applied prefix: records=%+v error=%v", records, err)
	}
	source.advance(11 * time.Second)
	records, err := f.manager.AcquireBatch(ctx, leaseBatchRequests(leaseRequest("replacement-a", 7, 0, 100),
		leaseRequest("replacement-b", 7, 100, 200)))
	if err != nil || len(records) != 2 || len(f.manager.Snapshot()) != 2 {
		t.Fatalf("expired cleanup did not free capacity in private sequence: records=%+v error=%v", records, err)
	}
}

func TestAcquireBatchOneClockCutCannotExpireItsOwnEarlierRecords(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	f := openLeaseFixture(t, ctx, t.TempDir(), true)
	defer f.authority.Close()
	base := time.Now().UTC()
	var reads atomic.Int32
	f.manager.now = func() time.Time {
		if reads.Add(1) == 1 {
			return base
		}
		return base.Add(24 * time.Hour)
	}
	records, err := f.manager.AcquireBatch(ctx, leaseBatchRequests(leaseRequest("clock-a", 7, 0, 100),
		leaseRequest("clock-b", 7, 100, 200)))
	if err != nil {
		t.Fatal(err)
	}
	if reads.Load() != 1 || len(f.manager.Snapshot()) != 2 || len(records) != 2 {
		t.Fatalf("planning clock jump removed an earlier group token: reads=%d records=%+v", reads.Load(), records)
	}
	for _, record := range records {
		if !record.Expires.Equal(base.Add(10 * time.Second)) {
			t.Fatalf("group used different logical clock cuts: %+v", record)
		}
	}
}

func TestAcquireBatchRejectsDuplicateIDsInvalidAndCanceledInputsBeforeProposal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	f := openLeaseFixture(t, ctx, t.TempDir(), true)
	defer f.authority.Close()
	cut := f.authority.Status()
	request := leaseRequest("same", 7, 0, 100)
	if records, err := f.manager.AcquireBatch(ctx, leaseBatchRequests(request, request)); !errors.Is(err, ErrInvalid) || records != nil {
		t.Fatalf("duplicate IDs returned a success with an already superseded token: %+v %v", records, err)
	}
	invalid := request
	invalid.FileID = 0
	if records, err := f.manager.AcquireBatch(ctx, leaseBatchRequests(request, invalid)); !errors.Is(err, ErrInvalid) || records != nil {
		t.Fatalf("invalid group was admitted: %+v %v", records, err)
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	requests := leaseBatchRequests(request, leaseRequest("later-canceled", 8, 0, 100))
	requests[1].Context = canceled
	if records, err := f.manager.AcquireBatch(ctx, requests); !errors.Is(err, context.Canceled) || records != nil {
		t.Fatalf("selected canceled request was ignored: %+v %v", records, err)
	}
	if records, err := f.manager.AcquireBatch(canceled, leaseBatchRequests(request)); !errors.Is(err, context.Canceled) || records != nil {
		t.Fatalf("canceled group was admitted: %+v %v", records, err)
	}
	if got := f.authority.Status(); got.Last != cut.Last || len(f.manager.Snapshot()) != 0 {
		t.Fatalf("rejected group changed durable or RAM state: %+v", got)
	}
	if records, err := f.manager.AcquireBatch(ctx, nil); err != nil || records != nil {
		t.Fatalf("empty group was not a no-op: %+v %v", records, err)
	}
}

func TestAcquireBatchSelectedCancellationDuringPlanningChangesNoAppliedState(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	f := openLeaseFixture(t, ctx, t.TempDir(), true)
	defer f.authority.Close()
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	releaseClock := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseClock()
	original := f.manager.now
	f.manager.now = func() time.Time { close(entered); <-release; return original() }
	call, stop := context.WithCancel(ctx)
	requests := leaseBatchRequests(leaseRequest("planning-a", 7, 0, 100), leaseRequest("planning-b", 7, 100, 200))
	requests[1].Context = call
	cut, before := f.authority.Status(), f.manager.SnapshotState()
	done := make(chan error, 1)
	go func() {
		records, err := f.manager.AcquireBatch(ctx, requests)
		if records != nil {
			err = errors.Join(err, errors.New("unproposed tokens escaped failed planning"))
		}
		done <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("batch planning did not start")
	}
	stop()
	releaseClock()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || errors.Is(err, authority.ErrIndeterminate) {
			t.Fatalf("cancel before proposal was not definite: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("selected caller cancellation was not joined")
	}
	requireStageLeaseState(t, f.manager, before)
	if f.authority.Status().Last != cut.Last {
		t.Fatal("canceled planning appended an event")
	}
}

func TestAcquireBatchUnknownReturnsExactCleanupRecordsAndLateApplySurvivesCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	f := openLeaseFixture(t, ctx, t.TempDir(), true)
	defer f.authority.Close()
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	releaseClock := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseClock()
	original := f.manager.now
	var calls atomic.Int32
	f.manager.now = func() time.Time {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
		return original()
	}
	call, stop := context.WithCancel(ctx)
	defer stop()
	requests := leaseBatchRequests(leaseRequest("unknown-a", 7, 0, 100), leaseRequest("unknown-b", 7, 100, 200))
	requests[1].Context = call
	type outcome struct {
		records []Record
		err     error
	}
	done := make(chan outcome, 1)
	before := f.authority.RaftStatus()
	go func() { records, err := f.manager.AcquireBatch(ctx, requests); done <- outcome{records, err} }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("batch planner did not reach its logical clock cut")
	}
	// Planning owns only its private copy now. Hold the real applied state so
	// the real single-voter WAL commits but the FSM cannot publish yet.
	f.manager.mu.Lock()
	held := true
	defer func() {
		if held {
			f.manager.mu.Unlock()
		}
	}()
	releaseClock()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for f.authority.RaftStatus().Commit < before.Commit+2 {
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("real Raft batch was not durably committed")
		}
	}
	stop()
	var unknown outcome
	select {
	case unknown = <-done:
	case <-ctx.Done():
		t.Fatal("selected caller cancellation failed to release the proposal owner")
	}
	if !errors.Is(unknown.err, authority.ErrIndeterminate) || !errors.Is(unknown.err, context.Canceled) || len(unknown.records) != 2 {
		t.Fatalf("unknown result lost its exact cleanup identity: %+v %v", unknown.records, unknown.err)
	}
	if len(f.manager.state.leases) != 0 {
		t.Fatal("unapplied tokens were published before the borrowed apply lock")
	}
	f.manager.mu.Unlock()
	held = false
	for {
		status := f.authority.Status()
		if status.Active && status.Applied == 2 && !status.Pending {
			break
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("already committed batch did not finish despite caller cancellation: %+v", status)
		}
	}
	for _, record := range unknown.records {
		if err := f.manager.Validate(ctx, record); err != nil {
			t.Fatalf("late committed token differs from returned exact identity: %+v %v", record, err)
		}
	}
	renewed, err := f.manager.Renew(ctx, unknown.records[0].ID, unknown.records[0].Epoch, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.manager.ReleaseBatch(ctx, unknown.records); err != nil {
		t.Fatal(err)
	}
	if err := f.manager.Validate(ctx, renewed); err != nil {
		t.Fatalf("late cleanup revoked a newer owner epoch: %v", err)
	}
	if err := f.manager.Validate(ctx, unknown.records[1]); !errors.Is(err, ErrStale) {
		t.Fatalf("late cleanup did not release its exact batch token: %v", err)
	}
}

func TestAcquireBatchUnsupportedEngineNeverFallsBackToScalarPartialCommits(t *testing.T) {
	a, err := authority.Open(authority.Config{Directory: filepath.Join(t.TempDir(), "authority"),
		ClusterID: "paired-batch", NodeID: "meta", PeerNodeID: "peer", Incarnation: "generation",
		Epoch: 1, Role: authority.Follower})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	m, err := New(a, 64)
	if err != nil {
		t.Fatal(err)
	}
	before := a.Status()
	if records, err := m.AcquireBatch(t.Context(), leaseBatchRequests(leaseRequest("unsupported", 7, 0, 100))); !errors.Is(err, authority.ErrNotReady) || records != nil {
		t.Fatalf("unsupported engine did not fail closed: %+v %v", records, err)
	}
	if after := a.Status(); after.Last != before.Last || len(m.Snapshot()) != 0 {
		t.Fatalf("unsupported batch performed scalar work: %+v", after)
	}
}

func TestAcquireBatchSnapshotRestoreAndMixedTailSurviveTwoReopens(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	directory := t.TempDir()
	f := openLeaseSnapshotFixture(t, ctx, directory, true, false)
	t.Cleanup(func() { _ = f.authority.Close() })
	if _, err := f.manager.FenceAll(ctx, "batch snapshot generation"); err != nil {
		t.Fatal(err)
	}
	requests := leaseBatchRequests(leaseRequest("snapshot-a", 11, 0, 100),
		leaseRequest("snapshot-b", 11, 100, 200), leaseRequest("snapshot-c", 11, 200, 300))
	for i := range requests {
		requests[i].Request.TTL = time.Minute
	}
	records, err := f.manager.AcquireBatch(ctx, requests)
	if err != nil {
		t.Fatal(err)
	}
	image := f.manager.SnapshotState()
	snapshot, err := f.authority.CreateLocalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.LastIncludedIndex == 0 || len(snapshot.Payload) == 0 {
		t.Fatalf("batch did not produce a complete Authority snapshot: %+v", snapshot)
	}
	if err := f.authority.Close(); err != nil {
		t.Fatal(err)
	}
	f = openLeaseSnapshotFixture(t, ctx, directory, false, true)
	requireStageLeaseState(t, f.manager, image)
	for _, record := range records {
		if err := f.manager.Validate(ctx, record); err != nil {
			t.Fatalf("fresh snapshot restore changed a batch token: %v", err)
		}
	}
	renewed, err := f.manager.Renew(ctx, records[0].ID, records[0].Epoch, 2*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.manager.Release(ctx, records[1].ID, records[1].Epoch); err != nil {
		t.Fatal(err)
	}
	scalarRequest := leaseRequest("scalar-tail", 20, 0, 100)
	scalarRequest.TTL = time.Minute
	scalar, err := f.manager.Acquire(ctx, scalarRequest)
	if err != nil {
		t.Fatal(err)
	}
	tailRequests := leaseBatchRequests(leaseRequest("batch-tail-a", 21, 0, 100),
		leaseRequest("batch-tail-b", 21, 100, 200))
	for i := range tailRequests {
		tailRequests[i].Request.TTL = time.Minute
	}
	tail, err := f.manager.AcquireBatch(ctx, tailRequests)
	if err != nil {
		t.Fatal(err)
	}
	want := f.manager.SnapshotState()
	for reopen := range 2 {
		if err := f.authority.Close(); err != nil {
			t.Fatal(err)
		}
		f = openLeaseSnapshotFixture(t, ctx, directory, false, true)
		requireStageLeaseState(t, f.manager, want)
		if got := f.authority.RaftStatus().SnapshotIndex; got != snapshot.LastIncludedIndex {
			t.Fatalf("reopen %d did not use the original batch snapshot: got=%d want=%d", reopen, got, snapshot.LastIncludedIndex)
		}
		for _, record := range append([]Record{records[2], renewed, scalar}, tail...) {
			if err := f.manager.Validate(ctx, record); err != nil {
				t.Fatalf("reopen %d lost an exact mixed-tail token: %v", reopen, err)
			}
		}
		for _, record := range records[:2] {
			if err := f.manager.Validate(ctx, record); !errors.Is(err, ErrStale) {
				t.Fatalf("reopen %d revived a superseded/released snapshot token: %v", reopen, err)
			}
		}
	}
}
