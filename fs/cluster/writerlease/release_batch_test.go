package writerlease

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestReleaseBatchPreservesRenewedAndAlteredTokensAndReplays(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	directory := t.TempDir()
	f := openLeaseFixture(t, ctx, directory, true)
	t.Cleanup(func() { _ = f.authority.Close() })
	acquire := func(id string, inode uint64) Record {
		t.Helper()
		r, err := f.manager.Acquire(ctx, leaseRequest(id, inode, 0, 100))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	old := acquire("renewed", 7)
	a := acquire("release-a", 8)
	b := acquire("release-b", 9)
	renewed, err := f.manager.Renew(ctx, old.ID, old.Epoch, 20*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	wrongOwner, wrongFence, wrongExpiry := renewed, renewed, renewed
	wrongOwner.WriterID = "another-writer"
	wrongFence.Fence++
	wrongExpiry.Expires = wrongExpiry.Expires.Add(time.Second)
	wrongFirst := a
	wrongFirst.Epoch++
	before := f.authority.Status()
	epoch := f.manager.SnapshotState().Epoch
	if err := f.manager.ReleaseBatch(ctx, []Record{old, wrongOwner, wrongFence, wrongExpiry, wrongFirst, b, a, b}); err != nil {
		t.Fatal(err)
	}
	after := f.authority.Status()
	if after.Last != before.Last+1 || after.Committed != after.Last || after.Applied != after.Last || f.manager.SnapshotState().Epoch != epoch+1 {
		t.Fatalf("release batch did not use one durable command: before=%+v after=%+v", before, after)
	}
	if err := f.manager.Validate(ctx, renewed); err != nil {
		t.Fatalf("batch released newer or altered owner token: %v", err)
	}
	for _, r := range []Record{a, b} {
		if err := f.manager.Validate(ctx, r); !errors.Is(err, ErrStale) {
			t.Fatalf("matching token %q survived: %v", r.ID, err)
		}
	}
	// Entirely stale and empty batches are no-ops, including a duplicate
	// cleanup after a response was lost. They cannot add journal entries.
	for _, records := range [][]Record{nil, {old, a, b, wrongOwner, wrongFence, wrongExpiry}} {
		if err := f.manager.ReleaseBatch(ctx, records); err != nil {
			t.Fatal(err)
		}
		if got := f.authority.Status(); got.Last != after.Last || got.HeadHash != after.HeadHash {
			t.Fatalf("no-op batch changed journal: before=%+v after=%+v", after, got)
		}
	}
	if err := f.authority.Close(); err != nil {
		t.Fatal(err)
	}
	f = openLeaseFixture(t, ctx, directory, false)
	if err := f.manager.Validate(ctx, renewed); err != nil {
		t.Fatalf("replay lost preserved renewal: %v", err)
	}
	for _, r := range []Record{a, b} {
		if err := f.manager.Validate(ctx, r); !errors.Is(err, ErrStale) {
			t.Fatalf("replay revived released token %q: %v", r.ID, err)
		}
	}
	// The same ID may occur first with a stale epoch, then with the current
	// token. Only matching tokens may suppress subsequent duplicate targets.
	before = f.authority.Status()
	if err := f.manager.ReleaseBatch(ctx, []Record{old, renewed, renewed}); err != nil {
		t.Fatal(err)
	}
	if f.authority.Status().Last != before.Last+1 || !errors.Is(f.manager.Validate(ctx, renewed), ErrStale) {
		t.Fatal("stale-first duplicate hid the current token or made multiple events")
	}
}

func TestReleaseBatchBoundsAndExpiredCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	source := &testLeaseTimeSource{wall: time.Now().UTC()}
	f := openLeaseClockFixture(t, ctx, t.TempDir(), true, source)
	defer f.authority.Close()
	records := make([]Record, MaxReleaseBatch)
	for i := range records {
		request := leaseRequest("lease", uint64(i+1), 0, 100)
		request.ID = fmt.Sprintf("lease-%02d", i)
		var err error
		records[i], err = f.manager.Acquire(ctx, request)
		if err != nil {
			t.Fatal(err)
		}
	}
	before := f.authority.Status()
	tooMany := append(append([]Record(nil), records...), records[0])
	if err := f.manager.ReleaseBatch(ctx, tooMany); !errors.Is(err, ErrInvalid) || f.authority.Status().Last != before.Last {
		t.Fatalf("oversized release batch was admitted: %v", err)
	}
	// Expiry is data, not an extra release condition: the old Release path
	// can clean expired exact records too, without relying on TTL for safety.
	source.advance(11 * time.Second)
	if err := f.manager.ReleaseBatch(ctx, records); err != nil {
		t.Fatal(err)
	}
	if len(f.manager.Snapshot()) != 0 || f.authority.Status().Last != before.Last+1 {
		t.Fatal("maximum batch did not clean all expired exact records in one event")
	}
}

func TestReleaseBatchAdmissionFailureNeverDeletesAppliedState(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	f := openLeaseFixture(t, ctx, t.TempDir(), true)
	defer f.authority.Close()
	r, err := f.manager.Acquire(ctx, leaseRequest("retained", 7, 0, 100))
	if err != nil {
		t.Fatal(err)
	}
	before := f.manager.SnapshotState()
	entered, resume, finished := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		finished <- f.authority.ViewBarrier(ctx, func(authority.Status) error {
			close(entered)
			select {
			case <-resume:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("Authority view did not acquire gate")
	}
	attempt, stop := context.WithTimeout(ctx, 25*time.Millisecond)
	err = f.manager.ReleaseBatch(attempt, []Record{r})
	stop()
	close(resume)
	if viewErr := <-finished; viewErr != nil {
		t.Fatal(viewErr)
	}
	if !errors.Is(err, context.DeadlineExceeded) || !reflect.DeepEqual(before, f.manager.SnapshotState()) {
		t.Fatalf("canceled admission deleted applied state: %v", err)
	}
	if err := f.authority.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.manager.ReleaseBatch(ctx, []Record{r}); err == nil || !reflect.DeepEqual(before, f.manager.SnapshotState()) {
		t.Fatalf("closed Authority release changed state: %v", err)
	}
}
