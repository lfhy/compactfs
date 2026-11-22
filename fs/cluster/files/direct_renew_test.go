package files

import (
	"context"
	"errors"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

type testWriterLeases struct {
	mu       sync.Mutex
	next     uint64
	records  map[string]writerlease.Record
	releases int
}

func newTestWriterLeases() *testWriterLeases {
	return &testWriterLeases{records: make(map[string]writerlease.Record)}
}

func TestTypedNilWriterLeaseSurfaceIsAbsent(t *testing.T) {
	var manager *writerlease.Manager
	if normalizeWriterLeases(manager) != nil {
		t.Fatal("typed nil manager was treated as a live durable lease surface")
	}
}

func (l *testWriterLeases) Acquire(ctx context.Context, req writerlease.Request) (writerlease.Record, error) {
	if err := ctx.Err(); err != nil {
		return writerlease.Record{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, held := range l.records {
		if held.NamespaceID == req.NamespaceID && held.FileID == req.FileID && (req.Exclusive || held.Exclusive || held.Start < req.End && req.Start < held.End) {
			return writerlease.Record{}, writerlease.ErrConflict
		}
	}
	l.next++
	record := writerlease.Record{ID: req.ID, NamespaceID: req.NamespaceID, FileID: req.FileID, WriterID: req.WriterID, SessionID: req.SessionID, HandleID: req.HandleID, Start: req.Start, End: req.End, Exclusive: req.Exclusive, Fence: 1, Epoch: l.next, Expires: time.Now().Add(req.TTL)}
	l.records[record.ID] = record
	return record, nil
}

func (l *testWriterLeases) Renew(ctx context.Context, id string, epoch uint64, ttl time.Duration) (writerlease.Record, error) {
	if err := ctx.Err(); err != nil {
		return writerlease.Record{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	record, ok := l.records[id]
	if !ok || record.Epoch != epoch {
		return writerlease.Record{}, writerlease.ErrStale
	}
	l.next++
	record.Epoch, record.Expires = l.next, time.Now().Add(ttl)
	l.records[id] = record
	return record, nil
}

func (l *testWriterLeases) Release(ctx context.Context, id string, epoch uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	record, ok := l.records[id]
	if !ok || record.Epoch != epoch {
		return writerlease.ErrStale
	}
	delete(l.records, id)
	l.releases++
	return nil
}

func (l *testWriterLeases) Validate(ctx context.Context, want writerlease.Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	got, ok := l.records[want.ID]
	if !ok || got.Epoch != want.Epoch || got.Fence != want.Fence {
		return writerlease.ErrStale
	}
	return nil
}

func TestDirectRenewAdvancesEpochAndRefreshesGrantExpiry(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx := context.Background()
	file, err := f.client.CreateData(ctx, 1, "renew", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("abcdefgh"), 0); err != nil {
		t.Fatal(err)
	}
	leases := newTestWriterLeases()
	f.server.cfg.Leases = leases
	f.server.cfg.PlanTTL = 2 * time.Second

	begin, err := file.(*File).call(ctx, "direct.begin", request{Offset: 0, Size: 4})
	if err != nil {
		t.Fatal(err)
	}
	plan := *begin.Direct
	if plan.LeaseEpoch == 0 || plan.LeaseFence == 0 || plan.RenewAfter.IsZero() || len(plan.Leaves) == 0 {
		t.Fatalf("incomplete durable plan: %+v", plan)
	}
	oldExpiry := plan.Expires
	for _, grants := range plan.Leaves {
		for _, grant := range grants {
			if grant.Credentials.Expiration.Before(oldExpiry) {
				t.Fatalf("initial grant expiry=%s plan=%s", grant.Credentials.Expiration, oldExpiry)
			}
		}
	}
	time.Sleep(20 * time.Millisecond)
	renewed, err := file.(*File).call(ctx, "direct.renew", request{Lease: plan.ID, LeaseEpoch: plan.LeaseEpoch, LeaseFence: plan.LeaseFence})
	if err != nil {
		t.Fatal(err)
	}
	if renewed.Direct == nil || renewed.Direct.ID != plan.ID || renewed.Direct.LeaseEpoch <= plan.LeaseEpoch || !renewed.Direct.Expires.After(oldExpiry) {
		t.Fatalf("renewed plan: %+v", renewed.Direct)
	}
	for _, grants := range renewed.Direct.Leaves {
		for _, grant := range grants {
			if !grant.Credentials.Expiration.After(oldExpiry) {
				t.Fatalf("stale read grant survived renewal: %s", grant.Credentials.Expiration)
			}
		}
	}
	if _, err := file.(*File).call(ctx, "direct.renew", request{Lease: plan.ID, LeaseEpoch: plan.LeaseEpoch, LeaseFence: plan.LeaseFence}); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("superseded renewal epoch: %v", err)
	}
	if _, err := file.(*File).call(ctx, "direct.renew", request{Lease: plan.ID, LeaseEpoch: renewed.Direct.LeaseEpoch, LeaseFence: plan.LeaseFence + 1}); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("forged renewal fence: %v", err)
	}
	local := f.server.leases[plan.ID]
	if local == nil || local.durable == nil || local.durable.Epoch != renewed.Direct.LeaseEpoch {
		t.Fatalf("server did not install renewed durable token: %+v", local)
	}
	if err := f.server.leaseAdmission(local)(ctx); err != nil {
		t.Fatalf("renewed token did not pass metadata admission: %v", err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for {
		leases.mu.Lock()
		released := leases.releases == 1
		leases.mu.Unlock()
		if released {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("renewed lease was not released by the closing handle")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestDirectClientRenewsBeforeUploadAndCommit(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	leases := newTestWriterLeases()
	f.server.cfg.Leases = leases
	ctx := context.Background()
	file, err := f.client.CreateData(ctx, 1, "client-renew", 0)
	if err != nil {
		t.Fatal(err)
	}
	cli := file.(*File)
	cli.client.connectionMu.Lock()
	cli.client.info.WriterRenew = true
	cli.client.connectionMu.Unlock()
	begin, err := cli.call(ctx, "direct.begin", request{Offset: 0, Size: 1})
	if err != nil {
		t.Fatal(err)
	}
	plan := *begin.Direct
	// Epoch is the writer-lease domain event sequence, not a per-lease counter.
	// Another writer can advance it before this lease is renewed, so the client
	// must accept a strictly newer epoch rather than requiring exactly +1.
	other, err := leases.Acquire(ctx, writerlease.Request{
		ID: "other-writer", NamespaceID: f.server.cfg.NamespaceID, FileID: file.Inode() + 1,
		WriterID: "other", SessionID: "other-session", HandleID: "other-handle",
		Start: 0, End: 1, TTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := leases.Release(ctx, other.ID, other.Epoch); err != nil {
		t.Fatal(err)
	}
	plan.RenewAfter = time.Now().Add(-time.Second)
	plan, err = cli.renewDirectIfNeeded(ctx, plan)
	if err != nil {
		t.Fatal(err)
	}
	if plan.LeaseEpoch <= begin.Direct.LeaseEpoch+1 || !plan.RenewAfter.After(time.Now()) {
		t.Fatalf("client did not install a skipped refreshed plan: before=%+v after=%+v", begin.Direct, plan)
	}
	if _, err := cli.call(ctx, "direct.abort", request{Lease: plan.ID}); err != nil {
		t.Fatal(err)
	}
}
