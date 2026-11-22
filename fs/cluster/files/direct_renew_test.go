package files

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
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

func prepareRawDirectObject(t *testing.T, file *File, plan directPlan, raw []byte) directObject {
	t.Helper()
	descriptor, err := clusterdata.NewScopedDescriptor(file.client.info.NamespaceID, chunk.Hash(raw), int64(len(raw)), "raw", raw)
	if err != nil {
		t.Fatal(err)
	}
	leaf := chunk.Ref{Hash: descriptor.RawHash, RawSize: descriptor.RawSize, StoredSize: descriptor.EncodedSize, Codec: descriptor.Codec}
	prepared, err := file.call(context.Background(), "direct.prepare", request{Lease: plan.ID, Descriptor: &descriptor, Reference: toWire(leaf)})
	if err != nil {
		t.Fatal(err)
	}
	if prepared.Object == nil || prepared.Object.Existing || len(prepared.Object.Grants) != 3 {
		t.Fatalf("prepared object: %+v", prepared.Object)
	}
	return *prepared.Object
}

func putRenewedDirectObject(t *testing.T, file *File, object directObject, encoded []byte) []clusterdata.Receipt {
	t.Helper()
	ctx := context.Background()
	receipts := make([]clusterdata.Receipt, len(object.Grants))
	for i, grant := range object.Grants {
		client, err := file.client.dataClient(grant)
		if err != nil {
			t.Fatal(err)
		}
		node, err := file.client.writeNode(ctx, client, grant)
		if err == nil {
			receipts[i], err = client.Put(ctx, node, grant.Transfer, bytes.NewReader(encoded))
		}
		client.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	return receipts
}

func TestDirectRenewObjectResignsPreparedUploadTicket(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	leases := newTestWriterLeases()
	f.server.cfg.Leases = leases
	f.server.cfg.PlanTTL = 5 * time.Second
	ctx := context.Background()
	file, err := f.client.CreateData(ctx, 1, "object-renew", 0)
	if err != nil {
		t.Fatal(err)
	}
	cli := file.(*File)
	body := []byte("renew this prepared raw upload")
	begin, err := cli.call(ctx, "direct.begin", request{Offset: 0, Size: int64(len(body))})
	if err != nil {
		t.Fatal(err)
	}
	plan := *begin.Direct
	object := prepareRawDirectObject(t, cli, plan, body)
	oldTokens := make(map[string]string, len(object.Grants))
	for _, grant := range object.Grants {
		oldTokens[grant.Node.NodeID+"\x00"+grant.Transfer.StorageIncarnation] = grant.Credentials.SecurityToken
	}

	// Cap the placement reservation below the renewed lease. A new bearer STS
	// must never outlive the reservation that protects the immutable upload.
	preparedDeadline := time.Now().Add(3 * time.Second)
	f.server.mu.Lock()
	f.server.leases[plan.ID].objects[object.ID].prepared.Expires = preparedDeadline
	f.server.mu.Unlock()
	time.Sleep(time.Millisecond)
	renewed, err := cli.call(ctx, "direct.renew_object", request{Lease: plan.ID, LeaseEpoch: plan.LeaseEpoch, LeaseFence: plan.LeaseFence, ObjectID: object.ID})
	if err != nil {
		t.Fatal(err)
	}
	if renewed.Direct == nil || renewed.Object == nil || renewed.Direct.ID != plan.ID ||
		renewed.Direct.LeaseEpoch <= plan.LeaseEpoch || renewed.Direct.LeaseFence != plan.LeaseFence ||
		renewed.Object.ID != object.ID || renewed.Object.Ref.ref() != object.Ref.ref() || len(renewed.Object.Grants) != 3 {
		t.Fatalf("renewed upload: direct=%+v object=%+v", renewed.Direct, renewed.Object)
	}
	for _, grant := range renewed.Object.Grants {
		if grant.Credentials.Expiration.After(preparedDeadline) || grant.Credentials.Expiration.After(renewed.Direct.Expires) {
			t.Fatalf("upload STS outlived reservation or lease: grant=%s reservation=%s lease=%s", grant.Credentials.Expiration, preparedDeadline, renewed.Direct.Expires)
		}
		key := grant.Node.NodeID + "\x00" + grant.Transfer.StorageIncarnation
		if oldTokens[key] == "" || oldTokens[key] == grant.Credentials.SecurityToken {
			t.Fatalf("upload STS was not re-signed: node=%s", grant.Node.NodeID)
		}
	}

	receipts := putRenewedDirectObject(t, cli, *renewed.Object, body)
	published, err := cli.call(ctx, "direct.publish", request{Lease: plan.ID, ObjectID: object.ID, Receipts: receipts})
	if err != nil {
		t.Fatal(err)
	}
	if published.Object == nil || !published.Object.Existing || published.Object.Ref.ref() != object.Ref.ref() {
		t.Fatalf("published object: %+v", published.Object)
	}
	leases.mu.Lock()
	epochAfterRenew := leases.next
	leases.mu.Unlock()
	if _, err := cli.call(ctx, "direct.renew_object", request{Lease: plan.ID, LeaseEpoch: renewed.Direct.LeaseEpoch, LeaseFence: renewed.Direct.LeaseFence, ObjectID: object.ID}); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("published object renewed: %v", err)
	}
	leases.mu.Lock()
	epochAfterReject := leases.next
	leases.mu.Unlock()
	if epochAfterReject != epochAfterRenew {
		t.Fatal("rejecting a published object consumed a writer lease epoch")
	}
	if _, err := cli.call(ctx, "direct.abort", request{Lease: plan.ID}); err != nil {
		t.Fatal(err)
	}
}

func TestDirectRenewObjectRejectsBeforeLeaseMutation(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	leases := newTestWriterLeases()
	f.server.cfg.Leases = leases
	f.server.cfg.PlanTTL = 3 * time.Second
	ctx := context.Background()
	file, err := f.client.CreateData(ctx, 1, "object-reject", 0)
	if err != nil {
		t.Fatal(err)
	}
	cli := file.(*File)
	begin, err := cli.call(ctx, "direct.begin", request{Offset: 0, Size: 16})
	if err != nil {
		t.Fatal(err)
	}
	plan := *begin.Direct
	if _, err := cli.call(ctx, "direct.renew_object", request{Lease: plan.ID, LeaseEpoch: plan.LeaseEpoch, LeaseFence: plan.LeaseFence, ObjectID: "missing"}); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("missing object: %v", err)
	}
	object := prepareRawDirectObject(t, cli, plan, []byte("expired"))
	f.server.mu.Lock()
	f.server.leases[plan.ID].objects[object.ID].prepared.Expires = time.Now().Add(-time.Second)
	f.server.mu.Unlock()
	if _, err := cli.call(ctx, "direct.renew_object", request{Lease: plan.ID, LeaseEpoch: plan.LeaseEpoch, LeaseFence: plan.LeaseFence, ObjectID: object.ID}); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("expired reservation: %v", err)
	}
	leases.mu.Lock()
	epoch := leases.next
	leases.mu.Unlock()
	if epoch != plan.LeaseEpoch {
		t.Fatalf("rejected object renewed the lease: epoch=%d plan=%d", epoch, plan.LeaseEpoch)
	}
	if err := leases.Release(ctx, plan.ID, plan.LeaseEpoch); err != nil {
		t.Fatal(err)
	}
	f.server.mu.Lock()
	f.server.leases[plan.ID].objects[object.ID].prepared.Expires = time.Now().Add(time.Second)
	f.server.mu.Unlock()
	if _, err := cli.call(ctx, "direct.renew_object", request{Lease: plan.ID, LeaseEpoch: plan.LeaseEpoch, LeaseFence: plan.LeaseFence, ObjectID: object.ID}); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("revoked lease: %v", err)
	}
}

func TestDirectClientRenewsPreparedObjectBeforePut(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	leases := newTestWriterLeases()
	f.server.cfg.Leases = leases
	f.server.cfg.PlanTTL = 3 * time.Second
	ctx := context.Background()
	file, err := f.client.CreateData(ctx, 1, "object-client-renew", 0)
	if err != nil {
		t.Fatal(err)
	}
	cli := file.(*File)
	cli.client.connectionMu.Lock()
	cli.client.info.WriterRenewObjects = true
	cli.client.connectionMu.Unlock()
	body := []byte("renew after prepare, before the RF3 PUTs")
	begin, err := cli.call(ctx, "direct.begin", request{Offset: 0, Size: int64(len(body))})
	if err != nil {
		t.Fatal(err)
	}
	plan := *begin.Direct
	plan.RenewAfter = time.Now().Add(-time.Second)
	ref, err := cli.uploadWindow(ctx, &plan, body, 0)
	if err != nil {
		t.Fatal(err)
	}
	if plan.LeaseEpoch <= begin.Direct.LeaseEpoch {
		t.Fatalf("prepared object was uploaded with the old lease epoch: before=%d after=%d", begin.Direct.LeaseEpoch, plan.LeaseEpoch)
	}
	if ref.ref().Hash != chunk.Hash(body) || ref.ref().RawSize != int64(len(body)) {
		t.Fatalf("renewed upload reference: %+v", ref.ref())
	}
	f.server.mu.Lock()
	var published bool
	for _, object := range f.server.leases[plan.ID].objects {
		published = object.published
	}
	f.server.mu.Unlock()
	if !published {
		t.Fatal("renewed object was not published")
	}
	if _, err := cli.call(ctx, "direct.abort", request{Lease: plan.ID}); err != nil {
		t.Fatal(err)
	}
}

func TestDirectClientDoesNotRenewObjectWithoutCapability(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	leases := newTestWriterLeases()
	f.server.cfg.Leases = leases
	f.server.cfg.PlanTTL = 3 * time.Second
	ctx := context.Background()
	file, err := f.client.CreateData(ctx, 1, "object-no-capability", 0)
	if err != nil {
		t.Fatal(err)
	}
	cli := file.(*File)
	body := []byte("do not send an unknown mutation")
	begin, err := cli.call(ctx, "direct.begin", request{Offset: 0, Size: int64(len(body))})
	if err != nil {
		t.Fatal(err)
	}
	plan := *begin.Direct
	object := prepareRawDirectObject(t, cli, plan, body)
	plan.RenewAfter = time.Now().Add(-time.Second)
	got, err := cli.renewDirectObjectIfNeeded(ctx, &plan, object)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != object.ID || plan.LeaseEpoch != begin.Direct.LeaseEpoch {
		t.Fatalf("missing capability mutated the object lease: object=%+v plan=%+v", got, plan)
	}
	if _, err := cli.call(ctx, "direct.abort", request{Lease: plan.ID}); err != nil {
		t.Fatal(err)
	}
}

func TestRenewedDirectObjectRejectsGrantBeyondPlan(t *testing.T) {
	now := time.Now()
	var previous, next directObject
	previous.ID, next.ID = "object", "object"
	for _, id := range []string{"d0", "d1", "d2"} {
		grant := dataGrant{Node: clusterdata.Node{NodeID: id}, Transfer: clusterdata.Transfer{NodeID: id, StorageIncarnation: "disk", UploadID: "upload", AttemptID: "attempt"}}
		grant.Credentials.Expiration = now.Add(time.Minute)
		previous.Grants = append(previous.Grants, grant)
		grant.Credentials.Expiration = now.Add(2 * time.Minute)
		next.Grants = append(next.Grants, grant)
	}
	if err := validRenewedDirectObject(previous, next, now.Add(time.Minute)); err == nil {
		t.Fatal("client accepted a renewed object STS beyond the plan deadline")
	}
}

func TestDirectRenewObjectAcceptsAppendWindowPlan(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	leases := newTestWriterLeases()
	f.server.cfg.Leases = leases
	f.server.cfg.PlanTTL = 3 * time.Second
	ctx := context.Background()
	file, err := f.client.CreateData(ctx, 1, "append-window-renew", 0)
	if err != nil {
		t.Fatal(err)
	}
	cli := file.(*File)
	cli.client.connectionMu.Lock()
	cli.client.info.WriterRenewObjects = true
	cli.client.connectionMu.Unlock()
	cs := int64(cli.client.ChunkSize())
	begin, err := cli.call(ctx, "direct.append", request{Size: 2 * cs})
	if err != nil {
		t.Fatal(err)
	}
	base := *begin.Direct
	window := directPlan{ID: base.ID, GrantFormat: base.GrantFormat, LeaseEpoch: base.LeaseEpoch, LeaseFence: base.LeaseFence, Version: base.Version, Size: base.Size, Index: 1, Expires: base.Expires, RenewAfter: time.Now().Add(-time.Second)}
	body := []byte("second append window")
	ref, err := cli.uploadWindow(ctx, &window, body, cs)
	if err != nil {
		t.Fatal(err)
	}
	if ref.ref().Hash != chunk.Hash(body) || window.LeaseEpoch <= base.LeaseEpoch || !window.RenewAfter.After(time.Now()) || window.Index != 1 {
		t.Fatalf("second append window renewal: before=%+v after=%+v ref=%+v", base, window, ref.ref())
	}
	if _, err := cli.call(ctx, "direct.abort", request{Lease: base.ID}); err != nil {
		t.Fatal(err)
	}
}

func TestDirectRenewObjectInstallsRenewalAfterTicketFailure(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx := context.Background()
	file, err := f.client.CreateData(ctx, 1, "ticket-failure", 0)
	if err != nil {
		t.Fatal(err)
	}
	old := bytes.Repeat([]byte("old"), 1024)
	if _, err := file.WriteAt(ctx, old, 0); err != nil {
		t.Fatal(err)
	}
	leases := newTestWriterLeases()
	f.server.cfg.Leases = leases
	f.server.cfg.PlanTTL = 3 * time.Second
	body := bytes.Repeat([]byte("new"), 256)
	begin, err := file.(*File).call(ctx, "direct.begin", request{Offset: 0, Size: int64(len(body))})
	if err != nil {
		t.Fatal(err)
	}
	plan := *begin.Direct
	if len(plan.Leaves) == 0 {
		t.Fatal("fixture did not issue a preimage read ticket")
	}
	object := prepareRawDirectObject(t, file.(*File), plan, body)
	authority := f.server.cfg.Authority
	f.server.cfg.Issue = func(ctx context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
		if grant.Operation == string(clusterdata.Read) {
			return cluster.Credentials{}, errors.New("injected read ticket failure")
		}
		return authority.Issue(principal, grant)
	}
	if _, err := file.(*File).call(ctx, "direct.renew_object", request{Lease: plan.ID, LeaseEpoch: plan.LeaseEpoch, LeaseFence: plan.LeaseFence, ObjectID: object.ID}); err == nil {
		t.Fatal("ticket signing failure returned success")
	}
	f.server.cfg.Issue = nil
	f.server.mu.Lock()
	local := f.server.leases[plan.ID]
	if local == nil || local.durable == nil || local.durable.Epoch <= plan.LeaseEpoch || local.plan.LeaseEpoch != local.durable.Epoch || len(local.plan.Leaves) != 0 {
		f.server.mu.Unlock()
		t.Fatalf("durable renewal was not retained after ticket failure: %+v", local)
	}
	newEpoch, newFence := local.durable.Epoch, local.durable.Fence
	f.server.mu.Unlock()
	if _, err := file.(*File).call(ctx, "direct.renew", request{Lease: plan.ID, LeaseEpoch: newEpoch, LeaseFence: newFence}); err != nil {
		t.Fatalf("retry with installed epoch: %v", err)
	}
	if _, err := file.(*File).call(ctx, "direct.renew", request{Lease: plan.ID, LeaseEpoch: plan.LeaseEpoch, LeaseFence: plan.LeaseFence}); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("old epoch survived ticket failure: %v", err)
	}
	if _, err := file.(*File).call(ctx, "direct.abort", request{Lease: plan.ID}); err != nil {
		t.Fatal(err)
	}
}
