package writerlease

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

type leaseFixture struct {
	ctx       context.Context
	directory string
	authority *authority.Authority
	manager   *Manager
}

func openLeaseFixture(t *testing.T, ctx context.Context, directory string, initialize bool) *leaseFixture {
	t.Helper()
	a, err := authority.Open(authority.Config{Directory: filepath.Join(directory, "authority"), ClusterID: "writerlease", NodeID: "meta", PeerNodeID: "raft:writerlease", Incarnation: "generation", Epoch: 1, Role: authority.Follower, Weighted: true, ReplicationTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	m, err := New(a, 64)
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	cfg := raft.Config{Directory: filepath.Join(directory, "raft"), ClusterID: "writerlease", NodeID: "meta", Members: []raft.Member{{ID: "meta", Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if initialize {
		if err := raft.Initialize(cfg); err != nil {
			_ = a.Close()
			t.Fatal(err)
		}
	}
	if err := a.StartWeightedRaft(ctx, cfg, func(context.Context, authority.Status) error { return nil }); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	f := &leaseFixture{ctx: ctx, directory: directory, authority: a, manager: m}
	for !a.Status().Active {
		select {
		case <-ctx.Done():
			_ = a.Close()
			t.Fatal("authority never activated")
		case <-time.After(10 * time.Millisecond):
		}
	}
	return f
}

func leaseRequest(id string, file uint64, start, end int64) Request {
	return Request{ID: id, NamespaceID: "ns", FileID: file, WriterID: "writer-" + id, SessionID: "session-" + id, HandleID: "handle-" + id, Start: start, End: end, TTL: 10 * time.Second}
}

func TestManagerLeaseRangesRenewalFenceAndReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	dir := t.TempDir()
	f := openLeaseFixture(t, ctx, dir, true)
	a, err := f.manager.Acquire(ctx, leaseRequest("a", 7, 0, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	b, err := f.manager.Acquire(ctx, leaseRequest("b", 7, 1<<20, 2<<20))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.manager.Acquire(ctx, leaseRequest("c", 7, 0, 1<<20)); !errors.Is(err, ErrConflict) {
		t.Fatalf("overlapping range: %v", err)
	}
	if err := f.manager.Validate(ctx, a); err != nil {
		t.Fatal(err)
	}
	renewed, err := f.manager.Renew(ctx, a.ID, a.Epoch, 20*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.manager.Validate(ctx, a); !errors.Is(err, ErrStale) {
		t.Fatalf("superseded lease epoch: %v", err)
	}
	if err := f.manager.Validate(ctx, renewed); err != nil {
		t.Fatalf("renewed lease: %v", err)
	}
	if err := f.manager.Release(ctx, b.ID, b.Epoch); err != nil {
		t.Fatal(err)
	}
	c, err := f.manager.Acquire(ctx, leaseRequest("d", 7, 1<<20, 2<<20))
	if err != nil {
		t.Fatalf("released range was not reusable: %v", err)
	}
	if fence, err := f.manager.FenceAll(ctx, "test activation"); err != nil || fence != 1 {
		t.Fatalf("fence=%d error=%v", fence, err)
	}
	if err := f.manager.Validate(ctx, renewed); !errors.Is(err, ErrStale) {
		t.Fatalf("old fence token survived: %v", err)
	}
	if err := f.manager.Validate(ctx, c); !errors.Is(err, ErrStale) {
		t.Fatalf("same-fence token survived fence-all: %v", err)
	}
	e, err := f.manager.Acquire(ctx, leaseRequest("e", 7, 0, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.authority.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopening replays the durable lease domain into a fresh manager.
	f = openLeaseFixture(t, ctx, dir, false)
	defer f.authority.Close()
	if got := f.manager.Fence(); got != 1 {
		t.Fatalf("replayed fence=%d", got)
	}
	if err := f.manager.Validate(ctx, e); err != nil {
		t.Fatalf("durable lease was not replayed: %v", err)
	}
}

func TestManagerRejectsMalformedRangeAndCapacity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := openLeaseFixture(t, ctx, t.TempDir(), true)
	defer f.authority.Close()
	for _, req := range []Request{
		leaseRequest("empty", 1, 0, 0),
		leaseRequest("negative", 1, -1, 1),
		{NamespaceID: "ns", FileID: 1, WriterID: "w", SessionID: "s", HandleID: "h", Start: 0, End: 1, TTL: time.Millisecond},
	} {
		if _, err := f.manager.Acquire(ctx, req); err == nil {
			t.Fatalf("accepted malformed request %+v", req)
		}
	}
}

func TestManagerAcquireRetryAndFenceTokenValidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := openLeaseFixture(t, ctx, t.TempDir(), true)
	defer f.authority.Close()
	req := leaseRequest("retry", 9, 0, 1<<20)
	first, err := f.manager.Acquire(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	second, err := f.manager.Acquire(ctx, req)
	if err != nil {
		t.Fatalf("retry of the same acquisition conflicted with itself: %v", err)
	}
	if second.ID != first.ID || second.Epoch != first.Epoch+1 || second.Expires.Before(first.Expires) {
		t.Fatalf("retry did not refresh the same lease: first=%+v second=%+v", first, second)
	}
	if err := f.manager.Validate(ctx, first); !errors.Is(err, ErrStale) {
		t.Fatalf("superseded acquisition epoch survived: %v", err)
	}
	if err := f.manager.Validate(ctx, second); err != nil {
		t.Fatal(err)
	}
	forged := second
	forged.Fence++
	if err := f.manager.Validate(ctx, forged); !errors.Is(err, ErrStale) {
		t.Fatalf("forged fence token survived: %v", err)
	}
	foreign := leaseRequest("retry", 9, 0, 1<<20)
	foreign.WriterID = "writer-other"
	if _, err := f.manager.Acquire(ctx, foreign); !errors.Is(err, ErrConflict) {
		t.Fatalf("lease ID was reused by another owner: %v", err)
	}
}
