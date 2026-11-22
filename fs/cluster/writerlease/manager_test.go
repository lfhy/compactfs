package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

type leaseFixture struct {
	ctx       context.Context
	directory string
	authority *authority.Authority
	manager   *Manager
}

type testLeaseTimeSource struct {
	mu        sync.Mutex
	wall      time.Time
	monotonic time.Duration
}

func (s *testLeaseTimeSource) Read() leaseTimeReading {
	s.mu.Lock()
	defer s.mu.Unlock()
	return leaseTimeReading{wall: s.wall, monotonic: s.monotonic}
}

func (s *testLeaseTimeSource) advance(elapsed time.Duration) {
	s.mu.Lock()
	s.wall = s.wall.Add(elapsed)
	s.monotonic += elapsed
	s.mu.Unlock()
}

func (s *testLeaseTimeSource) stepWall(step time.Duration) {
	s.mu.Lock()
	s.wall = s.wall.Add(step)
	s.mu.Unlock()
}

func openLeaseFixture(t *testing.T, ctx context.Context, directory string, initialize bool) *leaseFixture {
	t.Helper()
	return openLeaseClockFixture(t, ctx, directory, initialize, newSystemLeaseTimeSource())
}

func openLeaseClockFixture(t *testing.T, ctx context.Context, directory string, initialize bool, source leaseTimeSource) *leaseFixture {
	t.Helper()
	a, err := authority.Open(authority.Config{Directory: filepath.Join(directory, "authority"), ClusterID: "writerlease", NodeID: "meta", PeerNodeID: "raft:writerlease", Incarnation: "generation", Epoch: 1, Role: authority.Follower, Weighted: true, ReplicationTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	clock := newRatchetLeaseClock(source)
	m, err := newManager(a, 64, clock.Now)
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

func TestManagerLeaseClockRatchetsWallAndMonotonic(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	base := time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC)
	source := &testLeaseTimeSource{wall: base}
	f := openLeaseClockFixture(t, ctx, t.TempDir(), true, source)
	defer f.authority.Close()

	old, err := f.manager.Acquire(ctx, leaseRequest("clock-old", 70, 0, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	if !old.Expires.Equal(base.Add(10 * time.Second)) {
		t.Fatalf("initial expiry=%s", old.Expires)
	}

	// A forward wall correction must expire the old lease conservatively and
	// put a replacement's absolute deadline on the corrected wall timeline.
	source.advance(5 * time.Second)
	source.stepWall(24 * time.Hour)
	if err := f.manager.Validate(ctx, old); !errors.Is(err, ErrStale) {
		t.Fatalf("forward wall step did not expire the old lease: %v", err)
	}
	jumped := base.Add(24*time.Hour + 5*time.Second)
	forward, err := f.manager.Acquire(ctx, leaseRequest("clock-forward", 70, 0, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	if !forward.Expires.Equal(jumped.Add(10 * time.Second)) {
		t.Fatalf("forward acquisition expiry=%s, want %s", forward.Expires, jumped.Add(10*time.Second))
	}

	// Renew advances the epoch; the prior token remains stale.
	source.advance(time.Second)
	renewed, err := f.manager.Renew(ctx, forward.ID, forward.Epoch, 10*time.Second)
	if err != nil {
		t.Fatalf("renew after forward wall step: %v", err)
	}
	if !renewed.Expires.Equal(jumped.Add(11 * time.Second)) {
		t.Fatalf("renewed expiry=%s", renewed.Expires)
	}
	if err := f.manager.Validate(ctx, forward); !errors.Is(err, ErrStale) {
		t.Fatalf("superseded epoch survived renewal: %v", err)
	}
	rollback, err := f.manager.Acquire(ctx, leaseRequest("clock-rollback", 70, 1<<20, 2<<20))
	if err != nil {
		t.Fatal(err)
	}

	// A backward wall step must neither extend the lease nor make it stale.
	// List and selector revocation use the same ratcheted live view.
	source.advance(4 * time.Second)
	source.stepWall(-48 * time.Hour)
	if err := f.manager.Validate(ctx, renewed); err != nil {
		t.Fatalf("backward wall step invalidated a live lease: %v", err)
	}
	listed, err := f.manager.List(ctx, Selector{NamespaceID: "ns", FileID: 70}, 0)
	if err != nil || len(listed.Leases) != 2 {
		t.Fatalf("backward wall step list=%+v error=%v", listed, err)
	}
	if revoked, err := f.manager.RevokeSelection(ctx, RevokeRequest{ID: rollback.ID, Epoch: rollback.Epoch, Reason: "clock test"}); err != nil || revoked.Revoked != 1 {
		t.Fatalf("backward wall step revoke=%+v error=%v", revoked, err)
	}
	if err := f.manager.Validate(ctx, rollback); !errors.Is(err, ErrStale) {
		t.Fatalf("revoked lease stayed valid: %v", err)
	}

	// Expiry follows the ratcheted monotonic deadline even though the wall
	// clock remains far behind the forward correction. A later rollback must
	// not revive it.
	source.advance(24*time.Hour + 6*time.Second)
	if err := f.manager.Validate(ctx, renewed); !errors.Is(err, ErrStale) {
		t.Fatalf("expired lease remained valid: %v", err)
	}
	current, err := f.manager.Acquire(ctx, leaseRequest("clock-new", 70, 0, 1<<20))
	if err != nil {
		t.Fatalf("replacement after monotonic expiry: %v", err)
	}
	source.stepWall(-24 * time.Hour)
	if err := f.manager.Validate(ctx, renewed); !errors.Is(err, ErrStale) {
		t.Fatalf("wall rollback revived the old lease: %v", err)
	}
	if err := f.manager.Validate(ctx, current); err != nil {
		t.Fatalf("wall rollback invalidated the replacement: %v", err)
	}
}

func TestManagerLeaseClockSuspendAdvancesWallOnly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	base := time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC)
	source := &testLeaseTimeSource{wall: base}
	f := openLeaseClockFixture(t, ctx, t.TempDir(), true, source)
	defer f.authority.Close()

	old, err := f.manager.Acquire(ctx, leaseRequest("suspend-old", 72, 0, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	source.advance(5 * time.Second)
	// Go's monotonic clock does not include system suspend time, while
	// CLOCK_REALTIME does. The forward wall reading must end the old TTL rather
	// than leaving the lease valid against an obsolete wall timeline.
	source.stepWall(4 * time.Hour)
	if err := f.manager.Validate(ctx, old); !errors.Is(err, ErrStale) {
		t.Fatalf("suspend wall advance extended the old lease: %v", err)
	}
	resumed, err := f.manager.Acquire(ctx, leaseRequest("suspend-new", 72, 0, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	want := base.Add(4*time.Hour + 15*time.Second)
	if !resumed.Expires.Equal(want) {
		t.Fatalf("post-suspend expiry=%s, want %s", resumed.Expires, want)
	}
}

func TestRatchetLeaseClockConcurrentReads(t *testing.T) {
	base := time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC)
	source := &testLeaseTimeSource{wall: base}
	clock := newRatchetLeaseClock(source)

	const readers = 16
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			var previous time.Time
			for range 1000 {
				now := clock.Now()
				if now.Before(base) || !previous.IsZero() && now.Before(previous) {
					t.Errorf("clock moved backward: previous=%s now=%s", previous, now)
					return
				}
				previous = now
			}
		}()
	}
	close(start)
	for i := range 500 {
		source.advance(time.Millisecond)
		if i%2 == 0 {
			source.stepWall(-time.Hour)
		} else {
			source.stepWall(time.Hour)
		}
	}
	wg.Wait()
	if got := clock.Now(); got.Before(base.Add(500 * time.Millisecond)) {
		t.Fatalf("concurrent clock did not advance: %s", got)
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

func TestManagerSelectiveRevokeConditionalFenceAndReplay(t *testing.T) {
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
	c, err := f.manager.Acquire(ctx, leaseRequest("c", 8, 0, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.manager.RevokeSelection(ctx, RevokeRequest{ID: a.ID, Epoch: a.Epoch + 1, Reason: "wrong epoch"}); !errors.Is(err, ErrStale) {
		t.Fatalf("exact revoke accepted a superseded epoch: %v", err)
	}
	revoked, err := f.manager.RevokeSelection(ctx, RevokeRequest{ID: a.ID, Epoch: a.Epoch, Fence: a.Fence, Reason: "precise revoke"})
	if err != nil || revoked.Revoked != 1 || revoked.Fence != a.Fence || revoked.Epoch <= a.Epoch {
		t.Fatalf("exact revoke: result=%+v error=%v", revoked, err)
	}
	if err := f.manager.Validate(ctx, a); !errors.Is(err, ErrStale) {
		t.Fatalf("exact revoked lease remained valid: %v", err)
	}
	if err := f.manager.Validate(ctx, b); err != nil {
		t.Fatalf("exact revoke affected another lease: %v", err)
	}
	list, err := f.manager.List(ctx, Selector{NamespaceID: "ns", FileID: 7}, 0)
	if err != nil || len(list.Leases) != 1 || list.Leases[0].ID != b.ID || list.Fence != a.Fence {
		t.Fatalf("file lease list: %+v error=%v", list, err)
	}
	_, err = f.manager.RevokeSelection(ctx, RevokeRequest{ID: b.ID, Epoch: b.Epoch, Fence: b.Fence + 1, Reason: "wrong fence"})
	if !errors.Is(err, ErrStale) {
		t.Fatalf("exact revoke accepted a forged fence: %v", err)
	}
	revoked, err = f.manager.RevokeSelection(ctx, RevokeRequest{Selector: Selector{NamespaceID: "ns", FileID: 7, Range: &Span{Start: 0, End: 2 << 20}}, Reason: "range revoke"})
	if err != nil || revoked.Revoked != 1 || revoked.Fence != b.Fence {
		t.Fatalf("range revoke: result=%+v error=%v", revoked, err)
	}
	if err := f.manager.Validate(ctx, b); !errors.Is(err, ErrStale) {
		t.Fatalf("range revoked lease remained valid: %v", err)
	}
	revoked, err = f.manager.RevokeSelection(ctx, RevokeRequest{Selector: Selector{NamespaceID: "ns", FileID: 7}, Reason: "no match"})
	if err != nil || revoked.Revoked != 0 {
		t.Fatalf("idempotent selector revoke: result=%+v error=%v", revoked, err)
	}
	fenced, err := f.manager.FenceAll(ctx, "test activation")
	if err != nil || fenced != 1 {
		t.Fatalf("initial fence=%d error=%v", fenced, err)
	}
	if err := f.manager.Validate(ctx, c); !errors.Is(err, ErrStale) {
		t.Fatalf("FenceAll retained an old token: %v", err)
	}
	d, err := f.manager.Acquire(ctx, leaseRequest("d", 9, 0, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	next, err := f.manager.FenceExpected(ctx, 1, "conditional fence")
	if err != nil || next.Fence != 2 || next.Epoch <= d.Epoch {
		t.Fatalf("conditional fence: result=%+v error=%v", next, err)
	}
	if _, err := f.manager.FenceExpected(ctx, 1, "stale conditional fence"); !errors.Is(err, ErrStale) {
		t.Fatalf("conditional fence accepted a stale generation: %v", err)
	}
	if err := f.authority.Close(); err != nil {
		t.Fatal(err)
	}
	f = openLeaseFixture(t, ctx, dir, false)
	defer f.authority.Close()
	list, err = f.manager.List(ctx, Selector{}, 0)
	if err != nil || len(list.Leases) != 0 || list.Fence != 2 {
		t.Fatalf("replayed administrative state: %+v error=%v", list, err)
	}
}

func TestManagerSelectorRevokeLinearizesWithRenew(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := openLeaseFixture(t, ctx, t.TempDir(), true)
	defer f.authority.Close()
	for i := 0; i < 6; i++ {
		id := fmt.Sprintf("race-%d", i)
		record, err := f.manager.Acquire(ctx, leaseRequest(id, uint64(20+i), 0, 1<<20))
		if err != nil {
			t.Fatal(err)
		}
		renewed := make(chan struct {
			record Record
			err    error
		}, 1)
		go func() {
			value, err := f.manager.Renew(ctx, record.ID, record.Epoch, 20*time.Second)
			renewed <- struct {
				record Record
				err    error
			}{value, err}
		}()
		revoked, err := f.manager.RevokeSelection(ctx, RevokeRequest{Selector: Selector{NamespaceID: "ns", WriterID: record.WriterID}, Reason: "race revoke"})
		if err != nil || revoked.Revoked != 1 {
			t.Fatalf("iteration %d selector revoke: result=%+v error=%v", i, revoked, err)
		}
		result := <-renewed
		if result.err != nil && !errors.Is(result.err, ErrStale) {
			t.Fatalf("iteration %d renew failed unexpectedly: %v", i, result.err)
		}
		list, err := f.manager.List(ctx, Selector{NamespaceID: "ns", WriterID: record.WriterID}, 0)
		if err != nil || len(list.Leases) != 0 {
			t.Fatalf("iteration %d lease survived revoke: %+v error=%v", i, list, err)
		}
		if result.err == nil {
			if err := f.manager.Validate(ctx, result.record); !errors.Is(err, ErrStale) {
				t.Fatalf("iteration %d renewed lease survived revoke: %v", i, err)
			}
		}
	}
}

func TestManagerSelectorRevokeExcludesExpiredLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := openLeaseFixture(t, ctx, t.TempDir(), true)
	defer f.authority.Close()
	record, err := f.manager.Acquire(ctx, leaseRequest("expired", 44, 0, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	f.manager.mu.Lock()
	expired := f.manager.state.leases[record.ID]
	expired.Expires = time.Now().Add(-time.Second)
	f.manager.state.leases[record.ID] = expired
	f.manager.mu.Unlock()

	result, err := f.manager.RevokeSelection(ctx, RevokeRequest{
		Selector: Selector{NamespaceID: "ns", WriterID: record.WriterID}, Reason: "expired selector",
	})
	if err != nil || result.Revoked != 0 {
		t.Fatalf("selector revoke counted an expired lease: result=%+v error=%v", result, err)
	}
	if _, err := f.manager.RevokeSelection(ctx, RevokeRequest{
		ID: record.ID, Epoch: record.Epoch, Fence: record.Fence, Reason: "expired exact",
	}); !errors.Is(err, ErrStale) {
		t.Fatalf("exact revoke accepted an expired lease: %v", err)
	}
	list, err := f.manager.List(ctx, Selector{NamespaceID: "ns", WriterID: record.WriterID}, 0)
	if err != nil || len(list.Leases) != 0 {
		t.Fatalf("expired lease remained visible: %+v error=%v", list, err)
	}
}

func TestAdminHandlerRequiresRoleAndReturnsAuthorityState(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := openLeaseFixture(t, ctx, t.TempDir(), true)
	defer f.authority.Close()
	if _, err := f.manager.FenceAll(ctx, "test activation"); err != nil {
		t.Fatal(err)
	}
	record, err := f.manager.Acquire(ctx, leaseRequest("admin", 31, 0, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	handler := AdminHandler(f.manager)
	if _, err := handler(ctx, cluster.Principal{ID: "writer", Roles: []string{"client"}}, MethodList, json.RawMessage(`{}`)); err == nil {
		t.Fatal("non-admin listed leases")
	} else {
		var rpcErr *cluster.RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodePermissionDenied {
			t.Fatalf("non-admin error: %v", err)
		}
	}
	admin := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
	value, err := handler(ctx, admin, MethodList, json.RawMessage(`{}`))
	if err != nil || len(value.(ListResult).Leases) != 1 {
		t.Fatalf("admin list: value=%+v error=%v", value, err)
	}
	raw, _ := json.Marshal(RevokeRequest{ID: record.ID, Epoch: record.Epoch, Reason: "operator omitted fence"})
	if _, err = handler(ctx, admin, MethodRevoke, raw); err == nil {
		t.Fatal("admin revoke accepted an exact token without the observed fence")
	} else {
		var rpcErr *cluster.RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeInvalidArgument {
			t.Fatalf("admin revoke without fence: %v", err)
		}
	}
	raw, _ = json.Marshal(RevokeRequest{ID: record.ID, Epoch: record.Epoch, Fence: record.Fence, Reason: "operator revoke"})
	value, err = handler(ctx, admin, MethodRevoke, raw)
	if err != nil || value.(RevokeResult).Revoked != 1 {
		t.Fatalf("admin revoke: value=%+v error=%v", value, err)
	}
	value, err = handler(ctx, admin, MethodList, json.RawMessage(`{}`))
	if err != nil || len(value.(ListResult).Leases) != 0 {
		t.Fatalf("admin list after revoke: value=%+v error=%v", value, err)
	}
	raw, _ = json.Marshal(FenceRequest{ExpectedFence: 1, Reason: "operator fence"})
	value, err = handler(ctx, admin, MethodFence, raw)
	if err != nil || value.(FenceResult).Fence != 2 {
		t.Fatalf("admin fence: value=%+v error=%v", value, err)
	}
	if _, err = handler(ctx, admin, MethodFence, raw); err == nil {
		t.Fatal("admin fence accepted a stale generation")
	}
}
