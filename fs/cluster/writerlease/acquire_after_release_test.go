package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestAcquireAfterReleaseOneDurableV1DecisionAndReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	directory := t.TempDir()
	f := openLeaseFixture(t, ctx, directory, true)
	t.Cleanup(func() { _ = f.authority.Close() })
	a, err := f.manager.Acquire(ctx, leaseRequest("cleanup-a", 7, 0, 100))
	if err != nil {
		t.Fatal(err)
	}
	b, err := f.manager.Acquire(ctx, leaseRequest("cleanup-b", 8, 0, 100))
	if err != nil {
		t.Fatal(err)
	}
	before, image := f.authority.Status(), f.manager.SnapshotState()
	stale := a
	stale.Epoch++
	input := []Record{stale, b, a, b}
	owned := append([]Record(nil), input...)
	// The new owner overlaps a. Only the same atomic acquire decision may
	// retire a and install its successor; a separate release is unnecessary.
	r, err := f.manager.AcquireAfterRelease(ctx, leaseRequest("successor", 7, 0, 100), input)
	if err != nil {
		t.Fatal(err)
	}
	after := f.authority.Status()
	if after.Last != before.Last+1 || after.Committed != after.Last || after.Applied != after.Last || after.Pending || r.Epoch != image.Epoch+1 {
		t.Fatalf("cleanup and acquisition did not use one durable decision: before=%+v after=%+v record=%+v", before, after, r)
	}
	if !reflect.DeepEqual(input, owned) {
		t.Fatal("acquisition mutated caller-owned cleanup tokens")
	}
	for _, old := range []Record{a, b} {
		if err := f.manager.Validate(ctx, old); !errors.Is(err, ErrStale) {
			t.Fatalf("cleanup token %s survived: %v", old.ID, err)
		}
	}
	if err := f.manager.Validate(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := f.authority.Close(); err != nil {
		t.Fatal(err)
	}
	offline, err := authority.Open(authority.Config{Directory: filepath.Join(directory, "authority"),
		ClusterID: "writerlease", NodeID: "meta", PeerNodeID: "raft:writerlease", Incarnation: "generation",
		Epoch: 1, Role: authority.Follower, Weighted: true})
	if err != nil {
		t.Fatal(err)
	}
	seen := false
	if err := offline.Register(Domain, func(_ context.Context, sequence uint64, payload []byte) error {
		if sequence != after.Last {
			return nil
		}
		var e event
		if err := json.Unmarshal(payload, &e); err != nil {
			return err
		}
		if e.Version != 1 || e.Operation != "acquire" || e.Record != r || !reflect.DeepEqual(e.Remove, []string{a.ID, b.ID}) || len(e.Targets) != 0 {
			return fmt.Errorf("combined decision changed v1 acquire schema: %+v", e)
		}
		seen = true
		return nil
	}); err != nil {
		_ = offline.Close()
		t.Fatal(err)
	}
	replayErr, closeErr := offline.ReplayDomain(ctx, Domain), offline.Close()
	if replayErr != nil || closeErr != nil || !seen {
		t.Fatalf("v1 journal inspection failed: seen=%v replay=%v close=%v", seen, replayErr, closeErr)
	}
	f = openLeaseFixture(t, ctx, directory, false)
	if err := f.manager.Validate(ctx, r); err != nil {
		t.Fatalf("replay lost the acquired token: %v", err)
	}
	for _, old := range []Record{a, b} {
		if err := f.manager.Validate(ctx, old); !errors.Is(err, ErrStale) {
			t.Fatalf("replay revived cleanup token %s: %v", old.ID, err)
		}
	}
}

func TestAcquireAfterReleaseIgnoresRenewedAlteredAndFencedTokens(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	f := openLeaseFixture(t, ctx, t.TempDir(), true)
	defer f.authority.Close()
	old, err := f.manager.Acquire(ctx, leaseRequest("renewed", 7, 0, 100))
	if err != nil {
		t.Fatal(err)
	}
	renewed, err := f.manager.Renew(ctx, old.ID, old.Epoch, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	wrongOwner, wrongFence, wrongExpiry := renewed, renewed, renewed
	wrongOwner.WriterID = "another-owner"
	wrongFence.Fence++
	wrongExpiry.Expires = wrongExpiry.Expires.Add(time.Second)
	bad := []Record{old, wrongOwner, wrongFence, wrongExpiry, {ID: "absent"}}
	before, cut := f.manager.SnapshotState(), f.authority.Status()
	if r, err := f.manager.AcquireAfterRelease(ctx, leaseRequest("conflicting", 7, 0, 100), bad); !errors.Is(err, ErrConflict) || r != (Record{}) {
		t.Fatalf("stale cleanup released a renewed owner: %+v %v", r, err)
	}
	requireStageLeaseState(t, f.manager, before)
	if f.authority.Status().Last != cut.Last {
		t.Fatal("failed acquisition appended cleanup separately")
	}
	if _, err := f.manager.AcquireAfterRelease(ctx, leaseRequest("unrelated", 8, 0, 100), bad); err != nil {
		t.Fatal(err)
	}
	if err := f.manager.Validate(ctx, renewed); err != nil {
		t.Fatalf("unrelated acquisition deleted an altered cleanup token: %v", err)
	}
	if _, err := f.manager.FenceAll(ctx, "test cleanup generation"); err != nil {
		t.Fatal(err)
	}
	current, err := f.manager.Acquire(ctx, leaseRequest(old.ID, 7, 0, 100))
	if err != nil {
		t.Fatal(err)
	}
	before, cut = f.manager.SnapshotState(), f.authority.Status()
	if r, err := f.manager.AcquireAfterRelease(ctx, leaseRequest("post-fence-conflict", 7, 0, 100), []Record{renewed}); !errors.Is(err, ErrConflict) || r != (Record{}) {
		t.Fatalf("prior fence token removed current owner: %+v %v", r, err)
	}
	requireStageLeaseState(t, f.manager, before)
	if f.authority.Status().Last != cut.Last || f.manager.Validate(ctx, current) != nil {
		t.Fatal("fence mismatch changed the current token")
	}
}

func TestAcquireAfterReleaseBoundsCapacityAndExpiredCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	source := &testLeaseTimeSource{wall: time.Now().UTC()}
	f := openLeaseClockFixture(t, ctx, t.TempDir(), true, source)
	defer f.authority.Close()
	records := make([]Record, MaxReleaseBatch)
	for i := range records {
		var err error
		records[i], err = f.manager.Acquire(ctx, leaseRequest(fmt.Sprintf("capacity-%02d", i), uint64(i+1), 0, 100))
		if err != nil {
			t.Fatal(err)
		}
	}
	before, cut := f.manager.SnapshotState(), f.authority.Status()
	if r, err := f.manager.AcquireAfterRelease(ctx, leaseRequest("oversized", 100, 0, 100), append(append([]Record(nil), records...), records[0])); !errors.Is(err, ErrInvalid) || r != (Record{}) {
		t.Fatalf("oversized cleanup admitted: %+v %v", r, err)
	}
	if r, err := f.manager.AcquireAfterRelease(ctx, leaseRequest("full", 100, 0, 100), nil); !errors.Is(err, ErrCapacity) || r != (Record{}) {
		t.Fatalf("full state admitted acquisition without cleanup: %+v %v", r, err)
	}
	requireStageLeaseState(t, f.manager, before)
	if f.authority.Status().Last != cut.Last {
		t.Fatal("bounds or capacity rejection appended a command")
	}
	// Capacity freed by the exact cleanup belongs to this same decision.
	if _, err := f.manager.AcquireAfterRelease(ctx, leaseRequest("at-capacity", 100, 0, 100), records[:1]); err != nil {
		t.Fatal(err)
	}
	source.advance(11 * time.Second)
	cut = f.authority.Status()
	r, err := f.manager.AcquireAfterRelease(ctx, leaseRequest("after-expiry", 101, 0, 100), records)
	if err != nil {
		t.Fatal(err)
	}
	if image := f.manager.SnapshotState(); len(image.Leases) != 1 || image.Leases[0] != r || f.authority.Status().Last != cut.Last+1 {
		t.Fatalf("bounded expired/exact cleanup was not one acquisition: %+v", image)
	}
}

func TestAcquireAfterReleaseConflictCancellationAndClosedKeepCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	f := openLeaseFixture(t, ctx, t.TempDir(), true)
	defer f.authority.Close()
	cleanup, err := f.manager.Acquire(ctx, leaseRequest("retained-cleanup", 7, 0, 100))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.manager.Acquire(ctx, leaseRequest("blocker", 8, 0, 100)); err != nil {
		t.Fatal(err)
	}
	before, cut := f.manager.SnapshotState(), f.authority.Status()
	for _, req := range []Request{leaseRequest("conflict", 8, 0, 100), {}} {
		r, err := f.manager.AcquireAfterRelease(ctx, req, []Record{cleanup})
		if err == nil || r != (Record{}) {
			t.Fatalf("failed acquisition exposed token: %+v %v", r, err)
		}
		requireStageLeaseState(t, f.manager, before)
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if r, err := f.manager.AcquireAfterRelease(canceled, leaseRequest("canceled", 9, 0, 100), []Record{cleanup}); !errors.Is(err, context.Canceled) || r != (Record{}) {
		t.Fatalf("canceled acquire admitted: %+v %v", r, err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	original := f.manager.now
	f.manager.now = func() time.Time { close(entered); <-release; return original() }
	call, cancelCall := context.WithCancel(ctx)
	defer cancelCall()
	done := make(chan error, 1)
	go func() {
		r, err := f.manager.AcquireAfterRelease(call, leaseRequest("planning-cancel", 9, 0, 100), []Record{cleanup})
		if r != (Record{}) {
			err = errors.Join(err, errors.New("definite planning failure returned a token"))
		}
		done <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("planning never reached clock cut")
	}
	cancelCall()
	unblock()
	if err := <-done; !errors.Is(err, context.Canceled) || errors.Is(err, authority.ErrIndeterminate) {
		t.Fatalf("pre-proposal cancellation was not definite: %v", err)
	}
	f.manager.now = original
	requireStageLeaseState(t, f.manager, before)
	if f.authority.Status().Last != cut.Last {
		t.Fatal("failed acquisition independently committed cleanup")
	}
	if err := f.authority.Close(); err != nil {
		t.Fatal(err)
	}
	if r, err := f.manager.AcquireAfterRelease(ctx, leaseRequest("closed", 9, 0, 100), []Record{cleanup}); err == nil || r != (Record{}) {
		t.Fatalf("closed Authority exposed token: %+v %v", r, err)
	}
	requireStageLeaseState(t, f.manager, before)
}

func TestAcquireAfterReleaseUnknownReturnsExactTokenAndLateAtomicApply(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	f := openLeaseFixture(t, ctx, t.TempDir(), true)
	defer f.authority.Close()
	cleanup, err := f.manager.Acquire(ctx, leaseRequest("unknown-cleanup", 7, 0, 100))
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	original := f.manager.now
	f.manager.now = func() time.Time { close(entered); <-release; return original() }
	call, stop := context.WithCancel(ctx)
	defer stop()
	type outcome struct {
		record Record
		err    error
	}
	done := make(chan outcome, 1)
	before, commit := f.manager.SnapshotState(), f.authority.RaftStatus().Commit
	go func() {
		r, err := f.manager.AcquireAfterRelease(call, leaseRequest("unknown-successor", 7, 0, 100), []Record{cleanup})
		done <- outcome{r, err}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("planning never reached clock cut")
	}
	// Planning has its private clone; prevent real Stage/Publish after the
	// actual single-voter Raft WAL commits, not through a fake proposer.
	f.manager.mu.Lock()
	held := true
	defer func() {
		if held {
			f.manager.mu.Unlock()
		}
	}()
	unblock()
	waitAcquirePlanning(t, ctx, func() bool { return f.authority.RaftStatus().Commit > commit })
	stop()
	var unknown outcome
	select {
	case unknown = <-done:
	case <-ctx.Done():
		t.Fatal("canceled committed caller did not return")
	}
	if !errors.Is(unknown.err, authority.ErrIndeterminate) || !errors.Is(unknown.err, context.Canceled) || unknown.record.ID != "unknown-successor" || unknown.record.Epoch != before.Epoch+1 {
		t.Fatalf("unknown outcome lost exact possible token: %+v %v", unknown.record, unknown.err)
	}
	if len(f.manager.state.leases) != 1 || f.manager.state.leases[cleanup.ID] != cleanup || f.manager.state.applied != before.Applied {
		t.Fatal("cleanup or successor published before durable Stage completion")
	}
	f.manager.mu.Unlock()
	held = false
	waitAcquirePlanning(t, ctx, func() bool { s := f.authority.Status(); return s.Active && !s.Pending && s.Applied == before.Applied+1 })
	f.manager.now = original
	if err := f.manager.Validate(ctx, unknown.record); err != nil {
		t.Fatalf("late Apply changed returned exact token: %v", err)
	}
	if err := f.manager.Validate(ctx, cleanup); !errors.Is(err, ErrStale) {
		t.Fatalf("late atomic Apply retained old token: %v", err)
	}
	renewed, err := f.manager.Renew(ctx, unknown.record.ID, unknown.record.Epoch, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.manager.ReleaseBatch(ctx, []Record{unknown.record}); err != nil {
		t.Fatal(err)
	}
	if err := f.manager.Validate(ctx, renewed); err != nil {
		t.Fatalf("unknown-result cleanup deleted the renewed owner: %v", err)
	}
}

type acquireReleaseResponseLossPeer struct {
	base *authority.RPCPeer
	drop atomic.Bool
}

func (p *acquireReleaseResponseLossPeer) Call(ctx context.Context, req authority.Request) (authority.Response, error) {
	response, err := p.base.Call(ctx, req)
	if err == nil && req.Operation == "decide" && p.drop.Swap(false) {
		return authority.Response{}, errors.New("test lost response after peer durable decision")
	}
	return response, err
}

func TestAcquireAfterReleasePairedCommittedResponseLossReturnsExactToken(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	directory := t.TempDir()
	open := func(node, peer string, role authority.Role) (*authority.Authority, *Manager) {
		t.Helper()
		a, err := authority.Open(authority.Config{Directory: filepath.Join(directory, node), ClusterID: "paired-cleanup",
			NodeID: node, PeerNodeID: peer, Incarnation: "generation", Epoch: 1, Role: role, ReplicationTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = a.Close() })
		m, err := New(a, 64)
		if err != nil {
			t.Fatal(err)
		}
		return a, m
	}
	leader, manager := open("leader", "follower", authority.Leader)
	follower, replica := open("follower", "leader", authority.Follower)
	const secret = "0123456789abcdef0123456789abcdef"
	server, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "paired-cleanup", NodeID: "meta",
		Keys:    map[string]cluster.Identity{"replica": {Principal: "leader", SecretAccessKey: secret, Roles: []string{"meta"}}},
		Handler: follower.HandleRPC, MaxMessageBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	defer httpServer.Close()
	defer server.Close(ctx)
	base, err := authority.NewRPCPeer(httpServer.URL, cluster.RPCClientConfig{ClusterID: "paired-cleanup", NodeID: "meta",
		AccessKeyID: "replica", SecretAccessKey: secret})
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	peer := &acquireReleaseResponseLossPeer{base: base}
	if err := leader.SetPeer(peer); err != nil {
		t.Fatal(err)
	}
	for _, a := range []*authority.Authority{follower, leader} {
		if err := a.Recover(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := leader.Activate(ctx, func(context.Context, authority.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	cleanup, err := manager.Acquire(ctx, leaseRequest("paired-cleanup", 7, 0, 100))
	if err != nil {
		t.Fatal(err)
	}
	before, cut := manager.SnapshotState(), leader.Status()
	peer.drop.Store(true)
	possible, err := manager.AcquireAfterRelease(ctx, leaseRequest("paired-successor", 7, 0, 100), []Record{cleanup})
	if !errors.Is(err, authority.ErrIndeterminate) || possible.ID != "paired-successor" || possible.Epoch != before.Epoch+1 {
		t.Fatalf("paired unknown result hid possible committed identity: %+v %v", possible, err)
	}
	if status := follower.Status(); status.Last != cut.Last+1 || status.Applied != status.Last || status.Committed != status.Last {
		t.Fatalf("response was not lost after actual peer Apply: %+v", status)
	}
	if err := replica.Validate(ctx, possible); err != nil {
		t.Fatalf("peer committed a different exact token: %v", err)
	}
	if err := replica.Validate(ctx, cleanup); !errors.Is(err, ErrStale) {
		t.Fatalf("peer did not atomically retire cleanup: %v", err)
	}
	requireStageLeaseState(t, manager, before)
	if status := leader.Status(); status.Active || status.Committed != cut.Last+1 || status.Applied != cut.Applied {
		t.Fatalf("paired leader did not retain blocked committed recovery state: %+v", status)
	}
	if err := leader.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err := manager.Validate(ctx, possible); err != nil {
		t.Fatalf("recovery lost returned exact token: %v", err)
	}
	if err := manager.Validate(ctx, cleanup); !errors.Is(err, ErrStale) {
		t.Fatalf("recovery revived retired token: %v", err)
	}
}
