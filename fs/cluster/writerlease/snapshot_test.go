package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

func openInactiveLeaseManager(t *testing.T, directory string) (*authority.Authority, *Manager) {
	t.Helper()
	a, err := authority.Open(authority.Config{
		Directory: filepath.Join(directory, "authority"), ClusterID: "writerlease",
		NodeID: "meta", PeerNodeID: "raft:writerlease", Incarnation: "generation",
		Epoch: 1, Role: authority.Follower, Weighted: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	m, err := New(a, 64)
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	return a, m
}

func openLeaseSnapshotFixture(t *testing.T, ctx context.Context, directory string, initialize, restore bool) *leaseFixture {
	t.Helper()
	a, err := authority.Open(authority.Config{
		Directory: filepath.Join(directory, "authority"), ClusterID: "writerlease",
		NodeID: "meta", PeerNodeID: "raft:writerlease", Incarnation: "generation",
		Epoch: 1, Role: authority.Follower, Weighted: true, ReplicationTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	m, err := New(a, 64)
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	cfg := raft.Config{
		Directory: filepath.Join(directory, "raft"), ClusterID: "writerlease", NodeID: "meta",
		Members:         []raft.Member{{ID: "meta", Weight: 1, Priority: 100}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond,
		RPCTimeout: 100 * time.Millisecond,
	}
	if restore {
		cfg.RestoreSnapshot = a.RestoreLocalSnapshot
	}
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

func TestManagerSnapshotStateRestoresExactFenceAndRevocation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	dir := t.TempDir()
	f := openLeaseFixture(t, ctx, dir, true)
	if fence, err := f.manager.FenceAll(ctx, "snapshot activation"); err != nil || fence != 1 {
		t.Fatalf("initial fence=%d error=%v", fence, err)
	}
	activeRequest := leaseRequest("active", 41, 0, 1<<20)
	activeRequest.TTL = time.Minute
	active, err := f.manager.Acquire(ctx, activeRequest)
	if err != nil {
		t.Fatal(err)
	}
	revokedRequest := leaseRequest("revoked", 41, 1<<20, 2<<20)
	revokedRequest.TTL = time.Minute
	revoked, err := f.manager.Acquire(ctx, revokedRequest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.manager.RevokeSelection(ctx, RevokeRequest{ID: revoked.ID, Epoch: revoked.Epoch, Fence: revoked.Fence, Reason: "snapshot revocation"}); err != nil {
		t.Fatal(err)
	}
	renewed, err := f.manager.Renew(ctx, active.ID, active.Epoch, 2*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	image := f.manager.SnapshotState()
	if image.Version != snapshotVersion || image.Fence != 1 || image.Applied == 0 || image.Epoch < renewed.Epoch || len(image.Leases) != 1 {
		t.Fatalf("unexpected snapshot image: %+v", image)
	}
	if image.Leases[0] != renewed {
		t.Fatalf("snapshot changed absolute lease: got=%+v want=%+v", image.Leases[0], renewed)
	}
	if err := f.authority.Close(); err != nil {
		t.Fatal(err)
	}

	a, restored := openInactiveLeaseManager(t, dir)
	defer a.Close()
	if err := restored.RestoreSnapshotState(image); err != nil {
		t.Fatal(err)
	}
	if got := restored.Fence(); got != image.Fence {
		t.Fatalf("restored fence=%d want=%d", got, image.Fence)
	}
	applied, err := restored.AppliedSequence(ctx)
	if err != nil || applied != image.Applied {
		t.Fatalf("restored applied=%d want=%d error=%v", applied, image.Applied, err)
	}
	if err := restored.Validate(ctx, renewed); err != nil {
		t.Fatalf("restored active token: %v", err)
	}
	if err := restored.Validate(ctx, active); !errors.Is(err, ErrStale) {
		t.Fatalf("restored snapshot resurrected a superseded epoch: %v", err)
	}
	if err := restored.Validate(ctx, revoked); !errors.Is(err, ErrStale) {
		t.Fatalf("restored snapshot resurrected a revoked token: %v", err)
	}
	if roundTrip := restored.SnapshotState(); roundTrip.Applied != image.Applied || roundTrip.Epoch != image.Epoch ||
		roundTrip.Fence != image.Fence || len(roundTrip.Leases) != 1 || roundTrip.Leases[0] != renewed {
		t.Fatalf("snapshot round trip differs: got=%+v want=%+v", roundTrip, image)
	}
	if err := restored.RestoreSnapshotState(image); !errors.Is(err, ErrInvalid) {
		t.Fatalf("restored image twice: %v", err)
	}
}

func TestManagerSnapshotStateRejectsMalformedAndRollbackImages(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := openLeaseFixture(t, ctx, t.TempDir(), true)
	defer f.authority.Close()
	if _, err := f.manager.FenceAll(ctx, "snapshot activation"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.manager.Acquire(ctx, leaseRequest("a", 51, 0, 1<<20)); err != nil {
		t.Fatal(err)
	}
	previous := f.manager.SnapshotState()
	if _, err := f.manager.Acquire(ctx, leaseRequest("b", 51, 1<<20, 2<<20)); err != nil {
		t.Fatal(err)
	}
	valid := f.manager.SnapshotState()

	a2, target := openInactiveLeaseManager(t, t.TempDir())
	defer a2.Close()
	invalid := []struct {
		name string
		edit func(*SnapshotState)
	}{
		{"version", func(s *SnapshotState) { s.Version++ }},
		{"empty-applied-with-state", func(s *SnapshotState) { s.Applied = 0 }},
		{"applied-without-epoch", func(s *SnapshotState) { s.Epoch = 0 }},
		{"applied-before-epoch", func(s *SnapshotState) { s.Applied = s.Epoch - 1 }},
		{"fence-before-applied", func(s *SnapshotState) { s.Fence = s.Epoch + 1 }},
		{"lease-fence", func(s *SnapshotState) { s.Leases[0].Fence++ }},
		{"lease-epoch", func(s *SnapshotState) { s.Leases[0].Epoch = s.Epoch + 1 }},
		{"zero-expiry", func(s *SnapshotState) { s.Leases[0].Expires = time.Time{} }},
		{"duplicate-id", func(s *SnapshotState) {
			duplicate := s.Leases[0]
			duplicate.Start, duplicate.End = 2<<20, 3<<20
			s.Leases = append(s.Leases, duplicate)
		}},
		{"overlap", func(s *SnapshotState) {
			overlap := s.Leases[0]
			overlap.ID = "overlap"
			s.Leases = append(s.Leases, overlap)
		}},
		{"empty-file", func(s *SnapshotState) { s.Leases[0].FileID = 0 }},
		{"empty-owner", func(s *SnapshotState) { s.Leases[0].WriterID = "" }},
		{"range", func(s *SnapshotState) { s.Leases[0].Start = s.Leases[0].End }},
	}
	for _, test := range invalid {
		t.Run(test.name, func(t *testing.T) {
			image := valid
			image.Leases = append([]Record(nil), valid.Leases...)
			test.edit(&image)
			if err := target.validateSnapshotState(image); !errors.Is(err, ErrInvalid) {
				t.Fatalf("accepted malformed snapshot: %v", err)
			}
		})
	}
	malformed := valid
	malformed.Version++
	if err := target.RestoreSnapshotState(malformed); !errors.Is(err, ErrInvalid) {
		t.Fatalf("public restore accepted a bad version: %v", err)
	}
	if err := target.RestoreSnapshotState(valid); err != nil {
		t.Fatal(err)
	}
	if err := target.RestoreSnapshotState(previous); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nonfresh manager accepted a rollback image: %v", err)
	}
}

func TestManagerParticipatesInAuthorityLocalSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	dir := t.TempDir()
	first := openLeaseSnapshotFixture(t, ctx, dir, true, false)
	if _, err := first.manager.FenceAll(ctx, "snapshot activation"); err != nil {
		t.Fatal(err)
	}
	active, err := first.manager.Acquire(ctx, leaseRequest("active", 61, 0, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	revoked, err := first.manager.Acquire(ctx, leaseRequest("revoked", 61, 1<<20, 2<<20))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = first.manager.RevokeSelection(ctx, RevokeRequest{ID: revoked.ID, Epoch: revoked.Epoch, Fence: revoked.Fence, Reason: "snapshot revocation"}); err != nil {
		t.Fatal(err)
	}
	renewed, err := first.manager.Renew(ctx, active.ID, active.Epoch, 2*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := first.authority.CreateLocalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.LastIncludedIndex == 0 || len(snapshot.Payload) == 0 {
		t.Fatalf("invalid local snapshot: %+v", snapshot)
	}
	tailRequest := leaseRequest("tail", 62, 0, 1<<20)
	tailRequest.TTL = time.Minute
	tail, err := first.manager.Acquire(ctx, tailRequest)
	if err != nil {
		t.Fatal(err)
	}
	want := first.manager.SnapshotState()
	if want.Applied == 0 {
		t.Fatal("test did not retain a durable writerlease prefix")
	}
	if err := first.authority.Close(); err != nil {
		t.Fatal(err)
	}

	second := openLeaseSnapshotFixture(t, ctx, dir, false, true)
	defer second.authority.Close()
	for {
		applied, _ := second.manager.AppliedSequence(ctx)
		if second.authority.Status().Active && applied == want.Applied {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("snapshot tail never applied: status=%+v raft=%+v", second.authority.Status(), second.authority.RaftStatus())
		case <-time.After(10 * time.Millisecond):
		}
	}
	got := second.manager.SnapshotState()
	if got.Fence != want.Fence || got.Epoch != want.Epoch || got.Applied != want.Applied || len(got.Leases) != 2 {
		t.Fatalf("restored writerlease state differs: got=%+v want=%+v", got, want)
	}
	if err := second.manager.Validate(ctx, renewed); err != nil {
		t.Fatalf("restored active lease: %v", err)
	}
	if err := second.manager.Validate(ctx, revoked); !errors.Is(err, ErrStale) {
		t.Fatalf("snapshot resurrected revoked lease: %v", err)
	}
	if err := second.manager.Validate(ctx, tail); err != nil {
		t.Fatalf("restored snapshot tail lease: %v", err)
	}
	if second.authority.RaftStatus().SnapshotIndex != snapshot.LastIncludedIndex {
		t.Fatalf("restart did not restore the Raft snapshot: %+v", second.authority.RaftStatus())
	}
}

func TestManagerFreshValidatesImageAndEmptyState(t *testing.T) {
	ctx := context.Background()
	a, m := openInactiveLeaseManager(t, t.TempDir())
	defer a.Close()
	image := SnapshotState{Version: snapshotVersion, Applied: 10, Epoch: 2, Fence: 1}
	payload, err := json.Marshal(image)
	if err != nil {
		t.Fatal(err)
	}
	domain := authority.SnapshotDomain{Version: authority.SnapshotDomainVersion, Domain: Domain, Applied: 10, Payload: payload}
	fresh, err := m.Fresh(ctx, domain)
	if err != nil || !fresh {
		t.Fatalf("empty manager fresh=%v err=%v", fresh, err)
	}
	wrong := domain
	wrong.Domain = "other"
	if _, err := m.Fresh(ctx, wrong); !errors.Is(err, ErrInvalid) {
		t.Fatalf("wrong domain err=%v", err)
	}
	mismatch := domain
	mismatch.Applied = 11
	if _, err := m.Fresh(ctx, mismatch); !errors.Is(err, ErrInvalid) {
		t.Fatalf("watermark mismatch err=%v", err)
	}
	if err := m.RestoreSnapshotState(image); err != nil {
		t.Fatal(err)
	}
	fresh, err = m.Fresh(ctx, domain)
	if err != nil || fresh {
		t.Fatalf("non-empty manager fresh=%v err=%v", fresh, err)
	}
}
