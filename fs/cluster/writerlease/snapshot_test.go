package writerlease

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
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
