package placement

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

func participantLimits() SnapshotLimits {
	return SnapshotLimits{MaxBytes: 8 << 20, MaxRecords: 512, MaxObjectBytes: 1 << 20}
}

func participantCut(applied uint64) authority.SnapshotDomain {
	return authority.SnapshotDomain{Version: authority.SnapshotDomainVersion, Domain: SnapshotDomain, Applied: applied}
}

func installParticipantSnapshot(t *testing.T, top *topology, path string, image []byte, identity string, sequence uint64) *Store {
	return installParticipantSnapshotWithSource(t, top, path, image, identity, identity, sequence)
}

func installParticipantSnapshotWithSource(t *testing.T, top *topology, path string, image []byte, sourceIdentity, localIdentity string, sequence uint64) *Store {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(image)
	expect := SnapshotExpectation{
		AppliedSequence: sequence, StorageIdentity: localIdentity, SourceStorageIdentity: sourceIdentity,
		Bytes: int64(len(image)), SHA256: hex.EncodeToString(digest[:]),
	}
	info, err := InstallSnapshot(context.Background(), bytes.NewReader(image), path, expect, participantLimits())
	if err != nil {
		t.Fatal(err)
	}
	if !info.Published || !info.Durable || info.AppliedSequence != sequence || info.StorageIdentity != localIdentity || info.SourceStorageIdentity != sourceIdentity {
		t.Fatalf("install info=%+v", info)
	}
	return top.Open(t, path)
}

func snapshotFileDigest(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}

func TestPlacementSnapshotParticipantCaptureAndExactRestore(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	destination := filepath.Join(t.TempDir(), "placement.db")
	restored := installParticipantSnapshot(t, fixture.top, destination, fixture.image, fixture.expect.StorageIdentity, fixture.expect.AppliedSequence)
	defer restored.Close()
	participant, err := NewSnapshotParticipant(SnapshotParticipantConfig{Store: restored, StorageIdentity: fixture.expect.StorageIdentity, Limits: participantLimits()})
	if err != nil {
		t.Fatal(err)
	}
	cut := participantCut(fixture.expect.AppliedSequence)
	captured, err := participant.Capture(ctx, cut)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(captured, fixture.image) {
		t.Fatal("opening an installed canonical store changed its snapshot stream")
	}
	before := snapshotFileDigest(t, destination)
	if err = participant.Restore(ctx, authority.SnapshotDomain{Version: cut.Version, Domain: cut.Domain, Applied: cut.Applied, Payload: fixture.image}); err != nil {
		t.Fatal(err)
	}
	if err = participant.Restore(ctx, authority.SnapshotDomain{Version: cut.Version, Domain: cut.Domain, Applied: cut.Applied, Payload: fixture.image}); err != nil {
		t.Fatalf("repeated restore: %v", err)
	}
	if after := snapshotFileDigest(t, destination); after != before {
		t.Fatal("restore changed the active database bytes")
	}

	for name, domain := range map[string]authority.SnapshotDomain{
		"version": {Version: cut.Version + 1, Domain: cut.Domain},
		"domain":  {Version: cut.Version, Domain: "namespace"},
		"applied": {Version: cut.Version, Domain: cut.Domain, Applied: cut.Applied + 1},
		"payload": {Version: cut.Version, Domain: cut.Domain, Applied: cut.Applied, Payload: []byte("unexpected")},
	} {
		t.Run("capture "+name, func(t *testing.T) {
			if _, err := participant.Capture(ctx, domain); !errors.Is(err, ErrSnapshotCut) {
				t.Fatalf("capture wrong cut: %v", err)
			}
		})
	}

	tampered := append([]byte(nil), fixture.image...)
	tampered[len(tampered)-1] ^= 0xff
	differentStream := canonicalMutatedSnapshot(t, fixture.image, func(tx *bolt.Tx) error {
		bucket := tx.Bucket(objectsBucket)
		key, value := bucket.Cursor().First()
		var record Record
		if err := json.Unmarshal(value, &record); err != nil {
			return err
		}
		record.ModTime = record.ModTime.Add(time.Second)
		encoded, err := json.Marshal(record)
		if err != nil {
			return err
		}
		return bucket.Put(key, encoded)
	})
	for name, test := range map[string]struct {
		domain authority.SnapshotDomain
		want   error
	}{
		"wrong version":    {authority.SnapshotDomain{Version: cut.Version + 1, Domain: cut.Domain, Payload: fixture.image}, ErrSnapshotCut},
		"wrong domain":     {authority.SnapshotDomain{Version: cut.Version, Domain: "namespace", Payload: fixture.image}, ErrSnapshotCut},
		"behind cut":       {authority.SnapshotDomain{Version: cut.Version, Domain: cut.Domain, Applied: cut.Applied + 1, Payload: fixture.image}, ErrSnapshotBehind},
		"ahead cut":        {authority.SnapshotDomain{Version: cut.Version, Domain: cut.Domain, Applied: cut.Applied - 1, Payload: fixture.image}, ErrSnapshotAhead},
		"missing data":     {authority.SnapshotDomain{Version: cut.Version, Domain: cut.Domain, Applied: cut.Applied}, ErrSnapshotIntegrity},
		"tampered":         {authority.SnapshotDomain{Version: cut.Version, Domain: cut.Domain, Applied: cut.Applied, Payload: tampered}, ErrSnapshotMismatch},
		"truncated":        {authority.SnapshotDomain{Version: cut.Version, Domain: cut.Domain, Applied: cut.Applied, Payload: fixture.image[:len(fixture.image)-1]}, ErrSnapshotIntegrity},
		"different stream": {authority.SnapshotDomain{Version: cut.Version, Domain: cut.Domain, Applied: cut.Applied, Payload: differentStream}, ErrSnapshotMismatch},
	} {
		t.Run("restore "+name, func(t *testing.T) {
			if err := participant.Restore(ctx, test.domain); !errors.Is(err, test.want) {
				t.Fatalf("restore mismatch: got %v want %v", err, test.want)
			}
		})
	}

	wrongIdentity, err := NewSnapshotParticipant(SnapshotParticipantConfig{Store: restored, StorageIdentity: "clusterstore/v1:not-the-local-identity", Limits: participantLimits()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = wrongIdentity.Capture(ctx, cut); !errors.Is(err, ErrSnapshotIdentity) {
		t.Fatalf("capture identity mismatch: %v", err)
	}
	if err = wrongIdentity.Restore(ctx, authority.SnapshotDomain{Version: cut.Version, Domain: cut.Domain, Applied: cut.Applied, Payload: fixture.image}); !errors.Is(err, ErrSnapshotIdentity) {
		t.Fatalf("restore identity mismatch: %v", err)
	}
	if after := snapshotFileDigest(t, destination); after != before {
		t.Fatal("failed restore changed the active database bytes")
	}
}

func TestPlacementSnapshotParticipantRestoresAcrossLocalIdentity(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	sourceIdentity := fixture.expect.StorageIdentity
	destination := filepath.Join(t.TempDir(), "follower", "placement.db")
	if err := os.MkdirAll(filepath.Dir(destination), 0700); err != nil {
		t.Fatal(err)
	}
	localIdentity := "clusterstore/v1:" + destination
	restored := installParticipantSnapshotWithSource(t, fixture.top, destination, fixture.image, sourceIdentity, localIdentity, fixture.expect.AppliedSequence)
	defer restored.Close()
	if got := restored.StorageIdentity(); got != localIdentity {
		t.Fatalf("restored store identity=%q want %q", got, localIdentity)
	}
	participant, err := NewSnapshotParticipant(SnapshotParticipantConfig{
		Store: restored, StorageIdentity: localIdentity, SourceStorageIdentity: sourceIdentity, Limits: participantLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	cut := participantCut(fixture.expect.AppliedSequence)
	captured, err := participant.Capture(ctx, cut)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(captured, fixture.image) {
		t.Fatal("cross-path capture unexpectedly retained the source physical identity")
	}
	if got := snapshotLogicalFingerprintImage(t, captured); got != snapshotLogicalFingerprintImage(t, fixture.image) {
		t.Fatalf("capture logical state differs after rebase: %s", got)
	}
	before := snapshotFileDigest(t, destination)
	image := authority.SnapshotDomain{Version: cut.Version, Domain: cut.Domain, Applied: cut.Applied, Payload: fixture.image}
	if err = participant.Restore(ctx, image); err != nil {
		t.Fatalf("cross-path restore: %v", err)
	}
	if err = participant.Restore(ctx, image); err != nil {
		t.Fatalf("repeated cross-path restore: %v", err)
	}
	if after := snapshotFileDigest(t, destination); after != before {
		t.Fatal("cross-path restore changed the active database bytes")
	}

	differentRecord := canonicalMutatedSnapshot(t, fixture.image, func(tx *bolt.Tx) error {
		bucket := tx.Bucket(objectsBucket)
		key, value := bucket.Cursor().First()
		var record Record
		if err := json.Unmarshal(value, &record); err != nil {
			return err
		}
		record.ModTime = record.ModTime.Add(time.Second)
		encoded, err := json.Marshal(record)
		if err != nil {
			return err
		}
		return bucket.Put(key, encoded)
	})
	image.Payload = differentRecord
	if err = participant.Restore(ctx, image); !errors.Is(err, ErrSnapshotMismatch) {
		t.Fatalf("cross-path restore accepted a different logical record: %v", err)
	}
	if after := snapshotFileDigest(t, destination); after != before {
		t.Fatal("rejected cross-path restore changed the active database bytes")
	}

	wrongSource, err := NewSnapshotParticipant(SnapshotParticipantConfig{
		Store: restored, StorageIdentity: localIdentity, SourceStorageIdentity: "clusterstore/v1:wrong-source", Limits: participantLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	image.Payload = fixture.image
	if err = wrongSource.Restore(ctx, image); !errors.Is(err, ErrSnapshotIdentity) {
		t.Fatalf("wrong source identity: %v", err)
	}
	wrongLocal, err := NewSnapshotParticipant(SnapshotParticipantConfig{
		Store: restored, StorageIdentity: "clusterstore/v1:wrong-local", SourceStorageIdentity: sourceIdentity, Limits: participantLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = wrongLocal.Restore(ctx, image); !errors.Is(err, ErrSnapshotIdentity) {
		t.Fatalf("wrong local identity: %v", err)
	}
	if after := snapshotFileDigest(t, destination); after != before {
		t.Fatal("identity rejection changed the active database bytes")
	}
}

func TestPlacementSnapshotParticipantRejectsStoreBehindCut(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	behindSequence := fixture.expect.AppliedSequence - 1
	behind := canonicalMutatedSnapshot(t, fixture.image, func(tx *bolt.Tx) error {
		var marker [8]byte
		binary.BigEndian.PutUint64(marker[:], behindSequence)
		return tx.Bucket(formatBucket).Put([]byte("authority-sequence"), marker[:])
	})
	destination := filepath.Join(t.TempDir(), "placement.db")
	restored := installParticipantSnapshot(t, fixture.top, destination, behind, fixture.expect.StorageIdentity, behindSequence)
	defer restored.Close()
	participant, err := NewSnapshotParticipant(SnapshotParticipantConfig{Store: restored, StorageIdentity: fixture.expect.StorageIdentity, Limits: participantLimits()})
	if err != nil {
		t.Fatal(err)
	}
	before := snapshotFileDigest(t, destination)
	err = participant.Restore(ctx, authority.SnapshotDomain{Version: authority.SnapshotDomainVersion, Domain: SnapshotDomain, Applied: fixture.expect.AppliedSequence, Payload: fixture.image})
	if !errors.Is(err, ErrSnapshotBehind) {
		t.Fatalf("behind store: %v", err)
	}
	if after := snapshotFileDigest(t, destination); after != before {
		t.Fatal("rejected restore changed the active database bytes")
	}
}

func TestPlacementSnapshotParticipantRejectsAheadCutWithoutReplay(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	destination := filepath.Join(t.TempDir(), "placement.db")
	restored := installParticipantSnapshot(t, fixture.top, destination, fixture.image, fixture.expect.StorageIdentity, fixture.expect.AppliedSequence)
	defer restored.Close()
	participant, err := NewSnapshotParticipant(SnapshotParticipantConfig{Store: restored, StorageIdentity: fixture.expect.StorageIdentity, Limits: participantLimits()})
	if err != nil {
		t.Fatal(err)
	}
	mutation, err := json.Marshal(indexMutation{Version: 1, Init: true})
	if err != nil {
		t.Fatal(err)
	}
	finalSequence := fixture.expect.AppliedSequence + 1
	if err = restored.Apply(ctx, finalSequence, mutation); err != nil {
		t.Fatal(err)
	}
	before := snapshotFileDigest(t, destination)
	cut := participantCut(fixture.expect.AppliedSequence)
	err = participant.Restore(ctx, authority.SnapshotDomain{Version: cut.Version, Domain: cut.Domain, Applied: cut.Applied, Payload: fixture.image})
	if !errors.Is(err, ErrSnapshotAhead) {
		t.Fatalf("ahead restore without replay: %v", err)
	}
	if sequence, err := restored.AppliedSequence(ctx); err != nil || sequence != finalSequence {
		t.Fatalf("ahead rejection changed watermark: %d %v", sequence, err)
	}
	if after := snapshotFileDigest(t, destination); after != before {
		t.Fatal("ahead rejection changed the active database bytes")
	}
}

func TestPlacementSnapshotParticipantRejectsMalformedAuthorityMarker(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	for name, marker := range map[string][]byte{
		"short": {1, 2, 3},
		"empty": nil,
	} {
		t.Run(name, func(t *testing.T) {
			image := canonicalMutatedSnapshot(t, fixture.image, func(tx *bolt.Tx) error {
				return tx.Bucket(formatBucket).Put([]byte("authority-sequence"), marker)
			})
			destination := filepath.Join(t.TempDir(), "placement.db")
			if err := os.WriteFile(destination, image, 0600); err != nil {
				t.Fatal(err)
			}
			store := fixture.top.Open(t, destination)
			defer store.Close()
			if _, err := store.AppliedSequence(ctx); err == nil || !strings.Contains(err.Error(), "authority sequence") {
				t.Fatalf("malformed marker was not rejected explicitly: %v", err)
			}
			participant, err := NewSnapshotParticipant(SnapshotParticipantConfig{Store: store, StorageIdentity: fixture.expect.StorageIdentity, Limits: participantLimits()})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = participant.Capture(ctx, participantCut(fixture.expect.AppliedSequence)); err == nil {
				t.Fatal("capture accepted a malformed marker")
			}
			if err = participant.Restore(ctx, authority.SnapshotDomain{Version: authority.SnapshotDomainVersion, Domain: SnapshotDomain, Applied: fixture.expect.AppliedSequence, Payload: fixture.image}); err == nil {
				t.Fatal("restore accepted a malformed marker")
			}
		})
	}
}

func TestPlacementSnapshotParticipantEnforcesRecordAndObjectLimits(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	destination := filepath.Join(t.TempDir(), "placement.db")
	restored := installParticipantSnapshot(t, fixture.top, destination, fixture.image, fixture.expect.StorageIdentity, fixture.expect.AppliedSequence)
	defer restored.Close()
	base := participantLimits()
	for name, limits := range map[string]SnapshotLimits{
		"records":      {MaxBytes: base.MaxBytes, MaxRecords: 1, MaxObjectBytes: base.MaxObjectBytes},
		"object bytes": {MaxBytes: base.MaxBytes, MaxRecords: base.MaxRecords, MaxObjectBytes: 8},
	} {
		t.Run(name, func(t *testing.T) {
			participant, err := NewSnapshotParticipant(SnapshotParticipantConfig{Store: restored, StorageIdentity: fixture.expect.StorageIdentity, Limits: limits})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = participant.Capture(ctx, participantCut(fixture.expect.AppliedSequence)); !errors.Is(err, ErrSnapshotIntegrity) {
				t.Fatalf("capture did not enforce %s: %v", name, err)
			}
			err = participant.Restore(ctx, authority.SnapshotDomain{Version: authority.SnapshotDomainVersion, Domain: SnapshotDomain, Applied: fixture.expect.AppliedSequence, Payload: fixture.image})
			if !errors.Is(err, ErrSnapshotIntegrity) {
				t.Fatalf("restore did not enforce %s: %v", name, err)
			}
		})
	}
}

func TestPlacementSnapshotParticipantWaitHonorsCancellation(t *testing.T) {
	fixture := newSnapshotInstallFixture(t)
	destination := filepath.Join(t.TempDir(), "placement.db")
	restored := installParticipantSnapshot(t, fixture.top, destination, fixture.image, fixture.expect.StorageIdentity, fixture.expect.AppliedSequence)
	defer restored.Close()
	participant, err := NewSnapshotParticipant(SnapshotParticipantConfig{Store: restored, StorageIdentity: fixture.expect.StorageIdentity, Limits: participantLimits()})
	if err != nil {
		t.Fatal(err)
	}
	if err = restored.lockApply(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer restored.unlockApply()
	cut := participantCut(fixture.expect.AppliedSequence)
	captureCtx, cancelCapture := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelCapture()
	if _, err = participant.Capture(captureCtx, cut); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked capture did not honor cancellation: %v", err)
	}
	restoreCtx, cancelRestore := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelRestore()
	if err = participant.Restore(restoreCtx, authority.SnapshotDomain{Version: cut.Version, Domain: cut.Domain, Applied: cut.Applied, Payload: fixture.image}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked restore did not honor cancellation: %v", err)
	}
}

func startPlacementParticipantAuthority(t *testing.T, ctx context.Context, directory string, store *Store, participant *SnapshotParticipant, initialize bool) (*authority.Authority, *writerlease.Manager) {
	t.Helper()
	a, err := authority.Open(authority.Config{
		Directory: filepath.Join(directory, "authority"), ClusterID: "placement-participant",
		NodeID: "meta", PeerNodeID: "raft:placement-participant", Incarnation: "generation",
		Epoch: 1, Role: authority.Follower, Weighted: true, ReplicationTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Register(SnapshotDomain, store.Apply); err != nil {
		t.Fatal(err)
	}
	if err = a.RegisterWatermark(SnapshotDomain, store.AppliedSequence); err != nil {
		t.Fatal(err)
	}
	if err = a.RegisterSnapshotParticipant(SnapshotDomain, participant.Callbacks()); err != nil {
		t.Fatal(err)
	}
	store.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		_, err := a.Transact(ctx, SnapshotDomain, prepare)
		return err
	})
	leases, err := writerlease.New(a, 32)
	if err != nil {
		t.Fatal(err)
	}
	raftConfig := raft.Config{
		Directory: filepath.Join(directory, "authority", "raft"), ClusterID: "placement-participant",
		NodeID: "meta", Members: []raft.Member{{ID: "meta", Weight: 1, Priority: 1}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 200 * time.Millisecond,
	}
	if initialize {
		if err = raft.Initialize(raftConfig); err != nil {
			t.Fatal(err)
		}
	}
	if err = a.StartWeightedRaft(ctx, raftConfig, func(context.Context, authority.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	return a, leases
}

func waitPlacementParticipantAuthority(t *testing.T, ctx context.Context, a *authority.Authority, applied uint64) authority.Status {
	return waitPlacementParticipantDomain(t, ctx, a, SnapshotDomain, applied)
}

func waitPlacementParticipantDomain(t *testing.T, ctx context.Context, a *authority.Authority, domain string, applied uint64) authority.Status {
	t.Helper()
	for {
		status := a.Status()
		if status.Active && status.Role == authority.Leader && status.DomainApplied[domain] >= applied {
			return status
		}
		select {
		case <-ctx.Done():
			t.Fatalf("authority never reached %s applied %d: status=%+v raft=%+v", domain, applied, status, a.RaftStatus())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestPlacementSnapshotParticipantAuthorityCrossPathRestore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	directory := t.TempDir()
	top := newTopology(t, 3)
	firstPath := filepath.Join(directory, "first", "placement.db")
	first := top.Open(t, firstPath)
	sourceIdentity := first.StorageIdentity()
	firstParticipant, err := NewSnapshotParticipant(SnapshotParticipantConfig{Store: first, StorageIdentity: sourceIdentity, Limits: participantLimits()})
	if err != nil {
		t.Fatal(err)
	}
	firstAuthority, firstLeases := startPlacementParticipantAuthority(t, ctx, directory, first, firstParticipant, true)
	waitPlacementParticipantAuthority(t, ctx, firstAuthority, 0)
	if _, err = firstLeases.FenceAll(ctx, "cross-path snapshot"); err != nil {
		t.Fatal(err)
	}
	preLease, err := firstLeases.Acquire(ctx, writerlease.Request{
		NamespaceID: "tenant-a", FileID: 101, WriterID: "writer-a", SessionID: "session-a", HandleID: "handle-a",
		Start: 0, End: 1 << 20, Exclusive: true, TTL: 5 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("placement participant snapshot body")
	if err = first.Put(ctx, "first/object", bytes.NewReader(body), int64(len(body))); err != nil {
		t.Fatal(err)
	}
	cut, err := first.AppliedSequence(ctx)
	if err != nil || cut == 0 {
		t.Fatalf("placement cut=%d err=%v", cut, err)
	}
	leaseCut, err := firstLeases.AppliedSequence(ctx)
	if err != nil || leaseCut == 0 {
		t.Fatalf("writerlease cut=%d err=%v", leaseCut, err)
	}
	waitPlacementParticipantAuthority(t, ctx, firstAuthority, cut)
	waitPlacementParticipantDomain(t, ctx, firstAuthority, writerlease.Domain, leaseCut)
	snapshot, err := firstAuthority.CreateLocalSnapshot(ctx)
	if err != nil {
		t.Fatalf("authority capture: %v", err)
	}
	snapshotInfo, err := firstAuthority.InspectLocalSnapshot(ctx, snapshot)
	if err != nil {
		t.Fatalf("authority inspect: %v", err)
	}
	if snapshotInfo.Authority.DomainApplied[SnapshotDomain] != cut ||
		snapshotInfo.Authority.DomainApplied[writerlease.Domain] != leaseCut ||
		len(snapshotInfo.Domains) != 2 {
		t.Fatalf("authority cut=%+v domains=%+v", snapshotInfo.Authority.DomainApplied, snapshotInfo.Domains)
	}
	var image authority.SnapshotDomain
	var leaseDomain authority.SnapshotDomain
	for _, domain := range snapshotInfo.Domains {
		switch domain.Domain {
		case SnapshotDomain:
			image = domain
		case writerlease.Domain:
			leaseDomain = domain
		}
	}
	if image.Domain != SnapshotDomain || image.Applied != cut || leaseDomain.Domain != writerlease.Domain || leaseDomain.Applied != leaseCut || len(leaseDomain.Payload) == 0 {
		t.Fatalf("snapshot domains placement=%+v writerlease=%+v", image, leaseDomain)
	}
	if captured, err := firstParticipant.Capture(ctx, participantCut(cut)); err != nil || !bytes.Equal(captured, image.Payload) {
		t.Fatalf("participant payload differs from authority snapshot: err=%v", err)
	}

	tail := []byte("placement participant committed tail")
	if err = first.Put(ctx, "tail/object", bytes.NewReader(tail), int64(len(tail))); err != nil {
		t.Fatal(err)
	}
	tailLease, err := firstLeases.Acquire(ctx, writerlease.Request{
		NamespaceID: "tenant-a", FileID: 102, WriterID: "writer-b", SessionID: "session-b", HandleID: "handle-b",
		Start: 0, End: 1 << 20, Exclusive: true, TTL: 5 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	finalSequence, err := first.AppliedSequence(ctx)
	if err != nil || finalSequence <= cut {
		t.Fatalf("tail sequence=%d cut=%d err=%v", finalSequence, cut, err)
	}
	finalLeaseSequence, err := firstLeases.AppliedSequence(ctx)
	if err != nil || finalLeaseSequence <= leaseCut {
		t.Fatalf("tail writerlease sequence=%d cut=%d err=%v", finalLeaseSequence, leaseCut, err)
	}
	waitPlacementParticipantAuthority(t, ctx, firstAuthority, finalSequence)
	waitPlacementParticipantDomain(t, ctx, firstAuthority, writerlease.Domain, finalLeaseSequence)
	finalImage, err := firstParticipant.Capture(ctx, participantCut(finalSequence))
	if err != nil {
		t.Fatalf("capture final source state: %v", err)
	}
	finalLeaseState := firstLeases.SnapshotState()

	restoredPath := filepath.Join(directory, "restored", "placement.db")
	localIdentity := "clusterstore/v1:" + restoredPath
	restored := installParticipantSnapshotWithSource(t, top, restoredPath, image.Payload, sourceIdentity, localIdentity, cut)
	defer restored.Close()
	if got := restored.StorageIdentity(); got != localIdentity {
		t.Fatalf("restored local identity=%q want %q", got, localIdentity)
	}
	restoredParticipant, err := NewSnapshotParticipant(SnapshotParticipantConfig{
		Store: restored, StorageIdentity: localIdentity, SourceStorageIdentity: sourceIdentity, Limits: participantLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	cutCapture, err := restoredParticipant.Capture(ctx, participantCut(cut))
	if err != nil || bytes.Equal(cutCapture, image.Payload) ||
		snapshotLogicalFingerprintImage(t, cutCapture) != snapshotLogicalFingerprintImage(t, image.Payload) {
		t.Fatalf("restored pre-tail capture differs logically or retained source bytes: err=%v", err)
	}
	cutDomain := authority.SnapshotDomain{Version: authority.SnapshotDomainVersion, Domain: SnapshotDomain, Applied: cut, Payload: image.Payload}
	if err = restoredParticipant.Restore(ctx, cutDomain); err != nil {
		t.Fatalf("exact-cut production candidate rejected: %v", err)
	}
	if err = restoredParticipant.Restore(ctx, cutDomain); err != nil {
		t.Fatalf("repeated exact-cut restore: %v", err)
	}
	if err = firstAuthority.Close(); err != nil {
		t.Fatal(err)
	}
	if err = first.Close(); err != nil {
		t.Fatal(err)
	}

	secondAuthority, secondLeases := startPlacementParticipantAuthority(t, ctx, directory, restored, restoredParticipant, false)
	defer secondAuthority.Close()
	status := waitPlacementParticipantAuthority(t, ctx, secondAuthority, finalSequence)
	waitPlacementParticipantDomain(t, ctx, secondAuthority, writerlease.Domain, finalLeaseSequence)
	if status.DomainApplied[SnapshotDomain] != finalSequence || status.DomainApplied[writerlease.Domain] != finalLeaseSequence {
		t.Fatalf("final authority watermarks=%+v want placement=%d writerlease=%d", status.DomainApplied, finalSequence, finalLeaseSequence)
	}
	if sequence, err := restored.AppliedSequence(ctx); err != nil || sequence != finalSequence {
		t.Fatalf("restored store watermark=%d want %d err=%v", sequence, finalSequence, err)
	}
	if got := readObject(t, restored, "tail/object"); !bytes.Equal(got, tail) {
		t.Fatal("committed tail was not replayed into the restored store")
	}
	if got := restored.StorageIdentity(); got != localIdentity {
		t.Fatalf("post-tail local identity=%q want %q", got, localIdentity)
	}
	wantLeaseJSON, err := json.Marshal(finalLeaseState)
	if err != nil {
		t.Fatal(err)
	}
	gotLeaseJSON, err := json.Marshal(secondLeases.SnapshotState())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotLeaseJSON, wantLeaseJSON) {
		t.Fatalf("restored writerlease state differs after snapshot and tail: got=%s want=%s", gotLeaseJSON, wantLeaseJSON)
	}
	before := snapshotFileDigest(t, restoredPath)
	if captured, err := restoredParticipant.Capture(ctx, participantCut(finalSequence)); err != nil ||
		snapshotLogicalFingerprintImage(t, captured) != snapshotLogicalFingerprintImage(t, finalImage) {
		t.Fatalf("replayed store differs logically from source state: err=%v", err)
	}
	if err := secondLeases.Validate(ctx, preLease); err != nil {
		t.Fatalf("pre-cut lease was not restored: %v", err)
	}
	if err := secondLeases.Validate(ctx, tailLease); err != nil {
		t.Fatalf("tail lease was not replayed: %v", err)
	}
	if after := snapshotFileDigest(t, restoredPath); after != before {
		t.Fatal("post-tail capture changed the restored database bytes")
	}
}
