package placement

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	bolt "go.etcd.io/bbolt"
)

func placementOnlineZeroFixture(t *testing.T, fixture snapshotInstallFixture, crossIdentity bool) (*SnapshotParticipant, authority.SnapshotDomain) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "placement.db")
	local := fixture.expect.StorageIdentity
	if crossIdentity {
		local = "clusterstore/v1:" + path
	}
	store := installParticipantSnapshotWithSource(t, fixture.top, path, fixture.image, fixture.expect.StorageIdentity, local, fixture.expect.AppliedSequence)
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	participant, err := NewSnapshotParticipant(SnapshotParticipantConfig{Store: store, StorageIdentity: local, SourceStorageIdentity: fixture.expect.StorageIdentity, Limits: participantLimits()})
	if err != nil {
		t.Fatal(err)
	}
	return participant, authority.SnapshotDomain{Version: authority.SnapshotDomainVersion, Domain: SnapshotDomain, Applied: fixture.expect.AppliedSequence, Payload: fixture.image}
}

func assertPlacementOnlineReadOnly(t *testing.T, participant *SnapshotParticipant, before string, pinned bool, identity string, scratch string) {
	t.Helper()
	if after := snapshotFileDigest(t, participant.store.cfg.Path); after != before {
		t.Fatal("online comparison changed active placement bytes")
	}
	if participant.store.identityPinned != pinned || participant.store.StorageIdentity() != identity {
		t.Fatal("online comparison changed active storage identity or pin")
	}
	entries, err := os.ReadDir(scratch)
	if err != nil || len(entries) != 0 {
		t.Fatalf("online comparison retained scratch entries=%v error=%v", entries, err)
	}
}

// Explicit callback inputs do not confer Authority provenance or authorization.
func TestPlacementSnapshotVerifyReadOnlyZeroAndCommittedTail(t *testing.T) {
	fixture := newSnapshotInstallFixture(t)
	for _, cross := range []bool{false, true} {
		for _, tail := range []bool{false, true} {
			name := map[bool]string{false: "same", true: "cross"}[cross] + map[bool]string{false: "/zero", true: "/tail"}[tail]
			t.Run(name, func(t *testing.T) {
				var participant *SnapshotParticipant
				var image authority.SnapshotDomain
				var replay authority.NativeSnapshotReplay
				if tail {
					var proof authority.SnapshotStartupReplayProof
					participant, image, proof = placementStartupReplayFixture(t, fixture, cross)
					replay = authority.NativeSnapshotReplay{Version: 1, SourceLast: image.Applied, Applied: proof.Applied, Entries: proof.Entries}
				} else {
					participant, image = placementOnlineZeroFixture(t, fixture, cross)
					replay = authority.NativeSnapshotReplay{Version: 1, SourceLast: image.Applied + 37, Applied: image.Applied}
				}
				scratch := t.TempDir()
				t.Setenv("TMPDIR", scratch)
				before, pinned, identity := snapshotFileDigest(t, participant.store.cfg.Path), participant.store.identityPinned, participant.store.StorageIdentity()
				callback := participant.Callbacks().Verify
				if callback == nil {
					t.Fatal("production participant has no online verifier")
				}
				for attempt := 0; attempt < 2; attempt++ {
					if err := callback(context.Background(), image, replay); err != nil {
						t.Fatal(err)
					}
				}
				assertPlacementOnlineReadOnly(t, participant, before, pinned, identity, scratch)
				if tail {
					if err := participant.Restore(context.Background(), image); !errors.Is(err, ErrSnapshotAhead) {
						t.Fatalf("online comparison enabled ordinary ahead Restore: %v", err)
					}
				}
			})
		}
	}
}

func TestPlacementSnapshotVerifyRejectsBoundsAndUncommittedContents(t *testing.T) {
	fixture := newSnapshotInstallFixture(t)
	for _, name := range []string{"version", "source-before-image", "entry-before-source-last", "wrong-target", "empty-tail", "wrong-domain", "abort", "out-of-order", "missing-prefix", "wrong-payload", "image-version", "image-domain", "empty-image", "same-marker-record", "same-marker-volume", "limit", "canceled"} {
		t.Run(name, func(t *testing.T) {
			participant, image, proof := placementStartupReplayFixture(t, fixture, false)
			replay := authority.NativeSnapshotReplay{Version: 1, SourceLast: image.Applied, Applied: proof.Applied, Entries: proof.Entries}
			ctx := context.Background()
			switch name {
			case "version":
				replay.Version++
			case "source-before-image":
				replay.SourceLast = image.Applied - 1
			case "entry-before-source-last":
				replay.SourceLast = replay.Entries[0].Sequence
			case "wrong-target":
				replay.Applied++
			case "empty-tail":
				replay.Entries = nil
			case "wrong-domain":
				replay.Entries[0].Domain = "namespace"
			case "abort":
				replay.Entries[0].Decision = "abort"
			case "out-of-order":
				replay.Entries[0], replay.Entries[1] = replay.Entries[1], replay.Entries[0]
			case "missing-prefix":
				replay.Entries = replay.Entries[1:]
			case "wrong-payload":
				replay.Entries[0].Payload = []byte("malformed")
			case "image-version":
				image.Version++
			case "image-domain":
				image.Domain = "namespace"
			case "empty-image":
				image.Payload = nil
			case "same-marker-record":
				// Change a retained object without advancing the marker.
				if err := participant.store.db.Update(func(tx *bolt.Tx) error {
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
				}); err != nil {
					t.Fatal(err)
				}
			case "same-marker-volume":
				if err := participant.store.db.Update(func(tx *bolt.Tx) error {
					bucket := tx.Bucket(volumesBucket)
					key, value := bucket.Cursor().First()
					var volume DataVolume
					if err := json.Unmarshal(value, &volume); err != nil {
						return err
					}
					volume.Epoch++
					encoded, err := json.Marshal(volume)
					if err != nil {
						return err
					}
					return bucket.Put(key, encoded)
				}); err != nil {
					t.Fatal(err)
				}
			case "limit":
				participant.limits.MaxRecords = 1
			case "canceled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			scratch := t.TempDir()
			t.Setenv("TMPDIR", scratch)
			before, pinned, identity := snapshotFileDigest(t, participant.store.cfg.Path), participant.store.identityPinned, participant.store.StorageIdentity()
			if err := participant.Verify(ctx, image, replay); err == nil {
				t.Fatal("invalid native comparison accepted")
			}
			assertPlacementOnlineReadOnly(t, participant, before, pinned, identity, scratch)
		})
	}
}

func TestPlacementSnapshotVerifyZeroDeltaStillChecksContents(t *testing.T) {
	fixture := newSnapshotInstallFixture(t)
	participant, image := placementOnlineZeroFixture(t, fixture, false)
	if err := participant.store.db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("uncommitted-extra-bucket"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	scratch := t.TempDir()
	t.Setenv("TMPDIR", scratch)
	before, pinned, identity := snapshotFileDigest(t, participant.store.cfg.Path), participant.store.identityPinned, participant.store.StorageIdentity()
	if err := participant.Verify(context.Background(), image, authority.NativeSnapshotReplay{Version: 1, SourceLast: image.Applied, Applied: image.Applied}); err == nil {
		t.Fatal("zero delta skipped full native comparison")
	}
	assertPlacementOnlineReadOnly(t, participant, before, pinned, identity, scratch)
}
