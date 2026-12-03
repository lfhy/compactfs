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

// These tests exercise the native consumer with explicit proof values. They do
// not mint Authority's private startup context: that owner boundary is tested
// by Authority, and the ordinary Restore entry remains closed without it.
func placementStartupReplayFixture(t *testing.T, fixture snapshotInstallFixture, crossIdentity bool) (*SnapshotParticipant, authority.SnapshotDomain, authority.SnapshotStartupReplayProof) {
	t.Helper()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "placement.db")
	local := fixture.expect.StorageIdentity
	if crossIdentity {
		local = "clusterstore/v1:" + path
	}
	store := installParticipantSnapshotWithSource(t, fixture.top, path, fixture.image, fixture.expect.StorageIdentity, local, fixture.expect.AppliedSequence)
	t.Cleanup(func() {
		if store != nil {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	participant, err := NewSnapshotParticipant(SnapshotParticipantConfig{
		Store: store, StorageIdentity: local, SourceStorageIdentity: fixture.expect.StorageIdentity, Limits: participantLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	image := authority.SnapshotDomain{Version: authority.SnapshotDomainVersion, Domain: SnapshotDomain, Applied: fixture.expect.AppliedSequence, Payload: fixture.image}
	if err = participant.Restore(ctx, image); err != nil {
		t.Fatal(err)
	}
	key, err := ScopedKey(fixture.namespace, fixture.key)
	if err != nil {
		t.Fatal(err)
	}
	remove, err := json.Marshal(indexMutation{Version: 1, Delete: true, Key: key, Identity: fixture.expect.StorageIdentity})
	if err != nil {
		t.Fatal(err)
	}
	initialize, err := json.Marshal(indexMutation{Version: 1, Init: true, Identity: fixture.expect.StorageIdentity})
	if err != nil {
		t.Fatal(err)
	}
	proof := authority.SnapshotStartupReplayProof{Version: 1, Applied: image.Applied + 6, Entries: []authority.Entry{
		{Sequence: image.Applied + 2, Domain: SnapshotDomain, Decision: "commit", Payload: remove},
		{Sequence: image.Applied + 6, Domain: SnapshotDomain, Decision: "commit", Payload: initialize},
	}}
	for _, entry := range proof.Entries {
		if err = store.Apply(ctx, entry.Sequence, entry.Payload); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	store = nil
	// A fresh Store has no process-local identity pin or restore history.
	store = fixture.top.Open(t, path)
	participant, err = NewSnapshotParticipant(SnapshotParticipantConfig{
		Store: store, StorageIdentity: local, SourceStorageIdentity: fixture.expect.StorageIdentity, Limits: participantLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return participant, image, proof
}

func checkPlacementStartupReplay(ctx context.Context, participant *SnapshotParticipant, image authority.SnapshotDomain, current uint64, proof authority.SnapshotStartupReplayProof) error {
	if err := participant.store.beginOperation(ctx); err != nil {
		return err
	}
	defer participant.store.endOperation()
	if err := participant.store.lockApply(ctx); err != nil {
		return err
	}
	defer participant.store.unlockApply()
	return participant.restoreStartupReplay(ctx, image, current, proof)
}

func TestPlacementSnapshotStartupReplayReconstructsCompleteColdState(t *testing.T) {
	fixture := newSnapshotInstallFixture(t)
	for _, crossIdentity := range []bool{false, true} {
		name := "same-identity"
		if crossIdentity {
			name = "cross-identity"
		}
		t.Run(name, func(t *testing.T) {
			participant, image, proof := placementStartupReplayFixture(t, fixture, crossIdentity)
			before := snapshotFileDigest(t, participant.store.cfg.Path)
			for attempt := 0; attempt < 2; attempt++ {
				if err := checkPlacementStartupReplay(context.Background(), participant, image, proof.Applied, proof); err != nil {
					t.Fatalf("cold native reconstruction attempt %d: %v", attempt, err)
				}
			}
			if after := snapshotFileDigest(t, participant.store.cfg.Path); after != before {
				t.Fatal("startup verification changed the active database bytes")
			}
			if err := participant.Restore(context.Background(), image); !errors.Is(err, ErrSnapshotAhead) {
				t.Fatalf("ordinary Restore accepted ahead state without owner context: %v", err)
			}
			if marker, err := participant.store.AppliedSequence(context.Background()); err != nil || marker != proof.Applied {
				t.Fatalf("startup verification changed native marker: %d %v", marker, err)
			}
		})
	}
}

func TestPlacementSnapshotStartupReplayRejectsIncompleteProofAndChangedContent(t *testing.T) {
	fixture := newSnapshotInstallFixture(t)
	for _, name := range []string{"version", "wrong-target", "missing-tail", "wrong-domain", "abort", "out-of-order", "wrong-payload", "same-marker-record", "same-marker-volume", "extra-bucket", "limit", "canceled"} {
		t.Run(name, func(t *testing.T) {
			participant, image, proof := placementStartupReplayFixture(t, fixture, false)
			current := proof.Applied
			ctx := context.Background()
			switch name {
			case "version":
				proof.Version++
			case "wrong-target":
				proof.Applied++
			case "missing-tail":
				proof.Entries = proof.Entries[1:]
			case "wrong-domain":
				proof.Entries[0].Domain = "namespace"
			case "abort":
				proof.Entries[0].Decision = "abort"
			case "out-of-order":
				proof.Entries[0], proof.Entries[1] = proof.Entries[1], proof.Entries[0]
			case "wrong-payload":
				proof.Entries[0].Payload = proof.Entries[1].Payload
			case "same-marker-record":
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
			case "extra-bucket":
				if err := participant.store.db.Update(func(tx *bolt.Tx) error {
					_, err := tx.CreateBucket([]byte("unproven-extra"))
					return err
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
			before := snapshotFileDigest(t, participant.store.cfg.Path)
			if err := checkPlacementStartupReplay(ctx, participant, image, current, proof); err == nil {
				t.Fatal("unproven native state was accepted")
			}
			if after := snapshotFileDigest(t, participant.store.cfg.Path); after != before {
				t.Fatal("rejected startup verification changed the active database bytes")
			}
		})
	}
}

func TestPlacementSnapshotStartupReplayReleasesOwnedScratch(t *testing.T) {
	fixture := newSnapshotInstallFixture(t)
	participant, image, proof := placementStartupReplayFixture(t, fixture, false)
	// TMPDIR stays beneath the test's already isolated root and makes every
	// reconstruction artifact observable without inspecting unrelated data.
	scratch := t.TempDir()
	t.Setenv("TMPDIR", scratch)
	if err := checkPlacementStartupReplay(context.Background(), participant, image, proof.Applied, proof); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(scratch)
	if err != nil || len(entries) != 0 {
		t.Fatalf("successful reconstruction retained scratch entries=%v err=%v", entries, err)
	}
	proof.Entries[0].Payload = proof.Entries[1].Payload
	if err := checkPlacementStartupReplay(context.Background(), participant, image, proof.Applied, proof); err == nil {
		t.Fatal("wrong reconstruction was accepted")
	}
	entries, err = os.ReadDir(scratch)
	if err != nil || len(entries) != 0 {
		t.Fatalf("rejected reconstruction retained scratch entries=%v err=%v", entries, err)
	}
}
