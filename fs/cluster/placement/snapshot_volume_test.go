package placement

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
	bolt "go.etcd.io/bbolt"
)

func TestSnapshotRejectsBrokenDataVolumeReferencesAndAccounting(t *testing.T) {
	ctx := context.Background()
	top := newTopology(t, 3)
	image := filepath.Join(t.TempDir(), "source.db")
	index, err := Open(Config{Path: image, Nodes: top.Members, Client: top.client, DataVolumeSlots: 1})
	if err != nil {
		t.Fatal(err)
	}
	var record Record
	for _, ns := range []string{"a", "b"} {
		view, _ := index.Scope(ns)
		for _, value := range []string{"first", "second"} {
			payload := []byte(ns + value)
			key, _ := chunk.Key(chunk.Hash(payload))
			if err = view.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
				t.Fatal(err)
			}
			if ns == "a" {
				record, err = view.Lookup(ctx, key)
				if err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if err = index.Close(); err != nil {
		t.Fatal(err)
	}
	if info, err := CheckSnapshot(ctx, image, SnapshotLimits{}); err != nil || info.Records != 4 {
		t.Fatalf("valid snapshot=%+v err=%v", info, err)
	}
	original, err := os.ReadFile(image)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"missing", "foreign namespace", "objects", "bytes", "duplicate membership", "volume key", "old format"} {
		t.Run(mode, func(t *testing.T) {
			broken := filepath.Join(t.TempDir(), "broken.db")
			if err := os.WriteFile(broken, original, 0600); err != nil {
				t.Fatal(err)
			}
			db, err := bolt.Open(broken, 0600, nil)
			if err != nil {
				t.Fatal(err)
			}
			err = db.Update(func(tx *bolt.Tx) error {
				if mode == "old format" {
					return tx.Bucket(formatBucket).Put([]byte("version"), []byte("compactfs-clusterstore-v1"))
				}
				if mode == "missing" {
					return tx.Bucket(volumesBucket).Delete([]byte(record.DataVolumeID))
				}
				if mode == "duplicate membership" {
					key, _ := chunk.Key(record.Descriptor.RawHash)
					key, _ = ScopedKey("a", key)
					encoded, err := json.Marshal(record)
					if err != nil {
						return err
					}
					return tx.Bucket(objectsBucket).Put([]byte(key), encoded)
				}
				v, err := volumeInTx(tx, record.DataVolumeID)
				if err != nil {
					return err
				}
				switch mode {
				case "foreign namespace":
					v.NamespaceID = "b"
				case "objects":
					v.Objects++
				case "bytes":
					v.EncodedBytes++
				case "volume key":
					v.ID = chunk.Hash([]byte("wrong volume identity"))
				}
				encoded, err := json.Marshal(v)
				if err != nil {
					return err
				}
				return tx.Bucket(volumesBucket).Put([]byte(record.DataVolumeID), encoded)
			})
			err = errors.Join(err, db.Close())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := CheckSnapshot(ctx, broken, SnapshotLimits{}); err == nil {
				t.Fatal("broken data-volume image accepted")
			}
		})
	}
	if after, err := os.ReadFile(image); err != nil || !bytes.Equal(original, after) {
		t.Fatal("snapshot checks modified the source image", err)
	}
}

func scopeVolumeBytes(t *testing.T, index *Store, namespace string) map[string][]byte {
	t.Helper()
	result := make(map[string][]byte)
	if err := index.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(volumesBucket).ForEach(func(key, value []byte) error {
			var volume DataVolume
			if err := json.Unmarshal(value, &volume); err != nil {
				return err
			}
			if volume.NamespaceID == namespace {
				result[string(key)] = bytes.Clone(value)
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestNamespaceReplacementRestoresVolumeLayoutAndPreservesOtherScope(t *testing.T) {
	ctx := context.Background()
	top := newTopology(t, 3)
	image := filepath.Join(t.TempDir(), "current.db")
	index := top.Open(t, image)
	keys := make(map[string]string)
	for _, ns := range []string{"a", "b"} {
		view, _ := index.Scope(ns)
		payload := []byte(ns + " shared group reference")
		keys[ns], _ = chunk.Key(chunk.Hash(payload))
		if err := view.Put(ctx, keys[ns], bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatal(err)
		}
	}
	a, _ := index.Scope("a")
	record, err := a.Lookup(ctx, keys["a"])
	if err != nil {
		t.Fatal(err)
	}
	before, err := a.ResolveVolume(ctx, record.DataVolumeID)
	if err != nil {
		t.Fatal(err)
	}
	other := scopeVolumeBytes(t, index, "b")
	if err = index.Close(); err != nil {
		t.Fatal(err)
	}
	selected := filepath.Join(t.TempDir(), "selected.db")
	if err = ExportNamespaceSnapshot(ctx, image, "a", selected, SnapshotLimits{}); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(selected, 0600, &bolt.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	err = db.View(func(tx *bolt.Tx) error {
		volumes, err := snapshotVolumes(ctx, tx, 100)
		if err != nil {
			return err
		}
		if len(volumes) != 1 || volumes[record.DataVolumeID].NamespaceID != "a" {
			return errors.New("selected image omitted the referenced volume or included foreign layout")
		}
		return nil
	})
	if err = errors.Join(err, db.Close()); err != nil {
		t.Fatal(err)
	}
	index = top.Open(t, image)
	newer := cloneVolume(before)
	newer.Epoch++
	newer.Sealed = true
	mutation, _ := json.Marshal(indexMutation{Version: 1, Volume: &newer, VolumeExpected: volumeFingerprint(before)})
	if err = index.Apply(ctx, 0, mutation); err != nil {
		t.Fatal(err)
	}
	if err = index.Close(); err != nil {
		t.Fatal(err)
	}
	payloads, err := NamespaceReplacementMutations(ctx, image, selected, "a", SnapshotLimits{}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	mergedPath := filepath.Join(t.TempDir(), "merged.db")
	data, err := os.ReadFile(image)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(mergedPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	merged := top.Open(t, mergedPath)
	defer merged.Close()
	for i, payload := range payloads {
		if err = merged.Apply(ctx, uint64(i+1), payload); err != nil {
			t.Fatal(err)
		}
	}
	view, _ := merged.Scope("a")
	got, err := view.ResolveVolume(ctx, before.ID)
	if err != nil || !reflect.DeepEqual(got, before) {
		t.Fatalf("selected layout not restored: %+v/%+v err=%v", got, before, err)
	}
	if !reflect.DeepEqual(scopeVolumeBytes(t, merged, "b"), other) {
		t.Fatal("replacement changed another namespace's volume bytes")
	}
	if got := readObject(t, view, keys["a"]); string(got) != "a shared group reference" {
		t.Fatal("restored group could not read its object")
	}
	if err = merged.WalkRecords(ctx, func(string, Record) error { return nil }); err != nil {
		t.Fatal("restored layout accounting differs", err)
	}
}
