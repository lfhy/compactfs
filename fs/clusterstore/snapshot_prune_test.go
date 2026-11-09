package clusterstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	bolt "go.etcd.io/bbolt"
)

func TestSnapshotPruneMutationsDeterministicCASAndBounds(t *testing.T) {
	ctx := context.Background()
	top := newTopology(t, 3)
	image := filepath.Join(t.TempDir(), "source.db")
	index := top.Open(t, image)
	var keep []string
	for _, ns := range []string{"", "a"} {
		scope, _ := index.Scope(ns)
		for _, name := range []string{"keep", "orphan"} {
			data := []byte(ns + name)
			key, _ := chunk.Key(chunk.Hash(data))
			if err := scope.Put(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
				t.Fatal(err)
			}
			if name == "keep" {
				physical, _ := ScopedKey(ns, key)
				keep = append(keep, physical)
			}
		}
	}
	if err := index.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(image)
	if err != nil {
		t.Fatal(err)
	}
	mutations, err := SnapshotPruneMutations(ctx, image, keep, SnapshotLimits{}, 1<<20)
	if err != nil || len(mutations) != 2 {
		t.Fatalf("prune %d/%v", len(mutations), err)
	}
	again, err := SnapshotPruneMutations(ctx, image, keep, SnapshotLimits{}, 1<<20)
	if err != nil || !reflect.DeepEqual(mutations, again) {
		t.Fatal("prune plan changed for immutable source", err)
	}
	for _, bad := range []struct {
		keys []string
		max  int
	}{{keep, 1}, {append(append([]string{}, keep...), keep[0]), 1 << 20}, {[]string{"missing"}, 1 << 20}} {
		if _, err := SnapshotPruneMutations(ctx, image, bad.keys, SnapshotLimits{}, bad.max); err == nil {
			t.Fatal("invalid roots/bounds accepted")
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := SnapshotPruneMutations(canceled, image, keep, SnapshotLimits{}, 1<<20); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled plan %v", err)
	}
	mergedPath := filepath.Join(t.TempDir(), "merged.db")
	if err := os.WriteFile(mergedPath, before, 0600); err != nil {
		t.Fatal(err)
	}
	merged := top.Open(t, mergedPath)
	defer merged.Close()
	for i, m := range mutations {
		if err := merged.Apply(ctx, uint64(i+1), m); err != nil {
			t.Fatal(err)
		}
	}
	count := 0
	if err := merged.WalkRecords(ctx, func(key string, _ Record) error {
		count++
		for _, want := range keep {
			if key == want {
				return nil
			}
		}
		return errors.New("unreferenced index remained")
	}); err != nil || count != 2 {
		t.Fatalf("pruned count=%d err=%v", count, err)
	}
	changedPath := filepath.Join(t.TempDir(), "changed.db")
	if err := os.WriteFile(changedPath, before, 0600); err != nil {
		t.Fatal(err)
	}
	changed := top.Open(t, changedPath)
	defer changed.Close()
	var first indexMutation
	if err := json.Unmarshal(mutations[0], &first); err != nil {
		t.Fatal(err)
	}
	ns, key, _ := UnscopeKey(first.Key)
	scope, _ := changed.Scope(ns)
	newData := []byte("new generation owns this key")
	if err := scope.Put(ctx, key, bytes.NewReader(newData), int64(len(newData))); err != nil {
		t.Fatal(err)
	}
	if err := changed.Apply(ctx, 10, mutations[0]); !errors.Is(err, ErrPlacementChanged) {
		t.Fatalf("stale prune accepted: %v", err)
	}
	if seq, err := changed.AppliedSequence(ctx); err != nil || seq != 0 {
		t.Fatalf("stale prune advanced marker: %d/%v", seq, err)
	}
	r, err := scope.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(r)
	r.Close()
	if !bytes.Equal(got, newData) {
		t.Fatal("stale prune removed replacement bytes")
	}
	after, err := os.ReadFile(image)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("prune planning modified input", err)
	}
}

func scopeRecordBytes(t *testing.T, index *Store, namespace string) map[string][]byte {
	t.Helper()
	records := map[string][]byte{}
	if err := index.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(objectsBucket).ForEach(func(key, value []byte) error {
			id, _, err := UnscopeKey(string(key))
			if err != nil {
				return err
			}
			if id == namespace {
				records[string(key)] = bytes.Clone(value)
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return records
}

func TestReferencedNamespaceReplacementDropsOrphansAndPreservesOtherScope(t *testing.T) {
	ctx := context.Background()
	top := newTopology(t, 3)
	image := filepath.Join(t.TempDir(), "current.db")
	index := top.Open(t, image)
	var keepKey, orphanKey string
	for _, ns := range []string{"a", "b"} {
		scope, _ := index.Scope(ns)
		for _, name := range []string{"keep", "orphan"} {
			payload := []byte(ns + name)
			key, _ := chunk.Key(chunk.Hash(payload))
			if err := scope.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
				t.Fatal(err)
			}
			if ns == "a" {
				if name == "keep" {
					keepKey = key
				} else {
					orphanKey = key
				}
			}
		}
	}
	beforeRecords := scopeRecordBytes(t, index, "b")
	b, _ := index.Scope("b")
	before, err := b.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if err = index.Close(); err != nil {
		t.Fatal(err)
	}
	selected := filepath.Join(t.TempDir(), "selected.db")
	if err = ExportNamespaceSnapshot(ctx, image, "a", selected, SnapshotLimits{}); err != nil {
		t.Fatal(err)
	}
	keep, _ := ScopedKey("a", keepKey)
	payloads, err := NamespaceReferencedReplacementMutations(ctx, image, selected, "a", []string{keep}, SnapshotLimits{}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = NamespaceReferencedReplacementMutations(ctx, image, selected, "a", []string{"foreign"}, SnapshotLimits{}, 1<<20); err == nil {
		t.Fatal("foreign roots accepted")
	}
	raw, err := os.ReadFile(image)
	if err != nil {
		t.Fatal(err)
	}
	mergedPath := filepath.Join(t.TempDir(), "merged.db")
	if err = os.WriteFile(mergedPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	merged := top.Open(t, mergedPath)
	defer merged.Close()
	for i, p := range payloads {
		if err = merged.Apply(ctx, uint64(i+1), p); err != nil {
			t.Fatal(err)
		}
	}
	a, _ := merged.Scope("a")
	if _, err = a.Lookup(ctx, orphanKey); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("selected orphan restored: %v", err)
	}
	if _, err = a.Lookup(ctx, keepKey); err != nil {
		t.Fatal(err)
	}
	if afterRecords := scopeRecordBytes(t, merged, "b"); !reflect.DeepEqual(beforeRecords, afterRecords) {
		t.Fatal("other namespace placement bytes changed")
	}
	other, _ := merged.Scope("b")
	after, err := other.List(ctx, "")
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("other namespace changed: %+v/%+v %v", before, after, err)
	}
}
