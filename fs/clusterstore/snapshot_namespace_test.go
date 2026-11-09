package clusterstore

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
)

func TestSelectedPlacementImageAndReplacementPreserveOtherNamespaces(t *testing.T) {
	ctx := context.Background()
	top := newTopology(t, 3)
	path := filepath.Join(t.TempDir(), "index.db")
	index := top.Open(t, path)
	data := []byte("shared immutable bytes")
	key, _ := chunk.Key(chunk.Hash(data))
	for _, id := range []string{"", "a", "aa"} {
		scope, err := index.Scope(id)
		if err != nil {
			t.Fatal(err)
		}
		if err = scope.Put(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
			t.Fatal(err)
		}
	}
	if err := index.Close(); err != nil {
		t.Fatal(err)
	}
	selected := filepath.Join(t.TempDir(), "selected.db")
	if err := ExportNamespaceSnapshot(ctx, path, "a", selected, SnapshotLimits{}); err != nil {
		t.Fatal(err)
	}
	count := 0
	if err := WalkSnapshotRecords(ctx, selected, SnapshotLimits{}, func(key string, r Record) error {
		if r.Descriptor.NamespaceID != "a" {
			t.Fatal("foreign namespace exported")
		}
		count++
		return nil
	}); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	if err := ExportNamespaceSnapshot(ctx, path, "a", selected, SnapshotLimits{}); err == nil {
		t.Fatal("existing image overwritten")
	}
	// An added current object in another scope must survive target replacement.
	index = top.Open(t, path)
	scope, _ := index.Scope("aa")
	newData := []byte("newer other tenant")
	newKey, _ := chunk.Key(chunk.Hash(newData))
	if err := scope.Put(ctx, newKey, bytes.NewReader(newData), int64(len(newData))); err != nil {
		t.Fatal(err)
	}
	index.Close()
	payloads, err := NamespaceReplacementMutations(ctx, path, selected, "a", SnapshotLimits{}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = NamespaceReplacementMutations(ctx, path, selected, "a", SnapshotLimits{}, 1); err == nil {
		t.Fatal("mutation byte limit ignored")
	}
	mergedPath := filepath.Join(t.TempDir(), "merged.db")
	image, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(mergedPath, image, 0600); err != nil {
		t.Fatal(err)
	}
	merged := top.Open(t, mergedPath)
	for n, payload := range payloads {
		if err = merged.Apply(ctx, uint64(n+1), payload); err != nil {
			t.Fatal(err)
		}
	}
	other, _ := merged.Scope("aa")
	if got := readObject(t, other, newKey); !bytes.Equal(got, newData) {
		t.Fatal("another namespace rolled back")
	}
}
