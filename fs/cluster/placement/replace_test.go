package placement

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

func TestReplaceRepresentationPreservesOldReferenceUntilNamespaceCAS(t *testing.T) {
	top := newTopology(t, 3)
	store := openVolumeStore(t, top, 16, 2)
	view, err := store.Scope("replace")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	raw := bytes.Repeat([]byte("raw-first replacement payload "), 256)
	hash := chunk.Hash(raw)
	key, err := chunk.Key(hash)
	if err != nil {
		t.Fatal(err)
	}
	if err := view.PutChunk(ctx, chunk.Ref{Hash: hash, RawSize: int64(len(raw)), StoredSize: int64(len(raw)), Codec: "raw"}, bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
	var initialPuts int64
	for _, node := range top.nodes {
		initialPuts += node.puts.Load()
	}
	old, err := view.Lookup(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if old.Descriptor.Codec != "raw" {
		t.Fatalf("initial codec=%q", old.Descriptor.Codec)
	}
	gzipCodec, err := chunk.CPUCodec("gzip")
	if err != nil {
		t.Fatal(err)
	}
	var encoded bytes.Buffer
	stats, err := gzipCodec.Encode(ctx, raw, &encoded)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Name != "gzip" || encoded.Len() >= len(raw) {
		t.Fatalf("test payload was not compacted: stats=%+v encoded=%d raw=%d", stats, encoded.Len(), len(raw))
	}
	descriptor, err := clusterdata.NewScopedDescriptor(view.NamespaceID(), hash, int64(len(raw)), "gzip", encoded.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	next, err := view.ReplaceRepresentation(ctx, key, old, descriptor, bytes.NewReader(encoded.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if next.Descriptor.Codec != "gzip" || next.Reference() == old.Reference() {
		t.Fatalf("replacement=%+v old=%+v", next, old)
	}
	var puts, transforms int64
	for _, node := range top.nodes {
		puts += node.puts.Load()
		transforms += node.transform.Load()
	}
	if puts != initialPuts || transforms != int64(Replicas) {
		t.Fatalf("replacement did not use local transforms: puts=%d initial=%d transforms=%d", puts, initialPuts, transforms)
	}
	if got := readObject(t, view, key); !bytes.Equal(got, encoded.Bytes()) {
		t.Fatal("canonical placement did not return compacted bytes")
	}
	oldRef := old.Reference()
	oldRecord, err := view.ResolveReference(ctx, oldRef)
	if err != nil {
		t.Fatal(err)
	}
	if oldRecord.Descriptor.Codec != "raw" || oldRecord.DataVolumeID != oldRef.DataVolumeID {
		t.Fatalf("old locator lost after replacement: %+v ref=%+v", oldRecord, oldRef)
	}
	// A stale worker cannot overwrite a newer canonical representation.
	if _, err := view.ReplaceRepresentation(ctx, key, old, descriptor, bytes.NewReader(encoded.Bytes())); !errors.Is(err, ErrPlacementChanged) {
		t.Fatalf("stale replacement err=%v", err)
	}
}

func TestReplaceRepresentationRejectsCorruptPayloadWithoutMutation(t *testing.T) {
	top := newTopology(t, 3)
	store, err := Open(Config{Path: filepath.Join(t.TempDir(), "placement.db"), Nodes: top.Members, Client: top.client, MaxObjectBytes: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	view, err := store.Scope("replace-corrupt")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	raw := []byte("raw payload")
	hash := chunk.Hash(raw)
	key, _ := chunk.Key(hash)
	if err := view.PutChunk(ctx, chunk.Ref{Hash: hash, RawSize: int64(len(raw)), StoredSize: int64(len(raw)), Codec: "raw"}, bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
	old, err := view.Lookup(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	bad := []byte("not the descriptor bytes")
	descriptor, err := clusterdata.NewScopedDescriptor(view.NamespaceID(), hash, int64(len(raw)), "gzip", []byte("descriptor bytes"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := view.ReplaceRepresentation(ctx, key, old, descriptor, bytes.NewReader(bad)); err == nil {
		t.Fatal("corrupt replacement unexpectedly succeeded")
	}
	current, err := view.Lookup(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if current.Reference() != old.Reference() {
		t.Fatalf("corrupt replacement changed canonical record: current=%+v old=%+v", current, old)
	}
	if got := readObject(t, view, key); !bytes.Equal(got, raw) {
		t.Fatalf("raw object changed after rejected replacement: %q", got)
	}
}

func TestReplaceRepresentationFallsBackWhenLocalTransformIsUnavailable(t *testing.T) {
	top := newTopology(t, 3)
	store := openVolumeStore(t, top, 16, 2)
	view, err := store.Scope("replace-fallback")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	raw := bytes.Repeat([]byte("raw-first fallback payload "), 256)
	hash := chunk.Hash(raw)
	key, _ := chunk.Key(hash)
	if err := view.PutChunk(ctx, chunk.Ref{Hash: hash, RawSize: int64(len(raw)), StoredSize: int64(len(raw)), Codec: "raw"}, bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
	old, err := view.Lookup(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	gzipCodec, err := chunk.CPUCodec("gzip")
	if err != nil {
		t.Fatal(err)
	}
	var encoded bytes.Buffer
	if _, err := gzipCodec.Encode(ctx, raw, &encoded); err != nil {
		t.Fatal(err)
	}
	descriptor, err := clusterdata.NewScopedDescriptor(view.NamespaceID(), hash, int64(len(raw)), "gzip", encoded.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range top.nodes {
		node.failTransform.Store(true)
	}
	var initialPuts int64
	for _, node := range top.nodes {
		initialPuts += node.puts.Load()
	}
	if _, err := view.ReplaceRepresentation(ctx, key, old, descriptor, bytes.NewReader(encoded.Bytes())); err != nil {
		t.Fatal(err)
	}
	var puts int64
	for _, node := range top.nodes {
		puts += node.puts.Load()
	}
	if puts != initialPuts+int64(Replicas) {
		t.Fatalf("fallback did not upload target to all replicas: puts=%d initial=%d", puts, initialPuts)
	}
}
