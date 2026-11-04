package meta

import (
	"context"
	"errors"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
)

func TestLookupAttributesDoesNotCopyManifest(t *testing.T) {
	ctx := context.Background()
	ns, err := OpenNamespace(ctx, NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	dir, err := ns.Create(ctx, 1, "dir", KindDirectory, 0755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	file, err := ns.Create(ctx, dir.Inode, "large", KindFile, 0644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	file.Chunks = make([]chunk.Ref, 1024)
	file.Chunks[0] = chunk.Ref{Hash: "content", Codec: "raw", RawSize: 1024, StoredSize: 1024}
	if err := ns.Update(ctx, file); err != nil {
		t.Fatal(err)
	}
	for _, q := range []struct {
		parent uint64
		name   string
		inode  uint64
	}{{dir.Inode, "large", file.Inode}, {dir.Inode, ".", dir.Inode}, {dir.Inode, "..", 1}, {1, "..", 1}} {
		got, err := ns.LookupAttr(q.parent, q.name)
		if err != nil || got.Inode != q.inode || got.Chunks != nil {
			t.Fatalf("attributes %q: %+v %v", q.name, got, err)
		}
	}
	if allocs := testing.AllocsPerRun(100, func() { _, _ = ns.LookupAttr(dir.Inode, "large") }); allocs != 0 {
		t.Fatalf("attribute lookup allocated %g times", allocs)
	}
	full, err := ns.Lookup(dir.Inode, "large")
	if err != nil || len(full.Chunks) != 1024 {
		t.Fatalf("full manifest: %d %v", len(full.Chunks), err)
	}
	full.Chunks[0].Hash = "mutated"
	original, _ := ns.Get(file.Inode)
	if original.Chunks[0].Hash != "content" {
		t.Fatal("Lookup leaked mutable manifest")
	}
	if _, err := ns.LookupAttr(dir.Inode, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}

type countEntryScans struct {
	Engine
	scans int
}
type countedRead struct {
	ReadTx
	owner *countEntryScans
}

func (r countedRead) ForEach(bucket, prefix []byte, fn func([]byte, []byte) error) error {
	if string(bucket) == entriesBucket {
		r.owner.scans++
	}
	return r.ReadTx.ForEach(bucket, prefix, fn)
}
func (e *countEntryScans) View(ctx context.Context, fn func(ReadTx) error) error {
	return e.Engine.View(ctx, func(tx ReadTx) error { return fn(countedRead{tx, e}) })
}
func TestOpenNamespaceScansInodesOnce(t *testing.T) {
	ctx := context.Background()
	e := &countEntryScans{Engine: NewMemoryEngine()}
	ns, err := OpenNamespace(ctx, e)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ns.Create(ctx, 1, "kept", KindFile, 0644, 0, 0); err != nil {
		t.Fatal(err)
	}
	e.scans = 0
	reopened, err := OpenNamespace(ctx, e)
	if err != nil {
		t.Fatal(err)
	}
	if e.scans != 1 {
		t.Fatalf("startup scanned inode bucket %d times", e.scans)
	}
	if _, err := reopened.LookupAttr(1, "kept"); err != nil {
		t.Fatal(err)
	}
}
