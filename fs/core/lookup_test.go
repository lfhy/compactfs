package core

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestLookupIncludesPendingWritesAndRequestedAlias(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprintf("staged=%t", staged), func(t *testing.T) {
			ctx := context.Background()
			f := fileFixture(t, staged)
			file, err := f.CreateFile(ctx, 1, "original", 0)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close(ctx)
			dir, err := f.Create(ctx, 1, "directory", meta.KindDirectory, 0755, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.Link(ctx, file.Inode(), dir.Inode, "alias"); err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteAt(ctx, []byte("pending"), 4096); err != nil {
				t.Fatal(err)
			}
			want, err := file.Stat(ctx)
			if err != nil || want.Size != 4103 {
				t.Fatalf("pending file: %+v %v", want, err)
			}
			for _, dentry := range []struct {
				parent uint64
				name   string
			}{{1, "original"}, {dir.Inode, "alias"}} {
				got, err := f.Lookup(ctx, dentry.parent, dentry.name)
				if err != nil || got.Inode != file.Inode() || got.Parent != dentry.parent || got.Name != dentry.name || got.Size != want.Size || !got.ModTime.Equal(want.ModTime) || got.Nlink != 2 || got.Chunks != nil {
					t.Fatalf("lookup %d/%s: %+v want size=%d mtime=%s err=%v", dentry.parent, dentry.name, got, want.Size, want.ModTime, err)
				}
			}
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			if _, err := f.Lookup(cancelled, 1, "original"); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled lookup: %v", err)
			}
			if _, err := f.Lookup(ctx, 1, "missing"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("missing lookup: %v", err)
			}
		})
	}
}

func TestLookupDoesNotCopyManifestOrCreateWriteState(t *testing.T) {
	ctx := context.Background()
	f := fileFixture(t, true)
	entry, err := f.Create(ctx, 1, "large", meta.KindFile, 0644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	const count = 65536
	entry.Size = count * int64(f.ChunkSize())
	entry.Chunks = make([]chunk.Ref, count)
	if err := f.namespace.Update(ctx, entry); err != nil {
		t.Fatal(err)
	}
	var got meta.Entry
	allocs := testing.AllocsPerRun(100, func() { got, err = f.Lookup(ctx, 1, "large") })
	if err != nil || got.Inode != entry.Inode || got.Size != entry.Size || got.Chunks != nil {
		t.Fatalf("large lookup: %+v %v", got, err)
	}
	if allocs != 0 {
		t.Fatalf("hot lookup allocated %g times", allocs)
	}
	f.stagedMu.RLock()
	states := len(f.stagedFiles)
	f.stagedMu.RUnlock()
	if states != 0 {
		t.Fatalf("lookup created %d write states", states)
	}
}
