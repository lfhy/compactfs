package fuse

import (
	"context"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestRenameSpecialFlagsDoNotReplaceEntries(t *testing.T) {
	root, _ := metadataFixture(t)
	ctx := context.Background()
	source, err := root.FS.Create(ctx, 1, "source", meta.KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	target, err := root.FS.Create(ctx, 1, "target", meta.KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, flags := range []uint32{3, 4, 1 << 31} {
		if status := root.Rename(ctx, "source", root, "target", flags); status != syscall.EINVAL {
			t.Fatalf("rename flags=%d: %v", flags, status)
		}
		for name, want := range map[string]uint64{"source": source.Inode, "target": target.Inode} {
			entry, err := root.FS.Lookup(ctx, 1, name)
			if err != nil || entry.Inode != want {
				t.Fatalf("unsupported rename changed %s: %+v, %v", name, entry, err)
			}
		}
	}
	other, _ := metadataFixture(t)
	if _, status := other.Link(ctx, root, "foreign", &gofuse.EntryOut{}); status != syscall.EXDEV {
		t.Fatalf("cross-volume link: %v", status)
	}
}
