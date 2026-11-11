package fuse

import (
	"context"
	"reflect"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestRawDirectoryDotCookiesAndModeSwitch(t *testing.T) {
	root, raw := metadataFixture(t, option.WithDirectoryPageSize(1))
	for _, name := range []string{".!", "...", "a"} {
		if _, err := root.FS.Create(context.Background(), 1, name, meta.KindFile, 0644, 0, 0); err != nil {
			t.Fatal(err)
		}
	}
	header := gofuse.InHeader{NodeId: 1}
	open := gofuse.OpenOut{}
	if status := raw.OpenDir(nil, &gofuse.OpenIn{InHeader: header}, &open); !status.Ok() {
		t.Fatal(status)
	}
	defer raw.ReleaseDir(&gofuse.ReleaseIn{InHeader: header, Fh: open.Fh})
	read := func(off uint64, plus bool, size int, want ...string) {
		t.Helper()
		input := gofuse.ReadIn{InHeader: header, Fh: open.Fh, Offset: off}
		output := gofuse.NewDirEntryList(make([]byte, size), off)
		var entries []gofuse.DirEntry
		var attrs []gofuse.EntryOut
		var err error
		if plus {
			if status := raw.ReadDirPlus(nil, &input, output); !status.Ok() {
				t.Fatal(status)
			}
			entries, attrs, err = gofuse.ParseDirLookupEntries(output.Bytes())
		} else {
			if status := raw.ReadDir(nil, &input, output); !status.Ok() {
				t.Fatal(status)
			}
			entries, err = gofuse.ParseDirEntries(output.Bytes())
		}
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for i, entry := range entries {
			names = append(names, entry.Name)
			if entry.Off != off+uint64(i)+1 {
				t.Fatalf("nonsequential cookie at offset %d: %+v", off, entry)
			}
			if entry.Name == "." || entry.Name == ".." {
				if entry.Ino != 1 || entry.Mode&syscall.S_IFMT != syscall.S_IFDIR {
					t.Fatalf("root dot: %+v", entry)
				}
				if plus && attrs[i] != (gofuse.EntryOut{}) {
					t.Fatalf("dot acquired a lookup reference: %+v", attrs[i])
				}
			} else if plus && (attrs[i].NodeId == 0 || attrs[i].Ino != entry.Ino) {
				t.Fatalf("real entry lost lookup attributes: %+v %+v", entry, attrs[i])
			}
		}
		if !reflect.DeepEqual(names, want) {
			t.Fatalf("offset=%d plus=%t size=%d: got %v want %v", off, plus, size, names, want)
		}
	}
	// A dot name must never become the database cursor: ".!" sorts before "..".
	read(0, false, 4096, ".", "..", ".!", "...", "a")
	read(1, true, 160, "..")
	read(2, false, 32, ".!")
	read(1, false, 32, "..")
	read(2, true, 160, ".!")
	read(3, false, 32, "...")
	read(0, true, 160, ".")
	// Rewinding a rejected virtual entry cannot decrement page position below zero.
	read(0, false, 31)
	read(1, false, 31)
	read(0, true, 159)
	read(1, true, 159)
	read(2, true, 159)
	read(0, true, 4096, ".", "..", ".!", "...", "a")
	read(5, true, 160)
	if root.GetChild(".") != nil || root.GetChild("..") != nil {
		t.Fatal("virtual entries appeared in the inode tree")
	}
	if got := fixtureStorage(root).StatsSnapshot().FuseMetadata.LookupRequests; got != 0 {
		t.Fatalf("internal lookup counted as independent request: %d", got)
	}
}

func TestDirectoryDotParentFollowsRename(t *testing.T) {
	root, _ := metadataFixture(t)
	ctx := context.Background()
	left, err := root.FS.Create(ctx, 1, "left", meta.KindDirectory, 0755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	right, err := root.FS.Create(ctx, 1, "right", meta.KindDirectory, 0755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	child, err := root.FS.Create(ctx, left.Inode, "child", meta.KindDirectory, 0755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	node := &Node{FS: root.FS, Entry: child}
	opened, _, status := node.OpendirHandle(ctx, 0)
	if status != 0 {
		t.Fatal(status)
	}
	handle := opened.(*directoryHandle)
	entry, status := handle.Readdirent(ctx)
	if status != 0 || entry.Name != "." || entry.Ino != child.Inode || entry.Off != 1 {
		t.Fatalf("dot: %+v %v", entry, status)
	}
	if err := root.FS.RenameEntry(ctx, left.Inode, "child", right.Inode, "moved"); err != nil {
		t.Fatal(err)
	}
	for _, offset := range []uint64{1, 0, 2, 1} {
		if status := handle.Seekdir(ctx, offset); status != 0 {
			t.Fatal(status)
		}
		entry, status = handle.Readdirent(ctx)
		switch offset {
		case 0:
			if status != 0 || entry.Name != "." || entry.Ino != child.Inode {
				t.Fatalf("rewound dot: %+v %v", entry, status)
			}
		case 1:
			if status != 0 || entry.Name != ".." || entry.Ino != right.Inode || entry.Off != 2 {
				t.Fatalf("moved dotdot: %+v %v", entry, status)
			}
		case 2:
			if status != 0 || entry != nil {
				t.Fatalf("empty child after dots: %+v %v", entry, status)
			}
		}
	}
	handle.Releasedir(ctx, 0)
}
