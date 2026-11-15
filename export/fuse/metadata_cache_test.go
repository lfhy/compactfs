package fuse

import (
	"context"
	"fmt"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestDirectoryCachePolicyPreservesExplicitDisable(t *testing.T) {
	for _, test := range []struct {
		name    string
		options gofuse.MountOptions
		auto    bool
		want    bool
	}{
		{"default-attributes", gofuse.MountOptions{}, false, false},
		{"adaptive", gofuse.MountOptions{}, true, true},
		{"no-plus", gofuse.MountOptions{DisableReadDirPlus: true}, true, false},
		{"disabled-capability", gofuse.MountOptions{DisabledCapabilities: gofuse.CAP_READDIRPLUS}, true, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			applyDirectoryCachePolicy(&test.options, test.auto)
			if got := test.options.ExtraCapabilities&gofuse.CAP_READDIRPLUS_AUTO != 0; got != test.want {
				t.Fatalf("AUTO=%t want %t", got, test.want)
			}
		})
	}
}

type countedDirectoryNames struct {
	core.Access
	names, attrs, lookups int
	fail                  bool
}

func (c *countedDirectoryNames) Lookup(ctx context.Context, parent uint64, name string) (meta.Entry, error) {
	c.lookups++
	return c.Access.Lookup(ctx, parent, name)
}

func (c *countedDirectoryNames) ReadDirectoryNames(ctx context.Context, parent uint64, cursor string, limit int) ([]meta.DirectoryItem, error) {
	c.names++
	if c.fail {
		c.fail = false
		return nil, syscall.EIO
	}
	return c.Access.(core.DirectoryNamesProvider).ReadDirectoryNames(ctx, parent, cursor, limit)
}

func TestReadDirPlusUsesAttributePage(t *testing.T) {
	root, raw := metadataFixture(t, option.WithDirectoryPageSize(8))
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if _, err := root.FS.Create(ctx, 1, fmt.Sprintf("f%d", i), meta.KindFile, 0o600, 0, 0); err != nil {
			t.Fatal(err)
		}
	}
	counts := &countedDirectoryNames{Access: root.FS}
	root.FS = counts
	open := gofuse.OpenOut{}
	if status := raw.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: 1}}, &open); !status.Ok() {
		t.Fatal(status)
	}
	defer raw.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: 1}, Fh: open.Fh})
	list := gofuse.NewDirEntryList(make([]byte, 8192), 0)
	if status := raw.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: 1}, Fh: open.Fh}, list); !status.Ok() {
		t.Fatal(status)
	}
	entries, attrs, err := gofuse.ParseDirLookupEntries(list.Bytes())
	if err != nil || len(entries) != 5 || len(attrs) != 5 {
		t.Fatalf("entries=%d attrs=%d err=%v", len(entries), len(attrs), err)
	}
	if counts.attrs != 1 || counts.lookups != 0 {
		t.Fatalf("attribute page calls: readDirectory=%d lookup=%d", counts.attrs, counts.lookups)
	}
	// A second READDIRPLUS over the same parent must credit another lookup
	// reference without replacing the already linked child.  Returning both
	// references through one FORGET is the bridge contract this fast path must
	// preserve.
	second := gofuse.NewDirEntryList(make([]byte, 8192), 0)
	if status := raw.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: 1}, Fh: open.Fh}, second); !status.Ok() {
		t.Fatal(status)
	}
	entries2, attrs2, err := gofuse.ParseDirLookupEntries(second.Bytes())
	if err != nil || len(entries2) != len(entries) || len(attrs2) != len(attrs) {
		t.Fatalf("second entries=%d attrs=%d err=%v", len(entries2), len(attrs2), err)
	}
	for i := range entries {
		if entries2[i].Name != entries[i].Name || attrs2[i].NodeId != attrs[i].NodeId {
			t.Fatalf("second READDIRPLUS replaced entry %d: first=%+v/%+v second=%+v/%+v", i, entries[i], attrs[i], entries2[i], attrs2[i])
		}
		if attrs[i].NodeId != 0 && attrs[i].NodeId != 1 {
			raw.Forget(attrs[i].NodeId, 2)
		}
	}
	if root.GetChild("f0") != nil || root.GetChild("f1") != nil || root.GetChild("f2") != nil {
		t.Fatal("READDIRPLUS FORGET did not release both lookup references")
	}
}

func (c *countedDirectoryNames) ReadDirectory(ctx context.Context, parent uint64, cursor string, limit int) ([]meta.Entry, error) {
	c.attrs++
	return c.Access.ReadDirectory(ctx, parent, cursor, limit)
}

func TestDirectoryNamesRetryAndModeSwitchPreserveCursor(t *testing.T) {
	root, _ := metadataFixture(t, option.WithDirectoryPageSize(2))
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		if _, err := root.FS.Create(ctx, 1, fmt.Sprintf("f%d", i), meta.KindFile, 0o600, 0, 0); err != nil {
			t.Fatal(err)
		}
	}
	counts := &countedDirectoryNames{Access: root.FS}
	h := directoryHandle{node: &Node{FS: counts, Entry: root.Entry}}
	h.setNamesOnly(true)
	next := func(want string) {
		t.Helper()
		entry, errno := h.Readdirent(ctx)
		if errno != 0 || entry == nil || entry.Name != want {
			t.Fatalf("got %+v errno=%v want %s", entry, errno, want)
		}
	}
	for _, name := range []string{".", "..", "f0", "f1"} {
		next(name)
	}
	counts.fail = true
	before := h.offset
	if _, errno := h.Readdirent(ctx); errno != syscall.EIO || h.offset != before {
		t.Fatalf("failed page advanced offset=%d errno=%v", h.offset, errno)
	}
	next("f2")
	h.setNamesOnly(false)
	next("f3")
	h.setNamesOnly(true)
	next("f4")
	if entry, errno := h.Readdirent(ctx); entry != nil || errno != 0 {
		t.Fatalf("EOF %+v %v", entry, errno)
	}
	if counts.names < 3 || counts.attrs < 1 {
		t.Fatalf("names=%d attrs=%d", counts.names, counts.attrs)
	}
	if errno := h.Seekdir(ctx, 0); errno != 0 {
		t.Fatal(errno)
	}
	for _, name := range []string{".", "..", "f0", "f1", "f2", "f3", "f4"} {
		next(name)
	}
	if entry, errno := h.Readdirent(ctx); entry != nil || errno != 0 {
		t.Fatalf("rewind EOF %+v %v", entry, errno)
	}
	h.Releasedir(ctx, 0)
	if h.names != nil || h.page != nil {
		t.Fatal("release retained directory page")
	}
}

func TestLookupReusesAdapterWithFreshAttributes(t *testing.T) {
	root, raw := metadataFixture(t)
	storage := fixtureStorage(root)
	ctx := context.Background()
	entry, err := storage.Create(ctx, 1, "file", meta.KindFile, 0o600, 12, 34)
	if err != nil {
		t.Fatal(err)
	}
	header := gofuse.InHeader{NodeId: 1}
	var first gofuse.EntryOut
	if status := raw.Lookup(nil, &header, "file", &first); !status.Ok() {
		t.Fatal(status)
	}
	adapter := root.GetChild("file")
	mode := uint32(0o640)
	if _, err := storage.SetAttr(ctx, entry.Inode, core.AttrUpdate{Mode: &mode}); err != nil {
		t.Fatal(err)
	}
	var next gofuse.EntryOut
	child, errno := root.Lookup(ctx, "file", &next)
	if errno != 0 || child != adapter || next.Mode&0o7777 != mode {
		t.Fatalf("reused=%t mode=%o errno=%v", child == adapter, next.Mode, errno)
	}
	// Adapter reuse must not create a persistent inode or a hidden lookup ref.
	raw.Forget(first.NodeId, 1)
	if root.GetChild("file") != nil {
		t.Fatal("FORGET retained cached adapter")
	}
	if status := raw.Lookup(nil, &header, "file", &next); !status.Ok() || next.Ino != entry.Inode {
		t.Fatalf("lookup after FORGET: %v %+v", status, next)
	}
	raw.Forget(next.NodeId, 1)
}

func TestLookupDoesNotReuseReplacedName(t *testing.T) {
	root, raw := metadataFixture(t)
	storage := fixtureStorage(root)
	ctx := context.Background()
	old, err := storage.Create(ctx, 1, "name", meta.KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	var out gofuse.EntryOut
	if status := raw.Lookup(nil, &gofuse.InHeader{NodeId: 1}, "name", &out); !status.Ok() {
		t.Fatal(status)
	}
	previous := root.GetChild("name")
	if err := storage.Unlink(ctx, 1, "name", meta.UnlinkAny); err != nil {
		t.Fatal(err)
	}
	next, err := storage.Create(ctx, 1, "name", meta.KindDirectory, 0o700, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	child, errno := root.Lookup(ctx, "name", &out)
	if errno != 0 || child == previous || out.Ino == old.Inode || out.Ino != next.Inode || out.Mode&syscall.S_IFMT != syscall.S_IFDIR {
		t.Fatalf("replacement reused old adapter: inode=%d errno=%v", out.Ino, errno)
	}
}
