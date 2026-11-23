package fuse

import (
	"context"
	"fmt"
	"reflect"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

// remoteDirectoryAccess exercises the remote adapter policy against a real
// local core without claiming to test network or kernel FUSE behavior.
type remoteDirectoryAccess struct {
	core.Access
	ttl time.Duration
}

func (remoteDirectoryAccess) IsRemote() bool                    { return true }
func (a remoteDirectoryAccess) MetadataCacheTTL() time.Duration { return a.ttl }

type changingRemoteDirectoryAccess struct {
	remoteDirectoryAccess
	afterRead func() error
}

func (a *changingRemoteDirectoryAccess) ReadDirectory(ctx context.Context, parent uint64, cursor string, limit int) ([]meta.Entry, error) {
	entries, err := a.Access.ReadDirectory(ctx, parent, cursor, limit)
	if err != nil || a.afterRead == nil {
		return entries, err
	}
	change := a.afterRead
	a.afterRead = nil
	if err := change(); err != nil {
		return nil, err
	}
	return entries, nil
}

type failingRemoteDirectoryAccess struct {
	remoteDirectoryAccess
	fail bool
}

func (a *failingRemoteDirectoryAccess) ReadDirectory(ctx context.Context, parent uint64, cursor string, limit int) ([]meta.Entry, error) {
	if a.fail {
		a.fail = false
		return nil, syscall.EIO
	}
	return a.Access.ReadDirectory(ctx, parent, cursor, limit)
}

// Unlike the current files.Client, a custom remote Access may expose the
// optional names-only provider. Exercise both it and the ordinary fallback.
type remoteDirectoryNamesAccess struct {
	remoteDirectoryAccess
	reads int
}

func (a *remoteDirectoryNamesAccess) ReadDirectoryNames(ctx context.Context, parent uint64, cursor string, limit int) ([]meta.DirectoryItem, error) {
	a.reads++
	return a.Access.(core.DirectoryNamesProvider).ReadDirectoryNames(ctx, parent, cursor, limit)
}

func TestRemoteDirectoryRefreshRetryReplayAndModeSwitch(t *testing.T) {
	root, raw := metadataFixture(t, option.WithDirectoryPageSize(8))
	storage := fixtureStorage(root)
	for _, name := range []string{"f0", "f1", "f2", "f3", "f4"} {
		if _, err := storage.Create(context.Background(), 1, name, meta.KindFile, 0o600, 0, 0); err != nil {
			t.Fatal(err)
		}
	}
	access := &failingRemoteDirectoryAccess{remoteDirectoryAccess: remoteDirectoryAccess{Access: storage}}
	root.FS = access
	header := gofuse.InHeader{NodeId: 1}
	var opened gofuse.OpenOut
	if status := raw.OpenDir(nil, &gofuse.OpenIn{InHeader: header}, &opened); !status.Ok() {
		t.Fatal(status)
	}
	defer raw.ReleaseDir(&gofuse.ReleaseIn{InHeader: header, Fh: opened.Fh})
	read := func(offset uint64, plus bool, size int, wantStatus gofuse.Status, want ...string) {
		t.Helper()
		input := gofuse.ReadIn{InHeader: header, Fh: opened.Fh, Offset: offset}
		output := gofuse.NewDirEntryList(make([]byte, size), offset)
		var entries []gofuse.DirEntry
		var err error
		if plus {
			if status := raw.ReadDirPlus(nil, &input, output); status != wantStatus {
				t.Fatalf("plus offset=%d status=%v want=%v", offset, status, wantStatus)
			}
			var attrs []gofuse.EntryOut
			entries, attrs, err = gofuse.ParseDirLookupEntries(output.Bytes())
			for _, attr := range attrs {
				if attr != (gofuse.EntryOut{}) {
					t.Fatalf("remote plus registered attributes: %+v", attr)
				}
			}
		} else {
			if status := raw.ReadDir(nil, &input, output); status != wantStatus {
				t.Fatalf("plain offset=%d status=%v want=%v", offset, status, wantStatus)
			}
			entries, err = gofuse.ParseDirEntries(output.Bytes())
		}
		if err != nil {
			t.Fatal(err)
		}
		names := make([]string, 0, len(entries))
		for i, entry := range entries {
			if entry.Off != offset+uint64(i)+1 {
				t.Fatalf("offset=%d nonsequential cookie: %+v", offset, entry)
			}
			names = append(names, entry.Name)
		}
		if !reflect.DeepEqual(names, want) && !(len(names) == 0 && len(want) == 0) {
			t.Fatalf("offset=%d plus=%t size=%d names=%v want=%v", offset, plus, size, names, want)
		}
	}
	read(2, true, 160, gofuse.OK, "f0")
	access.fail = true
	read(3, true, 160, gofuse.EIO)
	read(3, true, 160, gofuse.OK, "f1")
	read(2, false, 32, gofuse.OK, "f0")
	read(3, true, 160, gofuse.OK, "f1")
	read(4, true, 159, gofuse.OK)
	read(4, true, 160, gofuse.OK, "f2")
	read(5, false, 32, gofuse.OK, "f3")
	read(5, false, 32, gofuse.OK, "f3")
	read(0, true, 160, gofuse.OK, ".")
	read(2, true, 160, gofuse.OK, "f0")
	for _, name := range []string{"f0", "f1", "f2", "f3", "f4"} {
		if root.GetChild(name) != nil {
			t.Fatalf("remote readdir registered child %q", name)
		}
	}
}

// The authority may change after a page was fetched and before its FUSE
// reply. Even a freshly fetched page must not register stale remote inodes or
// attributes in the kernel; an ordinary lookup must resolve the current name.
func TestRemoteReadDirPlusDoesNotRegisterLatePage(t *testing.T) {
	for _, ttl := range []time.Duration{0, 30 * time.Second} {
		t.Run(ttl.String(), func(t *testing.T) {
			root, raw := metadataFixture(t, option.WithDirectoryPageSize(8))
			storage := fixtureStorage(root)
			ctx := context.Background()
			old, err := storage.Create(ctx, 1, "f0", meta.KindFile, 0o600, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			var replacement meta.Entry
			access := &changingRemoteDirectoryAccess{
				remoteDirectoryAccess: remoteDirectoryAccess{Access: storage, ttl: ttl},
				afterRead: func() error {
					if err := storage.Unlink(ctx, 1, "f0", meta.UnlinkNonDirectory); err != nil {
						return err
					}
					var err error
					replacement, err = storage.Create(ctx, 1, "f0", meta.KindFile, 0o640, 0, 0)
					return err
				},
			}
			root.FS, root.attrTTL = access, ttl
			header := gofuse.InHeader{NodeId: 1}
			var opened gofuse.OpenOut
			if status := raw.OpenDir(nil, &gofuse.OpenIn{InHeader: header}, &opened); !status.Ok() {
				t.Fatal(status)
			}
			defer raw.ReleaseDir(&gofuse.ReleaseIn{InHeader: header, Fh: opened.Fh})
			output := gofuse.NewDirEntryList(make([]byte, 160), 2)
			if status := raw.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: header, Fh: opened.Fh, Offset: 2}, output); !status.Ok() {
				t.Fatal(status)
			}
			entries, attrs, err := gofuse.ParseDirLookupEntries(output.Bytes())
			if err != nil || len(entries) != 1 || len(attrs) != 1 {
				t.Fatalf("entries=%v attrs=%v err=%v", entries, attrs, err)
			}
			if entries[0].Name != "f0" || entries[0].Ino != old.Inode || replacement.Inode == old.Inode {
				t.Fatalf("mutation was not between page fetch and reply: entry=%+v old=%+v replacement=%+v", entries[0], old, replacement)
			}
			if attrs[0] != (gofuse.EntryOut{}) || root.GetChild("f0") != nil {
				t.Fatalf("late remote page registered an inode or attributes: entry=%+v attrs=%+v", entries[0], attrs[0])
			}
			var current gofuse.EntryOut
			if status := raw.Lookup(nil, &header, "f0", &current); !status.Ok() {
				t.Fatal(status)
			}
			defer raw.Forget(current.NodeId, 1)
			if current.Ino != replacement.Inode || current.Mode&0o7777 != 0o640 {
				t.Fatalf("ordinary lookup did not resolve replacement: %+v want inode=%d", current, replacement.Inode)
			}
		})
	}
}

func TestRemoteReadDirPlusRefreshesRetainedPage(t *testing.T) {
	for _, ttl := range []time.Duration{0, 30 * time.Second} {
		for _, change := range []string{"setattr", "unlink", "replace"} {
			t.Run(fmt.Sprintf("ttl=%s/%s", ttl, change), func(t *testing.T) {
				root, raw := metadataFixture(t, option.WithDirectoryPageSize(8))
				storage := fixtureStorage(root)
				ctx := context.Background()
				for _, name := range []string{"f0", "f1", "f2"} {
					if _, err := storage.Create(ctx, 1, name, meta.KindFile, 0o600, 0, 0); err != nil {
						t.Fatal(err)
					}
				}
				original, err := storage.Lookup(ctx, 1, "f1")
				if err != nil {
					t.Fatal(err)
				}
				root.FS = remoteDirectoryAccess{Access: storage, ttl: ttl}
				root.attrTTL = ttl
				header := gofuse.InHeader{NodeId: 1}
				var opened gofuse.OpenOut
				if status := raw.OpenDir(nil, &gofuse.OpenIn{InHeader: header}, &opened); !status.Ok() {
					t.Fatal(status)
				}
				defer raw.ReleaseDir(&gofuse.ReleaseIn{InHeader: header, Fh: opened.Fh})
				read := func(offset uint64) (gofuse.DirEntry, gofuse.EntryOut) {
					t.Helper()
					output := gofuse.NewDirEntryList(make([]byte, 160), offset)
					input := gofuse.ReadIn{InHeader: header, Fh: opened.Fh, Offset: offset}
					if status := raw.ReadDirPlus(nil, &input, output); !status.Ok() {
						t.Fatal(status)
					}
					entries, attrs, err := gofuse.ParseDirLookupEntries(output.Bytes())
					if err != nil || len(entries) != 1 || len(attrs) != 1 {
						t.Fatalf("entries=%v attrs=%v err=%v", entries, attrs, err)
					}
					return entries[0], attrs[0]
				}
				first, firstAttr := read(2)
				if first.Name != "f0" || first.Off != 3 || firstAttr != (gofuse.EntryOut{}) {
					t.Fatalf("unexpected first entry: %+v %+v", first, firstAttr)
				}
				wantInode, wantName, wantMode := original.Inode, "f1", uint32(0o640)
				switch change {
				case "setattr":
					if _, err := storage.SetAttr(ctx, original.Inode, core.AttrUpdate{Mode: &wantMode}); err != nil {
						t.Fatal(err)
					}
				case "unlink", "replace":
					if err := storage.Unlink(ctx, 1, "f1", meta.UnlinkNonDirectory); err != nil {
						t.Fatal(err)
					}
					if change == "replace" {
						replacement, err := storage.Create(ctx, 1, "f1", meta.KindFile, wantMode, 0, 0)
						if err != nil {
							t.Fatal(err)
						}
						wantInode = replacement.Inode
					} else {
						next, err := storage.Lookup(ctx, 1, "f2")
						if err != nil {
							t.Fatal(err)
						}
						wantInode, wantName, wantMode = next.Inode, "f2", 0o600
					}
				}
				entry, attrs := read(first.Off)
				if entry.Name != wantName || entry.Ino != wantInode || attrs != (gofuse.EntryOut{}) {
					t.Fatalf("retained page crossed remote request: got %+v %+v, want name=%s inode=%d and no plus inode", entry, attrs, wantName, wantInode)
				}
				var current gofuse.EntryOut
				if status := raw.Lookup(nil, &header, wantName, &current); !status.Ok() {
					t.Fatal(status)
				}
				defer raw.Forget(current.NodeId, 1)
				if current.Ino != wantInode || current.Mode&0o7777 != wantMode {
					t.Fatalf("lookup after refreshed page: %+v, want inode=%d mode=%o", current, wantInode, wantMode)
				}
			})
		}
	}
}

// These exercise the raw READDIR adapter against a local core marked remote;
// they do not claim to cover kernel buffering or an actual remote session.
func TestRemotePlainReadDirRefreshesRetainedPage(t *testing.T) {
	for _, namesProvider := range []bool{false, true} {
		for _, change := range []string{"unlink", "replace", "rename", "insert-after", "insert-before"} {
			t.Run(fmt.Sprintf("names_provider=%t/%s", namesProvider, change), func(t *testing.T) {
				root, raw := metadataFixture(t, option.WithDirectoryPageSize(8))
				storage := fixtureStorage(root)
				ctx := context.Background()
				original := make(map[string]meta.Entry)
				for _, name := range []string{"f0", "f1", "f2"} {
					entry, err := storage.Create(ctx, 1, name, meta.KindFile, 0o600, 0, 0)
					if err != nil {
						t.Fatal(err)
					}
					original[name] = entry
				}
				remote := remoteDirectoryAccess{Access: storage}
				root.FS = remote
				var names *remoteDirectoryNamesAccess
				if namesProvider {
					names = &remoteDirectoryNamesAccess{remoteDirectoryAccess: remote}
					root.FS = names
				}
				header := gofuse.InHeader{NodeId: 1}
				var opened gofuse.OpenOut
				if status := raw.OpenDir(nil, &gofuse.OpenIn{InHeader: header}, &opened); !status.Ok() {
					t.Fatal(status)
				}
				defer raw.ReleaseDir(&gofuse.ReleaseIn{InHeader: header, Fh: opened.Fh})
				read := func(offset uint64) gofuse.DirEntry {
					t.Helper()
					output := gofuse.NewDirEntryList(make([]byte, 32), offset)
					input := gofuse.ReadIn{InHeader: header, Fh: opened.Fh, Offset: offset}
					if status := raw.ReadDir(nil, &input, output); !status.Ok() {
						t.Fatal(status)
					}
					entries, err := gofuse.ParseDirEntries(output.Bytes())
					if err != nil || len(entries) != 1 {
						t.Fatalf("entries=%v err=%v", entries, err)
					}
					return entries[0]
				}
				first := read(2)
				if first.Name != "f0" || first.Ino != original["f0"].Inode || first.Off != 3 {
					t.Fatalf("unexpected first entry: %+v", first)
				}
				readsAfterFirst := 0
				if names != nil {
					readsAfterFirst = names.reads
				}
				wantName, wantInode := "f1", original["f1"].Inode
				switch change {
				case "unlink", "replace":
					if err := storage.Unlink(ctx, 1, "f1", meta.UnlinkNonDirectory); err != nil {
						t.Fatal(err)
					}
					if change == "unlink" {
						wantName, wantInode = "f2", original["f2"].Inode
					} else {
						replacement, err := storage.Create(ctx, 1, "f1", meta.KindFile, 0o600, 0, 0)
						if err != nil {
							t.Fatal(err)
						}
						if replacement.Inode == original["f1"].Inode {
							t.Fatal("replacement unexpectedly reused the old inode")
						}
						wantInode = replacement.Inode
					}
				case "rename":
					if err := storage.RenameEntry(ctx, 1, "f1", 1, "f15"); err != nil {
						t.Fatal(err)
					}
					wantName = "f15"
				case "insert-after":
					entry, err := storage.Create(ctx, 1, "f00", meta.KindFile, 0o600, 0, 0)
					if err != nil {
						t.Fatal(err)
					}
					wantName, wantInode = "f00", entry.Inode
				case "insert-before":
					if _, err := storage.Create(ctx, 1, "e", meta.KindFile, 0o600, 0, 0); err != nil {
						t.Fatal(err)
					}
				}
				next := read(first.Off)
				if next.Name != wantName || next.Ino != wantInode || next.Off != 4 {
					t.Fatalf("read after %s: got %+v, want name=%q inode=%d off=4", change, next, wantName, wantInode)
				}
				if names != nil && (readsAfterFirst == 0 || names.reads <= readsAfterFirst) {
					t.Fatalf("names-only provider was not called again: first=%d now=%d", readsAfterFirst, names.reads)
				}
			})
		}
	}
}

func TestRemotePlainReadDirReplayAfterMutation(t *testing.T) {
	root, raw := metadataFixture(t, option.WithDirectoryPageSize(8))
	storage := fixtureStorage(root)
	ctx := context.Background()
	for _, name := range []string{"f0", "f1", "f2"} {
		if _, err := storage.Create(ctx, 1, name, meta.KindFile, 0o600, 0, 0); err != nil {
			t.Fatal(err)
		}
	}
	root.FS = remoteDirectoryAccess{Access: storage}
	header := gofuse.InHeader{NodeId: 1}
	var opened gofuse.OpenOut
	if status := raw.OpenDir(nil, &gofuse.OpenIn{InHeader: header}, &opened); !status.Ok() {
		t.Fatal(status)
	}
	defer raw.ReleaseDir(&gofuse.ReleaseIn{InHeader: header, Fh: opened.Fh})
	read := func(offset uint64, size int, want ...string) {
		t.Helper()
		output := gofuse.NewDirEntryList(make([]byte, size), offset)
		input := gofuse.ReadIn{InHeader: header, Fh: opened.Fh, Offset: offset}
		if status := raw.ReadDir(nil, &input, output); !status.Ok() {
			t.Fatal(status)
		}
		entries, err := gofuse.ParseDirEntries(output.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		names := make([]string, 0, len(entries))
		for i, entry := range entries {
			if entry.Off != offset+uint64(i)+1 {
				t.Fatalf("offset=%d unexpected cookie: %+v", offset, entry)
			}
			names = append(names, entry.Name)
		}
		if !reflect.DeepEqual(names, want) {
			t.Fatalf("offset=%d names=%v want=%v", offset, names, want)
		}
	}
	read(2, 64, "f0", "f1")
	if err := storage.RenameEntry(ctx, 1, "f1", 1, "f15"); err != nil {
		t.Fatal(err)
	}
	// Model a kernel that consumed only f0 from the preceding wire reply.
	read(3, 32, "f15")
	read(3, 32, "f15")
	read(4, 32, "f2")
}

func TestRemotePlainReadDirEOFRequiresRewind(t *testing.T) {
	root, raw := metadataFixture(t, option.WithDirectoryPageSize(8))
	storage := fixtureStorage(root)
	ctx := context.Background()
	for _, name := range []string{"f0", "f1"} {
		if _, err := storage.Create(ctx, 1, name, meta.KindFile, 0o600, 0, 0); err != nil {
			t.Fatal(err)
		}
	}
	root.FS = remoteDirectoryAccess{Access: storage}
	header := gofuse.InHeader{NodeId: 1}
	var opened gofuse.OpenOut
	if status := raw.OpenDir(nil, &gofuse.OpenIn{InHeader: header}, &opened); !status.Ok() {
		t.Fatal(status)
	}
	defer raw.ReleaseDir(&gofuse.ReleaseIn{InHeader: header, Fh: opened.Fh})
	read := func(offset uint64, want ...string) {
		t.Helper()
		output := gofuse.NewDirEntryList(make([]byte, 4096), offset)
		input := gofuse.ReadIn{InHeader: header, Fh: opened.Fh, Offset: offset}
		if status := raw.ReadDir(nil, &input, output); !status.Ok() {
			t.Fatal(status)
		}
		entries, err := gofuse.ParseDirEntries(output.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			names = append(names, entry.Name)
		}
		if !reflect.DeepEqual(names, want) && !(len(names) == 0 && len(want) == 0) {
			t.Fatalf("offset=%d names=%v want=%v", offset, names, want)
		}
	}
	read(2, "f0", "f1")
	if _, err := storage.Create(ctx, 1, "f2", meta.KindFile, 0o600, 0, 0); err != nil {
		t.Fatal(err)
	}
	read(4)
	read(0, ".", "..", "f0", "f1", "f2")
}
