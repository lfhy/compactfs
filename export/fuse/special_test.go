package fuse

import (
	"context"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestMknodTypesPermissionsAndRemoval(t *testing.T) {
	root, raw := metadataFixture(t)
	root.permissions, _ = newPermissions(Options{Umask: 0o007})
	if _, err := fixtureStorage(root).Namespace().Modify(context.Background(), 1, func(e *meta.Entry) error {
		e.Mode, e.GID = 0o2777, 3456
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	header := gofuse.InHeader{NodeId: 1, Caller: gofuse.Caller{Owner: gofuse.Owner{Uid: 1234, Gid: 2345}}}
	cases := []struct {
		name string
		mode uint32
		kind meta.Kind
		rdev uint32
	}{{"socket", syscall.S_IFSOCK, meta.KindSocket, 0}, {"fifo", syscall.S_IFIFO, meta.KindFIFO, 0}, {"regular", syscall.S_IFREG, meta.KindFile, 0}, {"char", syscall.S_IFCHR, meta.KindCharDevice, 0x103}, {"block", syscall.S_IFBLK, meta.KindBlockDevice, 0x77b}}
	entries := make(map[string]gofuse.EntryOut)
	for _, tc := range cases {
		out := gofuse.EntryOut{}
		if status := raw.Mknod(nil, &gofuse.MknodIn{InHeader: header, Mode: tc.mode | 0o666, Rdev: tc.rdev}, tc.name, &out); !status.Ok() {
			t.Fatalf("mknod %s: %v", tc.name, status)
		}
		entries[tc.name] = out
		if out.Mode != tc.mode|0o660 || out.Uid != 1234 || out.Gid != 3456 || out.Size != 0 || out.Blocks != 0 || out.Rdev != tc.rdev {
			t.Fatalf("%s attributes: %+v", tc.name, out.Attr)
		}
		stored, err := fixtureStorage(root).Namespace().Get(out.Ino)
		if err != nil || stored.Kind != tc.kind || stored.Mode != 0o660 || len(stored.Chunks) != 0 || stored.Rdev != tc.rdev {
			t.Fatalf("%s metadata: %+v, %v", tc.name, stored, err)
		}
		if status := raw.Mknod(nil, &gofuse.MknodIn{InHeader: header, Mode: tc.mode | 0o666, Rdev: tc.rdev}, tc.name, &gofuse.EntryOut{}); status != gofuse.Status(syscall.EEXIST) {
			t.Fatalf("duplicate %s: %v", tc.name, status)
		}
		open := gofuse.OpenOut{}
		status := raw.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}}, &open)
		if tc.kind == meta.KindFile {
			if !status.Ok() {
				t.Fatal(status)
			}
			raw.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}, Fh: open.Fh})
		} else if status != gofuse.EINVAL {
			t.Fatalf("special data open %s: %v", tc.name, status)
		}
	}
	open := gofuse.OpenOut{}
	if status := raw.OpenDir(nil, &gofuse.OpenIn{InHeader: header}, &open); !status.Ok() {
		t.Fatal(status)
	}
	list := gofuse.NewDirEntryList(make([]byte, 4096), 0)
	status := raw.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: header, Fh: open.Fh}, list)
	raw.ReleaseDir(&gofuse.ReleaseIn{InHeader: header, Fh: open.Fh})
	dirs, attrs, err := gofuse.ParseDirLookupEntries(list.Bytes())
	if !status.Ok() || err != nil || len(dirs) != len(cases)+2 {
		t.Fatalf("readdirplus: %v, %v, %v", dirs, status, err)
	}
	for i, dir := range dirs {
		if dir.Name == "." || dir.Name == ".." {
			if attrs[i] != (gofuse.EntryOut{}) {
				t.Fatalf("dot acquired lookup attributes: %s %+v", dir.Name, attrs[i])
			}
			continue
		}
		want := entries[dir.Name]
		if attrs[i].Mode != want.Mode || attrs[i].Ino != want.Ino || dir.Mode&syscall.S_IFMT != want.Mode&syscall.S_IFMT {
			t.Fatalf("readdirplus %s: %+v, %+v", dir.Name, dir, attrs[i])
		}
	}
	for _, tc := range cases {
		if tc.kind != meta.KindFile {
			if status := raw.Rmdir(nil, &header, tc.name); status != gofuse.ENOTDIR {
				t.Fatalf("special rmdir %s: %v", tc.name, status)
			}
		}
		if status := raw.Unlink(nil, &header, tc.name); !status.Ok() {
			t.Fatalf("unlink %s: %v", tc.name, status)
		}
		if status := raw.Lookup(nil, &header, tc.name, &gofuse.EntryOut{}); status != gofuse.ENOENT {
			t.Fatalf("lookup after unlink %s: %v", tc.name, status)
		}
	}
}

func TestMknodUnsupportedTypeAndCancellation(t *testing.T) {
	root, raw := metadataFixture(t)
	for _, mode := range []uint32{syscall.S_IFDIR, syscall.S_IFLNK, 0150000} {
		status := raw.Mknod(nil, &gofuse.MknodIn{InHeader: gofuse.InHeader{NodeId: 1}, Mode: mode | 0o600, Rdev: 1}, "unsupported", &gofuse.EntryOut{})
		if status != gofuse.Status(syscall.EOPNOTSUPP) {
			t.Fatalf("unsupported type %o: %v", mode, status)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, status := root.Mknod(ctx, "cancelled", syscall.S_IFSOCK|0o600, 0, &gofuse.EntryOut{}); status != syscall.EINTR {
		t.Fatalf("cancelled mknod: %v", status)
	}
	entries, err := root.FS.ReadDirectory(context.Background(), 1, "", 10)
	if err != nil || len(entries) != 0 {
		t.Fatalf("failed mknod published entries: %+v, %v", entries, err)
	}
}
