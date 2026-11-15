package fuse

import (
	"context"
	"reflect"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestCreateOwnershipMasksAndSetgid(t *testing.T) {
	root, raw := metadataFixture(t)
	var err error
	root.permissions, err = newPermissions(Options{Umask: 0o002, Fmask: 0o111, Dmask: 0o020})
	if err != nil {
		t.Fatal(err)
	}
	header := gofuse.InHeader{NodeId: 1, Caller: gofuse.Caller{Owner: gofuse.Owner{Uid: 1234, Gid: 2345}}}
	file := gofuse.CreateOut{}
	if status := raw.Create(nil, &gofuse.CreateIn{InHeader: header, Mode: 0o777}, "file", &file); !status.Ok() {
		t.Fatal(status)
	}
	defer raw.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: file.NodeId}, Fh: file.Fh})
	if file.Uid != 1234 || file.Gid != 2345 || file.Mode&0o7777 != 0o664 {
		t.Fatalf("creator and masks: %+v", file.Attr)
	}
	stored, err := fixtureStorage(root).Namespace().Get(file.Ino)
	if err != nil || stored.UID != 1234 || stored.GID != 2345 || stored.Mode != 0o664 {
		t.Fatal("persisted creator", stored, err)
	}
	if _, err := fixtureStorage(root).Namespace().Modify(context.Background(), 1, func(e *meta.Entry) error {
		e.Mode, e.GID = 0o2777, 3456
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	dir := gofuse.EntryOut{}
	if status := raw.Mkdir(nil, &gofuse.MkdirIn{InHeader: header, Mode: 0o777}, "group", &dir); !status.Ok() {
		t.Fatal(status)
	}
	if dir.Uid != 1234 || dir.Gid != 3456 || dir.Mode&0o7777 != 0o2755 {
		t.Fatalf("setgid inheritance: %+v", dir.Attr)
	}
	header.NodeId = dir.NodeId
	child := gofuse.CreateOut{}
	if status := raw.Create(nil, &gofuse.CreateIn{InHeader: header, Mode: 0o666}, "child", &child); !status.Ok() {
		t.Fatal(status)
	}
	defer raw.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: child.NodeId}, Fh: child.Fh})
	if child.Gid != 3456 || child.Mode&syscall.S_ISGID != 0 {
		t.Fatalf("file setgid inheritance: %+v", child.Attr)
	}
}

func TestPermissionRepliesAndChown(t *testing.T) {
	for _, forced := range []bool{false, true} {
		t.Run(map[bool]string{false: "stored", true: "fixed"}[forced], func(t *testing.T) {
			root, raw := metadataFixture(t)
			uid, gid := uint32(4000), uint32(5000)
			if forced {
				root.permissions, _ = newPermissions(Options{UID: &uid, GID: &gid, Umask: 0o027})
				// Policies copy the IDs: subsequent caller mutations must not affect a mount.
				uid, gid = 0, 0
			}
			entry, err := fixtureStorage(root).Namespace().Create(context.Background(), 1, "file", meta.KindFile, 0o777, 12, 34)
			if err != nil {
				t.Fatal(err)
			}
			out := gofuse.EntryOut{}
			if status := raw.Lookup(nil, &gofuse.InHeader{NodeId: 1}, "file", &out); !status.Ok() {
				t.Fatal(status)
			}
			wantUID, wantGID, wantMode := uint32(12), uint32(34), uint32(0o777)
			if forced {
				wantUID, wantGID, wantMode = 4000, 5000, 0o750
			}
			if out.Uid != wantUID || out.Gid != wantGID || out.Mode&0o7777 != wantMode {
				t.Fatalf("lookup: %+v", out.Attr)
			}
			// READDIRPLUS must report the same effective ownership/mode as Lookup.
			open := gofuse.OpenOut{}
			if status := raw.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: 1}}, &open); !status.Ok() {
				t.Fatal(status)
			}
			list := gofuse.NewDirEntryList(make([]byte, 4096), 0)
			status := raw.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: 1}, Fh: open.Fh}, list)
			_, attrs, parseErr := gofuse.ParseDirLookupEntries(list.Bytes())
			raw.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: 1}, Fh: open.Fh})
			if !status.Ok() || parseErr != nil || len(attrs) != 3 || attrs[0] != (gofuse.EntryOut{}) || attrs[1] != (gofuse.EntryOut{}) || attrs[2].Uid != wantUID || attrs[2].Gid != wantGID || attrs[2].Mode&0o7777 != wantMode {
				t.Fatalf("readdirplus: %+v %v %v", attrs, status, parseErr)
			}
			in := gofuse.SetAttrIn{}
			in.NodeId, in.Valid, in.Mode = out.NodeId, gofuse.FATTR_MODE, 0
			attr := gofuse.AttrOut{}
			if status := raw.SetAttr(nil, &in, &attr); !status.Ok() || attr.Mode&0o7777 != 0 {
				t.Fatalf("chmod 000 widened: %+v %v", attr, status)
			}
			if status := raw.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}}, &attr); !status.Ok() || attr.Mode&0o7777 != 0 {
				t.Fatalf("getattr widened chmod 000: %+v %v", attr, status)
			}
			in.Valid, in.Uid, in.Gid = gofuse.FATTR_UID|gofuse.FATTR_GID, 56, 78
			status = raw.SetAttr(nil, &in, &attr)
			if forced {
				if status != gofuse.EPERM {
					t.Fatalf("fixed owner chown: %v", status)
				}
			} else if !status.Ok() || attr.Uid != 56 || attr.Gid != 78 {
				t.Fatalf("chown: %+v %v", attr, status)
			}
			stored, err := fixtureStorage(root).Namespace().Get(entry.Inode)
			if err != nil || stored.Mode != 0 || (forced && (stored.UID != 12 || stored.GID != 34)) {
				t.Fatal("mount view changed underlying owner", stored, err)
			}
		})
	}
}

func TestPermissionsValidateAndAllowRootOwner(t *testing.T) {
	zero, reserved := uint32(0), ^uint32(0)
	p, err := newPermissions(Options{UID: &zero, GID: &zero})
	if err != nil || !p.fixUID || !p.fixGID || p.attr(meta.Entry{UID: 12, GID: 34}).UID != 0 {
		t.Fatal("explicit root ownership", p, err)
	}
	for _, opts := range []Options{{Umask: 0o1000}, {Fmask: 0o1000}, {Dmask: 0o1000}, {UID: &reserved}, {GID: &reserved}} {
		if _, err := newPermissions(opts); err == nil {
			t.Fatalf("invalid policy accepted: %+v", opts)
		}
	}
}

func TestPermissionsAttrInPlaceMatchesValueView(t *testing.T) {
	entries := []meta.Entry{
		{Inode: 7, Kind: meta.KindFile, Mode: 0o6777, UID: 12, GID: 34},
		{Inode: 8, Kind: meta.KindDirectory, Mode: 0o2777, UID: 56, GID: 78},
		{Inode: 9, Kind: meta.KindSymlink, Mode: 0o600, UID: 90, GID: 12},
	}
	policies := []permissions{
		{},
		{fmask: 0o027, dmask: 0o077},
		{uid: 4000, gid: 5000, fixUID: true, fixGID: true},
	}
	for pi, policy := range policies {
		for ei, entry := range entries {
			want := policy.attr(entry)
			got := entry
			policy.attrInPlace(&got)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("policy %d entry %d: got %+v, want %+v", pi, ei, got, want)
			}
		}
	}
}
