package fuse

import (
	"context"
	"math"
	"reflect"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// Keep the original pointers, rather than copying their values: a later
// callback or reuse of the protocol input must not change an earlier update.
type setattrFieldsCaptureAccess struct {
	core.Access
	entry   meta.Entry
	updates []core.AttrUpdate
	inodes  []uint64
}

func (a *setattrFieldsCaptureAccess) SetAttr(_ context.Context, inode uint64, update core.AttrUpdate) (meta.Entry, error) {
	a.updates = append(a.updates, update)
	a.inodes = append(a.inodes, inode)
	return a.entry, nil
}

func setattrFieldsNode(a core.Access) *Node {
	return &Node{
		FS:      a,
		Entry:   meta.Entry{Inode: 17, Kind: meta.KindFile},
		attrTTL: time.Hour,
	}
}

func TestNodeSetattrFieldsOwnUpdatePointers(t *testing.T) {
	access := &setattrFieldsCaptureAccess{entry: meta.Entry{Inode: 17, Kind: meta.KindFile, Nlink: 1}}
	node := setattrFieldsNode(access)
	node.permissions.fmask = 0o027
	in := gofuse.SetAttrIn{SetAttrInCommon: gofuse.SetAttrInCommon{
		Valid: gofuse.FATTR_SIZE | gofuse.FATTR_MODE | gofuse.FATTR_UID | gofuse.FATTR_GID | gofuse.FATTR_MTIME | gofuse.FATTR_ATIME,
		Size:  23, Mode: 0o777, Mtime: 123, Mtimensec: 456, Atime: 789, Atimensec: 123,
	}}
	in.Uid, in.Gid = 1001, 1002
	out := gofuse.AttrOut{}
	if status := node.Setattr(context.Background(), nil, &in, &out); status != 0 {
		t.Fatal(status)
	}
	size1, mode1, uid1, gid1 := int64(23), uint32(0o750), uint32(1001), uint32(1002)
	mtime1, atime1 := time.Unix(123, 456), time.Unix(789, 123)
	want1 := core.AttrUpdate{Size: &size1, Mode: &mode1, UID: &uid1, GID: &gid1, ModTime: &mtime1, AccessTime: &atime1}

	// Reuse the exact same input object with different values, then clear it.
	in.Size, in.Mode, in.Uid, in.Gid = 41, 0o640, 2001, 2002
	in.Mtime, in.Mtimensec, in.Atime, in.Atimensec = 321, 654, 987, 321
	if status := node.Setattr(context.Background(), nil, &in, &out); status != 0 {
		t.Fatal(status)
	}
	size2, mode2, uid2, gid2 := int64(41), uint32(0o640), uint32(2001), uint32(2002)
	mtime2, atime2 := time.Unix(321, 654), time.Unix(987, 321)
	want2 := core.AttrUpdate{Size: &size2, Mode: &mode2, UID: &uid2, GID: &gid2, ModTime: &mtime2, AccessTime: &atime2}
	in = gofuse.SetAttrIn{}
	if status := node.Setattr(context.Background(), nil, &in, &out); status != 0 {
		t.Fatal(status)
	}
	if len(access.updates) != 3 {
		t.Fatalf("SetAttr calls = %d, want 3", len(access.updates))
	}
	for i, want := range []core.AttrUpdate{want1, want2, {}} {
		if !reflect.DeepEqual(access.updates[i], want) {
			t.Errorf("retained update %d changed: got %+v, want %+v", i, access.updates[i], want)
		}
		if access.inodes[i] != 17 {
			t.Errorf("call %d inode = %d, want 17", i, access.inodes[i])
		}
	}
	if access.updates[0].Mode == access.updates[1].Mode || access.updates[0].UID == access.updates[1].UID || access.updates[0].ModTime == access.updates[1].ModTime {
		t.Fatal("separate callbacks reused field storage")
	}
}

func TestNodeSetattrFieldsAbsentPointers(t *testing.T) {
	zero32, zero64 := uint32(0), int64(0)
	epoch := time.Unix(0, 0)
	cases := []struct {
		name  string
		valid uint32
		want  core.AttrUpdate
	}{
		{name: "none"},
		{name: "mode-zero", valid: gofuse.FATTR_MODE, want: core.AttrUpdate{Mode: &zero32}},
		{name: "UID-zero", valid: gofuse.FATTR_UID, want: core.AttrUpdate{UID: &zero32}},
		{name: "GID-zero", valid: gofuse.FATTR_GID, want: core.AttrUpdate{GID: &zero32}},
		{name: "size-zero", valid: gofuse.FATTR_SIZE, want: core.AttrUpdate{Size: &zero64}},
		{name: "mtime-epoch", valid: gofuse.FATTR_MTIME, want: core.AttrUpdate{ModTime: &epoch}},
		{name: "atime-epoch", valid: gofuse.FATTR_ATIME, want: core.AttrUpdate{AccessTime: &epoch}},
		{name: "NOW-without-time-fields", valid: gofuse.FATTR_MTIME_NOW | gofuse.FATTR_ATIME_NOW},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			access := &setattrFieldsCaptureAccess{entry: meta.Entry{Inode: 17, Kind: meta.KindFile}}
			in := gofuse.SetAttrIn{SetAttrInCommon: gofuse.SetAttrInCommon{Valid: tc.valid}}
			if status := setattrFieldsNode(access).Setattr(context.Background(), nil, &in, &gofuse.AttrOut{}); status != 0 {
				t.Fatal(status)
			}
			if len(access.updates) != 1 || !reflect.DeepEqual(access.updates[0], tc.want) {
				t.Fatalf("absent fields or explicit zero changed: got %+v, want %+v", access.updates, tc.want)
			}
		})
	}
}

func TestNodeSetattrFieldsNowSharesInstant(t *testing.T) {
	access := &setattrFieldsCaptureAccess{entry: meta.Entry{Inode: 17, Kind: meta.KindFile}}
	node := setattrFieldsNode(access)
	in := gofuse.SetAttrIn{SetAttrInCommon: gofuse.SetAttrInCommon{
		Valid: gofuse.FATTR_MTIME | gofuse.FATTR_ATIME | gofuse.FATTR_MTIME_NOW | gofuse.FATTR_ATIME_NOW,
		Mtime: 1, Atime: 2,
	}}
	before := time.Now().UTC()
	if status := node.Setattr(context.Background(), nil, &in, &gofuse.AttrOut{}); status != 0 {
		t.Fatal(status)
	}
	after := time.Now().UTC()
	if len(access.updates) != 1 {
		t.Fatalf("SetAttr calls = %d, want 1", len(access.updates))
	}
	first := access.updates[0]
	if first.ModTime == nil || first.AccessTime == nil || !first.ModTime.Equal(*first.AccessTime) || first.ModTime.Before(before) || first.ModTime.After(after) || first.ModTime.Location() != time.UTC {
		t.Fatalf("two NOW fields did not use one current UTC instant: %+v", first)
	}
	want := *first.ModTime
	in.Valid = gofuse.FATTR_MTIME | gofuse.FATTR_ATIME
	in.Mtime, in.Atime = 31, 32
	if status := node.Setattr(context.Background(), nil, &in, &gofuse.AttrOut{}); status != 0 {
		t.Fatal(status)
	}
	in = gofuse.SetAttrIn{}
	if !first.ModTime.Equal(want) || !first.AccessTime.Equal(want) {
		t.Fatal("later explicit times or input reuse changed retained NOW values")
	}
}

func TestNodeSetattrFieldsRejectBeforeAccess(t *testing.T) {
	cases := []struct {
		name     string
		attrs    gofuse.SetAttrInCommon
		uid, gid uint32
		want     syscall.Errno
	}{
		{name: "size-overflow-before-owner", attrs: gofuse.SetAttrInCommon{Valid: gofuse.FATTR_SIZE | gofuse.FATTR_UID | gofuse.FATTR_GID, Size: uint64(math.MaxInt64) + 1}, uid: 99, gid: 98, want: syscall.EFBIG},
		{name: "fixed-UID", attrs: gofuse.SetAttrInCommon{Valid: gofuse.FATTR_MODE | gofuse.FATTR_UID | gofuse.FATTR_GID, Mode: 0o600}, uid: 99, gid: 42, want: syscall.EPERM},
		{name: "fixed-GID", attrs: gofuse.SetAttrInCommon{Valid: gofuse.FATTR_UID | gofuse.FATTR_GID}, uid: 41, gid: 99, want: syscall.EPERM},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			access := &setattrFieldsCaptureAccess{}
			node := setattrFieldsNode(access)
			node.permissions = permissions{uid: 41, gid: 42, fixUID: true, fixGID: true}
			in := gofuse.SetAttrIn{SetAttrInCommon: tc.attrs}
			in.Uid, in.Gid = tc.uid, tc.gid
			if status := node.Setattr(context.Background(), nil, &in, &gofuse.AttrOut{}); status != tc.want {
				t.Fatalf("status = %v, want %v", status, tc.want)
			}
			if len(access.updates) != 0 {
				t.Fatalf("rejected update reached Access.SetAttr: %+v", access.updates)
			}
		})
	}
}
