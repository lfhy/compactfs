package fuse

import (
	"context"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// No per-request storage or locks: measure Node.Setattr's field preparation
// and reply conversion against the same immutable Access in both versions.
type setattrFieldsBenchAccess struct {
	core.Access
	entry meta.Entry
}

func (a *setattrFieldsBenchAccess) SetAttr(context.Context, uint64, core.AttrUpdate) (meta.Entry, error) {
	return a.entry, nil
}

// This RAM/mock benchmark excludes bridge dispatch, kernel FUSE, core/meta
// transactions, notifications and persistence. It makes no performance claim.
func BenchmarkNodeSetattrFields(b *testing.B) {
	cases := []struct {
		name  string
		valid uint32
	}{
		{name: "mode-only", valid: gofuse.FATTR_MODE},
		{name: "UIDGID", valid: gofuse.FATTR_UID | gofuse.FATTR_GID},
		{name: "explicit-times", valid: gofuse.FATTR_MTIME | gofuse.FATTR_ATIME},
		{name: "NOW-times", valid: gofuse.FATTR_MTIME | gofuse.FATTR_ATIME | gofuse.FATTR_MTIME_NOW | gofuse.FATTR_ATIME_NOW},
		{name: "full", valid: gofuse.FATTR_SIZE | gofuse.FATTR_MODE | gofuse.FATTR_UID | gofuse.FATTR_GID | gofuse.FATTR_MTIME | gofuse.FATTR_ATIME},
		{name: "none"},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			access := &setattrFieldsBenchAccess{entry: meta.Entry{
				Inode: 17, Kind: meta.KindFile, Nlink: 1, Size: 64, Mode: 0o640, UID: 1001, GID: 1002,
				ModTime: time.Unix(123, 456), AccessTime: time.Unix(789, 123), ChangeTime: time.Unix(321, 654),
			}}
			node := setattrFieldsNode(access)
			in := gofuse.SetAttrIn{SetAttrInCommon: gofuse.SetAttrInCommon{
				Valid: tc.valid, Size: 64, Mode: 0o640, Mtime: 123, Mtimensec: 456, Atime: 789, Atimensec: 123,
			}}
			in.Uid, in.Gid = 1001, 1002
			ctx := context.Background()
			out := gofuse.AttrOut{}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if status := node.Setattr(ctx, nil, &in, &out); status != 0 {
					b.Fatal(status)
				}
			}
			b.StopTimer()
			if out.Ino != access.entry.Inode {
				b.Fatalf("reply inode = %d, want %d", out.Ino, access.entry.Inode)
			}
		})
	}
}
