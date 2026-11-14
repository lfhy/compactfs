package fuse

import (
	"context"
	"sync/atomic"
	"syscall"
	"testing"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type countingGetAttrAccess struct {
	core.Access
	calls atomic.Int64
}

func (a *countingGetAttrAccess) GetAttr(ctx context.Context, inode uint64) (entry meta.Entry, err error) {
	a.calls.Add(1)
	return a.Access.GetAttr(ctx, inode)
}

func TestRawOpenDirDoesNotRepeatAccessAttr(t *testing.T) {
	root, _ := metadataFixture(t)
	storage := &countingGetAttrAccess{Access: root.FS}
	adapter := &Node{FS: storage, Entry: root.Entry}
	raw := newRawFileSystem(fusefs.NewNodeFS(adapter, &fusefs.Options{
		RootStableAttr:  &fusefs.StableAttr{Ino: 1, Mode: syscall.S_IFDIR},
		NullPermissions: true,
	}), storage)
	var out gofuse.OpenOut
	if status := raw.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: 1}}, &out); !status.Ok() {
		t.Fatal(status)
	}
	raw.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: 1}, Fh: out.Fh})
	if got := storage.calls.Load(); got != 2 {
		t.Fatalf("OpenDir attribute calls = %d, want bridge open and attr calls only", got)
	}
}
