package fuse

import (
	"context"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type embeddedSetAttrAccess struct {
	*core.FileSystem
	calls int
}

func (s *embeddedSetAttrAccess) SetAttr(ctx context.Context, inode uint64, update core.AttrUpdate) (meta.Entry, error) {
	s.calls++
	entry, err := s.FileSystem.SetAttr(ctx, inode, update)
	if err != nil {
		return entry, err
	}
	// Sole-writer ownership does not imply the core's failure atomicity.
	return entry, syscall.EIO
}

func TestExclusiveMetadataSetAttrConcreteCoreSkipsNotification(t *testing.T) {
	root, rawInterface := metadataFixture(t)
	storage := fixtureStorage(root)
	entry, err := storage.Create(t.Context(), 1, "file", meta.KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	root.attrTTL = time.Hour
	cache := newExclusiveMetadataCache(storage)
	if !cache.setAttrFailureAtomic {
		t.Fatal("concrete core did not select the failure-atomic SetAttr path")
	}
	root.metadataCache = cache
	raw := rawInterface.(*rawFileSystem)
	raw.metadataCache = cache
	var lookup gofuse.EntryOut
	if status := raw.Lookup(nil, &gofuse.InHeader{NodeId: 1}, "file", &lookup); status != gofuse.OK {
		t.Fatal(status)
	}
	notifications := 0
	cache.notify = func(uint64, int64, int64) gofuse.Status {
		notifications++
		return gofuse.EIO
	}
	before := cache.replyStamp()
	var out gofuse.AttrOut
	status := raw.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{InHeader: gofuse.InHeader{NodeId: lookup.NodeId}, Valid: gofuse.FATTR_MODE, Mode: 0640},
	}, &out)
	if status != gofuse.OK || notifications != 0 || out.Timeout() != 0 {
		t.Fatalf("status=%v notifications=%d ttl=%s", status, notifications, out.Timeout())
	}
	got, err := storage.GetAttr(t.Context(), entry.Inode)
	if err != nil || got.Mode != 0640 {
		t.Fatalf("core attributes: %+v %v", got, err)
	}
	if cache.validReply(before) || !cache.validReply(cache.replyStamp()) {
		t.Fatal("SetAttr failed to advance epoch or left a mutation active")
	}
}

func TestExclusiveMetadataSetAttrCustomAccessKeepsNotification(t *testing.T) {
	root, rawInterface := metadataFixture(t)
	storage := fixtureStorage(root)
	entry, err := storage.Create(t.Context(), 1, "file", meta.KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	custom := &embeddedSetAttrAccess{FileSystem: storage}
	root.FS = custom
	cache := newExclusiveMetadataCache(custom)
	if cache.setAttrFailureAtomic || newExclusiveMetadataCache(struct{ core.Access }{storage}).setAttrFailureAtomic {
		t.Fatal("an embedded/wrapped implementation inherited core's guarantee")
	}
	root.metadataCache = cache
	raw := rawInterface.(*rawFileSystem)
	raw.metadataCache = cache
	var lookup gofuse.EntryOut
	if status := raw.Lookup(nil, &gofuse.InHeader{NodeId: 1}, "file", &lookup); status != gofuse.OK {
		t.Fatal(status)
	}
	notifications := 0
	cache.notify = func(id uint64, off, length int64) gofuse.Status {
		notifications++
		if id != lookup.NodeId || off != -1 || length != 0 {
			t.Errorf("wrong fence %d %d %d", id, off, length)
		}
		return gofuse.EIO
	}
	var out gofuse.AttrOut
	status := raw.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{InHeader: gofuse.InHeader{NodeId: lookup.NodeId}, Valid: gofuse.FATTR_MODE, Mode: 0640},
	}, &out)
	got, err := storage.GetAttr(t.Context(), entry.Inode)
	if status != gofuse.EIO || notifications != 1 || custom.calls != 0 || err != nil || got.Mode != 0600 {
		t.Fatalf("status=%v notifications=%d calls=%d entry=%+v err=%v", status, notifications, custom.calls, got, err)
	}
	// Once the notification succeeds the custom implementation may publish and
	// fail; retaining that fence protects old attribute replies on this path.
	cache.notify = func(uint64, int64, int64) gofuse.Status { notifications++; return gofuse.OK }
	status = raw.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{InHeader: gofuse.InHeader{NodeId: lookup.NodeId}, Valid: gofuse.FATTR_MODE, Mode: 0640},
	}, &out)
	got, err = storage.GetAttr(t.Context(), entry.Inode)
	if status != gofuse.EIO || notifications != 2 || custom.calls != 1 || err != nil || got.Mode != 0640 {
		t.Fatalf("custom post-publication error: status=%v notifications=%d calls=%d entry=%+v err=%v", status, notifications, custom.calls, got, err)
	}
}
