package fuse

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type cacheMutationGate struct {
	core.Access
	entered, release chan struct{}
}

func (g *cacheMutationGate) Create(ctx context.Context, parent uint64, name string, kind meta.Kind, mode, uid, gid uint32) (meta.Entry, error) {
	close(g.entered)
	<-g.release
	return g.Access.Create(ctx, parent, name, kind, mode, uid, gid)
}

func TestExclusiveMetadataPreFenceFailureDoesNotMutate(t *testing.T) {
	for _, failure := range []gofuse.Status{gofuse.EIO, gofuse.ENOSYS} {
		t.Run(failure.String(), func(t *testing.T) {
			root, rawInterface := metadataFixture(t)
			raw := rawInterface.(*rawFileSystem)
			raw.metadataCache = &exclusiveMetadataCache{notify: func(id uint64, off, len int64) gofuse.Status {
				if id != 1 || off != -1 || len != 0 {
					t.Errorf("wrong protocol fence: %d %d %d", id, off, len)
				}
				return failure
			}}
			out := gofuse.CreateOut{}
			status := raw.Create(nil, &gofuse.CreateIn{InHeader: gofuse.InHeader{NodeId: 1}}, "must-not-exist", &out)
			if status != failure {
				t.Fatalf("got %v want %v", status, failure)
			}
			if _, err := root.FS.Lookup(t.Context(), 1, "must-not-exist"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("rejected mutation changed namespace: %v", err)
			}
			if !raw.metadataCache.validReply(raw.metadataCache.replyStamp()) {
				t.Fatal("failure leaked active mutation")
			}
		})
	}
}

func TestExclusiveMetadataReplyDuringPreCommitHasNoLease(t *testing.T) {
	root, rawInterface := metadataFixture(t)
	raw := rawInterface.(*rawFileSystem)
	gate := &cacheMutationGate{Access: root.FS, entered: make(chan struct{}), release: make(chan struct{})}
	root.FS = gate
	root.attrTTL = time.Hour
	raw.metadataCache = &exclusiveMetadataCache{notify: func(uint64, int64, int64) gofuse.Status { return gofuse.OK }}
	var once sync.Once
	release := func() { once.Do(func() { close(gate.release) }) }
	defer release()
	done := make(chan gofuse.Status, 1)
	created := gofuse.CreateOut{}
	go func() {
		done <- raw.Create(nil, &gofuse.CreateIn{InHeader: gofuse.InHeader{NodeId: 1}}, "new", &created)
	}()
	select {
	case <-gate.entered:
	case <-time.After(time.Second):
		t.Fatal("create did not reach precommit gate")
	}
	// This old snapshot is fetched AFTER the pre-fence. Its request's version
	// therefore cannot protect it; it must get a zero attribute timeout.
	out := gofuse.AttrOut{}
	if status := raw.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: 1}}, &out); status != gofuse.OK {
		t.Fatal(status)
	}
	if out.Timeout() != 0 {
		t.Fatalf("precommit old snapshot received lease %s", out.Timeout())
	}
	release()
	select {
	case status := <-done:
		if status != gofuse.OK {
			t.Fatal(status)
		}
	case <-time.After(time.Second):
		t.Fatal("create did not finish")
	}
	defer raw.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: created.NodeId}, Fh: created.Fh})
	out = gofuse.AttrOut{}
	if status := raw.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: 1}}, &out); status != gofuse.OK {
		t.Fatal(status)
	}
	if out.Timeout() != time.Hour {
		t.Fatalf("quiescent reply lost lease %s", out.Timeout())
	}
}

func TestExclusiveMetadataEpochAndNestedMutations(t *testing.T) {
	c := &exclusiveMetadataCache{notify: func(uint64, int64, int64) gofuse.Status { return gofuse.ENOENT }}
	old := c.replyStamp()
	status := c.begin(10)
	if status != gofuse.OK {
		t.Fatal(status)
	}
	during := c.replyStamp()
	status = c.begin(20)
	if status != gofuse.OK {
		t.Fatal(status)
	}
	c.end()
	if c.validReply(c.replyStamp()) {
		t.Fatal("nested mutation prematurely cleared active state")
	}
	c.end()
	if c.validReply(old) || c.validReply(during) {
		t.Fatal("old or overlapping reply received a lease")
	}
	if !c.validReply(c.replyStamp()) {
		t.Fatal("quiescent new reply rejected")
	}
}

type cacheHistoryAccess struct{ core.Access }

func (cacheHistoryAccess) HistoryEnabled() bool { return true }

type cacheStagingAccess struct{ core.Access }

func (cacheStagingAccess) HasWriteback() bool { return true }
func TestExclusiveMetadataRejectsIncompatibleStorage(t *testing.T) {
	root, _ := metadataFixture(t)
	for name, storage := range map[string]core.Access{"remote": remoteAccess{root.FS}, "history": cacheHistoryAccess{root.FS}, "staging": cacheStagingAccess{root.FS}} {
		t.Run(name, func(t *testing.T) {
			if _, err := Mount(storage, t.TempDir(), Options{ExclusiveMetadataCache: true}); err == nil {
				t.Fatal("accepted incompatible storage")
			}
		})
	}
	if _, err := Mount(root.FS, t.TempDir(), Options{ExclusiveMetadataCache: true, DirectIO: true}); err == nil {
		t.Fatal("accepted direct mode")
	}
}

type oldLookupReply struct {
	gofuse.RawFileSystem
	entered, release chan struct{}
}

func (r oldLookupReply) Lookup(_ <-chan struct{}, _ *gofuse.InHeader, _ string, out *gofuse.EntryOut) gofuse.Status {
	out.SetAttrTimeout(time.Hour)
	out.SetEntryTimeout(time.Hour)
	close(r.entered)
	<-r.release
	return gofuse.OK
}
func TestExclusiveMetadataLookupAndPlusReplyEpoch(t *testing.T) {
	for _, internalPlus := range []bool{false, true} {
		t.Run(map[bool]string{false: "lookup", true: "plus-lookup"}[internalPlus], func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			raw := newRawFileSystem(oldLookupReply{gofuse.NewDefaultRawFileSystem(), entered, release}, nil)
			raw.metadataCache = &exclusiveMetadataCache{notify: func(uint64, int64, int64) gofuse.Status { return gofuse.OK }}
			out := gofuse.EntryOut{}
			done := make(chan gofuse.Status, 1)
			go func() {
				if internalPlus {
					done <- raw.lookupWithCache(nil, &gofuse.InHeader{NodeId: 1}, "old", &out)
				} else {
					done <- raw.Lookup(nil, &gofuse.InHeader{NodeId: 1}, "old", &out)
				}
			}()
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("lookup gate not reached")
			}
			status := raw.metadataCache.begin(1)
			if status != gofuse.OK {
				t.Fatal(status)
			}
			raw.metadataCache.end()
			unblock()
			select {
			case status := <-done:
				if status != gofuse.OK {
					t.Fatal(status)
				}
			case <-time.After(time.Second):
				t.Fatal("lookup did not finish")
			}
			if out.AttrTimeout() != 0 || out.EntryTimeout() != time.Hour {
				t.Fatalf("old attrs leased or dentry unexpectedly changed: attr=%s entry=%s", out.AttrTimeout(), out.EntryTimeout())
			}
		})
	}
}
