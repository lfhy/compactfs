package fuse

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"syscall"
	"testing"
	"time"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type renameScopeEngine struct {
	meta.Engine
	mu      sync.Mutex
	gate    *scopeReplyGate
	failure error
}

func (e *renameScopeEngine) arm(g *scopeReplyGate, failure error) {
	e.mu.Lock()
	e.gate, e.failure = g, failure
	e.mu.Unlock()
}
func (e *renameScopeEngine) Update(ctx context.Context, fn func(meta.Tx) error) error {
	e.mu.Lock()
	gate, failure := e.gate, e.failure
	e.gate, e.failure = nil, nil
	e.mu.Unlock()
	if gate != nil && gate.hold() != gofuse.OK {
		return syscall.EIO
	}
	if failure != nil {
		return failure
	}
	return e.Engine.Update(ctx, fn)
}

type renameScopeFixture struct {
	root, parent  *Node
	source, other *fusefs.Inode
	raw           *rawFileSystem
	core          *core.FileSystem
	cache         *exclusiveMetadataCache
	engine        *renameScopeEngine
	jobs          *scopeReplyJobs
}

func newRenameScopeFixture(t *testing.T) *renameScopeFixture {
	t.Helper()
	e := &renameScopeEngine{Engine: meta.NewMemoryEngine()}
	ns, err := meta.OpenNamespace(t.Context(), e)
	if err != nil {
		t.Fatal(err)
	}
	storage, err := core.New(core.Config{Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, Read: &core.ReadConfig{}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := storage.Close(); err != nil {
			t.Error(err)
		}
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, name := range []string{"unregistered-1", "unregistered-2", "unregistered-3"} {
		if _, err := storage.Create(t.Context(), 1, name, meta.KindFile, 0600, 0, 0); err != nil {
			t.Fatal(err)
		}
	}
	parentEntry, err := storage.Create(t.Context(), 1, "dir", meta.KindDirectory, 0755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := storage.Create(t.Context(), parentEntry.Inode, "old", meta.KindFile, 0600, 0, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := storage.Create(t.Context(), parentEntry.Inode, "other", meta.KindFile, 0600, 0, 0); err != nil {
		t.Fatal(err)
	}
	entry, err := storage.GetAttr(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	c := newExclusiveMetadataCache(storage)
	// This fixture constructs the same known core + standard NodeFS as Mount.
	c.renameAtNode = true
	c.notify = func(uint64, int64, int64) gofuse.Status { return gofuse.OK }
	root := &Node{FS: storage, Entry: entry, attrTTL: time.Hour, metadataCache: c}
	raw := newRawFileSystem(fusefs.NewNodeFS(root, &fusefs.Options{RootStableAttr: &fusefs.StableAttr{Ino: 1, Mode: syscall.S_IFDIR}, NullPermissions: true}), storage)
	raw.metadataCache = c
	lookup := func(parent uint64, name string) uint64 {
		var out gofuse.EntryOut
		if status := raw.Lookup(nil, &gofuse.InHeader{NodeId: parent}, name, &out); status != gofuse.OK {
			t.Fatal(status)
		}
		t.Cleanup(func() { raw.Forget(out.NodeId, 1) })
		return out.NodeId
	}
	parentID := lookup(1, "dir")
	lookup(parentID, "old")
	lookup(parentID, "other")
	parent := root.GetChild("dir").Operations().(*Node)
	f := &renameScopeFixture{root: root, parent: parent, source: parent.GetChild("old"), other: parent.GetChild("other"), raw: raw, core: storage, cache: c, engine: e}
	f.jobs = newScopeReplyJobs(t) // release/join before FORGET and core close
	if f.parent.NodeID() == parentEntry.Inode || f.source.NodeID() == f.source.StableAttr().Ino {
		t.Fatal("fixture must distinguish protocol and stored inode identities")
	}
	return f
}
func (f *renameScopeFixture) rename(cancel <-chan struct{}, target string, flags uint32) gofuse.Status {
	return f.raw.Rename(cancel, &gofuse.RenameIn{InHeader: gofuse.InHeader{NodeId: f.parent.NodeID()}, Newdir: f.parent.NodeID(), Flags: flags}, "old", target)
}
func (f *renameScopeFixture) assertBalanced(t *testing.T) {
	t.Helper()
	f.cache.mu.Lock()
	defer f.cache.mu.Unlock()
	if f.cache.active != 0 || f.cache.genericAttr.active != 0 {
		t.Fatalf("unbalanced global/generic active: %d/%d", f.cache.active, f.cache.genericAttr.active)
	}
	for i, stripe := range f.cache.attrStripes {
		if stripe.active != 0 {
			t.Fatalf("unbalanced stripe %d: %+v", i, stripe)
		}
	}
}

type renameGetattrHoldRaw struct {
	gofuse.RawFileSystem
	gate *scopeReplyGate
}

func (r *renameGetattrHoldRaw) GetAttr(cancel <-chan struct{}, in *gofuse.GetAttrIn, out *gofuse.AttrOut) gofuse.Status {
	status := r.RawFileSystem.GetAttr(cancel, in, out)
	if in.Unique == 101 && status == gofuse.OK {
		return r.gate.hold()
	}
	return status
}

func TestExclusiveRenameScopeSnapshotWindows(t *testing.T) {
	for _, query := range []string{"parent", "source", "unrelated"} {
		t.Run(query, func(t *testing.T) {
			f := newRenameScopeFixture(t)
			id := f.parent.NodeID()
			want := time.Duration(0)
			if query == "source" {
				id = f.source.NodeID()
			}
			if query == "unrelated" {
				id = f.other.NodeID()
				want = time.Hour
			}
			oldGate, admission := f.jobs.gate(), f.jobs.gate()
			f.raw.RawFileSystem = &renameGetattrHoldRaw{RawFileSystem: f.raw.RawFileSystem, gate: oldGate}
			var old gofuse.AttrOut
			oldQuery := f.jobs.start(func() gofuse.Status {
				return f.raw.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: id, Unique: 101}}, &old)
			})
			waitScopeGate(t, oldGate)
			f.engine.arm(admission, nil)
			mutation := f.jobs.start(func() gofuse.Status { return f.rename(nil, "new", 0) })
			waitScopeGate(t, admission)
			if out := scopeGetAttr(t, f.raw, id); out.Timeout() != want {
				t.Fatalf("precommit TTL %v want %v", out.Timeout(), want)
			}
			if f.cache.validReply(f.cache.replyStamp()) {
				t.Fatal("LOOKUP/PLUS received a lease during rename")
			}
			// Same kernel identity, not StableAttr.Ino, must own the stripe.
			if f.cache.validGetAttr(f.source.NodeID()+256, f.cache.getAttrStamp()) {
				t.Fatal("protocol stripe collision escaped")
			}
			admission.release()
			waitScopeJob(t, mutation)
			oldGate.release()
			waitScopeJob(t, oldQuery)
			if old.Timeout() != want {
				t.Fatalf("old snapshot TTL %v want %v", old.Timeout(), want)
			}
			if out := scopeGetAttr(t, f.raw, id); out.Timeout() != time.Hour {
				t.Fatalf("fresh TTL %v", out.Timeout())
			}
			f.assertBalanced(t)
		})
	}
}

func TestExclusiveRenameScopeNotificationOrderAndFailures(t *testing.T) {
	for _, failAt := range []int{0, 1, 2} {
		t.Run(string(rune('0'+failAt)), func(t *testing.T) {
			f := newRenameScopeFixture(t)
			before := f.core.Namespace().Snapshot()
			var ids []uint64
			f.cache.notify = func(id uint64, off, length int64) gofuse.Status {
				ids = append(ids, id)
				if off != -1 || length != 0 || f.cache.validGetAttr(id, f.cache.getAttrStamp()) || f.cache.validReply(f.cache.replyStamp()) {
					t.Error("notification did not follow active attribute/global interval")
				}
				if len(ids) == failAt {
					return gofuse.EIO
				}
				return gofuse.OK
			}
			status := f.rename(nil, "new", 0)
			want := []uint64{f.parent.NodeID(), f.source.NodeID()}
			if failAt == 1 {
				want = want[:1]
			}
			if !reflect.DeepEqual(ids, want) {
				t.Fatalf("fence IDs %v want %v", ids, want)
			}
			if failAt == 0 {
				if status != gofuse.OK {
					t.Fatal(status)
				}
			} else {
				if status != gofuse.EIO || !reflect.DeepEqual(before, f.core.Namespace().Snapshot()) {
					t.Fatalf("failed fence mutated namespace: %v", status)
				}
			}
			f.assertBalanced(t)
		})
	}
}

func TestExclusiveRenameScopeAdmissionFailureCancelAndForgotten(t *testing.T) {
	for _, mode := range []string{"admission-error", "cancelled", "forgotten"} {
		t.Run(mode, func(t *testing.T) {
			f := newRenameScopeFixture(t)
			before := f.core.Namespace().Snapshot()
			var cancel <-chan struct{}
			if mode == "admission-error" {
				f.engine.arm(nil, syscall.EIO)
			}
			if mode == "cancelled" {
				done := make(chan struct{})
				close(done)
				cancel = done
			}
			if mode == "forgotten" {
				f.cache.notify = func(uint64, int64, int64) gofuse.Status { return gofuse.ENOENT }
			}
			status := f.rename(cancel, "new", 0)
			switch mode {
			case "admission-error":
				if status != gofuse.EIO {
					t.Fatal(status)
				}
			case "cancelled":
				if status != gofuse.EINTR {
					t.Fatal(status)
				}
			case "forgotten":
				if status != gofuse.OK {
					t.Fatal(status)
				}
			}
			if mode != "forgotten" && !reflect.DeepEqual(before, f.core.Namespace().Snapshot()) {
				t.Fatal("failed rename published state")
			}
			f.assertBalanced(t)
		})
	}
}

func TestExclusiveRenameScopeGenericFallbacks(t *testing.T) {
	for _, mode := range []string{"flags", "multilink", "target-present", "target-cached", "bridge-identity", "cross-parent", "no-op"} {
		t.Run(mode, func(t *testing.T) {
			f := newRenameScopeFixture(t)
			var flags uint32
			newParent := f.parent.NodeID()
			newName := "new"
			switch mode {
			case "flags":
				flags = uint32(meta.RenameNoReplace)
			case "multilink":
				if _, err := f.core.Link(t.Context(), f.source.StableAttr().Ino, f.parent.Entry.Inode, "alias"); err != nil {
					t.Fatal(err)
				}
			case "target-present":
				if _, err := f.core.Create(t.Context(), f.parent.Entry.Inode, "new", meta.KindFile, 0600, 0, 0); err != nil {
					t.Fatal(err)
				}
			case "target-cached":
				newName = "other"
			case "bridge-identity":
				f.source.Operations().(*Node).Entry.Inode++
			case "cross-parent":
				newParent = f.root.NodeID()
			case "no-op":
				newName = "old"
			}
			f.cache.notify = func(uint64, int64, int64) gofuse.Status {
				f.cache.mu.Lock()
				active := f.cache.genericAttr.active
				f.cache.mu.Unlock()
				if active != 1 || f.cache.validGetAttr(f.other.NodeID(), f.cache.getAttrStamp()) {
					t.Error("fallback was not generic")
				}
				return gofuse.OK
			}
			status := f.raw.Rename(nil, &gofuse.RenameIn{InHeader: gofuse.InHeader{NodeId: f.parent.NodeID()}, Newdir: newParent, Flags: flags}, "old", newName)
			if status != gofuse.OK {
				t.Fatal(status)
			}
			f.assertBalanced(t)
		})
	}
}

type renameScopeUnknownAccess struct{ core.Access }

func TestExclusiveRenameScopeUnknownAccessRetainsRawInterval(t *testing.T) {
	f := newRenameScopeFixture(t)
	unknown := renameScopeUnknownAccess{f.core}
	c := newExclusiveMetadataCache(unknown)
	if c.renameAtNode {
		t.Fatal("unknown Access received handoff certificate")
	}
	f.parent.FS = unknown
	f.source.Operations().(*Node).FS = unknown
	f.parent.metadataCache = c
	f.source.Operations().(*Node).metadataCache = c
	f.raw.metadataCache = c
	c.notify = func(uint64, int64, int64) gofuse.Status {
		c.mu.Lock()
		global, generic := c.active, c.genericAttr.active
		c.mu.Unlock()
		if global != 1 || generic != 1 {
			t.Errorf("unknown raw interval %d/%d", global, generic)
		}
		return gofuse.OK
	}
	if status := f.rename(nil, "new", 0); status != gofuse.OK {
		t.Fatal(status)
	}
	f.cache = c
	f.assertBalanced(t)
}

func TestExclusiveRenameScopeOwnershipAndCollisions(t *testing.T) {
	c := &exclusiveMetadataCache{notify: func(uint64, int64, int64) gofuse.Status { return gofuse.OK }}
	c.beginRawRename()
	defer c.endRawRename()
	if status := c.beginRenameAttrs(17, 17, 18); status != gofuse.OK {
		t.Fatal(status)
	}
	if status := c.beginRenameAttrs(17+256, 17+256, 17+512); status != gofuse.OK {
		t.Fatal(status)
	}
	if c.attrStripes[17].active != 2 {
		t.Fatalf("colliding owner count %d", c.attrStripes[17].active)
	}
	if status := c.begin(99); status != gofuse.OK {
		t.Fatal(status)
	}
	before := c.genericAttr
	c.endRenameAttrs(17, 18)
	if c.genericAttr != before || c.attrStripes[17].active != 1 || c.validGetAttr(17, c.getAttrStamp()) || c.validGetAttr(77, c.getAttrStamp()) {
		t.Fatal("scope end cleared another owner/generic domain")
	}
	c.endRenameAttrs(17+256, 17+512)
	if c.genericAttr != before || c.attrStripes[17].active != 0 {
		t.Fatal("same-stripe owner did not balance once")
	}
	c.end()
	if !c.validGetAttr(77, c.getAttrStamp()) {
		t.Fatal("quiescent unrelated attrs rejected")
	}
	if c.validReply(c.replyStamp()) {
		t.Fatal("raw global interval ended with Node attrs")
	}
}

// This delegate reproduces the vendored bridge's Node.Rename -> MvChild order
// only to hold the gap. The normal tests above use the actual rawBridge.
type renameCompletionWindowRaw struct {
	gofuse.RawFileSystem
	parent *Node
	gate   *scopeReplyGate
}

func (r *renameCompletionWindowRaw) Rename(cancel <-chan struct{}, in *gofuse.RenameIn, old, new string) gofuse.Status {
	errno := r.parent.Rename(&gofuse.Context{Caller: in.Caller, Cancel: cancel}, old, r.parent, new, in.Flags)
	if errno != 0 {
		return gofuse.Status(errno)
	}
	if status := r.gate.hold(); status != gofuse.OK {
		return status
	}
	r.parent.MvChild(old, r.parent.EmbeddedInode(), new, true)
	return gofuse.OK
}
func TestExclusiveRenameScopeGlobalOutlivesNode(t *testing.T) {
	f := newRenameScopeFixture(t)
	gate := f.jobs.gate()
	f.raw.RawFileSystem = &renameCompletionWindowRaw{RawFileSystem: f.raw.RawFileSystem, parent: f.parent, gate: gate}
	mutation := f.jobs.start(func() gofuse.Status { return f.rename(nil, "new", 0) })
	waitScopeGate(t, gate)
	if f.parent.GetChild("old") != f.source || f.parent.GetChild("new") != nil {
		t.Fatal("bridge moved before test window")
	}
	if _, err := f.core.Lookup(t.Context(), f.parent.Entry.Inode, "new"); err != nil {
		t.Fatal(err)
	}
	if out := scopeGetAttr(t, f.raw, f.source.NodeID()); out.Timeout() != time.Hour {
		t.Fatalf("committed inode attrs TTL %v", out.Timeout())
	}
	if f.cache.validReply(f.cache.replyStamp()) {
		t.Fatal("LOOKUP/PLUS lease escaped before MvChild")
	}
	f.cache.mu.Lock()
	active, generic := f.cache.active, f.cache.genericAttr.active
	f.cache.mu.Unlock()
	if active != 1 || generic != 0 {
		t.Fatalf("outer/inner ownership %d/%d", active, generic)
	}
	gate.release()
	waitScopeJob(t, mutation)
	f.assertBalanced(t)
}

func TestExclusiveRenameScopeClockExhaustion(t *testing.T) {
	c := &exclusiveMetadataCache{epoch: ^uint64(0) - 1, notify: func(uint64, int64, int64) gofuse.Status { return gofuse.OK }}
	c.beginRawRename()
	if status := c.beginRenameAttrs(17, 17, 18); status != gofuse.OK {
		t.Fatal(status)
	}
	c.endRenameAttrs(17, 18)
	c.endRawRename()
	if !c.clockExhausted || c.validGetAttr(77, c.getAttrStamp()) || c.validReply(c.replyStamp()) || c.active != 0 || c.attrStripes[17].active != 0 || c.attrStripes[18].active != 0 {
		t.Fatal("clock exhaustion revived a lease or leaked owners")
	}
}

func TestExclusiveRenameScopeRejectsIncompleteProof(t *testing.T) {
	f := newRenameScopeFixture(t)
	if got := f.parent.renameScopedSource(t.Context(), f.parent, f.source, nil, "old", "new", 0); got != f.source.NodeID() {
		t.Fatalf("eligible source ID %d", got)
	}
	directory, err := f.core.Create(t.Context(), f.parent.Entry.Inode, "child-dir", meta.KindDirectory, 0755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	var directoryOut gofuse.EntryOut
	if status := f.raw.Lookup(nil, &gofuse.InHeader{NodeId: f.parent.NodeID()}, "child-dir", &directoryOut); status != gofuse.OK {
		t.Fatal(status)
	}
	t.Cleanup(func() { f.raw.Forget(directoryOut.NodeId, 1) })
	child := f.parent.GetChild("child-dir")
	if child.NodeID() == 0 || child.StableAttr().Ino != directory.Inode {
		t.Fatal("directory proof must use a registered wire identity")
	}
	otherParent := &Node{FS: f.core, Entry: f.parent.Entry, metadataCache: f.cache}
	for name, args := range map[string]struct {
		parent         *Node
		source, target *fusefs.Inode
		old, new       string
	}{
		"same-storage-different-adapter": {otherParent, f.source, nil, "old", "new"},
		"directory":                      {f.parent, child, nil, "child-dir", "new"},
		"missing-source-adapter":         {f.parent, nil, nil, "old", "new"},
		"cached-target":                  {f.parent, f.source, f.other, "old", "new"},
		"core-target":                    {f.parent, f.source, nil, "old", "other"},
	} {
		t.Run(name, func(t *testing.T) {
			if id := f.parent.renameScopedSource(t.Context(), args.parent, args.source, args.target, args.old, args.new, 0); id != 0 {
				t.Fatalf("ambiguous proof accepted %d", id)
			}
		})
	}
	if _, err := f.core.Lookup(t.Context(), f.parent.Entry.Inode, "new"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatal(err)
	}
}

func TestExclusiveRenameScopeInvalidParent(t *testing.T) {
	f := newRenameScopeFixture(t)
	before := f.core.Namespace().Snapshot()
	for name, parent := range map[string]fusefs.InodeEmbedder{
		"nil":             nil,
		"typed-nil":       (*Node)(nil),
		"foreign-adapter": &Node{FS: renameScopeUnknownAccess{f.core}},
	} {
		t.Run(name, func(t *testing.T) {
			if errno := f.parent.Rename(t.Context(), "old", parent, "new", 0); errno != syscall.EXDEV {
				t.Fatalf("invalid parent errno %v", errno)
			}
			f.assertBalanced(t)
		})
	}
	if !reflect.DeepEqual(before, f.core.Namespace().Snapshot()) {
		t.Fatal("invalid parent mutated namespace")
	}
}
