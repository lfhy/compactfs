package fuse

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func newScopeRaw(t *testing.T, delegate *scopeReplyRaw) (*Node, *rawFileSystem, *scopeReplyJobs) {
	t.Helper()
	root, _ := metadataFixture(t)
	jobs := newScopeReplyJobs(t)
	raw := newRawFileSystem(delegate, root.FS)
	raw.metadataCache = newExclusiveMetadataCache(root.FS)
	raw.metadataCache.notify = func(uint64, int64, int64) gofuse.Status { return gofuse.OK }
	return root, raw, jobs
}

func TestExclusiveMetadataScopedGetattrSnapshotWindows(t *testing.T) {
	for _, tc := range []struct {
		name  string
		query uint64
		want  time.Duration
	}{{"same-parent", 17, 0}, {"unrelated-parent", 18, time.Hour}, {"stripe-collision", 17 + 256, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			delegate := &scopeReplyRaw{RawFileSystem: gofuse.NewDefaultRawFileSystem()}
			_, raw, jobs := newScopeRaw(t, delegate)
			oldGate, createGate := jobs.gate(), jobs.gate()
			delegate.getattr = func(in *gofuse.GetAttrIn, _ *gofuse.AttrOut) gofuse.Status {
				if in.Unique == 101 {
					return oldGate.hold()
				}
				return gofuse.OK
			}
			delegate.mutate = func(string, uint64) gofuse.Status { return createGate.hold() }
			var old gofuse.AttrOut
			query := jobs.start(func() gofuse.Status {
				return raw.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: tc.query, Unique: 101}}, &old)
			})
			waitScopeGate(t, oldGate)
			create := jobs.start(func() gofuse.Status { return scopeCreate(raw, 17) })
			waitScopeGate(t, createGate)
			// This request begins after prefence, while the delegate has not
			// committed. Same-parent and colliding snapshots must remain TTL0.
			if out := scopeGetAttr(t, raw, tc.query); out.Timeout() != tc.want {
				t.Fatalf("during Create ttl=%v want=%v", out.Timeout(), tc.want)
			}
			createGate.release()
			waitScopeJob(t, create)
			oldGate.release()
			waitScopeJob(t, query)
			if old.Timeout() != tc.want {
				t.Fatalf("snapshot crossed a completed Create: ttl=%v want=%v", old.Timeout(), tc.want)
			}
			if out := scopeGetAttr(t, raw, tc.query); out.Timeout() != time.Hour {
				t.Fatalf("quiescent fresh reply ttl=%v", out.Timeout())
			}
		})
	}
}

func (r *scopeReplyRaw) SetAttr(_ <-chan struct{}, in *gofuse.SetAttrIn, out *gofuse.AttrOut) gofuse.Status {
	out.SetTimeout(time.Hour)
	if r.mutate != nil {
		return r.mutate("setattr", in.NodeId)
	}
	return gofuse.OK
}
func (r *scopeReplyRaw) Write(_ <-chan struct{}, in *gofuse.WriteIn, data []byte) (uint32, gofuse.Status) {
	if r.mutate != nil {
		if status := r.mutate("write", in.NodeId); status != gofuse.OK {
			return 0, status
		}
	}
	return uint32(len(data)), gofuse.OK
}

func TestExclusiveMetadataScopedGetattrGenericMutationStillGlobal(t *testing.T) {
	for _, operation := range []string{"setattr", "ordinary-write"} {
		t.Run(operation, func(t *testing.T) {
			delegate := &scopeReplyRaw{RawFileSystem: gofuse.NewDefaultRawFileSystem()}
			_, raw, jobs := newScopeRaw(t, delegate)
			oldGate, mutationGate := jobs.gate(), jobs.gate()
			delegate.getattr = func(in *gofuse.GetAttrIn, _ *gofuse.AttrOut) gofuse.Status {
				if in.Unique == 101 {
					return oldGate.hold()
				}
				return gofuse.OK
			}
			delegate.mutate = func(string, uint64) gofuse.Status { return mutationGate.hold() }
			var old gofuse.AttrOut
			query := jobs.start(func() gofuse.Status {
				return raw.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: 18, Unique: 101}}, &old)
			})
			waitScopeGate(t, oldGate)
			mutation := jobs.start(func() gofuse.Status {
				if operation == "setattr" {
					return raw.SetAttr(nil, &gofuse.SetAttrIn{SetAttrInCommon: gofuse.SetAttrInCommon{InHeader: gofuse.InHeader{NodeId: 17}}}, &gofuse.AttrOut{})
				}
				_, status := raw.Write(nil, &gofuse.WriteIn{InHeader: gofuse.InHeader{NodeId: 17}}, []byte("x"))
				return status
			})
			waitScopeGate(t, mutationGate)
			for _, id := range []uint64{17, 18, 17 + 256} {
				if out := scopeGetAttr(t, raw, id); out.Timeout() != 0 {
					t.Fatalf("generic %s leased node %d: %v", operation, id, out.Timeout())
				}
			}
			mutationGate.release()
			waitScopeJob(t, mutation)
			oldGate.release()
			waitScopeJob(t, query)
			if old.Timeout() != 0 {
				t.Fatalf("reply crossing generic %s leased: %v", operation, old.Timeout())
			}
			if out := scopeGetAttr(t, raw, 18); out.Timeout() != time.Hour {
				t.Fatalf("generic interval leaked: ttl=%v", out.Timeout())
			}
		})
	}
}

func TestExclusiveMetadataScopedGetattrOverlappingCreates(t *testing.T) {
	delegate := &scopeReplyRaw{RawFileSystem: gofuse.NewDefaultRawFileSystem()}
	_, raw, jobs := newScopeRaw(t, delegate)
	gate17, gate18 := jobs.gate(), jobs.gate()
	delegate.mutate = func(_ string, id uint64) gofuse.Status {
		if id == 17 {
			return gate17.hold()
		}
		return gate18.hold()
	}
	first := jobs.start(func() gofuse.Status { return scopeCreate(raw, 17) })
	waitScopeGate(t, gate17)
	second := jobs.start(func() gofuse.Status { return scopeCreate(raw, 18) })
	waitScopeGate(t, gate18)
	for _, id := range []uint64{17, 18} {
		if out := scopeGetAttr(t, raw, id); out.Timeout() != 0 {
			t.Fatalf("active parent %d leased", id)
		}
	}
	if out := scopeGetAttr(t, raw, 19); out.Timeout() != time.Hour {
		t.Fatal("third scope was invalidated")
	}
	gate17.release()
	waitScopeJob(t, first)
	if out := scopeGetAttr(t, raw, 17); out.Timeout() != time.Hour {
		t.Fatal("finished scope remained active")
	}
	if out := scopeGetAttr(t, raw, 18); out.Timeout() != 0 {
		t.Fatal("ending another scope cleared active parent")
	}
	gate18.release()
	waitScopeJob(t, second)
	if out := scopeGetAttr(t, raw, 18); out.Timeout() != time.Hour {
		t.Fatal("last scope did not quiesce")
	}
}

func TestExclusiveMetadataScopedGetattrPrefenceFailureBalancesOnce(t *testing.T) {
	for _, failure := range []gofuse.Status{gofuse.EIO, gofuse.ENOSYS} {
		t.Run(failure.String(), func(t *testing.T) {
			delegate := &scopeReplyRaw{RawFileSystem: gofuse.NewDefaultRawFileSystem()}
			_, raw, jobs := newScopeRaw(t, delegate)
			gate := jobs.gate()
			var rejectedCalls atomic.Uint32
			delegate.mutate = func(_ string, id uint64) gofuse.Status {
				if id != 17 {
					rejectedCalls.Add(1)
					return gofuse.OK
				}
				return gate.hold()
			}
			raw.metadataCache.notify = func(id uint64, _, _ int64) gofuse.Status {
				if id == 17+256 {
					return failure
				}
				return gofuse.ENOENT // forgotten inode remains an allowed fence result
			}
			first := jobs.start(func() gofuse.Status { return scopeCreate(raw, 17) })
			waitScopeGate(t, gate)
			if status := scopeCreate(raw, 17+256); status != failure {
				t.Fatalf("prefence status=%v want=%v", status, failure)
			}
			if rejectedCalls.Load() != 0 {
				t.Fatal("failed prefence reached the mutation delegate")
			}
			if out := scopeGetAttr(t, raw, 17); out.Timeout() != 0 {
				t.Fatal("failed colliding Create ended the older active interval twice")
			}
			if out := scopeGetAttr(t, raw, 18); out.Timeout() != time.Hour {
				t.Fatal("failed fence leaked a generic interval")
			}
			gate.release()
			waitScopeJob(t, first)
			if out := scopeGetAttr(t, raw, 17); out.Timeout() != time.Hour {
				t.Fatal("failed fence leaked stripe activity")
			}
			if !raw.metadataCache.validReply(raw.metadataCache.replyStamp()) {
				t.Fatal("failed fence leaked old global activity")
			}
		})
	}
}

type scopeEmbeddedAccess struct{ core.Access }
type scopeOverrideAccess struct{ core.Access }

func (a scopeOverrideAccess) Create(ctx context.Context, parent uint64, name string, kind meta.Kind, mode, uid, gid uint32) (meta.Entry, error) {
	return a.Access.Create(ctx, parent, name, kind, mode, uid, gid)
}

func TestExclusiveMetadataScopedGetattrUnknownAccessIsGlobal(t *testing.T) {
	for _, override := range []bool{false, true} {
		t.Run(map[bool]string{false: "embedded", true: "overridden-create"}[override], func(t *testing.T) {
			delegate := &scopeReplyRaw{RawFileSystem: gofuse.NewDefaultRawFileSystem()}
			root, raw, jobs := newScopeRaw(t, delegate)
			var storage core.Access = scopeEmbeddedAccess{root.FS}
			if override {
				storage = scopeOverrideAccess{root.FS}
			}
			raw.metadataCache = newExclusiveMetadataCache(storage)
			raw.metadataCache.notify = func(uint64, int64, int64) gofuse.Status { return gofuse.OK }
			gate := jobs.gate()
			delegate.mutate = func(string, uint64) gofuse.Status { return gate.hold() }
			create := jobs.start(func() gofuse.Status { return scopeCreate(raw, 17) })
			waitScopeGate(t, gate)
			if out := scopeGetAttr(t, raw, 18); out.Timeout() != 0 {
				t.Fatal("wrapper inherited concrete-core scope qualification")
			}
			gate.release()
			waitScopeJob(t, create)
			if out := scopeGetAttr(t, raw, 18); out.Timeout() != time.Hour {
				t.Fatal("wrapper interval did not quiesce")
			}
		})
	}
}

func TestExclusiveMetadataScopedCreateLookupAndPlusRemainGlobal(t *testing.T) {
	for _, plus := range []bool{false, true} {
		t.Run(map[bool]string{false: "lookup", true: "readdirplus"}[plus], func(t *testing.T) {
			delegate := &scopeReplyRaw{RawFileSystem: gofuse.NewDefaultRawFileSystem()}
			root, raw, jobs := newScopeRaw(t, delegate)
			if _, err := root.FS.Create(t.Context(), 1, "entry", meta.KindFile, 0600, 0, 0); err != nil {
				t.Fatal(err)
			}
			gate := jobs.gate()
			delegate.lookup = func(_ *gofuse.InHeader, name string, _ *gofuse.EntryOut) gofuse.Status {
				if name != "entry" {
					t.Errorf("unexpected lookup %q", name)
				}
				return gate.hold()
			}
			var out gofuse.EntryOut
			list := gofuse.NewDirEntryList(make([]byte, 4096), 0)
			if plus {
				// The directory iterator is real; only its bridge Lookup reply is
				// controlled. Thus this covers the actual internal PLUS path.
				raw.dirs[55] = &rawDirectory{nodeID: 41, handle: directoryHandle{node: root}}
				t.Cleanup(func() {
					// Release the reply before taking rawDirectory.mu in ReleaseDir.
					// No fixture FD or retained inode is borrowed by this iterator.
					gate.release()
					for _, job := range jobs.jobs {
						select {
						case <-job.done:
						case <-time.After(6 * time.Second):
							t.Error("PLUS job did not join before directory release")
							return
						}
					}
					raw.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: 41}, Fh: 55})
				})
			}
			query := jobs.start(func() gofuse.Status {
				if plus {
					return raw.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: 41}, Fh: 55}, list)
				}
				return raw.Lookup(nil, &gofuse.InHeader{NodeId: 41}, "entry", &out)
			})
			waitScopeGate(t, gate)
			if status := scopeCreate(raw, 17); status != gofuse.OK {
				t.Fatal(status)
			}
			gate.release()
			waitScopeJob(t, query)
			if plus {
				entries, attrs, err := gofuse.ParseDirLookupEntries(list.Bytes())
				if err != nil {
					t.Fatal(err)
				}
				found := false
				for i, e := range entries {
					if e.Name == "entry" {
						out = attrs[i]
						found = true
					}
				}
				if !found {
					t.Fatal("PLUS omitted the controlled real entry")
				}
			}
			if out.AttrTimeout() != 0 || out.EntryTimeout() != time.Hour {
				t.Fatalf("Create scope leaked into global lookup policy: attr=%v entry=%v", out.AttrTimeout(), out.EntryTimeout())
			}
		})
	}
}

func TestExclusiveMetadataScopedGetattrNilCache(t *testing.T) {
	raw := newRawFileSystem(&scopeReplyRaw{RawFileSystem: gofuse.NewDefaultRawFileSystem()}, nil)
	if status := scopeCreate(raw, 17); status != gofuse.OK {
		t.Fatal(status)
	}
	if out := scopeGetAttr(t, raw, 18); out.Timeout() != time.Hour {
		t.Fatal("disabled cache changed the delegate lease")
	}
	var out gofuse.EntryOut
	if status := raw.Lookup(nil, &gofuse.InHeader{NodeId: 41}, "entry", &out); status != gofuse.OK || out.AttrTimeout() != time.Hour {
		t.Fatalf("disabled lookup: %v %+v", status, out)
	}
}
