package fuse

import (
	"sync"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
)

// Keep this file compatible with the original global-epoch implementation.
// Its RED is an observable lost lease, rather than a missing new symbol.
type scopeReplyGate struct {
	entered     chan struct{}
	resume      chan struct{}
	enterOnce   sync.Once
	releaseOnce sync.Once
}

func newScopeReplyGate() *scopeReplyGate {
	return &scopeReplyGate{entered: make(chan struct{}), resume: make(chan struct{})}
}
func (g *scopeReplyGate) hold() gofuse.Status {
	g.enterOnce.Do(func() { close(g.entered) })
	select {
	case <-g.resume:
		return gofuse.OK
	case <-time.After(5 * time.Second):
		return gofuse.EIO
	}
}
func (g *scopeReplyGate) release() { g.releaseOnce.Do(func() { close(g.resume) }) }

type scopeReplyJob struct {
	done   chan struct{}
	status gofuse.Status
}
type scopeReplyJobs struct {
	gates []*scopeReplyGate
	jobs  []*scopeReplyJob
}

func newScopeReplyJobs(t *testing.T) *scopeReplyJobs {
	j := &scopeReplyJobs{}
	t.Cleanup(func() {
		for _, g := range j.gates {
			g.release()
		}
		for _, job := range j.jobs {
			select {
			case <-job.done:
			case <-time.After(6 * time.Second):
				t.Error("scope reply job did not join after releasing all gates")
			}
		}
	})
	return j
}
func (j *scopeReplyJobs) gate() *scopeReplyGate {
	g := newScopeReplyGate()
	j.gates = append(j.gates, g)
	return g
}
func (j *scopeReplyJobs) start(fn func() gofuse.Status) *scopeReplyJob {
	job := &scopeReplyJob{done: make(chan struct{})}
	j.jobs = append(j.jobs, job)
	go func() { job.status = fn(); close(job.done) }()
	return job
}
func waitScopeGate(t *testing.T, g *scopeReplyGate) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("scope delegate gate was not reached")
	}
}
func waitScopeJob(t *testing.T, j *scopeReplyJob) {
	t.Helper()
	select {
	case <-j.done:
		if j.status != gofuse.OK {
			t.Fatal(j.status)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("scope reply did not complete")
	}
}

type scopeReplyRaw struct {
	gofuse.RawFileSystem
	mutate  func(string, uint64) gofuse.Status
	getattr func(*gofuse.GetAttrIn, *gofuse.AttrOut) gofuse.Status
	lookup  func(*gofuse.InHeader, string, *gofuse.EntryOut) gofuse.Status
}

func (r *scopeReplyRaw) GetAttr(_ <-chan struct{}, in *gofuse.GetAttrIn, out *gofuse.AttrOut) gofuse.Status {
	out.Attr = gofuse.Attr{Ino: in.NodeId + 65536, Mode: syscall.S_IFDIR | 0755, Nlink: 2}
	out.SetTimeout(time.Hour)
	if r.getattr != nil {
		return r.getattr(in, out)
	}
	return gofuse.OK
}
func (r *scopeReplyRaw) Create(_ <-chan struct{}, in *gofuse.CreateIn, _ string, out *gofuse.CreateOut) gofuse.Status {
	if r.mutate != nil {
		if status := r.mutate("create", in.NodeId); status != gofuse.OK {
			return status
		}
	}
	out.NodeId = 900
	out.Attr = gofuse.Attr{Ino: 9900, Mode: syscall.S_IFREG | 0600, Nlink: 1}
	out.SetAttrTimeout(time.Hour)
	out.SetEntryTimeout(time.Hour)
	return gofuse.OK
}
func (r *scopeReplyRaw) Lookup(_ <-chan struct{}, in *gofuse.InHeader, name string, out *gofuse.EntryOut) gofuse.Status {
	out.NodeId = 901
	out.Attr = gofuse.Attr{Ino: 9901, Mode: syscall.S_IFREG | 0600, Nlink: 1}
	out.SetAttrTimeout(time.Hour)
	out.SetEntryTimeout(time.Hour)
	if r.lookup != nil {
		return r.lookup(in, name, out)
	}
	return gofuse.OK
}

func scopeGetAttr(t *testing.T, raw *rawFileSystem, id uint64) gofuse.AttrOut {
	t.Helper()
	var out gofuse.AttrOut
	if status := raw.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: id}}, &out); status != gofuse.OK {
		t.Fatal(status)
	}
	return out
}
func scopeCreate(raw *rawFileSystem, id uint64) gofuse.Status {
	return raw.Create(nil, &gofuse.CreateIn{InHeader: gofuse.InHeader{NodeId: id}}, "child", &gofuse.CreateOut{})
}

func TestExclusiveMetadataScopedGetattrUnrelatedCreateRetainsLease(t *testing.T) {
	root, _ := metadataFixture(t)
	jobs := newScopeReplyJobs(t)
	gate := jobs.gate()
	delegate := &scopeReplyRaw{RawFileSystem: gofuse.NewDefaultRawFileSystem(), mutate: func(_ string, id uint64) gofuse.Status {
		if id != 17 {
			t.Errorf("delegate received parent %d", id)
		}
		return gate.hold()
	}, getattr: func(_ *gofuse.GetAttrIn, out *gofuse.AttrOut) gofuse.Status {
		out.Ino = 17 // Deliberately equals the mutation ID: this is NOT the protocol NodeID.
		return gofuse.OK
	}}
	raw := newRawFileSystem(delegate, root.FS)
	raw.metadataCache = newExclusiveMetadataCache(root.FS) // actual concrete core, not an Access wrapper
	fences := 0
	raw.metadataCache.notify = func(id uint64, off, length int64) gofuse.Status {
		if id != 17 || off != -1 || length != 0 {
			t.Errorf("wrong parent fence: %d %d %d", id, off, length)
		}
		fences++
		return gofuse.OK
	}
	create := jobs.start(func() gofuse.Status { return scopeCreate(raw, 17) })
	waitScopeGate(t, gate)
	out := scopeGetAttr(t, raw, 18)
	if out.Timeout() != time.Hour {
		t.Fatalf("unrelated protocol node 18 lost its lease during parent 17 Create: ttl=%v attr.Ino=%d", out.Timeout(), out.Ino)
	}
	gate.release()
	waitScopeJob(t, create)
	if fences != 1 {
		t.Fatalf("Create must retain its actual parent prefence, got %d", fences)
	}
}
