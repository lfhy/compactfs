//go:build linux

package fuse

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sync"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/meta"
)

// This fixture observes actual request attempts, including standard-library EINTR retries. Its lock never crosses delegate,
// notification or namespace I/O. It adds no retry around a mutation API.
type parentWireAttempts struct {
	ns              *meta.Namespace
	mu              sync.Mutex
	armed, injected bool
	injectOnce      bool
	operation, name string
	fenceBefore     uint64
	active          map[*parentWireAttempt]bool
	attempts        []*parentWireAttempt
	issues          []string
}
type parentWireAttempt struct {
	Sequence                int
	Unique, NodeID          uint64
	Operation, Name         string
	Status                  gofuse.Status
	CancelEntry, CancelExit bool
	ActiveEntry, ActiveExit bool
	FenceBefore, FenceAfter uint64
	Before, After           meta.Snapshot
	Fences                  []*parentWireFence
	Delegates               []*parentWireDelegate
}
type parentWireFence struct {
	Index                      uint64
	Injected, Returned, Active bool
	Status                     gofuse.Status
	State                      meta.Snapshot
}

func parentWireCancelled(cancel <-chan struct{}) bool {
	select {
	case <-cancel:
		return true
	default:
		return false
	}
}
func (d *parentWireAttempts) arm(operation, name string, count uint64, inject bool) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.armed || len(d.active) != 0 {
		return fmt.Errorf("previous parent mutation window is still active")
	}
	d.armed, d.injected, d.injectOnce = true, false, inject
	d.operation, d.name, d.fenceBefore = operation, name, count
	d.active = make(map[*parentWireAttempt]bool)
	d.attempts, d.issues = nil, nil
	return nil
}
func (d *parentWireAttempts) begin(operation string, in gofuse.InHeader, name string, cancel <-chan struct{}, count uint64, active bool) *parentWireAttempt {
	d.mu.Lock()
	if !d.armed {
		d.mu.Unlock()
		return nil
	}
	if len(d.active) != 0 {
		d.issues = append(d.issues, "overlapping raw mutation attempts: notify has no Unique owner")
	}
	if in.NodeId != 1 || name != d.name || (operation != d.operation && !(d.operation == "rmdir" && operation == "unlink")) {
		d.issues = append(d.issues, "unexpected raw operation in parent mutation window")
	}
	a := &parentWireAttempt{Sequence: len(d.attempts), Unique: in.Unique, NodeID: in.NodeId, Operation: operation, Name: name, CancelEntry: parentWireCancelled(cancel), ActiveEntry: active, FenceBefore: count}
	d.attempts = append(d.attempts, a)
	d.active[a] = true
	d.mu.Unlock()
	state := d.ns.Snapshot()
	d.mu.Lock()
	a.Before = state
	d.mu.Unlock()
	return a
}
func (d *parentWireAttempts) end(a *parentWireAttempt, status gofuse.Status, cancel <-chan struct{}, count uint64, active bool) {
	if a == nil {
		return
	}
	state := d.ns.Snapshot()
	d.mu.Lock()
	defer d.mu.Unlock()
	a.Status = status
	a.CancelExit = parentWireCancelled(cancel)
	a.ActiveExit = active
	a.After = state
	a.FenceAfter = count
	delete(d.active, a)
}
func (d *parentWireAttempts) fenceEnter(index uint64, active bool) (*parentWireFence, bool) {
	d.mu.Lock()
	if !d.armed {
		d.mu.Unlock()
		return nil, false
	}
	if len(d.active) != 1 {
		d.issues = append(d.issues, "parent fence without one unique active raw attempt")
		d.mu.Unlock()
		return nil, false
	}
	var owner *parentWireAttempt
	for a := range d.active {
		owner = a
	}
	inject := d.injectOnce && !d.injected
	if inject {
		d.injected = true
	}
	f := &parentWireFence{Index: index, Injected: inject, Active: active}
	owner.Fences = append(owner.Fences, f)
	d.mu.Unlock()
	state := d.ns.Snapshot()
	d.mu.Lock()
	f.State = state
	d.mu.Unlock()
	return f, inject
}
func (d *parentWireAttempts) fenceReturn(f *parentWireFence, status gofuse.Status) {
	if f == nil {
		return
	}
	d.mu.Lock()
	f.Status = status
	f.Returned = true
	d.mu.Unlock()
}
func (d *parentWireAttempts) sealAndCheck(t *testing.T, before, after meta.Entry, count uint64) {
	t.Helper()
	d.mu.Lock()
	d.armed = false
	// API completion must follow all relevant raw callbacks, not leave a late owner.
	live := len(d.active)
	if live != 0 || len(d.issues) != 0 {
		issues := append([]string(nil), d.issues...)
		d.mu.Unlock()
		t.Fatalf("ambiguous parent mutation window: active=%d issues=%v", live, issues)
	}
	data := struct {
		Operation               string
		FenceBefore, FenceAfter uint64
		Injected                bool
		InjectRequested         bool
		ActiveAttempts          int
		Issues                  []string
		Attempts                []*parentWireAttempt
	}{d.operation, d.fenceBefore, count, d.injected, d.injectOnce, live, append([]string(nil), d.issues...), append([]*parentWireAttempt(nil), d.attempts...)}
	d.mu.Unlock()
	raw, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("PARENT_WIRE_RAW_ATTEMPTS %s", raw)
	if live != 0 || len(data.Issues) != 0 {
		t.Fatalf("ambiguous parent mutation window: active=%d issues=%v", live, data.Issues)
	}
	success, injected, receipts := 0, 0, 0
	seenUnique := make(map[uint64]bool)
	for i, a := range data.Attempts {
		if err := a.Before.Validate(); err != nil {
			t.Fatal(err)
		}
		if err := a.After.Validate(); err != nil {
			t.Fatal(err)
		}
		if seenUnique[a.Unique] {
			t.Fatalf("repeated raw Unique=%d", a.Unique)
		}
		seenUnique[a.Unique] = true
		if a.Unique == 0 || a.NodeID != 1 || a.Name != "child" || a.ActiveEntry || a.ActiveExit || len(a.Fences) != 1 {
			t.Fatalf("invalid raw boundaries: %+v", a)
		}
		f := a.Fences[0]
		receipts++
		if !f.Returned || !f.Active || !reflect.DeepEqual(a.Before, f.State) {
			t.Fatalf("fence did not observe pre-commit active state: %+v", a)
		}
		if i > 0 && !reflect.DeepEqual(data.Attempts[i-1].After, a.Before) {
			t.Fatal("raw attempt snapshots do not form one sequential API window")
		}
		if f.Status != gofuse.OK && f.Status != gofuse.ENOENT {
			if len(a.Delegates) != 0 || a.Status != f.Status {
				t.Fatalf("failed prefence entered delegate or changed errno: %+v", a)
			}
		} else {
			if len(a.Delegates) != 1 {
				t.Fatalf("successful prefence did not precede exactly one bridge delegate: %+v", a)
			}
			call := a.Delegates[0]
			if !call.Returned || !call.ActiveEntry || !call.ActiveExit || call.Status != a.Status || call.FenceIndex != f.Index || call.Unique != a.Unique || call.Operation != a.Operation || !reflect.DeepEqual(call.Before, a.Before) || !reflect.DeepEqual(call.After, a.After) {
				t.Fatalf("invalid prefence/bridge interval: %+v", a)
			}
		}
		if f.Injected {
			injected++
			if f.Status != gofuse.EINTR || a.Status != gofuse.EINTR || a.CancelEntry || a.CancelExit {
				t.Fatalf("injected failure not returned independently of cancel: %+v", a)
			}
		}
		if a.Status == gofuse.OK {
			if a.Operation != data.Operation || f.Injected || (f.Status != gofuse.OK && f.Status != gofuse.ENOENT) {
				t.Fatalf("unexpected successful raw operation: %+v", a)
			}
			success++
			change := int64(a.After.Entries[1].Nlink) - int64(a.Before.Entries[1].Nlink)
			if data.Operation == "mkdir" {
				if change != 1 || len(a.After.Entries) != len(a.Before.Entries)+1 || len(a.After.Dentries) != len(a.Before.Dentries)+1 || a.After.NextInode != a.Before.NextInode+1 {
					t.Fatal("mkdir did not commit exactly one directory image")
				}
			} else if change != -1 || len(a.After.Entries) != len(a.Before.Entries)-1 || len(a.After.Dentries) != len(a.Before.Dentries)-1 || a.After.NextInode != a.Before.NextInode {
				t.Fatal("rmdir did not commit exactly one directory removal")
			}
		} else {
			allowed := a.Status == gofuse.EINTR || (data.Operation == "rmdir" && a.Operation == "unlink" && (a.Status == gofuse.EISDIR || a.Status == gofuse.EPERM))
			if !allowed || !reflect.DeepEqual(a.Before, a.After) {
				t.Fatalf("failed raw attempt changed metadata or returned unexpected errno: %+v", a)
			}
		}
	}
	delta := int64(after.Nlink) - int64(before.Nlink)
	wantDelta := int64(1)
	if data.Operation == "rmdir" {
		wantDelta = -1
	}
	wantInjected := 0
	if data.InjectRequested {
		wantInjected = 1
	}
	if data.Injected != data.InjectRequested || injected != wantInjected || success != 1 || len(data.Attempts) < 1+wantInjected || uint64(receipts) != count-data.FenceBefore || delta != wantDelta {
		t.Fatalf("parent mutation window not established: injected=%d success=%d attempts=%d fences=%d nlinkdelta=%d", injected, success, len(data.Attempts), count-data.FenceBefore, delta)
	}
	t.Logf("PARENT_WIRE_ATTEMPTS_PASSED: operation=%s attempts=%d fences=%d injectedEINTR=%d successfulMetadataChanges=%d nlinkDelta=%d", data.Operation, len(data.Attempts), receipts, injected, success, delta)
}

func (r *parentWireRaw) Mkdir(cancel <-chan struct{}, in *gofuse.MkdirIn, name string, out *gofuse.EntryOut) gofuse.Status {
	a := r.attempts.begin("mkdir", in.InHeader, name, cancel, r.parentFences.Load(), r.cache.replyStamp().active)
	status := r.RawFileSystem.Mkdir(cancel, in, name, out)
	r.attempts.end(a, status, cancel, r.parentFences.Load(), r.cache.replyStamp().active)
	return status
}
func (r *parentWireRaw) Rmdir(cancel <-chan struct{}, in *gofuse.InHeader, name string) gofuse.Status {
	a := r.attempts.begin("rmdir", *in, name, cancel, r.parentFences.Load(), r.cache.replyStamp().active)
	status := r.RawFileSystem.Rmdir(cancel, in, name)
	r.attempts.end(a, status, cancel, r.parentFences.Load(), r.cache.replyStamp().active)
	return status
}
func (r *parentWireRaw) Unlink(cancel <-chan struct{}, in *gofuse.InHeader, name string) gofuse.Status {
	a := r.attempts.begin("unlink", *in, name, cancel, r.parentFences.Load(), r.cache.replyStamp().active)
	status := r.RawFileSystem.Unlink(cancel, in, name)
	r.attempts.end(a, status, cancel, r.parentFences.Load(), r.cache.replyStamp().active)
	return status
}

// All optional bridge methods remain promoted. Only these three callbacks add
// test observations; core.Access is still the fixture's concrete *FileSystem.
type parentWireObservedBridge interface {
	gofuse.RawFileSystem
	parentInodeResolver
	childCapacityReserver
	lookupRegistrar
	uniqueLookupRegistrar
	existingLookupRegistrar
	existingLookupByNameRegistrar
	existingLookupBatchRegistrar
}
type parentWireDelegateProbe struct {
	parentWireObservedBridge
	owner *parentWireRaw
}
type parentWireDelegate struct {
	Unique, FenceIndex                uint64
	Operation                         string
	Returned, ActiveEntry, ActiveExit bool
	Status                            gofuse.Status
	Before, After                     meta.Snapshot
}

func (d *parentWireAttempts) delegateEnter(operation string, in gofuse.InHeader, name string, active bool) *parentWireDelegate {
	d.mu.Lock()
	if !d.armed {
		d.mu.Unlock()
		return nil
	}
	if len(d.active) != 1 {
		d.issues = append(d.issues, "bridge delegate without one active raw request")
		d.mu.Unlock()
		return nil
	}
	var a *parentWireAttempt
	for attempt := range d.active {
		a = attempt
	}
	if a.Unique != in.Unique || a.NodeID != in.NodeId || a.Operation != operation || a.Name != name || len(a.Fences) != 1 || len(a.Delegates) != 0 {
		d.issues = append(d.issues, "bridge delegate does not match raw request and one prefence")
		d.mu.Unlock()
		return nil
	}
	f := a.Fences[0]
	if !f.Returned || f.Injected || (f.Status != gofuse.OK && f.Status != gofuse.ENOENT) {
		d.issues = append(d.issues, "bridge entered before successful prefence returned")
	}
	call := &parentWireDelegate{Unique: in.Unique, FenceIndex: f.Index, Operation: operation, ActiveEntry: active}
	a.Delegates = append(a.Delegates, call)
	d.mu.Unlock()
	state := d.ns.Snapshot()
	d.mu.Lock()
	call.Before = state
	d.mu.Unlock()
	return call
}
func (d *parentWireAttempts) delegateReturn(call *parentWireDelegate, status gofuse.Status, active bool) {
	if call == nil {
		return
	}
	state := d.ns.Snapshot()
	d.mu.Lock()
	call.Status = status
	call.Returned = true
	call.ActiveExit = active
	call.After = state
	d.mu.Unlock()
}
func (p *parentWireDelegateProbe) Mkdir(cancel <-chan struct{}, in *gofuse.MkdirIn, name string, out *gofuse.EntryOut) gofuse.Status {
	call := p.owner.attempts.delegateEnter("mkdir", in.InHeader, name, p.owner.cache.replyStamp().active)
	status := p.parentWireObservedBridge.Mkdir(cancel, in, name, out)
	p.owner.attempts.delegateReturn(call, status, p.owner.cache.replyStamp().active)
	return status
}
func (p *parentWireDelegateProbe) Rmdir(cancel <-chan struct{}, in *gofuse.InHeader, name string) gofuse.Status {
	call := p.owner.attempts.delegateEnter("rmdir", *in, name, p.owner.cache.replyStamp().active)
	status := p.parentWireObservedBridge.Rmdir(cancel, in, name)
	p.owner.attempts.delegateReturn(call, status, p.owner.cache.replyStamp().active)
	return status
}
func (p *parentWireDelegateProbe) Unlink(cancel <-chan struct{}, in *gofuse.InHeader, name string) gofuse.Status {
	call := p.owner.attempts.delegateEnter("unlink", *in, name, p.owner.cache.replyStamp().active)
	status := p.parentWireObservedBridge.Unlink(cancel, in, name)
	p.owner.attempts.delegateReturn(call, status, p.owner.cache.replyStamp().active)
	return status
}
