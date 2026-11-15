package fs

import (
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
)

func TestLockNode2AcceptsNilParent(t *testing.T) {
	child := &Inode{}
	lockNode2(nil, child)
	unlockNode2(nil, child)
}

func BenchmarkLockNodesPair(b *testing.B) {
	first, second := &Inode{}, &Inode{}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		lockNodes(first, second)
		unlockNodes(first, second)
	}
}

func BenchmarkLockNode2Pair(b *testing.B) {
	first, second := &Inode{}, &Inode{}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		lockNode2(first, second)
		unlockNode2(first, second)
	}
}

func TestInodeChildrenSetSameRegistrationIsIdempotent(t *testing.T) {
	parent := &Inode{}
	parent.children.init()
	child := &Inode{}

	parent.children.set(parent, "entry", child)
	parentChanges := parent.changeCounter
	childChanges := child.changeCounter
	parents := child.parents.count()

	parent.children.set(parent, "entry", child)

	if got := parent.children.len(); got != 1 {
		t.Fatalf("children len = %d, want 1", got)
	}
	if parent.changeCounter != parentChanges || child.changeCounter != childChanges {
		t.Fatalf("repeat registration changed counters: parent %d→%d child %d→%d", parentChanges, parent.changeCounter, childChanges, child.changeCounter)
	}
	if child.parents.count() != parents {
		t.Fatalf("repeat registration changed parent count: %d→%d", parents, child.parents.count())
	}
}

func TestIdentityRegistrationKeepsLookupAccountingForSameChild(t *testing.T) {
	var table mapIdentityTable
	table.initIdentityTable(1<<63, false)
	child := &Inode{stableAttr: StableAttr{Ino: 2}, nodeId: 2}

	winner, entry, evicted := table.registerNew(child.stableAttr, child, false, false)
	if winner != child || entry == nil || evicted != nil {
		t.Fatalf("first registration = winner %p entry %p evicted %p", winner, entry, evicted)
	}
	if child.kernelEntry != entry {
		t.Fatalf("cached kernel entry = %p, want %p", child.kernelEntry, entry)
	}
	winner, again, evicted := table.registerNew(child.stableAttr, child, false, false)
	if winner != child || again != entry || evicted != nil {
		t.Fatalf("repeat registration = winner %p entry %p evicted %p", winner, again, evicted)
	}
	if entry.lookupCount != 2 {
		t.Fatalf("lookup count = %d, want 2", entry.lookupCount)
	}
	if len(table.stableAttrs) != 1 || table.stableAttrs[table.dedupKey(child.stableAttr)] != child {
		t.Fatal("repeat registration changed stable identity mapping")
	}
}

func TestIdentityRegistrationKnownUniquePublishesOnLaterAlias(t *testing.T) {
	var table mapIdentityTable
	table.initIdentityTable(1<<63, false)
	child := &Inode{stableAttr: StableAttr{Ino: 2}, nodeId: 2}
	if winner, _, evicted := table.registerNew(child.stableAttr, child, false, true); winner != child || evicted != nil {
		t.Fatalf("known-unique registration = winner %p evicted %p", winner, evicted)
	}
	if len(table.stableAttrs) != 0 {
		t.Fatalf("known-unique registration published stable map: %d", len(table.stableAttrs))
	}
	if winner, _, evicted := table.registerNew(child.stableAttr, child, false, false); winner != child || evicted != nil {
		t.Fatalf("promotion registration = winner %p evicted %p", winner, evicted)
	}
	alias := &Inode{stableAttr: child.stableAttr, nodeId: 3}
	winner, _, evicted := table.registerNew(alias.stableAttr, alias, false, false)
	if winner != child || evicted != nil {
		t.Fatalf("alias registration = winner %p want %p evicted %p", winner, child, evicted)
	}
}

func TestIdentityRegistrationExistingKeepsLinkedChild(t *testing.T) {
	var bridge rawBridge
	bridge.ids.initIdentityTable(1<<63, false)
	parent := &Inode{stableAttr: StableAttr{Ino: 1, Mode: 0o040000}, nodeId: 1}
	parent.children.init()
	child := &Inode{stableAttr: StableAttr{Ino: 2}, nodeId: 2}
	bridge.ids.registerRoot(parent)
	if _, entry, evicted := bridge.ids.registerNew(child.stableAttr, child, false, false); entry == nil || evicted != nil {
		t.Fatalf("initial child registration = entry %p evicted %p", entry, evicted)
	}
	parent.children.set(parent, "entry", child)
	parentChanges := parent.changeCounter
	childChanges := child.changeCounter
	var out fuse.EntryOut
	if got := bridge.RegisterLookupExisting(parent, "entry", child, &out); got != fuse.OK {
		t.Fatalf("RegisterLookup status = %v", got)
	}
	if out.NodeId != child.nodeId || out.Ino != child.stableAttr.Ino {
		t.Fatalf("entry out = node %d ino %d, want node %d ino %d", out.NodeId, out.Ino, child.nodeId, child.stableAttr.Ino)
	}
	if parent.changeCounter != parentChanges {
		t.Fatalf("existing registration changed parent counter: %d→%d", parentChanges, parent.changeCounter)
	}
	if child.changeCounter != childChanges+1 {
		t.Fatalf("existing registration child counter = %d, want %d", child.changeCounter, childChanges+1)
	}
	if got := bridge.ids.nodes[child.nodeId].lookupCount; got != 2 {
		t.Fatalf("lookup count = %d, want 2", got)
	}
}

func TestIdentityRegistrationExistingByNameKeepsLinkedChild(t *testing.T) {
	var bridge rawBridge
	bridge.ids.initIdentityTable(1<<63, false)
	parent := &Inode{stableAttr: StableAttr{Ino: 1, Mode: 0o040000}, nodeId: 1}
	parent.children.init()
	child := &Inode{stableAttr: StableAttr{Ino: 2}, nodeId: 2}
	bridge.ids.registerRoot(parent)
	if _, entry, evicted := bridge.ids.registerNew(child.stableAttr, child, false, false); entry == nil || evicted != nil {
		t.Fatalf("initial child registration = entry %p evicted %p", entry, evicted)
	}
	parent.children.set(parent, "entry", child)
	var out fuse.EntryOut
	got, ok := bridge.RegisterLookupExistingByName(parent, "entry", child.stableAttr, &out)
	if !ok || got != child {
		t.Fatalf("existing-by-name registration = (%p, %v), want (%p, true)", got, ok, child)
	}
	if out.NodeId != child.nodeId || out.Ino != child.stableAttr.Ino {
		t.Fatalf("entry out = node %d ino %d, want node %d ino %d", out.NodeId, out.Ino, child.nodeId, child.stableAttr.Ino)
	}
	if got := bridge.ids.nodes[child.nodeId].lookupCount; got != 2 {
		t.Fatalf("lookup count = %d, want 2", got)
	}
	if got, ok := bridge.RegisterLookupExistingByName(parent, "entry", StableAttr{Ino: 3}, &out); ok || got != nil {
		t.Fatalf("mismatched existing-by-name registration = (%p, %v), want (nil, false)", got, ok)
	}
}

func TestIdentityRegistrationExistingByNamePointerOrders(t *testing.T) {
	first, second := &Inode{}, &Inode{}
	for _, pair := range [][2]*Inode{{first, second}, {second, first}} {
		var bridge rawBridge
		bridge.ids.initIdentityTable(1<<63, false)
		parent, child := pair[0], pair[1]
		parent.stableAttr = StableAttr{Ino: 1, Mode: 0o040000}
		parent.nodeId = 1
		parent.children.init()
		child.stableAttr = StableAttr{Ino: 2}
		child.nodeId = 2
		bridge.ids.registerRoot(parent)
		if _, entry, evicted := bridge.ids.registerNew(child.stableAttr, child, false, false); entry == nil || evicted != nil {
			t.Fatalf("initial child registration = entry %p evicted %p", entry, evicted)
		}
		parent.children.set(parent, "entry", child)
		var out fuse.EntryOut
		got, ok := bridge.RegisterLookupExistingByName(parent, "entry", child.stableAttr, &out)
		if !ok || got != child {
			t.Fatalf("pointer order %t registration = (%p, %v), want (%p, true)", nodeLess(parent, child), got, ok, child)
		}
	}
}

func TestIdentityRegistrationExistingBatchCreditsAndFillsEntries(t *testing.T) {
	var bridge rawBridge
	bridge.ids.initIdentityTable(1<<63, false)
	timeout := 3 * time.Second
	bridge.options.EntryTimeout = &timeout
	bridge.options.AttrTimeout = &timeout
	parent := &Inode{stableAttr: StableAttr{Ino: 1, Mode: 0o040000}, nodeId: 1}
	parent.children.init()
	first := &Inode{stableAttr: StableAttr{Ino: 2}, nodeId: 2}
	second := &Inode{stableAttr: StableAttr{Ino: 3}, nodeId: 3}
	bridge.ids.registerRoot(parent)
	for _, child := range []*Inode{first, second} {
		if _, entry, evicted := bridge.ids.registerNew(child.stableAttr, child, false, false); entry == nil || evicted != nil {
			t.Fatalf("initial child registration = entry %p evicted %p", entry, evicted)
		}
	}
	parent.children.set(parent, "first", first)
	parent.children.set(parent, "first-alias", first)
	parent.children.set(parent, "second", second)
	outs := [3]fuse.EntryOut{}
	requests := []LookupExistingBatchRequest{
		{Name: "first", Stable: first.stableAttr, Out: &outs[0]},
		{Name: "first-alias", Stable: first.stableAttr, Out: &outs[1]},
		{Name: "second", Stable: second.stableAttr, Out: &outs[2]},
	}
	results := make([]LookupExistingBatchResult, len(requests))
	if status := bridge.RegisterLookupExistingBatch(parent, requests, results); status != fuse.OK {
		t.Fatalf("batch registration status = %v", status)
	}
	for i, child := range []*Inode{first, first, second} {
		if !results[i].Registered || results[i].Child != child {
			t.Fatalf("result[%d] = %+v, want registered child %p", i, results[i], child)
		}
		if outs[i].NodeId != child.nodeId || outs[i].Ino != child.stableAttr.Ino {
			t.Fatalf("entry out[%d] = node %d ino %d, want node %d ino %d", i, outs[i].NodeId, outs[i].Ino, child.nodeId, child.stableAttr.Ino)
		}
		if outs[i].EntryTimeout() != timeout || outs[i].AttrTimeout() != timeout {
			t.Fatalf("timeouts[%d] = entry %v attr %v, want %v", i, outs[i].EntryTimeout(), outs[i].AttrTimeout(), timeout)
		}
		want := uint64(2)
		if child == first {
			want = 3
		}
		if got := bridge.ids.nodes[child.nodeId].lookupCount; got != want {
			t.Fatalf("lookup count[%d] = %d, want %d", i, got, want)
		}
	}
}

func TestIdentityRegistrationExistingBatchRejectsReplacedAndMalformed(t *testing.T) {
	var bridge rawBridge
	bridge.ids.initIdentityTable(1<<63, false)
	parent := &Inode{stableAttr: StableAttr{Ino: 1, Mode: 0o040000}, nodeId: 1}
	parent.children.init()
	old := &Inode{stableAttr: StableAttr{Ino: 2}, nodeId: 2}
	current := &Inode{stableAttr: StableAttr{Ino: 3}, nodeId: 3}
	bridge.ids.registerRoot(parent)
	for _, child := range []*Inode{old, current} {
		if _, entry, evicted := bridge.ids.registerNew(child.stableAttr, child, false, false); entry == nil || evicted != nil {
			t.Fatalf("initial child registration = entry %p evicted %p", entry, evicted)
		}
	}
	parent.children.set(parent, "entry", current)
	out := fuse.EntryOut{}
	requests := []LookupExistingBatchRequest{
		{Name: "entry", Stable: old.stableAttr, Out: &out},
		{Name: "missing", Stable: old.stableAttr, Out: &out},
	}
	results := make([]LookupExistingBatchResult, len(requests))
	if status := bridge.RegisterLookupExistingBatch(parent, requests, results); status != fuse.OK {
		t.Fatalf("batch rejection status = %v", status)
	}
	if results[0].Registered || results[1].Registered {
		t.Fatalf("replaced/missing entries registered: %+v", results)
	}
	if got := bridge.ids.nodes[old.nodeId].lookupCount; got != 1 {
		t.Fatalf("old lookup count = %d, want 1", got)
	}
	if status := bridge.RegisterLookupExistingBatch(parent, requests, nil); status != fuse.EINVAL {
		t.Fatalf("short results status = %v, want EINVAL", status)
	}
}

func TestIdentityRegistrationExistingRejectsReplacedChild(t *testing.T) {
	var bridge rawBridge
	bridge.ids.initIdentityTable(1<<63, false)
	parent := &Inode{stableAttr: StableAttr{Ino: 1, Mode: 0o040000}, nodeId: 1}
	parent.children.init()
	old := &Inode{stableAttr: StableAttr{Ino: 2}, nodeId: 2}
	newChild := &Inode{stableAttr: StableAttr{Ino: 3}, nodeId: 3}
	bridge.ids.registerRoot(parent)
	if _, entry, evicted := bridge.ids.registerNew(old.stableAttr, old, false, false); entry == nil || evicted != nil {
		t.Fatalf("old registration = entry %p evicted %p", entry, evicted)
	}
	if _, entry, evicted := bridge.ids.registerNew(newChild.stableAttr, newChild, false, false); entry == nil || evicted != nil {
		t.Fatalf("new registration = entry %p evicted %p", entry, evicted)
	}
	parent.children.set(parent, "entry", newChild)
	var out fuse.EntryOut
	if got := bridge.RegisterLookupExisting(parent, "entry", old, &out); got != fuse.EAGAIN {
		t.Fatalf("replaced child status = %v, want EAGAIN", got)
	}
	if got := bridge.ids.nodes[old.nodeId].lookupCount; got != 1 {
		t.Fatalf("old lookup count = %d, want 1", got)
	}
}

func TestIdentityRegistrationForgetClearsCachedEntry(t *testing.T) {
	var table mapIdentityTable
	table.initIdentityTable(1<<63, false)
	child := &Inode{stableAttr: StableAttr{Ino: 2}, nodeId: 2}
	_, entry, evicted := table.registerNew(child.stableAttr, child, false, false)
	if entry == nil || evicted != nil {
		t.Fatalf("registration = entry %p evicted %p", entry, evicted)
	}
	table.forget(child)
	if child.kernelEntry != nil {
		t.Fatalf("cached kernel entry survived forget: %p", child.kernelEntry)
	}
	if got := table.registerExisting(child); got != nil {
		t.Fatalf("stale cached entry registered after forget: %p", got)
	}
}
