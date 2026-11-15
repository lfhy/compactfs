package fs

import (
	"testing"

	"github.com/hanwen/go-fuse/v2/fuse"
)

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

	winner, entry, evicted := table.registerNew(child.stableAttr, child, false)
	if winner != child || entry == nil || evicted != nil {
		t.Fatalf("first registration = winner %p entry %p evicted %p", winner, entry, evicted)
	}
	winner, again, evicted := table.registerNew(child.stableAttr, child, false)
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

func TestIdentityRegistrationExistingKeepsLinkedChild(t *testing.T) {
	var bridge rawBridge
	bridge.ids.initIdentityTable(1<<63, false)
	parent := &Inode{stableAttr: StableAttr{Ino: 1, Mode: 0o040000}, nodeId: 1}
	parent.children.init()
	child := &Inode{stableAttr: StableAttr{Ino: 2}, nodeId: 2}
	bridge.ids.registerRoot(parent)
	if _, entry, evicted := bridge.ids.registerNew(child.stableAttr, child, false); entry == nil || evicted != nil {
		t.Fatalf("initial child registration = entry %p evicted %p", entry, evicted)
	}
	parent.children.set(parent, "entry", child)
	parentChanges := parent.changeCounter
	childChanges := child.changeCounter
	var out fuse.EntryOut
	if got := bridge.RegisterLookup(parent, "entry", child, &out); got != fuse.OK {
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

func TestRegisterLookupBatchMatchesIndividualRegistration(t *testing.T) {
	var bridge rawBridge
	bridge.ids.initIdentityTable(1<<63, false)
	parent := &Inode{stableAttr: StableAttr{Ino: 1, Mode: 0o040000}, nodeId: 1}
	parent.children.init()
	bridge.ids.registerRoot(parent)
	children := []*Inode{
		{stableAttr: StableAttr{Ino: 2}, nodeId: 2},
		{stableAttr: StableAttr{Ino: 3}, nodeId: 3},
	}
	outs := []*fuse.EntryOut{{}, {}}
	status := bridge.RegisterLookupBatch(parent, []LookupRegistration{
		{Name: "first", Child: children[0], Out: outs[0]},
		{Name: "second", Child: children[1], Out: outs[1]},
	})
	if status != fuse.OK {
		t.Fatalf("RegisterLookupBatch status = %v", status)
	}
	for i, name := range []string{"first", "second"} {
		if got := parent.GetChild(name); got != children[i] {
			t.Fatalf("child %q = %p, want %p", name, got, children[i])
		}
		if outs[i].NodeId != children[i].nodeId || outs[i].Ino != children[i].stableAttr.Ino {
			t.Fatalf("entry %q = node %d ino %d, want node %d ino %d", name, outs[i].NodeId, outs[i].Ino, children[i].nodeId, children[i].stableAttr.Ino)
		}
		if got := bridge.ids.nodes[children[i].nodeId].lookupCount; got != 1 {
			t.Fatalf("lookup count for %q = %d, want 1", name, got)
		}
	}
}

func TestRegisterLookupBatchRejectsMalformedInputBeforeMutation(t *testing.T) {
	var bridge rawBridge
	bridge.ids.initIdentityTable(1<<63, false)
	parent := &Inode{stableAttr: StableAttr{Ino: 1, Mode: 0o040000}, nodeId: 1}
	parent.children.init()
	bridge.ids.registerRoot(parent)
	child := &Inode{stableAttr: StableAttr{Ino: 2}, nodeId: 2}
	out := &fuse.EntryOut{}
	status := bridge.RegisterLookupBatch(parent, []LookupRegistration{
		{Name: "valid", Child: child, Out: out},
		{Name: ".", Child: child, Out: out},
	})
	if status != fuse.EINVAL {
		t.Fatalf("malformed batch status = %v, want EINVAL", status)
	}
	if parent.GetChild("valid") != nil || len(bridge.ids.nodes) != 1 {
		t.Fatalf("malformed batch partially registered a child")
	}
}
