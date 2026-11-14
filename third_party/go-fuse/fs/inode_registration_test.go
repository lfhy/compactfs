package fs

import "testing"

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
