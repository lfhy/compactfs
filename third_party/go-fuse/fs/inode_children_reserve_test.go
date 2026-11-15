package fs

import "testing"

func TestInodeChildrenReservePreservesEntriesAndOrdering(t *testing.T) {

	parent := &Inode{}
	parent.children.init()
	first := &Inode{}
	second := &Inode{}
	parent.children.set(parent, "first", first)
	parent.children.set(parent, "second", second)

	parent.children.reserve(128)
	if got := parent.children.get("first"); got != first {
		t.Fatalf("first child = %p, want %p", got, first)
	}
	if got := parent.children.get("second"); got != second {
		t.Fatalf("second child = %p, want %p", got, second)
	}
	if got := parent.children.list(); len(got) != 2 || got[0].Name != "first" || got[1].Name != "second" {
		t.Fatalf("reserved ordering = %#v, want first, second", got)
	}
	if cap(parent.children.children) < 128 {
		t.Fatalf("children capacity = %d, want at least 128", cap(parent.children.children))
	}

	third := &Inode{}
	parent.children.set(parent, "third", third)
	if got := parent.children.list(); len(got) != 3 || got[2].Name != "third" {
		t.Fatalf("append after reserve = %#v, want third at index 2", got)
	}
	parent.children.del(parent, "second")
	if got := parent.children.get("second"); got != nil {
		t.Fatalf("deleted child = %p, want nil", got)
	}
	if got := parent.children.get("first"); got != first {
		t.Fatalf("first child after delete = %p, want %p", got, first)
	}
}
