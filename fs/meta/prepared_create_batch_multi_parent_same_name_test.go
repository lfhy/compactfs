package meta

import "testing"

func TestPrepareCreateBatchMultiParentAllowsSameNameInDifferentDirectories(t *testing.T) {
	ns, _, _ := newPreparedModificationFixture(t)
	dir, err := ns.Create(t.Context(), 1, "multi-parent-same-name-dir", KindDirectory, 0o755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	preparer, err := ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	batch, err := preparer.PrepareSizedBatchMultiParent(t.Context(), []CreateBatchItem{
		{Parent: 1, Name: "same-name", Size: 1},
		{Parent: dir.Inode, Name: "same-name", Size: 2},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	entries := batch.Entries()
	if len(entries) != 2 || entries[0].Parent != 1 || entries[1].Parent != dir.Inode {
		t.Fatalf("entries=%+v", entries)
	}
	batch.Abort()
	if _, err := ns.LookupAttr(1, "same-name"); err == nil {
		t.Fatal("aborted batch left a root name")
	}
	if _, err := ns.LookupAttr(dir.Inode, "same-name"); err == nil {
		t.Fatal("aborted batch left a directory name")
	}
}
