package meta

import (
	"testing"
)

func TestPrepareCreateBatchMultiParentUsesOnePayloadAcrossDirectories(t *testing.T) {
	ns, engine, _ := newPreparedModificationFixture(t)
	dir, err := ns.Create(t.Context(), 1, "multi-parent-dir", KindDirectory, 0o755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	preparer, err := ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	items := []CreateBatchItem{
		{Parent: 1, Name: "multi-parent-a", Size: 11},
		{Parent: dir.Inode, Name: "multi-parent-b", Size: 22},
		{Parent: 1, Name: "multi-parent-c", Size: 33},
	}
	batch, err := preparer.PrepareSizedBatchMultiParent(t.Context(), items, nil)
	if err != nil {
		t.Fatal(err)
	}
	if batch.Len() != len(items) || len(batch.Payload()) == 0 {
		t.Fatalf("len=%d payload=%d", batch.Len(), len(batch.Payload()))
	}
	entries := batch.Entries()
	for index, entry := range entries {
		if entry.Parent != items[index].Parent || entry.Name != items[index].Name {
			t.Fatalf("entry %d=%+v want parent=%d name=%q", index, entry, items[index].Parent, items[index].Name)
		}
		if index > 0 && entry.Inode != entries[index-1].Inode+1 {
			t.Fatalf("non-contiguous inodes: %+v", entries)
		}
	}
	for _, item := range items {
		if _, err := ns.LookupAttr(item.Parent, item.Name); err == nil {
			t.Fatalf("prepare published %q", item.Name)
		}
	}
	if err := batch.Bind(41); err != nil {
		t.Fatal(err)
	}
	if err := ApplyReplication(t.Context(), engine.Engine, "namespace", 41, batch.Payload()); err != nil {
		t.Fatal(err)
	}
	if err := batch.Publish(41); err != nil {
		t.Fatal(err)
	}
	for index, item := range items {
		got, err := ns.LookupAttr(item.Parent, item.Name)
		if err != nil {
			t.Fatalf("lookup %q in %d: %v", item.Name, item.Parent, err)
		}
		if got.Inode != entries[index].Inode || got.Size != item.Size {
			t.Fatalf("published %q=%+v want inode=%d size=%d", item.Name, got, entries[index].Inode, item.Size)
		}
	}
	reopened, err := OpenNamespace(t.Context(), engine.Engine)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		if _, err := reopened.LookupAttr(item.Parent, item.Name); err != nil {
			t.Fatalf("reopen lookup %q in %d: %v", item.Name, item.Parent, err)
		}
	}
}

func TestPrepareCreateBatchMultiParentRejectsDuplicateInSameDirectory(t *testing.T) {
	ns, _, _ := newPreparedModificationFixture(t)
	dir, err := ns.Create(t.Context(), 1, "multi-parent-dup-dir", KindDirectory, 0o755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	preparer, err := ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_, err = preparer.PrepareSizedBatchMultiParent(t.Context(), []CreateBatchItem{
		{Parent: 1, Name: "same-name", Size: 1},
		{Parent: dir.Inode, Name: "same-name", Size: 1},
		{Parent: 1, Name: "same-name", Size: 1},
	}, nil)
	if err != ErrExists {
		t.Fatalf("duplicate in one parent error=%v want=%v", err, ErrExists)
	}
	if _, err := ns.LookupAttr(1, "same-name"); err == nil {
		t.Fatal("rejected batch reserved a name")
	}
	if _, err := ns.LookupAttr(dir.Inode, "same-name"); err == nil {
		t.Fatal("rejected batch reserved a name in the other parent")
	}
}
