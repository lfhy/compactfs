package core

import (
	"errors"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestPreparedCreateFileBatchMultiParentPublishesHandlesAcrossDirectories(t *testing.T) {
	fs, engine := newPreparedCreateFixture(t)
	dir, err := fs.namespace.Create(t.Context(), 1, "core-multi-parent-dir", meta.KindDirectory, 0o755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	items := []CreateFileBatchItem{
		{Parent: 1, Name: "core-multi-a", Size: 1024},
		{Parent: dir.Inode, Name: "core-multi-b", Size: 2048},
		{Parent: 1, Name: "core-multi-c", Size: 0},
	}
	plan, err := fs.PrepareCreateFileBatchMultiParent(t.Context(), items)
	if err != nil {
		t.Fatal(err)
	}
	entries := plan.Entries()
	if len(entries) != len(items) || len(plan.Payload()) == 0 {
		t.Fatalf("entries=%d payload=%d", len(entries), len(plan.Payload()))
	}
	for index, entry := range entries {
		if entry.Parent != items[index].Parent || entry.Name != items[index].Name {
			t.Fatalf("entry %d=%+v want parent=%d name=%q", index, entry, items[index].Parent, items[index].Name)
		}
	}
	if got := fs.quota.UsageBytes(); got != 3072 {
		t.Fatalf("provisional quota=%d want=3072", got)
	}
	if err := plan.Bind(29); err != nil {
		t.Fatal(err)
	}
	if err := meta.ApplyReplication(t.Context(), engine.Engine, "namespace", 29, plan.Payload()); err != nil {
		t.Fatal(err)
	}
	files, err := plan.Publish(29)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != len(items) {
		t.Fatalf("handles=%d want=%d", len(files), len(items))
	}
	for index, item := range items {
		entry, err := fs.Lookup(t.Context(), item.Parent, item.Name)
		if err != nil {
			t.Fatalf("lookup %q in %d: %v", item.Name, item.Parent, err)
		}
		if entry.Inode != entries[index].Inode || entry.Size != item.Size {
			t.Fatalf("lookup %q=%+v want inode=%d size=%d", item.Name, entry, entries[index].Inode, item.Size)
		}
		if files[index].Inode() != entry.Inode {
			t.Fatalf("handle %q inode=%d want=%d", item.Name, files[index].Inode(), entry.Inode)
		}
	}
	if got := fs.quota.UsageBytes(); got != 3072 {
		t.Fatalf("published quota=%d want=3072", got)
	}
	if _, err := plan.Publish(29); !errors.Is(err, meta.ErrPreparedModificationConsumed) {
		t.Fatalf("second Publish error=%v", err)
	}
}
