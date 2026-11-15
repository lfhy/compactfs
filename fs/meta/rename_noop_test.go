package meta

import (
	"context"
	"testing"
)

func TestRenameSameInodeNoopDoesNotAdvanceWriteSequence(t *testing.T) {
	ctx := context.Background()
	engine := NewMemoryEngine()
	defer engine.Close()
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	file, err := ns.Create(ctx, 1, "file", KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ns.Link(ctx, file.Inode, 1, "alias"); err != nil {
		t.Fatal(err)
	}
	before := ns.writeSequence.Load()
	if _, err := ns.RenameEntry(ctx, 1, "file", 1, "alias"); err != nil {
		t.Fatal(err)
	}
	if got := ns.writeSequence.Load(); got != before {
		t.Fatalf("same-inode rename advanced write sequence: got %d, want %d", got, before)
	}
	for _, name := range []string{"file", "alias"} {
		entry, err := ns.LookupAttr(1, name)
		if err != nil || entry.Inode != file.Inode {
			t.Fatalf("same-inode rename changed %q: %+v %v", name, entry, err)
		}
	}
}
