package metadata

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/chunk"
)

type noScanEngine struct {
	Engine
	fail bool
}
type noScanTx struct{ Tx }

func (tx noScanTx) ForEach([]byte, []byte, func([]byte, []byte) error) error {
	return errors.New("unexpected bucket scan")
}
func (e *noScanEngine) Update(ctx context.Context, fn func(Tx) error) error {
	if e.fail {
		return errors.New("injected transaction failure")
	}
	return e.Engine.Update(ctx, func(tx Tx) error { return fn(noScanTx{tx}) })
}

func TestNamespaceRemoveUsesManifestAndPreservesAtomicReplay(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "meta.log")
	engine, err := OpenLog(path, LogOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	other, err := ns.Create(ctx, 1, "other", KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	victim, err := ns.Create(ctx, 1, "victim", KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range []*Entry{&other, &victim} {
		entry.Chunks = []chunk.Ref{{Hash: "first", RawSize: 4, StoredSize: 4, Codec: "raw"}, {}, {Hash: "last", RawSize: 2, StoredSize: 2, Codec: "raw"}}
		entry.Size = 10
		if err = ns.Update(ctx, *entry); err != nil {
			t.Fatal(err)
		}
	}
	guard := &noScanEngine{Engine: engine}
	ns.store.Engine = guard
	empty, err := ns.Create(ctx, 1, "empty", KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err = ns.Remove(ctx, empty.Inode); err != nil {
		t.Fatal(err)
	}
	guard.fail = true
	if err = ns.Remove(ctx, victim.Inode); err == nil {
		t.Fatal("failed transaction was published")
	}
	if _, err = ns.Get(victim.Inode); err != nil {
		t.Fatal("rollback lost inode")
	}
	guard.fail = false
	if err = ns.Remove(ctx, victim.Inode); err != nil {
		t.Fatal(err)
	}
	if err = engine.Close(); err != nil {
		t.Fatal(err)
	}
	engine, err = OpenLog(path, LogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	ns, err = OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = ns.Get(victim.Inode); !errors.Is(err, ErrNotFound) {
		t.Fatalf("removed inode replayed: %v", err)
	}
	got, err := ns.Get(other.Inode)
	if err != nil || len(got.Chunks) != 3 || got.Chunks[2] != other.Chunks[2] {
		t.Fatalf("unrelated file changed: %+v %v", got, err)
	}
	if err = engine.View(ctx, func(tx ReadTx) error {
		return tx.ForEach([]byte(chunksBucket), inodeKey(victim.Inode), func(_, _ []byte) error { t.Error("removed chunk survived replay"); return nil })
	}); err != nil {
		t.Fatal(err)
	}
}
