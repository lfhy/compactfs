package meta

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
)

type renameFailureEngine struct {
	Engine
	failure error
}

func (e *renameFailureEngine) Update(ctx context.Context, change func(Tx) error) error {
	if e.failure != nil {
		return e.failure
	}
	return e.Engine.Update(ctx, change)
}

func TestRenameReplaceAtomicAndRecoverable(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metadata.log")
	log, err := OpenLog(path, LogOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	engine := &renameFailureEngine{Engine: log}
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	source, err := ns.Create(ctx, 1, "source", KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	target, err := ns.Create(ctx, 1, "target", KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	source.Chunks = []chunk.Ref{{Hash: chunk.Hash([]byte("new")), RawSize: 3, StoredSize: 3, Codec: "raw"}}
	target.Chunks = []chunk.Ref{{Hash: chunk.Hash([]byte("old")), RawSize: 3, StoredSize: 3, Codec: "raw"}}
	if err := ns.Update(ctx, source); err != nil {
		t.Fatal(err)
	}
	if err := ns.Update(ctx, target); err != nil {
		t.Fatal(err)
	}
	engine.failure = errors.New("transaction unavailable")
	if _, err := ns.RenameReplace(ctx, source.Inode, 1, "target"); !errors.Is(err, engine.failure) {
		t.Fatal(err)
	}
	for name, want := range map[string]uint64{"source": source.Inode, "target": target.Inode} {
		entry, err := ns.Lookup(1, name)
		if err != nil || entry.Inode != want {
			t.Fatalf("failed rename changed %s: %+v %v", name, entry, err)
		}
	}
	engine.failure = nil
	removed, err := ns.RenameReplace(ctx, source.Inode, 1, "target")
	if err != nil || removed.Inode != target.Inode || removed.Chunks[0] != target.Chunks[0] {
		t.Fatalf("removed target: %+v %v", removed, err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	log, err = OpenLog(path, LogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	ns, err = OpenNamespace(ctx, log)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := ns.Lookup(1, "target")
	if err != nil || entry.Inode != source.Inode || entry.Chunks[0] != source.Chunks[0] || !entry.ModTime.Equal(source.ModTime) {
		t.Fatalf("recovered target: %+v %v", entry, err)
	}
	if _, err := ns.Lookup(1, "source"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old name: %v", err)
	}
	if _, err := ns.Get(target.Inode); !errors.Is(err, ErrNotFound) {
		t.Fatalf("replaced inode: %v", err)
	}
	if err := ns.Store().Engine.View(ctx, func(tx ReadTx) error {
		return tx.ForEach([]byte(chunksBucket), inodeKey(target.Inode), func(_, _ []byte) error {
			t.Error("replaced inode retained chunk records")
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
}

func TestRenameRejectsCyclesAndIncompatibleTargets(t *testing.T) {
	ctx := context.Background()
	ns, err := OpenNamespace(ctx, NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	create := func(parent uint64, name string, kind Kind) Entry {
		t.Helper()
		entry, err := ns.Create(ctx, parent, name, kind, 0o755, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		return entry
	}
	dir := create(1, "dir", KindDirectory)
	child := create(dir.Inode, "child", KindDirectory)
	file := create(1, "file", KindFile)
	empty := create(1, "empty", KindDirectory)
	for _, tc := range []struct {
		inode, parent uint64
		name          string
		want          error
	}{
		{dir.Inode, child.Inode, "loop", ErrInvalidMove},
		{dir.Inode, 1, "file", ErrNotDirectory},
		{file.Inode, 1, "empty", ErrIsDirectory},
		{empty.Inode, 1, "dir", ErrNotEmpty},
	} {
		if _, err := ns.RenameReplace(ctx, tc.inode, tc.parent, tc.name); !errors.Is(err, tc.want) {
			t.Fatalf("rename %d to %s: %v; want %v", tc.inode, tc.name, err, tc.want)
		}
	}
	if err := ns.Rename(ctx, dir.Inode, child.Inode, "loop"); !errors.Is(err, ErrInvalidMove) {
		t.Fatalf("nonreplacing rename cycle: %v", err)
	}
	if removed, err := ns.RenameReplace(ctx, child.Inode, 1, "empty"); err != nil || removed.Inode != empty.Inode {
		t.Fatalf("replace empty directory: %+v, %v", removed, err)
	}
}
