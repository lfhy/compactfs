package fuse

import (
	"context"
	"testing"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func metadataFixture(t *testing.T) (*Node, gofuse.RawFileSystem) {
	t.Helper()
	ctx := context.Background()
	engine := meta.NewMemoryEngine()
	ns, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	storage, err := core.New(core.Config{Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, Read: &core.ReadConfig{}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := storage.Close(); err != nil {
			t.Error(err)
		}
		_ = engine.Close()
	})
	entry, err := ns.Get(1)
	if err != nil {
		t.Fatal(err)
	}
	root := &Node{FS: storage, Entry: entry}
	raw := fusefs.NewNodeFS(root, &fusefs.Options{})
	return root, raw
}

func TestKernelForgetReleasesMetadataNode(t *testing.T) {
	root, raw := metadataFixture(t)
	entry, err := root.FS.Namespace().Create(context.Background(), 1, "file", meta.KindFile, 0644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	out := gofuse.EntryOut{}
	if status := raw.Lookup(nil, &gofuse.InHeader{NodeId: 1}, "file", &out); !status.Ok() {
		t.Fatal(status)
	}
	if out.Ino != entry.Inode || root.GetChild("file") == nil {
		t.Fatal("lookup did not register stable inode")
	}
	raw.Forget(out.NodeId, 1)
	if root.GetChild("file") != nil {
		t.Fatal("FORGET retained an unreferenced metadata adapter")
	}
	if _, err := root.FS.Namespace().Get(entry.Inode); err != nil {
		t.Fatalf("forget removed persisted inode: %v", err)
	}
	again := gofuse.EntryOut{}
	if status := raw.Lookup(nil, &gofuse.InHeader{NodeId: 1}, "file", &again); !status.Ok() || again.Ino != entry.Inode {
		t.Fatalf("lookup after forget: %v %+v", status, again)
	}
}
