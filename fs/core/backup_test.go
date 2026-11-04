package core

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestSnapshotRestoresAfterMetadataAndRawCacheLoss(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	name := filepath.Join(root, "metadata.db")
	e, err := meta.OpenBolt(name, meta.BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ns, err := meta.OpenNamespace(ctx, e)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := writer.Open(filepath.Join(root, "raw"), 64<<10, name)
	if err != nil {
		t.Fatal(err)
	}
	objects := backend.NewMemory()
	f, err := New(Config{Namespace: ns, Chunks: &chunk.Store{Backend: objects, Codec: codec.Raw{}}, Staging: raw, ChunkSize: 1024, Workers: 1, Read: &ReadConfig{}})
	if err != nil {
		t.Fatal(err)
	}
	// Keep normal upload workers stopped so the test exercises snapshot raw
	// normalization rather than accidentally backing up already clean data.
	f.stagedQueue.stop()
	file, err := f.CreateFile(ctx, 1, "recover", 0)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte("recoverable snapshot\n"), 120)
	if _, err := file.WriteAt(ctx, want, 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(ctx, false); err != nil {
		t.Fatal(err)
	}
	entry, err := ns.Get(file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	if entry.Chunks[0].Codec != chunk.StagedCodec {
		t.Fatal("test has no dirty data")
	}
	store := meta.BackupStore{Backend: objects, VolumeID: ns.VolumeID()}
	info, err := store.Create(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	if _, err := meta.RestoreBoltBackup(ctx, objects, info, name); err != nil {
		t.Fatal(err)
	}
	e, err = meta.OpenBolt(name, meta.BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ns, err = meta.OpenNamespace(ctx, e)
	if err != nil {
		t.Fatal(err)
	}
	f, err = New(Config{Namespace: ns, Chunks: &chunk.Store{Backend: objects, Codec: codec.Raw{}}, ChunkSize: 1024, Read: &ReadConfig{}})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	file, err = f.OpenFile(ctx, 1, "recover")
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if _, err := file.ReadAt(ctx, got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("restored bytes differ after cache loss")
	}
}
