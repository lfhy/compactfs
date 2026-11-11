package core

import (
	"context"
	"errors"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestNewPersistsAndChecksVolumeFormat(t *testing.T) {
	ctx := context.Background()
	engine := meta.NewMemoryEngine()
	namespace, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	config := Config{
		Namespace: namespace,
		Chunks:    &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		ChunkSize: 64 << 10,
		Read:      &ReadConfig{Workers: 2},
	}
	storage, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	if got := storage.Format().ChunkSize; got != 64<<10 {
		t.Fatalf("format chunk size = %d", got)
	}
	config.ChunkSize = 128 << 10
	if _, err := New(config); err == nil {
		t.Fatal("different chunk size did not conflict with the persisted volume format")
	}
}

func TestNewRejectsReferencedCodecWithoutDecoder(t *testing.T) {
	ctx := context.Background()
	engine := meta.NewMemoryEngine()
	namespace, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	config := Config{
		Namespace: namespace,
		Chunks:    &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		ChunkSize: 64 << 10,
		Read:      &ReadConfig{Workers: 2},
	}
	storage, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.Close(); err != nil {
		t.Fatal(err)
	}
	snapshot := namespace.Snapshot()
	snapshot.Dentries = nil // this fixture constructs a new single-name image
	snapshot.Entries[2] = meta.Entry{Inode: 2, Parent: 1, Name: "future", Kind: meta.KindFile, Mode: 0o644, Size: 4,
		Chunks: []chunk.Ref{{Hash: chunk.Hash([]byte("data")), RawSize: 4, StoredSize: 4, Codec: "future-codec"}}}
	snapshot.NextInode = 3
	if err := namespace.Store().Save(ctx, snapshot); err != nil {
		t.Fatal(err)
	}
	if err := namespace.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := New(config); err == nil || !errors.Is(err, chunk.ErrUnknownCodec) {
		t.Fatalf("mount with unavailable decoder error = %v", err)
	}
}
