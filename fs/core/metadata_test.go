package core

import (
	"context"
	"path/filepath"
	"sync"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestOwnedMetadataClosesOnFailureAndConcurrentClose(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			options := meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: kind, CacheBytes: 8 << 20}
			newConfig := func(size int) Config {
				return Config{Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, ChunkSize: size, Read: &ReadConfig{}}
			}
			storage, err := New(newConfig(64<<10), option.WithMetadata(options))
			if err != nil {
				t.Fatal(err)
			}
			var wg sync.WaitGroup
			for range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if err := storage.Close(); err != nil {
						t.Error(err)
					}
				}()
			}
			wg.Wait()
			if _, err := New(newConfig(128<<10), option.WithMetadata(options)); err == nil {
				t.Fatal("accepted a different volume format")
			}
			engine, err := meta.Open(options)
			if err != nil {
				t.Fatalf("constructor failure retained DB: %v", err)
			}
			defer engine.Close()
			namespace, err := meta.OpenNamespace(context.Background(), engine)
			if err != nil {
				t.Fatal(err)
			}
			storage, err = New(newConfig(64<<10), option.WithNamespace(namespace))
			if err != nil {
				t.Fatal(err)
			}
			if err := storage.Close(); err != nil {
				t.Fatal(err)
			}
			if err := engine.View(context.Background(), func(meta.ReadTx) error { return nil }); err != nil {
				t.Fatalf("core closed caller-owned metadata: %v", err)
			}
		})
	}
}
