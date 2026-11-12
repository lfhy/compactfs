package option_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/codec"
	compactafero "github.com/lfhy/compactfs/export/afero"
	"github.com/lfhy/compactfs/export/blk"
	compactfuse "github.com/lfhy/compactfs/export/fuse"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

const testWindow = 64 << 10

type gatedEncoder struct {
	codec.Codec
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (g *gatedEncoder) Encode(ctx context.Context, data []byte, output io.Writer) (codec.Stats, error) {
	g.once.Do(func() { close(g.entered) })
	select {
	case <-g.release:
	case <-ctx.Done():
		return codec.Stats{}, ctx.Err()
	}
	return g.Codec.Encode(ctx, data, output)
}

// All exports consume the same reusable options. Their default adapter sync
// settings must not weaken the shared backend boundary. FUSE is exercised via
// its actual Node/Handle methods, without mounting or requiring /dev/fuse.
func TestSharedOptionsAcrossExportsAndBackendRecovery(t *testing.T) {
	data := make([]byte, 2*testWindow)
	_, _ = rand.New(rand.NewSource(734)).Read(data)
	for i := 0; i < len(data); i += 2048 {
		clear(data[i : i+1024])
	}
	policies := []struct {
		name string
		mode chunk.ChunkingOptions
	}{
		{name: "default-fixed"},
		{name: "explicit-fixed", mode: chunk.ChunkingOptions{Mode: chunk.Fixed}},
		{name: "fastcdc", mode: chunk.ChunkingOptions{Mode: chunk.FastCDC, MinSize: 1024, AvgSize: 4096, MaxSize: 16384}},
	}
	for _, engineKind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		for _, policy := range policies {
			// No export-specific storage option lists or reconfiguration.
			shared := []option.Option{
				option.WithChunkSize(testWindow), option.WithChunking(policy.mode),
				option.WithDirectoryPageSize(17), option.WithWorkers(2), option.WithWriteQueue(4),
				option.WithRead(option.ReadConfig{}), option.WithQuotaBytes(1 << 20),
				option.WithSyncBackend(true),
				option.WithMetadataBackup(option.MetadataBackupConfig{Interval: time.Hour, Timeout: 5 * time.Second, Retention: 2}),
			}
			for _, kind := range []string{"afero", "fuse", "blk"} {
				t.Run(engineKind+"/"+policy.name+"/"+kind, func(t *testing.T) {
					ctx := context.Background()
					root := t.TempDir()
					objects := backend.NewMemory()
					gzip, err := codec.NewGzip(1)
					if err != nil {
						t.Fatal(err)
					}
					gate := &gatedEncoder{Codec: gzip, entered: make(chan struct{}), release: make(chan struct{})}
					filename := filepath.Join(root, "metadata")
					configured := append(append([]option.Option(nil), shared...), option.WithMetadata(meta.Options{Path: filename, Engine: engineKind, CacheBytes: 8 << 20}))
					storage, closeStorage := openStorage(t, filename, objects, gate, true, configured)
					if storage.StatsSnapshot().MetadataEngine != engineKind {
						t.Fatal("wrong metadata engine")
					}
					if storage.DirectoryPageSize() != 17 {
						t.Fatal("shared directory option was not applied")
					}
					write, _, closeExport := openExport(t, kind, storage, true)
					var once sync.Once
					unblock := func() { once.Do(func() { close(gate.release) }) }
					t.Cleanup(unblock)
					done := make(chan error, 1)
					go func() { done <- write(data) }()
					select {
					case <-gate.entered:
					case <-time.After(3 * time.Second):
						t.Fatal("encoding did not start")
					}
					select {
					case err := <-done:
						t.Fatalf("export weakened the shared sync boundary: %v", err)
					case <-time.After(20 * time.Millisecond):
					}
					unblock()
					select {
					case err := <-done:
						if err != nil {
							t.Fatal(err)
						}
					case <-time.After(3 * time.Second):
						t.Fatal("sync did not complete after encoding resumed")
					}
					var cdc bool
					for _, entry := range storage.Namespace().Snapshot().Entries {
						for _, ref := range entry.Chunks {
							cdc = cdc || ref.Codec == chunk.CDCCodec
						}
					}
					if cdc != (policy.mode.Mode == chunk.FastCDC) {
						t.Fatalf("wrong chunk layout: CDC=%t", cdc)
					}
					volumeID := storage.Namespace().VolumeID()
					closeExport()
					closeStorage() // final automatic backup must include the file
					if err := storage.Close(); err != nil {
						t.Fatal(err)
					} // idempotent, including owned DB
					reopened, err := meta.Open(meta.Options{Path: filename, CacheBytes: 8 << 20})
					if err != nil {
						t.Fatalf("core retained database ownership: %v", err)
					}
					if err := reopened.Close(); err != nil {
						t.Fatal(err)
					}
					backups, err := (meta.BackupStore{Backend: objects, VolumeID: volumeID}).List(ctx)
					if err != nil || len(backups) == 0 {
						t.Fatalf("automatic backup: %v %v", backups, err)
					}
					recovered := filepath.Join(root, "recovered.db")
					targetKind := meta.EnginePebble
					switch engineKind {
					case meta.EnginePebble:
						targetKind = meta.EngineNative
					case meta.EngineNative:
						targetKind = meta.EngineBolt
					}
					if _, err := meta.RestoreBackup(ctx, objects, backups[0], meta.Options{Path: recovered, Engine: targetKind, CacheBytes: 8 << 20}); err != nil {
						t.Fatal(err)
					}
					// Reuse the policy, overriding backup last; no original raw cache.
					reopen := append(append([]option.Option(nil), shared...), option.WithoutMetadataBackup())
					restored, _ := openStorage(t, recovered, objects, gzip, false, reopen)
					_, read, _ := openExport(t, kind, restored, false)
					got, err := read(len(data))
					if err != nil || !bytes.Equal(got, data) {
						t.Fatalf("cold read from restored backend: bytes=%d err=%v", len(got), err)
					}
				})
			}
		}
	}
}

func openStorage(t *testing.T, filename string, objects backend.Backend, algorithm codec.Codec, staged bool, shared []option.Option) (*core.FileSystem, func()) {
	t.Helper()
	var err error
	var raw *writer.Store
	if staged {
		raw, err = writer.Open(filename+".raw", 4*testWindow, filename)
		if err != nil {
			t.Fatal(err)
		}
	}
	storage, err := core.New(option.Config{Metadata: &meta.Options{Path: filename, CacheBytes: 8 << 20}, Chunks: &chunk.Store{Backend: objects, Codec: algorithm}, Staging: raw}, shared...)
	if err != nil {
		if raw != nil {
			_ = raw.Close()
		}
		t.Fatal(err)
	}
	var once sync.Once
	close := func() {
		once.Do(func() {
			if err := storage.Close(); err != nil {
				t.Error(err)
			}
			if raw != nil {
				if err := raw.Close(); err != nil {
					t.Error(err)
				}
			}
		})
	}
	t.Cleanup(close)
	return storage, close
}

func openExport(t *testing.T, kind string, storage *core.FileSystem, create bool) (func([]byte) error, func(int) ([]byte, error), func()) {
	t.Helper()
	ctx := context.Background()
	var write func([]byte) error
	var read func(int) ([]byte, error)
	var close func() error
	switch kind {
	case "afero":
		view, err := compactafero.New(storage) // shared sync option applies
		if err != nil {
			t.Fatal(err)
		}
		flags := os.O_RDONLY
		if create {
			flags = os.O_CREATE | os.O_RDWR
		}
		file, err := view.OpenFile("payload", flags, 0o600)
		if err != nil {
			_ = view.Close()
			t.Fatal(err)
		}
		write = func(data []byte) error {
			if _, err := file.WriteAt(data, 0); err != nil {
				return err
			}
			return file.Sync()
		}
		read = func(size int) ([]byte, error) {
			data := make([]byte, size)
			_, err := file.ReadAt(data, 0)
			return data, err
		}
		close = func() error { return errors.Join(file.Close(), view.Close()) }
	case "blk":
		size := int64(0)
		if create {
			size = 2 * testWindow
		}
		volume, err := blk.Open(ctx, blk.VolumeConfig{FileSystem: storage, Name: "disk", Size: size})
		if err != nil {
			t.Fatal(err)
		}
		write = func(data []byte) error {
			if _, err := volume.WriteAt(ctx, data, 0); err != nil {
				return err
			}
			return volume.Flush(ctx)
		}
		read = func(size int) ([]byte, error) {
			data := make([]byte, size)
			_, err := volume.ReadAt(ctx, data, 0)
			return data, err
		}
		close = func() error { return volume.Close(ctx) }
	case "fuse":
		namespace := storage.Namespace()
		entry, err := namespace.Lookup(1, "payload")
		if create {
			entry, err = namespace.Create(ctx, 1, "payload", meta.KindFile, 0o600, 0, 0)
		}
		if err != nil {
			t.Fatal(err)
		}
		node := &compactfuse.Node{FS: storage, Entry: entry}
		file, _, status := node.Open(ctx, 0)
		if status != 0 {
			t.Fatal(status)
		}
		handle := file.(*compactfuse.Handle)
		write = func(data []byte) error {
			if _, status := handle.Write(ctx, data, 0); status != 0 {
				return status
			}
			if status := handle.Fsync(ctx, 0); status != 0 {
				return status
			}
			return nil
		}
		read = func(size int) ([]byte, error) {
			dest := make([]byte, size)
			result, status := handle.Read(ctx, dest, 0)
			if status != 0 {
				return nil, status
			}
			defer result.Done()
			data, readStatus := result.Bytes(dest)
			if readStatus != gofuse.OK {
				return nil, fmt.Errorf("FUSE read: %s", readStatus)
			}
			return bytes.Clone(data), nil
		}
		close = func() error {
			if status := handle.Release(ctx); status != 0 {
				return status
			}
			return nil
		}
	default:
		t.Fatalf("unknown export %s", kind)
	}
	var once sync.Once
	finish := func() {
		once.Do(func() {
			if err := close(); err != nil {
				t.Error(err)
			}
		})
	}
	t.Cleanup(finish)
	return write, read, finish
}
