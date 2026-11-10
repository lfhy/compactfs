package option_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

// The operator owns this already initialized native service. Tests create only
// random object prefixes and local temporary metadata; they never format a
// device or start/stop the service. FUSE uses real Node/Handle methods here;
// kernel mounts and hardware performance are validated separately.
func TestSPDKAcrossExportsAndBackupRecovery(t *testing.T) {
	socket := os.Getenv("CPFS_SPDK_TEST_SOCKET")
	if socket == "" {
		t.Skip("set CPFS_SPDK_TEST_SOCKET to an existing native object service")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	for _, kind := range []string{"afero", "fuse", "blk"} {
		t.Run(kind, func(t *testing.T) {
			var nonce [16]byte
			if _, err := rand.Read(nonce[:]); err != nil {
				t.Fatal(err)
			}
			prefix := "option-spdk-test/" + hex.EncodeToString(nonce[:])
			client, err := backend.NewSPDK(ctx, backend.SPDKConfig{Socket: socket, MaxConns: 4})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })
			objects := backend.Prefix{Base: client, Prefix: prefix}
			// Clean only the keys in this randomly owned prefix, after all exports
			// and cores have closed. A fresh connection also checks service identity.
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				owner, err := backend.NewSPDK(cleanup, backend.SPDKConfig{Socket: socket, MaxConns: 1, ExpectedIdentity: client.StorageIdentity()})
				if err != nil {
					t.Error(err)
					return
				}
				defer owner.Close()
				scope := backend.Prefix{Base: owner, Prefix: prefix}
				keys, err := scope.List(cleanup, "")
				if err != nil {
					t.Error(err)
					return
				}
				for _, object := range keys {
					if err := scope.Delete(cleanup, object.Key); err != nil {
						t.Error(err)
					}
				}
			})
			algorithm, err := codec.NewGzip(1)
			if err != nil {
				t.Fatal(err)
			}
			shared := []option.Option{option.WithChunkSize(testWindow), option.WithRead(option.ReadConfig{}), option.WithSyncBackend(true)}
			path := filepath.Join(t.TempDir(), "metadata.db")
			storage, closeStorage := openStorage(t, path, objects, algorithm, true, shared)
			write, _, closeExport := openExport(t, kind, storage, true)
			payload := make([]byte, 2*testWindow)
			if _, err := rand.Read(payload); err != nil {
				t.Fatal(err)
			}
			for offset := 0; offset < testWindow; offset += 2048 {
				clear(payload[offset : offset+1024])
			}
			copy(payload[testWindow:], payload[:testWindow]) // identical windows also exercise dedup
			if err := write(payload); err != nil {
				t.Fatal(err)
			}
			closeExport()
			backup := meta.BackupStore{Backend: objects, VolumeID: storage.Namespace().VolumeID()}
			info, err := backup.Create(ctx, storage)
			if err != nil {
				t.Fatal(err)
			}
			closeStorage()
			if err := client.Close(); err != nil {
				t.Fatal(err)
			}

			// Neither raw nor decoded caches survive; reopen the Unix client too.
			reopened, err := backend.NewSPDK(ctx, backend.SPDKConfig{Socket: socket, MaxConns: 4, ExpectedIdentity: client.StorageIdentity()})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = reopened.Close() })
			objects.Base = reopened
			storage, closeStorage = openStorage(t, path, objects, algorithm, false, shared)
			_, read, closeExport := openExport(t, kind, storage, false)
			got, err := read(len(payload))
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("native backend reopen: bytes=%d err=%v", len(got), err)
			}
			closeExport()
			closeStorage()

			listed, err := (meta.BackupStore{Backend: objects, VolumeID: info.VolumeID}).List(ctx)
			if err != nil || len(listed) != 1 || listed[0].Key != info.Key {
				t.Fatalf("backup listing: %v err=%v", listed, err)
			}
			recovered := filepath.Join(t.TempDir(), "recovered.db")
			if _, err := meta.RestoreBackup(ctx, objects, info, meta.Options{Path: recovered}); err != nil {
				t.Fatal(err)
			}
			storage, closeStorage = openStorage(t, recovered, objects, algorithm, false, shared)
			_, read, closeExport = openExport(t, kind, storage, false)
			got, err = read(len(payload))
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("native backup recovery: bytes=%d err=%v", len(got), err)
			}
			closeExport()
			closeStorage()

			wrong, err := backend.NewSPDK(ctx, backend.SPDKConfig{Socket: socket, ExpectedIdentity: reopened.StorageIdentity() + "-wrong"})
			if err == nil {
				_ = wrong.Close()
				t.Fatal("accepted wrong expected storage identity")
			}
			// A different native object namespace must not reuse this metadata,
			// even before a read could hit any retained local cache.
			other := backend.Prefix{Base: reopened, Prefix: prefix + "-wrong"}
			fs, err := core.New(option.Config{Metadata: &meta.Options{Path: path}, Chunks: &chunk.Store{Backend: other, Codec: algorithm}}, shared...)
			if err == nil {
				_ = fs.Close()
				t.Fatal("metadata accepted another native object namespace")
			}
		})
	}
}
