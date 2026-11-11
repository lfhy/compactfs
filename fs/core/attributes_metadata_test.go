package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

func openAttributesMetadataFS(t *testing.T, options meta.Options, objects backend.Backend, rawRoot string) (*FileSystem, func() error) {
	t.Helper()
	var raw *writer.Store
	var err error
	if rawRoot != "" {
		raw, err = writer.Open(rawRoot, 1<<20, options.Path)
		if err != nil {
			t.Fatal(err)
		}
	}
	f, err := New(Config{
		Metadata: &options, Staging: raw,
		Chunks:    &chunk.Store{Backend: objects, Codec: codec.Raw{}},
		ChunkSize: 4096, Workers: 2, WriteQueue: 4, Read: &ReadConfig{},
	})
	if err != nil {
		if raw != nil {
			_ = raw.Close()
		}
		t.Fatal(err)
	}
	var once sync.Once
	var closeErr error
	closeFS := func() error {
		once.Do(func() {
			closeErr = f.Close()
			if raw != nil {
				closeErr = errors.Join(closeErr, raw.Close())
			}
		})
		return closeErr
	}
	t.Cleanup(func() {
		if err := closeFS(); err != nil {
			t.Error(err)
		}
	})
	return f, closeFS
}

func TestAttributeUpdatesPreserveSparseDataAndPendingWrites(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		for _, staged := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/staging=%t", engine, staged), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				root := t.TempDir()
				options := meta.Options{Path: filepath.Join(root, "metadata"), Engine: engine, CacheBytes: 8 << 20}
				rawRoot := ""
				if staged {
					rawRoot = filepath.Join(root, "raw")
				}
				objects := backend.NewMemory()
				f, closeFS := openAttributesMetadataFS(t, options, objects, rawRoot)
				const count = 65536
				const logicalSize = int64(count * 4096)
				file, err := f.CreateFile(ctx, 1, "sparse", logicalSize)
				if err != nil {
					t.Fatal(err)
				}
				indexes := []int{0, count / 2, count - 1}
				refs := make(map[int]chunk.Ref)
				contents := make(map[int][]byte)
				for i, index := range indexes {
					contents[index] = bytes.Repeat([]byte{byte('A' + i)}, 4096)
					ref, err := f.chunks.Put(ctx, contents[index])
					if err != nil {
						t.Fatal(err)
					}
					refs[index] = ref
					if _, err := f.namespace.UpdateFileChunk(ctx, file.Inode(), meta.FileChunkUpdate{Size: logicalSize, Count: count, Index: index, Ref: ref}); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := f.Link(ctx, file.Inode(), 1, "alias"); err != nil {
					t.Fatal(err)
				}
				mode, uid, gid := uint32(0640), uint32(201), uint32(202)
				mtime := time.Unix(1700000000, 123456789).UTC()
				if _, err := f.SetAttr(ctx, file.Inode(), AttrUpdate{Mode: &mode, UID: &uid, GID: &gid, ModTime: &mtime}); err != nil {
					t.Fatal(err)
				}
				// The original data slots and all holes must survive an inode-only
				// update, including the high slot that makes the manifest large.
				beforeWrite, err := f.namespace.Get(file.Inode())
				if err != nil || len(beforeWrite.Chunks) != count {
					t.Fatalf("sparse manifest after attributes: count=%d err=%v", len(beforeWrite.Chunks), err)
				}
				for index, ref := range beforeWrite.Chunks {
					if ref != refs[index] {
						t.Fatalf("attribute update changed slot %d", index)
					}
				}
				if _, err := file.WriteAt(ctx, []byte("pending"), 19); err != nil {
					t.Fatal(err)
				}
				copy(contents[0][19:], "pending")
				alias, err := f.OpenFile(ctx, 1, "alias")
				if err != nil {
					t.Fatal(err)
				}
				mode, uid, gid = 0604, 301, 302
				mtime = time.Unix(1700001000, 987654321).UTC()
				if _, err := alias.SetAttr(ctx, AttrUpdate{Mode: &mode, UID: &uid, GID: &gid, ModTime: &mtime}); err != nil {
					t.Fatal(err)
				}
				for _, handle := range []*File{file, alias} {
					attr, err := handle.Stat(ctx)
					if err != nil || attr.Size != logicalSize || attr.Mode != mode || attr.UID != uid || attr.GID != gid || attr.Nlink != 2 || !attr.ModTime.Equal(mtime) {
						t.Fatalf("shared pending attributes: %+v %v", attr, err)
					}
				}
				if err := file.Sync(ctx, true); err != nil {
					t.Fatal(err)
				}
				if f.quota.UsageBytes() != logicalSize {
					t.Fatal("attribute update or alias changed logical usage")
				}
				if err := alias.Close(ctx); err != nil {
					t.Fatal(err)
				}
				if err := file.Close(ctx); err != nil {
					t.Fatal(err)
				}
				if err := closeFS(); err != nil {
					t.Fatal(err)
				}
				reopened, _ := openAttributesMetadataFS(t, options, objects, rawRoot)
				for _, name := range []string{"sparse", "alias"} {
					attr, err := reopened.Lookup(ctx, 1, name)
					if err != nil || attr.Inode != file.Inode() || attr.Size != logicalSize || attr.Mode != mode || attr.UID != uid || attr.GID != gid || attr.Nlink != 2 || !attr.ModTime.Equal(mtime) {
						t.Fatalf("reopened alias attributes: %+v %v", attr, err)
					}
				}
				reader, err := reopened.OpenFile(ctx, 1, "alias")
				if err != nil {
					t.Fatal(err)
				}
				for _, index := range append(indexes, count/2-1) {
					want := contents[index]
					if want == nil {
						want = make([]byte, 4096)
					}
					data := make([]byte, 4096)
					if n, err := reader.ReadAt(ctx, data, int64(index)*4096); err != nil || n != len(data) || !bytes.Equal(data, want) {
						t.Fatalf("reopened slot %d: n=%d err=%v equal=%t", index, n, err, bytes.Equal(data, want))
					}
				}
				for _, index := range indexes[1:] {
					_, ref, err := reopened.namespace.GetChunk(file.Inode(), index)
					if err != nil || ref != refs[index] {
						t.Fatalf("unmodified reference %d changed after sync/reopen: %+v %v", index, ref, err)
					}
				}
				if err := reader.Close(ctx); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestSpecialAttributeUpdatesStayMetadataOnlyAfterReopen(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		for _, staged := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/staging=%t", engine, staged), func(t *testing.T) {
				ctx := context.Background()
				root := t.TempDir()
				options := meta.Options{Path: filepath.Join(root, "metadata"), Engine: engine, CacheBytes: 8 << 20}
				rawRoot := ""
				if staged {
					rawRoot = filepath.Join(root, "raw")
				}
				objects := backend.NewMemory()
				f, closeFS := openAttributesMetadataFS(t, options, objects, rawRoot)
				mode, uid, gid := uint32(0140660), uint32(501), uint32(502)
				mtime := time.Unix(1700002000, 2468).UTC()
				kinds := map[string]meta.Kind{"service.sock": meta.KindSocket, "events.pipe": meta.KindFIFO}
				for name, kind := range kinds {
					entry, err := f.Create(ctx, 1, name, kind, 0600, 1, 2)
					if err != nil {
						t.Fatal(err)
					}
					attr, err := f.SetAttr(ctx, entry.Inode, AttrUpdate{Mode: &mode, UID: &uid, GID: &gid, ModTime: &mtime})
					if err != nil || attr.Kind != kind || attr.Size != 0 || len(attr.Chunks) != 0 || attr.Mode != 0660 || attr.UID != uid || attr.GID != gid || !attr.ModTime.Equal(mtime) {
						t.Fatalf("special attributes: %+v %v", attr, err)
					}
					if _, err := f.OpenData(ctx, entry.Inode); !errors.Is(err, syscall.EINVAL) {
						t.Fatalf("attribute update made a special inode openable: %v", err)
					}
				}
				if len(f.stagedFiles) != 0 || len(f.openHandles) != 0 || f.quota.UsageBytes() != 0 {
					t.Fatal("special attributes allocated regular-file state")
				}
				if err := closeFS(); err != nil {
					t.Fatal(err)
				}
				reopened, _ := openAttributesMetadataFS(t, options, objects, rawRoot)
				for name, kind := range kinds {
					attr, err := reopened.Lookup(ctx, 1, name)
					if err != nil || attr.Kind != kind || attr.Size != 0 || len(attr.Chunks) != 0 || attr.Mode != 0660 || attr.UID != uid || attr.GID != gid || !attr.ModTime.Equal(mtime) {
						t.Fatalf("reopened special attributes: %+v %v", attr, err)
					}
				}
				stored, err := objects.List(ctx, "chunks/")
				if err != nil || len(stored) != 0 {
					t.Fatalf("special attributes wrote data objects: %+v %v", stored, err)
				}
				if reopened.staging != nil && reopened.staging.Stats().UsedBytes != 0 {
					t.Fatal("special attributes populated the raw cache")
				}
			})
		}
	}
}

type attributeRollbackEngine struct {
	meta.Engine
	abort   atomic.Bool
	failure error
}

func (e *attributeRollbackEngine) Update(ctx context.Context, fn func(meta.Tx) error) error {
	abort := e.abort.Swap(false)
	return e.Engine.Update(ctx, func(tx meta.Tx) error {
		if err := fn(tx); err != nil {
			return err
		}
		if abort {
			return e.failure
		}
		return nil
	})
}

func (e *attributeRollbackEngine) Sync(ctx context.Context) error {
	return e.Engine.(meta.Syncer).Sync(ctx)
}

func TestFailedAttributeCommitPreservesStagedTimeAndPendingData(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			options := meta.Options{Path: filepath.Join(root, "metadata"), Engine: kind, CacheBytes: 8 << 20}
			base, err := meta.Open(options)
			if err != nil {
				t.Fatal(err)
			}
			defer base.Close()
			failure := errors.New("reject attribute transaction")
			engine := &attributeRollbackEngine{Engine: base, failure: failure}
			ns, err := meta.OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			rawRoot := filepath.Join(root, "raw")
			raw, err := writer.Open(rawRoot, 1<<20, options.Path)
			if err != nil {
				t.Fatal(err)
			}
			defer raw.Close()
			objects := backend.NewMemory()
			f, err := New(Config{Namespace: ns, Staging: raw, Chunks: &chunk.Store{Backend: objects, Codec: codec.Raw{}}, ChunkSize: 4096, Workers: 1, Read: &ReadConfig{}})
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			file, err := f.CreateFile(ctx, 1, "pending", 0)
			if err != nil {
				t.Fatal(err)
			}
			want := []byte("uncommitted tail survives a failed chmod")
			if _, err := file.WriteAt(ctx, want, 0); err != nil {
				t.Fatal(err)
			}
			before, err := file.Stat(ctx)
			if err != nil {
				t.Fatal(err)
			}
			mode, uid := uint32(0640), uint32(999)
			mtime := time.Unix(1700004000, 4321).UTC()
			engine.abort.Store(true)
			if _, err := file.SetAttr(ctx, AttrUpdate{Mode: &mode, UID: &uid, ModTime: &mtime}); !errors.Is(err, failure) {
				t.Fatalf("attribute commit did not fail: %v", err)
			}
			after, err := file.Stat(ctx)
			if err != nil || after.Mode != before.Mode || after.UID != before.UID || after.Size != before.Size || !after.ModTime.Equal(before.ModTime) {
				t.Fatalf("failed attribute commit changed pending state: before=%+v after=%+v err=%v", before, after, err)
			}
			if err := file.Sync(ctx, true); err != nil {
				t.Fatal(err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			if err := raw.Close(); err != nil {
				t.Fatal(err)
			}
			if err := base.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, _ := openAttributesMetadataFS(t, options, objects, rawRoot)
			reloaded, err := reopened.Lookup(ctx, 1, "pending")
			if err != nil || reloaded.Size != int64(len(want)) || reloaded.Mode != before.Mode || reloaded.UID != before.UID || !reloaded.ModTime.Equal(before.ModTime) {
				t.Fatalf("failed attributes persisted after retry: %+v %v", reloaded, err)
			}
			reader, err := reopened.OpenFile(ctx, 1, "pending")
			if err != nil {
				t.Fatal(err)
			}
			data := make([]byte, len(want))
			if _, err := reader.ReadAt(ctx, data, 0); err != nil || !bytes.Equal(data, want) {
				t.Fatalf("failed attributes lost pending data: %v equal=%t", err, bytes.Equal(data, want))
			}
			if err := reader.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}
