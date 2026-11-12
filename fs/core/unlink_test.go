package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func assertTypedUnlinkNoChanges(t *testing.T, f *FileSystem, before meta.Snapshot, cursor meta.ChangeCursor) {
	t.Helper()
	if got := f.namespace.Snapshot(); !reflect.DeepEqual(got, before) {
		t.Fatalf("rejected deletion changed namespace: got=%+v want=%+v", got, before)
	}
	page, err := f.namespace.ReadChanges(cursor, 8)
	if err != nil || page.Reset || len(page.Batches) != 0 || page.Head != cursor || page.Next != cursor {
		t.Fatalf("rejected deletion published invalidation: %+v %v", page, err)
	}
}

func TestTypedUnlinkDoesNotDrainReleasedHandle(t *testing.T) {
	ctx := context.Background()
	gate, entered := make(chan struct{}), make(chan struct{}, 1)
	f := hardLinkCodecFS(t, &gatedCodec{Codec: codec.Raw{}, gate: gate, entered: entered})
	var once sync.Once
	unblock := func() { once.Do(func() { close(gate) }) }
	defer func() {
		unblock()
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	file, err := f.CreateFile(ctx, 1, "released", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("released pending bytes"), 0); err != nil {
		t.Fatal(err)
	}
	if status := file.Release(ctx); status != 0 {
		t.Fatal(status)
	}
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("released handle did not enqueue its pending write")
	}
	before := f.namespace.Snapshot()
	cursor, err := f.namespace.EnableChangeJournal(8)
	if err != nil {
		t.Fatal(err)
	}
	for _, request := range []struct {
		kind meta.UnlinkKind
		want error
	}{{meta.UnlinkDirectory, meta.ErrNotDirectory}, {meta.UnlinkKind(255), meta.ErrInvalidEntry}} {
		deadline, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		err := f.Unlink(deadline, 1, "released", request.kind)
		cancel()
		if !errors.Is(err, request.want) {
			t.Fatalf("wrong type drained a blocked release job: %v, want %v", err, request.want)
		}
		assertTypedUnlinkNoChanges(t, f, before, cursor)
	}
	unblock()
	if err := f.Unlink(ctx, 1, "released", meta.UnlinkNonDirectory); err != nil {
		t.Fatal(err)
	}
	if f.quota.UsageBytes() != 0 {
		t.Fatal("successful final unlink did not retire quota")
	}
}

func TestTypedUnlinkHistoryRejectsBeforeCheckpointAndPreimage(t *testing.T) {
	ctx := context.Background()
	for _, engineKind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		t.Run(engineKind, func(t *testing.T) {
			gate := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(gate) }) }
			algorithm := &gatedCodec{Codec: codec.Raw{}, gate: gate, entered: make(chan struct{}, 1)}
			options := meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engineKind, CacheBytes: 8 << 20}
			f := newHistoryFixture(t, true,
				option.WithMetadata(options),
				option.WithHistory(option.HistoryConfig{Mode: "journal"}),
				option.WithChunks(&chunk.Store{Backend: backend.NewMemory(), Codec: algorithm}),
			)
			// Stop only this fixture's periodic checkpoint so the assertion has
			// no timer race. Cleanup still checkpoints through the normal path.
			f.history.journal.cancel()
			<-f.history.journal.done
			defer unblock()
			dir, err := f.Create(ctx, 1, "directory", meta.KindDirectory, 0o750, 12, 34)
			if err != nil {
				t.Fatal(err)
			}
			file, err := f.CreateFile(ctx, 1, "file", 0)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				unblock()
				if err := file.Close(ctx); err != nil {
					t.Error(err)
				}
			}()
			if _, err := file.WriteAt(ctx, []byte("journal data awaiting checkpoint"), 0); err != nil {
				t.Fatal(err)
			}
			before := f.namespace.Snapshot()
			stats := *f.historyIOStats()
			if stats.BufferedWrites == 0 {
				t.Fatal("fixture has no pending history journal write")
			}
			versions, err := f.namespace.Store().ListHistory(ctx, meta.HistoryQuery{Limit: 100})
			if err != nil {
				t.Fatal(err)
			}
			cursor, err := f.namespace.EnableChangeJournal(8)
			if err != nil {
				t.Fatal(err)
			}
			for _, request := range []struct {
				name string
				kind meta.UnlinkKind
				want syscall.Errno
			}{{"file", meta.UnlinkDirectory, syscall.ENOTDIR}, {dir.Name, meta.UnlinkNonDirectory, syscall.EISDIR}, {"file", meta.UnlinkKind(255), syscall.EINVAL}, {"missing", meta.UnlinkKind(3), syscall.EINVAL}} {
				deadline, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
				err := f.Unlink(deadline, 1, request.name, request.kind)
				cancel()
				if Errno(err) != request.want {
					t.Fatalf("%s kind=%d: got %v, want %v", request.name, request.kind, err, request.want)
				}
				assertTypedUnlinkNoChanges(t, f, before, cursor)
				if got := f.historyIOStats(); !reflect.DeepEqual(*got, stats) {
					t.Fatalf("rejected deletion checkpointed history: got=%+v before=%+v", got, stats)
				}
				gotVersions, err := f.namespace.Store().ListHistory(ctx, meta.HistoryQuery{Limit: 100})
				if err != nil || !reflect.DeepEqual(gotVersions, versions) {
					t.Fatalf("rejected deletion saved a preimage: %+v %v", gotVersions, err)
				}
			}
			// A valid operation still performs the pending checkpoint/preimage
			// and retires only after its live handle is closed.
			unblock()
			if err := f.Unlink(ctx, 1, "file", meta.UnlinkNonDirectory); err != nil {
				t.Fatal(err)
			}
			versions, err = f.namespace.Store().ListHistory(ctx, meta.HistoryQuery{Inode: file.Inode(), Limit: 100})
			if err != nil || len(versions) == 0 || versions[len(versions)-1].Operation != "unlink" {
				t.Fatalf("valid deletion did not record history: %+v %v", versions, err)
			}
		})
	}
}

func TestTypedUnlinkPreservesOpenFileAndDirectoryOwners(t *testing.T) {
	ctx := context.Background()
	for _, engineKind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		for _, staged := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/staged=%t", engineKind, staged), func(t *testing.T) {
				root := t.TempDir()
				options := meta.Options{Path: filepath.Join(root, "metadata"), Engine: engineKind, CacheBytes: 8 << 20}
				rawRoot := ""
				if staged {
					rawRoot = filepath.Join(root, "raw")
				}
				f, closeFS := openAttributesMetadataFS(t, options, backend.NewMemory(), rawRoot)
				file, err := f.CreateFile(ctx, 1, "file", 0)
				if err != nil {
					t.Fatal(err)
				}
				payload := []byte("open orphan data")
				if _, err := file.WriteAt(ctx, payload, 0); err != nil {
					t.Fatal(err)
				}
				if err := f.Unlink(ctx, 1, "file", meta.UnlinkDirectory); !errors.Is(err, meta.ErrNotDirectory) {
					t.Fatal(err)
				}
				if _, err := f.Link(ctx, file.Inode(), 1, "alias"); err != nil {
					t.Fatal(err)
				}
				if err := f.Unlink(ctx, 1, "alias", meta.UnlinkNonDirectory); err != nil || f.namespace.IsOrphan(file.Inode()) {
					t.Fatal("one alias detached the live inode", err)
				}
				if err := f.Unlink(ctx, 1, "file", meta.UnlinkNonDirectory); err != nil {
					t.Fatal(err)
				}
				if entry, err := file.Stat(ctx); err != nil || entry.Nlink != 0 || entry.Size != int64(len(payload)) {
					t.Fatal(entry, err)
				}
				got := make([]byte, len(payload))
				if _, err := file.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, payload) {
					t.Fatal(got, err)
				}
				if err := file.Close(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err := f.GetAttr(ctx, file.Inode()); !errors.Is(err, meta.ErrNotFound) || f.quota.UsageBytes() != 0 {
					t.Fatal("last close failed to reap inode/quota", err)
				}
				dir, err := f.Create(ctx, 1, "directory", meta.KindDirectory, 0o750, 12, 34)
				if err != nil {
					t.Fatal(err)
				}
				owner, err := f.RetainInode(ctx, dir.Inode)
				if err != nil {
					t.Fatal(err)
				}
				if err := f.Unlink(ctx, 1, dir.Name, meta.UnlinkNonDirectory); !errors.Is(err, meta.ErrIsDirectory) {
					t.Fatal(err)
				}
				if err := f.Unlink(ctx, 1, dir.Name, meta.UnlinkDirectory); err != nil {
					t.Fatal(err)
				}
				if entry, err := f.GetAttr(ctx, dir.Inode); err != nil || entry.Nlink != 0 || entry.Kind != meta.KindDirectory {
					t.Fatal(entry, err)
				}
				if err := owner.Close(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err := f.GetAttr(ctx, dir.Inode); !errors.Is(err, meta.ErrNotFound) {
					t.Fatal("last directory owner failed to reap inode", err)
				}
				if err := closeFS(); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
