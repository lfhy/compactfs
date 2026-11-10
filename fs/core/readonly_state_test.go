package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

func retainedWriteStates(f *FileSystem) int {
	f.stagedMu.Lock()
	defer f.stagedMu.Unlock()
	return len(f.stagedFiles)
}

func TestReadOnlyAccessDoesNotRetainWriteState(t *testing.T) {
	ctx := context.Background()
	for _, operation := range []string{"read", "flush", "release", "close-local", "close", "sync", "fsync"} {
		t.Run(operation, func(t *testing.T) {
			f, template := newReadFixture(t, true, backend.NewMemory())
			for i := 0; i < 32; i++ {
				name := fmt.Sprintf("readonly-%d", i)
				entry, err := f.namespace.Create(ctx, 1, name, meta.KindFile, 0o600, 0, 0)
				if err != nil {
					t.Fatal(err)
				}
				entry.Size, entry.Chunks = template.Size, append([]chunk.Ref(nil), template.Chunks...)
				if err := f.namespace.Update(ctx, entry); err != nil {
					t.Fatal(err)
				}
				file, err := f.OpenFile(ctx, 1, name)
				if err != nil {
					t.Fatal(err)
				}
				switch operation {
				case "read":
					buffer := make([]byte, 1000)
					n, err := file.ReadAt(ctx, buffer, 600)
					want := append(bytes.Repeat([]byte("A"), 424), bytes.Repeat([]byte("B"), 576)...)
					if err != nil || n != len(want) || !bytes.Equal(buffer, want) {
						t.Fatalf("cross-window read: n=%d error=%v", n, err)
					}
					if n, err := file.ReadAt(ctx, buffer, entry.Size); n != 0 || !errors.Is(err, io.EOF) {
						t.Fatalf("EOF read: n=%d error=%v", n, err)
					}
				case "flush":
					if status := file.Flush(ctx); status != 0 {
						t.Fatal(status)
					}
				case "release":
					if status := file.Release(ctx); status != 0 {
						t.Fatal(status)
					}
				case "close-local":
					if err := file.CloseLocal(ctx); err != nil {
						t.Fatal(err)
					}
				case "close":
					if err := file.Close(ctx); err != nil {
						t.Fatal(err)
					}
				case "sync":
					if err := file.Sync(ctx, false); err != nil {
						t.Fatal(err)
					}
				case "fsync":
					if status := file.Fsync(ctx); status != 0 {
						t.Fatal(status)
					}
				}
				if got := retainedWriteStates(f); got != 0 {
					t.Fatalf("read-only %s retained %d write states after inode %d", operation, got, i)
				}
				if err := file.CloseLocal(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if got := retainedWriteStates(f); got != 0 {
				t.Fatalf("read-only close retained %d write states", got)
			}
		})
	}
}

func TestReadOnlyRecoveredFilePreservesSyncAndCloseBarriers(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	objects := backend.NewMemory()
	x := openStageFixture(t, root, &gatedCodec{Codec: codec.Raw{}, gate: make(chan struct{})}, objects, 32<<10)
	h := stageHandle(t, x, "recovered")
	want := bytes.Repeat([]byte("recoverable"), 220)
	if _, status := h.Write(ctx, want, 0); status != 0 {
		t.Fatal(status)
	}
	if status := h.Fsync(ctx); status != 0 {
		t.Fatal(status)
	}
	x.close(t)

	gate := make(chan struct{})
	x = openStageFixture(t, root, &gatedCodec{Codec: codec.Raw{}, gate: gate}, objects, 32<<10)
	defer x.close(t)
	if x.f.StatsSnapshot().QueuePendingJobs == 0 || retainedWriteStates(x.f) != 0 {
		t.Fatal("recovery fixture must have queued durable raw without mutable state")
	}
	open := func() *File {
		t.Helper()
		file, err := x.f.OpenFile(ctx, 1, "recovered")
		if err != nil {
			t.Fatal(err)
		}
		return file
	}
	reader := open()
	buffer := make([]byte, len(want))
	if n, err := reader.ReadAt(ctx, buffer, 0); err != nil || n != len(want) || !bytes.Equal(buffer, want) {
		t.Fatalf("recovered raw read: n=%d error=%v", n, err)
	}
	if status := reader.Flush(ctx); status != 0 {
		t.Fatal(status)
	}
	if status := reader.Release(ctx); status != 0 {
		t.Fatal(status)
	}
	local := open()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := local.CloseLocal(canceled); !errors.Is(err, context.Canceled) || local.closed {
		t.Fatalf("canceled metadata confirmation closed a live handle: %v closed=%v", err, local.closed)
	}
	if err := local.CloseLocal(ctx); err != nil {
		t.Fatal("local close waited for recovery codec", err)
	}
	strict := open()
	timeout, cancelTimeout := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancelTimeout()
	if err := strict.Close(timeout); !errors.Is(err, context.DeadlineExceeded) || strict.closed {
		t.Fatalf("backend close did not wait for recovered uploads: %v closed=%v", err, strict.closed)
	}
	if n, err := strict.ReadAt(ctx, buffer, 0); err != nil || n != len(want) || !bytes.Equal(buffer, want) {
		t.Fatalf("failed close lost its readable handle: n=%d error=%v", n, err)
	}
	if got := retainedWriteStates(x.f); got != 0 {
		t.Fatalf("read/flush/local/failed-backend close created %d write states", got)
	}
	close(gate)
	if err := strict.Close(ctx); err != nil || !strict.closed {
		t.Fatalf("retry after recovery upload: %v closed=%v", err, strict.closed)
	}
	if x.raw.Stats().DirtyBytes != 0 || retainedWriteStates(x.f) != 0 {
		t.Fatal("successful backend close retained raw pins or a mutable write state")
	}
}
