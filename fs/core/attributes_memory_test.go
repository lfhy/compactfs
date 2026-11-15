package core

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestAttrDoesNotCreateWriteState(t *testing.T) {
	f, first := newReadFixture(t, true, backend.NewMemory())
	for i := 0; i < 1000; i++ {
		entry, err := f.namespace.Create(context.Background(), 1, fmt.Sprintf("stat-%d", i), meta.KindFile, 0644, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.Attr(entry.Inode); err != nil {
			t.Fatal(err)
		}
	}
	f.stagedMu.Lock()
	states := len(f.stagedFiles)
	f.stagedMu.Unlock()
	if states != 0 {
		t.Fatalf("read-only attributes retained %d write states", states)
	}
	h, err := f.Open(first.Inode)
	if err != nil {
		t.Fatal(err)
	}
	if _, status := h.Write(context.Background(), []byte("new tail"), first.Size); status != 0 {
		t.Fatal(status)
	}
	entry, err := f.Attr(first.Inode)
	if err != nil || entry.Size != first.Size+8 {
		t.Fatalf("pending size: %d %v", entry.Size, err)
	}
	if allocs := testing.AllocsPerRun(100, func() { _, _ = f.Attr(first.Inode) }); allocs != 0 {
		t.Fatalf("hot attributes allocated %g times", allocs)
	}
}

func TestAttrWhileFirstWritePublishesState(t *testing.T) {
	f, entry := newReadFixture(t, true, backend.NewMemory())
	h, err := f.Open(entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			got, err := f.Attr(entry.Inode)
			if err != nil || got.Size < entry.Size || got.Size > entry.Size+1 {
				t.Errorf("concurrent attributes: %d %v", got.Size, err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		if _, status := h.Write(context.Background(), []byte("!"), entry.Size); status != 0 {
			t.Error(status)
		}
	}()
	wg.Wait()
	if got, err := f.Attr(entry.Inode); err != nil || got.Size != entry.Size+1 {
		t.Fatalf("completed write: %d %v", got.Size, err)
	}
}

func TestOpenHandleCountTracksOwners(t *testing.T) {
	f, entry := newReadFixture(t, false, backend.NewMemory())
	first, err := f.OpenData(context.Background(), entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	if got := f.openHandleCount.Load(); got != 1 {
		t.Fatalf("open handle count after first owner: got %d want 1", got)
	}
	second, err := f.OpenData(context.Background(), entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	if got := f.openHandleCount.Load(); got != 1 {
		t.Fatalf("shared open handle count: got %d want 1", got)
	}
	if status := first.Release(context.Background()); status != 0 {
		t.Fatal(status)
	}
	if got := f.openHandleCount.Load(); got != 1 {
		t.Fatalf("count after releasing one owner: got %d want 1", got)
	}
	if status := second.Release(context.Background()); status != 0 {
		t.Fatal(status)
	}
	if got := f.openHandleCount.Load(); got != 0 {
		t.Fatalf("count after releasing all owners: got %d want 0", got)
	}
}

func TestOpenCreatedDataUsesPublishedEntryAfterRename(t *testing.T) {
	f, _ := newReadFixture(t, false, backend.NewMemory())
	ctx := context.Background()
	entry, err := f.namespace.Create(ctx, 1, "created", meta.KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.RenameEntry(ctx, 1, "created", 1, "moved"); err != nil {
		t.Fatal(err)
	}
	opened, err := f.OpenCreatedData(ctx, entry)
	if err != nil {
		t.Fatal(err)
	}
	if opened.Inode() != entry.Inode {
		t.Fatalf("opened inode=%d want %d", opened.Inode(), entry.Inode)
	}
	if status := opened.Release(ctx); status != 0 {
		t.Fatal(status)
	}
	if got := f.openHandleCount.Load(); got != 0 {
		t.Fatalf("open handle count after release: got %d", got)
	}
}

func TestOpenHandleCountConcurrentOwners(t *testing.T) {
	f, entry := newReadFixture(t, false, backend.NewMemory())
	const workers, iterations = 8, 200
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				file, err := f.OpenData(context.Background(), entry.Inode)
				if err != nil {
					errs <- err
					return
				}
				if _, err := f.Attr(entry.Inode); err != nil {
					errs <- err
					_ = file.Release(context.Background())
					return
				}
				if status := file.Release(context.Background()); status != 0 {
					errs <- status
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if got := f.openHandleCount.Load(); got != 0 {
		t.Fatalf("count after concurrent owners: got %d want 0", got)
	}
	f.openMu.Lock()
	defer f.openMu.Unlock()
	if len(f.openHandles) != 0 {
		t.Fatalf("open handle map after concurrent owners: got %d want 0", len(f.openHandles))
	}
}
