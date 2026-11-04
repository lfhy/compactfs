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
