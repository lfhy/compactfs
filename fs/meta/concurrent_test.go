package meta

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
)

func TestNamespaceConcurrentCreateCommitsEveryEntry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metadata.db")
	engine, err := OpenBolt(path, BoltOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	namespace, err := OpenNamespace(context.Background(), engine)
	if err != nil {
		t.Fatal(err)
	}
	const parents = 16
	const perParent = 80
	parentInodes := make([]uint64, parents)
	for index := range parentInodes {
		entry, err := namespace.Create(context.Background(), 1, fmt.Sprintf("dir-%02d", index), KindDirectory, 0o755, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		parentInodes[index] = entry.Inode
	}
	var wg sync.WaitGroup
	errors := make(chan error, parents*perParent)
	for parent := 0; parent < parents; parent++ {
		for item := 0; item < perParent; item++ {
			wg.Add(1)
			go func(parent, item int) {
				defer wg.Done()
				_, err := namespace.Create(context.Background(), parentInodes[parent], fmt.Sprintf("file-%03d", item), KindFile, 0o644, 0, 0)
				if err != nil {
					errors <- err
				}
			}(parent, item)
		}
	}
	wg.Wait()
	close(errors)
	for err := range errors {
		t.Fatal(err)
	}
	if got := len(namespace.Snapshot().Entries); got != parents*perParent+parents+1 {
		t.Fatalf("entry count = %d", got)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenBolt(path, BoltOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	reloaded, err := OpenNamespace(context.Background(), reopened)
	if err != nil {
		t.Fatal(err)
	}
	for parent, inode := range parentInodes {
		for item := 0; item < perParent; item++ {
			if _, err := reloaded.Lookup(inode, fmt.Sprintf("file-%03d", item)); err != nil {
				t.Fatalf("parent %d item %d: %v", parent, item, err)
			}
		}
	}
}
