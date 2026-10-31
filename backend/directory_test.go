package backend

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestConcurrentNewDirectoriesPublishCompleteObjects(t *testing.T) {
	root := t.TempDir()
	b, err := NewLocal(filepath.Join(root, "backend"))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := fmt.Sprintf("chunks/shared/%02d/object", i%8)
			data := bytes.Repeat([]byte{byte(i % 8)}, 4096)
			err := b.PutImmutable(context.Background(), key, bytes.NewReader(data), int64(len(data)))
			if err != nil && err != ErrExists {
				t.Error(err)
				return
			}
			file, err := b.Get(context.Background(), key)
			if err != nil {
				t.Error(err)
				return
			}
			defer file.Close()
			got, err := io.ReadAll(file)
			if err != nil || !bytes.Equal(got, data) {
				t.Errorf("incomplete concurrent object: %v", err)
			}
		}(i)
	}
	wg.Wait()
	// A newly opened backend revalidates directory publication independently.
	reopened, err := NewLocal(b.Root)
	if err != nil {
		t.Fatal(err)
	}
	if err = reopened.Put(context.Background(), "chunks/shared/new/object", bytes.NewBufferString("new"), 3); err != nil {
		t.Fatal(err)
	}
}

func TestFailedDirectoryInitializationCanRetry(t *testing.T) {
	root := filepath.Join(t.TempDir(), "backend")
	b, err := NewLocal(root)
	if err != nil {
		t.Fatal(err)
	}
	blocker := filepath.Join(root, "chunks")
	if err = os.WriteFile(blocker, []byte("file"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err = b.Put(context.Background(), "chunks/a/object", bytes.NewBufferString("data"), 4); err == nil {
		t.Fatal("wrote through non-directory")
	}
	if err = os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	if err = b.Put(context.Background(), "chunks/a/object", bytes.NewBufferString("data"), 4); err != nil {
		t.Fatalf("failure stranded directory waiters: %v", err)
	}
}
