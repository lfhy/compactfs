package writer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
)

func TestDirectorySyncFailureNeverPublishesOrLeaksReservation(t *testing.T) {
	s, err := Open(t.TempDir(), 4096, "metadata")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	data := []byte("directory must be durable before publishing")
	key := chunk.Hash(data)
	d := &s.directories[shardIndex(key)]
	name := d.file.Name()
	if err := d.file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.PutPin(context.Background(), key, data); err == nil {
		t.Fatal("published a chunk whose directory sync failed")
	}
	if stats := s.Stats(); stats.UsedBytes != 0 || stats.ReservedBytes != 0 || stats.DirectorySyncs != 1 {
		t.Fatalf("failed directory publication leaked capacity: %+v", stats)
	}
	if _, err := os.Stat(s.filename(key)); !os.IsNotExist(err) {
		t.Fatalf("failed publication left a visible chunk: %v", err)
	}
	d.file, err = os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.PutPin(context.Background(), key, data); err != nil {
		t.Fatalf("directory error stranded its generation or same-key waiters: %v", err)
	}
}

func TestCachedDirectoryDescriptorsCloseOnStoreClose(t *testing.T) {
	root := t.TempDir()
	s, err := Open(root, 4096, "metadata")
	if err != nil {
		t.Fatal(err)
	}
	for i := range s.directories {
		if got := filepath.Base(s.directories[i].file.Name()); len(got) != 2 {
			t.Fatalf("unexpected shard FD %s", got)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for i := range s.directories {
		if _, err := s.directories[i].file.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("shard FD %d leaked: %v", i, err)
		}
	}
}
