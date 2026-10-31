package writeback

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/chunk"
)

func TestDirtyPressureAndCleanRetention(t *testing.T) {
	ctx := context.Background()
	s, err := Open(t.TempDir(), 16, "metadata-a")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Recover(nil); err != nil {
		t.Fatal(err)
	}
	a, b := bytes.Repeat([]byte("a"), 16), bytes.Repeat([]byte("b"), 16)
	keyA, keyB := chunk.Hash(a), chunk.Hash(b)
	if err := s.PutPin(ctx, keyA, a); err != nil {
		t.Fatal(err)
	}
	deadline, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if err := s.PutPin(deadline, keyB, b); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("full dirty cache: %v", err)
	}
	file, ok, err := s.OpenChunk(keyA)
	if err != nil || !ok {
		t.Fatalf("open pinned chunk: %v %v", ok, err)
	}
	defer file.Close()
	s.Unpin(keyA)
	if stats := s.Stats(); stats.CleanBytes != 16 || stats.DirtyBytes != 0 {
		t.Fatalf("clean cache discarded: %+v", stats)
	}
	if err := s.PutPin(ctx, keyB, b); err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(file)
	if err != nil || !bytes.Equal(data, a) {
		t.Fatalf("eviction invalidated open fd: %q %v", data, err)
	}
	if stats := s.Stats(); stats.Evictions != 1 || stats.DirtyBytes != 16 || stats.WaitNanos == 0 {
		t.Fatalf("pressure metrics: %+v", stats)
	}
}

func TestRecoveryPinsBeforeEviction(t *testing.T) {
	root := filepath.Join(t.TempDir(), "cache")
	s, err := Open(root, 16, "metadata-a")
	if err != nil {
		t.Fatal(err)
	}
	key := chunk.Hash([]byte("persistent"))
	if err := s.Recover(nil); err != nil {
		t.Fatal(err)
	}
	if err := s.PutPin(context.Background(), key, []byte("persistent")); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(root, 16, "metadata-a"); err == nil {
		t.Fatal("second writer acquired cache")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(root, 16, "metadata-b"); err == nil {
		t.Fatal("another namespace acquired cache")
	}
	s, err = Open(root, 8, "metadata-a")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Recover(map[string]int{key: 2}); err != nil {
		t.Fatal(err)
	}
	if stats := s.Stats(); stats.DirtyBytes != 10 {
		t.Fatalf("dirty object evicted during shrink: %+v", stats)
	}
	s.Unpin(key)
	if stats := s.Stats(); stats.DirtyBytes != 10 {
		t.Fatal("shared object unpinned prematurely")
	}
	s.Unpin(key)
	if stats := s.Stats(); stats.CleanBytes != 10 {
		t.Fatal("clean object not retained")
	}
}

func TestMissingDirtyObjectRejectsRecovery(t *testing.T) {
	s, err := Open(t.TempDir(), 4096, "metadata")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Recover(map[string]int{chunk.Hash([]byte("missing")): 1}); err == nil {
		t.Fatal("missing dirty object accepted")
	}
}
