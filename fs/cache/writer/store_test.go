package writer

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

func TestResizeNeverEvictsPinnedRaw(t *testing.T) {
	s, err := Open(t.TempDir(), 64, "owner")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	data := bytes.Repeat([]byte("x"), 32)
	key := chunk.Hash(data)
	if err = s.PutPin(context.Background(), key, data); err != nil {
		t.Fatal(err)
	}
	if err = s.Resize(16); err == nil {
		t.Fatal("shrunk below pinned raw")
	}
	if s.Stats().UsedBytes != 32 {
		t.Fatal("dirty raw disappeared")
	}
	s.Unpin(key)
	if err = s.Resize(16); err != nil {
		t.Fatal(err)
	}
	if s.Stats().UsedBytes > 16 {
		t.Fatal("clean cache was not trimmed")
	}
}

func TestConcurrentSameContentSharesCapacityAndPins(t *testing.T) {
	const writers = 32
	data := bytes.Repeat([]byte("shared"), 1<<15)
	s, err := Open(t.TempDir(), int64(len(data)), "metadata")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Recover(nil); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	key := chunk.Hash(data)
	start := make(chan struct{})
	errors := make(chan error, writers)
	for i := 0; i < writers; i++ {
		go func() { <-start; errors <- s.PutPin(ctx, key, data) }()
	}
	close(start)
	for i := 0; i < writers; i++ {
		if err := <-errors; err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < writers-1; i++ {
		s.Unpin(key)
	}
	stats := s.Stats()
	if stats.DirtyChunks != 1 || stats.DirtyBytes != int64(len(data)) || stats.PutBytes != int64(len(data)) || stats.ReservedBytes != 0 {
		t.Fatalf("concurrent pin accounting: %+v", stats)
	}
	s.Unpin(key)
	if stats := s.Stats(); stats.DirtyBytes != 0 || stats.CleanBytes != int64(len(data)) {
		t.Fatalf("last pin did not retire: %+v", stats)
	}
}

func TestConcurrentWritesRespectReservationsAndRemainReadable(t *testing.T) {
	const size = 64 << 10
	s, err := Open(t.TempDir(), 2*size, "metadata")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Recover(nil); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			data := bytes.Repeat([]byte{byte(index + 1)}, size)
			key := chunk.Hash(data)
			if err := s.PutPin(ctx, key, data); err != nil {
				t.Error(err)
				return
			}
			defer s.Unpin(key)
			file, found, err := s.OpenChunk(key)
			if err != nil || !found {
				t.Errorf("pinned file unavailable: %v %v", found, err)
				return
			}
			got, err := io.ReadAll(file)
			_ = file.Close()
			if err != nil || !bytes.Equal(got, data) {
				t.Errorf("published incomplete data: %v", err)
			}
			if stats := s.Stats(); stats.UsedBytes > 2*size || stats.ReservedBytes < 0 {
				t.Errorf("capacity reservation overflow: %+v", stats)
			}
		}(i)
	}
	wg.Wait()
	if stats := s.Stats(); stats.DirtyBytes != 0 || stats.ReservedBytes != 0 || stats.Evictions == 0 {
		t.Fatalf("write completion leaked capacity or pins: %+v", stats)
	}
}

func TestCloseWakesCapacityWaiters(t *testing.T) {
	s, err := Open(t.TempDir(), 4, "metadata")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Recover(nil); err != nil {
		t.Fatal(err)
	}
	if err := s.PutPin(context.Background(), chunk.Hash([]byte("full")), []byte("full")); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { result <- s.PutPin(context.Background(), chunk.Hash([]byte("wait")), []byte("wait")) }()
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	for _, ch := range []<-chan error{closed, result} {
		select {
		case err := <-ch:
			if err != nil && !errors.Is(err, os.ErrClosed) {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("close did not release pending admission")
		}
	}
}

func TestFailedPublicationReleasesReservation(t *testing.T) {
	s, err := Open(t.TempDir(), 4, "metadata")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Recover(nil); err != nil {
		t.Fatal(err)
	}
	data := []byte("data")
	key := chunk.Hash(data)
	// Force the final rename to fail after data has already been written.
	if err := os.Mkdir(s.filename(key), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := s.PutPin(context.Background(), key, data); err == nil {
		t.Fatal("published over a directory")
	}
	if stats := s.Stats(); stats.UsedBytes != 0 || stats.ReservedBytes != 0 {
		t.Fatalf("failed publication leaked capacity: %+v", stats)
	}
	if err := os.Remove(s.filename(key)); err != nil {
		t.Fatal(err)
	}
	if err := s.PutPin(context.Background(), key, data); err != nil {
		t.Fatalf("failed publication stranded same-hash waiters: %v", err)
	}
}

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
