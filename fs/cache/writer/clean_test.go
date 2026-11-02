package writer

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

func TestCleanFillDurabilityAndDirtyPriority(t *testing.T) {
	root := filepath.Join(t.TempDir(), "raw")
	s, err := Open(root, 64, "meta")
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Recover(nil); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	data := []byte("clean data")
	key := chunk.Hash(data)
	if ok, err := s.PutClean(ctx, key, data); err != nil || !ok {
		t.Fatalf("fill: %v %v", ok, err)
	}
	if st := s.Stats(); st.CleanBytes != int64(len(data)) || st.DirtyBytes != 0 || st.PutBytes != 0 || st.CleanPutBytes != int64(len(data)) {
		t.Fatalf("accounting: %+v", st)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(root, 64, "meta")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.Recover(nil); err != nil {
		t.Fatal(err)
	}
	file, ok, err := s.OpenChunk(key)
	if err != nil || !ok {
		t.Fatalf("reopen: %v %v", ok, err)
	}
	got, err := io.ReadAll(file)
	file.Close()
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("durability: %q %v", got, err)
	}
	if err = s.PutPin(ctx, key, data); err != nil {
		t.Fatal(err)
	}
	// Fill must not replace a pinned object or lose its pin, even with bad bytes.
	if ok, err = s.PutClean(ctx, key, bytes.Repeat([]byte("x"), len(data))); err != nil || ok {
		t.Fatalf("replaced pin: %v %v", ok, err)
	}
	s.pinWriters.Add(1)
	if ok, err = s.PutClean(ctx, chunk.Hash([]byte("other")), []byte("other")); err != nil || ok {
		t.Fatalf("priority: %v %v", ok, err)
	}
	s.pinWriters.Add(-1)
	if st := s.Stats(); st.DirtyChunks != 1 || st.DirtyBytes != int64(len(data)) {
		t.Fatalf("lost pin: %+v", st)
	}
	s.Unpin(key)
	if ok, err = s.PutClean(ctx, chunk.Hash([]byte("bad")), []byte("wrong")); err == nil || ok {
		t.Fatalf("unverified data: %v %v", ok, err)
	}
	if st := s.Stats(); st.ReservedBytes != 0 {
		t.Fatalf("failed fill leaked: %+v", st)
	}
}

func TestCleanFillNeverWaitsForDirtyCapacity(t *testing.T) {
	s, err := Open(t.TempDir(), 16, "meta")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.Recover(nil); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	full := bytes.Repeat([]byte("a"), 16)
	if err = s.PutPin(ctx, chunk.Hash(full), full); err != nil {
		t.Fatal(err)
	}
	result := make(chan bool, 1)
	go func() { ok, err := s.PutClean(ctx, chunk.Hash([]byte("b")), []byte("b")); result <- !ok && err == nil }()
	select {
	case ok := <-result:
		if !ok {
			t.Fatal("fill admitted over dirty capacity")
		}
	case <-time.After(time.Second):
		t.Fatal("optional fill blocked")
	}
}

func TestCleanAndPinnedPublicationShareReservation(t *testing.T) {
	s, err := Open(t.TempDir(), 1<<20, "meta")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.Recover(nil); err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("same"), 8192)
	key := chunk.Hash(data)
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				if err := s.PutPin(ctx, key, data); err != nil {
					t.Error(err)
				}
			} else {
				if _, err := s.PutClean(ctx, key, data); err != nil {
					t.Error(err)
				}
			}
		}(i)
	}
	wg.Wait()
	if st := s.Stats(); st.DirtyChunks != 1 || st.UsedBytes != int64(len(data)) || st.ReservedBytes != 0 {
		t.Fatalf("publication: %+v", st)
	}
	for i := 0; i < 11; i++ {
		s.Unpin(key)
	}
	if st := s.Stats(); st.DirtyChunks != 1 {
		t.Fatalf("pin lost: %+v", st)
	}
	s.Unpin(key)
	if st := s.Stats(); st.DirtyChunks != 0 || st.CleanBytes != int64(len(data)) {
		t.Fatalf("pin leak: %+v", st)
	}
}
