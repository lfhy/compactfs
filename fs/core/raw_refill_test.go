package core

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
)

func TestRawRefillBoundsCoalescingAndClose(t *testing.T) {
	entered := make(chan struct{}, 1)
	r := startRawRefiller(func(ctx context.Context, key string, data []byte) (bool, error) {
		entered <- struct{}{}
		<-ctx.Done()
		return false, ctx.Err()
	}, 2048)
	data := bytes.Repeat([]byte("a"), 1024)
	ref := chunk.Ref{Hash: chunk.Hash(data), RawSize: 1024}
	r.offer(ref, data)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("worker did not start")
	}
	r.offer(ref, data) // coalesce active hash
	next := bytes.Repeat([]byte("b"), 1024)
	r.offer(chunk.Ref{Hash: chunk.Hash(next), RawSize: 1024}, next)
	last := bytes.Repeat([]byte("c"), 1024)
	r.offer(chunk.Ref{Hash: chunk.Hash(last), RawSize: 1024}, last)
	if st := r.snapshot(); st.Pending != 2 || st.PendingBytes != 2048 || st.Submitted != 2 || st.Skipped != 2 {
		t.Fatalf("bounds: %+v", st)
	}
	done := make(chan struct{})
	go func() { r.close(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("close did not cancel active fill")
	}
	if st := r.snapshot(); st.Pending != 0 || st.PendingBytes != 0 {
		t.Fatalf("leaked queued slices: %+v", st)
	}
	r.offer(ref, data)
	r.close()
}

func TestDecodedBackendReadFillsCleanRawWithoutChangingMetadata(t *testing.T) {
	f, entry := newReadFixture(t, true, backend.NewMemory())
	f.rawRefill = newRawRefiller(f.staging, 8<<10)
	ref := entry.Chunks[0]
	ctx := context.Background()
	got, err := f.readBackendChunk(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, bytes.Repeat([]byte("A"), 1024)) {
		t.Fatal("decoded bytes changed")
	}
	until := time.Now().Add(3 * time.Second)
	for f.rawRefill.snapshot().Pending > 0 && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	if st := f.rawRefill.snapshot(); st.Completed != 1 || st.Bytes != 1024 || st.Pending != 0 || st.Errors != 0 {
		t.Fatalf("fill: %+v", st)
	}
	if st := f.staging.Stats(); st.CleanBytes != 1024 || st.DirtyBytes != 0 {
		t.Fatalf("fill dirtied namespace: %+v", st)
	}
	_, latest, err := f.namespace.GetChunk(entry.Inode, 0)
	if err != nil || latest != ref {
		t.Fatalf("changed metadata: %+v %v", latest, err)
	}
	// Remove the backend object and decoded memory. A subsequent range read
	// must use the raw fd without contacting the decoder or object backend.
	key, _ := chunk.Key(ref.Hash)
	if err = f.chunks.Backend.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	f.decoded.Close()
	f.decoded = nil
	h := &Handle{fs: f, inode: entry.Inode, name: entry.Name}
	if got := stageRead(t, h, 1024, 0); !bytes.Equal(got, bytes.Repeat([]byte("A"), 1024)) {
		t.Fatal("raw cache read changed bytes")
	}
	if st := f.chunks.Metrics(); st.BackendGetOps != 1 {
		t.Fatalf("backend read repeated: %+v", st)
	}
}
