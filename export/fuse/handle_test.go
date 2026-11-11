package fuse

import (
	"bytes"
	"context"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/option"
)

type readLeaseProbe struct {
	data   []byte
	status syscall.Errno
	done   int
}

func (r *readLeaseProbe) Size() int { return len(r.data) }
func (r *readLeaseProbe) Bytes([]byte) ([]byte, syscall.Errno) {
	return r.data, r.status
}
func (r *readLeaseProbe) Done() {
	r.done++
	clear(r.data)
}

func TestBorrowedReadReplyLifetime(t *testing.T) {
	lease := &readLeaseProbe{data: []byte("verified bytes")}
	dest := make([]byte, len(lease.data))
	result, status := prepareBorrowedReadResult(lease, dest)
	if status != 0 {
		t.Fatal(status)
	}
	vector, ok := result.(interface {
		Slices() ([][]byte, gofuse.Status)
	})
	if !ok {
		t.Fatal("borrowed bytes should use the vectored write path")
	}
	slices, code := vector.Slices()
	if !code.Ok() || len(slices) != 1 || len(slices[0]) != len(lease.data) ||
		&lease.data[0] != &slices[0][0] || string(slices[0]) != "verified bytes" || lease.done != 0 {
		t.Fatalf("lease was copied or released before the reply: %v %v done=%d", slices, code, lease.done)
	}
	materialized, code := result.Bytes(dest)
	if !code.Ok() || len(materialized) != len(dest) || &dest[0] != &materialized[0] || !bytes.Equal(materialized, lease.data) {
		t.Fatal("fallback did not materialize into the reply buffer")
	}
	result.Done()
	result.Done()
	if lease.done != 1 || result.Size() != 0 || string(materialized) != "verified bytes" {
		t.Fatalf("lease release or copied reply is invalid: done=%d size=%d bytes=%q", lease.done, result.Size(), materialized)
	}
}

func TestBorrowedReadUnusableReplyReleasesLease(t *testing.T) {
	for _, lease := range []*readLeaseProbe{{}, {data: []byte("failed"), status: syscall.EIO}} {
		result, status := prepareBorrowedReadResult(lease, nil)
		if status != lease.status || result.Size() != 0 || lease.done != 1 {
			t.Fatalf("unusable lease was transferred: status=%v size=%d done=%d", status, result.Size(), lease.done)
		}
	}
}

func TestCreateAndOpenBorrowVerifiedRead(t *testing.T) {
	root, _ := metadataFixture(t, option.WithRead(option.ReadConfig{CacheBytes: 8 << 20, Workers: 2}))
	ctx := context.Background()
	child, created, _, status := root.Create(ctx, "borrowed", 0, 0o644, &gofuse.EntryOut{})
	if status != 0 {
		t.Fatal(status)
	}
	h := created.(*Handle)
	t.Cleanup(func() { _ = h.Release(ctx) })
	want := bytes.Repeat([]byte("verified"), 512)
	if n, status := h.Write(ctx, want, 0); status != 0 || n != uint32(len(want)) {
		t.Fatalf("write: %d %v", n, status)
	}
	if status := h.Fsync(ctx, 0); status != 0 {
		t.Fatal(status)
	}
	opened, _, status := child.Operations().(*Node).Open(ctx, 0)
	if status != 0 {
		t.Fatal(status)
	}
	reader := opened.(*Handle)
	t.Cleanup(func() { _ = reader.Release(ctx) })
	for _, handle := range []*Handle{h, reader} {
		dest := make([]byte, 1024)
		result, status := handle.Read(ctx, dest, 16)
		if status != 0 {
			t.Fatal(status)
		}
		defer result.Done()
		borrowed, ok := result.(*borrowedReadResult)
		if !ok {
			t.Fatalf("single verified window did not transfer its lease: %T", result)
		}
		slices, code := borrowed.Slices()
		if !code.Ok() || !bytes.Equal(slices[0], want[16:16+len(dest)]) || !bytes.Equal(dest, make([]byte, len(dest))) {
			t.Fatal("borrowed reply changed the data or materialized an unnecessary copy")
		}
	}
}
