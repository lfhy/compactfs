package files

import (
	"bytes"
	"errors"
	"syscall"
	"testing"
)

func TestDistinctWindowLeasesMergeWithoutLostUpdate(t *testing.T) {
	f := newDirectFixture(t, true)
	ctx := t.Context()
	cs := f.client.ChunkSize()
	data, err := f.client.CreateData(ctx, 1, "random", int64(2*cs))
	if err != nil {
		t.Fatal(err)
	}
	a := data.(*File)
	peer, err := f.peer.OpenData(ctx, a.Inode())
	if err != nil {
		t.Fatal(err)
	}
	b := peer.(*File)
	one, err := a.beginDirect(ctx, "direct.begin", 0, cs)
	if err != nil {
		t.Fatal(err)
	}
	two, err := b.call(ctx, "direct.begin", request{Offset: int64(cs), Size: int64(cs)})
	if err != nil || two.Direct == nil {
		t.Fatalf("disjoint writer blocked: %v", err)
	}
	for _, req := range []request{{Offset: 1, Size: 1}, {Offset: int64(2 * cs), Size: 1}} {
		if _, err := b.call(ctx, "direct.begin", req); !errors.Is(err, syscall.EAGAIN) {
			t.Fatalf("overlapping window or concurrent grow: %v", err)
		}
	}
	if _, err := b.call(ctx, "direct.append", request{Size: 1}); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("append with active windows: %v", err)
	}
	if err := b.Truncate(ctx, 0); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("truncate with active windows: %v", err)
	}
	prefix, suffix := bytes.Repeat([]byte{'a'}, cs), bytes.Repeat([]byte{'b'}, cs)
	p1, err := a.uploadWindow(ctx, one, prefix, 0)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := b.uploadWindow(ctx, *two.Direct, suffix, int64(cs))
	if err != nil {
		t.Fatal(err)
	}
	// Commit in reverse order. The first plan's full inode version is now old,
	// but its unchanged window must still merge into the newer inode.
	if _, err := b.call(ctx, "direct.commit", request{Lease: two.Direct.ID, Reference: p2}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.call(ctx, "direct.commit", request{Lease: one.ID, Reference: p1}); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 2*cs)
	if n, err := a.ReadAt(ctx, got, 0); n != len(got) || err != nil || !bytes.Equal(got, append(prefix, suffix...)) {
		t.Fatalf("merged data: n=%d err=%v", n, err)
	}
	if err := b.Truncate(ctx, 1); err != nil {
		t.Fatalf("truncate after both leases finish: %v", err)
	}
}
