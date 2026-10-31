package fs

import (
	"bytes"
	"context"
	"testing"

	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/backend"
	"github.com/lfhy/compactfs/chunk"
)

func TestFullOverwriteSkipsMissingOldObjectAcrossOutOfOrderWrites(t *testing.T) {
	f, entry := newReadFixture(t, true, backend.NewMemory())
	f.stagedBufferLimit = 128
	key, _ := chunk.Key(entry.Chunks[0].Hash)
	if err := f.chunks.Backend.Delete(context.Background(), key); err != nil {
		t.Fatal(err)
	}
	h := &Handle{node: &Node{FS: f, Entry: entry}}
	ctx := context.Background()
	for _, index := range []int{3, 1, 0, 2} {
		if err := h.writeBuffered(ctx, bytes.Repeat([]byte("C"), 256), int64(index*256)); err != nil {
			t.Fatal(err)
		}
	}
	if status := h.Fsync(ctx, 0); status != 0 {
		t.Fatal(status)
	}
	if got := stageRead(t, h, 2048, 0); !bytes.Equal(got, append(bytes.Repeat([]byte("C"), 1024), bytes.Repeat([]byte("B"), 1024)...)) {
		t.Fatal("full overwrite lost old neighboring chunk")
	}
	// Only the untouched neighboring B chunk needed a backend load.
	if st := f.chunks.Metrics(); st.BackendGetOps != 1 {
		t.Fatalf("overwritten object was fetched: %+v", st)
	}
	if err := f.Sync(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestPartialOverwriteHydratesOnlyUnwrittenBytes(t *testing.T) {
	for _, beforeFlush := range []bool{false, true} {
		t.Run(map[bool]string{false: "fsync", true: "read"}[beforeFlush], func(t *testing.T) {
			f, entry := newReadFixture(t, true, backend.NewMemory())
			f.stagedBufferLimit = 128
			h := &Handle{node: &Node{FS: f, Entry: entry}}
			ctx := context.Background()
			for _, part := range []struct {
				off  int64
				data string
			}{{700, "tail"}, {50, "first"}, {52, "OVERLAP"}} {
				if err := h.writeBuffered(ctx, []byte(part.data), part.off); err != nil {
					t.Fatal(err)
				}
			}
			if st := f.chunks.Metrics(); st.BackendGetOps != 0 {
				t.Fatal("partial write eagerly fetched old bytes")
			}
			want := bytes.Repeat([]byte("A"), 1024)
			copy(want[700:], "tail")
			copy(want[50:], "first")
			copy(want[52:], "OVERLAP")
			if beforeFlush {
				if got := stageRead(t, h, 1024, 0); !bytes.Equal(got, want) {
					t.Fatal("pending hydration changed written ranges")
				}
			}
			if status := h.Fsync(ctx, 0); status != 0 {
				t.Fatal(status)
			}
			if got := stageRead(t, h, 1024, 0); !bytes.Equal(got, want) {
				t.Fatal("partial flush lost old bytes")
			}
			if st := f.chunks.Metrics(); st.BackendGetOps != 1 {
				t.Fatalf("old object fetched repeatedly: %+v", st)
			}
		})
	}
}

func TestUnhydratedTruncateAndExtendDoNotResurrectTail(t *testing.T) {
	f, entry := newReadFixture(t, true, backend.NewMemory())
	f.stagedBufferLimit = 128
	h := &Handle{node: &Node{FS: f, Entry: entry}}
	ctx := context.Background()
	if err := h.writeBuffered(ctx, []byte("patch"), 50); err != nil {
		t.Fatal(err)
	}
	in := &fuse.SetAttrIn{}
	in.Valid = fuse.FATTR_SIZE
	in.Size = 400
	if status := h.node.Setattr(ctx, h, in, &fuse.AttrOut{}); status != 0 {
		t.Fatal(status)
	}
	if status := h.Fsync(ctx, 0); status != 0 {
		t.Fatal(status)
	}
	if err := h.writeBuffered(ctx, []byte("new tail"), 700); err != nil {
		t.Fatal(err)
	}
	want := make([]byte, 708)
	copy(want, bytes.Repeat([]byte("A"), 400))
	copy(want[50:], "patch")
	copy(want[700:], "new tail")
	if got := stageRead(t, h, len(want), 0); !bytes.Equal(got, want) {
		t.Fatal("truncate resurrected discarded bytes")
	}
	if status := h.Fsync(ctx, 0); status != 0 {
		t.Fatal(status)
	}
	if got := stageRead(t, h, len(want), 0); !bytes.Equal(got, want) {
		t.Fatal("truncate/extend flush changed bytes")
	}
}
