package files

import (
	"bytes"
	"context"
	"errors"
	"io"
	"syscall"
	"testing"
	"time"
)

func TestDirectAppendPublishesAllWindowsTogether(t *testing.T) {
	for _, cdc := range []bool{false, true} {
		name := "fixed"
		if cdc {
			name = "fastcdc"
		}
		t.Run(name, func(t *testing.T) {
			f := newDirectFixture(t, cdc)
			ctx := t.Context()
			cs := f.client.ChunkSize()
			data, err := f.client.CreateData(ctx, 1, "appended", 0)
			if err != nil {
				t.Fatal(err)
			}
			writer := data.(*File)
			peer, err := f.peer.OpenData(ctx, writer.Inode())
			if err != nil {
				t.Fatal(err)
			}
			start := int64(cs - 3)
			if err := writer.Truncate(ctx, start); err != nil {
				t.Fatal(err)
			}
			if n, err := writer.WriteAt(ctx, []byte("old"), start-3); n != 3 || err != nil {
				t.Fatalf("prefix: n=%d err=%v", n, err)
			}
			body := bytes.Repeat([]byte("append"), cs/3)
			dp, err := writer.beginDirect(ctx, "direct.append", 0, len(body))
			if err != nil || dp.Size != start {
				t.Fatalf("plan EOF=%d err=%v", dp.Size, err)
			}
			first, err := writer.uploadWindow(ctx, &dp, body[:3], start)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := writer.call(ctx, "direct.commit", request{Lease: dp.ID, References: []wireRef{first}}); !errors.Is(err, syscall.EINVAL) {
				t.Fatalf("incomplete range commit: %v", err)
			}
			if got, err := peer.Stat(ctx); err != nil || got.Size != start {
				t.Fatalf("staged data reached EOF: size=%d err=%v", got.Size, err)
			}
			if _, err := peer.(*File).call(ctx, "direct.append", request{Size: 1}); !errors.Is(err, syscall.EAGAIN) {
				t.Fatalf("competing EOF lease: %v", err)
			}
			// Expire an in-flight lease after its first window reached Data.
			f.server.mu.Lock()
			f.server.leases[dp.ID].plan.Expires = time.Now().Add(-time.Second)
			f.server.mu.Unlock()
			offset, n, err := peer.(*File).Append(ctx, body)
			if offset != start || n != len(body) || err != nil {
				t.Fatalf("replacement: off=%d n=%d err=%v", offset, n, err)
			}
			if _, err := writer.call(ctx, "direct.commit", request{Lease: dp.ID, References: []wireRef{first}}); !errors.Is(err, syscall.ESTALE) {
				t.Fatalf("delayed commit: %v", err)
			}
			got := make([]byte, 3+len(body))
			n, err = writer.ReadAt(ctx, got, start-3)
			if n != len(got) || err != nil || !bytes.Equal(got, append([]byte("old"), body...)) {
				t.Fatalf("read: n=%d err=%v", n, err)
			}
			if n, err := writer.ReadAt(ctx, got[:1], start+int64(len(body))); n != 0 || !errors.Is(err, io.EOF) {
				t.Fatalf("read beyond appended data: n=%d err=%v", n, err)
			}
		})
	}
}

func TestDirectAppendFailedUploadLeavesEOFUnchanged(t *testing.T) {
	f := newDirectFixture(t, false)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	data, err := f.client.CreateData(ctx, 1, "appended", 0)
	if err != nil {
		t.Fatal(err)
	}
	writer := data.(*File)
	f.fail.Store(true)
	if _, n, err := writer.Append(ctx, []byte("not published")); err == nil || n != 0 {
		t.Fatalf("append to failed Data: n=%d err=%v", n, err)
	}
	f.fail.Store(false)
	if stat, err := writer.Stat(ctx); stat.Size != 0 || err != nil {
		t.Fatalf("EOF after failed append: size=%d err=%v", stat.Size, err)
	}
	if offset, n, err := writer.Append(ctx, []byte("published")); offset != 0 || n != 9 || err != nil {
		t.Fatalf("append after recovery: offset=%d n=%d err=%v", offset, n, err)
	}
}
