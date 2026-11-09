package cluster

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/lfhy/compactfs/codec"
)

// io.Copy prefers ReaderFrom if available; the bounded writer must not expose
// bytes.Buffer.ReaderFrom because that would bypass its length check.
type plainReader struct{ io.Reader }

func TestBoundedWriterCannotBeBypassedByCopy(t *testing.T) {
	out := &boundedBuffer{limit: 4}
	if n, err := io.Copy(out, plainReader{bytes.NewReader([]byte("larger than maximum"))}); !errors.Is(err, errOutputLimit) || n != 0 || out.Len() != 0 {
		t.Fatalf("unbounded copy: n=%d err=%v len=%d", n, err, out.Len())
	}
}
func TestAdmissionQueueCancelAndRelease(t *testing.T) {
	l, err := newLimiter(1, 0)
	if err != nil {
		t.Fatal(err)
	}
	release, err := l.acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = l.acquire(context.Background()); !errors.Is(err, ErrBusy) {
		t.Fatalf("unbounded admission: %v", err)
	}
	release()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = l.acquire(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled admission: %v", err)
	}
	if len(l.active) != 0 || len(l.admitted) != 0 || l.queued.Load() != 0 {
		t.Fatal("admission leaked resources")
	}
}

func TestChunkBufferPoolDoesNotAllocateForEmptyChunks(t *testing.T) {
	pool := newChunkBufferPool(8<<20, 4)
	if got := pool.get(0); len(got) != 0 || cap(got) != 0 {
		t.Fatalf("empty chunk acquired %d/%d bytes", len(got), cap(got))
	}
	first := pool.get(1 << 20)
	first[0] = 1
	pool.put(first)
	second := pool.get(1 << 20)
	if cap(second) != 8<<20 {
		t.Fatalf("bounded buffer not reused: cap=%d", cap(second))
	}
}

type partialFailure struct{}

func (partialFailure) Name() string { return "gzip" }
func (partialFailure) Encode(_ context.Context, _ []byte, w io.Writer) (codec.Stats, error) {
	_, _ = w.Write([]byte("partial"))
	return codec.Stats{}, errors.New("hardware error")
}
func (partialFailure) Decode(context.Context, io.Reader, io.Writer) error {
	return errors.New("unused")
}
func TestEncoderFailureDoesNotPublishPartialOutput(t *testing.T) {
	data, name, err := encode(context.Background(), partialFailure{}, "gzip", bytes.Repeat([]byte("raw"), 100))
	if err == nil || name != "" || data != nil {
		t.Fatalf("published failed encoding: %q %q %v", data, name, err)
	}
}
