package chunk

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
)

// The source is an in-memory non-file stream. This benchmark measures Store.Get
// allocations/copying into core's preallocated output shape, not Unix transport,
// native device I/O, checksum throughput, or end-to-end FUSE performance.
type benchmarkRawStream struct {
	backend.Backend
	data []byte
}

func (s benchmarkRawStream) Get(context.Context, string) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(s.data)), nil
}

func BenchmarkRawStreamPreallocatedGet4MiB(b *testing.B) {
	const size = 4 << 20
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(i*31 + 17)
	}
	store := &Store{Backend: benchmarkRawStream{data: payload}, Codec: codec.Raw{}}
	ref := Ref{Hash: Hash(payload), RawSize: size, StoredSize: size, Codec: "raw"}
	output := bytes.NewBuffer(make([]byte, 0, size))
	ctx := context.Background()
	b.ReportAllocs()
	b.SetBytes(size)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		output.Reset()
		if err := store.Get(ctx, ref, output); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if !bytes.Equal(output.Bytes(), payload) {
		b.Fatal("raw stream contents changed")
	}
}
