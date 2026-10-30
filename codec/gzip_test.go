package codec

import (
	"bytes"
	"context"
	"testing"
)

func TestGzipRoundTrip(t *testing.T) {
	input := bytes.Repeat([]byte("compactfs codec test data "), 4096)
	codec, err := NewGzip(0)
	if err != nil {
		t.Fatal(err)
	}
	var compressed bytes.Buffer
	stats, err := codec.Encode(context.Background(), input, &compressed)
	if err != nil {
		t.Fatal(err)
	}
	if stats.RawSize != int64(len(input)) || stats.StoredSize != int64(compressed.Len()) {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	var output bytes.Buffer
	if err := codec.Decode(context.Background(), bytes.NewReader(compressed.Bytes()), &output); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(input, output.Bytes()) {
		t.Fatal("gzip round trip mismatch")
	}
}
