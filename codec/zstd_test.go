package codec

import (
	"bytes"
	"context"
	"testing"
)

func TestZstdRoundTrip(t *testing.T) {
	input := bytes.Repeat([]byte("compactfs zstd data\n"), 4096)
	encoder, err := NewZstd(1)
	if err != nil {
		t.Fatal(err)
	}
	var compressed bytes.Buffer
	stats, err := encoder.Encode(context.Background(), input, &compressed)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Name != "zstd" || stats.RawSize != int64(len(input)) || stats.StoredSize != int64(compressed.Len()) {
		t.Fatalf("unexpected zstd stats: %+v", stats)
	}
	var decoded bytes.Buffer
	if err := encoder.Decode(context.Background(), &compressed, &decoded); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded.Bytes(), input) {
		t.Fatal("zstd round trip changed the input")
	}
}

func TestZstdRejectsInvalidLevel(t *testing.T) {
	if _, err := NewZstd(-6); err == nil {
		t.Fatal("negative zstd level was accepted")
	}
	if _, err := NewZstd(23); err == nil {
		t.Fatal("oversized zstd level was accepted")
	}
}
