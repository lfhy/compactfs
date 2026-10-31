package codec

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"testing"
)

func TestGzipDecoderPreservesStandardWireAndErrors(t *testing.T) {
	g, _ := NewGzip(1)
	raw := bytes.Repeat([]byte("gzip decoder interoperability\n"), 1000)
	var multi bytes.Buffer
	for _, level := range []int{gzip.HuffmanOnly, gzip.NoCompression, gzip.BestSpeed, gzip.BestCompression} {
		var encoded bytes.Buffer
		w, err := gzip.NewWriterLevel(&encoded, level)
		if err != nil {
			t.Fatal(err)
		}
		w.Name = "name"
		w.Comment = "comment"
		if _, err = w.Write(raw); err != nil {
			t.Fatal(err)
		}
		if err = w.Close(); err != nil {
			t.Fatal(err)
		}
		multi.Write(encoded.Bytes())
		var decoded bytes.Buffer
		if err = g.Decode(context.Background(), bytes.NewReader(encoded.Bytes()), &decoded); err != nil || !bytes.Equal(decoded.Bytes(), raw) {
			t.Fatalf("level %d: %v", level, err)
		}
		for _, offset := range []int{encoded.Len() - 8, encoded.Len() - 1} {
			corrupt := bytes.Clone(encoded.Bytes())
			corrupt[offset] ^= 1
			if err = g.Decode(context.Background(), bytes.NewReader(corrupt), io.Discard); !errors.Is(err, gzip.ErrChecksum) {
				t.Fatalf("CRC/ISIZE error changed: %v", err)
			}
		}
		if err = g.Decode(context.Background(), bytes.NewReader(encoded.Bytes()[:encoded.Len()-3]), io.Discard); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("truncated stream accepted: %v", err)
		}
	}
	var decoded bytes.Buffer
	if err := g.Decode(context.Background(), bytes.NewReader(multi.Bytes()), &decoded); err != nil || !bytes.Equal(decoded.Bytes(), bytes.Repeat(raw, 4)) {
		t.Fatalf("multistream: %v", err)
	}
	if err := g.Decode(context.Background(), bytes.NewBufferString("invalid gzip header"), io.Discard); !errors.Is(err, gzip.ErrHeader) {
		t.Fatalf("header error changed: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := g.Decode(ctx, bytes.NewReader(multi.Bytes()), io.Discard); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel ignored: %v", err)
	}
}
