package codec

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"testing"
)

func TestGzipEncodingStandardReader(t *testing.T) {
	raw := bytes.Repeat([]byte("standard gzip encoding interoperability\x00\xff"), 8192)
	for level := gzip.HuffmanOnly; level <= gzip.BestCompression; level++ {
		t.Run(fmt.Sprint(level), func(t *testing.T) {
			encoder, err := NewGzip(level)
			if err != nil {
				t.Fatal(err)
			}
			var encoded bytes.Buffer
			stats, err := encoder.Encode(context.Background(), raw, &encoded)
			if err != nil {
				t.Fatal(err)
			}
			if stats.Name != "gzip" || stats.RawSize != int64(len(raw)) || stats.StoredSize != int64(encoded.Len()) {
				t.Fatalf("incorrect encoding stats: %+v", stats)
			}
			reader, err := gzip.NewReader(&encoded)
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := io.ReadAll(reader)
			reader.Close()
			if err != nil || !bytes.Equal(decoded, raw) {
				t.Fatalf("standard gzip decoded different content: %v", err)
			}
		})
	}
}
