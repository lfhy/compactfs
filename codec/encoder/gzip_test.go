package encoder

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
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

func TestGzipEncoderReuseAfterFailureAndLevelChange(t *testing.T) {
	encoder, _ := NewGzip(1)
	raw := bytes.Repeat([]byte("encoder state must reset"), 8192)
	failure := errors.New("destination failed")
	if _, err := encoder.Encode(context.Background(), raw, gzipFailWriter{failure}); !errors.Is(err, failure) {
		t.Fatalf("lost destination error: %v", err)
	}
	for _, level := range []int{1, 1, 9, gzip.NoCompression, 1} {
		encoder.Level = level
		var encoded bytes.Buffer
		if _, err := encoder.Encode(context.Background(), raw, &encoded); err != nil {
			t.Fatal(err)
		}
		if level == gzip.NoCompression && encoded.Len() < len(raw) {
			t.Fatal("reused compressor ignored level change to NoCompression")
		}
		reader, err := gzip.NewReader(&encoded)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := io.ReadAll(reader)
		reader.Close()
		if err != nil || !bytes.Equal(decoded, raw) {
			t.Fatalf("stale compressor state: %v", err)
		}
	}
}

type gzipFailWriter struct{ err error }

func (w gzipFailWriter) Write([]byte) (int, error) { return 0, w.err }
