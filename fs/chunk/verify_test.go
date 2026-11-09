package chunk

import (
	"bytes"
	"context"
	"testing"
)

func TestDecodeVerifiedRejectsWrongHashAndExpansion(t *testing.T) {
	for _, name := range []string{"raw", "gzip", "lz4", "zstd", "minlz"} {
		t.Run(name, func(t *testing.T) {
			c, err := CPUCodec(name)
			if err != nil {
				t.Fatal(err)
			}
			raw := bytes.Repeat([]byte("verified compressed raw content"), 1000)
			var encoded bytes.Buffer
			if _, err := c.Encode(context.Background(), raw, &encoded); err != nil {
				t.Fatal(err)
			}
			ref := Ref{Hash: Hash(raw), RawSize: int64(len(raw)), StoredSize: int64(encoded.Len()), Codec: name}
			out, err := DecodeVerified(context.Background(), ref, encoded.Bytes())
			if err != nil || !bytes.Equal(out, raw) {
				t.Fatalf("roundtrip %v", err)
			}
			ref.Hash = Hash([]byte("wrong"))
			if _, err := DecodeVerified(context.Background(), ref, encoded.Bytes()); err == nil {
				t.Fatal("wrong raw hash accepted")
			}
			ref.Hash = Hash(raw)
			ref.RawSize = 1
			if _, err := DecodeVerified(context.Background(), ref, encoded.Bytes()); err == nil {
				t.Fatal("unbounded expansion accepted")
			}
		})
	}
}
