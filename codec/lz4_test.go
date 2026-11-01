package codec

import (
	"bytes"
	"context"
	"errors"
	"math/rand"
	"testing"
)

func TestLZ4BoundariesAndChecksum(t *testing.T) {
	rng := rand.New(rand.NewSource(20261101))
	for _, size := range []int{0, 1, 73, 32767, 32768, 65535, 65536, 65537, 1<<20 + 7} {
		for _, random := range []bool{false, true} {
			raw := make([]byte, size)
			if random {
				_, _ = rng.Read(raw)
			}
			var encoded, decoded bytes.Buffer
			stats, err := (LZ4{}).Encode(context.Background(), raw, &encoded)
			if err != nil {
				t.Fatal(size, err)
			}
			if stats.Name != "lz4" || stats.RawSize != int64(size) || stats.StoredSize != int64(encoded.Len()) {
				t.Fatal(stats)
			}
			frame := append([]byte(nil), encoded.Bytes()...)
			if err := (LZ4{}).Decode(context.Background(), &encoded, &decoded); err != nil || !bytes.Equal(raw, decoded.Bytes()) {
				t.Fatalf("size %d random %v: %v", size, random, err)
			}
			frame[len(frame)-1] ^= 1
			if err := (LZ4{}).Decode(context.Background(), bytes.NewReader(frame), new(bytes.Buffer)); err == nil {
				t.Fatal("corrupt LZ4 checksum accepted")
			}
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := (LZ4{}).Encode(ctx, []byte("cancel"), new(bytes.Buffer)); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
