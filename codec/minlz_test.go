package codec

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestMinLZLevelsAndIntegrity(t *testing.T) {
	for _, level := range []int{-1, 0, 1, 2, 3} {
		t.Run(fmt.Sprint(level), func(t *testing.T) {
			c, err := NewMinLZ(level)
			if err != nil {
				t.Fatal(err)
			}
			for _, size := range []int{0, 1, 7, 8, 9, 16383, 16384, 16385, (1 << 20) + 1} {
				pattern := []byte("MinLZ chunk boundaries and independent decoding\n")
				raw := bytes.Repeat(pattern, size/len(pattern)+1)[:size]
				var encoded, decoded bytes.Buffer
				stats, err := c.Encode(context.Background(), raw, &encoded)
				if err != nil || stats.Name != "minlz" || stats.RawSize != int64(size) || stats.StoredSize != int64(encoded.Len()) {
					t.Fatalf("size %d: %+v %v", size, stats, err)
				}
				frame := bytes.Clone(encoded.Bytes())
				if err := c.Decode(context.Background(), bytes.NewReader(frame), &decoded); err != nil || !bytes.Equal(raw, decoded.Bytes()) {
					t.Fatalf("size %d: %v", size, err)
				}
				if err := c.Decode(context.Background(), bytes.NewReader(frame[:len(frame)-1]), new(bytes.Buffer)); err == nil {
					t.Fatal("truncated EOF accepted")
				}
				if size > 0 {
					frame[14] ^= 1
					if err := c.Decode(context.Background(), bytes.NewReader(frame), new(bytes.Buffer)); err == nil {
						t.Fatal("corrupt checksum accepted")
					}
				}
			}
		})
	}
	for _, level := range []int{-2, 4} {
		if _, err := NewMinLZ(level); err == nil {
			t.Fatal("invalid level accepted")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := (&MinLZ{}).Encode(ctx, []byte("canceled"), new(bytes.Buffer)); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
