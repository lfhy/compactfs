package backend

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"testing"
)

// 对比新分片目录与已完成持久化屏障的热目录。计时只包含真实不可变发布，最后重新打开并逐字节检查。
func BenchmarkLocalSmallImmutable(b *testing.B) {
	for _, kind := range []string{"spread", "hot"} {
		b.Run(kind, func(b *testing.B) {
			root := b.TempDir()
			local, err := NewLocal(root)
			if err != nil {
				b.Fatal(err)
			}
			ctx := b.Context()
			payload := make([]byte, 48<<10)
			_, _ = rand.New(rand.NewSource(930)).Read(payload)
			key := func(i int) string {
				shard := uint16(i*40503 + 12345)
				if kind == "hot" {
					shard = 1
				}
				return fmt.Sprintf("chunks/xxh3-128/%02x/%02x/%04x%028x", byte(shard>>8), byte(shard), shard, i)
			}
			if kind == "hot" {
				if e := local.PutImmutable(ctx, key(1<<30), bytes.NewReader(payload), int64(len(payload))); e != nil {
					b.Fatal(e)
				}
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := local.PutImmutable(ctx, key(i), bytes.NewReader(payload), int64(len(payload))); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			reopened, err := NewLocal(root)
			if err != nil {
				b.Fatal(err)
			}
			if err := reopened.PutImmutable(ctx, key(0), bytes.NewReader([]byte("different")), 9); !errors.Is(err, ErrExists) {
				b.Fatal(err)
			}
			got := make([]byte, len(payload)+1)
			for i := 0; i < b.N; i++ {
				f, e := reopened.Get(ctx, key(i))
				if e != nil {
					b.Fatal(e)
				}
				n, e := io.ReadFull(f, got)
				closeErr := f.Close()
				if !errors.Is(e, io.ErrUnexpectedEOF) || closeErr != nil || n != len(payload) || !bytes.Equal(got[:n], payload) {
					b.Fatalf("readback %d: n=%d err=%v close=%v", i, n, e, closeErr)
				}
			}
		})
	}
}
