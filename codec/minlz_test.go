package codec

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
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

type minlzErrorWriter struct{ err error }

func (w minlzErrorWriter) Write([]byte) (int, error) { return 0, w.err }

func TestMinLZReuseAfterOutputFailureAndLevelChange(t *testing.T) {
	c := &MinLZ{}
	ctx := context.Background()
	wantErr := errors.New("failed destination")
	for _, size := range []int{4096, (2 << 20) + 1} {
		pattern := []byte("reusable independent MinLZ output\n")
		raw := bytes.Repeat(pattern, size/len(pattern)+1)[:size]
		if _, err := c.Encode(ctx, raw, minlzErrorWriter{wantErr}); !errors.Is(err, wantErr) {
			t.Fatalf("failed output, size %d: %v", size, err)
		}
		for _, level := range []int{0, 3, 1} {
			c.Level = level
			var encoded, decoded bytes.Buffer
			if _, err := c.Encode(ctx, raw, &encoded); err != nil {
				t.Fatal(err)
			}
			if err := c.Decode(ctx, &encoded, &decoded); err != nil || !bytes.Equal(decoded.Bytes(), raw) {
				t.Fatalf("reuse, size %d level %d: %v", size, level, err)
			}
		}
	}
}

func TestMinLZConcurrentIndependentStreams(t *testing.T) {
	c := &MinLZ{}
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for lane := range 16 {
		wg.Go(func() {
			raw := bytes.Repeat([]byte(fmt.Sprintf("independent MinLZ lane %02d\n", lane)), 1024)
			for range 3 {
				var encoded, decoded bytes.Buffer
				if _, err := c.Encode(context.Background(), raw, &encoded); err != nil {
					errs <- err
					return
				}
				if err := c.Decode(context.Background(), &encoded, &decoded); err != nil || !bytes.Equal(raw, decoded.Bytes()) {
					errs <- fmt.Errorf("lane %d independent stream: %v", lane, err)
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestMinLZDecodeSingleCPUDoesNotRecurse(t *testing.T) {
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	raw := bytes.Repeat([]byte("single CPU MinLZ stream\n"), 1<<15)
	var encoded, decoded bytes.Buffer
	c := &MinLZ{}
	if _, err := c.Encode(context.Background(), raw, &encoded); err != nil {
		t.Fatal(err)
	}
	if err := c.Decode(context.Background(), &encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, decoded.Bytes()) {
		t.Fatal("single CPU decoded payload mismatch")
	}
}
