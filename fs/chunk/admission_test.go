package chunk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
)

type admissionBackend struct {
	backend.Backend
	wait    <-chan struct{}
	entered chan struct{}
	active  atomic.Int64
	maximum atomic.Int64
}

func (b *admissionBackend) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	n := b.active.Add(1)
	defer b.active.Add(-1)
	for old := b.maximum.Load(); n > old; old = b.maximum.Load() {
		if b.maximum.CompareAndSwap(old, n) {
			break
		}
	}
	select {
	case b.entered <- struct{}{}:
	default:
	}
	select {
	case <-b.wait:
		return b.Backend.Put(ctx, key, r, size)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestUploadAdmissionBoundsBytesFilesAndCDC(t *testing.T) {
	for _, entry := range []string{"bytes", "file", "verified-file"} {
		for _, cdc := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/cdc=%t", entry, cdc), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				const uploads, limit = 6, 2
				proceed := make(chan struct{})
				var proceedOnce sync.Once
				releaseBackend := func() { proceedOnce.Do(func() { close(proceed) }) }
				defer releaseBackend()
				objects := &admissionBackend{Backend: backend.NewMemory(), wait: proceed, entered: make(chan struct{}, uploads)}
				permits := make(chan struct{}, limit)
				attempts := make(chan struct{}, uploads)
				var acquired, released atomic.Int64
				store := &Store{Backend: objects, Codec: codec.Raw{}, Admission: func(ctx context.Context) (func(), error) {
					attempts <- struct{}{}
					select {
					case permits <- struct{}{}:
						acquired.Add(1)
						return func() { released.Add(1); <-permits }, nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}}
				if cdc {
					store.Chunking = ChunkingOptions{Mode: FastCDC, MinSize: 1024, AvgSize: 2048, MaxSize: 4096}
				}
				type result struct {
					input []byte
					ref   Ref
					err   error
				}
				results := make(chan result, uploads)
				var wg sync.WaitGroup
				defer func() { cancel(); releaseBackend(); wg.Wait() }()
				for i := 0; i < uploads; i++ {
					input := cdcData(32 << 10)
					for j := range input {
						input[j] ^= byte(i * 29)
					}
					var file *os.File
					if entry != "bytes" {
						name := filepath.Join(t.TempDir(), "raw")
						if err := os.WriteFile(name, input, 0600); err != nil {
							t.Fatal(err)
						}
						var err error
						file, err = os.Open(name)
						if err != nil {
							t.Fatal(err)
						}
						t.Cleanup(func() { _ = file.Close() })
					}
					wg.Add(1)
					go func() {
						defer wg.Done()
						var ref Ref
						var err error
						switch entry {
						case "bytes":
							ref, err = store.Put(ctx, input)
						case "file":
							ref, err = store.PutFile(ctx, file)
						case "verified-file":
							ref, err = store.PutFileWithHash(ctx, file, Hash(input))
						}
						results <- result{input, ref, err}
					}()
				}
				// Every top-level upload must pass admission, including queued files.
				// CDC leaves must not recursively consume a second permit.
				for i := 0; i < uploads; i++ {
					select {
					case <-attempts:
					case <-ctx.Done():
						t.Fatal("upload bypassed admission or nested a CDC permit")
					}
				}
				for i := 0; i < limit; i++ {
					select {
					case <-objects.entered:
					case <-ctx.Done():
						t.Fatal("admitted uploads did not reach publication")
					}
				}
				if got := acquired.Load(); got != limit {
					t.Fatalf("admitted %d uploads with limit %d", got, limit)
				}
				releaseBackend()
				wg.Wait()
				close(results)
				for r := range results {
					if r.err != nil {
						t.Fatal(r.err)
					}
					var decoded bytes.Buffer
					if err := store.Get(ctx, r.ref, &decoded); err != nil || !bytes.Equal(decoded.Bytes(), r.input) {
						t.Fatalf("admitted upload corrupted readback: %v", err)
					}
					if cdc && r.ref.Codec != CDCCodec {
						t.Fatal("test did not exercise multiple CDC leaves")
					}
				}
				if got := objects.maximum.Load(); got != limit {
					t.Fatalf("backend concurrency = %d, want %d", got, limit)
				}
				if acquired.Load() != uploads || released.Load() != uploads || len(permits) != 0 {
					t.Fatalf("permit leaked: acquired=%d released=%d held=%d", acquired.Load(), released.Load(), len(permits))
				}
			})
		}
	}
}

func TestUploadAdmissionReleasesAfterChecksumFailureAndCancellation(t *testing.T) {
	input := []byte("immutable staged input")
	name := filepath.Join(t.TempDir(), "raw")
	if err := os.WriteFile(name, input, 0600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var acquired, released atomic.Int64
	store := &Store{Backend: backend.NewMemory(), Codec: codec.Raw{}, Admission: func(ctx context.Context) (func(), error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		acquired.Add(1)
		return func() { released.Add(1) }, nil
	}}
	if _, err = store.PutFileWithHash(context.Background(), file, Hash([]byte("wrong"))); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = store.Put(ctx, input); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if acquired.Load() != 1 || released.Load() != 1 {
		t.Fatalf("failure/cancellation leaked a permit: acquired=%d released=%d", acquired.Load(), released.Load())
	}
}
