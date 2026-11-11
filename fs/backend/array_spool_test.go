package backend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"
)

type arraySpoolReadFunc func([]byte) (int, error)

func (f arraySpoolReadFunc) Read(p []byte) (int, error) { return f(p) }

func TestArraySpoolFailuresReleaseTemporaryFiles(t *testing.T) {
	readFailure := errors.New("source failed after data")
	for _, failure := range []string{"read", "cancel", "size"} {
		t.Run(failure, func(t *testing.T) {
			a := &Array{options: ArrayOptions{TempDir: t.TempDir()}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			payload := []byte("partial input")
			var r io.Reader = bytes.NewReader(payload)
			wantErr, size := readFailure, int64(len(payload))
			switch failure {
			case "read":
				r = arraySpoolReadFunc(func(p []byte) (int, error) { return copy(p, payload), readFailure })
			case "cancel":
				wantErr = context.Canceled
				r = arraySpoolReadFunc(func(p []byte) (int, error) {
					cancel()
					return copy(p, payload), nil
				})
			case "size":
				size--
				wantErr = nil
			}
			if _, err := a.spool(ctx, r, size); err == nil || wantErr != nil && !errors.Is(err, wantErr) {
				t.Fatalf("spool failure: %v, want %v", err, wantErr)
			}
			if names, err := os.ReadDir(a.options.TempDir); err != nil || len(names) != 0 {
				t.Fatalf("failed spool left files: %v %v", names, err)
			}
			// A failed copy returns its buffer. A subsequent copy must still
			// produce an independent, complete snapshot and consume its input.
			input := bytes.NewReader(payload)
			f, err := a.spool(context.Background(), input, int64(len(payload)))
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(f.File)
			if err != nil || !bytes.Equal(got, payload) || f.sum != sha256.Sum256(payload) || input.Len() != 0 {
				t.Fatalf("subsequent snapshot: %q %v", got, err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestArraySpoolConcurrentSnapshots(t *testing.T) {
	const workers = 32
	a := &Array{options: ArrayOptions{TempDir: t.TempDir()}}
	entered, release, results := make(chan struct{}, workers), make(chan struct{}), make(chan error, workers)
	for index := range workers {
		go func() {
			payload := bytes.Repeat([]byte{byte(index)}, (1<<20)+index+1)
			source, first := bytes.NewReader(payload), true
			r := arraySpoolReadFunc(func(p []byte) (int, error) {
				if first {
					first = false
					entered <- struct{}{}
					<-release
				}
				return source.Read(p)
			})
			f, err := a.spool(context.Background(), r, int64(len(payload)))
			if first {
				// Even a failure before the first Read must release the
				// coordinator rather than strand the other workers.
				entered <- struct{}{}
			}
			if err == nil {
				got, readErr := io.ReadAll(f.File)
				if readErr != nil || !bytes.Equal(got, payload) || f.sum != sha256.Sum256(payload) {
					err = fmt.Errorf("snapshot %d differs: %v", index, readErr)
				}
				if closeErr := f.Close(); err == nil {
					err = closeErr
				}
			}
			results <- err
		}()
	}
	for range workers {
		<-entered
	}
	close(release)
	for range workers {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	if names, err := os.ReadDir(a.options.TempDir); err != nil || len(names) != 0 {
		t.Fatalf("successful spools left files: %v %v", names, err)
	}
}

// This measures source preparation plus a read of the resulting snapshot. The
// old 32 KiB path is retained here for comparison; neither path measures durable
// member commits or the end-to-end filesystem.
func BenchmarkArraySpool(b *testing.B) {
	for _, workers := range []int{1, 32} {
		for _, mode := range []string{"spool32k", "spool1m"} {
			b.Run(fmt.Sprintf("%s/workers%d", mode, workers), func(b *testing.B) {
				a := &Array{options: ArrayOptions{TempDir: b.TempDir()}}
				payload := bytes.Repeat([]byte("array input benchmark payload"), (4<<20)/29+1)[:4<<20]
				jobs, results := make(chan struct{}), make(chan error, workers)
				for range workers {
					go func() {
						var failed error
						for range jobs {
							if failed != nil {
								continue
							}
							var f *arrayFile
							if mode == "spool1m" {
								f, failed = a.spool(context.Background(), bytes.NewReader(payload), int64(len(payload)))
							} else {
								f, failed = a.temporary()
								if failed == nil {
									_, failed = io.Copy(io.MultiWriter(f.File, sha256.New()), contextReader{context.Background(), bytes.NewReader(payload)})
									if failed == nil {
										_, failed = f.Seek(0, io.SeekStart)
									}
								}
							}
							if failed == nil {
								_, failed = io.Copy(io.Discard, f.File)
							}
							if f != nil {
								if closeErr := f.Close(); failed == nil {
									failed = closeErr
								}
							}
						}
						results <- failed
					}()
				}
				b.SetBytes(int64(len(payload)))
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					jobs <- struct{}{}
				}
				close(jobs)
				for range workers {
					if err := <-results; err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
