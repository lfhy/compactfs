package chunk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache"
)

type rawReadFunc func([]byte) (int, error)

func (f rawReadFunc) Read(p []byte) (int, error) { return f(p) }

type rawReaderBackend struct {
	backend.Backend
	reader io.Reader
	closed bool
}

func (s *rawReaderBackend) Get(context.Context, string) (io.ReadCloser, error) {
	return rawReadCloser{s}, nil
}

type rawReadCloser struct{ owner *rawReaderBackend }

func (r rawReadCloser) Read(p []byte) (int, error) { return r.owner.reader.Read(p) }
func (r rawReadCloser) Close() error               { r.owner.closed = true; return nil }

func rawFinalReader(data []byte, final error) io.Reader {
	at := 0
	return rawReadFunc(func(p []byte) (int, error) {
		if at == len(data) {
			return 0, io.EOF
		}
		n := copy(p, data[at:])
		at += n
		if at == len(data) {
			return n, final
		}
		return n, nil
	})
}

func TestRawPreallocatedReadValidatesBeforePublishing(t *testing.T) {
	payload := []byte("raw object streamed into buffer")
	checksumError := errors.New("late checksum failure")
	cases := []struct {
		name   string
		reader func(context.CancelFunc) io.Reader
		want   error
		failed bool
	}{
		{"complete", func(context.CancelFunc) io.Reader { return bytes.NewReader(payload) }, nil, false},
		{"data-and-EOF", func(context.CancelFunc) io.Reader { return rawFinalReader(payload, io.EOF) }, nil, false},
		{"terminal-EOF-not-sticky", func(context.CancelFunc) io.Reader {
			read := false
			return rawReadFunc(func(p []byte) (int, error) {
				if read {
					panic("read again after terminal data-and-EOF")
				}
				read = true
				return copy(p, payload), io.EOF
			})
		}, nil, false},
		{"short", func(context.CancelFunc) io.Reader { return bytes.NewReader(payload[:len(payload)-1]) }, io.ErrUnexpectedEOF, true},
		{"long", func(context.CancelFunc) io.Reader { return bytes.NewReader(append(bytes.Clone(payload), 'x')) }, nil, true},
		{"final-data-and-error", func(context.CancelFunc) io.Reader { return rawFinalReader(payload, checksumError) }, checksumError, true},
		{"final-data-and-UnexpectedEOF", func(context.CancelFunc) io.Reader { return rawFinalReader(payload, io.ErrUnexpectedEOF) }, io.ErrUnexpectedEOF, true},
		{"tail-CRC-error", func(context.CancelFunc) io.Reader {
			source := bytes.NewReader(payload)
			return rawReadFunc(func(p []byte) (int, error) {
				n, err := source.Read(p)
				if err == io.EOF {
					err = checksumError
				}
				return n, err
			})
		}, checksumError, true},
		{"tail-data-and-error", func(context.CancelFunc) io.Reader {
			return rawFinalReader(append(bytes.Clone(payload), 'x'), checksumError)
		}, checksumError, true},
		{"cancel-during-read", func(cancel context.CancelFunc) io.Reader {
			return rawReadFunc(func(p []byte) (int, error) { n := copy(p, payload[:3]); cancel(); return n, nil })
		}, context.Canceled, true},
		{"cancel-before-tail", func(cancel context.CancelFunc) io.Reader {
			return rawReadFunc(func(p []byte) (int, error) { n := copy(p, payload); cancel(); return n, nil })
		}, context.Canceled, true},
		{"no-progress", func(context.CancelFunc) io.Reader { return rawReadFunc(func([]byte) (int, error) { return 0, nil }) }, io.ErrNoProgress, true},
		{"tail-no-progress", func(context.CancelFunc) io.Reader {
			source := bytes.NewReader(payload)
			return rawReadFunc(func(p []byte) (int, error) {
				n, err := source.Read(p)
				if err == io.EOF {
					err = nil
				}
				return n, err
			})
		}, io.ErrNoProgress, true},
		{"invalid-count", func(context.CancelFunc) io.Reader {
			return rawReadFunc(func(p []byte) (int, error) { return len(p) + 1, nil })
		}, nil, true},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			source := test.reader(cancel)
			calls := 0
			objects := &rawReaderBackend{reader: rawReadFunc(func(p []byte) (int, error) {
				calls++
				if calls > 103 {
					t.Fatal("unbounded empty reads")
				}
				return source.Read(p)
			})}
			store := &Store{Backend: objects, Codec: codec.Raw{}}
			prefix := []byte("existing prefix:")
			output := bytes.NewBuffer(make([]byte, 0, len(prefix)+len(payload)))
			_, _ = output.Write(prefix)
			address, capacity := &output.Bytes()[0], output.Cap()
			ref := Ref{Hash: Hash(payload), RawSize: int64(len(payload)), StoredSize: int64(len(payload)), Codec: "raw"}
			err := store.Get(ctx, ref, output)
			if (err != nil) != test.failed || test.want != nil && !errors.Is(err, test.want) {
				t.Fatalf("Get error=%v want=%v failed=%t", err, test.want, test.failed)
			}
			want := prefix
			if !test.failed {
				want = append(bytes.Clone(prefix), payload...)
			}
			if !bytes.Equal(output.Bytes(), want) || output.Cap() != capacity || &output.Bytes()[0] != address {
				t.Fatalf("output changed: len=%d cap=%d wantLen=%d cap=%d", output.Len(), output.Cap(), len(want), capacity)
			}
			if !objects.closed {
				t.Fatal("source was not closed")
			}
		})
	}
}

func TestRawPreallocatedEmptyAndPartialBuffers(t *testing.T) {
	for _, prefix := range []string{"", "prefix"} {
		t.Run(prefix, func(t *testing.T) {
			for _, payload := range [][]byte{nil, []byte("body")} {
				output := bytes.NewBuffer(make([]byte, 0, len(prefix)+len(payload)+1))
				_, _ = output.WriteString(prefix)
				available := output.AvailableBuffer()
				address := &available[:1][0]
				capacity := output.Cap()
				store := &Store{Backend: &rawReaderBackend{reader: bytes.NewReader(payload)}, Codec: codec.Raw{}}
				ref := Ref{Hash: Hash(payload), RawSize: int64(len(payload)), StoredSize: int64(len(payload)), Codec: "raw"}
				if err := store.Get(context.Background(), ref, output); err != nil {
					t.Fatal(err)
				}
				if output.String() != prefix+string(payload) || output.Cap() != capacity {
					t.Fatalf("output=%q cap=%d", output.String(), output.Cap())
				}
				all := output.Bytes()[:output.Cap()]
				if &all[len(prefix)] != address {
					t.Fatal("borrowed backing changed")
				}
			}
		})
	}
}

func TestRawReadOtherDestinationsRetainTheirPath(t *testing.T) {
	payload := []byte("short body")
	ref := Ref{Hash: Hash(payload), RawSize: int64(len(payload) + 1), StoredSize: int64(len(payload) + 1), Codec: "raw"}
	t.Run("generic-writer", func(t *testing.T) {
		var output bytes.Buffer
		store := &Store{Backend: &rawReaderBackend{reader: bytes.NewReader(payload)}, Codec: codec.Raw{}}
		if err := store.Get(context.Background(), ref, &readCountingWriter{dst: &output}); err != nil || !bytes.Equal(output.Bytes(), payload) {
			t.Fatalf("generic writer: %q %v", output.Bytes(), err)
		}
	})
	t.Run("insufficient-capacity", func(t *testing.T) {
		var output bytes.Buffer
		store := &Store{Backend: &rawReaderBackend{reader: bytes.NewReader(payload)}, Codec: codec.Raw{}}
		if err := store.Get(context.Background(), ref, &output); err != nil || !bytes.Equal(output.Bytes(), payload) {
			t.Fatalf("small buffer: %q %v", output.Bytes(), err)
		}
	})
	t.Run("stored-size-differs", func(t *testing.T) {
		output := bytes.NewBuffer(make([]byte, 0, 64))
		stored := ref
		stored.StoredSize--
		store := &Store{Backend: &rawReaderBackend{reader: bytes.NewReader(payload)}, Codec: codec.Raw{}}
		if err := store.Get(context.Background(), stored, output); err != nil || !bytes.Equal(output.Bytes(), payload) {
			t.Fatalf("stored size: %q %v", output.Bytes(), err)
		}
	})
	for _, size := range []int64{-1, math.MaxInt64} {
		t.Run("out-of-capacity-reference", func(t *testing.T) {
			output := bytes.NewBuffer(make([]byte, 0, 64))
			other := ref
			other.RawSize = size
			other.StoredSize = size
			store := &Store{Backend: &rawReaderBackend{reader: bytes.NewReader(payload)}, Codec: codec.Raw{}}
			if err := store.Get(context.Background(), other, output); err != nil || !bytes.Equal(output.Bytes(), payload) {
				t.Fatalf("out-of-capacity ref=%d: %q %v", size, output.Bytes(), err)
			}
		})
	}
	t.Run("file", func(t *testing.T) {
		file, err := os.CreateTemp(t.TempDir(), "raw")
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		if _, err = file.Write(payload); err != nil {
			t.Fatal(err)
		}
		if _, err = file.Seek(0, io.SeekStart); err != nil {
			t.Fatal(err)
		}
		output := bytes.NewBuffer(make([]byte, 0, 64))
		store := &Store{Codec: codec.Raw{}}
		if _, err := store.readObject(context.Background(), ref, file, output, false); err != nil || !bytes.Equal(output.Bytes(), payload) {
			t.Fatalf("file: %q %v", output.Bytes(), err)
		}
	})
	t.Run("encoded-cache", func(t *testing.T) {
		local, err := cache.New(t.TempDir(), 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		output := bytes.NewBuffer(make([]byte, 0, 64))
		store := &Store{Backend: &rawReaderBackend{reader: bytes.NewReader(payload)}, Codec: codec.Raw{}, Cache: local}
		if err := store.Get(context.Background(), ref, output); err != nil || !bytes.Equal(output.Bytes(), payload) {
			t.Fatalf("encoded cache: %q %v", output.Bytes(), err)
		}
	})
}
