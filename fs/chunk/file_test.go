package chunk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
)

type rawFileResult struct {
	codec.Codec
	stats codec.Stats
}

func (c rawFileResult) EncodeFile(context.Context, *os.File, io.Writer) (codec.Stats, error) {
	return c.stats, nil
}

func TestPutFileRejectsInconsistentRawMarker(t *testing.T) {
	input := []byte("immutable raw result")
	name := filepath.Join(t.TempDir(), "source")
	if err := os.WriteFile(name, input, 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	for _, stats := range []codec.Stats{
		{Name: "raw", RawSize: int64(len(input) + 1), StoredSize: int64(len(input))},
		{Name: "raw", RawSize: int64(len(input)), StoredSize: int64(len(input) + 1)},
	} {
		store := &Store{Backend: backend.NewMemory(), Codec: rawFileResult{Codec: mustGzip(t), stats: stats}}
		if _, err := store.PutFile(context.Background(), file); err == nil {
			t.Fatal("inconsistent raw marker was published")
		}
		if metrics := store.Metrics(); metrics.BackendPutOps != 0 {
			t.Fatalf("invalid output reached backend: %+v", metrics)
		}
	}
}

func TestPutFileWithHashVerifiesBeforePublication(t *testing.T) {
	ctx := context.Background()
	input := []byte("durable raw content")
	name := filepath.Join(t.TempDir(), "chunk")
	if err := os.WriteFile(name, input, 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	objects := backend.NewMemory()
	store := &Store{Backend: objects, Codec: codec.Raw{}, MaxAttempts: 3}
	wrong := Hash([]byte("different content"))
	if _, err := store.PutFileWithHash(ctx, file, wrong); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("corrupt staged file was accepted: %v", err)
	}
	for _, digest := range []string{"", "malformed", strings.Repeat("a", 64)} {
		if _, err := store.PutFileWithHash(ctx, file, digest); err == nil {
			t.Fatalf("invalid expected hash accepted: %q", digest)
		}
	}
	if m := store.Metrics(); m.BackendStatOps != 0 || m.BackendPutOps != 0 || m.EncodeOps != 0 || m.PutErrors != 1 {
		t.Fatalf("mismatched data reached the backend or encoder: %+v", m)
	}
	ref, err := store.PutFileWithHash(ctx, file, Hash(input))
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := store.Get(ctx, ref, &output); err != nil || !bytes.Equal(output.Bytes(), input) {
		t.Fatalf("verified file round trip: %v", err)
	}
}

func TestPutFileWithHashRetriesAndRetainsAddress(t *testing.T) {
	input := []byte("immutable verified chunk retry")
	name := filepath.Join(t.TempDir(), "chunk")
	if err := os.WriteFile(name, input, 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	store := &Store{Backend: &retryBackend{base: backend.NewMemory(), failures: 1}, Codec: codec.Raw{}, MaxAttempts: 2}
	ref, err := store.PutFileWithHash(context.Background(), file, Hash(input))
	if err != nil || ref.Hash != Hash(input) || store.Metrics().BackendPutOps != 2 {
		t.Fatalf("verified retry: %+v %v %+v", ref, err, store.Metrics())
	}
}

func TestPutFileRetainsFormatsOffsetAndOwnership(t *testing.T) {
	zstd, err := codec.NewZstd(1)
	if err != nil {
		t.Fatal(err)
	}
	for _, algorithm := range []codec.Codec{codec.Raw{}, mustGzip(t), zstd} {
		t.Run(algorithm.Name(), func(t *testing.T) {
			root := t.TempDir()
			input := bytes.Repeat([]byte("mapped immutable chunk\n"), 10000)
			name := filepath.Join(root, "source")
			if err := os.WriteFile(name, input, 0o600); err != nil {
				t.Fatal(err)
			}
			file, err := os.Open(name)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			if _, err := file.Seek(10, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			objects, err := backend.NewLocal(filepath.Join(root, "backend"))
			if err != nil {
				t.Fatal(err)
			}
			store := &Store{Backend: objects, Codec: algorithm}
			ref, err := store.PutFile(context.Background(), file)
			if err != nil {
				t.Fatal(err)
			}
			if ref.Hash != Hash(input) || ref.Codec != algorithm.Name() {
				t.Fatalf("file chunk changed addressing or encoding: %+v", ref)
			}
			if off, err := file.Seek(0, io.SeekCurrent); err != nil || off != 10 {
				t.Fatalf("PutFile changed source fd: %d %v", off, err)
			}
			if algorithm.Name() == "raw" {
				key, _ := Key(ref.Hash)
				a, _ := file.Stat()
				b, err := os.Stat(filepath.Join(objects.Root, filepath.FromSlash(key)))
				if err != nil || !os.SameFile(a, b) {
					t.Fatalf("raw file import copied data: %v", err)
				}
				if metrics := store.Metrics(); metrics.BackendImportBytes != int64(len(input)) || metrics.EncodeOps != 0 {
					t.Fatalf("raw import counters: %+v", metrics)
				}
			}
			if err := os.Remove(name); err != nil {
				t.Fatal(err)
			}
			var decoded bytes.Buffer
			if err := store.Get(context.Background(), ref, &decoded); err != nil || !bytes.Equal(decoded.Bytes(), input) {
				t.Fatalf("backend lost file data after cache unlink: %v", err)
			}
		})
	}
}

func TestConcurrentCodecsKeepOneImmutableRepresentation(t *testing.T) {
	root := t.TempDir()
	objects, err := backend.NewLocal(filepath.Join(root, "backend"))
	if err != nil {
		t.Fatal(err)
	}
	input := bytes.Repeat([]byte("concurrent raw and compressed publication\n"), 10000)
	name := filepath.Join(root, "source")
	if err := os.WriteFile(name, input, 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	zstd, err := codec.NewZstd(1)
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	results := make(chan Ref, 24)
	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		algorithm := []codec.Codec{codec.Raw{}, mustGzip(t), zstd}[i%3]
		store := &Store{Backend: objects, Codec: algorithm}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ref, err := store.PutFile(context.Background(), file)
			if err != nil {
				t.Error(err)
				return
			}
			results <- ref
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	var first Ref
	reader := &Store{Backend: objects, Codec: codec.Raw{}}
	for ref := range results {
		if first.Hash == "" {
			first = ref
		}
		if ref != first {
			t.Fatalf("concurrent writers disagree on object encoding: %+v %+v", first, ref)
		}
		var decoded bytes.Buffer
		if err := reader.Get(context.Background(), ref, &decoded); err != nil || !bytes.Equal(input, decoded.Bytes()) {
			t.Fatalf("published representation no longer matches reference: %v", err)
		}
	}
}

func TestPutFileFallsBackWhenSourcePathIsGoneOrReplaced(t *testing.T) {
	for _, replace := range []bool{false, true} {
		root := t.TempDir()
		name := filepath.Join(root, "source")
		input := []byte("keep the bytes of the open fd")
		if err := os.WriteFile(name, input, 0o600); err != nil {
			t.Fatal(err)
		}
		file, err := os.Open(name)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		if err := os.Remove(name); err != nil {
			t.Fatal(err)
		}
		if replace {
			if err := os.WriteFile(name, []byte("a different inode"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		objects, err := backend.NewLocal(filepath.Join(root, "backend"))
		if err != nil {
			t.Fatal(err)
		}
		store := &Store{Backend: objects, Codec: codec.Raw{}}
		ref, err := store.PutFile(context.Background(), file)
		if err != nil {
			t.Fatal(err)
		}
		var decoded bytes.Buffer
		if err := store.Get(context.Background(), ref, &decoded); err != nil || !bytes.Equal(decoded.Bytes(), input) {
			t.Fatalf("streaming fallback changed file data: %v", err)
		}
		if metrics := store.Metrics(); metrics.BackendImportFallbacks != 1 || metrics.BackendImportOps != 0 {
			t.Fatalf("fallback counters: %+v", metrics)
		}
	}
}
