package chunk

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
)

func TestRawRangeUsesOwnedFileAndCountsOnlyRequestedBytes(t *testing.T) {
	b, err := backend.NewLocal(filepath.Join(t.TempDir(), "backend"))
	if err != nil {
		t.Fatal(err)
	}
	s := &Store{Backend: backend.Prefix{Base: b, Prefix: "prefix"}, Codec: codec.Raw{}}
	data := bytes.Repeat([]byte("abcd"), 1024)
	ctx := context.Background()
	ref, err := s.Put(ctx, data)
	if err != nil {
		t.Fatal(err)
	}
	file, err := s.OpenRawRange(ctx, ref, 700, 100)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	key, _ := Key(ref.Hash)
	if err = s.Backend.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 100)
	if n, err := file.ReadAt(got, 700); err != nil || n != 100 || !bytes.Equal(got, data[700:800]) {
		t.Fatalf("open fd invalidated: %d %v", n, err)
	}
	m := s.Metrics()
	if m.BackendRangeOps != 1 || m.BackendRangeBytes != 100 || m.BackendGetBytes != 100 || m.DecodeOps != 0 {
		t.Fatalf("range accounting: %+v", m)
	}
}

func TestRawRangeRejectsMismatchAndAvoidsRemoteProbe(t *testing.T) {
	memory := &Store{Backend: backend.Prefix{Base: backend.NewMemory()}, Codec: codec.Raw{}}
	ref := Ref{Hash: Hash([]byte("data")), Codec: "raw", RawSize: 4, StoredSize: 4}
	if _, err := memory.OpenRawRange(context.Background(), ref, 0, 4); !errors.Is(err, backend.ErrNotSupported) {
		t.Fatalf("remote probe: %v", err)
	}
	if m := memory.Metrics(); m.BackendGetOps != 0 {
		t.Fatal("unsupported range attempted backend I/O")
	}
	b, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := &Store{Backend: b, Codec: codec.Raw{}}
	ref, err = s.Put(context.Background(), []byte("data"))
	if err != nil {
		t.Fatal(err)
	}
	key, _ := Key(ref.Hash)
	if err = os.WriteFile(filepath.Join(b.Root, filepath.FromSlash(key)), []byte("bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = s.OpenRawRange(context.Background(), ref, 0, 4); err == nil {
		t.Fatal("incomplete raw backend accepted")
	}
	if m := s.Metrics(); m.BackendGetErrors != 1 || m.BackendRangeOps != 0 {
		t.Fatalf("bad file accounting: %+v", m)
	}
}
