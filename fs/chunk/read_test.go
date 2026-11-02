package chunk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache"
)

type failingDecodeCodec struct{ codec.Codec }

func (c failingDecodeCodec) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	_, _ = dst.Write([]byte("partial"))
	return errors.New("decode failed")
}

func TestCachedPartialDecodeDoesNotAppendBackendOutput(t *testing.T) {
	ctx := context.Background()
	local, err := cache.New(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	store := &Store{Backend: backend.NewMemory(), Codec: mustGzip(t), Cache: local}
	ref, err := store.Put(ctx, bytes.Repeat([]byte("correct data"), 4096))
	if err != nil {
		t.Fatal(err)
	}
	store.Decoders = map[string]codec.Codec{"gzip": failingDecodeCodec{Codec: mustGzip(t)}}
	var dst bytes.Buffer
	if err := store.Get(ctx, ref, &dst); err == nil || dst.String() != "partial" {
		t.Fatalf("partial output retried: %v %q", err, dst.Bytes())
	}
	if store.Metrics().BackendGetOps != 0 {
		t.Fatal("partial output fell back to backend")
	}
	if _, hit, err := local.Get(ctx, ref.Hash); err != nil || hit {
		t.Fatalf("failed cached object retained: %v %v", hit, err)
	}
}
