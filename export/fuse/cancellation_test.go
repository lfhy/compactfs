package fuse

import (
	"bytes"
	"context"
	"errors"
	"io"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type canceledMetadataCodec struct {
	codec.Codec
}

func (c canceledMetadataCodec) Name() string { return "gzip" }
func (c canceledMetadataCodec) Encode(context.Context, []byte, io.Writer) (codec.Stats, error) {
	return codec.Stats{}, context.Canceled
}

// Exercise a real background encode failure through core, then protocol
// metadata callbacks. The adapter must not tell the kernel to replay a sticky
// error indefinitely. No FUSE mount or injected core state is involved.
func TestSetattrDoesNotRetryBackgroundCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	engine := meta.NewMemoryEngine()
	ns, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	storage, err := core.New(core.Config{
		Namespace: ns, ChunkSize: 1024, Workers: 1, WriteQueue: 1,
		Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: canceledMetadataCodec{Codec: codec.Raw{}}, MaxAttempts: 1},
		Read:   &core.ReadConfig{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := storage.Close(); !errors.Is(err, context.Canceled) {
			t.Errorf("close reports background failure: %v", err)
		}
		if err := engine.Close(); err != nil {
			t.Error(err)
		}
	}()
	file, err := storage.CreateFile(ctx, 1, "sticky-codec", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, bytes.Repeat([]byte{0x73}, 2048), 0); err != nil {
		t.Fatal(err)
	}
	// Waiting for completion establishes that the codec cancellation is now
	// sticky while this request's context remains healthy.
	if err := file.Sync(ctx, true); !errors.Is(err, context.Canceled) || ctx.Err() != nil {
		t.Fatalf("background failure with healthy request: err=%v ctx=%v", err, ctx.Err())
	}
	entry, err := storage.GetAttr(ctx, file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	node := &Node{FS: storage, Entry: entry}
	for _, change := range []struct {
		name  string
		attrs gofuse.SetAttrInCommon
	}{
		{name: "chmod", attrs: gofuse.SetAttrInCommon{Valid: gofuse.FATTR_MODE, Mode: 0o644}},
		{name: "truncate", attrs: gofuse.SetAttrInCommon{Valid: gofuse.FATTR_SIZE, Size: 7}},
	} {
		t.Run(change.name, func(t *testing.T) {
			in := &gofuse.SetAttrIn{SetAttrInCommon: change.attrs}
			if status := node.Setattr(ctx, nil, in, &gofuse.AttrOut{}); status != syscall.EIO {
				t.Errorf("healthy metadata request: %v", status)
			}
			cancelled, stop := context.WithCancel(ctx)
			stop()
			if status := node.Setattr(cancelled, nil, in, &gofuse.AttrOut{}); status != syscall.EINTR {
				t.Errorf("canceled metadata request: %v", status)
			}
		})
	}
	got, err := storage.GetAttr(ctx, file.Inode())
	if err != nil || got.Mode != entry.Mode || got.Size != entry.Size {
		t.Fatalf("failed metadata request changed inode: before=%+v after=%+v err=%v", entry, got, err)
	}
}
