package storage

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/chunk"
)

type injectedTestCodec struct {
	codec.Codec
	encodes atomic.Int64
	closes  atomic.Int64
}

func (c *injectedTestCodec) Encode(ctx context.Context, raw []byte, dst io.Writer) (codec.Stats, error) {
	c.encodes.Add(1)
	return c.Codec.Encode(ctx, raw, dst)
}

func (c *injectedTestCodec) close() error { c.closes.Add(1); return nil }

func TestMetaStorageOwnsAndUsesInjectedComputeCodec(t *testing.T) {
	root := t.TempDir()
	config := filepath.Join(root, "config.toml")
	content := fmt.Sprintf(`[storage]
backend_type = 'local'
backend = '%s'
metadata = '%s'
cache = ''
metadata_backup = false
[compression]
codec = 'gzip'
chunk_size = '64KiB'
[worker]
mode = 'local'
[read]
cache_bytes = '0'
[writeback]
enabled = false
sync_mode = 'backend'
`, filepath.Join(root, "objects"), filepath.Join(root, "metadata.db"))
	if err := os.WriteFile(config, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	mount := &mountCommand{}
	if err := mount.Init("--config", config, "/mnt/test"); err != nil {
		t.Fatal(err)
	}
	local, err := chunk.CPUCodec("gzip")
	if err != nil {
		t.Fatal(err)
	}
	injected := &injectedTestCodec{Codec: local}
	storage, err := OpenWithCodec(mount.opts, injected, injected.close)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := storage.Close(); err != nil {
			t.Error(err)
		}
		if injected.closes.Load() != 1 {
			t.Fatalf("injected codec close count=%d", injected.closes.Load())
		}
	}()
	ctx := context.Background()
	file, err := storage.FileSystem.CreateFile(ctx, 1, "compute-codec", 0)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("Meta ordinary file writes use the injected compute codec"), 4096)
	if _, err := file.WriteAt(ctx, payload, 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if injected.encodes.Load() == 0 {
		t.Fatal("core bypassed injected codec")
	}
	got := make([]byte, len(payload))
	if n, err := file.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, payload) {
		t.Fatalf("injected codec readback: n=%d err=%v equal=%t", n, err, bytes.Equal(got, payload))
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestMetaStorageClosesInjectedCodecOnEarlyValidationFailure(t *testing.T) {
	for name, invalidate := range map[string]func(*Profile){
		"remote":   func(o *Profile) { o.remoteServer = "http://127.0.0.1:1" },
		"metadata": func(o *Profile) { o.metadataEngine = "unknown" },
		"chunking": func(o *Profile) { o.chunkSizeText = "invalid" },
	} {
		t.Run(name, func(t *testing.T) {
			opts, _, err := Flags("test-injected-codec", false)
			if err != nil {
				t.Fatal(err)
			}
			invalidate(opts)
			injected := &injectedTestCodec{}
			if storage, err := OpenWithCodec(opts, injected, injected.close); err == nil {
				_ = storage.Close()
				t.Fatal("invalid storage configuration accepted")
			}
			if got := injected.closes.Load(); got != 1 {
				t.Fatalf("codec close count=%d after initialization failure; want 1", got)
			}
		})
	}
}
