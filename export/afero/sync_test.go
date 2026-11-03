package afero_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	compactafero "github.com/lfhy/compactfs/export/afero"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type gatedCodec struct {
	codec.Codec
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (c *gatedCodec) Encode(ctx context.Context, data []byte, dst io.Writer) (codec.Stats, error) {
	c.once.Do(func() { close(c.entered) })
	select {
	case <-c.release:
	case <-ctx.Done():
		return codec.Stats{}, ctx.Err()
	}
	return c.Codec.Encode(ctx, data, dst)
}

func TestDurabilityBoundaryKeepsCompressionAsynchronous(t *testing.T) {
	for _, operation := range []string{"sync", "close", "adapter-close", "write-sync"} {
		for _, backendSync := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/backend=%t", operation, backendSync), func(t *testing.T) {
				gate := &gatedCodec{Codec: codec.Raw{}, entered: make(chan struct{}), release: make(chan struct{})}
				x := openFixture(t, t.TempDir(), true, gate, 0, compactafero.Options{SyncBackend: backendSync})
				var release sync.Once
				unblock := func() { release.Do(func() { close(gate.release) }) }
				t.Cleanup(unblock)
				flag := os.O_CREATE | os.O_RDWR
				if operation == "write-sync" {
					flag |= os.O_SYNC
				}
				file, err := x.fs.OpenFile("queued", flag, 0o600)
				if err != nil {
					t.Fatal(err)
				}
				if operation != "write-sync" {
					if _, err := file.WriteString("compression must not delay local persistence"); err != nil {
						t.Fatal(err)
					}
				}
				complete := make(chan error, 1)
				go func() {
					switch operation {
					case "sync":
						complete <- file.Sync()
					case "close":
						complete <- file.Close()
					case "write-sync":
						_, err := file.WriteString("O_SYNC respects the configured durability boundary")
						complete <- err
					default:
						complete <- x.fs.Close()
					}
				}()
				select {
				case <-gate.entered:
				case <-time.After(3 * time.Second):
					t.Fatal("background encoder did not start")
				}
				if backendSync {
					select {
					case err := <-complete:
						t.Fatalf("backend operation acknowledged a blocked encoder: %v", err)
					case <-time.After(20 * time.Millisecond):
					}
					unblock()
				}
				select {
				case err := <-complete:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("local operation waited for compression, or backend operation never completed")
				}
				unblock()
				if operation != "adapter-close" {
					if err := x.fs.Sync(context.Background()); err != nil {
						t.Fatal(err)
					}
					if operation == "sync" || operation == "write-sync" {
						if err := file.Close(); err != nil {
							t.Fatal(err)
						}
					}
				} else if err := x.storage.Sync(context.Background()); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

type syncFailureEngine struct {
	meta.Engine
	fail    atomic.Bool
	failure error
}

func (e *syncFailureEngine) Sync(ctx context.Context) error {
	if e.fail.Load() {
		return e.failure
	}
	return ctx.Err()
}

func TestFailedFileAndAdapterCloseCanBeRetried(t *testing.T) {
	ctx := context.Background()
	engine := &syncFailureEngine{Engine: meta.NewMemoryEngine(), failure: errors.New("metadata sync unavailable")}
	namespace, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	storage, err := core.New(core.Config{Namespace: namespace,
		Chunks:    &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		ChunkSize: 1024, Workers: 1, WriteQueue: 2, Read: &core.ReadConfig{Workers: 1}})
	if err != nil {
		t.Fatal(err)
	}
	view, err := compactafero.New(storage)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		engine.fail.Store(false)
		if err := view.Close(); err != nil {
			t.Error(err)
		}
		if err := storage.Close(); err != nil {
			t.Error(err)
		}
		if err := engine.Close(); err != nil {
			t.Error(err)
		}
	})
	file, err := view.Create("retry")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteString("pending"); err != nil {
		t.Fatal(err)
	}
	engine.fail.Store(true)
	if err := file.Close(); !errors.Is(err, engine.failure) {
		t.Fatalf("file close swallowed durability failure: %v", err)
	}
	if info, err := file.Stat(); err != nil || info.Size() != 7 {
		t.Fatalf("failed close invalidated handle: %v %v", info, err)
	}
	engine.fail.Store(false)
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	file, err = view.Open("retry")
	if err != nil {
		t.Fatal(err)
	}
	engine.fail.Store(true)
	if err := view.Close(); !errors.Is(err, engine.failure) {
		t.Fatalf("adapter close swallowed durability failure: %v", err)
	}
	if _, err := file.Read(make([]byte, 1)); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("adapter shutdown did not invalidate handles: %v", err)
	}
	engine.fail.Store(false)
	if err := view.Close(); err != nil {
		t.Fatalf("adapter close retry: %v", err)
	}
}
