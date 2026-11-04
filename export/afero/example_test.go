package afero_test

import (
	"context"
	"fmt"

	"github.com/lfhy/compactfs/codec"
	compactafero "github.com/lfhy/compactfs/export/afero"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"github.com/spf13/afero"
)

func ExampleNew() {
	ctx := context.Background()
	metadata := meta.NewMemoryEngine()
	namespace, err := meta.OpenNamespace(ctx, metadata)
	if err != nil {
		panic(err)
	}
	algorithm, err := codec.NewGzip(1)
	if err != nil {
		panic(err)
	}
	shared := []option.Option{
		option.WithChunking(chunk.ChunkingOptions{Mode: chunk.Fixed}),
		option.WithQuotaBytes(100 << 20),
	}
	storage, err := core.New(option.Config{Namespace: namespace,
		Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: algorithm}}, shared...)
	if err != nil {
		panic(err)
	}
	view, err := compactafero.New(storage)
	if err != nil {
		panic(err)
	}
	if err := view.MkdirAll("documents", 0o750); err != nil {
		panic(err)
	}
	if err := afero.WriteFile(view, "documents/hello.txt", []byte("hello compactfs"), 0o640); err != nil {
		panic(err)
	}
	data, err := afero.ReadFile(view, "documents/hello.txt")
	if err != nil {
		panic(err)
	}
	fmt.Println(string(data))
	if err := view.Close(); err != nil {
		panic(err)
	}
	if err := storage.Close(); err != nil {
		panic(err)
	}
	if err := metadata.Close(); err != nil {
		panic(err)
	}
	// Output: hello compactfs
}
