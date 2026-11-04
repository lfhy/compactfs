package afero

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestAferoDirectoryRetainsOnlyOnePage(t *testing.T) {
	ctx := context.Background()
	engine := meta.NewMemoryEngine()
	defer engine.Close()
	ns, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	storage, err := core.New(core.Config{Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, Read: &core.ReadConfig{}}, option.WithDirectoryPageSize(7))
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	fs, err := New(storage, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	for i := 0; i < 101; i++ {
		if _, err := ns.Create(ctx, 1, fmt.Sprintf("f%03d", i), meta.KindFile, 0644, 0, 0); err != nil {
			t.Fatal(err)
		}
	}
	opened, err := fs.Open("/")
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	file := opened.(*File)
	for i := 0; i < 101; i++ {
		items, err := file.Readdir(1)
		if err != nil || len(items) != 1 || items[0].Name() != fmt.Sprintf("f%03d", i) {
			t.Fatalf("item %d: %v %v", i, items, err)
		}
		if len(file.dirPage) > 7 {
			t.Fatal("directory retained the complete listing")
		}
	}
	if _, err := file.Readdir(1); err != io.EOF {
		t.Fatal(err)
	}
	if _, err := ns.Create(ctx, 1, "new", meta.KindFile, 0644, 0, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	all, err := file.Readdir(-1)
	if err != nil || len(all) != 102 {
		t.Fatalf("rewind/all: %d %v", len(all), err)
	}
}
