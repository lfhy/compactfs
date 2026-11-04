// Run from the repository root:
// CGO_ENABLED=0 GOWORK=off go run ./examples/afero /path/to/demo-data
package main

import (
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/lfhy/compactfs/codec"
	compactafero "github.com/lfhy/compactfs/export/afero"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"github.com/spf13/afero"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: afero-demo DATA_DIRECTORY")
		os.Exit(2)
	}
	if err := run(os.Args[1]); err != nil {
		log.Fatal(err)
	}
}

func run(directory string) (err error) {
	root, err := filepath.Abs(directory)
	if err != nil {
		return err
	}
	objects, err := backend.NewLocal(filepath.Join(root, "backend"))
	if err != nil {
		return err
	}
	algorithm, err := codec.NewGzip(1)
	if err != nil {
		return err
	}
	storage, err := core.New(option.Config{
		Chunks: &chunk.Store{Backend: objects, Codec: algorithm},
	},
		option.WithMetadata(meta.Options{
			Path:   filepath.Join(root, "metadata.db"),
			Engine: meta.EngineAuto,
		}),
		option.WithChunkSize(4<<20),
		option.WithQuotaBytes(10<<30),
		option.WithMetadataBackup(option.MetadataBackupConfig{}),
	)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, storage.Close()) }()

	view, err := compactafero.New(storage)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, view.Close()) }()

	if err := view.MkdirAll("documents", 0o750); err != nil {
		return err
	}
	if err := afero.WriteFile(view, "documents/hello.txt", []byte("hello compactfs\n"), 0o640); err != nil {
		return err
	}
	data, err := afero.ReadFile(view, "documents/hello.txt")
	if err != nil {
		return err
	}
	if string(data) != "hello compactfs\n" {
		return errors.New("readback differs from written data")
	}
	_, err = fmt.Print(string(data))
	return err
}
