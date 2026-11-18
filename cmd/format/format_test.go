package format

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestFormatCommandReportsPersistedVolumeFormat(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metadata.db")
	engine, err := meta.OpenBolt(path, meta.BoltOptions{SyncPolicy: meta.SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	namespace, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	storage, err := core.New(core.Config{Namespace: namespace,
		Chunks:    &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		ChunkSize: 64 << 10, Read: &core.ReadConfig{Workers: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.Close(); err != nil {
		t.Fatal(err)
	}
	entry, err := namespace.Create(ctx, 1, "payload", meta.KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	raw := []byte("historical gzip chunk")
	entry.Size = int64(len(raw))
	entry.Chunks = []chunk.Ref{{Hash: chunk.Hash(raw), RawSize: int64(len(raw)), StoredSize: 8, Codec: "gzip"}}
	if err := namespace.Update(ctx, entry); err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}

	command := &Command{}
	if err := command.Init("--metadata", path, "--json"); err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = writer
	runErr := command.Run()
	_ = writer.Close()
	os.Stdout = stdout
	if runErr != nil {
		t.Fatal(runErr)
	}
	var report formatReport
	if err := json.NewDecoder(reader).Decode(&report); err != nil {
		t.Fatal(err)
	}
	_ = reader.Close()
	if report.Version != fsformat.CurrentVersion || report.CodecRegistry != fsformat.CodecRegistryVersion || report.ChunkSize != 64<<10 || report.Hash != "xxh3-128" {
		t.Fatalf("format report: %+v", report)
	}
	if len(report.Codecs) != 1 {
		t.Fatalf("codec report: %+v", report.Codecs)
	}
	if got := report.Codecs[0]; got.Name != "gzip" || got.Canonical != "gzip" || got.Chunks != 1 || !got.Available {
		t.Fatalf("gzip report: %+v", got)
	}
}

func TestFormatCommandDoesNotCreateMissingMetadata(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.log")
	command := &Command{}
	if err := command.Init("--metadata", path); err != nil {
		t.Fatal(err)
	}
	if err := command.Run(); err == nil {
		t.Fatal("missing metadata was accepted")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("format command created metadata: %v", err)
	}
}
