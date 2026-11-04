package cmd

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestArrayOfflineRepairAndWriterLock(t *testing.T) {
	ctx := context.Background()
	file := filepath.Join(t.TempDir(), "array.toml")
	setup := &setupCommand{}
	if err := setup.Init("-c", file, "--yes", "--config-only", "--level", "raid5", "--codec", "none", "--cache", "none"); err != nil {
		t.Fatal(err)
	}
	if err := setup.run(strings.NewReader(""), io.Discard); err != nil {
		t.Fatal(err)
	}
	mount := &mountCommand{}
	if err := mount.Init("-c", file); err != nil {
		t.Fatal(err)
	}
	storage, err := openStorage(mount.opts)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	data := bytes.Repeat([]byte("persistent array repair data"), 1000)
	if err := storage.backend.(interface {
		PutImmutable(context.Context, string, io.Reader, int64) error
	}).PutImmutable(ctx, "test-object", bytes.NewReader(data), int64(len(data))); err != nil {
		t.Fatal(err)
	}
	repair := &arrayCommand{}
	if err := repair.Init("repair", "-c", file, "--all", "--json"); err != nil {
		t.Fatal(err)
	}
	if err := repair.Run(); err == nil {
		t.Fatal("offline repair ignored active writer lock")
	}
	if err := storage.Close(); err != nil {
		t.Fatal(err)
	}
	member := mount.opts.array.Members[0].Path
	if err := os.Rename(member, member+".failed"); err != nil {
		t.Fatal(err)
	}
	if err := repair.Run(); err != nil {
		t.Fatal(err)
	}
	array, err := mount.opts.array.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := array.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, object := range inventory {
		if _, err := array.Stat(ctx, object.Key); err != nil {
			t.Fatal(err)
		}
	}
	reader, err := array.Get(ctx, "test-object")
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("repaired data: %v", err)
	}
}
