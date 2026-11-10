package cmd_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	backupcmd "github.com/lfhy/compactfs/cmd/backup"
	compactcmd "github.com/lfhy/compactfs/cmd/compact"
	mountcmd "github.com/lfhy/compactfs/cmd/mount"
	rebuildcmd "github.com/lfhy/compactfs/cmd/rebuild"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestMetadataMaintenanceCLIAndMissingDatabaseGuard(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			root := t.TempDir()
			name, objects, config := filepath.Join(root, "metadata.db"), filepath.Join(root, "objects"), filepath.Join(root, "config.toml")
			content := fmt.Sprintf("[storage]\nmetadata_engine=%q\nmetadata_cache_bytes='8MiB'\nmetadata=%q\nbackend=%q\ncache=''\n[compression]\ncodec='none'\nchunk_size='4KiB'\n[read]\ncache_bytes='0'\n", kind, name, objects)
			if err := os.WriteFile(config, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			mount := mountcmd.New(conf.GatewayOptions{})
			if err := mount.Init("--config", config, "/unused"); err != nil {
				t.Fatal(err)
			}
			runtime, err := storage.Open(mount.Profile)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			file, err := runtime.FileSystem.CreateFile(ctx, 1, "restore-me", 0)
			if err != nil {
				t.Fatal(err)
			}
			want := bytes.Repeat([]byte("offline restore\n"), 500)
			if _, err := file.WriteAt(ctx, want, 0); err != nil {
				t.Fatal(err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			compact := compactcmd.New()
			if err := compact.Init("--config", config); err != nil {
				t.Fatal(err)
			}
			if err := compact.Run(); err == nil {
				t.Fatal("compact bypassed storage ownership")
			}
			if err := runtime.Close(); err != nil {
				t.Fatal(err)
			}
			if err := compact.Run(); err != nil {
				t.Fatal(err)
			}
			backup := backupcmd.New()
			if err := backup.Init("create", "--config", config); err != nil {
				t.Fatal(err)
			}
			if err := backup.Run(); err != nil {
				t.Fatal(err)
			}
			if err := os.RemoveAll(name); err != nil {
				t.Fatal(err)
			}
			if _, err := storage.Open(mount.Profile); err == nil {
				t.Fatal("lost metadata silently replaced by empty namespace")
			}
			if _, err := os.Stat(name); !os.IsNotExist(err) {
				t.Fatal("missing-db guard created database")
			}
			rebuild := rebuildcmd.New()
			if err := rebuild.Init("--config", config); err != nil {
				t.Fatal(err)
			}
			if err := rebuild.Run(); err != nil {
				t.Fatal(err)
			}
			runtime, err = storage.Open(mount.Profile)
			if err != nil {
				t.Fatal(err)
			}
			defer runtime.Close()
			file, err = runtime.FileSystem.OpenFile(ctx, 1, "restore-me")
			if err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len(want))
			if _, err := file.ReadAt(ctx, got, 0); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(want, got) {
				t.Fatal("CLI recovery bytes differ")
			}
		})
	}
}
