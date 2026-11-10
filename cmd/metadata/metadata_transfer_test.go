package metadata

import (
	"bytes"
	"context"
	"fmt"
	backupcli "github.com/lfhy/compactfs/cmd/backup"
	formatcli "github.com/lfhy/compactfs/cmd/format"
	mountcli "github.com/lfhy/compactfs/cmd/mount"
	quotacli "github.com/lfhy/compactfs/cmd/quota"
	rebuildcli "github.com/lfhy/compactfs/cmd/rebuild"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils"
)

func TestMetadataTransferCLIWithCompressedCDCData(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	source, target := filepath.Join(root, "source.db"), filepath.Join(root, "pebble")
	image, config := filepath.Join(root, "image.db"), filepath.Join(root, "config.toml")
	text := fmt.Sprintf("[storage]\nmetadata=%q\nbackend=%q\ncache=''\nmetadata_cache_bytes='8MiB'\n[storage.backup]\nenabled=false\n[compression]\ncodec='gzip'\nchunk_size='64KiB'\nchunking='fastcdc'\n[read]\ncache_bytes='0'\n[worker]\nmode='local'\n", source, filepath.Join(root, "objects"))
	if err := os.WriteFile(config, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	mount := mountcli.New(conf.GatewayOptions{})
	if err := mount.Init("--config", config, "/unused"); err != nil {
		t.Fatal(err)
	}
	runtime, err := storage.Open(mount.Profile)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	file, err := runtime.FileSystem.CreateFile(ctx, 1, "payload", 0600)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte("preserve chunks and volume format\n"), 3000)
	if _, err := file.WriteAt(ctx, want, 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	volumeID := runtime.FileSystem.Namespace().VolumeID()
	migrate := &Command{}
	if err := migrate.Init("migrate", "--config", config, "--to", target, "--to-engine", "pebble"); err != nil {
		t.Fatal(err)
	}
	if err := migrate.Run(); err == nil {
		t.Fatal("migration bypassed active source ownership")
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}
	unlock, err := utils.LockState(target)
	if err != nil {
		t.Fatal(err)
	}
	err = migrate.Run()
	unlock()
	if err == nil {
		t.Fatal("migration bypassed active target ownership")
	}
	if err := migrate.Run(); err != nil {
		t.Fatal(err)
	}
	if err := migrate.Run(); err == nil {
		t.Fatal("migration overwrote existing target")
	}
	if _, err := os.Stat(source); err != nil {
		t.Fatal("source not retained", err)
	}

	export := &Command{}
	if err := export.Init("export", "--config", config, "--metadata", target, "--output", image); err != nil {
		t.Fatal(err)
	}
	if err := export.Run(); err != nil {
		t.Fatal(err)
	}
	if err := export.Run(); err == nil {
		t.Fatal("export overwrote image")
	}
	recovered := filepath.Join(root, "imported.db")
	importer := &Command{}
	if err := importer.Init("import", "--config", config, "--input", image, "--metadata", recovered, "--metadata-engine", "bbolt"); err != nil {
		t.Fatal(err)
	}
	if err := importer.Run(); err != nil {
		t.Fatal(err)
	}
	if err := importer.Run(); err == nil {
		t.Fatal("import overwrote database")
	}
	backup := backupcli.New()
	if err := backup.Init("create", "--config", config, "--metadata", target); err != nil {
		t.Fatal(err)
	}
	if err := backup.Run(); err != nil {
		t.Fatal(err)
	}
	fromBackup := filepath.Join(root, "restored-bbolt.db")
	rebuild := rebuildcli.New()
	if err := rebuild.Init("--config", config, "--metadata", fromBackup, "--metadata-engine", "bbolt"); err != nil {
		t.Fatal(err)
	}
	if err := rebuild.Run(); err != nil {
		t.Fatal(err)
	}

	for _, item := range []struct{ path, kind string }{{source, "bbolt"}, {target, "pebble"}, {recovered, "bbolt"}, {fromBackup, "bbolt"}} {
		mount := mountcli.New(conf.GatewayOptions{})
		if err := mount.Init("--config", config, "--metadata", item.path, "/unused"); err != nil {
			t.Fatal(err)
		}
		runtime, err := storage.Open(mount.Profile)
		if err != nil {
			t.Fatal(err)
		}
		if runtime.FileSystem.StatsSnapshot().MetadataEngine != item.kind || runtime.FileSystem.Namespace().VolumeID() != volumeID {
			t.Fatal("wrong engine or volume ID")
		}
		file, err := runtime.FileSystem.OpenFile(ctx, 1, "payload")
		if err != nil {
			t.Fatal(err)
		}
		got := make([]byte, len(want))
		if _, err := file.ReadAt(ctx, got, 0); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatal("converted data differs")
		}
		if err := file.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if err := runtime.Close(); err != nil {
			t.Fatal(err)
		}
		format := formatcli.New()
		if err := format.Init("--config", config, "--metadata", item.path, "--json"); err != nil {
			t.Fatal(err)
		}
		if err := format.Run(); err != nil {
			t.Fatal(err)
		}
		usage := quotacli.New()
		if err := usage.Init("show", "--config", config, "--metadata", item.path, "--json"); err != nil {
			t.Fatal(err)
		}
		if err := usage.Run(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMetadataEngineConfigAndTransferValidation(t *testing.T) {
	config := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(config, []byte("[storage]\nmetadata_engine='pebble'\nmetadata_cache_bytes='16MiB'\n[block.storage]\nmetadata_engine='bbolt'\nmetadata_cache_bytes='8MiB'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	mount := mountcli.New(conf.GatewayOptions{})
	if err := mount.Init("--config", config, "/unused"); err != nil {
		t.Fatal(err)
	}
	selection, err := mount.Profile.MetadataSelection.Options("new")
	if err != nil || selection.Engine != meta.EnginePebble || selection.CacheBytes != 16<<20 {
		t.Fatal(selection, err)
	}
	block, flags, err := storage.Flags("compactfs blk", true)
	if err != nil {
		t.Fatal(err)
	}
	if err := flags.Parse([]string{"--config", config}); err != nil {
		t.Fatal(err)
	}
	selection, err = block.MetadataSelection.Options("new")
	if err != nil || selection.Engine != meta.EngineBolt || selection.CacheBytes != 8<<20 {
		t.Fatal(selection, err)
	}

	if err := mount.Init("--config", config, "--metadata-engine", "wrong", "/unused"); err == nil {
		t.Fatal("unknown engine accepted")
	}
	if err := mount.Init("--config", config, "--metadata-cache-bytes", "-1", "/unused"); err == nil {
		t.Fatal("negative cache accepted")
	}
	for _, args := range [][]string{
		{"migrate", "--config", config, "--metadata", "/tmp/a", "--to", "/tmp/a/b", "--to-engine", "pebble"},
		{"migrate", "--config", config, "--to", "/tmp/new"},
		{"export", "--config", config},
		{"import", "--config", config},
	} {
		if err := (&Command{}).Init(args...); err == nil {
			t.Fatal("accepted invalid transfer", args)
		}
	}
}
