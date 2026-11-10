package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
)

func TestChunkingConfigurationCLIAndBlockScopes(t *testing.T) {
	name := filepath.Join(t.TempDir(), "config.toml")
	config := "[compression]\nchunking='fastcdc'\nchunk_size='4MiB'\nchunk_min='64KiB'\nchunk_avg='256KiB'\nchunk_max='1MiB'\n[block]\nchunking='cdc'\nchunk_size='128KiB'\nchunk_min='1KiB'\nchunk_avg='4KiB'\nchunk_max='16KiB'\n"
	if err := os.WriteFile(name, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	mount := &mountCommand{}
	if err := mount.Init("--config", name, "--chunk-avg", "512KiB", "/unused"); err != nil {
		t.Fatal(err)
	}
	options, err := storageChunking(mount.opts)
	if err != nil || options.Mode != chunk.FastCDC || options.AvgSize != 512<<10 || options.MinSize != 64<<10 {
		t.Fatalf("mount chunking: %+v %v", options, err)
	}
	block := &blkCommand{}
	if err := block.Init("--config", name); err != nil {
		t.Fatal(err)
	}
	options, err = storageChunking(block.storage)
	if err != nil || options.Mode != chunk.FastCDC || options.AvgSize != 4096 {
		t.Fatalf("block chunking: %+v %v", options, err)
	}
	for _, args := range [][]string{{"--chunking", "fixed"}, {"--chunk-avg", "3KiB"}, {"--chunk-max", "8MiB"}, {"--chunk-min", "2MiB"}} {
		if err := (&mountCommand{}).Init(append([]string{"--config", name, "/unused"}, args...)...); err == nil {
			t.Fatalf("invalid chunking accepted %v", args)
		}
	}
}
