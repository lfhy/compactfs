package blk

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/export/blk"
)

func TestBlockConfigurationAndValidation(t *testing.T) {
	root := t.TempDir()
	config := filepath.Join(root, "config.toml")
	content := "[block]\nname='testdisk'\nsize='2GiB'\nchunk_size='128KiB'\ndevice='/dev/cpblk01'\n[block.storage]\nbackend='" + filepath.Join(root, "objects") + "'\nmetadata='" + filepath.Join(root, "meta.log") + "'\ncache=''\n[compression]\ncodec='none'\n[writeback]\nsync_mode='backend'\n"
	if err := os.WriteFile(config, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	c := &Command{}
	if err := c.Init("--config", config, "--size", "4GiB"); err != nil {
		t.Fatal(err)
	}
	chunkSize, err := c.storage.ChunkSize()
	if err != nil {
		t.Fatal(err)
	}
	if c.name != "testdisk" || c.sizeText != "4GiB" || c.device != "/dev/cpblk01" || chunkSize != 128<<10 || c.storage.CodecName() != "none" || c.storage.Settings().SyncMode != "backend" || c.storage.Root != filepath.Join(root, "objects") || c.storage.Settings().CachePath != "" {
		t.Fatalf("block config: %+v storage=%+v", c, c.storage)
	}
	for _, args := range [][]string{{"--size", "513"}, {"--chunk-size", "513"}, {"--max-request", "3MiB"}, {"--io-workers", "0"}, {"--device", "/tmp/cpblk01"}, {"--connections", "0"}, {"attach"}, {"attach", "--connections", "17", "/dev/nbd0"}, {"delete"}} {
		if err := (&Command{}).Init(append(args, "--config", config)...); err == nil {
			t.Fatalf("accepted invalid args: %v", args)
		}
	}
}

func TestBlockServeRestartAndExclusiveOwner(t *testing.T) {
	root := t.TempDir()
	config := filepath.Join(root, "config.toml")
	_ = os.WriteFile(config, nil, 0o600)
	socket := filepath.Join(root, "nbd.sock")
	args := []string{"serve", "--config", config, "--backend", filepath.Join(root, "backend"), "--metadata", filepath.Join(root, "meta.log"), "--cache", filepath.Join(root, "cache"), "--cache-bytes", "8MiB", "--chunk-size", "4KiB", "--size", "1MiB", "--unix", socket, "--codec", "none"}
	start := func() (*Command, func()) {
		c := &Command{}
		if err := c.Init(args...); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- c.serve(ctx) }()
		deadline := time.Now().Add(3 * time.Second)
		for {
			if _, err := os.Stat(socket); err == nil {
				break
			}
			select {
			case err := <-done:
				t.Fatalf("server startup: %v", err)
			default:
			}
			if time.Now().After(deadline) {
				cancel()
				t.Fatal("server socket did not appear")
			}
			time.Sleep(time.Millisecond)
		}
		return c, func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Error(err)
				}
			case <-time.After(5 * time.Second):
				t.Error("server shutdown timed out")
			}
		}
	}
	c, stop := start()
	other := &Command{}
	if err := other.Init(args...); err != nil {
		t.Fatal(err)
	}
	if err := other.serve(context.Background()); err == nil || !strings.Contains(err.Error(), "owned") {
		t.Fatalf("second writer accepted: %v", err)
	}
	client, err := blk.Dial(context.Background(), "unix", socket, c.name)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte("durable block data"), 700)
	if _, err := client.WriteAt(context.Background(), want, 777); err != nil {
		t.Fatal(err)
	}
	if err := client.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	_ = client.Close()
	stop()
	_, stop = start()
	defer stop()
	client, err = blk.Dial(context.Background(), "unix", socket, c.name)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	got := make([]byte, len(want))
	if _, err := client.ReadAt(context.Background(), got, 777); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("restart changed data: %v", err)
	}
}

func TestBlockSocketDoesNotRemoveRegularFile(t *testing.T) {
	p := filepath.Join(t.TempDir(), "important")
	if err := os.WriteFile(p, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if ln, err := listenBlockUnix(p); err == nil {
		_ = ln.Close()
		t.Fatal("accepted regular file as socket path")
	}
	got, _ := os.ReadFile(p)
	if string(got) != "keep" {
		t.Fatal("socket setup changed an existing file")
	}
}
