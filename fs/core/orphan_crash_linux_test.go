//go:build linux

package core

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestOrphanJournalCrashRecoversHistoryBeforeReaping(t *testing.T) {
	ctx := context.Background()
	open := func(root, kind, cache, mode string) (*FileSystem, *writer.Store, error) {
		metadata := filepath.Join(root, "metadata")
		raw, err := writer.Open(filepath.Join(root, cache), 8<<20, metadata)
		if err != nil {
			return nil, nil, err
		}
		objects, err := backend.NewLocal(filepath.Join(root, "backend"))
		if err != nil {
			raw.Close()
			return nil, nil, err
		}
		fs, err := New(Config{Metadata: &meta.Options{Path: metadata, Engine: kind, CacheBytes: 8 << 20}, Staging: raw, Chunks: &chunk.Store{Backend: objects, Codec: codec.Raw{}}, ChunkSize: 1 << 20, History: &HistoryConfig{Mode: mode}, Read: &ReadConfig{}})
		if err != nil {
			raw.Close()
			return nil, nil, err
		}
		return fs, raw, nil
	}
	if root := os.Getenv("COMPACTFS_ORPHAN_CRASH_ROOT"); root != "" {
		fs, _, err := open(root, os.Getenv("COMPACTFS_ORPHAN_CRASH_ENGINE"), "raw", "journal")
		if err != nil {
			t.Fatal(err)
		}
		file, err := fs.CreateFile(ctx, 1, "file", 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.WriteAt(ctx, []byte("before"), 0); err != nil {
			t.Fatal(err)
		}
		if err := fs.Unlink(ctx, 1, "file", meta.UnlinkAny); err != nil {
			t.Fatal(err)
		}
		if _, err := file.WriteAt(ctx, []byte("after!"), 0); err != nil {
			t.Fatal(err)
		}
		if _, err := file.WriteAt(ctx, []byte("final!"), 0); err != nil {
			t.Fatal(err)
		}
		if err := file.Sync(ctx, false); err != nil {
			t.Fatal(err)
		}
		fmt.Println("orphan-journal-durable")
		select {}
	}
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			root := t.TempDir()
			command := exec.Command(os.Args[0], "-test.run=^TestOrphanJournalCrashRecoversHistoryBeforeReaping$")
			command.Env = append(os.Environ(), "COMPACTFS_ORPHAN_CRASH_ROOT="+root, "COMPACTFS_ORPHAN_CRASH_ENGINE="+kind)
			stdout, err := command.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			var stderr bytes.Buffer
			command.Stderr = &stderr
			if err := command.Start(); err != nil {
				t.Fatal(err)
			}
			ready := make(chan bool, 1)
			go func() {
				scanner := bufio.NewScanner(stdout)
				for scanner.Scan() {
					if scanner.Text() == "orphan-journal-durable" {
						ready <- true
						return
					}
				}
				ready <- false
			}()
			ok := false
			select {
			case ok = <-ready:
			case <-time.After(20 * time.Second):
			}
			_ = command.Process.Kill()
			_ = command.Wait()
			if !ok {
				t.Fatalf("child did not establish durable orphan+journal: %s", stderr.String())
			}
			for _, test := range []struct{ cache, mode string }{{"wrong-raw", "journal"}, {"raw", "backend"}} {
				if fs, raw, err := open(root, kind, test.cache, test.mode); err == nil {
					fs.Close()
					raw.Close()
					t.Fatal("orphan cleanup bypassed journal cache/mode protection")
				}
			}
			fs, raw, err := open(root, kind, "raw", "journal")
			if err != nil {
				t.Fatal(err)
			}
			defer raw.Close()
			defer fs.Close()
			if len(fs.namespace.OrphanInodes()) != 0 || fs.quota.UsageBytes() != 0 {
				t.Fatal("previous process's orphan owner survived recovery")
			}
			if _, err := fs.Lookup(ctx, 1, "file"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("recovery resurrected deleted name: %v", err)
			}
			versions, err := fs.HistoryVersions(ctx, meta.HistoryQuery{Inode: 2})
			if err != nil || len(versions) < 3 {
				t.Fatalf("journal history lost on orphan reap: %d %v", len(versions), err)
			}
			var unlink, after uint64
			for _, v := range versions {
				if v.Path != "/file" {
					t.Fatalf("orphan history path: %s", v.Path)
				}
				if v.Operation == "unlink" {
					unlink = v.ID
				}
				if v.Operation == "write" && v.Entry.Size == 6 {
					after = v.ID
				}
			}
			if unlink == 0 || after == 0 {
				t.Fatalf("missing unlink or journal preimage: %+v", versions)
			}
			old, err := fs.RestoreVersion(ctx, unlink, 1, "before-unlink", false)
			if err != nil {
				t.Fatal(err)
			}
			readHistoryFile(t, fs, old.Inode, []byte("before"))
			old, err = fs.RestoreVersion(ctx, after, 1, "before-final", false)
			if err != nil {
				t.Fatal(err)
			}
			readHistoryFile(t, fs, old.Inode, []byte("after!"))
			if err := fs.syncStagedMetadata(ctx); err != nil {
				t.Fatal(err)
			}
			if raw.Stats().DirtyChunks != 0 {
				t.Fatal("recovered orphan left raw pin after metadata barrier")
			}
		})
	}
}
