//go:build linux

package core

import (
	"bufio"
	"bytes"
	"context"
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

func TestJournalProcessCrashAndMissingCacheProtection(t *testing.T) {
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
		f, err := New(Config{Metadata: &meta.Options{Path: metadata, Engine: kind, CacheBytes: 8 << 20}, Staging: raw, Chunks: &chunk.Store{Backend: objects, Codec: codec.Raw{}}, ChunkSize: 1 << 20, History: &HistoryConfig{Mode: mode}, Read: &ReadConfig{}})
		if err != nil {
			raw.Close()
			return nil, nil, err
		}
		return f, raw, nil
	}
	original := bytes.Repeat([]byte("first journal version\n"), 200)
	changed := bytes.Repeat([]byte("second journal image\n"), 200)
	if root := os.Getenv("COMPACTFS_HISTORY_CRASH_ROOT"); root != "" {
		f, _, err := open(root, os.Getenv("COMPACTFS_HISTORY_CRASH_ENGINE"), "raw", "journal")
		if err != nil {
			t.Fatal(err)
		}
		file, err := f.CreateFile(ctx, 1, "file", 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.WriteAt(ctx, original, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := file.WriteAt(ctx, changed, 0); err != nil {
			t.Fatal(err)
		}
		if err := file.Sync(ctx, false); err != nil {
			t.Fatal(err)
		}
		fmt.Println("journal-durable")
		select {} // parent kills this owned process, bypassing every cleanup
	}
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			root := t.TempDir()
			command := exec.Command(os.Args[0], "-test.run=^TestJournalProcessCrashAndMissingCacheProtection$")
			command.Env = append(os.Environ(), "COMPACTFS_HISTORY_CRASH_ROOT="+root, "COMPACTFS_HISTORY_CRASH_ENGINE="+kind)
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
				scan := bufio.NewScanner(stdout)
				for scan.Scan() {
					if scan.Text() == "journal-durable" {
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
				t.Fatalf("child did not sync journal: %s", stderr.String())
			}
			for _, test := range []struct{ cache, mode string }{{"raw", "backend"}, {"wrong-raw", "journal"}} {
				if f, raw, err := open(root, kind, test.cache, test.mode); err == nil {
					f.Close()
					raw.Close()
					t.Fatal("opened active journal without matching mode/cache")
				}
			}
			f, raw, err := open(root, kind, "raw", "journal")
			if err != nil {
				t.Fatal(err)
			}
			defer raw.Close()
			defer f.Close()
			file, err := f.namespace.Lookup(1, "file")
			if err != nil {
				t.Fatal(err)
			}
			want := append([]byte(nil), original...)
			copy(want, changed)
			readHistoryFile(t, f, file.Inode, want)
			versions, err := f.HistoryVersions(ctx, meta.HistoryQuery{Inode: file.Inode})
			if err != nil || len(versions) != 2 {
				t.Fatalf("%d versions, %v", len(versions), err)
			}
			restored, err := f.RestoreVersion(ctx, versions[1].ID, 1, "before-second-write", false)
			if err != nil {
				t.Fatal(err)
			}
			readHistoryFile(t, f, restored.Inode, original)
		})
	}
}
