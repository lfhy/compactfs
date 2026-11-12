//go:build linux

package core

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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
		before, err := file.Stat(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.WriteAt(ctx, changed, 0); err != nil {
			t.Fatal(err)
		}
		if err := file.Sync(ctx, false); err != nil {
			t.Fatal(err)
		}
		final, err := file.Stat(ctx)
		if err != nil {
			t.Fatal(err)
		}
		evidence, err := json.Marshal(struct{ Before, Final meta.Entry }{before, final})
		if err != nil {
			t.Fatal(err)
		}
		fmt.Println("journal-durable", string(evidence))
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
			ready := make(chan string, 1)
			go func() {
				scan := bufio.NewScanner(stdout)
				for scan.Scan() {
					if strings.HasPrefix(scan.Text(), "journal-durable ") {
						ready <- strings.TrimPrefix(scan.Text(), "journal-durable ")
						return
					}
				}
				ready <- ""
			}()
			evidence := ""
			select {
			case evidence = <-ready:
			case <-time.After(20 * time.Second):
			}
			_ = command.Process.Kill()
			_ = command.Wait()
			if evidence == "" {
				t.Fatalf("child did not sync journal: %s", stderr.String())
			}
			var stamps struct{ Before, Final meta.Entry }
			if err := json.Unmarshal([]byte(evidence), &stamps); err != nil {
				t.Fatal(err)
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
			if !file.ModTime.Equal(stamps.Final.ModTime) || !file.ChangeTime.Equal(stamps.Final.ChangeTime) || !file.AccessTime.Equal(stamps.Final.AccessTime) {
				t.Fatalf("journal replay changed foreground timestamps: got %+v, want %+v", file, stamps.Final)
			}
			want := append([]byte(nil), original...)
			copy(want, changed)
			readHistoryFile(t, f, file.Inode, want)
			versions, err := f.HistoryVersions(ctx, meta.HistoryQuery{Inode: file.Inode})
			if err != nil || len(versions) != 2 {
				t.Fatalf("%d versions, %v", len(versions), err)
			}
			if !versions[1].Entry.ModTime.Equal(stamps.Before.ModTime) || !versions[1].Entry.ChangeTime.Equal(stamps.Before.ChangeTime) || !versions[1].Entry.AccessTime.Equal(stamps.Before.AccessTime) {
				t.Fatalf("journal preimage timestamps changed: got %+v, want %+v", versions[1].Entry, stamps.Before)
			}
			restored, err := f.RestoreVersion(ctx, versions[1].ID, 1, "before-second-write", false)
			if err != nil {
				t.Fatal(err)
			}
			if !restored.ModTime.Equal(stamps.Before.ModTime) || !restored.AccessTime.Equal(stamps.Before.AccessTime) || !restored.ChangeTime.After(stamps.Final.ChangeTime) {
				t.Fatalf("restore must preserve saved access/modification and assign a new change time: %+v", restored)
			}
			readHistoryFile(t, f, restored.Inode, original)
		})
	}
}
