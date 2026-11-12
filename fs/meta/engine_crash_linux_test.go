//go:build linux

package meta

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	fsformat "github.com/lfhy/compactfs/fs/format"
)

// Test the production bucket engines, including Namespace/dentries/chunk refs.
// This is separate from the standalone meta/pebble prototype's WAL test.
func TestNativeEngineCrashRecovery(t *testing.T) {
	files := 1000
	if value := os.Getenv("COMPACTFS_META_CRASH_FILES"); value != "" {
		var err error
		files, err = strconv.Atoi(value)
		if err != nil || files < 3 {
			t.Fatal("invalid crash file count")
		}
	}
	ctx := context.Background()
	ref := chunk.Ref{Hash: chunk.Hash([]byte("data")), Codec: "raw", RawSize: 4, StoredSize: 4}
	if path := os.Getenv("COMPACTFS_META_CRASH_CHILD"); path != "" {
		e, err := Open(Options{Path: path, Engine: os.Getenv("COMPACTFS_META_CRASH_KIND"), CacheBytes: 8 << 20, SyncInterval: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		ns, err := OpenNamespace(ctx, e)
		if err != nil {
			t.Fatal(err)
		}
		format, err := fsformat.New(64 << 10)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := EnsureFormat(ctx, e, format); err != nil {
			t.Fatal(err)
		}
		dir, err := ns.Create(ctx, 1, "directory", KindDirectory, 0750, 12, 34)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < files; i++ {
			if _, err := ns.Create(ctx, dir.Inode, fmt.Sprintf("f%09d", i), KindFile, 0640, 12, 34); err != nil {
				t.Fatal(err)
			}
		}
		if err := e.(Syncer).Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if native, ok := e.(*PebbleEngine); ok {
			if err := native.db.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		// Rename/delete/chunk changes are newer than the flushed SST, in WAL.
		if err := ns.Rename(ctx, 3, 1, "moved"); err != nil {
			t.Fatal(err)
		}
		if err := ns.Remove(ctx, 4); err != nil {
			t.Fatal(err)
		}
		entry, err := ns.Get(5)
		if err != nil {
			t.Fatal(err)
		}
		entry.Size, entry.Chunks = 4, []chunk.Ref{ref}
		if err := ns.Update(ctx, entry); err != nil {
			t.Fatal(err)
		}
		if err := e.(Syncer).Sync(ctx); err != nil {
			t.Fatal(err)
		}
		fmt.Println("durable " + ns.VolumeID())
		// The parent SIGKILLs us while this later, unacknowledged tail changes.
		for {
			entry, err := ns.Create(ctx, 1, "tail", KindFile, 0600, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := ns.Remove(ctx, entry.Inode); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, kind := range []string{EngineBolt, EnginePebble, EngineNative} {
		t.Run(kind, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "metadata")
			command := exec.Command(os.Args[0], "-test.run=^TestNativeEngineCrashRecovery$")
			command.Env = append(os.Environ(), "COMPACTFS_META_CRASH_CHILD="+path, "COMPACTFS_META_CRASH_KIND="+kind)
			stdout, err := command.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			command.Stderr = os.Stderr
			if err := command.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = command.Process.Kill(); _ = command.Wait() }()
			ready := make(chan string, 1)
			go func() {
				scanner := bufio.NewScanner(stdout)
				for scanner.Scan() {
					if strings.HasPrefix(scanner.Text(), "durable ") {
						ready <- strings.TrimPrefix(scanner.Text(), "durable ")
						return
					}
				}
				ready <- ""
			}()
			var volumeID string
			select {
			case volumeID = <-ready:
				if volumeID == "" {
					t.Fatal("child exited before sync")
				}
			case <-time.After(45 * time.Second):
				t.Fatal("child sync timeout")
			}
			if err := command.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			_ = command.Wait()
			e, err := Open(Options{Path: path, CacheBytes: 8 << 20})
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			ns, err := OpenNamespace(ctx, e)
			if err != nil {
				t.Fatal("recovered index consistency", err)
			}
			if ns.VolumeID() != volumeID {
				t.Fatal("lost volume identity")
			}
			format, found, err := ReadFormat(ctx, e)
			if err != nil || !found || format.ChunkSize != 64<<10 {
				t.Fatal("lost format", format, err)
			}
			for i := 0; i < files; i++ {
				parent, name := uint64(2), fmt.Sprintf("f%09d", i)
				if i == 0 {
					parent, name = 1, "moved"
				}
				entry, err := ns.Lookup(parent, name)
				if i == 1 {
					if err != ErrNotFound {
						t.Fatal("synced deletion lost", entry, err)
					}
					continue
				}
				if err != nil || entry.Inode != uint64(i+3) || entry.UID != 12 || entry.GID != 34 || entry.Mode != 0640 {
					t.Fatal("lost synced inode", name, entry, err)
				}
				if i == 2 && (entry.Size != 4 || len(entry.Chunks) != 1 || entry.Chunks[0] != ref) {
					t.Fatal("lost chunk reference", entry)
				}
			}
			if _, err := ns.Lookup(2, "f000000000"); err != ErrNotFound {
				t.Fatal("rename left old dentry", err)
			}
			if err := ns.Snapshot().Validate(); err != nil {
				t.Fatal(err)
			}
			snapshot, err := (&EngineStore{Engine: e}).Load(ctx)
			if err != nil {
				t.Fatal("persisted inode/dentry mismatch", err)
			}
			// root + directory + files - deleted + optional unacknowledged tail
			if n := len(snapshot.Entries); n < files+1 || n > files+2 {
				t.Fatal("orphan or invalid tail", n)
			}
			t.Logf("SIGKILL: %d files, stable inodes, format, rename, unlink and chunk refs verified", files)
		})
	}
}
