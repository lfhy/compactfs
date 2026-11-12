package core

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

// Observe the public operation blocked at a lock instead of relying on sleeps
// or changing scheduler settings. No mutex internals or line numbers are used.
func awaitCoreCallBlocked(t *testing.T, function, lock string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	buffer := make([]byte, 1<<20)
	for time.Now().Before(deadline) {
		n := runtime.Stack(buffer, true)
		for _, stack := range strings.Split(string(buffer[:n]), "\n\n") {
			if strings.Contains(stack, "github.com/lfhy/compactfs/fs/core.(*FileSystem)."+function+"(") && strings.Contains(stack, lock) {
				return
			}
		}
		runtime.Gosched()
	}
	t.Fatalf("%s did not block at %s", function, lock)
}

func TestHistoryNoReplaceRevalidatesAfterConcurrentLink(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		for _, mode := range []string{"backend", "journal"} {
			for _, sameInode := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/%s/same-inode=%t", engine, mode, sameInode), func(t *testing.T) {
					ctx := context.Background()
					f := newHistoryFixture(t, mode == "journal", option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}), option.WithHistory(option.HistoryConfig{Mode: mode}))
					source, err := f.Create(ctx, 1, "source", meta.KindFile, 0600, 0, 0)
					if err != nil {
						t.Fatal(err)
					}
					targetInode := source.Inode
					if !sameInode {
						other, err := f.Create(ctx, 1, "other", meta.KindFile, 0600, 0, 0)
						if err != nil {
							t.Fatal(err)
						}
						targetInode = other.Inode
					}
					// Link owns the history lock but cannot publish target yet.
					// Rename can read the missing target before waiting for that
					// lock in the old implementation.
					f.topologyMu.Lock()
					held := true
					defer func() {
						if held {
							f.topologyMu.Unlock()
						}
					}()
					linked := make(chan error, 1)
					go func() { _, err := f.Link(ctx, targetInode, 1, "target"); linked <- err }()
					awaitCoreCallBlocked(t, "Link", "sync.(*Mutex).Lock")
					renamed := make(chan error, 1)
					go func() { renamed <- f.RenameEntryFlags(ctx, 1, "source", 1, "target", meta.RenameNoReplace) }()
					awaitCoreCallBlocked(t, "RenameEntryFlags", "sync.(*RWMutex).Lock")
					f.topologyMu.Unlock()
					held = false
					if err := <-linked; err != nil {
						t.Fatal(err)
					}
					if err := <-renamed; !errors.Is(err, meta.ErrExists) {
						t.Fatalf("concurrent target must yield EEXIST, got %v", err)
					}
					for name, inode := range map[string]uint64{"source": source.Inode, "target": targetInode} {
						got, err := f.Lookup(ctx, 1, name)
						if err != nil || got.Inode != inode {
							t.Fatal(name, got, err)
						}
					}
					versions, err := f.HistoryVersions(ctx, meta.HistoryQuery{Path: "/", Recursive: true})
					if err != nil || len(versions) != 0 {
						t.Fatalf("rejected rename added %d history versions: %v", len(versions), err)
					}
				})
			}
		}
	}
}
