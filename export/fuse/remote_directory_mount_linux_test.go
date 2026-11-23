//go:build linux

package fuse

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"golang.org/x/sys/unix"
)

// mountedRemoteDirectoryGate exposes the remote FUSE policy over a real local
// core. It is not a network client and cannot prove distributed consistency.
// The gate is after the real directory page was read, so the test can return
// an old snapshot after a second kernel mount has replaced a name.
type mountedRemoteDirectoryGate struct {
	core.Access
	ttl     time.Duration
	name    string
	entered chan meta.Entry
	release <-chan struct{}
	once    sync.Once
	plus    atomic.Uint64
	plain   atomic.Uint64
	lookup  atomic.Uint64
}

func (*mountedRemoteDirectoryGate) IsRemote() bool { return true }

func (g *mountedRemoteDirectoryGate) MetadataCacheTTL() time.Duration { return g.ttl }

func (g *mountedRemoteDirectoryGate) RecordFuseMetadata(op string) {
	switch op {
	case "readdirplus":
		g.plus.Add(1)
	case "readdir":
		g.plain.Add(1)
	case "lookup":
		g.lookup.Add(1)
	}
}

func (g *mountedRemoteDirectoryGate) ReadDirectory(ctx context.Context, parent uint64, cursor string, limit int) ([]meta.Entry, error) {
	entries, err := g.Access.ReadDirectory(ctx, parent, cursor, limit)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if entry.Name != g.name {
			continue
		}
		g.once.Do(func() {
			g.entered <- entry
			select {
			case <-g.release:
			case <-ctx.Done():
				err = ctx.Err()
			}
		})
		break
	}
	return entries, err
}

type mountedRemoteDirectoryAccess struct{ core.Access }

func (mountedRemoteDirectoryAccess) IsRemote() bool { return true }

func (mountedRemoteDirectoryAccess) MetadataCacheTTL() time.Duration { return 0 }

// TestMountedRemoteDirectoryLatePlus uses two real Linux FUSE mounts over one
// in-process core. The gate is a controlled scheduling hook, not a simulated
// kernel reply. In particular, a PASS is not evidence for two network clients,
// an actual files.Client cache, crash recovery, or distributed deployments.
func TestMountedRemoteDirectoryLatePlus(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to exercise the real kernel READDIRPLUS path")
	}
	for _, ttl := range []time.Duration{0, 30 * time.Second} {
		t.Run(ttl.String(), func(t *testing.T) {
			root, _ := metadataFixture(t, option.WithDirectoryPageSize(64))
			storage := root.FS
			base := t.TempDir()
			readMount := filepath.Join(base, "read")
			writeMount := filepath.Join(base, "write")
			for _, path := range []string{readMount, writeMount} {
				if err := os.Mkdir(path, 0o700); err != nil {
					t.Fatal(err)
				}
			}

			release := make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			gate := &mountedRemoteDirectoryGate{
				Access: storage, ttl: ttl, name: "victim",
				entered: make(chan meta.Entry, 1), release: release,
			}
			var workers sync.WaitGroup
			uid, gid := uint32(os.Geteuid()), uint32(os.Getegid())
			mountOptions := Options{UID: &uid, GID: &gid}
			readServer, err := Mount(gate, readMount, mountOptions)
			if err != nil {
				t.Fatal(err)
			}
			writeServer, err := Mount(mountedRemoteDirectoryAccess{storage}, writeMount, mountOptions)
			if err != nil {
				if stopErr := stopMmapServer(readServer, readMount); stopErr != nil {
					t.Errorf("cleanup read mount: %v", stopErr)
				}
				t.Fatal(err)
			}
			defer func() {
				// Release the gated request before either normal or emergency
				// unmount. Each worker owns and closes its own descriptors.
				unblock()
				joined := make(chan struct{})
				go func() { workers.Wait(); close(joined) }()
				workersJoined := false
				select {
				case <-joined:
					workersJoined = true
				case <-time.After(3 * time.Second):
				}
				if stopErr := stopMmapServer(writeServer, writeMount); stopErr != nil {
					t.Errorf("cleanup write mount: %v", stopErr)
				}
				if stopErr := stopMmapServer(readServer, readMount); stopErr != nil {
					t.Errorf("cleanup read mount: %v", stopErr)
				}
				if !workersJoined {
					select {
					case <-joined:
					case <-time.After(5 * time.Second):
						t.Error("kernel client did not finish after owned mount cleanup")
					}
				}
			}()

			writePath := filepath.Join(writeMount, gate.name)
			makeFile := func(path string, mode os.FileMode) error {
				f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
				if err != nil {
					return err
				}
				if err := f.Close(); err != nil {
					return err
				}
				// Do not let the calling process's umask decide the assertion.
				return os.Chmod(path, mode)
			}
			if err := makeFile(writePath, 0o600); err != nil {
				t.Fatal(err)
			}
			var oldStat unix.Stat_t
			if err := unix.Stat(writePath, &oldStat); err != nil {
				t.Fatal(err)
			}

			type directoryResult struct {
				names []string
				err   error
			}
			directoryDone := make(chan directoryResult, 1)
			workers.Add(1)
			go func() {
				defer workers.Done()
				fd, err := unix.Open(readMount, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
				if err != nil {
					directoryDone <- directoryResult{err: err}
					return
				}
				defer unix.Close(fd)
				buffer := make([]byte, 4096)
				n, err := unix.Getdents(fd, buffer)
				if err != nil {
					directoryDone <- directoryResult{err: err}
					return
				}
				consumed, _, names := unix.ParseDirent(buffer[:n], -1, nil)
				if consumed != n {
					directoryDone <- directoryResult{err: fmt.Errorf("partial getdents parse: %d/%d bytes", consumed, n)}
					return
				}
				directoryDone <- directoryResult{names: names}
			}()

			var oldEntry meta.Entry
			select {
			case oldEntry = <-gate.entered:
			case result := <-directoryDone:
				t.Fatalf("directory read returned before page gate: %+v", result)
			case <-time.After(10 * time.Second):
				t.Fatal("kernel directory request did not reach the page gate")
			}
			if oldEntry.Inode != oldStat.Ino || oldEntry.Mode&0o7777 != 0o600 {
				t.Fatalf("gate did not capture the original page: entry=%+v stat=%+v", oldEntry, oldStat)
			}
			if gate.plus.Load() == 0 || gate.plain.Load() != 0 {
				t.Fatalf("page gate was not proven to be READDIRPLUS: plus=%d plain=%d", gate.plus.Load(), gate.plain.Load())
			}

			type statResult struct {
				stat unix.Stat_t
				err  error
			}
			replacementDone := make(chan statResult, 1)
			workers.Add(1)
			go func() {
				defer workers.Done()
				var result statResult
				if result.err = os.Remove(writePath); result.err == nil {
					result.err = makeFile(writePath, 0o640)
				}
				if result.err == nil {
					result.err = unix.Stat(writePath, &result.stat)
				}
				replacementDone <- result
			}()
			var replacement statResult
			select {
			case replacement = <-replacementDone:
			case <-time.After(10 * time.Second):
				t.Fatal("second mount did not complete unlink and replacement")
			}
			if replacement.err != nil {
				t.Fatal(replacement.err)
			}
			if replacement.stat.Ino == oldStat.Ino || replacement.stat.Mode&0o7777 != 0o640 {
				t.Fatalf("second mount did not create a distinct replacement: old=%+v new=%+v", oldStat, replacement.stat)
			}

			unblock()
			select {
			case result := <-directoryDone:
				if result.err != nil {
					t.Fatal(result.err)
				}
				found := false
				for _, name := range result.names {
					found = found || name == gate.name
				}
				if !found {
					t.Fatalf("kernel directory reply omitted captured name: %v", result.names)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("gated READDIRPLUS did not complete")
			}

			lookupBefore := gate.lookup.Load()
			statDone := make(chan statResult, 1)
			workers.Add(1)
			go func() {
				defer workers.Done()
				var result statResult
				result.err = unix.Stat(filepath.Join(readMount, gate.name), &result.stat)
				statDone <- result
			}()
			select {
			case result := <-statDone:
				if result.err != nil {
					t.Fatal(result.err)
				}
				if result.stat.Ino != replacement.stat.Ino || result.stat.Mode&0o7777 != 0o640 {
					t.Fatalf("old PLUS page installed stale identity/attributes: got=%+v replacement=%+v", result.stat, replacement.stat)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("fresh path stat on the first mount did not complete")
			}
			if gate.lookup.Load() <= lookupBefore {
				t.Fatal("path stat did not reach an independent kernel LOOKUP after READDIRPLUS")
			}
		})
	}
}
