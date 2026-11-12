//go:build linux

package fuse

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"golang.org/x/sys/unix"
)

// The gate holds an actual old core snapshot, not a fabricated attribute.
// AT_STATX_FORCE_SYNC reaches GETATTR even when a one-hour lease is present.
type metadataReplyGate struct {
	core.Access
	mu                               sync.Mutex
	inode                            uint64
	entered                          chan struct{}
	release                          chan struct{}
	armed                            bool
	reads                            uint64
	mutationEntered, mutationRelease chan struct{}
}

func (g *metadataReplyGate) SetXattr(ctx context.Context, inode uint64, name string, value []byte, flags uint32) error {
	g.mu.Lock()
	entered, release := g.mutationEntered, g.mutationRelease
	g.mu.Unlock()
	if entered != nil {
		close(entered)
		<-release
	}
	return g.Access.SetXattr(ctx, inode, name, value, flags)
}

func (g *metadataReplyGate) GetAttr(ctx context.Context, inode uint64) (meta.Entry, error) {
	e, err := g.Access.GetAttr(ctx, inode)
	g.mu.Lock()
	g.reads++
	hold := err == nil && g.armed && g.inode == inode
	if hold {
		g.armed = false
	}
	entered, release := g.entered, g.release
	g.mu.Unlock()
	if hold {
		close(entered)
		<-release
	}
	return e, err
}

func TestMountedExclusiveMetadataLateReply(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 for actual late-GETATTR fencing")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		t.Run(engine, func(t *testing.T) {
			root, _ := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}))
			gate := &metadataReplyGate{Access: root.FS}
			mount := filepath.Join(t.TempDir(), "mnt")
			if err := os.Mkdir(mount, 0700); err != nil {
				t.Fatal(err)
			}
			server, err := Mount(gate, mount, Options{ExclusiveMetadataCache: true})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := stopMmapServer(server, mount); err != nil {
					t.Error(err)
				}
			}()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			must(os.Mkdir(filepath.Join(mount, "a"), 0700))
			must(os.Mkdir(filepath.Join(mount, "b"), 0700))
			file := filepath.Join(mount, "a", "file")
			must(os.WriteFile(file, []byte("original"), 0600))
			alias := filepath.Join(mount, "a", "alias")
			must(os.Link(file, alias))
			stat := func(t *testing.T, path string) unix.Stat_t {
				t.Helper()
				var st unix.Stat_t
				if err := unix.Stat(path, &st); err != nil {
					t.Fatal(err)
				}
				return st
			}
			check := func(t *testing.T, path string) {
				t.Helper()
				st := stat(t, path)
				e, err := root.FS.GetAttr(t.Context(), st.Ino)
				if err != nil {
					t.Fatal(err)
				}
				if st.Size != e.Size || uint32(st.Nlink) != e.Nlink || st.Mode&07777 != e.Mode || st.Mtim.Sec != e.ModTime.Unix() || st.Mtim.Nsec != int64(e.ModTime.Nanosecond()) || st.Ctim.Sec != e.ChangeTime.Unix() || st.Ctim.Nsec != int64(e.ChangeTime.Nanosecond()) {
					t.Fatalf("cached attributes differ from authoritative inode %d: stat=%+v entry=%+v", st.Ino, st, e)
				}
			}
			cases := []struct {
				name, path string
				change     func() error
			}{
				{"mkdir-parent", filepath.Join(mount, "a"), func() error { return os.Mkdir(filepath.Join(mount, "a", "sub"), 0700) }},
				{"create-parent", filepath.Join(mount, "a"), func() error { return os.WriteFile(filepath.Join(mount, "a", "extra"), nil, 0600) }},
				{"unlink-parent", filepath.Join(mount, "a"), func() error { return os.Remove(filepath.Join(mount, "a", "extra")) }},
				{"link-source", file, func() error { return os.Link(file, filepath.Join(mount, "b", "link")) }},
				{"unlink-alias", file, func() error { return os.Remove(filepath.Join(mount, "b", "link")) }},
				{"rename-source", alias, func() error { return os.Rename(file, filepath.Join(mount, "b", "file")) }},
				{"rename-parent", filepath.Join(mount, "b"), func() error { return os.Rename(filepath.Join(mount, "b", "file"), file) }},
				{"xattr-set", alias, func() error { return unix.Setxattr(file, "user.test", []byte("value"), 0) }},
				{"xattr-remove", alias, func() error { return unix.Removexattr(file, "user.test") }},
				{"chmod", alias, func() error { return os.Chmod(file, 0640) }},
				{"truncate", alias, func() error { return os.Truncate(file, 3) }},
				{"write", alias, func() error { return os.WriteFile(file, []byte("replacement"), 0640) }},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					inode := stat(t, tc.path).Ino
					gate.mu.Lock()
					gate.inode = inode
					gate.entered = make(chan struct{})
					gate.release = make(chan struct{})
					gate.armed = true
					entered, release := gate.entered, gate.release
					gate.mu.Unlock()
					var once sync.Once
					unblock := func() { once.Do(func() { close(release) }) }
					defer unblock()
					done := make(chan error, 1)
					go func() {
						var out unix.Statx_t
						done <- unix.Statx(unix.AT_FDCWD, tc.path, unix.AT_STATX_FORCE_SYNC, unix.STATX_BASIC_STATS, &out)
					}()
					select {
					case <-entered:
					case <-time.After(3 * time.Second):
						t.Fatal("forced GETATTR did not reach gate")
					}
					changed := make(chan error, 1)
					go func() { changed <- tc.change() }()
					select {
					case err := <-changed:
						if err != nil {
							t.Fatal(err)
						}
					case <-time.After(3 * time.Second):
						t.Fatal("mutation waited for an unrelated attribute reply")
					}
					unblock()
					select {
					case err := <-done:
						if err != nil {
							t.Fatal(err)
						}
					case <-time.After(3 * time.Second):
						t.Fatal("old reply did not finish")
					}
					check(t, tc.path)
				})
			}
			check(t, file)
			check(t, alias)
			check(t, filepath.Join(mount, "a"))
			check(t, filepath.Join(mount, "b"))
			t.Run("read-after-prefence-before-commit", func(t *testing.T) {
				inode := stat(t, alias).Ino
				gate.mu.Lock()
				entered, release := make(chan struct{}), make(chan struct{})
				gate.mutationEntered, gate.mutationRelease = entered, release
				gate.mu.Unlock()
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				defer unblock()
				done := make(chan error, 1)
				go func() { done <- unix.Setxattr(file, "user.gated", []byte("new"), 0) }()
				select {
				case <-entered:
				case <-time.After(3 * time.Second):
					t.Fatal("precommit xattr gate not reached")
				}
				// Hold the old snapshot fetched AFTER the pre-fence, and return it
				// only AFTER the mutation has completed. Only the zero lease can
				// prevent it revalidating old ctime with the new kernel version.
				oldEntered, oldRelease := make(chan struct{}), make(chan struct{})
				gate.mu.Lock()
				gate.inode, gate.entered, gate.release, gate.armed = inode, oldEntered, oldRelease, true
				gate.mu.Unlock()
				var oldOnce sync.Once
				unblockOld := func() { oldOnce.Do(func() { close(oldRelease) }) }
				defer unblockOld()
				oldDone := make(chan error, 1)
				go func() {
					var old unix.Statx_t
					oldDone <- unix.Statx(unix.AT_FDCWD, alias, unix.AT_STATX_FORCE_SYNC, unix.STATX_BASIC_STATS, &old)
				}()
				select {
				case <-oldEntered:
				case <-time.After(3 * time.Second):
					t.Fatal("post-fence old GETATTR did not enter")
				}
				unblock()
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("xattr did not complete")
				}
				gate.mu.Lock()
				gate.mutationEntered, gate.mutationRelease = nil, nil
				gate.mu.Unlock()
				unblockOld()
				select {
				case err := <-oldDone:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("post-fence old reply did not finish")
				}
				check(t, alias)
			})
			// A warm positive dentry/attribute must avoid all further FUSE lookups.
			gate.mu.Lock()
			before := gate.reads
			gate.mu.Unlock()
			for i := 0; i < 100; i++ {
				check(t, file)
			}
			gate.mu.Lock()
			after := gate.reads
			gate.mu.Unlock()
			if after != before {
				t.Fatalf("warm stats reached storage: before %d after %d", before, after)
			}
		})
	}
}

func TestMountedExclusiveMetadataDirectoryAndMmap(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 for coherent kernel directory/mmap cache")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		for _, auto := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/auto=%v", engine, auto), func(t *testing.T) {
				root, _ := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}), option.WithChunkSize(4096))
				observer := &coherentCacheObserver{Access: root.FS}
				mount := filepath.Join(t.TempDir(), "mnt")
				if err := os.Mkdir(mount, 0700); err != nil {
					t.Fatal(err)
				}
				server, err := Mount(observer, mount, Options{ExclusiveMetadataCache: true, ReadDirPlusAuto: auto})
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := stopMmapServer(server, mount); err != nil {
						t.Error(err)
					}
				}()
				must := func(err error) {
					t.Helper()
					if err != nil {
						t.Fatal(err)
					}
				}
				// Raw x/sys Stat exposes EINTR. Only this read-only parent
				// probe retries; never replay the directory mutations below.
				statParent := func(path string, out *unix.Stat_t) error {
					t.Helper()
					for attempt := 1; attempt <= 8; attempt++ {
						err := unix.Stat(path, out)
						if err != unix.EINTR {
							return err
						}
						t.Logf("read-only parent stat interrupted, attempt %d/8: %s", attempt, path)
					}
					return unix.EINTR
				}
				dir := filepath.Join(mount, "dir")
				must(os.Mkdir(dir, 0700))
				want := map[string]bool{}
				for i := 0; i < 32; i++ {
					name := fmt.Sprintf("f%03d", i)
					must(os.WriteFile(filepath.Join(dir, name), nil, 0600))
					want[name] = true
				}
				list := func(file *os.File) {
					t.Helper()
					entries, err := file.ReadDir(-1)
					must(err)
					if len(entries) != len(want) {
						t.Fatalf("names=%d want=%d", len(entries), len(want))
					}
					seen := map[string]bool{}
					for _, e := range entries {
						if !want[e.Name()] || seen[e.Name()] {
							t.Fatal("unexpected/duplicate", e.Name())
						}
						seen[e.Name()] = true
					}
				}
				scan := func() { t.Helper(); f, err := os.Open(dir); must(err); list(f); must(f.Close()) }
				scan()
				before := observer.directoryReads()
				scan()
				after := observer.directoryReads()
				if server.KernelSettings().SupportsVersion(7, 28) && after != before {
					t.Fatalf("warm reopened directory hit FUSE: before=%d after=%d", before, after)
				}
				held, err := os.Open(dir)
				must(err)
				defer held.Close()
				list(held)
				must(os.WriteFile(filepath.Join(dir, "created"), nil, 0600))
				want["created"] = true
				must(os.Remove(filepath.Join(dir, "f000")))
				delete(want, "f000")
				must(os.Rename(filepath.Join(dir, "f001"), filepath.Join(dir, "renamed")))
				delete(want, "f001")
				want["renamed"] = true
				must(os.Link(filepath.Join(dir, "f002"), filepath.Join(dir, "linked")))
				want["linked"] = true
				must(os.Symlink("f002", filepath.Join(dir, "symbolic")))
				want["symbolic"] = true
				must(unix.Mkfifo(filepath.Join(dir, "pipe"), 0600))
				want["pipe"] = true
				must(os.Mkdir(filepath.Join(dir, "sub"), 0700))
				want["sub"] = true
				must(os.Remove(filepath.Join(dir, "sub")))
				delete(want, "sub")
				must(unix.Renameat2(unix.AT_FDCWD, filepath.Join(dir, "f003"), unix.AT_FDCWD, filepath.Join(dir, "f004"), unix.RENAME_EXCHANGE))
				_, err = held.Seek(0, 0)
				must(err)
				list(held)
				scan()
				// Interleave small getdents calls with mutations, then rewind.
				// Concurrent enumeration may see either state; the completed
				// rewind and a newly opened directory must see the final state.
				_, err = held.Seek(0, 0)
				must(err)
				if _, err = held.ReadDir(3); err != nil {
					t.Fatal(err)
				}
				enumerated := make(chan error, 1)
				go func() { _, err := held.ReadDir(-1); enumerated <- err }()
				must(os.WriteFile(filepath.Join(dir, "parallel-new"), nil, 0600))
				want["parallel-new"] = true
				must(os.Remove(filepath.Join(dir, "f005")))
				delete(want, "f005")
				must(os.Rename(filepath.Join(dir, "f006"), filepath.Join(dir, "parallel-renamed")))
				delete(want, "f006")
				want["parallel-renamed"] = true
				select {
				case err := <-enumerated:
					must(err)
				case <-time.After(3 * time.Second):
					t.Fatal("parallel directory read stalled")
				}
				_, err = held.Seek(0, 0)
				must(err)
				list(held)
				scan()
				// Moving an already cached subdirectory must update its virtual parent.
				dotParent := func(path string) uint64 {
					t.Helper()
					fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY, 0)
					must(err)
					defer unix.Close(fd)
					for _, entry := range mountedDotEntries(t, fd, 4096) {
						if entry.Name == ".." {
							return entry.Ino
						}
					}
					t.Fatal("missing ..")
					return 0
				}
				var initialParent unix.Stat_t
				must(statParent(mount, &initialParent))
				if got := dotParent(dir); got != initialParent.Ino {
					t.Fatalf("before move '..' inode %d want %d", got, initialParent.Ino)
				}
				other := filepath.Join(mount, "other")
				must(os.Mkdir(other, 0700))
				must(os.Rename(dir, filepath.Join(other, "dir")))
				dir = filepath.Join(other, "dir")
				var movedParent unix.Stat_t
				must(statParent(other, &movedParent))
				if got := dotParent(dir); got != movedParent.Ino {
					t.Fatalf("after move cached '..' inode %d want %d", got, movedParent.Ino)
				}
				scan()
				_, err = held.Seek(0, 0)
				must(err)
				for _, entry := range mountedDotEntries(t, int(held.Fd()), 4096) {
					if entry.Name == ".." && entry.Ino != movedParent.Ino {
						t.Fatalf("open moved directory '..'=%d want %d", entry.Ino, movedParent.Ino)
					}
				}
				swap := filepath.Join(mount, "swap")
				must(os.Mkdir(swap, 0700))
				if got := dotParent(swap); got != initialParent.Ino {
					t.Fatalf("initial exchange target '..'=%d", got)
				}
				must(unix.Renameat2(unix.AT_FDCWD, dir, unix.AT_FDCWD, swap, unix.RENAME_EXCHANGE))
				if got := dotParent(swap); got != initialParent.Ino {
					t.Fatalf("exchanged source '..'=%d want %d", got, initialParent.Ino)
				}
				if got := dotParent(dir); got != movedParent.Ino {
					t.Fatalf("exchanged target '..'=%d want %d", got, movedParent.Ino)
				}
				dir = swap
				scan()
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				for _, mode := range []string{"coherence", "private-source"} {
					output, err := runMmapClient(ctx, mount, mode)
					if err != nil {
						t.Fatalf("%s client: %v\n%s", mode, err, output)
					}
				}
			})
		}
	}
}

type coherentCacheObserver struct {
	core.Access
	mu    sync.Mutex
	reads uint64
}

func (o *coherentCacheObserver) RecordFuseMetadata(op string) {
	if op == "readdir" || op == "readdirplus" {
		o.mu.Lock()
		o.reads++
		o.mu.Unlock()
	}
}
func (o *coherentCacheObserver) directoryReads() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.reads
}

func (o *coherentCacheObserver) ReadDirectoryNames(ctx context.Context, parent uint64, cursor string, limit int) ([]meta.DirectoryItem, error) {
	return o.Access.(core.DirectoryNamesProvider).ReadDirectoryNames(ctx, parent, cursor, limit)
}
