package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestOpenUnlinkAndOverwriteKeepInodeUntilLastClose(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		for _, staged := range []bool{false, true} {
			for _, replace := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/staged=%t/replace=%t", engine, staged, replace), func(t *testing.T) {
					ctx := context.Background()
					root := t.TempDir()
					objects := backend.NewMemory()
					options := meta.Options{Path: filepath.Join(root, "metadata"), Engine: engine, CacheBytes: 8 << 20}
					rawRoot := ""
					if staged {
						rawRoot = filepath.Join(root, "raw")
					}
					fs, closeFS := openAttributesMetadataFS(t, options, objects, rawRoot)
					old, err := fs.CreateFile(ctx, 1, "name", 0)
					if err != nil {
						t.Fatal(err)
					}
					payload := bytes.Repeat([]byte("old inode data"), 700)
					if _, err := old.WriteAt(ctx, payload, 0); err != nil {
						t.Fatal(err)
					}
					second, err := fs.OpenData(ctx, old.Inode())
					if err != nil {
						t.Fatal(err)
					}
					var current uint64
					if replace {
						source, err := fs.CreateFile(ctx, 1, "source", 0)
						if err != nil {
							t.Fatal(err)
						}
						if _, err := source.WriteAt(ctx, []byte("replacement"), 0); err != nil {
							t.Fatal(err)
						}
						if err := source.Close(ctx); err != nil {
							t.Fatal(err)
						}
						current = source.Inode()
						if err := fs.RenameEntry(ctx, 1, "source", 1, "name"); err != nil {
							t.Fatal(err)
						}
					} else {
						if err := fs.Unlink(ctx, 1, "name", meta.UnlinkAny); err != nil {
							t.Fatal(err)
						}
						if _, err := fs.Lookup(ctx, 1, "name"); !errors.Is(err, meta.ErrNotFound) {
							t.Fatalf("unlinked name remains: %v", err)
						}
						replacement, err := fs.CreateFile(ctx, 1, "name", 0)
						if err != nil {
							t.Fatal(err)
						}
						if _, err := replacement.WriteAt(ctx, []byte("replacement"), 0); err != nil {
							t.Fatal(err)
						}
						if err := replacement.Close(ctx); err != nil {
							t.Fatal(err)
						}
						current = replacement.Inode()
					}
					if info, err := old.Stat(ctx); err != nil || info.Nlink != 0 || info.Size != int64(len(payload)) {
						t.Fatalf("unlinked fstat: %+v %v", info, err)
					}
					if _, err := second.WriteAt(ctx, []byte("OPEN"), 7); err != nil {
						t.Fatal(err)
					}
					copy(payload[7:], "OPEN")
					if err := old.Close(ctx); err != nil {
						t.Fatal(err)
					}
					if fs.quota.UsageBytes() != int64(len(payload)+len("replacement")) {
						t.Fatalf("orphan quota released early: %d", fs.quota.UsageBytes())
					}
					got := make([]byte, len(payload))
					if n, err := second.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, payload) {
						t.Fatalf("old FD read: n=%d err=%v", n, err)
					}
					mode := uint32(0640)
					if _, err := second.SetAttr(ctx, AttrUpdate{Mode: &mode}); err != nil {
						t.Fatal(err)
					}
					if err := second.Close(ctx); err != nil {
						t.Fatal(err)
					}
					if _, err := fs.GetAttr(ctx, old.Inode()); !errors.Is(err, meta.ErrNotFound) {
						t.Fatalf("closed orphan survived: %v", err)
					}
					if fs.quota.UsageBytes() != int64(len("replacement")) {
						t.Fatalf("orphan quota not reclaimed: %d", fs.quota.UsageBytes())
					}
					if err := closeFS(); err != nil {
						t.Fatal(err)
					}
					reopened, _ := openAttributesMetadataFS(t, options, objects, rawRoot)
					entry, err := reopened.Lookup(ctx, 1, "name")
					if err != nil || entry.Inode != current {
						t.Fatalf("old publication or reap replaced name: %+v %v", entry, err)
					}
					fd, err := reopened.OpenData(ctx, current)
					if err != nil {
						t.Fatal(err)
					}
					data := make([]byte, len("replacement"))
					if _, err := fd.ReadAt(ctx, data, 0); err != nil || string(data) != "replacement" {
						t.Fatalf("new inode data: %q %v", data, err)
					}
					if err := fd.Close(ctx); err != nil {
						t.Fatal(err)
					}
				})
			}
		}
	}
}

func TestRetainedDirectorySurvivesReplacement(t *testing.T) {
	ctx := context.Background()
	fs := fileFixture(t, false)
	target, err := fs.Create(ctx, 1, "target", meta.KindDirectory, 0750, 71, 72)
	if err != nil {
		t.Fatal(err)
	}
	source, err := fs.Create(ctx, 1, "source", meta.KindDirectory, 0700, 81, 82)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := fs.RetainInode(ctx, target.Inode)
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.RenameEntry(ctx, 1, "source", 1, "target"); err != nil {
		t.Fatal(err)
	}
	if old, err := fs.GetAttr(ctx, target.Inode); err != nil || old.Nlink != 0 || old.UID != 71 || old.Mode != 0750 {
		t.Fatalf("old directory FD: %+v %v", old, err)
	}
	if entries, err := fs.ReadDirectory(ctx, target.Inode, "", 10); err != nil || len(entries) != 0 {
		t.Fatalf("old directory contents: %+v %v", entries, err)
	}
	if _, err := fs.Create(ctx, target.Inode, "forbidden", meta.KindFile, 0600, 0, 0); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("create inside removed directory: %v", err)
	}
	if err := ref.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.GetAttr(ctx, target.Inode); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("released directory survived: %v", err)
	}
	if entry, err := fs.Lookup(ctx, 1, "target"); err != nil || entry.Inode != source.Inode {
		t.Fatalf("replacement lost: %+v %v", entry, err)
	}
}

func TestOrphanReapFailurePreservesCloseOwnershipAndQuota(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			engine, err := meta.Open(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: kind, CacheBytes: 8 << 20})
			if err != nil {
				t.Fatal(err)
			}
			defer engine.Close()
			failure := errors.New("final orphan cleanup failed")
			guard := &attributeRollbackEngine{Engine: engine, failure: failure}
			ns, err := meta.OpenNamespace(ctx, guard)
			if err != nil {
				t.Fatal(err)
			}
			fs, err := New(Config{Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, ChunkSize: 4096, Workers: 1, Read: &ReadConfig{}})
			if err != nil {
				t.Fatal(err)
			}
			defer fs.Close()
			file, err := fs.CreateFile(ctx, 1, "open", 4)
			if err != nil {
				t.Fatal(err)
			}
			if err := fs.Unlink(ctx, 1, "open", meta.UnlinkAny); err != nil {
				t.Fatal(err)
			}
			guard.abort.Store(true)
			if err := file.Close(ctx); !errors.Is(err, failure) {
				t.Fatalf("close hid failed cleanup: %v", err)
			}
			if info, err := file.Stat(ctx); err != nil || info.Nlink != 0 || fs.quota.UsageBytes() != 4 {
				t.Fatalf("failed close discarded owner: %+v %v quota=%d", info, err, fs.quota.UsageBytes())
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := fs.GetAttr(ctx, file.Inode()); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("retry retained orphan: %v", err)
			}
			if fs.quota.UsageBytes() != 0 {
				t.Fatal("retry retained quota")
			}
		})
	}
}

func TestOrphanStartupCleanupAfterNativeReopen(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble} {
		for _, staged := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/staged=%t", kind, staged), func(t *testing.T) {
				root := t.TempDir()
				options := meta.Options{Path: filepath.Join(root, "metadata"), Engine: kind, CacheBytes: 8 << 20}
				objects := backend.NewMemory()
				rawRoot := ""
				if staged {
					rawRoot = filepath.Join(root, "raw")
				}
				fs, closeFS := openAttributesMetadataFS(t, options, objects, rawRoot)
				file, err := fs.CreateFile(ctx, 1, "detached", 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := file.WriteAt(ctx, []byte("old owner"), 0); err != nil {
					t.Fatal(err)
				}
				if err := file.Sync(ctx, true); err != nil {
					t.Fatal(err)
				}
				if err := fs.Unlink(ctx, 1, "detached", meta.UnlinkAny); err != nil {
					t.Fatal(err)
				}
				directory, err := fs.Create(ctx, 1, "directory", meta.KindDirectory, 0700, 0, 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := fs.RetainInode(ctx, directory.Inode); err != nil {
					t.Fatal(err)
				}
				if err := fs.Unlink(ctx, 1, "directory", meta.UnlinkAny); err != nil {
					t.Fatal(err)
				}
				if err := fs.SyncMetadata(ctx); err != nil {
					t.Fatal(err)
				}
				// Stop the runtime without returning owners, as after a daemon terminates.
				if err := closeFS(); err != nil {
					t.Fatal(err)
				}
				reopened, _ := openAttributesMetadataFS(t, options, objects, rawRoot)
				if len(reopened.namespace.OrphanInodes()) != 0 || reopened.quota.UsageBytes() != 0 {
					t.Fatal("previous runtime's owners retained quota/inodes")
				}
				for _, id := range []uint64{file.Inode(), directory.Inode} {
					if _, err := reopened.GetAttr(ctx, id); !errors.Is(err, meta.ErrNotFound) {
						t.Fatalf("old owner remains %d: %v", id, err)
					}
				}
			})
		}
	}
}

func TestOrphanHistoryUsesOldPathWithoutResurrectingName(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"backend", "journal"} {
		t.Run(mode, func(t *testing.T) {
			fs := newHistoryFixture(t, mode == "journal", option.WithHistory(option.HistoryConfig{Mode: mode}))
			dir, err := fs.Create(ctx, 1, "old", meta.KindDirectory, 0700, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			file, err := fs.CreateFile(ctx, dir.Inode, "file", 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteAt(ctx, []byte("before"), 0); err != nil {
				t.Fatal(err)
			}
			if err := fs.Unlink(ctx, dir.Inode, "file", meta.UnlinkAny); err != nil {
				t.Fatal(err)
			}
			if err := fs.Unlink(ctx, 1, "old", meta.UnlinkAny); err != nil {
				t.Fatal(err)
			}
			if _, err := fs.Create(ctx, 1, "old", meta.KindFile, 0600, 0, 0); err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteAt(ctx, []byte("after!"), 0); err != nil {
				t.Fatal(err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if err := fs.SyncMetadata(ctx); err != nil {
				t.Fatal(err)
			}
			versions, err := fs.HistoryVersions(ctx, meta.HistoryQuery{Inode: file.Inode()})
			if err != nil {
				t.Fatal(err)
			}
			var id uint64
			for _, version := range versions {
				if version.Path != "/old/file" {
					t.Fatalf("orphan path followed reused parent: %s", version.Path)
				}
				if version.Operation == "unlink" {
					id = version.ID
				}
			}
			if id == 0 {
				t.Fatal("unlink preimage absent")
			}
			restored, err := fs.RestoreVersion(ctx, id, 1, "restored", false)
			if err != nil {
				t.Fatal(err)
			}
			readHistoryFile(t, fs, restored.Inode, []byte("before"))
		})
	}
}

func TestReleasedOrphanKeepsPendingJobsUntilPublication(t *testing.T) {
	ctx := context.Background()
	gate := make(chan struct{})
	entered := make(chan struct{}, 1)
	fs := hardLinkCodecFS(t, &gatedCodec{Codec: codec.Raw{}, gate: gate, entered: entered})
	var once sync.Once
	unblock := func() { once.Do(func() { close(gate) }) }
	defer fs.Close()
	defer unblock()
	file, err := fs.CreateFile(ctx, 1, "pending", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("pending"), 0); err != nil {
		t.Fatal(err)
	}
	if err := fs.Unlink(ctx, 1, "pending", meta.UnlinkAny); err != nil {
		t.Fatal(err)
	}
	if status := file.Release(ctx); status != 0 {
		t.Fatal(status)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("encoder did not start")
	}
	if err := fs.SyncMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	if info, err := fs.GetAttr(ctx, file.Inode()); err != nil || info.Nlink != 0 {
		t.Fatalf("in-flight orphan removed: %+v %v", info, err)
	}
	replacement, err := fs.CreateFile(ctx, 1, "pending", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := replacement.Close(ctx); err != nil {
		t.Fatal(err)
	}
	// The reaper retries only after the backend job has left the shared Handle.
	unblock()
	deadline := time.Now().Add(2 * time.Second)
	for fs.namespace.IsOrphan(file.Inode()) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if fs.namespace.IsOrphan(file.Inode()) || fs.quota.UsageBytes() != 0 {
		t.Fatal("completed released orphan retained state")
	}
	if entry, err := fs.Lookup(ctx, 1, "pending"); err != nil || entry.Inode != replacement.Inode() {
		t.Fatalf("late publication/reap touched new name: %+v %v", entry, err)
	}
}

func TestStagedOrphanCloseFailureKeepsPinUntilSuccessfulReap(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			root := t.TempDir()
			path := filepath.Join(root, "metadata")
			engine, err := meta.Open(meta.Options{Path: path, Engine: kind, CacheBytes: 8 << 20})
			if err != nil {
				t.Fatal(err)
			}
			defer engine.Close()
			failure := errors.New("staged orphan reap rollback")
			guard := &attributeRollbackEngine{Engine: engine, failure: failure}
			ns, err := meta.OpenNamespace(ctx, guard)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := writer.Open(filepath.Join(root, "raw"), 1<<20, path)
			if err != nil {
				t.Fatal(err)
			}
			defer raw.Close()
			gate := make(chan struct{})
			entered := make(chan struct{}, 1)
			var once sync.Once
			unblock := func() { once.Do(func() { close(gate) }) }
			defer unblock()
			algorithm := &gatedCodec{Codec: codec.Raw{}, gate: gate, entered: entered}
			fs, err := New(Config{Namespace: ns, Staging: raw, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: algorithm}, ChunkSize: 4096, Workers: 1, Read: &ReadConfig{}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				unblock()
				if err := fs.Close(); err != nil {
					t.Error(err)
				}
			}()
			file, err := fs.CreateFile(ctx, 1, "name", 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteAt(ctx, []byte("owned raw data"), 0); err != nil {
				t.Fatal(err)
			}
			if err := file.Sync(ctx, false); err != nil {
				t.Fatal(err)
			}
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("backend encoding did not block")
			}
			if err := fs.Unlink(ctx, 1, "name", meta.UnlinkAny); err != nil {
				t.Fatal(err)
			}
			guard.abort.Store(true)
			if err := file.CloseLocal(ctx); !errors.Is(err, failure) {
				t.Fatalf("local close hid failed reap: %v", err)
			}
			if !ns.IsOrphan(file.Inode()) || fs.quota.UsageBytes() != int64(len("owned raw data")) || raw.Stats().DirtyChunks != 1 {
				t.Fatalf("failed reap discarded inode/quota/raw: orphan=%t quota=%d raw=%+v", ns.IsOrphan(file.Inode()), fs.quota.UsageBytes(), raw.Stats())
			}
			if err := file.CloseLocal(ctx); err != nil {
				t.Fatal(err)
			}
			if ns.IsOrphan(file.Inode()) || fs.quota.UsageBytes() != 0 {
				t.Fatal("successful reap retained inode/quota")
			}
			if err := fs.syncStagedMetadata(ctx); err != nil {
				t.Fatal(err)
			}
			if raw.Stats().DirtyChunks != 0 {
				t.Fatal("committed inode deletion retained raw pin")
			}
			replacement, err := fs.CreateFile(ctx, 1, "name", 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := replacement.CloseLocal(ctx); err != nil {
				t.Fatal(err)
			}
			unblock()
			waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			if err := fs.stagedQueue.wait(waitCtx, file.Inode()); err != nil {
				t.Fatal(err)
			}
			if entry, err := fs.Lookup(ctx, 1, "name"); err != nil || entry.Inode != replacement.Inode() {
				t.Fatalf("late backend CAS changed reused dentry: %+v %v", entry, err)
			}
			if fs.diag.queueErrors.Load() != 0 {
				t.Fatal("retired upload became an error/retry")
			}
		})
	}
}

func TestReleasedStagedOrphanWaitsForRawPublication(t *testing.T) {
	ctx := context.Background()
	fixture := openStageFixture(t, t.TempDir(), codec.Raw{}, backend.NewMemory(), 1<<20)
	fs := fixture.f
	gate := make(chan struct{})
	entered := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(gate) }) }
	defer func() { unblock(); fixture.close(t) }()
	if err := fs.pool.SubmitContext(ctx, func(context.Context) error { close(entered); <-gate; return nil }); err != nil {
		t.Fatal(err)
	}
	<-entered
	file, err := fs.CreateFile(ctx, 1, "pending", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("pending raw"), 0); err != nil {
		t.Fatal(err)
	}
	if err := fs.Unlink(ctx, 1, "pending", meta.UnlinkAny); err != nil {
		t.Fatal(err)
	}
	if status := file.Release(ctx); status != 0 {
		t.Fatal(status)
	}
	if fs.rawPendingJobs.Load() != 1 {
		t.Fatal("raw persistence job did not stay queued")
	}
	if err := fs.SyncMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	if !fs.namespace.IsOrphan(file.Inode()) || fs.quota.UsageBytes() != int64(len("pending raw")) {
		t.Fatal("queued raw owner lost inode/quota")
	}
	unblock()
	deadline := time.Now().Add(2 * time.Second)
	for fs.namespace.IsOrphan(file.Inode()) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if fs.namespace.IsOrphan(file.Inode()) || fs.rawPendingJobs.Load() != 0 || fs.quota.UsageBytes() != 0 {
		t.Fatal("finished raw owner retained orphan/resources")
	}
	if err := fs.syncStagedMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	if fixture.raw.Stats().DirtyChunks != 0 {
		t.Fatal("finished orphan retained raw pin after barrier")
	}
}
