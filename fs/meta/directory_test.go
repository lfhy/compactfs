package meta

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	bolt "go.etcd.io/bbolt"
)

func directoryEngine(t *testing.T, kind string) Engine {
	t.Helper()
	var e Engine
	var err error
	switch kind {
	case "bolt", EngineBolt:
		e, err = OpenBolt(filepath.Join(t.TempDir(), "metadata.db"), BoltOptions{SyncPolicy: SyncNever})
	case "log":
		e, err = OpenLog(filepath.Join(t.TempDir(), "metadata.log"), LogOptions{SyncPolicy: SyncNever})
	case EnginePebble, EngineNative:
		e, err = Open(Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: kind, CacheBytes: 8 << 20, SyncPolicy: SyncNever})
	case "memory":
		e = NewMemoryEngine()
	default:
		t.Fatalf("unknown metadata engine %q", kind)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	return e
}

func TestDirectoryPagesAndPersistentIndex(t *testing.T) {
	for _, kind := range []string{"memory", "bolt", "log", EnginePebble, EngineNative} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			engine := directoryEngine(t, kind)
			ns, err := OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, name := range []string{"z", "a", "a-1", "aa", "中文", "b"} {
				entry, err := ns.Create(ctx, 1, name, KindFile, 0644, 0, 0)
				if err != nil {
					t.Fatal(err)
				}
				entry.Chunks = []chunk.Ref{{Hash: "data", Codec: "raw"}}
				if err := ns.Update(ctx, entry); err != nil {
					t.Fatal(err)
				}
				names = append(names, name)
			}
			sort.Strings(names)
			for _, limit := range []int{1, 2, 3, 256} {
				var got []string
				cursor := ""
				for {
					page, err := ns.ReadDirPage(ctx, 1, cursor, limit)
					if err != nil {
						t.Fatal(err)
					}
					if len(page) == 0 {
						break
					}
					if len(page) > limit {
						t.Fatal("unbounded page")
					}
					for _, entry := range page {
						if entry.Chunks != nil {
							t.Fatal("directory copied a manifest")
						}
						got = append(got, entry.Name)
					}
					cursor = page[len(page)-1].Name
				}
				if !reflect.DeepEqual(got, names) {
					t.Fatalf("page %d: %v != %v", limit, got, names)
				}
			}
			first, _ := ns.ReadDirPage(ctx, 1, "", 1)
			if err := ns.Remove(ctx, first[0].Inode); err != nil {
				t.Fatal(err)
			}
			page, err := ns.ReadDirPage(ctx, 1, first[0].Name, 1)
			if err != nil || len(page) != 1 || page[0].Name != names[1] {
				t.Fatalf("deleted cursor skipped a successor: %v %v", page, err)
			}
			src, _ := ns.Lookup(1, "z")
			dst, _ := ns.Lookup(1, "b")
			removed, err := ns.RenameReplace(ctx, src.Inode, 1, "b")
			if err != nil || removed.Inode != dst.Inode {
				t.Fatalf("rename replacement: %+v %v", removed, err)
			}
			if syncer, ok := engine.(Syncer); ok {
				if err := syncer.Sync(ctx); err != nil {
					t.Fatal(err)
				}
			}
			reopened, err := OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			moved, err := reopened.LookupAttr(1, "b")
			if err != nil || moved.Inode != src.Inode {
				t.Fatal("rename index not persisted", err)
			}
			if _, err := reopened.LookupAttr(1, "z"); !errors.Is(err, ErrNotFound) {
				t.Fatal(err)
			}
			if _, err := ns.ReadDirPage(ctx, src.Inode, "", 1); !errors.Is(err, ErrNotDirectory) {
				t.Fatal(err)
			}
			for _, limit := range []int{0, -1, MaxDirectoryPageSize + 1} {
				if _, err := ns.ReadDirPage(ctx, 1, "", limit); err == nil {
					t.Fatal("invalid limit accepted")
				}
			}
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			if _, err := ns.ReadDirPage(canceled, 1, "", 1); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		})
	}
}

func TestDirectoryPageReadsAcceptedUpdatesBeforePersistence(t *testing.T) {
	engine := directoryEngine(t, "bolt").(*BoltEngine)
	ctx := context.Background()
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	if err := engine.UpdateAsync(ctx, func(Tx) error { close(entered); <-release; return nil }); err != nil {
		t.Fatal(err)
	}
	<-entered
	if _, err := ns.Create(ctx, 1, "accepted", KindFile, 0644, 0, 0); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	page, err := ns.ReadDirPage(short, 1, "", 1)
	if err != nil || len(page) != 1 || page[0].Name != "accepted" {
		t.Fatalf("RAM page waited for persistence or missed accepted create: %v %v", page, err)
	}
	names, err := ns.ReadDirNames(short, 1, "", 1)
	if err != nil || len(names) != 1 || names[0].Name != "accepted" || names[0].Kind != KindFile {
		t.Fatalf("compact RAM page waited for persistence or missed accepted create: %v %v", names, err)
	}
	unblock()
	page, err = ns.ReadDirPage(ctx, 1, "", 1)
	if err != nil || len(page) != 1 || page[0].Name != "accepted" {
		t.Fatalf("accepted create missing: %v %v", page, err)
	}
	if err := engine.Barrier(ctx); err != nil {
		t.Fatal(err)
	}
	// Once idle, paging must not create a fresh write transaction per page.
	var before, after int
	engine.db.View(func(tx *bolt.Tx) error { before = tx.ID(); return nil })
	for i := 0; i < 10; i++ {
		if _, err := ns.ReadDirPage(ctx, 1, "", 1); err != nil {
			t.Fatal(err)
		}
	}
	engine.db.View(func(tx *bolt.Tx) error { after = tx.ID(); return nil })
	if before != after {
		t.Fatal("read-only pages committed empty write transactions")
	}
}

func TestDirectoryPagesWhileRenaming(t *testing.T) {
	engine := directoryEngine(t, "bolt")
	ctx := context.Background()
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	file, err := ns.Create(ctx, 1, "one", KindFile, 0644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			if err := ns.Rename(ctx, file.Inode, 1, fmt.Sprintf("name-%d", i)); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			page, err := ns.ReadDirPage(ctx, 1, "", 1)
			if err != nil || len(page) != 1 || page[0].Inode != file.Inode {
				t.Errorf("concurrent page: %v %v", page, err)
				return
			}
		}
	}()
	wg.Wait()
}

func TestLoadRejectsMissingDentryAndOldSchema(t *testing.T) {
	for _, bad := range []string{"dentry", "version"} {
		t.Run(bad, func(t *testing.T) {
			engine := directoryEngine(t, "memory")
			ctx := context.Background()
			ns, err := OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			entry, err := ns.Create(ctx, 1, "file", KindFile, 0644, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := engine.Update(ctx, func(tx Tx) error {
				if bad == "dentry" {
					return tx.Delete([]byte(dentriesBucket), dentryKey(1, entry.Name))
				}
				version := make([]byte, 8)
				binary.BigEndian.PutUint64(version, CurrentVersion-1)
				return tx.Put([]byte(stateBucket), []byte(stateVersion), version)
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenNamespace(ctx, engine); err == nil {
				t.Fatal("opened incompatible/corrupt index")
			}
		})
	}
}
