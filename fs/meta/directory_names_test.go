package meta

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestDirectoryNamesKindsTopologyAndLoad(t *testing.T) {
	for _, engineKind := range []string{"memory", "bolt", "log", EnginePebble, EngineNative} {
		t.Run(engineKind, func(t *testing.T) {
			ctx := context.Background()
			engine := directoryEngine(t, engineKind)
			ns, err := OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			for _, kind := range []Kind{KindDirectory, KindFile, KindSocket, KindFIFO} {
				createHardlinkEntry(t, ns, 1, string([]byte{'n', byte(kind), 0xff}), kind)
			}
			link, err := ns.Symlink(ctx, 1, "symlink", "../\xfftarget", 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			for _, kind := range []Kind{KindCharDevice, KindBlockDevice} {
				if _, err := ns.CreateDevice(ctx, 1, string([]byte{'n', byte(kind), 0xff}), kind, 0o600, 0, 0, 0x100); err != nil {
					t.Fatal(err)
				}
			}
			fileName := string([]byte{'n', byte(KindFile), 0xff})
			dirName := string([]byte{'n', byte(KindDirectory), 0xff})
			file, err := ns.Lookup(1, fileName)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ns.Link(ctx, file.Inode, 1, "alias"); err != nil {
				t.Fatal(err)
			}
			assertDirectoryIndex(t, ns)
			// Exchange can replace a name with a different type, even a directory;
			// the index must move each inode's immutable kind with its name.
			if _, err := ns.RenameEntryFlags(ctx, 1, fileName, 1, dirName, RenameExchange); err != nil {
				t.Fatal(err)
			}
			assertDirectoryIndex(t, ns)
			socketName := string([]byte{'n', byte(KindSocket), 0xff})
			fifoName := string([]byte{'n', byte(KindFIFO), 0xff})
			if _, err := ns.RenameEntry(ctx, 1, fifoName, 1, socketName); err != nil {
				t.Fatal(err)
			}
			assertDirectoryIndex(t, ns)
			if _, _, err := ns.RestoreEntry(ctx, link, 1, socketName, true); err != nil {
				t.Fatal(err)
			}
			assertDirectoryIndex(t, ns)
			// Ordinary inode updates cannot invalidate the cached immutable kind.
			bad := file
			bad.Kind = KindSocket
			if err := ns.Update(ctx, bad); !errors.Is(err, ErrInvalidEntry) {
				t.Fatal("Update changed immutable type", err)
			}
			if _, err := ns.Modify(ctx, file.Inode, func(entry *Entry) error { entry.Kind = KindSocket; return nil }); !errors.Is(err, ErrInvalidEntry) {
				t.Fatal("Modify changed immutable type", err)
			}
			if _, err := ns.UnlinkRetained(ctx, 1, "alias", UnlinkAny); err != nil {
				t.Fatal(err)
			}
			if _, err := ns.UnlinkRetained(ctx, 1, dirName, UnlinkAny); err != nil {
				t.Fatal(err)
			}
			assertDirectoryIndex(t, ns)
			if _, err := ns.ReapOrphan(ctx, file.Inode); err != nil {
				t.Fatal(err)
			}
			assertDirectoryIndex(t, ns)
			image := ns.Snapshot()
			if err := ns.store.Save(ctx, image); err != nil {
				t.Fatal(err)
			}
			if err := ns.Load(ctx); err != nil {
				t.Fatal(err)
			}
			assertDirectoryIndex(t, ns)
			reopened, err := OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			assertDirectoryIndex(t, reopened)
		})
	}
}

func TestDirectoryNamesValidationOwnershipAndNoStorage(t *testing.T) {
	ctx := context.Background()
	engine := directoryEngine(t, "memory")
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	file := createHardlinkEntry(t, ns, 1, ".!\xff", KindFile)
	ns.store.Engine = directoryStorageForbidden{Engine: engine}
	want := []DirectoryItem{{Inode: file.Inode, Name: file.Name, Kind: KindFile}}
	page, err := ns.ReadDirNames(ctx, 1, "", MaxDirectoryPageSize)
	if err != nil || !reflect.DeepEqual(page, want) {
		t.Fatal(page, err)
	}
	page[0] = DirectoryItem{Inode: 9999, Name: "changed", Kind: KindDirectory}
	again, err := ns.ReadDirNames(ctx, 1, "", 1)
	if err != nil || !reflect.DeepEqual(again, want) {
		t.Fatal("caller changed directory index through result", again, err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		got, err := ns.ReadDirNames(ctx, 1, "", MaxDirectoryPageSize)
		if err != nil || len(got) != 1 {
			t.Fatal(got, err)
		}
	}); allocs != 1 {
		t.Fatal("nonempty compact page must only allocate the result slice", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		got, err := ns.ReadDirNames(ctx, 1, "\xff\xff", 256)
		if err != nil || len(got) != 0 {
			t.Fatal(got, err)
		}
	}); allocs != 0 {
		t.Fatal("EOF compact page allocated", allocs)
	}
	for _, limit := range []int{-1, 0, MaxDirectoryPageSize + 1} {
		if _, err := ns.ReadDirNames(ctx, 1, "", limit); err == nil {
			t.Fatal("invalid compact page limit accepted", limit)
		}
	}
	for _, test := range []struct {
		parent uint64
		err    error
	}{{999999, ErrNotFound}, {file.Inode, ErrNotDirectory}} {
		if _, err := ns.ReadDirNames(ctx, test.parent, "", 1); !errors.Is(err, test.err) {
			t.Fatal("wrong compact page parent error", test.parent, err)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := ns.ReadDirNames(canceled, 1, "", 1); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled compact page succeeded", err)
	}
}
