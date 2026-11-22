package core

import (
	"bytes"
	"context"
	"errors"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestVersionedRenamePublishesOnlyObservedTarget(t *testing.T) {
	for _, staged := range []bool{false, true} {
		name := "direct"
		if staged {
			name = "staged"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			storage := fileFixture(t, staged)
			target, err := storage.CreateFile(ctx, 1, "target", 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := target.WriteAt(ctx, []byte("old!"), 0); err != nil {
				t.Fatal(err)
			}
			if err := target.Sync(ctx, true); err != nil {
				t.Fatal(err)
			}
			if err := target.Close(ctx); err != nil {
				t.Fatal(err)
			}
			targetEntry, err := storage.Lookup(ctx, 1, "target")
			if err != nil {
				t.Fatal(err)
			}
			observed, err := storage.EntryVersion(ctx, 1, "target")
			if err != nil || observed.Inode != targetEntry.Inode {
				t.Fatalf("initial version: %+v err=%v", observed, err)
			}

			source, err := storage.CreateFile(ctx, 1, "source", 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := source.WriteAt(ctx, []byte("new!"), 0); err != nil {
				t.Fatal(err)
			}
			if err := source.Sync(ctx, true); err != nil {
				t.Fatal(err)
			}
			sourceInode := source.Inode()
			if err := source.Close(ctx); err != nil {
				t.Fatal(err)
			}
			sourceVersion, err := storage.EntryVersion(ctx, 1, "source")
			if err != nil || sourceVersion.Inode != sourceInode {
				t.Fatalf("source version: %+v err=%v", sourceVersion, err)
			}

			if err := storage.SetXattr(ctx, targetEntry.Inode, "user.concurrent", []byte("winner"), meta.XattrCreate); err != nil {
				t.Fatal(err)
			}
			err = storage.RenameEntryCAS(ctx, 1, "source", 1, "target", sourceVersion, observed)
			if !errors.Is(err, meta.ErrVersionConflict) || !errors.Is(err, syscall.ESTALE) {
				t.Fatalf("stale publish: %v", err)
			}
			if entry, err := storage.Lookup(ctx, 1, "target"); err != nil || entry.Inode != targetEntry.Inode {
				t.Fatalf("stale CAS replaced target: %+v err=%v", entry, err)
			}
			if entry, err := storage.Lookup(ctx, 1, "source"); err != nil || entry.Inode != sourceInode {
				t.Fatalf("stale CAS moved source: %+v err=%v", entry, err)
			}

			current, err := storage.EntryVersion(ctx, 1, "target")
			if err != nil {
				t.Fatal(err)
			}
			if err := storage.RenameEntryCAS(ctx, 1, "source", 1, "target", sourceVersion, current); err != nil {
				t.Fatal(err)
			}
			if _, err := storage.Lookup(ctx, 1, "source"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("successful publish left source: %v", err)
			}
			entry, err := storage.Lookup(ctx, 1, "target")
			if err != nil || entry.Inode != sourceInode {
				t.Fatalf("published target: %+v err=%v", entry, err)
			}
			file, err := storage.OpenFile(ctx, 1, "target")
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close(ctx)
			got := make([]byte, 4)
			if n, err := file.ReadAt(ctx, got, 0); err != nil || n != 4 || !bytes.Equal(got, []byte("new!")) {
				t.Fatalf("published bytes: %q n=%d err=%v", got, n, err)
			}
		})
	}
}

func TestVersionedSameInodeRenameChecksHistoryBoundary(t *testing.T) {
	ctx := context.Background()
	storage := newHistoryFixture(t, false)
	file, err := storage.CreateFile(ctx, 1, "file", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("body"), 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if _, err := storage.Link(ctx, file.Inode(), 1, "alias"); err != nil {
		t.Fatal(err)
	}
	observed, err := storage.EntryVersion(ctx, 1, "file")
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.SetXattr(ctx, file.Inode(), "user.changed", []byte("yes"), meta.XattrCreate); err != nil {
		t.Fatal(err)
	}
	aliasCurrent, err := storage.EntryVersion(ctx, 1, "alias")
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.RenameEntryCAS(ctx, 1, "alias", 1, "file", aliasCurrent, observed); !errors.Is(err, meta.ErrVersionConflict) {
		t.Fatalf("stale same-inode CAS: %v", err)
	}
	for _, name := range []string{"alias", "file"} {
		if entry, err := storage.Lookup(ctx, 1, name); err != nil || entry.Inode != file.Inode() {
			t.Fatalf("stale no-op moved %q: %+v err=%v", name, entry, err)
		}
	}
	current, err := storage.EntryVersion(ctx, 1, "file")
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.RenameEntryCAS(ctx, 1, "alias", 1, "file", aliasCurrent, current); err != nil {
		t.Fatalf("current same-inode CAS: %v", err)
	}
	for _, name := range []string{"alias", "file"} {
		if entry, err := storage.Lookup(ctx, 1, name); err != nil || entry.Inode != file.Inode() {
			t.Fatalf("successful no-op lost %q: %+v err=%v", name, entry, err)
		}
	}
}
