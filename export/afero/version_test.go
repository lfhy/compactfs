package afero_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/codec"
	compactafero "github.com/lfhy/compactfs/export/afero"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	afero "github.com/spf13/afero"
)

func writeSyncedFile(t *testing.T, fs afero.Fs, name, data string, mode os.FileMode) {
	t.Helper()
	if err := afero.WriteFile(fs, name, []byte(data), mode); err != nil {
		t.Fatal(err)
	}
	file, err := fs.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

type moveOnGetAttr struct {
	*core.FileSystem
	inode   uint64
	once    sync.Once
	trigger func()
}

func (m *moveOnGetAttr) GetAttr(ctx context.Context, inode uint64) (meta.Entry, error) {
	if inode == m.inode {
		m.once.Do(m.trigger)
	}
	return m.FileSystem.GetAttr(ctx, inode)
}

func TestAferoRenameCASRejectsAncestorMovedDuringResolution(t *testing.T) {
	x := openFixture(t, t.TempDir(), false, codec.Raw{}, 0, compactafero.Options{SyncBackend: true})
	if err := x.fs.Mkdir("/pub", 0o755); err != nil {
		t.Fatal(err)
	}
	writeSyncedFile(t, x.fs, "/pub/source", "new!", 0o644)
	writeSyncedFile(t, x.fs, "/pub/target", "old!", 0o644)
	source, err := x.fs.EntryVersion("/pub/source")
	if err != nil {
		t.Fatal(err)
	}
	target, err := x.fs.EntryVersion("/pub/target")
	if err != nil {
		t.Fatal(err)
	}
	pubEntry, err := x.storage.Lookup(context.Background(), 1, "pub")
	if err != nil {
		t.Fatal(err)
	}
	wrapped := &moveOnGetAttr{FileSystem: x.storage, inode: pubEntry.Inode}
	wrapped.trigger = func() {
		if err := x.storage.RenameEntry(context.Background(), 1, "pub", 1, "oldpub"); err != nil {
			t.Errorf("move ancestor: %v", err)
		}
	}
	view, err := compactafero.New(wrapped, compactafero.Options{SyncBackend: true})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	err = view.RenameCAS("/pub/source", "/pub/target", source, target)
	if !errors.Is(err, meta.ErrVersionConflict) || !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("moved ancestor CAS: %v", err)
	}
	if got, err := afero.ReadFile(x.fs, "/oldpub/source"); err != nil || string(got) != "new!" {
		t.Fatalf("moved ancestor source: %q err=%v", got, err)
	}
	if got, err := afero.ReadFile(x.fs, "/oldpub/target"); err != nil || string(got) != "old!" {
		t.Fatalf("moved ancestor target: %q err=%v", got, err)
	}
}

func TestAferoPathCASCommitsNestedAncestry(t *testing.T) {
	x := openFixture(t, t.TempDir(), false, codec.Raw{}, 0, compactafero.Options{SyncBackend: true})
	if err := x.fs.Mkdir("/outer", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := x.fs.Mkdir("/outer/inner", 0o755); err != nil {
		t.Fatal(err)
	}
	writeSyncedFile(t, x.fs, "/outer/inner/source", "new!", 0o644)
	writeSyncedFile(t, x.fs, "/outer/inner/target", "old!", 0o644)
	source, err := x.fs.EntryVersion("/outer/inner/source")
	if err != nil {
		t.Fatal(err)
	}
	target, err := x.fs.EntryVersion("/outer/inner/target")
	if err != nil {
		t.Fatal(err)
	}
	if err := x.fs.RenameCAS("/outer/inner/source", "/outer/inner/target", source, target); err != nil {
		t.Fatalf("nested path CAS: %v", err)
	}
	if got, err := afero.ReadFile(x.fs, "/outer/inner/target"); err != nil || string(got) != "new!" {
		t.Fatalf("nested path target: %q err=%v", got, err)
	}
	if _, err := x.fs.Stat("/outer/inner/source"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("nested path CAS left source: %v", err)
	}
	current, err := x.fs.EntryVersion("/outer/inner/target")
	if err != nil {
		t.Fatal(err)
	}
	if err := x.fs.RemoveCAS("/outer/inner/target", current); err != nil {
		t.Fatalf("nested path remove CAS: %v", err)
	}
	if _, err := x.fs.Stat("/outer/inner/target"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("nested path remove CAS left target: %v", err)
	}
}

func TestAferoVersionedPublishAndRemove(t *testing.T) {
	for _, staged := range []bool{false, true} {
		name := "direct"
		if staged {
			name = "staged"
		}
		t.Run(name, func(t *testing.T) {
			x := openFixture(t, t.TempDir(), staged, codec.Raw{}, 0, compactafero.Options{SyncBackend: true})
			writeSyncedFile(t, x.fs, "/target", "old!", 0o644)
			target, err := x.fs.EntryVersion("/target")
			if err != nil {
				t.Fatal(err)
			}
			writeSyncedFile(t, x.fs, "/source", "new!", 0o644)
			source, err := x.fs.EntryVersion("/source")
			if err != nil {
				t.Fatal(err)
			}

			if err := x.fs.Chmod("/target", 0o600); err != nil {
				t.Fatal(err)
			}
			if err := x.fs.RenameCAS("/source", "/target", source, target); !errors.Is(err, meta.ErrVersionConflict) || !errors.Is(err, syscall.ESTALE) {
				t.Fatalf("stale publish: %v", err)
			}
			if got, err := afero.ReadFile(x.fs, "/target"); err != nil || string(got) != "old!" {
				t.Fatalf("stale publish changed target: %q err=%v", got, err)
			}
			if got, err := afero.ReadFile(x.fs, "/source"); err != nil || string(got) != "new!" {
				t.Fatalf("stale publish moved source: %q err=%v", got, err)
			}

			current, err := x.fs.EntryVersion("/target")
			if err != nil {
				t.Fatal(err)
			}
			if err := x.fs.RenameCAS("/source", "/target", source, current); err != nil {
				t.Fatal(err)
			}
			if _, err := x.fs.Stat("/source"); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("publish left source: %v", err)
			}
			if got, err := afero.ReadFile(x.fs, "/target"); err != nil || string(got) != "new!" {
				t.Fatalf("published target: %q err=%v", got, err)
			}

			// A source path replaced by a new inode after observation must not
			// be published even when the destination is absent and matches.
			writeSyncedFile(t, x.fs, "/replacement", "safe", 0o644)
			replacement, err := x.fs.EntryVersion("/replacement")
			if err != nil {
				t.Fatal(err)
			}
			if err := x.fs.Remove("/replacement"); err != nil {
				t.Fatal(err)
			}
			writeSyncedFile(t, x.fs, "/replacement", "evil", 0o644)
			if err := x.fs.RenameCAS("/replacement", "/absent", replacement, meta.EntryVersion{}); !errors.Is(err, meta.ErrVersionConflict) {
				t.Fatalf("stale source publish: %v", err)
			}
			if got, err := afero.ReadFile(x.fs, "/replacement"); err != nil || string(got) != "evil" {
				t.Fatalf("stale source moved: %q err=%v", got, err)
			}

			victim, err := x.fs.EntryVersion("/replacement")
			if err != nil {
				t.Fatal(err)
			}
			if err := x.fs.Chmod("/replacement", 0o640); err != nil {
				t.Fatal(err)
			}
			if err := x.fs.RemoveCAS("/replacement", victim); !errors.Is(err, meta.ErrVersionConflict) {
				t.Fatalf("stale remove: %v", err)
			}
			current, err = x.fs.EntryVersion("/replacement")
			if err != nil {
				t.Fatal(err)
			}
			if err := x.fs.RemoveCAS("/replacement", current); err != nil {
				t.Fatal(err)
			}
			if _, err := x.fs.Stat("/replacement"); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("current remove left target: %v", err)
			}

			// A vanished observed name is a CAS conflict, not an unconditional
			// create/remove request. Both entry points preserve the typed cause.
			writeSyncedFile(t, x.fs, "/vanished", "gone", 0o644)
			vanished, err := x.fs.EntryVersion("/vanished")
			if err != nil {
				t.Fatal(err)
			}
			if err := x.fs.Remove("/vanished"); err != nil {
				t.Fatal(err)
			}
			if err := x.fs.RenameCAS("/vanished", "/new", vanished, meta.EntryVersion{}); !errors.Is(err, meta.ErrVersionConflict) || !errors.Is(err, syscall.ESTALE) {
				t.Fatalf("vanished source publish: %v", err)
			}
			if err := x.fs.RemoveCAS("/vanished", vanished); !errors.Is(err, meta.ErrVersionConflict) || !errors.Is(err, syscall.ESTALE) {
				t.Fatalf("vanished remove target: %v", err)
			}
			if _, err := x.fs.Stat("/new"); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("vanished CAS created destination: %v", err)
			}
		})
	}
}
