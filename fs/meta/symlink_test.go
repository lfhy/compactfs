package meta

import (
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	fsformat "github.com/lfhy/compactfs/fs/format"
)

func TestSymlinkPersistsThroughHistoryBackupAndMigration(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			options := hardlinkMetadataOptions(t, kind)
			engine, ns := openHardlinkMetadata(t, options)
			format, err := fsformat.New(4096)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := EnsureFormat(ctx, engine, format); err != nil {
				t.Fatal(err)
			}
			// Targets are bytes, not UTF-8 text, and can be dangling or absolute.
			target := "../missing/\xff\xfe"
			link, err := ns.Symlink(ctx, 1, "link", target, 123, 456)
			if err != nil || link.Kind != KindSymlink || link.Mode != 0777 || link.Size != int64(len(target)) || link.UID != 123 || link.GID != 456 || len(link.Chunks) != 0 {
				t.Fatal(link, err)
			}
			if got, err := ns.Readlink(link.Inode); err != nil || got != target {
				t.Fatal(got, err)
			}
			// Schema5 combines opaque targets with schema4's exact timestamps.
			atime, mtime := time.Unix(0, 0).UTC(), time.Unix(-123, 456).UTC()
			link, err = ns.UpdateAttributes(ctx, link.Inode, AttributeUpdate{AccessTime: &atime, ModTime: &mtime})
			if err != nil || !link.AccessTime.Equal(atime) || !link.ModTime.Equal(mtime) || link.ChangeTime.IsZero() {
				t.Fatal(link, err)
			}
			if _, err := ns.Link(ctx, link.Inode, 1, "alias"); err != nil {
				t.Fatal(err)
			}
			versions, err := ns.Store().RecordHistory(ctx, []HistoryVersion{{Operation: "unlink", Path: "/link", Entry: link}}, HistoryRetention{})
			if err != nil {
				t.Fatal(err)
			}
			if err := ns.Rename(ctx, link.Inode, 1, "moved"); err != nil {
				t.Fatal(err)
			}
			restored, _, err := ns.RestoreEntry(ctx, link, 1, "restored", false)
			if err != nil || restored.Inode == link.Inode || restored.SymlinkTarget != target || restored.Size != link.Size || !restored.AccessTime.Equal(atime) || !restored.ModTime.Equal(mtime) || restored.ChangeTime.Before(link.ChangeTime) {
				t.Fatal(restored, err)
			}
			want := ns.Snapshot()
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			reloaded, err := OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, reloaded.Snapshot(), want)
			objects := backend.NewMemory()
			backup, err := (BackupStore{Backend: objects, VolumeID: ns.VolumeID(), TempDir: t.TempDir()}).Create(ctx, engine.(Snapshotter))
			if err != nil {
				t.Fatal(err)
			}
			other := EnginePebble
			if kind == EnginePebble {
				other = EngineBolt
			}
			destination := hardlinkMetadataOptions(t, other)
			if _, err := RestoreBackup(ctx, objects, backup, destination); err != nil {
				t.Fatal(err)
			}
			_, copy := openHardlinkMetadata(t, destination)
			assertHardlinkSnapshot(t, copy.Snapshot(), want)
			version, err := copy.Store().HistoryVersion(ctx, versions[0].ID)
			if err != nil || version.Entry.SymlinkTarget != target || !version.Entry.AccessTime.Equal(atime) || !version.Entry.ModTime.Equal(mtime) || !version.Entry.ChangeTime.Equal(link.ChangeTime) {
				t.Fatal(version, err)
			}
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			migratedOptions := hardlinkMetadataOptions(t, other)
			if _, err := Migrate(ctx, options, migratedOptions); err != nil {
				t.Fatal(err)
			}
			_, migrated := openHardlinkMetadata(t, migratedOptions)
			assertHardlinkSnapshot(t, migrated.Snapshot(), want)
		})
	}
}

func TestSymlinkValidationAndImmutableTarget(t *testing.T) {
	ctx := context.Background()
	ns, err := OpenNamespace(ctx, NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		target string
		errno  syscall.Errno
	}{{"", syscall.ENOENT}, {"a\x00b", syscall.EINVAL}, {strings.Repeat("x", MaxSymlinkTarget+1), syscall.ENAMETOOLONG}} {
		before := ns.Snapshot()
		if _, err := ns.Symlink(ctx, 1, "invalid", test.target, 0, 0); !errors.Is(err, test.errno) {
			t.Fatal(test.errno, err)
		}
		assertHardlinkSnapshot(t, ns.Snapshot(), before)
	}
	link, err := ns.Symlink(ctx, 1, "max", strings.Repeat("x", MaxSymlinkTarget), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := encodeEntry(link)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := decodeEntry(encoded); err != nil || got.SymlinkTarget != link.SymlinkTarget {
		t.Fatal(got, err)
	}
	bad := []Entry{link, link, link, link}
	bad[0].Size++
	bad[1].Chunks = []chunk.Ref{{Hash: "unexpected"}}
	bad[2].SymlinkTarget = ""
	bad[3].Mode = 0600
	for _, entry := range bad {
		if _, err := encodeEntry(entry); err == nil {
			t.Fatal("accepted invalid symlink", entry)
		}
	}
	file := createHardlinkEntry(t, ns, 1, "file", KindFile)
	if _, err := ns.Readlink(file.Inode); !errors.Is(err, syscall.EINVAL) {
		t.Fatal(err)
	}
	file.SymlinkTarget = "unexpected"
	if err := ns.Update(ctx, file); err == nil {
		t.Fatal("regular file accepted symlink target")
	}
	before := ns.Snapshot()
	if _, err := ns.Modify(ctx, link.Inode, func(e *Entry) error {
		e.SymlinkTarget = "replacement"
		e.Size = int64(len(e.SymlinkTarget))
		return nil
	}); err == nil {
		t.Fatal("mutated an existing symlink target")
	}
	assertHardlinkSnapshot(t, ns.Snapshot(), before)
	if _, err := ns.Create(ctx, 1, "incomplete", KindSymlink, 0777, 0, 0); err == nil {
		t.Fatal("generic Create published targetless symlink")
	}
}

func TestSymlinkSchemaRejectsPreviousDevelopmentVolumes(t *testing.T) {
	for _, version := range []uint64{3, 4, 5} {
		engine := NewMemoryEngine()
		store, err := NewStore(context.Background(), engine)
		if err != nil {
			t.Fatal(err)
		}
		if err := engine.Update(context.Background(), func(tx Tx) error {
			var value [8]byte
			binary.BigEndian.PutUint64(value[:], version)
			return tx.Put([]byte(stateBucket), []byte(stateVersion), value[:])
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Load(context.Background()); err == nil {
			t.Fatal("accepted old metadata schema", version)
		}
	}
}

func TestSymlinkRetainedOrphansAndDetachedParent(t *testing.T) {
	ctx := context.Background()
	engine := NewMemoryEngine()
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	dir := createHardlinkEntry(t, ns, 1, "detached-dir", KindDirectory)
	if _, err := ns.UnlinkRetained(ctx, 1, dir.Name, UnlinkAny); err != nil {
		t.Fatal(err)
	}
	before := ns.Snapshot()
	if _, err := ns.Symlink(ctx, dir.Inode, "forbidden", "target", 0, 0); !errors.Is(err, ErrNotFound) {
		t.Fatal("symlink published under detached parent", err)
	}
	assertHardlinkSnapshot(t, ns.Snapshot(), before)
	link, err := ns.Symlink(ctx, 1, "link", "../opaque/\xff", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ns.UnlinkRetained(ctx, 1, "link", UnlinkAny); err != nil {
		t.Fatal(err)
	}
	if err := ns.Snapshot().Validate(); err != nil {
		t.Fatal(err)
	}
	reloaded, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := reloaded.Readlink(link.Inode); err != nil || got != link.SymlinkTarget {
		t.Fatal(got, err)
	}
	if _, err := reloaded.ReapOrphan(ctx, link.Inode); err != nil {
		t.Fatal(err)
	}
	if _, err := reloaded.Readlink(link.Inode); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}
