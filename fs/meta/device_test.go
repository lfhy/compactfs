package meta

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	fsformat "github.com/lfhy/compactfs/fs/format"
)

func TestDevicesPersistHistoryBackupAndMigration(t *testing.T) {
	ctx := context.Background()
	for _, engineKind := range []string{EngineBolt, EnginePebble} {
		t.Run(engineKind, func(t *testing.T) {
			options := hardlinkMetadataOptions(t, engineKind)
			engine, ns := openHardlinkMetadata(t, options)
			format, err := fsformat.New(4096)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := EnsureFormat(ctx, engine, format); err != nil {
				t.Fatal(err)
			}
			var versions []HistoryVersion
			for _, spec := range []struct {
				name string
				kind Kind
				rdev uint32
			}{{"null", KindCharDevice, 0x103}, {"block", KindBlockDevice, 0xffffffff}} {
				e, err := ns.CreateDevice(ctx, 1, spec.name, spec.kind, 0600, 123, 456, spec.rdev)
				if err != nil {
					t.Fatal(err)
				}
				atime, mtime := time.Unix(0, 0).UTC(), time.Unix(-123, 456).UTC()
				e, err = ns.UpdateAttributes(ctx, e.Inode, AttributeUpdate{AccessTime: &atime, ModTime: &mtime})
				if err != nil || e.Rdev != spec.rdev || e.Size != 0 || len(e.Chunks) != 0 {
					t.Fatal(e, err)
				}
				v, err := ns.Store().RecordHistory(ctx, []HistoryVersion{{Operation: "unlink", Path: "/" + spec.name, Entry: e}}, HistoryRetention{})
				if err != nil {
					t.Fatal(err)
				}
				versions = append(versions, v...)
				if _, err := ns.Link(ctx, e.Inode, 1, spec.name+"-alias"); err != nil {
					t.Fatal(err)
				}
				restored, _, err := ns.RestoreEntry(ctx, e, 1, spec.name+"-restored", false)
				if err != nil || restored.Rdev != e.Rdev || restored.Kind != e.Kind || !restored.AccessTime.Equal(atime) || !restored.ModTime.Equal(mtime) {
					t.Fatal(restored, err)
				}
			}
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			want := ns.Snapshot()
			reopened, err := OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, reopened.Snapshot(), want)
			objects := backend.NewMemory()
			backup, err := (BackupStore{Backend: objects, VolumeID: ns.VolumeID(), TempDir: t.TempDir()}).Create(ctx, engine.(Snapshotter))
			if err != nil {
				t.Fatal(err)
			}
			other := EnginePebble
			if engineKind == EnginePebble {
				other = EngineBolt
			}
			destination := hardlinkMetadataOptions(t, other)
			if _, err := RestoreBackup(ctx, objects, backup, destination); err != nil {
				t.Fatal(err)
			}
			_, copy := openHardlinkMetadata(t, destination)
			assertHardlinkSnapshot(t, copy.Snapshot(), want)
			for _, version := range versions {
				got, err := copy.Store().HistoryVersion(ctx, version.ID)
				if err != nil || got.Entry.Rdev != version.Entry.Rdev || got.Entry.Kind != version.Entry.Kind || !got.Entry.ModTime.Equal(version.Entry.ModTime) {
					t.Fatal(got, err)
				}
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

func TestDeviceValidationAndImmutableNumber(t *testing.T) {
	ctx := context.Background()
	ns, err := OpenNamespace(ctx, NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []Kind{KindDirectory, KindFile, KindSocket, KindFIFO, KindSymlink, 255} {
		if _, err := ns.CreateDevice(ctx, 1, "invalid", kind, 0600, 0, 0, 0x103); !errors.Is(err, ErrInvalidEntry) {
			t.Fatal(kind, err)
		}
	}
	device, err := ns.CreateDevice(ctx, 1, "device", KindCharDevice, 0600, 0, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	before := ns.Snapshot()
	if _, err := ns.Modify(ctx, device.Inode, func(e *Entry) error { e.Rdev = 1; return nil }); !errors.Is(err, ErrInvalidEntry) {
		t.Fatal(err)
	}
	assertHardlinkSnapshot(t, ns.Snapshot(), before)
	for _, change := range []func(*Entry){func(e *Entry) { e.Size = 1 }, func(e *Entry) { e.Chunks = []chunk.Ref{{Hash: "unexpected"}} }, func(e *Entry) { e.SymlinkTarget = "target" }, func(e *Entry) { e.Kind = KindFile; e.Rdev = 1 }} {
		e := device
		change(&e)
		if _, err := encodeEntry(e); !errors.Is(err, ErrInvalidEntry) {
			t.Fatal(e, err)
		}
	}
	encoded, err := encodeEntry(device)
	if err != nil {
		t.Fatal(err)
	}
	// The three final zero fields are rdev, chunk count and xattr count. Reject overflow
	// before narrowing the wire value to uint32.
	corrupt := append([]byte(nil), encoded[:len(encoded)-3]...)
	corrupt = appendUvarint(corrupt, 1<<32)
	corrupt = appendUvarint(corrupt, 0)
	corrupt = appendUvarint(corrupt, 0)
	if _, err := decodeEntry(corrupt); !errors.Is(err, ErrInvalidEntry) {
		t.Fatal(err)
	}
	v := HistoryVersion{ID: 1, Time: time.Now().UTC(), Operation: "checkpoint", Path: "/device", Entry: device}
	v.Entry.Size = 1
	if _, err := v.MarshalBinary(); err == nil {
		t.Fatal("device history accepted file data")
	}
}

func TestDeviceRetainedOrphansAndDetachedParent(t *testing.T) {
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
	if _, err := ns.CreateDevice(ctx, dir.Inode, "forbidden", KindCharDevice, 0600, 0, 0, 0x103); !errors.Is(err, ErrNotFound) {
		t.Fatal("device published under detached parent", err)
	}
	assertHardlinkSnapshot(t, ns.Snapshot(), before)
	device, err := ns.CreateDevice(ctx, 1, "device", KindBlockDevice, 0600, 0, 0, 0x77b)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ns.UnlinkRetained(ctx, 1, "device", UnlinkAny); err != nil {
		t.Fatal(err)
	}
	if err := ns.Snapshot().Validate(); err != nil {
		t.Fatal(err)
	}
	reloaded, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reloaded.Get(device.Inode)
	if err != nil || got.Rdev != device.Rdev || got.Nlink != 0 || got.Kind != KindBlockDevice {
		t.Fatal(got, err)
	}
	if _, err := reloaded.ReapOrphan(ctx, device.Inode); err != nil {
		t.Fatal(err)
	}
	if _, err := reloaded.Get(device.Inode); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}
