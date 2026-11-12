package meta

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
)

func TestEngineMigrationExportAndBackupBothDirections(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	e, ns, source := backupFixture(t)
	file, err := ns.Create(ctx, 1, "file", KindFile, 0600, 12, 34)
	if err != nil {
		t.Fatal(err)
	}
	if err := ns.SetXattr(ctx, file.Inode, "user.\xff/name", []byte{0, 0xff}, 0); err != nil {
		t.Fatal(err)
	}
	data := []byte("payload")
	ref := chunk.Ref{Hash: chunk.Hash(data), Codec: "raw", RawSize: int64(len(data)), StoredSize: int64(len(data))}
	file.Size, file.Chunks = int64(len(data)), []chunk.Ref{ref}
	if err := ns.Update(ctx, file); err != nil {
		t.Fatal(err)
	}
	if err := e.Update(ctx, func(tx Tx) error { return tx.Put([]byte("extension"), []byte("private"), []byte("preserved")) }); err != nil {
		t.Fatal(err)
	}
	wanted := ns.Snapshot()
	wantedID := ns.VolumeID()
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{EnginePebble, EngineNative, EngineBolt} {
		target := filepath.Join(root, kind)
		info, err := Migrate(ctx, Options{Path: source}, Options{Path: target + string(os.PathSeparator), Engine: kind})
		if err != nil {
			t.Fatal("migrate", kind, err)
		}
		if info.VolumeID != wantedID {
			t.Fatal("migration changed volume ID")
		}
		// Compact via auto detection, then reopen and verify the complete
		// namespace, opaque xattrs and unknown extension bucket below.
		previousCompact, err := CompactMetadata(ctx, Options{Path: target})
		if err != nil {
			t.Fatal("compact", kind, err)
		}
		if previousCompact != "" {
			if _, err := os.Stat(previousCompact); err != nil {
				t.Fatal("compaction discarded the previous database", kind, err)
			}
		}
		next, err := Open(Options{Path: target})
		if err != nil {
			t.Fatal(err)
		}
		ns, err := OpenNamespace(ctx, next)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(wanted, ns.Snapshot()) || ns.VolumeID() != wantedID {
			t.Fatal("migration changed namespace, chunks or stable inode")
		}
		if err := next.View(ctx, func(tx ReadTx) error {
			v, err := tx.Get([]byte("extension"), []byte("private"))
			if err != nil || string(v) != "preserved" {
				t.Fatal("extension bucket lost", string(v), err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		image := filepath.Join(root, kind+"-image.db")
		if _, err := Export(ctx, next.(Snapshotter), image); err != nil {
			t.Fatal(err)
		}
		if _, err := Export(ctx, next.(Snapshotter), image); err == nil {
			t.Fatal("export overwrote an image")
		}
		objects := backend.NewMemory()
		key, _ := chunk.Key(ref.Hash)
		if err := objects.Put(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
			t.Fatal(err)
		}
		backup, err := (BackupStore{Backend: objects, VolumeID: wantedID}).Create(ctx, next.(Snapshotter))
		if err != nil {
			t.Fatal("backup", err)
		}
		if err := next.Close(); err != nil {
			t.Fatal(err)
		}
		previous, err := RestoreBackup(ctx, objects, backup, Options{Path: target})
		if err != nil || previous == "" {
			t.Fatal("replace native database from common backup", previous, err)
		}
		if _, err := os.Stat(previous); err != nil {
			t.Fatal("previous database lost", err)
		}
		restored, err := Open(Options{Path: target})
		if err != nil {
			t.Fatal(err)
		}
		restoredNS, err := OpenNamespace(ctx, restored)
		if err != nil {
			t.Fatal(err)
		}
		state := restoredNS.Snapshot()
		if !reflect.DeepEqual(wanted, state) {
			t.Fatal("restored state", err)
		}
		if err := restored.Close(); err != nil {
			t.Fatal(err)
		}
		if err := Import(ctx, image, Options{Path: target, Engine: kind}); err == nil {
			t.Fatal("import overwrote native database")
		}
		source = target
	}
}

func TestMigrationFailuresNeverPublishOrTouchSource(t *testing.T) {
	ctx := context.Background()
	e, ns, source := backupFixture(t)
	entry, err := ns.Create(ctx, 1, "dirty", KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	entry.Size = 4
	entry.Chunks = []chunk.Ref{{Hash: chunk.Hash([]byte("data")), Codec: chunk.StagedCodec, RawSize: 4, StoredSize: 4}}
	if err := ns.Update(ctx, entry); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "pebble")
	if _, err := Migrate(ctx, Options{Path: source}, Options{Path: destination, Engine: EnginePebble}); err == nil {
		t.Fatal("migration published local raw-cache dependencies")
	}
	if _, err := os.Stat(destination); !os.IsNotExist(err) {
		t.Fatal("failed migration left destination", err)
	}
	if err := ValidateTransferPaths("/tmp/source", "/tmp/source/child"); err == nil {
		t.Fatal("nested target accepted")
	}
	if err := ValidateTransferPaths("/", "/tmp/child"); err == nil {
		t.Fatal("filesystem root containment accepted")
	}
	parent := t.TempDir()
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(parent, alias); err != nil {
		t.Fatal(err)
	}
	if err := ValidateTransferPaths(parent, filepath.Join(alias, "child")); err == nil {
		t.Fatal("symlink parent hid a nested target")
	}
	if _, err := Migrate(ctx, Options{Path: source}, Options{Path: source}); err == nil {
		t.Fatal("migration into itself accepted")
	}
	corrupt := filepath.Join(t.TempDir(), "bad.db")
	if err := os.WriteFile(corrupt, []byte("not a database"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := Import(ctx, corrupt, Options{Path: destination, Engine: EnginePebble}); err == nil {
		t.Fatal("corrupt image imported")
	}
	if _, err := os.Stat(destination); !os.IsNotExist(err) {
		t.Fatal("corrupt import published a target")
	}
}

func TestRestoreVerificationLeavesNativeTargetUntouched(t *testing.T) {
	ctx := context.Background()
	e, ns, _ := backupFixture(t)
	entry, err := ns.Create(ctx, 1, "required", KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	entry.Size = 4
	entry.Chunks = []chunk.Ref{{Hash: chunk.Hash([]byte("data")), Codec: "raw", RawSize: 4, StoredSize: 4}}
	if err := ns.Update(ctx, entry); err != nil {
		t.Fatal(err)
	}
	image := filepath.Join(t.TempDir(), "image.db")
	if _, err := Export(ctx, e, image); err != nil {
		t.Fatal(err)
	}
	objects := backend.NewMemory() // Required data object is deliberately absent.
	info, err := (BackupStore{Backend: objects, VolumeID: ns.VolumeID()}).Create(ctx, e)
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{EngineBolt, EnginePebble, EngineNative} {
		t.Run(kind, func(t *testing.T) {
			target := Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: kind, CacheBytes: 8 << 20}
			if err := Import(ctx, image, target); err != nil {
				t.Fatal(err)
			}
			tampered := info
			tampered.SHA256 = "0000000000000000000000000000000000000000000000000000000000000000"
			for _, invalid := range []BackupInfo{tampered, info} {
				if _, err := RestoreBackup(ctx, objects, invalid, target); err == nil {
					t.Fatal("unverified backup replaced target")
				}
				reopened, err := Open(target)
				if err != nil {
					t.Fatal(err)
				}
				namespace, err := OpenNamespace(ctx, reopened)
				if err != nil {
					t.Fatal(err)
				}
				got, err := namespace.Lookup(1, "required")
				if err != nil || got.Inode != entry.Inode || len(got.Chunks) != 1 || got.Chunks[0] != entry.Chunks[0] || namespace.VolumeID() != ns.VolumeID() {
					t.Fatal("failed restore modified native DB", got, err)
				}
				if err := reopened.Close(); err != nil {
					t.Fatal(err)
				}
			}
			previous, err := filepath.Glob(target.Path + ".pre-rebuild-*")
			if err != nil || len(previous) != 0 {
				t.Fatal("failed verification installed a new database", previous, err)
			}
		})
	}
}
