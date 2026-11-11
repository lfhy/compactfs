package meta

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	fsformat "github.com/lfhy/compactfs/fs/format"
)

func TestSpecialInodesPersistAndBackup(t *testing.T) {
	ctx := context.Background()
	for _, engineKind := range []string{EngineBolt, EnginePebble} {
		t.Run(engineKind, func(t *testing.T) {
			options := Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engineKind}
			engine, err := Open(options)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if engine != nil {
					_ = engine.Close()
				}
			}()
			ns, err := OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			format, err := fsformat.New(4096)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := EnsureFormat(ctx, engine, format); err != nil {
				t.Fatal(err)
			}
			dir, err := ns.Create(ctx, 1, "runtime", KindDirectory, 0750, 12, 34)
			if err != nil {
				t.Fatal(err)
			}
			want := make(map[string]Entry)
			for name, kind := range map[string]Kind{"socket": KindSocket, "fifo": KindFIFO} {
				entry, err := ns.Create(ctx, dir.Inode, name, kind, 0140660, 12, 34)
				if err != nil {
					t.Fatal(err)
				}
				if entry.Mode != 0660 {
					t.Fatalf("mode includes file type: %#o", entry.Mode)
				}
				entry, err = ns.Modify(ctx, entry.Inode, func(e *Entry) error {
					e.Mode, e.UID, e.GID, e.ModTime = 0604, 1001, 1002, time.Unix(1700000000, 123456).UTC()
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				want[name] = entry
			}
			if err := ns.Rename(ctx, want["socket"].Inode, dir.Inode, "renamed"); err != nil {
				t.Fatal(err)
			}
			target, err := ns.Create(ctx, dir.Inode, "replacement", KindFile, 0600, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			removed, err := ns.RenameReplace(ctx, want["socket"].Inode, dir.Inode, "replacement")
			if err != nil || removed.Inode != target.Inode {
				t.Fatalf("rename socket over regular file: %+v %v", removed, err)
			}
			socket := want["socket"]
			delete(want, "socket")
			socket.Name = "replacement"
			want[socket.Name] = socket
			volumeID := ns.VolumeID()
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			engine, err = Open(options)
			if err != nil {
				t.Fatal(err)
			}
			ns, err = OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			check := func(ns *Namespace) {
				t.Helper()
				if ns.VolumeID() != volumeID {
					t.Fatal("volume identity changed")
				}
				page, err := ns.ReadDirPage(ctx, dir.Inode, "", 10)
				if err != nil || len(page) != len(want) {
					t.Fatalf("directory page: %+v %v", page, err)
				}
				for name, expected := range want {
					got, err := ns.Lookup(dir.Inode, name)
					if err != nil || got.Inode != expected.Inode || got.Kind != expected.Kind || got.Mode != expected.Mode || got.UID != expected.UID || got.GID != expected.GID || !got.ModTime.Equal(expected.ModTime) || got.Size != 0 || len(got.Chunks) != 0 {
						t.Fatalf("special inode %s: got %+v error=%v want %+v", name, got, err, expected)
					}
				}
			}
			check(ns)
			objects := backend.NewMemory()
			info, err := (BackupStore{Backend: objects, VolumeID: volumeID}).Create(ctx, engine.(Snapshotter))
			if err != nil {
				t.Fatal(err)
			}
			targetKind := EnginePebble
			if engineKind == EnginePebble {
				targetKind = EngineBolt
			}
			restoredOptions := Options{Path: filepath.Join(t.TempDir(), "restored"), Engine: targetKind}
			if _, err := RestoreBackup(ctx, objects, info, restoredOptions); err != nil {
				t.Fatal(err)
			}
			restored, err := Open(restoredOptions)
			if err != nil {
				t.Fatal(err)
			}
			defer restored.Close()
			restoredNamespace, err := OpenNamespace(ctx, restored)
			if err != nil {
				t.Fatal(err)
			}
			check(restoredNamespace)
			for _, entry := range want {
				if err := restoredNamespace.Remove(ctx, entry.Inode); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestSpecialInodesRejectDataAndKindMutation(t *testing.T) {
	ctx := context.Background()
	ns, err := OpenNamespace(ctx, NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []Kind{KindSocket, KindFIFO} {
		t.Run(fmt.Sprint(kind), func(t *testing.T) {
			entry, err := ns.Create(ctx, 1, fmt.Sprint(kind), kind, 0600, 12, 34)
			if err != nil {
				t.Fatal(err)
			}
			for name, corrupt := range map[string]func(*Entry){
				"size": func(e *Entry) { e.Size = 1 }, "negative-size": func(e *Entry) { e.Size = -1 },
				"chunks": func(e *Entry) { e.Chunks = []chunk.Ref{{}} },
				"mode":   func(e *Entry) { e.Mode = 0140600 },
			} {
				t.Run(name, func(t *testing.T) {
					bad := entry
					corrupt(&bad)
					if err := ns.Update(ctx, bad); !errors.Is(err, ErrInvalidEntry) {
						t.Fatalf("invalid Update: %v", err)
					}
					if _, err := ns.Modify(ctx, entry.Inode, func(e *Entry) error { corrupt(e); return nil }); !errors.Is(err, ErrInvalidEntry) {
						t.Fatalf("invalid Modify: %v", err)
					}
					if err := ns.Store().Apply(ctx, []Entry{bad}, nil, 0); !errors.Is(err, ErrInvalidEntry) {
						t.Fatalf("invalid Apply: %v", err)
					}
					snapshot := ns.Snapshot()
					snapshot.Entries[entry.Inode] = bad
					if err := ns.Store().Save(ctx, snapshot); !errors.Is(err, ErrInvalidEntry) {
						t.Fatalf("invalid snapshot: %v", err)
					}
					if _, _, err := ns.RestoreEntry(ctx, bad, 1, "invalid-restoration", false); !errors.Is(err, ErrInvalidEntry) {
						t.Fatalf("invalid restore: %v", err)
					}
				})
			}
			if _, err := ns.Modify(ctx, entry.Inode, func(e *Entry) error { e.Kind = KindFile; return nil }); !errors.Is(err, ErrInvalidEntry) {
				t.Fatalf("inode kind changed: %v", err)
			}
			if _, err := ns.UpdateFileChunk(ctx, entry.Inode, FileChunkUpdate{Index: -1}); err == nil {
				t.Fatal("special inode accepted a file update")
			}
			got, err := ns.Get(entry.Inode)
			if err != nil || got.Kind != kind || got.Size != 0 || len(got.Chunks) != 0 || got.Mode != 0600 {
				t.Fatalf("rejected changes affected inode: %+v %v", got, err)
			}
		})
	}
	for _, kind := range []Kind{0, 5, 255} {
		if _, err := ns.Create(ctx, 1, "unknown", kind, 0600, 0, 0); !errors.Is(err, ErrInvalidEntry) {
			t.Fatalf("unknown kind %d accepted: %v", kind, err)
		}
	}
}

func TestDecodeEntryRejectsTruncatedKind(t *testing.T) {
	encoded, err := encodeEntry(Entry{Inode: 2, Parent: 1, Name: "node", Kind: KindFile, Mode: 0600})
	if err != nil {
		t.Fatal(err)
	}
	_, inodeLength := binary.Uvarint(encoded)
	_, parentLength := binary.Uvarint(encoded[inodeLength:])
	start := inodeLength + parentLength
	_, kindLength := binary.Uvarint(encoded[start:])
	for _, kind := range []uint64{0, 5, 255, 257, 258, 259, 260} {
		data := append([]byte(nil), encoded[:start]...)
		data = appendUvarint(data, kind)
		data = append(data, encoded[start+kindLength:]...)
		if _, err := decodeEntry(data); !errors.Is(err, ErrInvalidEntry) {
			t.Fatalf("invalid encoded kind %d accepted: %v", kind, err)
		}
	}
}

func TestSpecialHistoryRejectsFileData(t *testing.T) {
	for _, kind := range []Kind{KindSocket, KindFIFO} {
		v := HistoryVersion{ID: 1, Time: time.Now().UTC(), Operation: "checkpoint", Path: "/node",
			Entry: Entry{Inode: 2, Parent: 1, Name: "node", Kind: kind, Mode: 0600}}
		data, err := v.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		var decoded HistoryVersion
		if err := decoded.UnmarshalBinary(data); err != nil || decoded.Entry.Kind != kind {
			t.Fatalf("special history roundtrip: %+v %v", decoded, err)
		}
		for _, corrupt := range []func(*HistoryVersion){
			func(v *HistoryVersion) { v.Entry.Size = 1 },
			func(v *HistoryVersion) { v.Entry.Chunks = []chunk.Ref{{}} },
			func(v *HistoryVersion) { v.Patches = []HistoryPatch{{Length: 1}} },
		} {
			bad := v
			corrupt(&bad)
			if _, err := bad.MarshalBinary(); err == nil {
				t.Fatalf("special inode %d history accepted data", kind)
			}
		}
	}
}
