package meta

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
)

// BenchmarkHistoryRecord isolates manifest serialization/validation from SSD
// latency. SetBytes counts serialized bytes, not the referenced file's data.
func BenchmarkHistoryRecord(b *testing.B) {
	for _, windows := range []int{128, 1024} {
		b.Run(fmt.Sprint(windows), func(b *testing.B) {
			ref := chunk.Ref{Hash: chunk.Hash([]byte("history benchmark")), RawSize: 4 << 20, StoredSize: 4096, Codec: "gzip"}
			v := HistoryVersion{ID: 1, Time: time.Now().UTC(), Operation: "write", Path: "/file",
				Entry: Entry{Inode: 2, Parent: 1, Name: "file", Kind: KindFile, Size: int64(windows) * ref.RawSize, Chunks: make([]chunk.Ref, windows)}}
			for i := range v.Entry.Chunks {
				v.Entry.Chunks[i] = ref
			}
			for i := 0; i < 16; i++ {
				v.Patches = append(v.Patches, HistoryPatch{Offset: int64(i) << 18, Length: 1 << 18, Ref: ref})
			}
			encoded, err := v.MarshalBinary()
			if err != nil {
				b.Fatal(err)
			}
			b.Run("encode", func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(encoded)))
				for b.Loop() {
					if data, err := v.MarshalBinary(); err != nil || len(data) != len(encoded) {
						b.Fatal(len(data), err)
					}
				}
			})
			b.Run("decode", func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(encoded)))
				for b.Loop() {
					if err := new(HistoryVersion).UnmarshalBinary(encoded); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func historyFixture(t *testing.T, kind string) (Engine, *Namespace, Entry) {
	t.Helper()
	e, err := Open(Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: kind})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	ns, err := OpenNamespace(context.Background(), e)
	if err != nil {
		t.Fatal(err)
	}
	f, err := ns.Create(context.Background(), 1, "file", KindFile, 0600, 12, 34)
	if err != nil {
		t.Fatal(err)
	}
	return e, ns, f
}

func TestHistorySubtreePaginationAndPruning(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			_, ns, file := historyFixture(t, kind)
			paths := []string{"/docs", "/docs/a", "/docs/sub/b", "/docs2/no", "/docs/sub", "/lost"}
			for i, p := range paths {
				e := file
				e.Inode += uint64(i)
				e.Name = p[strings.LastIndexByte(p, '/')+1:]
				if _, err := ns.Store().RecordHistory(ctx, []HistoryVersion{{Operation: "unlink", Path: p, Entry: e}}, HistoryRetention{}); err != nil {
					t.Fatal(err)
				}
			}
			var ids []uint64
			for after := uint64(0); ; {
				page, err := ns.Store().ListHistory(ctx, HistoryQuery{Path: "/docs", Recursive: true, After: after, Limit: 2})
				if err != nil {
					t.Fatal(err)
				}
				if len(page) == 0 {
					break
				}
				for _, v := range page {
					ids = append(ids, v.ID)
					after = v.ID
				}
			}
			if !reflect.DeepEqual(ids, []uint64{1, 2, 3, 5}) {
				t.Fatal(ids)
			}
			page, err := ns.Store().ListHistory(ctx, HistoryQuery{Path: "/docs"})
			if err != nil || len(page) != 1 || page[0].ID != 1 {
				t.Fatal(page, err)
			}
			page, err = ns.Store().ListHistory(ctx, HistoryQuery{Path: "/", Recursive: true})
			if err != nil || len(page) != len(paths) {
				t.Fatal(page, err)
			}
			if err := ns.Store().WalkHistory(ctx, nil); err != nil {
				t.Fatal(err)
			}
			if count, err := ns.Store().PruneHistory(ctx, HistoryRetention{MaxAge: time.Nanosecond}); err != nil || count != uint64(len(paths)) {
				t.Fatal(count, err)
			}
			page, err = ns.Store().ListHistory(ctx, HistoryQuery{Path: "/docs", Recursive: true})
			if err != nil || len(page) != 0 {
				t.Fatal(page, err)
			}
			if err := ns.Store().WalkHistory(ctx, nil); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestHistoryProductionEnginesRetentionAndAtomicCapacity(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			e, ns, f := historyFixture(t, kind)
			s := ns.Store()
			policy := HistoryRetention{MaxVersions: 2}
			var last HistoryVersion
			for i := 0; i < 5; i++ {
				f.Size = int64(i)
				v, err := s.RecordHistory(ctx, []HistoryVersion{{Operation: "write", Path: "/file", Entry: f}}, policy)
				if err != nil {
					t.Fatal(err)
				}
				last = v[0]
			}
			for _, q := range []HistoryQuery{{}, {Inode: f.Inode}, {Path: "/file"}} {
				versions, err := s.ListHistory(ctx, q)
				if err != nil || len(versions) != 2 || versions[0].ID != 4 || versions[1].ID != 5 {
					t.Fatalf("page %+v: %+v, %v", q, versions, err)
				}
				q.After = 4
				q.Limit = 1
				versions, err = s.ListHistory(ctx, q)
				if err != nil || len(versions) != 1 || versions[0].ID != 5 {
					t.Fatal(versions, err)
				}
			}
			before, _ := s.HistoryStats(ctx)
			if _, err := s.RecordHistory(ctx, []HistoryVersion{{Operation: "unlink", Path: "/file", Entry: f}}, HistoryRetention{MaxBytes: 1}); !errors.Is(err, ErrHistoryCapacity) {
				t.Fatal("capacity", err)
			}
			after, _ := s.HistoryStats(ctx)
			if before != after {
				t.Fatalf("failed transaction changed state: %+v -> %+v", before, after)
			}
			if _, err := s.HistoryVersion(ctx, 1); !errors.Is(err, ErrNotFound) {
				t.Fatal(err)
			}
			if err := ns.Remove(ctx, f.Inode); err != nil {
				t.Fatal(err)
			}
			restored, _, err := ns.RestoreEntry(ctx, last.Entry, 1, "restored", false)
			if err != nil {
				t.Fatal(err)
			}
			if restored.Inode == f.Inode || restored.Size != 4 || restored.UID != 12 {
				t.Fatal(restored)
			}
			if err := e.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := s.WalkHistory(ctx, nil); err != nil {
				t.Fatal(err)
			}
			removed, err := s.PruneHistory(ctx, HistoryRetention{MaxAge: time.Nanosecond})
			if err != nil || removed != 2 {
				t.Fatal(removed, err)
			}
			if err := s.WalkHistory(ctx, nil); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestHistoryMigratesAndBackupRequiresDeletedFilesObjects(t *testing.T) {
	ctx := context.Background()
	e, ns, source := backupFixture(t)
	f, err := ns.Create(ctx, 1, "deleted", KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.Xattrs = map[string][]byte{"user.history/\xff": {0xff, 0}, "user.empty": {}}
	data := []byte("history survives unlink and total local metadata loss")
	ref := chunk.Ref{Hash: chunk.Hash(data), RawSize: int64(len(data)), StoredSize: int64(len(data)), Codec: "raw"}
	f.Size = int64(len(data))
	f.Chunks = []chunk.Ref{ref}
	patchData := []byte("packed historical delta")
	patchRef := chunk.Ref{Hash: chunk.Hash(patchData), RawSize: int64(len(patchData)), StoredSize: int64(len(patchData)), Codec: "raw"}
	v, err := ns.Store().RecordHistory(ctx, []HistoryVersion{{Operation: "unlink", Path: "/deleted", Entry: f, Patches: []HistoryPatch{{Offset: 2, DataOffset: 3, Length: 4, Ref: patchRef}}}}, HistoryRetention{})
	if err != nil {
		t.Fatal(err)
	}
	if err := ns.Remove(ctx, f.Inode); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "pebble")
	if _, err := Migrate(ctx, Options{Path: source}, Options{Path: target, Engine: EnginePebble}); err != nil {
		t.Fatal(err)
	}
	next, err := Open(Options{Path: target})
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	s := &EngineStore{Engine: next}
	got, err := s.HistoryVersion(ctx, v[0].ID)
	if err != nil || !reflect.DeepEqual(got, v[0]) {
		t.Fatal(got, err)
	}
	objects := backend.NewMemory()
	key, _ := chunk.Key(ref.Hash)
	if err := objects.Put(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
		t.Fatal(err)
	}
	patchKey, _ := chunk.Key(patchRef.Hash)
	if err := objects.Put(ctx, patchKey, bytes.NewReader(patchData), int64(len(patchData))); err != nil {
		t.Fatal(err)
	}
	info, err := (BackupStore{Backend: objects, VolumeID: ns.VolumeID()}).Create(ctx, next.(Snapshotter))
	if err != nil {
		t.Fatal(err)
	}
	if err := objects.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "recovered.db")
	if _, err := RestoreBoltBackup(ctx, objects, info, dest); err == nil {
		t.Fatal("rebuild accepted missing history object")
	}
	if err := objects.Put(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
		t.Fatal(err)
	}
	if err := objects.Delete(ctx, patchKey); err != nil {
		t.Fatal(err)
	}
	if _, err := RestoreBoltBackup(ctx, objects, info, dest); err == nil {
		t.Fatal("accepted missing packed history delta")
	}
	if err := objects.Put(ctx, patchKey, bytes.NewReader(patchData), int64(len(patchData))); err != nil {
		t.Fatal(err)
	}
	if _, err := RestoreBoltBackup(ctx, objects, info, dest); err != nil {
		t.Fatal(err)
	}
	recovered, err := Open(Options{Path: dest})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	got, err = (&EngineStore{Engine: recovered}).HistoryVersion(ctx, v[0].ID)
	if err != nil || !reflect.DeepEqual(got, v[0]) {
		t.Fatal(got, err)
	}
}

func TestHistoryJournalEpochAtomicIdempotence(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			_, ns, entry := historyFixture(t, kind)
			s := ns.Store()
			epoch := [16]byte{1, 3, 7}
			v := HistoryVersion{Operation: "write", Path: "/file", Entry: entry}
			if err := s.RecordHistoryJournal(ctx, epoch, []HistoryVersion{v}, HistoryRetention{MaxBytes: 1}); !errors.Is(err, ErrHistoryCapacity) {
				t.Fatal(err)
			}
			if yes, err := s.HistoryJournalCommitted(ctx, epoch); err != nil || yes {
				t.Fatal(yes, err)
			}
			for i := 0; i < 2; i++ {
				if err := s.RecordHistoryJournal(ctx, epoch, []HistoryVersion{v}, HistoryRetention{}); err != nil {
					t.Fatal(err)
				}
			}
			stats, err := s.HistoryStats(ctx)
			if err != nil || stats.Versions != 1 {
				t.Fatal(stats, err)
			}
			if yes, err := s.HistoryJournalCommitted(ctx, epoch); err != nil || !yes {
				t.Fatal(yes, err)
			}
		})
	}
}

func TestHistoryRejectsStagedDataAndCorruption(t *testing.T) {
	ctx := context.Background()
	e := NewMemoryEngine()
	ns, err := OpenNamespace(ctx, e)
	if err != nil {
		t.Fatal(err)
	}
	f, err := ns.Create(ctx, 1, "file", KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.Size = 1
	f.Chunks = []chunk.Ref{{Hash: chunk.Hash([]byte("a")), RawSize: 1, StoredSize: 1, Codec: chunk.StagedCodec}}
	if _, err := ns.Store().RecordHistory(ctx, []HistoryVersion{{Operation: "write", Path: "/file", Entry: f}}, HistoryRetention{}); err == nil {
		t.Fatal("stored staged history")
	}
	f.Chunks = nil
	versions, err := ns.Store().RecordHistory(ctx, []HistoryVersion{{Operation: "write", Path: "/file", Entry: f}}, HistoryRetention{})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Update(ctx, func(tx Tx) error {
		data, err := tx.Get([]byte(historyBucket), inodeKey(versions[0].ID))
		if err != nil {
			return err
		}
		data = append([]byte(nil), data...)
		data[25] ^= 1
		return tx.Put([]byte(historyBucket), inodeKey(versions[0].ID), data)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := ns.Store().HistoryVersion(ctx, versions[0].ID); err == nil {
		t.Fatal("corrupt version accepted")
	}
	if err := ns.Store().WalkHistory(ctx, nil); err == nil {
		t.Fatal("corrupt history passed inspection")
	}
}

func TestRestoreEntryReplacementIsAtomicAndRejectsNonEmptyDirectory(t *testing.T) {
	ctx := context.Background()
	_, ns, file := historyFixture(t, EngineBolt)
	file.Size = 123
	restored, displaced, err := ns.RestoreEntry(ctx, file, 1, "file", true)
	if err != nil {
		t.Fatal(err)
	}
	if displaced.Inode != file.Inode || restored.Inode == file.Inode {
		t.Fatal(restored, displaced)
	}
	again, _, err := ns.RestoreEntry(ctx, restored, 1, "again", false)
	if err != nil {
		t.Fatal(err)
	}
	origin, err := ns.Store().RestoreOrigin(ctx, again.Inode)
	if err != nil || origin != file.Inode {
		t.Fatal("restore provenance not flattened", origin, err)
	}
	if _, err := ns.Get(file.Inode); !errors.Is(err, ErrNotFound) {
		t.Fatal("old handle inode still exists", err)
	}
	dir, err := ns.Create(ctx, 1, "dir", KindDirectory, 0700, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ns.Create(ctx, dir.Inode, "child", KindFile, 0600, 0, 0); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ns.RestoreEntry(ctx, dir, 1, "dir", true); !errors.Is(err, ErrNotEmpty) {
		t.Fatal(err)
	}
	if err := ns.Snapshot().Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestHistoryPagesBoundLargeFileManifests(t *testing.T) {
	ctx := context.Background()
	_, ns, file := historyFixture(t, EngineBolt)
	ref := chunk.Ref{Hash: chunk.Hash([]byte("a")), RawSize: 1, StoredSize: 1, Codec: "raw"}
	file.Size = 4096 * 4096
	file.Chunks = make([]chunk.Ref, 4096)
	for i := range file.Chunks {
		file.Chunks[i] = ref
	}
	var input []HistoryVersion
	for i := 0; i < 64; i++ {
		input = append(input, HistoryVersion{Operation: "write", Path: "/file", Entry: file})
	}
	if _, err := ns.Store().RecordHistory(ctx, input, HistoryRetention{}); err != nil {
		t.Fatal(err)
	}
	seen := 0
	var after uint64
	pages := 0
	for {
		page, err := ns.Store().ListHistory(ctx, HistoryQuery{After: after, Limit: 4096})
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		pages++
		bytes := 0
		for _, v := range page {
			if v.ID <= after {
				t.Fatal("duplicate history page")
			}
			data, err := encodeHistory(v)
			if err != nil {
				t.Fatal(err)
			}
			bytes += len(data)
			after = v.ID
			seen++
		}
		if bytes > MaxHistoryPageBytes && len(page) > 1 {
			t.Fatal("unbounded history page", bytes, len(page))
		}
	}
	if seen != 64 || pages < 2 {
		t.Fatal("large manifest page did not paginate", seen, pages)
	}
}
