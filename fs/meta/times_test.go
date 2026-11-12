package meta

import (
	"context"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	fsformat "github.com/lfhy/compactfs/fs/format"
)

func TestTimestampEncodingPreservesPresenceSignedSecondsAndNanoseconds(t *testing.T) {
	values := []time.Time{{}, time.Unix(0, 0).UTC(), time.Unix(-1, 987654321).UTC(), time.Date(2500, 2, 3, 4, 5, 6, 123456789, time.UTC)}
	for _, value := range values {
		entry := Entry{Inode: 2, Parent: 1, Name: "file", Kind: KindFile, Mode: 0600, ModTime: value, AccessTime: value, ChangeTime: value}
		encoded, err := encodeEntry(entry)
		if err != nil {
			t.Fatal(err)
		}
		got, err := decodeEntry(encoded)
		if err != nil || !got.ModTime.Equal(value) || !got.AccessTime.Equal(value) || !got.ChangeTime.Equal(value) {
			t.Fatalf("timestamp entry roundtrip: %+v %v", got, err)
		}
		version := HistoryVersion{ID: 1, Time: time.Now().UTC(), Operation: "write", Path: "/file", Entry: entry}
		history, err := version.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		var decoded HistoryVersion
		if err := decoded.UnmarshalBinary(history); err != nil || !decoded.Entry.AccessTime.Equal(value) || !decoded.Entry.ModTime.Equal(value) || !decoded.Entry.ChangeTime.Equal(value) {
			t.Fatalf("timestamp history roundtrip: %+v %v", decoded, err)
		}
	}
	var sec [binary.MaxVarintLen64]byte
	n := binary.PutVarint(sec[:], -1)
	badNanos := append([]byte{1}, sec[:n]...)
	badNanos = appendUvarint(badNanos, 1e9)
	for _, malformed := range [][]byte{nil, {2}, {1}, {1, 0x80}, {1, 0}, badNanos} {
		offset := 0
		if value, err := readTimestamp(malformed, &offset); err == nil {
			t.Fatalf("accepted malformed timestamp %x: %s", malformed, value)
		}
	}
}

func TestWriteStampCannotCrossNamespaceReloadOrRebuild(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			engine, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			file := createHardlinkEntry(t, ns, 1, "file", KindFile)
			old := ns.NewWriteStamp()
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := ns.Load(ctx); err != nil {
				t.Fatal(err)
			}
			publish := func(target *Namespace, stamp WriteStamp) error {
				_, err := target.UpdateFileChunk(ctx, file.Inode, FileChunkUpdate{Size: 0, Count: 0, Index: -1, WriteStamp: stamp})
				return err
			}
			if err := publish(ns, old); !errors.Is(err, ErrStaleWriteStamp) {
				t.Fatalf("pre-reload worker accepted: %v", err)
			}
			if _, err := ns.AttrWithWrite(file.Inode, 99, old); !errors.Is(err, ErrStaleWriteStamp) {
				t.Fatalf("pre-reload mutable view accepted: %v", err)
			}
			fresh := ns.NewWriteStamp()
			if err := publish(ns, fresh); err != nil {
				t.Fatal(err)
			}
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			rebuilt, err := OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			if err := publish(rebuilt, fresh); !errors.Is(err, ErrStaleWriteStamp) {
				t.Fatalf("old Namespace worker accepted after rebuild: %v", err)
			}
			if err := publish(rebuilt, rebuilt.NewWriteStamp()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestWriteTimestampOrderAcrossMetadataMutations(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			engine, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			file := createHardlinkEntry(t, ns, 1, "file", KindFile)
			old := ns.ReplayWriteStamp(time.Unix(100, 5).UTC(), time.Unix(101, 6).UTC())
			explicit := time.Unix(-20, 77).UTC()
			afterSet, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{ModTime: &explicit, AccessTime: &explicit})
			if err != nil {
				t.Fatal(err)
			}
			ref := chunk.Ref{Hash: chunk.Hash([]byte("data")), Codec: "raw", RawSize: 4, StoredSize: 4}
			publish := func(stamp WriteStamp, preserve bool) Entry {
				t.Helper()
				if _, err := ns.UpdateFileChunk(ctx, file.Inode, FileChunkUpdate{Size: 4, Count: 1, Index: 0, Ref: ref, WriteStamp: stamp, PreserveTimes: preserve}); err != nil {
					t.Fatal(err)
				}
				got, err := ns.Get(file.Inode)
				if err != nil {
					t.Fatal(err)
				}
				return got
			}
			got := publish(old, false)
			assertEntryTimes(t, got, afterSet)
			attr, err := ns.AttrWithWrite(file.Inode, 99, old)
			if err != nil || attr.Size != 99 || attr.Chunks != nil {
				t.Fatal("bounded pending attrs", attr, err)
			}
			assertEntryTimes(t, attr, afterSet)

			pending := ns.ReplayWriteStamp(time.Unix(200, 8).UTC(), time.Unix(201, 9).UTC())
			if _, err := ns.Link(ctx, file.Inode, 1, "alias"); err != nil {
				t.Fatal(err)
			}
			linked, _ := ns.Get(file.Inode)
			got = publish(pending, false)
			if !got.ModTime.Equal(pending.ModTime) || !got.ChangeTime.Equal(linked.ChangeTime) || !got.AccessTime.Equal(explicit) {
				t.Fatalf("ctime-only mutation incorrectly ordered pending mtime: %+v", got)
			}
			attr, err = ns.AttrWithWrite(file.Inode, 42, pending)
			if err != nil || !attr.ModTime.Equal(pending.ModTime) || !attr.ChangeTime.Equal(linked.ChangeTime) {
				t.Fatalf("pending stat undid link ctime: %+v %v", attr, err)
			}
			newest := ns.ReplayWriteStamp(time.Unix(300, 1).UTC(), time.Unix(301, 2).UTC())
			latest := publish(newest, false)
			assertEntryTimes(t, publish(old, false), latest)
			assertEntryTimes(t, publish(WriteStamp{}, true), latest)
			unchanged, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{})
			if err != nil {
				t.Fatal(err)
			}
			assertEntryTimes(t, unchanged, latest)
			mode := unchanged.Mode
			same, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{Mode: &mode})
			if err != nil || !same.ChangeTime.After(latest.ChangeTime) || !same.ModTime.Equal(latest.ModTime) {
				t.Fatalf("same-value explicit request failed to update only ctime: %+v %v", same, err)
			}
			sameAgain, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{Mode: &mode})
			if err != nil || !sameAgain.ChangeTime.After(same.ChangeTime) || !sameAgain.ModTime.Equal(same.ModTime) {
				t.Fatalf("repeated same-value request failed to advance ctime: %+v %v", sameAgain, err)
			}
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			reopened, err := OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			persisted, _ := reopened.Get(file.Inode)
			assertEntryTimes(t, persisted, sameAgain)
		})
	}
}

func TestRejectedTimestampMutationDoesNotFenceOlderWrite(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			engine, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			file := createHardlinkEntry(t, ns, 1, "file", KindFile)
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			pending := ns.ReplayWriteStamp(time.Unix(10, 3).UTC(), time.Unix(11, 4).UTC())
			guard := &attributeOnlyEngine{Engine: engine, inode: file.Inode, fail: errors.New("reject")}
			ns.store.Engine = guard
			mtime := time.Unix(-100, 5).UTC()
			if _, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{ModTime: &mtime}); !errors.Is(err, guard.fail) {
				t.Fatal(err)
			}
			ns.store.Engine = engine
			current, _ := ns.Get(file.Inode)
			assertEntryTimes(t, current, file)
			if _, err := ns.UpdateFileChunk(ctx, file.Inode, FileChunkUpdate{Size: 0, Count: 0, Index: -1, WriteStamp: pending}); err != nil {
				t.Fatal(err)
			}
			current, _ = ns.Get(file.Inode)
			if !current.ModTime.Equal(pending.ModTime) || !current.ChangeTime.Equal(pending.ChangeTime) {
				t.Fatalf("rejected request advanced time ordering: %+v", current)
			}
		})
	}
}

func TestTopologyTimestampsAndRestoreAcrossEngines(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			engine, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			root, _ := ns.Get(1)
			left := createHardlinkEntry(t, ns, 1, "left", KindDirectory)
			newRoot, _ := ns.Get(1)
			if !newRoot.ModTime.After(root.ModTime) || !newRoot.ChangeTime.After(root.ChangeTime) || !left.AccessTime.Equal(left.ModTime) || !left.ChangeTime.Equal(left.ModTime) {
				t.Fatal("create did not initialize inode and update parent times")
			}
			right := createHardlinkEntry(t, ns, 1, "right", KindDirectory)
			file := createHardlinkEntry(t, ns, left.Inode, "file", KindFile)
			beforeLink, _ := ns.Get(right.Inode)
			if _, err := ns.Link(ctx, file.Inode, right.Inode, "alias"); err != nil {
				t.Fatal(err)
			}
			linked, _ := ns.Get(file.Inode)
			afterLink, _ := ns.Get(right.Inode)
			if !linked.ChangeTime.After(file.ChangeTime) || !linked.ModTime.Equal(file.ModTime) || !afterLink.ModTime.After(beforeLink.ModTime) || !afterLink.ChangeTime.Equal(linked.ChangeTime) {
				t.Fatal("link did not update only inode ctime and parent mtime/ctime")
			}
			if _, err := ns.Unlink(ctx, right.Inode, "alias", UnlinkAny); err != nil {
				t.Fatal(err)
			}
			unlinked, _ := ns.Get(file.Inode)
			if !unlinked.ChangeTime.After(linked.ChangeTime) || !unlinked.ModTime.Equal(linked.ModTime) {
				t.Fatal("nonfinal unlink timestamp mismatch")
			}
			beforeLeft, _ := ns.Get(left.Inode)
			beforeRight, _ := ns.Get(right.Inode)
			if _, err := ns.RenameEntry(ctx, left.Inode, "file", right.Inode, "file"); err != nil {
				t.Fatal(err)
			}
			renamed, _ := ns.Get(file.Inode)
			afterLeft, _ := ns.Get(left.Inode)
			afterRight, _ := ns.Get(right.Inode)
			if !renamed.ChangeTime.After(unlinked.ChangeTime) || !renamed.ModTime.Equal(file.ModTime) || !afterLeft.ModTime.After(beforeLeft.ModTime) || !afterRight.ModTime.After(beforeRight.ModTime) || !afterLeft.ModTime.Equal(afterRight.ModTime) {
				t.Fatal("rename timestamps not atomic across parents")
			}
			beforeNoop := ns.Snapshot()
			if _, err := ns.RenameEntry(ctx, right.Inode, "file", right.Inode, "file"); err != nil {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, ns.Snapshot(), beforeNoop)
			source := renamed
			source.ModTime, source.AccessTime, source.ChangeTime = time.Unix(0, 0).UTC(), time.Unix(-1, 123).UTC(), time.Unix(-2, 456).UTC()
			restored, _, err := ns.RestoreEntry(ctx, source, left.Inode, "restored", false)
			if err != nil || !restored.ModTime.Equal(source.ModTime) || !restored.AccessTime.Equal(source.AccessTime) || !restored.ChangeTime.After(renamed.ChangeTime) {
				t.Fatalf("restore did not preserve atime/mtime and refresh ctime: %+v %v", restored, err)
			}
			want := ns.Snapshot()
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			reopened, err := OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, reopened.Snapshot(), want)
		})
	}
}

func assertEntryTimes(t *testing.T, got, want Entry) {
	t.Helper()
	if !got.ModTime.Equal(want.ModTime) || !got.AccessTime.Equal(want.AccessTime) || !got.ChangeTime.Equal(want.ChangeTime) {
		t.Fatalf("times changed: got=%s/%s/%s want=%s/%s/%s", got.AccessTime, got.ModTime, got.ChangeTime, want.AccessTime, want.ModTime, want.ChangeTime)
	}
}

func TestAttrWithWriteDoesNotExposeManifest(t *testing.T) {
	ctx := context.Background()
	ns, err := OpenNamespace(ctx, NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	file := createHardlinkEntry(t, ns, 1, "file", KindFile)
	file.Chunks = make([]chunk.Ref, 16384)
	if err := ns.Update(ctx, file); err != nil {
		t.Fatal(err)
	}
	before, _, _ := ns.GetChunk(file.Inode, -1)
	stamp := ns.NewWriteStamp()
	for range 20 {
		got, err := ns.AttrWithWrite(file.Inode, 456, stamp)
		if err != nil || got.Chunks != nil || !reflect.DeepEqual(got.AccessTime, before.AccessTime) {
			t.Fatal("attribute overlay copied or changed manifest", got, err)
		}
	}
	if allocations := testing.AllocsPerRun(100, func() { _, _ = ns.AttrWithWrite(file.Inode, 456, stamp) }); allocations != 0 {
		t.Fatalf("manifest-independent attribute overlay allocated %v times", allocations)
	}
}

func TestTimestampHistoryBackupAndMigrationPreserveExactTimes(t *testing.T) {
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
			file := createHardlinkEntry(t, ns, 1, "file", KindFile)
			file.AccessTime = time.Unix(0, 0).UTC()
			file.ModTime = time.Unix(-100, 987654321).UTC()
			file.ChangeTime = time.Date(2500, 1, 1, 0, 0, 0, 123, time.UTC)
			if err := ns.Update(ctx, file); err != nil {
				t.Fatal(err)
			}
			versions, err := ns.Store().RecordHistory(ctx, []HistoryVersion{{Operation: "write", Path: "/file", Entry: file}}, HistoryRetention{})
			if err != nil {
				t.Fatal(err)
			}
			version, err := ns.Store().HistoryVersion(ctx, versions[0].ID)
			if err != nil {
				t.Fatal(err)
			}
			assertEntryTimes(t, version.Entry, file)
			want := ns.Snapshot()
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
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
			_, restored := openHardlinkMetadata(t, destination)
			assertHardlinkSnapshot(t, restored.Snapshot(), want)
			version, err = restored.Store().HistoryVersion(ctx, versions[0].ID)
			if err != nil {
				t.Fatal(err)
			}
			assertEntryTimes(t, version.Entry, file)
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			migratedOptions := hardlinkMetadataOptions(t, other)
			if _, err := Migrate(ctx, options, migratedOptions); err != nil {
				t.Fatal(err)
			}
			_, migrated := openHardlinkMetadata(t, migratedOptions)
			assertHardlinkSnapshot(t, migrated.Snapshot(), want)
			version, err = migrated.Store().HistoryVersion(ctx, versions[0].ID)
			if err != nil {
				t.Fatal(err)
			}
			assertEntryTimes(t, version.Entry, file)
		})
	}
}

func TestTimestampOrderStateReleasedAfterFinalUnlink(t *testing.T) {
	ns, err := OpenNamespace(context.Background(), NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	for range 10 {
		file := createHardlinkEntry(t, ns, 1, "file", KindFile)
		if _, err := ns.Unlink(context.Background(), 1, "file", UnlinkAny); err != nil {
			t.Fatal(err)
		}
		if _, exists := ns.timeOrders[file.Inode]; exists {
			t.Fatal("retired inode retained write order state")
		}
	}
}

func TestRenameSurvivingTargetAndSameInodeTimes(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			_, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			left := createHardlinkEntry(t, ns, 1, "left", KindDirectory)
			right := createHardlinkEntry(t, ns, 1, "right", KindDirectory)
			source := createHardlinkEntry(t, ns, left.Inode, "source", KindFile)
			target := createHardlinkEntry(t, ns, right.Inode, "target", KindFile)
			if _, err := ns.Link(ctx, target.Inode, left.Inode, "target-alias"); err != nil {
				t.Fatal(err)
			}
			target, _ = ns.Get(target.Inode)
			removed, err := ns.RenameEntry(ctx, left.Inode, "source", right.Inode, "target")
			if err != nil || removed.Inode != 0 {
				t.Fatal("overwrite surviving target", removed, err)
			}
			newTarget, _ := ns.Get(target.Inode)
			newSource, _ := ns.Get(source.Inode)
			if !newTarget.ChangeTime.After(target.ChangeTime) || !newTarget.ModTime.Equal(target.ModTime) || !newSource.ChangeTime.Equal(newTarget.ChangeTime) || newTarget.Nlink != 1 {
				t.Fatal("overwrite timestamps", newSource, newTarget)
			}
			if _, err := ns.Link(ctx, source.Inode, left.Inode, "source-alias"); err != nil {
				t.Fatal(err)
			}
			before := ns.Snapshot()
			if _, err := ns.RenameEntry(ctx, left.Inode, "source-alias", right.Inode, "target"); err != nil {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, ns.Snapshot(), before)
		})
	}
}

func TestReferenceOnlyReplacementPreservesTimesAndPunchChangesThem(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			_, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
			file := createHardlinkEntry(t, ns, 1, "file", KindFile)
			first := chunk.Ref{Hash: chunk.Hash([]byte("first")), Codec: "raw", RawSize: 5, StoredSize: 5}
			second := chunk.Ref{Hash: chunk.Hash([]byte("second")), Codec: "raw", RawSize: 6, StoredSize: 6}
			stamp := ns.NewWriteStamp()
			if _, err := ns.UpdateFileChunk(ctx, file.Inode, FileChunkUpdate{Size: 6, Count: 1, Index: 0, Ref: first, WriteStamp: stamp}); err != nil {
				t.Fatal(err)
			}
			before, _ := ns.Get(file.Inode)
			if changed, err := ns.ReplaceChunk(ctx, file.Inode, 0, first, second); err != nil || !changed {
				t.Fatal(changed, err)
			}
			after, _ := ns.Get(file.Inode)
			assertEntryTimes(t, after, before)
			if _, err := ns.ClearChunks(ctx, file.Inode, 0, 1); err != nil {
				t.Fatal(err)
			}
			punched, _ := ns.Get(file.Inode)
			if !punched.ModTime.After(after.ModTime) || !punched.ChangeTime.After(after.ChangeTime) || !punched.AccessTime.Equal(after.AccessTime) || punched.Size != after.Size {
				t.Fatal("punch timestamps", punched)
			}
			if _, err := ns.ClearChunks(ctx, file.Inode, 0, 1); err != nil {
				t.Fatal(err)
			}
			unchanged, _ := ns.Get(file.Inode)
			assertEntryTimes(t, unchanged, punched)
		})
	}
}
