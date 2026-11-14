package meta

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

// Observe the public transaction boundary, not when or how encoding occurred.
type attributeDeferredRecordTx struct {
	Tx
	inode uint64
	puts  int
	value []byte
}

func (tx *attributeDeferredRecordTx) Put(bucket, key, value []byte) error {
	if !bytes.Equal(bucket, []byte(entriesBucket)) || !bytes.Equal(key, inodeKey(tx.inode)) {
		return errors.New("attribute callback wrote a non-inode record")
	}
	tx.puts++
	tx.value = bytes.Clone(value)
	return tx.Tx.Put(bucket, key, value)
}

func TestUpdateAttributesDeferredMetadataOnlyReplay(t *testing.T) {
	for _, kind := range []string{EngineBolt, EnginePebble, EngineNative} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			ns, engine := openCreateTestNamespace(t, kind)
			file := createHardlinkEntry(t, ns, 1, "deferred-attributes", KindFile)
			file.Size, file.Chunks = 2048*4096, make([]chunk.Ref, 2048)
			file.Chunks[0] = chunk.Ref{Hash: chunk.Hash([]byte("first")), Codec: "raw", RawSize: 4096, StoredSize: 4096}
			if err := ns.Update(ctx, file); err != nil {
				t.Fatal(err)
			}
			blob := bytes.Repeat([]byte{0xff, 0, 0x80, 1}, 16384)
			if err := ns.SetXattr(ctx, file.Inode, "user.large", blob, 0); err != nil {
				t.Fatal(err)
			}
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			before := ns.Snapshot()
			file.Chunks[0], blob[0] = chunk.Ref{}, 0 // Caller-owned inputs, not published storage.
			queue := &createDelayedEngine{Engine: engine}
			ns.store.Engine = queue
			caller, cancel := context.WithCancel(ctx)
			defer cancel()
			mode, uid, gid := uint32(0600), uint32(12001), uint32(12002)
			atime, mtime := time.Unix(-10, 123).UTC(), time.Unix(1700000000, 456).UTC()
			first, err := ns.UpdateAttributes(caller, file.Inode, AttributeUpdate{Mode: &mode, UID: &uid, GID: &gid, AccessTime: &atime, ModTime: &mtime})
			if err != nil {
				t.Fatal(err)
			}
			wantFirst, err := encodeEntryMetadata(first)
			if err != nil {
				t.Fatal(err)
			}
			cancel()
			mode, uid, gid = 0640, 22001, 22002
			atime, mtime = time.Unix(0, 0).UTC(), time.Unix(1800000000, 789).UTC()
			second, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{Mode: &mode, UID: &uid, GID: &gid, AccessTime: &atime, ModTime: &mtime})
			if err != nil {
				t.Fatal(err)
			}
			wantSecond, err := encodeEntryMetadata(second)
			if err != nil {
				t.Fatal(err)
			}
			if first.Chunks != nil || first.Xattrs != nil || second.Chunks != nil || second.Xattrs != nil {
				t.Fatal("attribute result exposed auxiliary storage")
			}
			first.Name, second.Name = "caller-first", "caller-second"
			mode, uid, gid, atime, mtime = 0, 0, 0, time.Time{}, time.Time{}
			// Clear the previously published manifest backing before either delayed
			// attribute callback runs, and then replace the immutable xattr image.
			if _, err := ns.UpdateFileChunk(ctx, file.Inode, FileChunkUpdate{Size: 0, Count: 0, Index: -1, PreserveTimes: true}); err != nil {
				t.Fatal(err)
			}
			if err := ns.SetXattr(ctx, file.Inode, "user.large", []byte("later"), 0); err != nil {
				t.Fatal(err)
			}
			if len(queue.accepted) != 4 {
				t.Fatalf("accepted callbacks=%d, want 4", len(queue.accepted))
			}
			run := func(index int, want []byte, reject error) error {
				var observed *attributeDeferredRecordTx
				err := engine.Update(ctx, func(tx Tx) error {
					observed = &attributeDeferredRecordTx{Tx: tx, inode: file.Inode}
					if err := queue.accepted[index](observed); err != nil {
						return err
					}
					return reject
				})
				if !errors.Is(err, reject) || observed == nil || observed.puts != 1 || !bytes.Equal(observed.value, want) {
					return fmt.Errorf("callback %d: observed=%+v error=%v, want rejection=%v", index, observed, err, reject)
				}
				return nil
			}
			failure := errors.New("reject after encoded Put")
			if err := run(0, wantFirst, failure); err != nil {
				t.Fatal(err)
			}
			persisted, err := (&EngineStore{Engine: engine}).Load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, persisted, before)
			for attempt := 0; attempt < 2; attempt++ {
				for index, want := range [][]byte{wantFirst, wantSecond} {
					if err := run(index, want, nil); err != nil {
						t.Fatalf("attempt %d: %v", attempt, err)
					}
				}
			}
			for _, fn := range queue.accepted[2:] {
				if err := engine.Update(ctx, fn); err != nil {
					t.Fatal(err)
				}
			}
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			persisted, err = (&EngineStore{Engine: engine}).Load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, persisted, ns.Snapshot())
		})
	}
}

func TestUpdateAttributesDeferredInvalidBeforeAdmission(t *testing.T) {
	for _, name := range []string{"mode", "kind", "size", "full-directory", "inode", "name"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			memory := NewMemoryEngine()
			defer memory.Close()
			ns, err := OpenNamespace(ctx, memory)
			if err != nil {
				t.Fatal(err)
			}
			file := createHardlinkEntry(t, ns, 1, "validation", KindFile)
			inode := file.Inode
			mode := uint32(0600)
			switch name {
			case "mode":
				mode = 010000
			case "kind":
				file.Kind = Kind(255)
			case "size":
				file.Size = -1
			case "full-directory":
				file.Kind, file.Chunks = KindDirectory, make([]chunk.Ref, 1)
			case "inode":
				file.Inode = 0
			case "name":
				file.Name = "."
			}
			// Public mutation APIs reject these corrupt images. Inject them only
			// to verify that full-entry validation remains before queue admission.
			ns.mu.Lock()
			ns.snapshot.Entries[inode] = file
			orders := make(map[uint64]inodeTimeOrder, len(ns.timeOrders))
			for inode, order := range ns.timeOrders {
				orders[inode] = order
			}
			ns.mu.Unlock()
			cursor, err := ns.EnableChangeJournal(8)
			if err != nil {
				t.Fatal(err)
			}
			queue := &createDelayedEngine{Engine: memory}
			ns.store.Engine = queue
			updated, err := ns.UpdateAttributes(ctx, inode, AttributeUpdate{Mode: &mode})
			if err == nil || updated.Inode != 0 || len(queue.accepted) != 0 {
				t.Fatalf("invalid %s admitted: result=%+v error=%v queue=%d", name, updated, err, len(queue.accepted))
			}
			if name == "inode" || name == "name" {
				if err.Error() != "invalid metadata entry" {
					t.Fatal(err)
				}
			} else if !errors.Is(err, ErrInvalidEntry) {
				t.Fatal(err)
			}
			ns.mu.RLock()
			unchanged := reflect.DeepEqual(ns.snapshot.Entries[inode], file) && reflect.DeepEqual(ns.timeOrders, orders)
			ns.mu.RUnlock()
			if !unchanged {
				t.Fatal("invalid request published attributes or time order")
			}
			assertNoChanges(t, ns, cursor)
		})
	}
}

func TestUpdateAttributesDeferredNativeAcceptedCancelAndFailure(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("append-failure=%t", fail), func(t *testing.T) {
			e := openNativeTest(t, SyncNever)
			ctx := context.Background()
			ns, err := OpenNamespace(ctx, e)
			if err != nil {
				t.Fatal(err)
			}
			file := createHardlinkEntry(t, ns, 1, "accepted", KindFile)
			if err := e.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			unblock := nativeQueueBlockedWriter(t, e)
			defer unblock()
			failure := errors.New("attribute append failure")
			if fail {
				e.file = &nativeFaultFile{nativeFile: e.file, writeError: failure}
			}
			caller, cancel := context.WithCancel(ctx)
			defer cancel()
			mode := uint32(0600)
			accepted, err := ns.UpdateAttributes(caller, file.Inode, AttributeUpdate{Mode: &mode})
			if err != nil || accepted.Mode != mode {
				t.Fatal(accepted, err)
			}
			cancel()
			mode = 0
			want := ns.Snapshot()
			unblock()
			wait, stop := context.WithTimeout(ctx, 3*time.Second)
			defer stop()
			err = e.Barrier(wait)
			if fail {
				if !errors.Is(err, failure) || !errors.Is(e.Sync(wait), failure) {
					t.Fatal("lost sticky append failure", err)
				}
				mode = 0640
				if _, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{Mode: &mode}); !errors.Is(err, failure) {
					t.Fatal("poisoned engine accepted another mutation", err)
				}
				assertHardlinkSnapshot(t, ns.Snapshot(), want) // Accepted RAM is not rolled back after poison.
				if err := e.Close(); !errors.Is(err, failure) {
					t.Fatal("Close hid failure", err)
				}
				return
			}
			if err != nil {
				t.Fatal("cancellation discarded accepted update", err)
			}
			persisted, err := (&EngineStore{Engine: e}).Load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, persisted, want)
		})
	}
}
