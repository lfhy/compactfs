package meta

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

// Attribute transactions must not scan or edit data/name keys. Hiding
// AsyncUpdater also lets the persistent engines exercise native rollback.
type attributeOnlyEngine struct {
	Engine
	inode uint64
	puts  int
	fail  error
}

func (engine *attributeOnlyEngine) Update(ctx context.Context, mutate func(Tx) error) error {
	return engine.Engine.Update(ctx, func(tx Tx) error {
		if err := mutate(attributeOnlyTx{Tx: tx, engine: engine}); err != nil {
			return err
		}
		return engine.fail
	})
}

type attributeOnlyTx struct {
	Tx
	engine *attributeOnlyEngine
}

func (tx attributeOnlyTx) Put(bucket, key, value []byte) error {
	if !bytes.Equal(bucket, []byte(entriesBucket)) || !bytes.Equal(key, inodeKey(tx.engine.inode)) {
		return errors.New("attribute update edited a non-inode key")
	}
	tx.engine.puts++
	return tx.Tx.Put(bucket, key, value)
}

func (tx attributeOnlyTx) Delete(_, _ []byte) error {
	return errors.New("attribute update deleted a key")
}

func (tx attributeOnlyTx) ForEach(_, _ []byte, _ func([]byte, []byte) error) error {
	return errors.New("attribute update scanned metadata")
}

func TestUpdateAttributesPreservesDataAndTopologyAcrossEngines(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			options := hardlinkMetadataOptions(t, kind)
			options.SyncPolicy = SyncNever
			engine, ns := openHardlinkMetadata(t, options)
			directory := createHardlinkEntry(t, ns, 1, "dir", KindDirectory)
			file := createHardlinkEntry(t, ns, 1, "file", KindFile)
			file.Size = 12289
			file.Chunks = []chunk.Ref{{Hash: chunk.Hash([]byte("first")), Codec: "raw", RawSize: 4096, StoredSize: 4096}, {}, {}, {Hash: chunk.Hash([]byte("last")), Codec: "raw", RawSize: 1, StoredSize: 1}}
			if err := ns.Update(ctx, file); err != nil {
				t.Fatal(err)
			}
			if _, err := ns.Link(ctx, file.Inode, directory.Inode, "alias"); err != nil {
				t.Fatal(err)
			}
			socket := createHardlinkEntry(t, ns, directory.Inode, "socket", KindSocket)
			fifo := createHardlinkEntry(t, ns, directory.Inode, "fifo", KindFIFO)
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			want := ns.Snapshot()
			guard := &attributeOnlyEngine{Engine: engine}
			ns.store.Engine = guard
			mode, uid, gid := uint32(0o7777), uint32(0), uint32(0)
			stamp := time.Unix(1700000000, 123456789).UTC()
			for _, inode := range []uint64{1, directory.Inode, file.Inode, socket.Inode, fifo.Inode} {
				guard.inode, guard.puts = inode, 0
				updated, err := ns.UpdateAttributes(ctx, inode, AttributeUpdate{Mode: &mode, UID: &uid, GID: &gid, ModTime: &stamp})
				if err != nil {
					t.Fatal(err)
				}
				expected := want.Entries[inode]
				expected.Mode, expected.UID, expected.GID, expected.ModTime = mode, uid, gid, stamp
				if !updated.ChangeTime.After(expected.ChangeTime) {
					t.Fatal("attribute request did not advance ctime")
				}
				expected.ChangeTime = updated.ChangeTime
				want.Entries[inode] = expected
				expected.Chunks = nil
				if guard.puts != 1 || !reflect.DeepEqual(updated, expected) {
					t.Fatalf("attribute-only update: puts=%d got=%+v want=%+v", guard.puts, updated, expected)
				}
				// Nil fields, including an entirely empty update, preserve values.
				unchanged, err := ns.UpdateAttributes(ctx, inode, AttributeUpdate{})
				if err != nil || guard.puts != 2 || !reflect.DeepEqual(unchanged, expected) {
					t.Fatalf("empty update changed attributes: %+v %v", unchanged, err)
				}
			}
			assertHardlinkSnapshot(t, ns.Snapshot(), want)
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			_, reopened := openHardlinkMetadata(t, options)
			assertHardlinkSnapshot(t, reopened.Snapshot(), want)
			assertHardlinkAliases(t, reopened, want, file.Inode)
		})
	}
}

func TestUpdateAttributesRollbackAndValidationAcrossEngines(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			options := hardlinkMetadataOptions(t, kind)
			options.SyncPolicy = SyncNever
			engine, ns := openHardlinkMetadata(t, options)
			file := createHardlinkEntry(t, ns, 1, "file", KindFile)
			file.Size, file.Chunks = 4, []chunk.Ref{{Hash: chunk.Hash([]byte("data")), Codec: "raw", RawSize: 4, StoredSize: 4}}
			if err := ns.Update(ctx, file); err != nil {
				t.Fatal(err)
			}
			if _, err := ns.Link(ctx, file.Inode, 1, "alias"); err != nil {
				t.Fatal(err)
			}
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			before := ns.Snapshot()
			failure := errors.New("injected attribute transaction rollback")
			guard := &attributeOnlyEngine{Engine: engine, inode: file.Inode, fail: failure}
			ns.store.Engine = guard
			mode, uid := uint32(0o600), uint32(1001)
			if updated, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{Mode: &mode, UID: &uid}); !errors.Is(err, failure) || updated.Inode != 0 || guard.puts != 1 {
				t.Fatalf("native transaction did not roll back: result=%+v puts=%d err=%v", updated, guard.puts, err)
			}
			assertHardlinkSnapshot(t, ns.Snapshot(), before)
			persisted, err := (&EngineStore{Engine: engine}).Load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			assertHardlinkSnapshot(t, persisted, before)
			guard.fail, guard.puts = nil, 0
			for _, invalid := range []uint32{0o10000, 0o100644, ^uint32(0)} {
				if _, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{Mode: &invalid}); !errors.Is(err, ErrInvalidEntry) {
					t.Fatalf("invalid mode %#o accepted: %v", invalid, err)
				}
			}
			if _, err := ns.UpdateAttributes(ctx, ^uint64(0), AttributeUpdate{Mode: &mode}); !errors.Is(err, ErrNotFound) {
				t.Fatalf("missing inode: %v", err)
			}
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			if _, err := ns.UpdateAttributes(canceled, file.Inode, AttributeUpdate{Mode: &mode}); !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled update: %v", err)
			}
			if guard.puts != 0 {
				t.Fatalf("invalid/canceled update wrote %d keys", guard.puts)
			}
			assertHardlinkSnapshot(t, ns.Snapshot(), before)
			if _, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{Mode: &mode, UID: &uid}); err != nil {
				t.Fatal(err)
			}
			want := ns.Snapshot()
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			_, reopened := openHardlinkMetadata(t, options)
			assertHardlinkSnapshot(t, reopened.Snapshot(), want)
		})
	}
}

func TestUpdateAttributesInterleavesWithAliasesAndChunkReplacement(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			options := hardlinkMetadataOptions(t, kind)
			options.SyncPolicy = SyncNever
			engine, ns := openHardlinkMetadata(t, options)
			left := createHardlinkEntry(t, ns, 1, "left", KindDirectory)
			right := createHardlinkEntry(t, ns, 1, "right", KindDirectory)
			file := createHardlinkEntry(t, ns, left.Inode, "original", KindFile)
			file.Size = 4096
			ref := chunk.Ref{Hash: chunk.Hash([]byte("initial")), Codec: "raw", RawSize: 4096, StoredSize: 4096}
			file.Chunks = []chunk.Ref{ref}
			if err := ns.Update(ctx, file); err != nil {
				t.Fatal(err)
			}
			if _, err := ns.Link(ctx, file.Inode, right.Inode, "alias"); err != nil {
				t.Fatal(err)
			}
			const count = 32
			stamp := time.Unix(1700000000, 0).UTC()
			start := make(chan struct{})
			failures := make(chan error, 3)
			var workers sync.WaitGroup
			workers.Go(func() {
				<-start
				for index := 0; index < count; index++ {
					mode, uid, modified := uint32(0o600+index), uint32(index), stamp.Add(time.Duration(index)*time.Second)
					if _, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{Mode: &mode, UID: &uid, ModTime: &modified}); err != nil {
						failures <- err
						return
					}
				}
			})
			workers.Go(func() {
				<-start
				current := ref
				for index := 0; index < count; index++ {
					next := current
					next.Hash = chunk.Hash(fmt.Appendf(nil, "replacement-%d", index))
					if replaced, err := ns.ReplaceChunk(ctx, file.Inode, 0, current, next); err != nil || !replaced {
						failures <- fmt.Errorf("replace index %d: replaced=%t err=%v", index, replaced, err)
						return
					}
					current = next
				}
			})
			workers.Go(func() {
				<-start
				for index := 0; index < count/2; index++ {
					if _, err := ns.RenameEntry(ctx, left.Inode, "original", right.Inode, "moved"); err != nil {
						failures <- err
						return
					}
					if _, err := ns.RenameEntry(ctx, right.Inode, "moved", left.Inode, "original"); err != nil {
						failures <- err
						return
					}
				}
				if removed, err := ns.Unlink(ctx, left.Inode, "original", UnlinkAny); err != nil || removed.Inode != 0 {
					failures <- fmt.Errorf("unlink canonical: removed=%d err=%v", removed.Inode, err)
				}
			})
			close(start)
			workers.Wait()
			close(failures)
			for err := range failures {
				t.Error(err)
			}
			if t.Failed() {
				return
			}
			got, current, err := ns.GetChunk(file.Inode, 0)
			wantRef := ref
			wantRef.Hash = chunk.Hash(fmt.Appendf(nil, "replacement-%d", count-1))
			if err != nil || current != wantRef || got.Size != file.Size || got.Kind != KindFile || got.GID != file.GID || got.Mode != 0o600+count-1 || got.UID != count-1 || !got.ModTime.Equal(stamp.Add((count-1)*time.Second)) || got.Parent != right.Inode || got.Name != "alias" || got.Nlink != 1 {
				t.Fatalf("interleaved update lost data, attrs or names: entry=%+v ref=%+v err=%v", got, current, err)
			}
			assertHardlinkNameMissing(t, ns, left.Inode, "original")
			assertHardlinkNameMissing(t, ns, right.Inode, "moved")
			want := ns.Snapshot()
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			_, reopened := openHardlinkMetadata(t, options)
			assertHardlinkSnapshot(t, reopened.Snapshot(), want)
		})
	}
}

type rejectingAttributeAsyncEngine struct {
	Engine
	failure error
	called  bool
}

func (engine *rejectingAttributeAsyncEngine) UpdateAsync(context.Context, func(Tx) error) error {
	engine.called = true
	return engine.failure
}

func TestUpdateAttributesDoesNotPublishRejectedAsyncMutation(t *testing.T) {
	ctx := context.Background()
	engine := NewMemoryEngine()
	defer engine.Close()
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	file := createHardlinkEntry(t, ns, 1, "file", KindFile)
	before := ns.Snapshot()
	rejected := &rejectingAttributeAsyncEngine{Engine: engine, failure: errors.New("async queue rejected update")}
	ns.store.Engine = rejected
	mode := uint32(0)
	if _, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{Mode: &mode}); !errors.Is(err, rejected.failure) || !rejected.called {
		t.Fatalf("async rejection was not returned: called=%t err=%v", rejected.called, err)
	}
	assertHardlinkSnapshot(t, ns.Snapshot(), before)
	persisted, err := (&EngineStore{Engine: engine}).Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertHardlinkSnapshot(t, persisted, before)
}

func TestUpdateAttributesAcceptedAsyncMutationSurvivesCancellation(t *testing.T) {
	options := hardlinkMetadataOptions(t, EngineBolt)
	options.SyncPolicy = SyncNever
	engine, ns := openHardlinkMetadata(t, options)
	bolt := engine.(*BoltEngine)
	ctx := context.Background()
	file := createHardlinkEntry(t, ns, 1, "file", KindFile)
	if err := bolt.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var enteredOnce, releasedOnce sync.Once
	unblock := func() { releasedOnce.Do(func() { close(release) }) }
	defer unblock()
	if err := bolt.UpdateAsync(ctx, func(Tx) error {
		enteredOnce.Do(func() { close(entered) })
		<-release
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("async writer did not reach the gate")
	}
	caller, cancel := context.WithCancel(ctx)
	defer cancel()
	mode, uid, gid := uint32(0o640), uint32(1001), uint32(1002)
	stamp := time.Unix(1700000000, 123456789).UTC()
	accepted, err := ns.UpdateAttributes(caller, file.Inode, AttributeUpdate{Mode: &mode, UID: &uid, GID: &gid, ModTime: &stamp})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	// The caller owns these pointers. Mutation after return cannot alter the
	// queued callback, even though the native writer has not reached it yet.
	mode, uid, gid, stamp = 0, 0, 0, time.Time{}
	laterGID := uint32(2002)
	later, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{GID: &laterGID})
	if err != nil {
		t.Fatal(err)
	}
	if !later.ChangeTime.After(accepted.ChangeTime) {
		t.Fatal("later ownership request did not advance ctime")
	}
	want := ns.Snapshot()
	expected := accepted
	expected.GID, expected.ChangeTime = laterGID, later.ChangeTime
	if current := want.Entries[file.Inode]; !reflect.DeepEqual(current, expected) {
		t.Fatalf("queued update changed RAM attributes: got=%+v want=%+v", current, expected)
	}
	unblock()
	syncContext, stopSync := context.WithTimeout(ctx, 5*time.Second)
	defer stopSync()
	if err := bolt.Sync(syncContext); err != nil {
		t.Fatal(err)
	}
	if err := bolt.Close(); err != nil {
		t.Fatal(err)
	}
	_, reopened := openHardlinkMetadata(t, options)
	assertHardlinkSnapshot(t, reopened.Snapshot(), want)
}
