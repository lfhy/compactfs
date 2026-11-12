package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

func TestXattrPersistenceAliasesAndOrphanAcrossEngines(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble, EngineNative} {
		t.Run(kind, func(t *testing.T) {
			options := hardlinkMetadataOptions(t, kind)
			engine, ns := openHardlinkMetadata(t, options)
			file := createHardlinkEntry(t, ns, 1, "file", KindFile)
			want := make(map[string][]byte)
			for i := 0; i < 1000; i++ {
				name := fmt.Sprintf("user.key%04d", i)
				value := bytes.Repeat([]byte{byte(i)}, 128)
				if err := ns.SetXattr(ctx, file.Inode, name, value, XattrCreate); err != nil {
					t.Fatal(i, err)
				}
				want[name] = bytes.Clone(value)
				value[0] ^= 0xff // the caller cannot mutate a queued callback's value
			}
			for name, value := range map[string][]byte{"user.raw/\xff": bytes.Repeat([]byte{0xff, 0}, 32768), "user.empty": {}, "trusted.opaque": {0, 0xfe}, "security.label": []byte("label")} {
				if err := ns.SetXattr(ctx, file.Inode, name, value, 0); err != nil {
					t.Fatal(err)
				}
				want[name] = value
			}
			alias, err := ns.Link(ctx, file.Inode, 1, "alias")
			if err != nil || alias.Xattrs != nil {
				t.Fatal("link must return bounded attributes", err)
			}
			full, err := ns.Get(file.Inode)
			if err != nil || !reflect.DeepEqual(full.Xattrs, want) {
				t.Fatal("full inode xattrs mismatch", err)
			}
			full.Xattrs["user.key0000"][0] ^= 0xff
			delete(full.Xattrs, "security.label")
			snapshot := ns.Snapshot()
			snapshot.Entries[file.Inode].Xattrs["user.key0001"][0] ^= 0xff
			got, _ := ns.Get(file.Inode)
			if !reflect.DeepEqual(got.Xattrs, want) {
				t.Fatal("caller changed immutable namespace xattrs")
			}
			value, err := ns.GetXattr(ctx, file.Inode, "user.raw/\xff")
			if err != nil || !bytes.Equal(value, want["user.raw/\xff"]) {
				t.Fatal("opaque value", err)
			}
			value[0] ^= 0xff
			assertXattrValue(t, ns, file.Inode, "user.raw/\xff", want["user.raw/\xff"])
			names, err := ns.ListXattr(ctx, file.Inode)
			if err != nil {
				t.Fatal(err)
			}
			var wantNames []byte
			for _, name := range sortedXattrNames(want) {
				wantNames = append(wantNames, name...)
				wantNames = append(wantNames, 0)
			}
			if !bytes.Equal(names, wantNames) {
				t.Fatal("list must sort raw bytes and preserve names")
			}
			attr, err := ns.LookupAttr(1, "alias")
			if err != nil || attr.Xattrs != nil {
				t.Fatal("LookupAttr exposes xattrs", err)
			}
			attr, _, err = ns.GetChunk(file.Inode, 0)
			if err != nil || attr.Xattrs != nil {
				t.Fatal("GetChunk exposes xattrs", err)
			}
			attr, _, err = ns.GetAttrSnapshot(file.Inode)
			if err != nil || attr.Xattrs != nil {
				t.Fatal("GetAttrSnapshot exposes xattrs", err)
			}
			attr, err = ns.AttrWithWrite(file.Inode, 0, ns.NewWriteStamp())
			if err != nil || attr.Xattrs != nil {
				t.Fatal("AttrWithWrite exposes xattrs", err)
			}
			page, err := ns.ReadDirPage(ctx, 1, "", 8)
			if err != nil {
				t.Fatal(err)
			}
			for _, entry := range page {
				if entry.Xattrs != nil {
					t.Fatal("directory page exposes xattrs")
				}
			}
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			engine, ns = openHardlinkMetadata(t, options)
			got, err = ns.Get(file.Inode)
			if err != nil || !reflect.DeepEqual(got.Xattrs, want) {
				t.Fatal("reopen lost xattrs", err)
			}
			if _, err := ns.UnlinkRetained(ctx, 1, "file", UnlinkAny); err != nil {
				t.Fatal(err)
			}
			if _, err := ns.UnlinkRetained(ctx, 1, "alias", UnlinkAny); err != nil {
				t.Fatal(err)
			}
			assertXattrValue(t, ns, file.Inode, "user.empty", []byte{})
			if _, err := ns.ReapOrphan(ctx, file.Inode); err != nil {
				t.Fatal(err)
			}
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := ns.GetXattr(ctx, file.Inode, "user.empty"); !errors.Is(err, ErrNotFound) {
				t.Fatal(err)
			}
			if err := engine.View(ctx, func(tx ReadTx) error {
				return tx.ForEach([]byte(xattrsBucket), inodeKey(file.Inode), func(_, _ []byte) error { return errors.New("reaped inode retained xattr record") })
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func assertXattrValue(t *testing.T, ns *Namespace, inode uint64, name string, want []byte) {
	t.Helper()
	value, err := ns.GetXattr(context.Background(), inode, name)
	if err != nil || !bytes.Equal(value, want) {
		t.Fatalf("xattr %q: got %x want %x err=%v", name, value, want, err)
	}
}

func TestXattrValidationFlagsCapacityAndPreflight(t *testing.T) {
	ctx := context.Background()
	ns, err := OpenNamespace(ctx, NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	file := createHardlinkEntry(t, ns, 1, "file", KindFile)
	if err := ns.SetXattr(ctx, file.Inode, "user.exists", []byte("old"), 0); err != nil {
		t.Fatal(err)
	}
	cursor := enableChanges(t, ns, 32)
	before, _ := ns.Get(file.Inode)
	for _, test := range []struct {
		name  string
		value []byte
		flags uint32
		want  error
	}{
		{"", nil, 0, syscall.EINVAL}, {"user.\x00bad", nil, 0, syscall.EINVAL}, {strings.Repeat("x", 256), nil, 0, syscall.ERANGE},
		{"user.large", make([]byte, MaxXattrValueBytes+1), 0, syscall.E2BIG}, {"user.flags", nil, 3, syscall.EINVAL}, {"user.flags", nil, 4, syscall.EINVAL},
		{"user.missing", nil, XattrReplace, syscall.ENODATA}, {"user.exists", nil, XattrCreate, syscall.EEXIST},
	} {
		for _, check := range []bool{true, false} {
			var err error
			if check {
				err = ns.CheckSetXattr(ctx, file.Inode, test.name, test.value, test.flags)
			} else {
				err = ns.SetXattr(ctx, file.Inode, test.name, test.value, test.flags)
			}
			if !errors.Is(err, test.want) {
				t.Fatalf("set %q check=%t: %v want %v", test.name, check, err, test.want)
			}
		}
	}
	if err := ns.CheckRemoveXattr(ctx, file.Inode, "user.missing"); !errors.Is(err, syscall.ENODATA) {
		t.Fatal(err)
	}
	if err := ns.RemoveXattr(ctx, file.Inode, "user.missing"); !errors.Is(err, syscall.ENODATA) {
		t.Fatal(err)
	}
	if err := ns.CheckSetXattr(ctx, file.Inode, "user.exists", []byte("new"), XattrReplace); err != nil {
		t.Fatal(err)
	}
	if err := ns.CheckRemoveXattr(ctx, file.Inode, "user.exists"); err != nil {
		t.Fatal(err)
	}
	after, _ := ns.Get(file.Inode)
	if !reflect.DeepEqual(before, after) {
		t.Fatal("rejected/preflight operation changed inode")
	}
	changes, err := ns.ReadChanges(cursor, 32)
	if err != nil || len(changes.Batches) != 0 {
		t.Fatal("rejected/preflight operation published changes", changes, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := ns.SetXattr(cancelled, file.Inode, "user.exists", nil, 0); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := ns.RemoveXattr(cancelled, file.Inode, "user.exists"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := ns.GetXattr(cancelled, file.Inode, "user.exists"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := ns.ListXattr(cancelled, file.Inode); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := ns.RemoveXattr(ctx, file.Inode, "user.exists"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < MaxXattrTotalValueBytes/MaxXattrValueBytes; i++ {
		if err := ns.SetXattr(ctx, file.Inode, fmt.Sprintf("user.full%02d", i), make([]byte, MaxXattrValueBytes), 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := ns.SetXattr(ctx, file.Inode, "user.overflow", []byte{1}, 0); !errors.Is(err, syscall.ENOSPC) {
		t.Fatal(err)
	}
	if err := ns.SetXattr(ctx, file.Inode, "user.full00", []byte{1}, XattrReplace); err != nil {
		t.Fatal(err)
	}
	if err := ns.SetXattr(ctx, file.Inode, "user.overflow", []byte{1}, 0); err != nil {
		t.Fatal(err)
	}
	// Seed bounded count in one complete image; storage capacity is independent
	// of list response capacity, and empty values still consume one name.
	image := ns.Snapshot()
	entry := image.Entries[file.Inode]
	entry.Xattrs = make(map[string][]byte, MaxXattrCount)
	for i := 0; i < MaxXattrCount; i++ {
		entry.Xattrs[fmt.Sprintf("user.long_attribute_name_%04d", i)] = []byte{}
	}
	image.Entries[file.Inode] = entry
	if err := ns.store.Save(ctx, image); err != nil {
		t.Fatal(err)
	}
	if err := ns.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ns.SetXattr(ctx, file.Inode, "user.extra", nil, 0); !errors.Is(err, syscall.ENOSPC) {
		t.Fatal(err)
	}
	if _, err := ns.ListXattr(ctx, file.Inode); !errors.Is(err, syscall.E2BIG) {
		t.Fatal(err)
	}
	if err := ns.RemoveXattr(ctx, file.Inode, "user.long_attribute_name_0000"); err != nil {
		t.Fatal(err)
	}
	if err := ns.SetXattr(ctx, file.Inode, "user.extra", nil, 0); err != nil {
		t.Fatal(err)
	}
}

func TestXattrStaleUpdatesWriteTimesAndExplicitRestore(t *testing.T) {
	ctx := context.Background()
	ns, err := OpenNamespace(ctx, NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	file := createHardlinkEntry(t, ns, 1, "file", KindFile)
	old, _ := ns.Get(file.Inode)
	stamp := ns.ReplayWriteStamp(time.Unix(10, 0), time.Unix(11, 0))
	if err := ns.SetXattr(ctx, file.Inode, "user.new", []byte("current"), 0); err != nil {
		t.Fatal(err)
	}
	afterSet, _ := ns.Get(file.Inode)
	if !afterSet.ChangeTime.After(old.ChangeTime) || !afterSet.ModTime.Equal(old.ModTime) || !afterSet.AccessTime.Equal(old.AccessTime) {
		t.Fatal("xattr changed wrong times")
	}
	if err := ns.Update(ctx, old); err != nil {
		t.Fatal(err)
	}
	if _, err := ns.Modify(ctx, file.Inode, func(e *Entry) error { e.Xattrs = map[string][]byte{"user.stale": []byte("bad")}; return nil }); err != nil {
		t.Fatal(err)
	}
	assertXattrValue(t, ns, file.Inode, "user.new", []byte("current"))
	// Test delayed data commit against the last metadata mutation, whose ctime
	// order is newer than the write stamp even when its wall time was older.
	current, _ := ns.Get(file.Inode)
	ref := chunk.Ref{Hash: chunk.Hash([]byte("x")), RawSize: 1, StoredSize: 1, Codec: "raw"}
	if _, err := ns.UpdateFileChunk(ctx, file.Inode, FileChunkUpdate{Size: 1, Count: 1, Index: 0, Ref: ref, WriteStamp: stamp}); err != nil {
		t.Fatal(err)
	}
	got, _ := ns.Get(file.Inode)
	if !got.ChangeTime.Equal(current.ChangeTime) {
		t.Fatal("old chunk publication overwrote xattr/metadata ctime")
	}
	assertXattrValue(t, ns, file.Inode, "user.new", []byte("current"))
	source := Entry{Mode: 0644, UID: 99, GID: 88, AccessTime: time.Unix(-1, 2).UTC(), ModTime: time.Unix(0, 3).UTC(), Xattrs: map[string][]byte{"user.historical": []byte("past")}}
	restored, err := ns.RestoreAttributes(ctx, file.Inode, source)
	if err != nil || restored.Xattrs != nil || restored.Chunks != nil {
		t.Fatal(restored, err)
	}
	got, _ = ns.Get(file.Inode)
	if !reflect.DeepEqual(got.Xattrs, source.Xattrs) || got.Size != 1 || len(got.Chunks) != 1 || got.Mode != source.Mode || !got.AccessTime.Equal(source.AccessTime) || !got.ModTime.Equal(source.ModTime) {
		t.Fatal("explicit restore did not atomically preserve data and replace attributes")
	}
	if _, err := ns.GetXattr(ctx, file.Inode, "user.new"); !errors.Is(err, syscall.ENODATA) {
		t.Fatal(err)
	}
}

func TestXattrReadersProgressAndFailedAcceptanceDoesNotPublish(t *testing.T) {
	for _, kind := range []string{EngineBolt, EnginePebble, EngineNative} {
		for _, operation := range []string{"set", "remove", "restore"} {
			for _, outcome := range []string{"commit", "rollback", "cancel"} {
				t.Run(kind+"/"+operation+"/"+outcome, func(t *testing.T) {
					ctx := context.Background()
					engine, ns := openHardlinkMetadata(t, hardlinkMetadataOptions(t, kind))
					file := createHardlinkEntry(t, ns, 1, "file", KindFile)
					if err := ns.SetXattr(ctx, file.Inode, "user.key", []byte("old"), 0); err != nil {
						t.Fatal(err)
					}
					if err := engine.(Syncer).Sync(ctx); err != nil {
						t.Fatal(err)
					}
					before, _ := ns.Get(file.Inode)
					cursor := enableChanges(t, ns, 8)
					gate := newMetadataCommitGate(t)
					defer gate.unblock()
					if outcome == "rollback" {
						gate.fail = errors.New("injected xattr rollback")
					}
					ns.store.Engine = &pausedMetadataEngine{Engine: engine, gate: gate}
					request, cancel := context.WithCancel(ctx)
					defer cancel()
					done := make(chan error, 1)
					go func() {
						if operation == "set" {
							done <- ns.SetXattr(request, file.Inode, "user.key", []byte("new"), 0)
						} else if operation == "remove" {
							done <- ns.RemoveXattr(request, file.Inode, "user.key")
						} else {
							_, err := ns.RestoreAttributes(request, file.Inode, Entry{Mode: 0600, Xattrs: map[string][]byte{"user.restored": []byte("restored")}})
							done <- err
						}
					}()
					<-gate.entered
					readDone := make(chan error, 1)
					go func() {
						value, err := ns.GetXattr(ctx, file.Inode, "user.key")
						if err == nil && string(value) != "old" {
							err = errors.New("unaccepted xattr visible")
						}
						if err == nil {
							_, err = ns.LookupAttr(1, "file")
						}
						readDone <- err
					}()
					select {
					case err := <-readDone:
						if err != nil {
							t.Fatal(err)
						}
					case <-time.After(2 * time.Second):
						t.Fatal("RAM readers blocked by engine acceptance")
					}
					if outcome == "cancel" {
						cancel()
					} else {
						gate.unblock()
					}
					err := <-done
					gate.unblock()
					if outcome == "commit" {
						if err != nil {
							t.Fatal(err)
						}
					} else {
						if err == nil {
							t.Fatal("failed mutation returned success")
						}
						got, _ := ns.Get(file.Inode)
						if !reflect.DeepEqual(got, before) {
							t.Fatal("failed mutation published metadata")
						}
					}
					changes, err := ns.ReadChanges(cursor, 8)
					wantChanges := 0
					if outcome == "commit" {
						wantChanges = 1
					}
					if err != nil || len(changes.Batches) != wantChanges {
						t.Fatal("xattr publication event boundary", changes, err)
					}
					if err := engine.(Syncer).Sync(ctx); err != nil {
						t.Fatal(err)
					}
					reopened, err := OpenNamespace(ctx, engine)
					if err != nil {
						t.Fatal(err)
					}
					if outcome != "commit" {
						got, _ := reopened.Get(file.Inode)
						if !reflect.DeepEqual(got, before) {
							t.Fatal("failed mutation persisted metadata")
						}
					} else if operation == "set" {
						assertXattrValue(t, reopened, file.Inode, "user.key", []byte("new"))
					} else if operation == "remove" {
						if _, err := reopened.GetXattr(ctx, file.Inode, "user.key"); !errors.Is(err, syscall.ENODATA) {
							t.Fatal(err)
						}
					} else {
						assertXattrValue(t, reopened, file.Inode, "user.restored", []byte("restored"))
					}
				})
			}
		}
	}
}

func TestXattrEntryHistoryEncodingAndSchemaRejection(t *testing.T) {
	ctx := context.Background()
	entry := Entry{Inode: 2, Parent: 1, Name: "file", Kind: KindFile, Mode: 0600, Xattrs: map[string][]byte{"user.\xff/name": {0xff, 0}, "user.empty": {}}}
	data, err := encodeEntry(entry)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeEntry(data)
	if err != nil || !reflect.DeepEqual(decoded.Xattrs, entry.Xattrs) {
		t.Fatal(decoded, err)
	}
	for i := 0; i < 10; i++ {
		again, err := encodeEntry(entry)
		if err != nil || !bytes.Equal(data, again) {
			t.Fatal("nondeterministic xattr encoding", err)
		}
	}
	metadata, err := encodeEntryMetadata(entry)
	if err != nil {
		t.Fatal(err)
	}
	bounded, err := decodeEntry(metadata)
	if err != nil || bounded.Xattrs != nil {
		t.Fatal("inode metadata duplicated attribute payload", err)
	}
	for _, truncated := range [][]byte{data[:len(data)-1], append(bytes.Clone(data), 0)} {
		if _, err := decodeEntry(truncated); err == nil {
			t.Fatal("accepted malformed xattr entry")
		}
	}
	version := HistoryVersion{ID: 1, Time: time.Now().UTC(), Path: "/file", Operation: "setxattr", Entry: entry}
	blob, err := version.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var history HistoryVersion
	if err := history.UnmarshalBinary(blob); err != nil || !reflect.DeepEqual(history.Entry.Xattrs, entry.Xattrs) {
		t.Fatal(history, err)
	}
	copy(blob[:8], "CPFSHV05")
	if err := history.UnmarshalBinary(blob); err == nil {
		t.Fatal("accepted old history encoding")
	}
	engine := NewMemoryEngine()
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Update(ctx, func(tx Tx) error {
		var old [8]byte
		binary.BigEndian.PutUint64(old[:], 6)
		return tx.Put([]byte(stateBucket), []byte(stateVersion), old[:])
	}); err != nil {
		t.Fatal(err)
	}
	if err := ns.Load(ctx); err == nil {
		t.Fatal("accepted old metadata schema")
	}
}

type xattrShapeEngine struct {
	Engine
	inode         uint64
	key           []byte
	puts, deletes int
}
type xattrShapeTx struct {
	Tx
	owner *xattrShapeEngine
}

func (e *xattrShapeEngine) Update(ctx context.Context, fn func(Tx) error) error {
	return e.Engine.Update(ctx, func(tx Tx) error { return fn(xattrShapeTx{tx, e}) })
}
func (tx xattrShapeTx) Get(_, _ []byte) ([]byte, error) {
	return nil, errors.New("xattr mutation read metadata")
}
func (tx xattrShapeTx) ForEach(_, _ []byte, _ func([]byte, []byte) error) error {
	return errors.New("xattr mutation scanned metadata")
}
func (tx xattrShapeTx) Put(bucket, key, value []byte) error {
	if bytes.Equal(bucket, []byte(entriesBucket)) && bytes.Equal(key, inodeKey(tx.owner.inode)) {
		entry, err := decodeEntry(value)
		if err != nil || len(value) > 512 || len(entry.Chunks) != 0 || len(entry.Xattrs) != 0 {
			return errors.New("xattr inode record included payload")
		}
	} else if !bytes.Equal(bucket, []byte(xattrsBucket)) || !bytes.Equal(key, tx.owner.key) {
		return errors.New("xattr mutation touched unrelated record")
	}
	tx.owner.puts++
	return tx.Tx.Put(bucket, key, value)
}
func (tx xattrShapeTx) Delete(bucket, key []byte) error {
	if !bytes.Equal(bucket, []byte(xattrsBucket)) || !bytes.Equal(key, tx.owner.key) {
		return errors.New("xattr mutation deleted unrelated record")
	}
	tx.owner.deletes++
	return tx.Tx.Delete(bucket, key)
}

func TestXattrMutationsWriteOnlyOneValueAndBoundedInode(t *testing.T) {
	ctx := context.Background()
	engine := NewMemoryEngine()
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	file := createHardlinkEntry(t, ns, 1, "file", KindFile)
	// Virtual refs are only a RAM complexity probe; no file data or disk I/O.
	ns.mu.Lock()
	entry := ns.snapshot.Entries[file.Inode]
	entry.Chunks = make([]chunk.Ref, 65536)
	ns.snapshot.Entries[file.Inode] = entry
	ns.mu.Unlock()
	guard := &xattrShapeEngine{Engine: engine, inode: file.Inode, key: xattrKey(file.Inode, "user.large")}
	ns.store.Engine = guard
	if err := ns.SetXattr(ctx, file.Inode, "user.large", make([]byte, MaxXattrValueBytes), 0); err != nil {
		t.Fatal(err)
	}
	if guard.puts != 2 || guard.deletes != 0 {
		t.Fatal("set transaction shape", guard.puts, guard.deletes)
	}
	guard.puts, guard.deletes = 0, 0
	if err := ns.RemoveXattr(ctx, file.Inode, "user.large"); err != nil {
		t.Fatal(err)
	}
	if guard.puts != 1 || guard.deletes != 1 {
		t.Fatal("remove transaction shape", guard.puts, guard.deletes)
	}
	ns.mu.RLock()
	count := len(ns.snapshot.Entries[file.Inode].Chunks)
	ns.mu.RUnlock()
	if count != 65536 {
		t.Fatal("xattr changed virtual manifest")
	}
}

func TestXattrSaveApplyRestoreAndFinalRemoval(t *testing.T) {
	ctx := context.Background()
	engine := NewMemoryEngine()
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	source := createHardlinkEntry(t, ns, 1, "source", KindFile)
	if err := ns.SetXattr(ctx, source.Inode, "user.source", []byte{0xff}, 0); err != nil {
		t.Fatal(err)
	}
	image := ns.Snapshot()
	if err := ns.SetXattr(ctx, source.Inode, "user.extra", []byte("remove on save"), 0); err != nil {
		t.Fatal(err)
	}
	if err := ns.store.Save(ctx, image); err != nil {
		t.Fatal(err)
	}
	if err := ns.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := ns.GetXattr(ctx, source.Inode, "user.extra"); !errors.Is(err, syscall.ENODATA) {
		t.Fatal("Save retained deleted xattr", err)
	}
	complete, _ := ns.Get(source.Inode)
	complete.Xattrs = map[string][]byte{"user.apply": []byte("full")}
	if err := ns.store.Apply(ctx, []Entry{complete}, nil, 0); err != nil {
		t.Fatal(err)
	}
	if err := ns.Load(ctx); err != nil {
		t.Fatal(err)
	}
	assertXattrValue(t, ns, source.Inode, "user.apply", []byte("full"))
	if _, err := ns.GetXattr(ctx, source.Inode, "user.source"); !errors.Is(err, syscall.ENODATA) {
		t.Fatal("complete Apply retained old attr", err)
	}
	version, err := ns.store.RecordHistory(ctx, []HistoryVersion{{Operation: "unlink", Path: "/source", Entry: complete}}, HistoryRetention{})
	if err != nil {
		t.Fatal(err)
	}
	complete.Xattrs["user.apply"][0] = 'X'
	history, err := ns.store.HistoryVersion(ctx, version[0].ID)
	if err != nil || string(history.Entry.Xattrs["user.apply"]) != "full" {
		t.Fatal("history borrowed caller bytes", err)
	}
	target := createHardlinkEntry(t, ns, 1, "target", KindFile)
	if err := ns.SetXattr(ctx, target.Inode, "user.displaced", []byte("gone"), 0); err != nil {
		t.Fatal(err)
	}
	restored, displaced, err := ns.RestoreEntry(ctx, history.Entry, 1, "target", true)
	if err != nil || displaced.Inode != target.Inode {
		t.Fatal(restored, displaced, err)
	}
	assertXattrValue(t, ns, restored.Inode, "user.apply", []byte("full"))
	if err := ns.Load(ctx); err != nil {
		t.Fatal(err)
	}
	assertXattrValue(t, ns, restored.Inode, "user.apply", []byte("full"))
	for _, inode := range []uint64{restored.Inode, source.Inode} {
		if err := ns.Remove(ctx, inode); err != nil {
			t.Fatal(err)
		}
	}
	if err := engine.View(ctx, func(tx ReadTx) error {
		return tx.ForEach([]byte(xattrsBucket), nil, func(_, _ []byte) error { return errors.New("final unlink/restore replacement retained xattr record") })
	}); err != nil {
		t.Fatal(err)
	}
}

type xattrReplicatedTestEngine struct {
	Engine
	follower Engine
	seq      uint64
}

func (e *xattrReplicatedTestEngine) Update(ctx context.Context, fn func(Tx) error) error {
	data, err := PrepareReplication(ctx, e.Engine, fn)
	if err != nil {
		return err
	}
	e.seq++
	if err := ApplyReplication(ctx, e.Engine, "xattrs", e.seq, data); err != nil {
		return err
	}
	return ApplyReplication(ctx, e.follower, "xattrs", e.seq, data)
}

func TestXattrDeterministicReplicationAndLegacyBatchRejection(t *testing.T) {
	ctx := context.Background()
	leader, follower := NewMemoryEngine(), NewMemoryEngine()
	engine := &xattrReplicatedTestEngine{Engine: leader, follower: follower}
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	file := createHardlinkEntry(t, ns, 1, "file", KindFile)
	for name, value := range map[string][]byte{"user.\xff/name": {0, 0xff}, "user.empty": {}} {
		if err := ns.SetXattr(ctx, file.Inode, name, value, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := ns.RemoveXattr(ctx, file.Inode, "user.empty"); err != nil {
		t.Fatal(err)
	}
	remote, err := OpenNamespace(ctx, follower)
	if err != nil {
		t.Fatal(err)
	}
	assertHardlinkSnapshot(t, remote.Snapshot(), ns.Snapshot())
	if ns.VolumeID() != remote.VolumeID() {
		t.Fatal("replication changed volume identity")
	}
	if err := ApplyReplication(ctx, NewMemoryEngine(), "old", 1, []byte(`{"version":4,"operations":[]}`)); err == nil {
		t.Fatal("accepted old replication batch")
	}
}

func TestXattrLoadRejectsOrphanedMalformedAndOversizeRecords(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct{ key, value []byte }{
		{[]byte{0}, nil}, {xattrKey(999, "user.absent"), nil}, {xattrKey(1, "user.\x00bad"), nil}, {xattrKey(1, strings.Repeat("x", 256)), nil}, {xattrKey(1, "user.large"), make([]byte, MaxXattrValueBytes+1)},
	} {
		engine := NewMemoryEngine()
		ns, err := OpenNamespace(ctx, engine)
		if err != nil {
			t.Fatal(err)
		}
		if err := engine.Update(ctx, func(tx Tx) error { return tx.Put([]byte(xattrsBucket), tc.key, tc.value) }); err != nil {
			t.Fatal(err)
		}
		if err := ns.Load(ctx); err == nil {
			t.Fatal("accepted invalid xattr record")
		}
	}
}

type deferredXattrEngine struct {
	Engine
	pending []func(Tx) error
}

func (e *deferredXattrEngine) UpdateAsync(ctx context.Context, fn func(Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.pending = append(e.pending, fn)
	return nil
}
func (e *deferredXattrEngine) drain(ctx context.Context) error {
	for len(e.pending) != 0 {
		if err := e.Engine.Update(ctx, e.pending[0]); err != nil {
			return err
		}
		e.pending = e.pending[1:]
	}
	return nil
}

func TestXattrAcceptedCallbacksOwnImmutableValuesAfterReturn(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryEngine()
	ns, err := OpenNamespace(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	file := createHardlinkEntry(t, ns, 1, "file", KindFile)
	engine := &deferredXattrEngine{Engine: base}
	ns.store.Engine = engine
	value := []byte("set-value")
	if err := ns.SetXattr(ctx, file.Inode, "user.set", value, 0); err != nil {
		t.Fatal(err)
	}
	value[0] = 'X'
	source := Entry{Mode: 0600, Xattrs: map[string][]byte{"user.restored": []byte("restored-value")}}
	attr, err := ns.RestoreAttributes(ctx, file.Inode, source)
	if err != nil || attr.Xattrs != nil {
		t.Fatal(attr, err)
	}
	source.Xattrs["user.restored"][0] = 'X'
	if err := engine.drain(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenNamespace(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	assertXattrValue(t, reopened, file.Inode, "user.restored", []byte("restored-value"))
	if _, err := reopened.GetXattr(ctx, file.Inode, "user.set"); !errors.Is(err, syscall.ENODATA) {
		t.Fatal("restore kept old xattr", err)
	}
	// A later remove cannot mutate the map or bytes borrowed by an earlier
	// accepted set callback, even before either callback has executed.
	if err := ns.SetXattr(ctx, file.Inode, "user.sequence", []byte("one"), 0); err != nil {
		t.Fatal(err)
	}
	if err := ns.RemoveXattr(ctx, file.Inode, "user.sequence"); err != nil {
		t.Fatal(err)
	}
	if err := engine.drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.GetXattr(ctx, file.Inode, "user.sequence"); !errors.Is(err, syscall.ENODATA) {
		t.Fatal(err)
	}
}
