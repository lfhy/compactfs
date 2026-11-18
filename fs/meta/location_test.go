package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"reflect"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	fsformat "github.com/lfhy/compactfs/fs/format"
)

func locatedMetadataReferences(t *testing.T) []chunk.Ref {
	t.Helper()
	makeRef := func(data []byte, volume string) chunk.Ref {
		hash := chunk.Hash(data)
		return chunk.Ref{Hash: hash, RawSize: int64(len(data)), StoredSize: int64(len(data)), Codec: "raw", DataVolumeID: chunk.Hash([]byte(volume)), EncodedHash: hash}
	}
	left, right := bytes.Repeat([]byte{1}, 2048), bytes.Repeat([]byte{2}, 2048)
	parent, err := chunk.ManifestReference(chunk.Hash(append(append([]byte(nil), left...), right...)), 4096,
		[]chunk.Ref{makeRef(left, "left-volume"), makeRef(right, "right-volume")})
	if err != nil {
		t.Fatal(err)
	}
	return []chunk.Ref{makeRef(bytes.Repeat([]byte{3}, 4096), "fixed-volume"), parent}
}

func TestLocatedReferencesPersistHistoryAndReopen(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble, EngineNative} {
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
			file := createHardlinkEntry(t, ns, 1, "located", KindFile)
			file.Size, file.Chunks = 8192, locatedMetadataReferences(t)
			if err := ns.Update(ctx, file); err != nil {
				t.Fatal(err)
			}
			versions, err := ns.Store().RecordHistory(ctx, []HistoryVersion{{Operation: "write", Path: "/located", Entry: file,
				Patches: []HistoryPatch{{Offset: 10, DataOffset: 20, Length: 30, Ref: file.Chunks[0]}}}}, HistoryRetention{})
			if err != nil {
				t.Fatal(err)
			}
			if err := engine.(Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			_, reopened := openHardlinkMetadata(t, options)
			got, err := reopened.Get(file.Inode)
			if err != nil || !reflect.DeepEqual(got.Chunks, file.Chunks) {
				t.Fatalf("located refs changed on reopen: %+v %v", got.Chunks, err)
			}
			history, err := reopened.Store().HistoryVersion(ctx, versions[0].ID)
			if err != nil || !reflect.DeepEqual(history.Entry.Chunks, file.Chunks) || history.Patches[0].Ref != file.Chunks[0] {
				t.Fatalf("history lost a locator: %+v %v", history, err)
			}
			for _, ref := range got.Chunks {
				leaves, err := chunk.LeafRefs(ref)
				if err != nil {
					t.Fatal(err)
				}
				for _, leaf := range leaves {
					if leaf.DataVolumeID == "" || leaf.EncodedHash == "" {
						t.Fatal("CDC or fixed locator was discarded")
					}
				}
			}
		})
	}
}

func TestLocatedReferenceReplicationPersistsExactBytes(t *testing.T) {
	ctx := context.Background()
	options := hardlinkMetadataOptions(t, EngineNative)
	engine, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	refs := locatedMetadataReferences(t)
	key := chunkKey(2, 0)
	encoded, err := encodeChunkRef(refs[0])
	if err != nil {
		t.Fatal(err)
	}
	payload, err := PrepareReplication(ctx, engine, func(tx Tx) error {
		return tx.Put([]byte(chunksBucket), key, encoded)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ApplyReplication(ctx, engine, "namespace", 12, payload); err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	engine, err = Open(options)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.View(ctx, func(tx ReadTx) error {
		value, err := tx.Get([]byte(chunksBucket), key)
		if err != nil {
			return err
		}
		ref, err := decodeChunkRef(value)
		if err != nil || ref != refs[0] || !bytes.Equal(value, encoded) {
			t.Fatalf("replicated locator changed: %+v %v", ref, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if seq, err := ReadReplicatedSequence(ctx, engine, "namespace"); err != nil || seq != 12 {
		t.Fatal(seq, err)
	}
}

func TestLocatedReferenceRejectsPartialAndCorruptFields(t *testing.T) {
	valid := locatedMetadataReferences(t)[0]
	for name, mutate := range map[string]func(*chunk.Ref){
		"missing volume": func(r *chunk.Ref) { r.DataVolumeID = "" },
		"missing hash":   func(r *chunk.Ref) { r.EncodedHash = "" },
		"bad volume":     func(r *chunk.Ref) { r.DataVolumeID = "invalid" },
		"raw mismatch":   func(r *chunk.Ref) { r.EncodedHash = chunk.Hash([]byte("wrong")) },
		"staged":         func(r *chunk.Ref) { r.Codec = chunk.StagedCodec },
	} {
		t.Run(name, func(t *testing.T) {
			ref := valid
			mutate(&ref)
			if _, err := encodeChunkRef(ref); err == nil {
				t.Fatal("encoded invalid locator")
			}
			entry := Entry{Inode: 2, Parent: 1, Name: "bad", Kind: KindFile, Size: ref.RawSize, Chunks: []chunk.Ref{ref}}
			if _, err := encodeEntry(entry); err == nil {
				t.Fatal("encoded invalid inode locator")
			}
		})
	}
	encoded, err := encodeChunkRef(valid)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := bytes.Replace(encoded, []byte(valid.DataVolumeID), bytes.Repeat([]byte("z"), len(valid.DataVolumeID)), 1)
	if _, err := decodeChunkRef(corrupt); err == nil {
		t.Fatal("decoded corrupt locator")
	}
	for end := 0; end < len(encoded); end++ {
		if _, err := decodeChunkRef(encoded[:end]); err == nil {
			t.Fatalf("accepted truncated locator at %d", end)
		}
	}
}

func TestLocatedReferenceRejectsPreviousMetadataHistoryAndBatch(t *testing.T) {
	ctx := context.Background()
	engine := NewMemoryEngine()
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	file := createHardlinkEntry(t, ns, 1, "history", KindFile)
	file.Size, file.Chunks = 8192, locatedMetadataReferences(t)
	encoded, err := encodeHistory(HistoryVersion{ID: 1, Time: time.Now().UTC(), Operation: "write", Path: "/history", Entry: file})
	if err != nil {
		t.Fatal(err)
	}
	copy(encoded[:8], "CPFSHV06")
	if _, err := decodeHistory(encoded); err == nil {
		t.Fatal("accepted previous history encoding")
	}
	if err := ApplyReplication(ctx, engine, "namespace", 1, []byte(`{"version":5,"operations":[]}`)); err == nil {
		t.Fatal("accepted previous replication payload")
	}
	if _, err := NewMutationEvent("namespace", 1, []byte(`{"version":5,"operations":[]}`)); err == nil {
		t.Fatal("accepted previous eventual payload")
	}
	if err := engine.Update(ctx, func(tx Tx) error {
		var version [8]byte
		binary.BigEndian.PutUint64(version[:], 7)
		return tx.Put([]byte(stateBucket), []byte(stateVersion), version[:])
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenNamespace(ctx, engine); err == nil {
		t.Fatal("accepted previous metadata schema")
	}
}
