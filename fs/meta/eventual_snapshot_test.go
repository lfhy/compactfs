package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/zeebo/xxh3"
)

func TestMutationSnapshotCanonicalCatalogRoundTrip(t *testing.T) {
	ctx := context.Background()
	base, home, config := mutationSnapshotFixture(t, EngineNative)
	var first bytes.Buffer
	info, err := CaptureMutationSnapshot(ctx, base, config, &first, MutationSnapshotLimits{})
	if err != nil {
		t.Fatal(err)
	}
	if info.Bytes != uint64(first.Len()) || info.Records == 0 || info.Sequence != home.Sequence() {
		t.Fatalf("capture info %+v bytes=%d", info, first.Len())
	}
	// Native enumerates bucket names by its length-prefixed encoding, whereas
	// bbolt enumerates raw names. The logical stream must not depend on this.
	mirror := openEventualRangeEngine(t, EngineBolt)
	if err := copyRecords(ctx, base, mirror); err != nil {
		t.Fatal(err)
	}
	var second bytes.Buffer
	other, err := CaptureMutationSnapshot(ctx, mirror, config, &second, MutationSnapshotLimits{})
	if err != nil || other != info || !bytes.Equal(first.Bytes(), second.Bytes()) {
		t.Fatalf("engine-dependent snapshot info=%+v other=%+v err=%v", info, other, err)
	}
	for _, kind := range []string{EngineNative, EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			options := Options{Path: filepath.Join(t.TempDir(), "replica"), Engine: kind, SyncPolicy: SyncNever}
			result, err := InstallMutationSnapshot(ctx, bytes.NewReader(first.Bytes()), config, options, MutationSnapshotLimits{MaxBytes: int64(first.Len()), MaxRecords: info.Records})
			if err != nil || !result.Published || !result.Durable || result.Info != info {
				t.Fatalf("install %+v err=%v", result, err)
			}
			target, err := Open(options)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = target.Close() })
			if err := InitMutationReplica(ctx, target, config); err != nil {
				t.Fatal(err)
			}
			receipt, found, err := ReadMutationSnapshotReceipt(ctx, target, config.Domain)
			if err != nil || !found || receipt != info {
				t.Fatalf("receipt %+v found=%t err=%v", receipt, found, err)
			}
			assertMutationReplicaInitPosition(t, target, config, info.Sequence)
			if err := target.View(ctx, func(tx ReadTx) error {
				for _, bucket := range []string{homeSequenceBucket, mutationOutboxBucket, mutationOutboxStateBucket, mutationAckBucket, mutationAppliedBucket, string(replicatedMarkerBucket)} {
					if err := tx.ForEach([]byte(bucket), nil, func([]byte, []byte) error { return fmt.Errorf("copied control bucket %q", bucket) }); err != nil {
						return err
					}
				}
				_, err := tx.Get([]byte(stateBucket), []byte(stateVersion))
				if !errors.Is(err, ErrNotFound) {
					return fmt.Errorf("default scope unexpectedly initialized: %v", err)
				}
				value, err := tx.Get([]byte("z"), []byte{0, 255})
				if err != nil || !bytes.Equal(value, []byte{255, 0, 128}) {
					return fmt.Errorf("unknown binary extension changed: %x %v", value, err)
				}
				value, err = tx.Get([]byte("very-long-extension-bucket"), []byte("empty"))
				if err != nil || len(value) != 0 {
					return fmt.Errorf("empty extension value lost: %x %v", value, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			sourceNames, err := ReadNamespaces(ctx, base)
			if err != nil {
				t.Fatal(err)
			}
			targetNames, err := ReadNamespaces(ctx, target)
			if err != nil || !reflect.DeepEqual(sourceNames, targetNames) {
				t.Fatalf("catalog=%v want=%v err=%v", targetNames, sourceNames, err)
			}
			for _, id := range []string{"team-a", "team-ab"} {
				sourceScope, _ := Scope(base, id)
				targetScope, _ := Scope(target, id)
				want, err := (&EngineStore{Engine: sourceScope}).Load(ctx)
				if err != nil {
					t.Fatal(err)
				}
				got, err := (&EngineStore{Engine: targetScope}).Load(ctx)
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("scope %s mismatch err=%v", id, err)
				}
				var wantHistory, gotHistory []HistoryVersion
				if err := (&EngineStore{Engine: sourceScope}).WalkHistory(ctx, func(v HistoryVersion) error { wantHistory = append(wantHistory, v); return nil }); err != nil {
					t.Fatal(err)
				}
				if err := (&EngineStore{Engine: targetScope}).WalkHistory(ctx, func(v HistoryVersion) error { gotHistory = append(gotHistory, v); return nil }); err != nil || !reflect.DeepEqual(gotHistory, wantHistory) {
					t.Fatalf("scope %s history mismatch: %v", id, err)
				}
			}
			// Receipt survives real reopen and remains the snapshot receipt after
			// the ordinary event stream advances beyond its baseline.
			if err := target.Close(); err != nil {
				t.Fatal(err)
			}
			target, err = Open(options)
			if err != nil {
				t.Fatal(err)
			}
			payload, err := PrepareReplication(ctx, target, func(tx Tx) error { return tx.Put([]byte("continued"), []byte("key"), []byte("S+1")) })
			if err != nil {
				t.Fatal(err)
			}
			event, err := NewHomeMutationEvent(config.Domain, config.HomeIncarnation, config.HomeEpoch, info.Sequence+1, payload)
			if err != nil {
				t.Fatal(err)
			}
			if err := ApplyMutationEvent(ctx, target, event); err != nil {
				t.Fatal(err)
			}
			receipt, found, err = ReadMutationSnapshotReceipt(ctx, target, config.Domain)
			if err != nil || !found || receipt != info {
				t.Fatalf("continued receipt %+v %t %v", receipt, found, err)
			}
		})
	}
}

func TestMutationSnapshotSequenceZero(t *testing.T) {
	for _, kind := range []string{EngineNative, EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			base := openEventualRangeEngine(t, kind)
			config := HomeConfig{Domain: "namespace", HomeIncarnation: "home", HomeEpoch: "epoch"}
			home, err := NewHomeWriter(ctx, base, config)
			if err != nil {
				t.Fatal(err)
			}
			defer home.Close()
			var stream bytes.Buffer
			limits := MutationSnapshotLimits{MaxBuckets: 1}
			info, err := CaptureMutationSnapshot(ctx, base, config, &stream, limits)
			if err != nil || info.Sequence != 0 || info.Records != 0 {
				t.Fatalf("empty capture %+v %v", info, err)
			}
			options := Options{Path: filepath.Join(t.TempDir(), "replica"), Engine: kind}
			result, err := InstallMutationSnapshot(ctx, &stream, config, options, limits)
			if err != nil || !result.Durable {
				t.Fatalf("empty install %+v %v", result, err)
			}
			target, err := Open(options)
			if err != nil {
				t.Fatal(err)
			}
			defer target.Close()
			if err := InitMutationReplica(ctx, target, config); err != nil {
				t.Fatal(err)
			}
			assertMutationReplicaInitPosition(t, target, config, 0)
		})
	}
}

func TestMutationSnapshotRejectsUnrepresentableLimits(t *testing.T) {
	base := openEventualRangeEngine(t, EngineNative)
	config := HomeConfig{Domain: "namespace", HomeIncarnation: "home", HomeEpoch: "epoch"}
	home, err := NewHomeWriter(context.Background(), base, config)
	if err != nil {
		t.Fatal(err)
	}
	defer home.Close()
	for _, limits := range []MutationSnapshotLimits{
		{MaxRecords: uint64(^uint(0) >> 1)},
		{MaxBytes: 1<<40 + 1},
		{MaxBuckets: 65537},
		{MaxRecordBytes: mutationSnapshotMaxRecord + 1},
	} {
		if _, err := CaptureMutationSnapshot(context.Background(), base, config, io.Discard, limits); !errors.Is(err, ErrMutationSnapshot) {
			t.Fatalf("accepted limits %+v: %v", limits, err)
		}
	}
}

func TestMutationSnapshotPublicationUncertainty(t *testing.T) {
	base, _, config := mutationSnapshotFixture(t, EngineNative)
	var stream bytes.Buffer
	info, err := CaptureMutationSnapshot(context.Background(), base, config, &stream, MutationSnapshotLimits{})
	if err != nil {
		t.Fatal(err)
	}
	failure := errors.New("publication failure")
	for _, published := range []bool{false, true} {
		t.Run(fmt.Sprintf("published=%t", published), func(t *testing.T) {
			root := t.TempDir()
			options := Options{Path: filepath.Join(root, "replica"), Engine: EngineNative}
			result, err := installMutationSnapshot(context.Background(), bytes.NewReader(stream.Bytes()), config, options, MutationSnapshotLimits{}, func(stage, destination string) (bool, bool, error) {
				if published {
					if err := os.Rename(stage, destination); err != nil {
						return false, false, err
					}
				}
				return published, false, failure
			})
			if !errors.Is(err, failure) || result.Published != published || result.Durable || result.Info != info {
				t.Fatalf("publication result %+v err=%v", result, err)
			}
			entries, err := os.ReadDir(root)
			if err != nil {
				t.Fatal(err)
			}
			if !published {
				if len(entries) != 0 {
					t.Fatalf("unpublished stage leaked: %v", entries)
				}
				return
			}
			if len(entries) != 1 || entries[0].Name() != "replica" {
				t.Fatalf("unexpected installation files: %v", entries)
			}
			target, err := Open(options)
			if err != nil {
				t.Fatal(err)
			}
			defer target.Close()
			receipt, found, err := ReadMutationSnapshotReceipt(context.Background(), target, config.Domain)
			if err != nil || !found || receipt != info {
				t.Fatalf("published image deleted/invalid %+v %t %v", receipt, found, err)
			}
			if _, err := InstallMutationSnapshot(context.Background(), bytes.NewReader(stream.Bytes()), config, options, MutationSnapshotLimits{}); !errors.Is(err, os.ErrExist) {
				t.Fatalf("published uncertain target overwritten: %v", err)
			}
		})
	}
}

func TestMutationSnapshotRejectsCatalogAndDecodedManifestCorruption(t *testing.T) {
	for _, bad := range []string{"foreign-scope", "missing-format", "partial-state", "sparse-overflow", "inline-chunks", "second-home", "scoped-ledger", "empty-hash-ref"} {
		t.Run(bad, func(t *testing.T) {
			base, _, config := mutationSnapshotFixture(t, EngineNative)
			err := base.Update(context.Background(), func(tx Tx) error {
				scope := scopedTx{scopedReadTx: scopedReadTx{tx: tx, prefix: namespaceScopePrefix("team-a")}, tx: tx}
				switch bad {
				case "second-home":
					return tx.Put([]byte(homeSequenceBucket), []byte("other-domain"), []byte("second Home"))
				case "scoped-ledger":
					return scope.Put([]byte(homeSequenceBucket), []byte("other-domain"), []byte("scoped Home"))
				case "empty-hash-ref":
					value, err := encodeChunkRef(chunk.Ref{Codec: chunk.StagedCodec, RawSize: 1})
					if err != nil {
						return err
					}
					return scope.Put([]byte(chunksBucket), chunkKey(2, 0), value)
				case "foreign-scope":
					return tx.Put(append(namespaceScopePrefix("unregistered"), []byte("extension")...), []byte("key"), []byte("value"))
				case "missing-format":
					return scope.Delete([]byte(formatBucket), []byte(formatKey))
				case "partial-state":
					return tx.Put([]byte(entriesBucket), inodeKey(1), []byte("invalid partial default namespace"))
				case "sparse-overflow":
					return scope.Put([]byte(chunksBucket), chunkKey(2, ^uint64(0)), []byte("invalid"))
				case "inline-chunks":
					value, err := scope.Get([]byte(entriesBucket), inodeKey(2))
					if err != nil {
						return err
					}
					entry, err := decodeEntry(value)
					if err != nil {
						return err
					}
					entry.Chunks = make([]chunk.Ref, 1)
					value, err = encodeEntry(entry)
					if err != nil {
						return err
					}
					return scope.Put([]byte(entriesBucket), inodeKey(2), value)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := CaptureMutationSnapshot(context.Background(), base, config, io.Discard, MutationSnapshotLimits{}); !errors.Is(err, ErrMutationSnapshot) {
				t.Fatalf("accepted %s: %v", bad, err)
			}
		})
	}
}

func TestMutationSnapshotRejectsChecksummedStructuralCorruption(t *testing.T) {
	base, _, config := mutationSnapshotFixture(t, EngineNative)
	var stream bytes.Buffer
	if _, err := CaptureMutationSnapshot(context.Background(), base, config, &stream, MutationSnapshotLimits{}); err != nil {
		t.Fatal(err)
	}
	wire := stream.Bytes()
	headerEnd := 12 + 2 + len(config.Domain) + 2 + len(config.HomeIncarnation) + 2 + len(config.HomeEpoch) + 8
	frameEnd := func(start int) int {
		return start + 13 + int(binary.BigEndian.Uint32(wire[start+1:start+5])) + int(binary.BigEndian.Uint32(wire[start+5:start+9])) + int(binary.BigEndian.Uint32(wire[start+9:start+13]))
	}
	firstEnd := frameEnd(headerEnd)
	secondEnd := frameEnd(firstEnd)
	for _, test := range []string{"duplicate", "reverse", "control-bucket", "record-length", "footer-count"} {
		t.Run(test, func(t *testing.T) {
			bad := bytes.Clone(wire)
			switch test {
			case "duplicate":
				bad = append(bytes.Clone(wire[:firstEnd]), wire[headerEnd:]...)
				footer := bad[len(bad)-33:]
				binary.BigEndian.PutUint64(footer[1:9], binary.BigEndian.Uint64(footer[1:9])+1)
				binary.BigEndian.PutUint64(footer[9:17], uint64(len(bad)))
			case "reverse":
				bad = append(bytes.Clone(wire[:headerEnd]), wire[firstEnd:secondEnd]...)
				bad = append(bad, wire[headerEnd:firstEnd]...)
				bad = append(bad, wire[secondEnd:]...)
			case "control-bucket":
				bucket := []byte(mutationSnapshotBucket)
				key := []byte("untrusted")
				frame := []byte{mutationSnapshotRecord}
				for _, n := range []int{len(bucket), len(key), 0} {
					frame = binary.BigEndian.AppendUint32(frame, uint32(n))
				}
				frame = append(frame, bucket...)
				frame = append(frame, key...)
				bad = append(bytes.Clone(wire[:headerEnd]), frame...)
				bad = append(bad, wire[headerEnd:]...)
				footer := bad[len(bad)-33:]
				binary.BigEndian.PutUint64(footer[1:9], binary.BigEndian.Uint64(footer[1:9])+1)
				binary.BigEndian.PutUint64(footer[9:17], uint64(len(bad)))
			case "record-length":
				binary.BigEndian.PutUint32(bad[headerEnd+9:headerEnd+13], ^uint32(0))
			case "footer-count":
				binary.BigEndian.PutUint64(bad[len(bad)-32:len(bad)-24], ^uint64(0))
			}
			// Recompute integrity so these cases reach structural validation.
			sum := xxh3.Hash128(bad[:len(bad)-16]).Bytes()
			copy(bad[len(bad)-16:], sum[:])
			options := Options{Path: filepath.Join(t.TempDir(), "replica"), Engine: EngineNative}
			result, err := InstallMutationSnapshot(context.Background(), bytes.NewReader(bad), config, options, MutationSnapshotLimits{})
			if !errors.Is(err, ErrMutationSnapshot) || result.Published || result.Durable {
				t.Fatalf("accepted %s: %+v %v", test, result, err)
			}
			if _, err := os.Lstat(options.Path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("published malformed image: %v", err)
			}
		})
	}
}

func TestMutationSnapshotMarkerAndRecordsShareView(t *testing.T) {
	base, home, config := mutationSnapshotFixture(t, EngineNative)
	before := home.Sequence()
	wrapped := &mutationSnapshotInterleavedEngine{Engine: base, home: home, domain: config.Domain}
	var stream bytes.Buffer
	info, err := CaptureMutationSnapshot(context.Background(), wrapped, config, &stream, MutationSnapshotLimits{})
	if err != nil || info.Sequence != before || home.Sequence() != before+1 || wrapped.views != 1 {
		t.Fatalf("mixed capture info=%+v Home=%d Views=%d err=%v", info, home.Sequence(), wrapped.views, err)
	}
	options := Options{Path: filepath.Join(t.TempDir(), "replica"), Engine: EngineNative}
	if _, err := InstallMutationSnapshot(context.Background(), &stream, config, options, MutationSnapshotLimits{}); err != nil {
		t.Fatal(err)
	}
	target, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	if err := target.View(context.Background(), func(tx ReadTx) error {
		value, err := tx.Get([]byte("z"), []byte{0, 255})
		if err != nil || !bytes.Equal(value, []byte{255, 0, 128}) {
			return fmt.Errorf("records were newer than snapshot marker: %x %v", value, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

type mutationSnapshotInterleavedEngine struct {
	Engine
	home     *HomeWriter
	domain   string
	views    int
	injected bool
}

func (e *mutationSnapshotInterleavedEngine) Sync(ctx context.Context) error {
	return e.Engine.(Syncer).Sync(ctx)
}
func (e *mutationSnapshotInterleavedEngine) View(ctx context.Context, fn func(ReadTx) error) error {
	e.views++
	return e.Engine.View(ctx, func(tx ReadTx) error { return fn(mutationSnapshotInterleavedTx{ReadTx: tx, engine: e}) })
}

type mutationSnapshotInterleavedTx struct {
	ReadTx
	engine *mutationSnapshotInterleavedEngine
}

func (tx mutationSnapshotInterleavedTx) Get(bucket, key []byte) ([]byte, error) {
	value, err := tx.ReadTx.Get(bucket, key)
	if err == nil && string(bucket) == homeSequenceBucket && string(key) == tx.engine.domain && !tx.engine.injected {
		tx.engine.injected = true
		_, err = tx.engine.home.Mutate(context.Background(), func(write Tx) error { return write.Put([]byte("z"), []byte{0, 255}, []byte("newer")) })
	}
	return value, err
}
func (tx mutationSnapshotInterleavedTx) Buckets(fn func([]byte) error) error {
	return tx.ReadTx.(BucketReadTx).Buckets(fn)
}

func mutationSnapshotFixture(t *testing.T, kind string) (Engine, *HomeWriter, HomeConfig) {
	t.Helper()
	ctx := context.Background()
	base := openEventualRangeEngine(t, kind)
	config := HomeConfig{Domain: "namespace", HomeIncarnation: "home", HomeEpoch: "epoch"}
	home, err := NewHomeWriter(ctx, base, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = home.Close() })
	engine := &eventualScopeHomeEngine{Engine: base, home: home}
	if err := EnsureNamespaces(ctx, engine, map[string]string{"alpha": "team-a", "alphabet": "team-ab", "declared-only": "uninitialized"}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"team-a", "team-ab"} {
		scoped, err := Scope(engine, id)
		if err != nil {
			t.Fatal(err)
		}
		ns, err := OpenNamespace(ctx, scoped)
		if err != nil {
			t.Fatal(err)
		}
		volume, err := fsformat.New(64 << 10)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := EnsureFormat(ctx, scoped, volume); err != nil {
			t.Fatal(err)
		}
		entry, err := ns.Create(ctx, 1, "file", KindFile, 0640, 12, 34)
		if err != nil {
			t.Fatal(err)
		}
		if err := ns.SetXattr(ctx, entry.Inode, "user.\xff/binary", []byte{255, 0, 1, 128}, 0); err != nil {
			t.Fatal(err)
		}
		entry, err = ns.Get(entry.Inode)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ns.Store().RecordHistory(ctx, []HistoryVersion{{Operation: "write", Path: "/file", Entry: entry}}, HistoryRetention{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := engine.Update(ctx, func(tx Tx) error {
		if err := tx.Put([]byte("z"), []byte{0, 255}, []byte{255, 0, 128}); err != nil {
			return err
		}
		return tx.Put([]byte("very-long-extension-bucket"), []byte("empty"), nil)
	}); err != nil {
		t.Fatal(err)
	}
	// Seed every source-side control ledger without changing the real marker.
	if err := base.Update(ctx, func(tx Tx) error {
		for _, bucket := range []string{mutationOutboxBucket, mutationOutboxStateBucket, mutationAckBucket, mutationAppliedBucket, mutationReplicaBucket, mutationSnapshotBucket, string(replicatedMarkerBucket)} {
			if err := tx.Put([]byte(bucket), []byte("foreign-bookkeeping"), []byte("must not travel")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return base, home, config
}
