package meta

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"github.com/lfhy/compactfs/fs/chunk"
	"path/filepath"
	"testing"
)

const initializationTestIdentity = "clusterstore/v1:independent-source-placement"

type initializationRecordingEngine struct {
	Engine
	sequence uint64
	entries  []InitializationReplicationEntry
}

func (r *initializationRecordingEngine) Update(ctx context.Context, fn func(Tx) error) error {
	payload, err := PrepareReplication(ctx, r.Engine, fn)
	if err != nil {
		return err
	}
	r.sequence++
	if err := ApplyReplication(ctx, r.Engine, "namespace", r.sequence, payload); err != nil {
		return err
	}
	r.entries = append(r.entries, InitializationReplicationEntry{Sequence: r.sequence, Payload: bytes.Clone(payload)})
	return nil
}
func (r *initializationRecordingEngine) Sync(ctx context.Context) error {
	return r.Engine.(Syncer).Sync(ctx)
}

func initializationSourceEngine(t *testing.T, image []byte) Engine {
	t.Helper()
	options := Options{Path: filepath.Join(t.TempDir(), "source.db"), Engine: EngineBolt, SyncPolicy: SyncAlways}
	if _, err := InstallFreshNamespace(t.Context(), bytes.NewReader(image), options, NamespaceExpectation{Domain: "namespace", AppliedSequence: 7}, NamespaceLimits{}); err != nil {
		t.Fatal(err)
	}
	base, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := base.Close(); err != nil {
			t.Error(err)
		}
	})
	return base
}
func initializationImage(t *testing.T, base Engine) []byte {
	t.Helper()
	var raw bytes.Buffer
	if err := snapshotImage(t.Context(), base, &raw); err != nil {
		t.Fatal(err)
	}
	return raw.Bytes()
}
func initializationExpectation(image []byte) NamespaceExpectation {
	digest := sha256.Sum256(image)
	return NamespaceExpectation{Domain: "namespace", AppliedSequence: 7, Bytes: int64(len(image)), SHA256: hex.EncodeToString(digest[:])}
}
func initializationBatch(t *testing.T, operations ...replicatedOperation) []byte {
	t.Helper()
	raw, err := json.Marshal(replicatedBatch{Version: replicatedBatchVersion, Operations: operations})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
func initializationIdentityOperations() []replicatedOperation {
	var operations []replicatedOperation
	for _, id := range []string{"", "a", "b"} {
		operations = append(operations, replicatedOperation{Bucket: append(namespaceScopePrefix(id), []byte(formatBucket)...), Key: []byte(backendIdentityKey), Value: []byte(initializationTestIdentity)})
	}
	return operations
}
func initializationIdentityEntries(t *testing.T) []InitializationReplicationEntry {
	t.Helper()
	var entries []InitializationReplicationEntry
	for i, operation := range initializationIdentityOperations() {
		entries = append(entries, InitializationReplicationEntry{Sequence: uint64(8 + i), Payload: initializationBatch(t, operation)})
	}
	return entries
}

func TestInitializationReplicationAcceptsActualNativeInitializationAndReelection(t *testing.T) {
	fixture := newNamespaceInstallFixture(t)
	base := initializationSourceEngine(t, fixture.image)
	recorder := &initializationRecordingEngine{Engine: base, sequence: 7}
	for _, id := range []string{"", "a", "b"} {
		scoped, err := Scope(recorder, id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := EnsureFormat(t.Context(), scoped, fixture.formats[id]); err != nil {
			t.Fatal(err)
		}
		if err := EnsureBackendIdentity(t.Context(), scoped, initializationTestIdentity); err != nil {
			t.Fatal(err)
		}
		// Actual repeated Ensure calls emit canonical empty commands, not puts.
		if _, err := EnsureFormat(t.Context(), scoped, fixture.formats[id]); err != nil {
			t.Fatal(err)
		}
		if err := EnsureBackendIdentity(t.Context(), scoped, initializationTestIdentity); err != nil {
			t.Fatal(err)
		}
	}
	before := bytes.Clone(fixture.image)
	got, err := ClassifyInitializationReplication(t.Context(), fixture.image, initializationExpectation(fixture.image), NamespaceLimits{}, recorder.entries)
	expected := sha256.Sum256([]byte(initializationTestIdentity))
	if err != nil || got != hex.EncodeToString(expected[:]) {
		t.Fatalf("actual initialization effects=%s %v", got, err)
	}
	if !bytes.Equal(before, fixture.image) {
		t.Fatal("classifier mutated the borrowed source image")
	}
	// A subsequent source containing the original identity supports zero tail.
	// Keep the original physical marker expectation explicit for this standalone source.
	if err := base.Update(t.Context(), func(tx Tx) error {
		return tx.Put(replicatedMarkerBucket, []byte("namespace"), []byte{0, 0, 0, 0, 0, 0, 0, 7})
	}); err != nil {
		t.Fatal(err)
	}
	settled := initializationImage(t, base)
	for _, entries := range [][]InitializationReplicationEntry{nil, {{Sequence: 100, Payload: initializationBatch(t)}}} {
		got, err = ClassifyInitializationReplication(t.Context(), settled, initializationExpectation(settled), NamespaceLimits{}, entries)
		if err != nil || got != hex.EncodeToString(expected[:]) {
			t.Fatalf("existing identity/no-op effects=%s %v", got, err)
		}
	}
}

func TestInitializationReplicationRejectsEachBusinessCommandAndNoncanonicalBatch(t *testing.T) {
	fixture := newNamespaceInstallFixture(t)
	op := initializationIdentityOperations()[0]
	tests := []struct {
		name    string
		payload []byte
	}{
		{"catalog", initializationBatch(t, replicatedOperation{Bucket: namespaceCatalogBucket, Key: namespaceCatalogKey, Value: []byte(`{"version":1}`)})},
		{"inode", initializationBatch(t, replicatedOperation{Bucket: []byte(entriesBucket), Key: inodeKey(2), Value: []byte("business")})},
		{"volume", initializationBatch(t, replicatedOperation{Bucket: []byte(stateBucket), Key: []byte(stateVolumeID), Value: []byte("replacement")})},
		{"format", initializationBatch(t, replicatedOperation{Bucket: []byte(formatBucket), Key: []byte(formatKey), Value: []byte("replacement")})},
		{"orphan", initializationBatch(t, replicatedOperation{Bucket: []byte(orphansBucket), Key: inodeKey(2), Delete: true})},
		{"chunk", initializationBatch(t, replicatedOperation{Bucket: []byte(chunksBucket), Key: []byte("object"), Value: []byte("data")})},
		{"unknown-bucket", initializationBatch(t, replicatedOperation{Bucket: []byte("extension"), Key: []byte(backendIdentityKey), Value: op.Value})},
		{"unknown-scope", initializationBatch(t, replicatedOperation{Bucket: append(namespaceScopePrefix("new"), []byte(formatBucket)...), Key: op.Key, Value: op.Value})},
		{"malformed-scope", initializationBatch(t, replicatedOperation{Bucket: append(bytes.Clone(scopeBucketPrefix), []byte("badformat")...), Key: op.Key, Value: op.Value})},
		{"marker", initializationBatch(t, replicatedOperation{Bucket: replicatedMarkerBucket, Key: []byte("namespace"), Value: []byte{1}})},
		{"delete-identity", initializationBatch(t, replicatedOperation{Bucket: op.Bucket, Key: op.Key, Delete: true})},
		{"empty-identity", initializationBatch(t, replicatedOperation{Bucket: op.Bucket, Key: op.Key})},
		{"oversize-identity", initializationBatch(t, replicatedOperation{Bucket: op.Bucket, Key: op.Key, Value: bytes.Repeat([]byte("i"), 1025)})},
		{"multiple-in-one", initializationBatch(t, op, initializationIdentityOperations()[1])},
		{"empty-array", []byte(`{"version":6,"operations":[]}`)},
		{"unknown-field", []byte(`{"version":6,"operations":null,"business":true}`)},
		{"duplicate-field", []byte(`{"version":5,"version":6,"operations":null}`)},
		{"trailing", append(initializationBatch(t), '\n')},
		{"wrong-version", []byte(`{"version":5,"operations":null}`)},
		{"malformed", []byte(`{"version":6,"operations":`)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			entries := append(initializationIdentityEntries(t), InitializationReplicationEntry{Sequence: 11, Payload: test.payload})
			got, err := ClassifyInitializationReplication(t.Context(), fixture.image, initializationExpectation(fixture.image), NamespaceLimits{}, entries)
			if err == nil || got != "" {
				t.Fatalf("business/malformed effect accepted digest=%s err=%v", got, err)
			}
		})
	}
	// This pair has no final effect. Per-entry classification still rejects it.
	entries := append(initializationIdentityEntries(t), InitializationReplicationEntry{Sequence: 11, Payload: initializationBatch(t, replicatedOperation{Bucket: []byte("business"), Key: []byte("k"), Value: []byte("v")})}, InitializationReplicationEntry{Sequence: 12, Payload: initializationBatch(t, replicatedOperation{Bucket: []byte("business"), Key: []byte("k"), Delete: true})})
	if got, err := ClassifyInitializationReplication(t.Context(), fixture.image, initializationExpectation(fixture.image), NamespaceLimits{}, entries); err == nil || got != "" {
		t.Fatal("net-zero business pair accepted")
	}
}

func TestInitializationReplicationRejectsWrongIdentityMarkerAndSourceBounds(t *testing.T) {
	fixture := newNamespaceInstallFixture(t)
	for _, kind := range []string{"repeat-put", "different-scopes", "missing-identity", "marker-absent", "marker-wrong", "unmaterialized", "legacy-format", "source-digest", "source-size", "source-budget", "entry-budget", "entry-bytes", "sequence", "canceled"} {
		t.Run(kind, func(t *testing.T) {
			image := fixture.image
			entries := initializationIdentityEntries(t)
			limits := NamespaceLimits{}
			ctx := t.Context()
			switch kind {
			case "repeat-put":
				entries = append(entries, InitializationReplicationEntry{Sequence: 11, Payload: bytes.Clone(entries[0].Payload)})
			case "different-scopes":
				op := initializationIdentityOperations()[1]
				op.Value = []byte("wrong-placement-identity")
				entries[1].Payload = initializationBatch(t, op)
			case "missing-identity":
				entries = entries[:2]
			case "marker-absent", "marker-wrong", "unmaterialized", "legacy-format":
				base := initializationSourceEngine(t, image)
				if err := base.Update(ctx, func(tx Tx) error {
					switch kind {
					case "marker-absent":
						return tx.Delete(replicatedMarkerBucket, []byte("namespace"))
					case "marker-wrong":
						return tx.Put(replicatedMarkerBucket, []byte("namespace"), []byte{0, 0, 0, 0, 0, 0, 0, 8})
					case "unmaterialized":
						return tx.Delete([]byte(entriesBucket), inodeKey(1))
					default:
						return tx.Delete([]byte(formatBucket), []byte(formatKey))
					}
				}); err != nil {
					t.Fatal(err)
				}
				image = initializationImage(t, base)
			case "source-budget":
				limits.MaxBytes = int64(len(image) - 1)
			case "entry-budget":
				limits.MaxRecords = 2
			case "entry-bytes":
				entries[0].Payload = bytes.Repeat([]byte(" "), (16<<10)+1)
			case "sequence":
				entries[1].Sequence = entries[0].Sequence
			case "canceled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			expected := initializationExpectation(image)
			if kind == "source-digest" {
				expected.SHA256 = hex.EncodeToString(make([]byte, sha256.Size))
			}
			if kind == "source-size" {
				expected.Bytes++
			}
			if got, err := ClassifyInitializationReplication(ctx, image, expected, limits, entries); err == nil || got != "" {
				t.Fatalf("invalid %s source/effects accepted: %s %v", kind, got, err)
			}
		})
	}
}

func TestInitializationReplicationRejectsSourceChunksWithoutIdentity(t *testing.T) {
	image := newNamespaceChunkImage(t, 0, chunk.Ref{Hash: chunk.Hash(bytes.Repeat([]byte("i"), 4096)), Codec: "raw", RawSize: 4096, StoredSize: 4096})
	// This independently passes the original structural verifier. The new
	// classifier must reject the native EnsureBackendIdentity side condition.
	if _, err := CheckNamespaceSnapshot(t.Context(), bytes.NewReader(image), initializationExpectation(image), NamespaceLimits{}); err != nil {
		t.Fatal(err)
	}
	operation := initializationIdentityOperations()[0]
	if got, err := ClassifyInitializationReplication(t.Context(), image, initializationExpectation(image), NamespaceLimits{}, []InitializationReplicationEntry{{Sequence: 8, Payload: initializationBatch(t, operation)}}); err == nil || got != "" {
		t.Fatal("valid source chunks accepted without identity")
	}
	fixture := newNamespaceInstallFixture(t)
	// An ordinary existing identity cannot be rewritten even to the same bytes.
	valid := initializationSourceEngine(t, fixture.image)
	for _, id := range []string{"", "a", "b"} {
		scoped, err := Scope(valid, id)
		if err != nil {
			t.Fatal(err)
		}
		if err := EnsureBackendIdentity(t.Context(), scoped, initializationTestIdentity); err != nil {
			t.Fatal(err)
		}
	}
	image = initializationImage(t, valid)
	if got, err := ClassifyInitializationReplication(t.Context(), image, initializationExpectation(image), NamespaceLimits{}, initializationIdentityEntries(t)); err == nil || got != "" {
		t.Fatal("existing source backend identity rewritten")
	}
}
