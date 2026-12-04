package auth

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
	"github.com/lfhy/compactfs/utils/raft"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

type authorityCheckpointTestSource struct {
	image    authority.AuthoritySnapshotImage
	identity cluster.Config
	info     CheckpointInfo
	path     string
	original []byte
}

// The source is real native Auth and a real local singleton weighted engine.
// A supported disaster restore creates recovery audit and retired-user history
// before the actual weighted bootstrap. This fixture setup is never invoked by
// the materializer. It is not authenticated RPC or a full operator rollout.
func newAuthorityCheckpointTestSource(t *testing.T) authorityCheckpointTestSource {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	root := t.TempDir()
	cfg := adminConfig(t)
	cfg.StatePath = filepath.Join(root, "original.db")
	original := openSeedTestServer(t, cfg)
	if _, err := original.CreateNamespace(ctx, NamespacePolicy{Name: "recovery-history", QuotaBytes: 4096}); err != nil {
		t.Fatal(err)
	}
	if err := original.DisableKey(ctx, "client-ak"); err != nil {
		t.Fatal(err)
	}
	var backup bytes.Buffer
	if err := original.Snapshot(ctx, &backup); err != nil {
		t.Fatal(err)
	}
	if err := original.Close(ctx); err != nil {
		t.Fatal(err)
	}
	cfg.Identity.AuthEpoch++
	cfg.Identity.Incarnation = "checkpoint-recovered-signing-generation"
	cfg.StatePath = filepath.Join(root, "recovered.db")
	if err := Restore(ctx, bytes.NewReader(backup.Bytes()), cfg.StatePath, cfg.Identity); err != nil {
		t.Fatal(err)
	}
	consensus := authority.Config{
		Directory: filepath.Join(root, "authority"), ClusterID: cfg.Identity.ClusterID,
		NodeID: "source-auth-replica", PeerNodeID: "raft:checkpoint-distinct-group",
		Epoch: cfg.Identity.AuthEpoch, Incarnation: cfg.Identity.Incarnation,
		Role: authority.Follower, Weighted: true, ReplicationTimeout: 2 * time.Second,
	}
	node := openAuthStartupNode(t, consensus, cfg)
	raftConfig := raft.Config{Directory: filepath.Join(consensus.Directory, "raft"), ClusterID: "checkpoint-distinct-group",
		NodeID: consensus.NodeID, Members: []raft.Member{{ID: consensus.NodeID, Weight: 1, Priority: 1}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err := raft.Initialize(raftConfig); err != nil {
		t.Fatal(err)
	}
	if err := node.authority.StartWeightedRaft(ctx, raftConfig, func(call context.Context, status authority.Status) error {
		if status.Last != 0 {
			return nil
		}
		seed, err := node.native.ReplicationSeed(call)
		if err != nil {
			return err
		}
		return node.authority.Bootstrap(call, "auth", seed)
	}); err != nil {
		t.Fatal(err)
	}
	waitAuthStartupNode(t, ctx, node)
	policy, err := node.native.CreateNamespace(ctx, NamespacePolicy{Name: "post-bootstrap", QuotaBytes: 8192})
	if err != nil {
		t.Fatal(err)
	}
	key, err := node.native.CreateKey(ctx, KeyRequest{NamespaceID: policy.ID, Principal: "deleted-user"})
	if err != nil {
		t.Fatal(err)
	}
	if err := node.native.DeleteKey(ctx, key.AccessKeyID); err != nil {
		t.Fatal(err)
	}
	digest, err := node.native.ReplicationDigest(ctx)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := node.authority.CaptureAuthoritySnapshotImage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	image, err := authority.DecodeAuthoritySnapshotImage(raw)
	if err != nil {
		t.Fatal(err)
	}
	info := CheckpointInfo{Sequence: image.DomainApplied["auth"], Digest: digest}
	node.close(t)
	originalBytes, err := os.ReadFile(cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	return authorityCheckpointTestSource{image: image, identity: cfg.Identity, info: info, path: cfg.StatePath, original: originalBytes}
}

func cloneAuthorityCheckpointTestImage(t *testing.T, image authority.AuthoritySnapshotImage) authority.AuthoritySnapshotImage {
	t.Helper()
	raw, err := authority.EncodeAuthoritySnapshotImage(image)
	if err != nil {
		t.Fatal(err)
	}
	copy, err := authority.DecodeAuthoritySnapshotImage(raw)
	if err != nil {
		t.Fatal(err)
	}
	return copy
}

func modifyAuthorityCheckpointTestRecord(t *testing.T, image *authority.AuthoritySnapshotImage, table int, key []byte, change func([]byte) []byte) {
	t.Helper()
	tables, err := decodeAuthAuthoritySnapshot(image.Domains[0].Payload)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for i := range tables[table] {
		if bytes.Equal(tables[table][i].key, key) {
			tables[table][i].value = change(tables[table][i].value)
			found = true
		}
	}
	if !found {
		t.Fatal("fixture record missing")
	}
	image.Domains[0].Payload = encodeAuthTestTables(t, tables)
}

func encodeAuthorityCheckpointTestRecord(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := encodeRecord(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func assertAuthorityCheckpointTestClean(t *testing.T, parent string, expected ...string) {
	t.Helper()
	entries, err := os.ReadDir(parent)
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]bool)
	for _, entry := range entries {
		got[entry.Name()] = true
	}
	want := make(map[string]bool)
	for _, name := range expected {
		want[name] = true
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("owned temporary artifacts leaked: got=%v want=%v", got, want)
	}
}

func assertAuthorityCheckpointTestRaw(t *testing.T, path string, source authorityCheckpointTestSource) {
	t.Helper()
	info, err := InspectCheckpoint(t.Context(), path, source.identity)
	if err != nil || info != source.info {
		t.Fatalf("offline checkpoint differs: got=%+v want=%+v err=%v", info, source.info, err)
	}
	stat, err := os.Lstat(path)
	if err != nil || !stat.Mode().IsRegular() || stat.Mode().Perm() != 0600 {
		t.Fatalf("checkpoint mode/type: %v %v", stat, err)
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := db.View(func(tx *bolt.Tx) error {
		raw, err := encodeAuthSnapshotTx(t.Context(), tx, source.image.Domains[0], maxAuthoritySnapshotBytes)
		if err != nil {
			return err
		}
		if !bytes.Equal(raw, source.image.Domains[0].Payload) {
			t.Fatal("original four-table record bytes or marker were re-encoded")
		}
		snapshot, err := validateAuthSnapshotState(t.Context(), tx)
		if err != nil {
			return err
		}
		if snapshot.header.RecoverySourceSequence == 0 || snapshot.header.RecoveryRetiredUsers == 0 {
			t.Fatal("recovery audit missing from fixture/checkpoint")
		}
		retired, deleted, secret := false, false, false
		for _, record := range snapshot.credentials {
			retired = retired || record.Info.Retired
			deleted = deleted || record.Deleted
			secret = secret || len(record.Secret) >= 32
		}
		if !retired || !deleted || !secret || tx.Bucket(revocationBucket).Stats().KeyN == 0 {
			t.Fatal("fixture/checkpoint lacks complete retirement, deletion, secret or revocation history")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestMaterializeAuthorityCheckpointPreservesRawNativeHistory(t *testing.T) {
	source := newAuthorityCheckpointTestSource(t)
	before, err := authority.EncodeAuthoritySnapshotImage(source.image)
	if err != nil {
		t.Fatal(err)
	}
	parent := t.TempDir()
	path := filepath.Join(parent, "auth.db")
	got, err := MaterializeAuthorityCheckpoint(t.Context(), source.image, path, source.identity)
	if err != nil || got != source.info {
		t.Fatalf("materialize: %+v %v", got, err)
	}
	assertAuthorityCheckpointTestRaw(t, path, source)
	assertAuthorityCheckpointTestClean(t, parent, "auth.db")
	after, err := authority.EncodeAuthoritySnapshotImage(source.image)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("materializer changed source image", err)
	}
	original, err := os.ReadFile(source.path)
	if err != nil || !bytes.Equal(original, source.original) {
		t.Fatal("materializer changed source native database", err)
	}
	first, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err = MaterializeAuthorityCheckpoint(t.Context(), source.image, path, source.identity)
	if !errors.Is(err, os.ErrExist) || got != (CheckpointInfo{}) {
		t.Fatalf("exact existing target must refuse: %+v %v", got, err)
	}
	second, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(first, second) {
		t.Fatal("existing checkpoint was overwritten", err)
	}
}

func TestMaterializeAuthorityCheckpointRejectsMalformedSource(t *testing.T) {
	source := newAuthorityCheckpointTestSource(t)
	for _, name := range []string{"cluster", "source-identity", "journal-hash", "domain-missing", "domain-duplicate", "domain-foreign", "domain-version", "zero-native", "oversized-native", "checksum", "native-version", "trailing", "record-order", "record-duplicate", "unknown-meta", "missing-marker", "marker-sequence", "marker-hash", "schema-version", "stored-generation", "stored-meta", "stored-keys", "revocation-gap", "retired-secret"} {
		t.Run(name, func(t *testing.T) {
			image := cloneAuthorityCheckpointTestImage(t, source.image)
			tables, err := decodeAuthAuthoritySnapshot(image.Domains[0].Payload)
			if err != nil {
				t.Fatal(err)
			}
			switch name {
			case "cluster":
				image.ClusterID = "foreign-cluster"
			case "source-identity":
				image.SourceEpoch = 0
			case "journal-hash":
				image.Journal[0].Payload = append(image.Journal[0].Payload, 0)
			case "domain-missing":
				image.Domains = nil
			case "domain-duplicate":
				image.Domains = append(image.Domains, image.Domains[0])
			case "domain-foreign":
				image.Domains[0].Domain = "namespace"
			case "domain-version":
				image.Domains[0].Version++
			case "zero-native":
				for i := range image.Journal {
					image.Journal[i].Decision = "abort"
				}
				image.DomainApplied["auth"] = 0
				image.Domains[0].Applied = 0
				if err := authority.ValidateAuthoritySnapshotImage(image); err != nil {
					t.Fatalf("zero-native counterexample must have valid outer image: %v", err)
				}
			case "oversized-native":
				image.Domains[0].Payload = make([]byte, maxAuthoritySnapshotBytes+1)
			case "checksum":
				image.Domains[0].Payload[len(image.Domains[0].Payload)-1] ^= 1
			case "native-version":
				image.Domains[0].Payload[7]++
			case "trailing":
				image.Domains[0].Payload = append(image.Domains[0].Payload, 0)
			case "record-order":
				tables[0][0], tables[0][1] = tables[0][1], tables[0][0]
				image.Domains[0].Payload = encodeAuthTestTables(t, tables)
			case "record-duplicate":
				tables[0] = append(tables[0][:1], tables[0]...)
				image.Domains[0].Payload = encodeAuthTestTables(t, tables)
			case "unknown-meta":
				tables[0] = append(tables[0], authSnapshotRecord{key: []byte("z-unknown"), value: []byte("x")})
				image.Domains[0].Payload = encodeAuthTestTables(t, tables)
			case "missing-marker":
				for i, row := range tables[0] {
					if bytes.Equal(row.key, appliedKey) {
						tables[0] = append(tables[0][:i], tables[0][i+1:]...)
						break
					}
				}
				image.Domains[0].Payload = encodeAuthTestTables(t, tables)
			case "marker-sequence", "marker-hash":
				modifyAuthorityCheckpointTestRecord(t, &image, 0, appliedKey, func(raw []byte) []byte {
					var marker appliedRecord
					if err := decodeRecord(raw, &marker); err != nil {
						t.Fatal(err)
					}
					if name == "marker-sequence" {
						marker.Sequence++
					} else {
						marker.Hash[0] ^= 1
					}
					return encodeAuthorityCheckpointTestRecord(t, marker)
				})
			case "schema-version", "stored-generation", "stored-meta", "stored-keys":
				modifyAuthorityCheckpointTestRecord(t, &image, 0, headerKey, func(raw []byte) []byte {
					var header storeHeader
					if err := decodeRecord(raw, &header); err != nil {
						t.Fatal(err)
					}
					switch name {
					case "schema-version":
						header.Version++
					case "stored-generation":
						header.Generation.Incarnation += "changed"
					case "stored-meta":
						header.MetaNodeID += "changed"
					case "stored-keys":
						for id, keys := range header.NodeKeys {
							keys.ReceiptKey += "changed"
							header.NodeKeys[id] = keys
						}
					}
					return encodeAuthorityCheckpointTestRecord(t, header)
				})
			case "revocation-gap":
				tables[3] = tables[3][1:]
				image.Domains[0].Payload = encodeAuthTestTables(t, tables)
			case "retired-secret":
				found := false
				for i, row := range tables[2] {
					var record credentialRecord
					if err := decodeRecord(row.value, &record); err != nil {
						t.Fatal(err)
					}
					if record.Info.Retired {
						record.Secret = strings.Repeat("r", 32)
						tables[2][i].value = encodeAuthorityCheckpointTestRecord(t, record)
						found = true
						break
					}
				}
				if !found {
					t.Fatal("fixture has no retired credential")
				}
				image.Domains[0].Payload = encodeAuthTestTables(t, tables)
			}
			parent := t.TempDir()
			path := filepath.Join(parent, "auth.db")
			got, err := MaterializeAuthorityCheckpoint(t.Context(), image, path, source.identity)
			if err == nil || got != (CheckpointInfo{}) {
				t.Fatalf("invalid source materialized: %+v %v", got, err)
			}
			if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("invalid source published: %v", err)
			}
			assertAuthorityCheckpointTestClean(t, parent)
		})
	}
}

func TestMaterializeAuthorityCheckpointIdentityAndPaths(t *testing.T) {
	source := newAuthorityCheckpointTestSource(t)
	for _, name := range []string{"role", "node", "generation", "incarnation", "meta", "keys", "malformed-keys", "cluster"} {
		t.Run("identity-"+name, func(t *testing.T) {
			identity := source.identity
			identity.NodeKeys = make(map[string]cluster.NodeKeys)
			for id, keys := range source.identity.NodeKeys {
				identity.NodeKeys[id] = keys
			}
			switch name {
			case "role":
				identity.Role = "meta"
			case "node":
				identity.NodeID = "another-auth"
			case "generation":
				identity.AuthEpoch++
			case "incarnation":
				identity.Incarnation += "changed"
			case "meta":
				identity.MetaNodeID += "changed"
			case "keys":
				for id, keys := range identity.NodeKeys {
					keys.TokenKey += "changed"
					identity.NodeKeys[id] = keys
				}
			case "malformed-keys":
				for id, keys := range identity.NodeKeys {
					keys.TokenKey = "short"
					identity.NodeKeys[id] = keys
				}
			case "cluster":
				identity.ClusterID += "changed"
			}
			parent := t.TempDir()
			got, err := MaterializeAuthorityCheckpoint(t.Context(), source.image, filepath.Join(parent, "auth.db"), identity)
			if err == nil || got != (CheckpointInfo{}) {
				t.Fatalf("mismatched identity materialized: %+v %v", got, err)
			}
			assertAuthorityCheckpointTestClean(t, parent)
		})
	}
	for _, name := range []string{"empty", "missing-parent", "parent-file", "existing-file", "existing-directory", "leaf-symlink", "ancestor-symlink", "canceled", "nil-context"} {
		t.Run(name, func(t *testing.T) {
			parent := t.TempDir()
			path := filepath.Join(parent, "auth.db")
			ctx := t.Context()
			var before []byte
			switch name {
			case "empty":
				path = ""
			case "missing-parent":
				path = filepath.Join(parent, "absent", "auth.db")
			case "parent-file":
				if err := os.WriteFile(filepath.Join(parent, "file"), []byte("parent"), 0600); err != nil {
					t.Fatal(err)
				}
				path = filepath.Join(parent, "file", "auth.db")
			case "existing-file":
				before = []byte("keep existing user bytes")
				if err := os.WriteFile(path, before, 0600); err != nil {
					t.Fatal(err)
				}
			case "existing-directory":
				if err := os.Mkdir(path, 0700); err != nil {
					t.Fatal(err)
				}
			case "leaf-symlink":
				if err := os.Symlink(filepath.Join(parent, "missing"), path); err != nil {
					t.Fatal(err)
				}
			case "ancestor-symlink":
				target := t.TempDir()
				if err := os.Symlink(target, filepath.Join(parent, "redirect")); err != nil {
					t.Fatal(err)
				}
				path = filepath.Join(parent, "redirect", "auth.db")
			case "canceled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			case "nil-context":
				ctx = nil
			}
			called := false
			got, err := materializeAuthorityCheckpoint(ctx, source.image, path, source.identity, func() error { called = true; return nil }, utils.SyncDir)
			if err == nil || got != (CheckpointInfo{}) || called {
				t.Fatalf("invalid path/context constructed checkpoint: %+v %v called=%t", got, err, called)
			}
			if name == "existing-file" {
				after, err := os.ReadFile(path)
				if err != nil || !bytes.Equal(before, after) {
					t.Fatal("existing bytes changed", err)
				}
			}
			entries, err := filepath.Glob(filepath.Join(parent, ".auth-authority-checkpoint-*"))
			if err != nil || len(entries) != 0 {
				t.Fatal("failed path retained owned temporary", entries, err)
			}
			if name == "missing-parent" {
				if _, err := os.Stat(filepath.Dir(path)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("materializer created parent: %v", err)
				}
			}
		})
	}
}

func TestMaterializeAuthorityCheckpointPublicationBoundaries(t *testing.T) {
	source := newAuthorityCheckpointTestSource(t)
	for _, name := range []string{"pre-link-error", "pre-link-cancel", "link-loser", "parent-sync-error", "post-link-cancel"} {
		t.Run(name, func(t *testing.T) {
			parent := t.TempDir()
			path := filepath.Join(parent, "auth.db")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			injected := errors.New("injected local publication boundary")
			beforeLink := func() error { return nil }
			synced := false
			syncDir := func(dir string) error {
				synced = true
				if name == "parent-sync-error" {
					return injected
				}
				if name == "post-link-cancel" {
					cancel()
				}
				return utils.SyncDir(dir)
			}
			switch name {
			case "pre-link-error":
				beforeLink = func() error { return injected }
			case "pre-link-cancel":
				beforeLink = func() error { cancel(); return nil }
			case "link-loser":
				beforeLink = func() error { return os.WriteFile(path, []byte("independent winner"), 0600) }
			}
			got, err := materializeAuthorityCheckpoint(ctx, source.image, path, source.identity, beforeLink, syncDir)
			if err == nil || got != (CheckpointInfo{}) {
				t.Fatalf("fault boundary returned success: %+v %v", got, err)
			}
			switch name {
			case "pre-link-error", "pre-link-cancel":
				if synced {
					t.Fatal("pre-publication refusal reached parent Sync")
				}
				if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("pre-link failure published: %v", err)
				}
				assertAuthorityCheckpointTestClean(t, parent)
			case "link-loser":
				raw, err := os.ReadFile(path)
				if err != nil || string(raw) != "independent winner" || synced {
					t.Fatal("loser replaced winner or claimed parent completion", err)
				}
				assertAuthorityCheckpointTestClean(t, parent, "auth.db")
			default:
				if !synced {
					t.Fatal("published path skipped parent Sync attempt")
				}
				assertAuthorityCheckpointTestRaw(t, path, source)
				assertAuthorityCheckpointTestClean(t, parent, "auth.db")
			}
		})
	}
}

func TestMaterializeAuthorityCheckpointConcurrentNoReplace(t *testing.T) {
	source := newAuthorityCheckpointTestSource(t)
	parent := t.TempDir()
	path := filepath.Join(parent, "auth.db")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ready := make(chan struct{}, 2)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	type outcome struct {
		info CheckpointInfo
		err  error
	}
	results := make(chan outcome, 2)
	finished := make(chan struct{}, 2)
	defer func() {
		cancel()
		unblock()
		for i := 0; i < 2; i++ {
			select {
			case <-finished:
			case <-time.After(2 * time.Second):
				t.Error("concurrent checkpoint operation failed to join")
			}
		}
	}()
	for i := 0; i < 2; i++ {
		go func() {
			defer func() { finished <- struct{}{} }()
			info, err := materializeAuthorityCheckpoint(ctx, source.image, path, source.identity, func() error {
				ready <- struct{}{}
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}, utils.SyncDir)
			results <- outcome{info, err}
		}()
	}
	for i := 0; i < 2; i++ {
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatal("constructors did not reach no-replace boundary", ctx.Err())
		}
	}
	unblock()
	success, refused := 0, 0
	for i := 0; i < 2; i++ {
		select {
		case result := <-results:
			if result.err == nil {
				if result.info != source.info {
					t.Fatalf("winner information differs: %+v", result.info)
				}
				success++
			} else {
				if !errors.Is(result.err, os.ErrExist) || result.info != (CheckpointInfo{}) {
					t.Fatalf("loser returned wrong result: %+v %v", result.info, result.err)
				}
				refused++
			}
		case <-ctx.Done():
			t.Fatal("concurrent publication did not finish", ctx.Err())
		}
	}
	if success != 1 || refused != 1 {
		t.Fatalf("no-replace results success=%d refused=%d", success, refused)
	}
	assertAuthorityCheckpointTestRaw(t, path, source)
	assertAuthorityCheckpointTestClean(t, parent, "auth.db")
}

func TestMaterializeAuthorityCheckpointUsesNativeNotGlobalMarker(t *testing.T) {
	source := newAuthorityCheckpointTestSource(t)
	image := cloneAuthorityCheckpointTestImage(t, source.image)
	// Format-level unit counterexample: a later globally decided abort leaves
	// Auth's original committed native watermark/payload hash unchanged.
	entry := authority.Entry{Sequence: image.Last + 1, Epoch: image.SourceEpoch, Incarnation: image.SourceIncarnation, Domain: "unapplied-abort", Previous: image.HeadHash}
	raw, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	sum := xxh3.Hash128(raw).Bytes()
	entry.Hash = hex.EncodeToString(sum[:])
	entry.Decision = "abort"
	image.Journal = append(image.Journal, entry)
	image.Last++
	image.Committed++
	image.Applied++
	image.HeadHash = entry.Hash
	if err := authority.ValidateAuthoritySnapshotImage(image); err != nil {
		t.Fatalf("native/global counterexample invalid: %v", err)
	}
	path := filepath.Join(t.TempDir(), "auth.db")
	got, err := MaterializeAuthorityCheckpoint(t.Context(), image, path, source.identity)
	if err != nil || got != source.info || got.Sequence == image.Applied {
		t.Fatalf("materializer confused native/global application cut: %+v %v", got, err)
	}
	assertAuthorityCheckpointTestRaw(t, path, source)
}
