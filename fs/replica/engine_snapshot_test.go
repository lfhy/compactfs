package replica

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

type namespaceSnapshotTestNode struct {
	ctx       context.Context
	cancel    context.CancelFunc
	root      string
	authority *clustermeta.Authority
	base      *meta.BoltEngine
	engine    *Engine
	namespace *meta.Namespace
	closed    bool
}

func snapshotTestAuthorityConfig(directory string) clustermeta.Config {
	return clustermeta.Config{
		Directory: directory, ClusterID: "replica-namespace-snapshot",
		NodeID: "meta", PeerNodeID: "raft:replica-namespace-snapshot",
		Incarnation: "generation", Epoch: 3, Role: clustermeta.Follower,
		Weighted: true, ReplicationTimeout: 2 * time.Second,
	}
}

func snapshotTestRaftConfig(directory string) raft.Config {
	return raft.Config{
		Directory: filepath.Join(directory, "raft"), ClusterID: "replica-namespace-snapshot",
		NodeID: "meta", Members: []raft.Member{{ID: "meta", Weight: 1, Priority: 1}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond,
		RPCTimeout: 100 * time.Millisecond,
	}
}

func newNamespaceSnapshotTestNode(t *testing.T) *namespaceSnapshotTestNode {
	t.Helper()
	return newNamespaceSnapshotTestNodeAt(t, t.TempDir())
}

func newNamespaceSnapshotTestNodeAt(t *testing.T, root string) *namespaceSnapshotTestNode {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	node, err := openNamespaceSnapshotTestNode(ctx, root, true)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	node.cancel = cancel
	t.Cleanup(func() { node.close(t) })
	return node
}

// openNamespaceSnapshotTestNode owns every partially-created handle on error.
// Initialization is optional so a caller testing recovery reopens an existing
// Authority/Raft directory instead of replacing its genesis files. A cold
// caller receives no live Namespace: it must inspect EngineStore.Load directly
// and must not replay an EnsureFormat transaction during verification.
func openNamespaceSnapshotTestNode(ctx context.Context, root string, initialize bool) (*namespaceSnapshotTestNode, error) {
	return openNamespaceSnapshotTestNodeWithRaftContext(ctx, ctx, root, initialize)
}

func openNamespaceSnapshotTestNodeWithRaftContext(startupCtx, raftCtx context.Context, root string, initialize bool) (*namespaceSnapshotTestNode, error) {
	authority, err := clustermeta.Open(snapshotTestAuthorityConfig(filepath.Join(root, "authority")))
	if err != nil {
		return nil, err
	}
	base, err := meta.OpenBolt(filepath.Join(root, "namespace.db"), meta.BoltOptions{SyncPolicy: meta.SyncAlways})
	if err != nil {
		return nil, errors.Join(err, authority.Close())
	}
	engine, err := NewEngine(base, authority, "namespace")
	if err != nil {
		authorityErr := authority.Close()
		baseErr := base.Close()
		return nil, errors.Join(err, authorityErr, baseErr)
	}
	closeStarted := func(cause error) error {
		// Raft Apply borrows base through Engine. Stop Authority before closing
		// the native engine so no late Apply can observe a closed database.
		authorityErr := authority.Close()
		engineErr := engine.Close()
		return errors.Join(cause, authorityErr, engineErr)
	}
	cfg := snapshotTestRaftConfig(filepath.Join(root, "authority"))
	if initialize {
		if err = raft.Initialize(cfg); err != nil {
			return nil, closeStarted(err)
		}
	}
	if err = authority.StartWeightedRaft(raftCtx, cfg, func(context.Context, clustermeta.Status) error { return nil }); err != nil {
		return nil, closeStarted(err)
	}
	if _, err = waitNamespaceSnapshotNodeReady(startupCtx, authority); err != nil {
		return nil, closeStarted(err)
	}
	volumeFormat, err := fsformat.New(64 << 10)
	if err != nil {
		return nil, closeStarted(err)
	}
	var namespace *meta.Namespace
	if initialize {
		namespace, err = meta.OpenNamespace(startupCtx, engine)
		if err != nil {
			return nil, closeStarted(err)
		}
		if _, err = meta.EnsureFormat(startupCtx, engine, volumeFormat); err != nil {
			return nil, closeStarted(err)
		}
	} else {
		storedFormat, found, readErr := meta.ReadFormat(startupCtx, engine)
		if readErr != nil {
			return nil, closeStarted(readErr)
		}
		if !found || !storedFormat.Equal(volumeFormat) {
			return nil, closeStarted(fmt.Errorf("cold namespace format marker is missing or differs from expected"))
		}
		stored, loadErr := (&meta.EngineStore{Engine: engine}).Load(startupCtx)
		if loadErr != nil {
			return nil, closeStarted(loadErr)
		}
		if err = stored.Validate(); err != nil {
			return nil, closeStarted(fmt.Errorf("cold namespace snapshot validation: %w", err))
		}
	}
	if _, err = waitNamespaceSnapshotNodeReady(startupCtx, authority); err != nil {
		return nil, closeStarted(err)
	}
	return &namespaceSnapshotTestNode{ctx: startupCtx, root: root, authority: authority, base: base, engine: engine, namespace: namespace}, nil
}

func (n *namespaceSnapshotTestNode) close(t *testing.T) {
	t.Helper()
	if n == nil || n.closed {
		return
	}
	n.closed = true
	if err := n.authority.Close(); err != nil {
		t.Errorf("close authority: %v", err)
	}
	if err := n.engine.Close(); err != nil {
		t.Errorf("close namespace engine: %v", err)
	}
	if n.cancel != nil {
		n.cancel()
	}
}

func waitNamespaceSnapshotNode(t *testing.T, ctx context.Context, authority *clustermeta.Authority) clustermeta.Status {
	t.Helper()
	status, err := waitNamespaceSnapshotNodeReady(ctx, authority)
	if err != nil {
		t.Fatal(err)
	}
	return status
}

func waitNamespaceSnapshotNodeReady(ctx context.Context, authority *clustermeta.Authority) (clustermeta.Status, error) {
	for {
		status := authority.Status()
		if status.Active && status.Ready && !status.Pending &&
			status.Last == status.Committed && status.Applied == status.Committed {
			return status, nil
		}
		select {
		case <-ctx.Done():
			return status, fmt.Errorf("authority did not reach a stable active prefix: %+v / %+v: %w",
				status, authority.RaftStatus(), ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func captureLocalNamespaceDomain(t *testing.T, ctx context.Context, authority *clustermeta.Authority) clustermeta.SnapshotDomain {
	t.Helper()
	waitNamespaceSnapshotNode(t, ctx, authority)
	snapshot, err := authority.CreateLocalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	info, err := authority.InspectLocalSnapshot(ctx, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	for _, domain := range info.Domains {
		if domain.Domain == "namespace" {
			return domain
		}
	}
	t.Fatal("local snapshot omitted namespace domain")
	return clustermeta.SnapshotDomain{}
}

func readNamespaceMarker(t *testing.T, ctx context.Context, engine meta.Engine) uint64 {
	t.Helper()
	sequence, err := meta.ReadReplicatedSequence(ctx, engine, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	return sequence
}

func rawNamespaceSnapshot(t *testing.T, ctx context.Context, engine meta.Engine) []byte {
	t.Helper()
	snapshotter, ok := engine.(meta.Snapshotter)
	if !ok {
		t.Fatal("metadata engine cannot snapshot")
	}
	var image bytes.Buffer
	if err := snapshotter.Snapshot(ctx, &image); err != nil {
		t.Fatal(err)
	}
	return append([]byte(nil), image.Bytes()...)
}

func namespaceTailPayload(t *testing.T, ctx context.Context, engine meta.Engine, key, value string) []byte {
	t.Helper()
	payload, err := meta.PrepareReplication(ctx, engine, func(tx meta.Tx) error {
		return tx.Put([]byte("snapshot-test-tail"), []byte(key), []byte(value))
	})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func tamperNamespacePayload(t *testing.T, payload []byte) []byte {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "tamper-*.db")
	if err != nil {
		t.Fatal(err)
	}
	path := file.Name()
	if _, err = file.Write(payload); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err = file.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	var rootKey [8]byte
	binary.BigEndian.PutUint64(rootKey[:], 1)
	err = db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte("entries"))
		if bucket == nil {
			return errors.New("entries bucket missing from captured image")
		}
		value := append([]byte(nil), bucket.Get(rootKey[:])...)
		if len(value) == 0 {
			return errors.New("root entry missing from captured image")
		}
		value[len(value)-1] ^= 0xff
		return bucket.Put(rootKey[:], value)
	})
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = bolt.Open(path, 0o600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	err = db.View(func(tx *bolt.Tx) error {
		_, err := tx.WriteTo(&output)
		return err
	})
	err = errors.Join(err, db.Close())
	if err != nil {
		t.Fatal(err)
	}
	return output.Bytes()
}

func installNamespaceDomain(t *testing.T, ctx context.Context, domain clustermeta.SnapshotDomain, kind string) (string, meta.Engine) {
	t.Helper()
	destination := filepath.Join(t.TempDir(), "database")
	digest := sha256.Sum256(domain.Payload)
	info, err := meta.InstallFreshNamespace(
		ctx, bytes.NewReader(domain.Payload),
		meta.Options{Path: destination, Engine: kind},
		meta.NamespaceExpectation{
			Domain: domain.Domain, AppliedSequence: domain.Applied,
			Bytes: int64(len(domain.Payload)), SHA256: hex.EncodeToString(digest[:]),
		},
		meta.NamespaceLimits{},
	)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Published || !info.Durable || info.Bytes != int64(len(domain.Payload)) || info.SHA256 == "" {
		t.Fatalf("fresh namespace install result: %+v", info)
	}
	engine, err := meta.Open(meta.Options{Path: destination, Engine: kind, SyncPolicy: meta.SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	return destination, engine
}

func newUnstartedNamespaceAuthority(t *testing.T) *clustermeta.Authority {
	t.Helper()
	authority, err := clustermeta.Open(snapshotTestAuthorityConfig(filepath.Join(t.TempDir(), "authority")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := authority.Close(); err != nil {
			t.Errorf("close verifier authority: %v", err)
		}
	})
	return authority
}

func TestNamespaceSnapshotParticipantCaptureVerifyAndReceipt(t *testing.T) {
	node := newNamespaceSnapshotTestNode(t)
	ctx := node.ctx
	if _, err := node.namespace.Create(ctx, 1, "before", meta.KindFile, 0o600, 1, 1); err != nil {
		t.Fatal(err)
	}
	domain := captureLocalNamespaceDomain(t, ctx, node.authority)
	marker := readNamespaceMarker(t, ctx, node.engine)
	if domain.Version != clustermeta.SnapshotDomainVersion || domain.Domain != "namespace" ||
		domain.Applied != marker || len(domain.Payload) == 0 {
		t.Fatalf("captured namespace cut: %+v marker=%d", domain, marker)
	}

	wrongVersion := domain
	wrongVersion.Version++
	if err := node.engine.restoreSnapshot(ctx, wrongVersion); !errors.Is(err, errNamespaceSnapshot) {
		t.Fatalf("wrong version error=%v", err)
	}
	wrongDomain := domain
	wrongDomain.Domain = "placement"
	if err := node.engine.restoreSnapshot(ctx, wrongDomain); !errors.Is(err, errNamespaceSnapshot) {
		t.Fatalf("wrong domain error=%v", err)
	}
	wrongCut := domain
	wrongCut.Applied++
	if err := node.engine.restoreSnapshot(ctx, wrongCut); !errors.Is(err, errNamespaceSnapshot) {
		t.Fatalf("wrong cut error=%v", err)
	}

	before := rawNamespaceSnapshot(t, ctx, node.engine)
	if err := node.engine.restoreSnapshot(ctx, domain); err != nil {
		t.Fatal(err)
	}
	if err := node.engine.restoreSnapshot(ctx, domain); err != nil {
		t.Fatalf("idempotent restore: %v", err)
	}
	if after := rawNamespaceSnapshot(t, ctx, node.engine); !bytes.Equal(before, after) {
		t.Fatal("restore verification modified the current namespace database")
	}

	tampered := domain
	tampered.Payload = tamperNamespacePayload(t, domain.Payload)
	if err := node.engine.restoreSnapshot(ctx, tampered); !errors.Is(err, errNamespaceSnapshot) {
		t.Fatalf("tampered payload error=%v", err)
	}
	if after := rawNamespaceSnapshot(t, ctx, node.engine); !bytes.Equal(before, after) {
		t.Fatal("rejected payload modified the current namespace database")
	}

	// A legitimate tail Apply extends the receipt only when the native marker is
	// raised by that exact sequence. Replaying the same cut remains idempotent.
	tail := namespaceTailPayload(t, ctx, node.engine.Base(), "legitimate", "one")
	if err := node.engine.Apply(ctx, domain.Applied+1, tail); err != nil {
		t.Fatal(err)
	}
	if got := readNamespaceMarker(t, ctx, node.engine); got != domain.Applied+1 {
		t.Fatalf("tail marker=%d want=%d", got, domain.Applied+1)
	}
	if err := node.engine.restoreSnapshot(ctx, domain); err != nil {
		t.Fatalf("restore after verified tail apply: %v", err)
	}

	// A direct Base mutation can raise the same marker without passing Apply's
	// receipt boundary. The old snapshot must not accept that arbitrary state.
	external := namespaceTailPayload(t, ctx, node.engine.Base(), "external", "two")
	if err := meta.ApplyReplication(ctx, node.engine.Base(), "namespace", domain.Applied+2, external); err != nil {
		t.Fatal(err)
	}
	if err := node.engine.restoreSnapshot(ctx, domain); !errors.Is(err, errNamespaceSnapshot) {
		t.Fatalf("unobserved watermark error=%v", err)
	}
}

func TestNamespaceSnapshotParticipantInstalledCanonicalState(t *testing.T) {
	node := newNamespaceSnapshotTestNode(t)
	ctx := node.ctx
	if _, err := node.namespace.Create(ctx, 1, "installed", meta.KindFile, 0o600, 1, 1); err != nil {
		t.Fatal(err)
	}
	domain := captureLocalNamespaceDomain(t, ctx, node.authority)

	for _, kind := range []string{meta.EngineBolt, meta.EngineNative} {
		t.Run(kind, func(t *testing.T) {
			_, base := installNamespaceDomain(t, ctx, domain, kind)
			authority := newUnstartedNamespaceAuthority(t)
			engine, err := NewEngine(base, authority, "namespace")
			if err != nil {
				_ = base.Close()
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := engine.Close(); err != nil {
					t.Errorf("close installed engine: %v", err)
				}
			})
			if got := readNamespaceMarker(t, ctx, engine.Base()); got != domain.Applied {
				t.Fatalf("installed marker=%d want=%d", got, domain.Applied)
			}
			before := rawNamespaceSnapshot(t, ctx, engine)
			if err = engine.restoreSnapshot(ctx, domain); err != nil {
				t.Fatal(err)
			}
			if err = engine.restoreSnapshot(ctx, domain); err != nil {
				t.Fatalf("duplicate installed restore: %v", err)
			}
			if after := rawNamespaceSnapshot(t, ctx, engine); !bytes.Equal(before, after) {
				t.Fatal("installed restore modified the rebased canonical image")
			}
			namespace, err := meta.OpenNamespace(ctx, engine.Base())
			if err != nil {
				t.Fatal(err)
			}
			if _, err = namespace.Lookup(1, "installed"); err != nil {
				t.Fatalf("installed namespace data lost: %v", err)
			}
		})
	}
}

func TestNamespaceSnapshotParticipantRejectsUnprovenWatermark(t *testing.T) {
	node := newNamespaceSnapshotTestNode(t)
	ctx := node.ctx
	if _, err := node.namespace.Create(ctx, 1, "ahead", meta.KindFile, 0o600, 1, 1); err != nil {
		t.Fatal(err)
	}
	domain := captureLocalNamespaceDomain(t, ctx, node.authority)
	tail := namespaceTailPayload(t, ctx, node.engine.Base(), "ahead", "value")
	if err := node.engine.Apply(ctx, domain.Applied+1, tail); err != nil {
		t.Fatal(err)
	}
	before := rawNamespaceSnapshot(t, ctx, node.engine)
	if err := node.engine.restoreSnapshot(ctx, domain); !errors.Is(err, errNamespaceSnapshot) {
		t.Fatalf("ahead without receipt error=%v", err)
	}
	if after := rawNamespaceSnapshot(t, ctx, node.engine); !bytes.Equal(before, after) {
		t.Fatal("rejected ahead state changed the current namespace database")
	}
}

func TestNamespaceSnapshotParticipantRejectsMarkerBehindCut(t *testing.T) {
	node := newNamespaceSnapshotTestNode(t)
	ctx := node.ctx
	if _, err := node.namespace.Create(ctx, 1, "source", meta.KindFile, 0o600, 1, 1); err != nil {
		t.Fatal(err)
	}
	domain := captureLocalNamespaceDomain(t, ctx, node.authority)
	if domain.Applied == 0 {
		t.Fatal("test requires a nonzero namespace cut")
	}

	empty, err := meta.OpenBolt(filepath.Join(t.TempDir(), "empty.db"), meta.BoltOptions{SyncPolicy: meta.SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	authority := newUnstartedNamespaceAuthority(t)
	engine, err := NewEngine(empty, authority, "namespace")
	if err != nil {
		_ = empty.Close()
		t.Fatal(err)
	}
	defer engine.Close()
	before := rawNamespaceSnapshot(t, ctx, engine)
	if err = engine.restoreSnapshot(ctx, domain); !errors.Is(err, errNamespaceSnapshot) {
		t.Fatalf("behind marker error=%v", err)
	}
	if after := rawNamespaceSnapshot(t, ctx, engine); !bytes.Equal(before, after) {
		t.Fatal("behind-marker rejection changed the target database")
	}
}

func TestNamespaceSnapshotParticipantRaftRestartReplaysTail(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EngineNative} {
		t.Run(kind, func(t *testing.T) {
			source := newNamespaceSnapshotTestNode(t)
			ctx := source.ctx
			if _, err := source.namespace.Create(ctx, 1, "before-tail", meta.KindFile, 0o600, 1, 1); err != nil {
				t.Fatal(err)
			}
			domain := captureLocalNamespaceDomain(t, ctx, source.authority)
			installedPath, installed := installNamespaceDomain(t, ctx, domain, kind)
			if _, err := source.namespace.Create(ctx, 1, "tail", meta.KindFile, 0o600, 1, 1); err != nil {
				t.Fatal(err)
			}
			waitNamespaceSnapshotNode(t, ctx, source.authority)
			tailMarker := readNamespaceMarker(t, ctx, source.engine)
			if tailMarker <= domain.Applied {
				t.Fatalf("tail marker=%d did not advance past cut=%d", tailMarker, domain.Applied)
			}
			source.close(t)

			restartCtx, cancelRestart := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancelRestart()
			authority, err := clustermeta.Open(snapshotTestAuthorityConfig(filepath.Join(source.root, "authority")))
			if err != nil {
				_ = installed.Close()
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := authority.Close(); err != nil {
					t.Errorf("close restarted authority: %v", err)
				}
			})
			engine, err := NewEngine(installed, authority, "namespace")
			if err != nil {
				_ = installed.Close()
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := engine.Close(); err != nil {
					t.Errorf("close restarted engine: %v", err)
				}
			})
			if err = authority.StartWeightedRaft(restartCtx, snapshotTestRaftConfig(filepath.Join(source.root, "authority")),
				func(context.Context, clustermeta.Status) error { return nil }); err != nil {
				t.Fatal(err)
			}
			waitNamespaceSnapshotNode(t, restartCtx, authority)
			if got := readNamespaceMarker(t, restartCtx, engine); got != tailMarker {
				t.Fatalf("restarted marker=%d want=%d", got, tailMarker)
			}
			namespace, err := meta.OpenNamespace(restartCtx, engine)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = namespace.Lookup(1, "before-tail"); err != nil {
				t.Fatalf("snapshot state missing after tail replay: %v", err)
			}
			if _, err = namespace.Lookup(1, "tail"); err != nil {
				t.Fatalf("retained tail was not replayed: %v", err)
			}
			if err = engine.restoreSnapshot(restartCtx, domain); err != nil {
				t.Fatalf("duplicate restore after tail replay: %v", err)
			}
			tampered := domain
			tampered.Payload = tamperNamespacePayload(t, domain.Payload)
			if err = engine.restoreSnapshot(restartCtx, tampered); !errors.Is(err, errNamespaceSnapshot) {
				t.Fatalf("tampered restore after tail replay=%v", err)
			}
			if _, err = os.Stat(installedPath); err != nil {
				t.Fatalf("installed database disappeared: %v", err)
			}
		})
	}
}
