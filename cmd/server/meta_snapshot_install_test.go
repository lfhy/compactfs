package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils/raft"
)

func newNamespaceInstallImage(t *testing.T, cut uint64, name string) clustermeta.SnapshotDomain {
	t.Helper()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "source.db")
	engine, err := meta.OpenBolt(path, meta.BoltOptions{SyncPolicy: meta.SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	volumeFormat, err := fsformat.New(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = meta.EnsureFormat(ctx, engine, volumeFormat); err != nil {
		t.Fatal(err)
	}
	namespace, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = namespace.Create(ctx, 1, name, meta.KindFile, 0o600, 1, 1); err != nil {
		t.Fatal(err)
	}
	payload, err := meta.PrepareReplication(ctx, engine, func(tx meta.Tx) error {
		return tx.Put([]byte("namespace-install-test"), []byte("generation"), []byte(name))
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = meta.ApplyReplication(ctx, engine, "namespace", cut, payload); err != nil {
		t.Fatal(err)
	}
	if err = engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	snapshotter := engine
	var image bytes.Buffer
	if err = snapshotter.Snapshot(ctx, &image); err != nil {
		t.Fatal(err)
	}
	return clustermeta.SnapshotDomain{
		Version: clustermeta.SnapshotDomainVersion,
		Domain:  "namespace",
		Applied: cut,
		Payload: append([]byte(nil), image.Bytes()...),
	}
}

func installNamespaceImageAt(t *testing.T, image clustermeta.SnapshotDomain, path, engine string) {
	t.Helper()
	digest := sha256.Sum256(image.Payload)
	info, err := meta.InstallFreshNamespace(context.Background(), bytes.NewReader(image.Payload),
		meta.Options{Path: path, Engine: engine},
		meta.NamespaceExpectation{
			Domain: "namespace", AppliedSequence: image.Applied,
			Bytes: int64(len(image.Payload)), SHA256: hex.EncodeToString(digest[:]),
		}, meta.NamespaceLimits{})
	if err != nil {
		t.Fatal(err)
	}
	if !info.Published || !info.Durable {
		t.Fatalf("installed namespace image is not durable: %+v", info)
	}
}

func applyNamespaceInstallTail(t *testing.T, path, engine string, sequence uint64, name string) {
	t.Helper()
	ctx := context.Background()
	base, err := meta.Open(meta.Options{Path: path, Engine: engine, SyncPolicy: meta.SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := meta.PrepareReplication(ctx, base, func(tx meta.Tx) error {
		return tx.Put([]byte("namespace-install-test"), []byte("tail"), []byte(name))
	})
	if err != nil {
		_ = base.Close()
		t.Fatal(err)
	}
	err = meta.ApplyReplication(ctx, base, "namespace", sequence, payload)
	err = errors.Join(err, base.Close())
	if err != nil {
		t.Fatal(err)
	}
}

func openNamespaceInstallTarget(t *testing.T, path, engine string) (meta.Engine, *meta.Namespace, uint64) {
	t.Helper()
	ctx := context.Background()
	base, err := meta.Open(meta.Options{Path: path, Engine: engine, SyncPolicy: meta.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	sequence, err := meta.ReadReplicatedSequence(ctx, base, "namespace")
	if err != nil {
		_ = base.Close()
		t.Fatal(err)
	}
	namespace, err := meta.OpenNamespace(ctx, base)
	if err != nil {
		_ = base.Close()
		t.Fatal(err)
	}
	return base, namespace, sequence
}

func namespacePathDigest(t *testing.T, path string) string {
	t.Helper()
	digest := sha256.New()
	err := filepath.Walk(path, func(current string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(path, current)
		if err != nil {
			return err
		}
		fmt.Fprintf(digest, "%s\x00%d\x00", relative, info.Mode())
		if !info.Mode().IsRegular() {
			return nil
		}
		file, err := os.Open(current)
		if err != nil {
			return err
		}
		_, err = io.Copy(digest, file)
		return errors.Join(err, file.Close())
	})
	if err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(digest.Sum(nil))
}

func namespaceTargetDigest(t *testing.T, path string) string {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.IsDir() {
		return "directory:" + namespacePathDigest(t, path)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(body)
	return "file:" + hex.EncodeToString(digest[:])
}

func TestInstallNamespaceSnapshotTargetAllEngines(t *testing.T) {
	ctx := context.Background()
	for _, engine := range []string{meta.EngineBolt, meta.EngineNative} {
		t.Run(engine, func(t *testing.T) {
			for _, state := range []string{"absent", "behind", "ahead", "same-cut"} {
				t.Run(state, func(t *testing.T) {
					root := t.TempDir()
					target := filepath.Join(root, "namespace.db")
					if engine == meta.EngineNative {
						target = filepath.Join(root, "namespace")
					}
					image := newNamespaceInstallImage(t, 4, "final-"+state)
					wantBackupCut := uint64(0)
					switch state {
					case "absent":
					case "behind":
						old := newNamespaceInstallImage(t, 2, "old-behind")
						installNamespaceImageAt(t, old, target, engine)
						wantBackupCut = 2
					case "ahead":
						old := newNamespaceInstallImage(t, 3, "old-ahead")
						installNamespaceImageAt(t, old, target, engine)
						applyNamespaceInstallTail(t, target, engine, 5, "tail-ahead")
						wantBackupCut = 5
					case "same-cut":
						old := newNamespaceInstallImage(t, 4, "old-same-cut")
						installNamespaceImageAt(t, old, target, engine)
						wantBackupCut = 4
					}
					result, err := installNamespaceSnapshotTarget(ctx, image, meta.Options{Path: target, Engine: engine})
					if err != nil {
						t.Fatal(err)
					}
					if result.Applied != image.Applied || result.Bytes != int64(len(image.Payload)) {
						t.Fatalf("install result=%+v image=%d bytes", result, len(image.Payload))
					}
					base, namespace, marker := openNamespaceInstallTarget(t, target, engine)
					if marker != image.Applied {
						t.Fatalf("target marker=%d want=%d", marker, image.Applied)
					}
					if _, err = namespace.Lookup(1, "final-"+state); err != nil {
						t.Fatalf("new namespace data missing: %v", err)
					}
					if err = base.Close(); err != nil {
						t.Fatal(err)
					}
					if wantBackupCut == 0 {
						if result.Backup != "" {
							t.Fatalf("absent target produced backup %q", result.Backup)
						}
					} else {
						if result.Backup == "" {
							t.Fatal("replaced target did not retain a backup")
						}
						backup, _, backupMarker := openNamespaceInstallTarget(t, result.Backup, engine)
						if backupMarker != wantBackupCut {
							t.Fatalf("backup marker=%d want=%d", backupMarker, wantBackupCut)
						}
						if err = backup.Close(); err != nil {
							t.Fatal(err)
						}
					}
				})
			}
		})
	}
}

func TestInstallNamespaceSnapshotTargetRejectsUnsafeInputsWithoutChangingTarget(t *testing.T) {
	ctx := context.Background()
	valid := newNamespaceInstallImage(t, 4, "valid")
	for _, engine := range []string{meta.EngineBolt, meta.EngineNative} {
		t.Run(engine+"/corrupt-payload", func(t *testing.T) {
			root := t.TempDir()
			target := filepath.Join(root, "target")
			installNamespaceImageAt(t, newNamespaceInstallImage(t, 2, "old"), target, engine)
			before := namespaceTargetDigest(t, target)
			corrupt := valid
			corrupt.Payload = append([]byte(nil), valid.Payload...)
			corrupt.Payload[0] ^= 0xff
			if _, err := installNamespaceSnapshotTarget(ctx, corrupt, meta.Options{Path: target, Engine: engine}); err == nil {
				t.Fatal("corrupt payload was accepted")
			}
			if after := namespaceTargetDigest(t, target); after != before {
				t.Fatal("corrupt payload changed the target")
			}
		})
	}

	t.Run("bbolt-directory", func(t *testing.T) {
		root := t.TempDir()
		target := filepath.Join(root, "target")
		if err := os.Mkdir(target, 0o700); err != nil {
			t.Fatal(err)
		}
		if _, err := installNamespaceSnapshotTarget(ctx, valid, meta.Options{Path: target, Engine: meta.EngineBolt}); err == nil {
			t.Fatal("bbolt directory target was accepted")
		}
	})
	t.Run("native-file", func(t *testing.T) {
		root := t.TempDir()
		target := filepath.Join(root, "target")
		if err := os.WriteFile(target, []byte("user data"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := installNamespaceSnapshotTarget(ctx, valid, meta.Options{Path: target, Engine: meta.EngineNative}); err == nil {
			t.Fatal("native file target was accepted")
		}
	})
	t.Run("symlink", func(t *testing.T) {
		root := t.TempDir()
		linked := filepath.Join(root, "linked")
		if err := os.Mkdir(linked, 0o700); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(root, "target")
		if err := os.Symlink(linked, target); err != nil {
			t.Fatal(err)
		}
		if _, err := installNamespaceSnapshotTarget(ctx, valid, meta.Options{Path: target, Engine: meta.EngineNative}); err == nil {
			t.Fatal("symlink target was accepted")
		}
		info, err := os.Lstat(target)
		if err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("symlink target changed: info=%v err=%v", info, err)
		}
	})
}

func testNamespaceTargetPlan(t *testing.T, image clustermeta.SnapshotDomain, options meta.Options, ops snapshotTargetOps, installs *atomic.Int32, verifier func(context.Context, string) error) snapshotTargetPlan {
	t.Helper()
	target, err := filepath.Abs(options.Path)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := options.Kind()
	if err != nil {
		t.Fatal(err)
	}
	kind, err := snapshotKindForEngine(engine)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(image.Payload)
	expected := meta.NamespaceExpectation{
		Domain: "namespace", AppliedSequence: image.Applied,
		Bytes: int64(len(image.Payload)), SHA256: hex.EncodeToString(digest[:]),
	}
	install := func(ctx context.Context, candidate string) (snapshotCandidatePublication, error) {
		installs.Add(1)
		info, err := meta.InstallFreshNamespace(ctx, bytes.NewReader(image.Payload),
			meta.Options{Path: candidate, Engine: engine}, expected, meta.NamespaceLimits{})
		return snapshotCandidatePublication{Published: info.Published, Durable: info.Durable}, err
	}
	verify := verifier
	if verify == nil {
		verify = func(ctx context.Context, path string) error {
			return verifyNamespaceSnapshotTarget(ctx, path, engine, image)
		}
	}
	return snapshotTargetPlan{
		Domain: "namespace", Applied: image.Applied, PayloadBytes: int64(len(image.Payload)),
		PayloadSHA256: hex.EncodeToString(digest[:]), Target: target, Engine: engine, TargetKind: kind,
		InstallCandidate: install, VerifyCandidate: verify, Ops: ops,
	}
}

func TestReplaceSnapshotTargetCandidateFailurePreservesTarget(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	target := filepath.Join(root, "target")
	installNamespaceImageAt(t, newNamespaceInstallImage(t, 2, "old"), target, meta.EngineBolt)
	before := namespaceTargetDigest(t, target)
	image := newNamespaceInstallImage(t, 4, "candidate")
	var installs atomic.Int32
	failure := errors.New("injected candidate verification failure")
	plan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: meta.EngineBolt}, snapshotTargetOps{},
		&installs, func(context.Context, string) error { return failure })
	if _, err := replaceSnapshotTarget(ctx, plan); !errors.Is(err, failure) {
		t.Fatalf("replace error=%v", err)
	}
	if installs.Load() != 1 {
		t.Fatalf("candidate install calls=%d", installs.Load())
	}
	if after := namespaceTargetDigest(t, target); after != before {
		t.Fatal("failed candidate changed the old target")
	}
	if _, found, err := readSnapshotInstallJournal(target); err != nil || found {
		t.Fatalf("failed candidate journal found=%v err=%v", found, err)
	}
}

func TestReplaceSnapshotTargetResumesBothRenameBoundaries(t *testing.T) {
	ctx := context.Background()
	for _, boundary := range []string{"after-backup-rename", "after-publication-rename"} {
		t.Run(boundary, func(t *testing.T) {
			root := t.TempDir()
			target := filepath.Join(root, "target")
			old := newNamespaceInstallImage(t, 2, "old-boundary")
			installNamespaceImageAt(t, old, target, meta.EngineBolt)
			oldDigest := namespaceTargetDigest(t, target)
			image := newNamespaceInstallImage(t, 4, "new-boundary")
			var installs atomic.Int32
			failure := errors.New("injected parent sync failure")
			observedFinal := false
			var calls int
			failing := snapshotTargetOps{SyncDir: func(parent string) error {
				calls++
				journal, found, err := readSnapshotInstallJournal(target)
				if err != nil || !found {
					return errors.Join(err, errors.New("missing install journal during sync"))
				}
				_, backupErr := os.Lstat(journal.Backup)
				_, candidateErr := os.Lstat(journal.Candidate)
				targetExists, targetErr := os.Lstat(target)
				if targetErr != nil && !errors.Is(targetErr, os.ErrNotExist) {
					return targetErr
				}
				switch boundary {
				case "after-backup-rename":
					if targetErr != nil && backupErr == nil && candidateErr == nil {
						return failure
					}
				case "after-publication-rename":
					if targetErr == nil && backupErr == nil && errors.Is(candidateErr, os.ErrNotExist) {
						observedFinal = true
						return failure
					}
				}
				_ = targetExists
				return nil
			}}
			plan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: meta.EngineBolt}, failing, &installs, nil)
			if _, err := replaceSnapshotTarget(ctx, plan); !errors.Is(err, failure) {
				t.Fatalf("first replace error=%v", err)
			}
			if installs.Load() != 1 {
				t.Fatalf("first replace installed candidate %d times", installs.Load())
			}
			journal, found, err := readSnapshotInstallJournal(target)
			if err != nil || !found {
				t.Fatalf("pending journal found=%v err=%v", found, err)
			}
			backup := journal.Backup
			if backup == "" {
				t.Fatal("retryable replacement has no backup")
			}
			if _, err = os.Lstat(backup); err != nil {
				t.Fatalf("backup missing after interrupted rename: %v", err)
			}
			if backupDigest := namespaceTargetDigest(t, backup); backupDigest != oldDigest {
				t.Fatal("backup does not contain the exact old target")
			}

			plan.Ops = snapshotTargetOps{}
			result, err := replaceSnapshotTarget(ctx, plan)
			if err != nil {
				t.Fatal(err)
			}
			if installs.Load() != 1 {
				t.Fatalf("retry reinstalled candidate: calls=%d", installs.Load())
			}
			if result.Backup != backup {
				t.Fatalf("retry backup=%q want=%q", result.Backup, backup)
			}
			if _, err = os.Lstat(backup); err != nil {
				t.Fatalf("backup was not retained: %v", err)
			}
			base, namespace, marker := openNamespaceInstallTarget(t, target, meta.EngineBolt)
			if marker != image.Applied {
				t.Fatalf("target marker=%d want=%d", marker, image.Applied)
			}
			if _, err = namespace.Lookup(1, "new-boundary"); err != nil {
				t.Fatal(err)
			}
			if err = base.Close(); err != nil {
				t.Fatal(err)
			}
			if boundary == "after-publication-rename" && !observedFinal {
				t.Fatal("parent was not synced after final target publication")
			}
			if _, found, err = readSnapshotInstallJournal(target); err != nil || found {
				t.Fatalf("completed journal found=%v err=%v", found, err)
			}
			_ = calls
		})
	}
}

type namespaceInstallAuthorityNode struct {
	ctx       context.Context
	cancel    context.CancelFunc
	root      string
	authority *clustermeta.Authority
	engine    *replica.Engine
	namespace *meta.Namespace
	closed    bool
}

func namespaceInstallAuthorityConfig(root string) clustermeta.Config {
	return clustermeta.Config{
		Directory: filepath.Join(root, "authority"), ClusterID: "namespace-install-authority",
		NodeID: "meta", PeerNodeID: "raft:namespace-install-authority",
		Incarnation: "generation", Epoch: 9, Role: clustermeta.Follower,
		Weighted: true, ReplicationTimeout: 2 * time.Second,
	}
}

func namespaceInstallRaftConfig(root string) raft.Config {
	return raft.Config{
		Directory: filepath.Join(root, "authority", "raft"), ClusterID: "namespace-install-authority",
		NodeID: "meta", Members: []raft.Member{{ID: "meta", Weight: 1, Priority: 1}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond,
		RPCTimeout: 100 * time.Millisecond,
	}
}

func waitNamespaceInstallAuthority(t *testing.T, ctx context.Context, authority *clustermeta.Authority) clustermeta.Status {
	t.Helper()
	for {
		status := authority.Status()
		if status.Active && status.Ready && !status.Pending && status.Last == status.Committed && status.Applied == status.Committed {
			return status
		}
		select {
		case <-ctx.Done():
			t.Fatalf("authority did not reach a stable applied prefix: %+v / %+v", status, authority.RaftStatus())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func newNamespaceInstallAuthorityNode(t *testing.T, root string, initialize bool) *namespaceInstallAuthorityNode {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	authority, err := clustermeta.Open(namespaceInstallAuthorityConfig(root))
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	base, err := meta.OpenBolt(filepath.Join(root, "source.db"), meta.BoltOptions{SyncPolicy: meta.SyncAlways})
	if err != nil {
		_ = authority.Close()
		cancel()
		t.Fatal(err)
	}
	engine, err := replica.NewEngine(base, authority, "namespace")
	if err != nil {
		_ = base.Close()
		_ = authority.Close()
		cancel()
		t.Fatal(err)
	}
	cfg := namespaceInstallRaftConfig(root)
	if initialize {
		if err = raft.Initialize(cfg); err != nil {
			_ = engine.Close()
			_ = authority.Close()
			cancel()
			t.Fatal(err)
		}
	}
	if err = authority.StartWeightedRaft(ctx, cfg, func(context.Context, clustermeta.Status) error { return nil }); err != nil {
		_ = engine.Close()
		_ = authority.Close()
		cancel()
		t.Fatal(err)
	}
	waitNamespaceInstallAuthority(t, ctx, authority)
	namespace, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		_ = engine.Close()
		_ = authority.Close()
		cancel()
		t.Fatal(err)
	}
	volumeFormat, err := fsformat.New(64 << 10)
	if err != nil {
		_ = engine.Close()
		_ = authority.Close()
		cancel()
		t.Fatal(err)
	}
	if _, err = meta.EnsureFormat(ctx, engine, volumeFormat); err != nil {
		_ = engine.Close()
		_ = authority.Close()
		cancel()
		t.Fatal(err)
	}
	waitNamespaceInstallAuthority(t, ctx, authority)
	node := &namespaceInstallAuthorityNode{ctx: ctx, cancel: cancel, root: root, authority: authority, engine: engine, namespace: namespace}
	t.Cleanup(func() { node.close(t) })
	return node
}

func (n *namespaceInstallAuthorityNode) close(t *testing.T) {
	t.Helper()
	if n == nil || n.closed {
		return
	}
	n.closed = true
	if err := n.engine.Close(); err != nil {
		t.Errorf("close namespace engine: %v", err)
	}
	if err := n.authority.Close(); err != nil {
		t.Errorf("close authority: %v", err)
	}
	n.cancel()
}

func namespaceDomainFromInfo(t *testing.T, info clustermeta.LocalSnapshotInfo) clustermeta.SnapshotDomain {
	t.Helper()
	for _, domain := range info.Domains {
		if domain.Domain == "namespace" {
			return domain
		}
	}
	t.Fatal("authority snapshot omitted namespace domain")
	return clustermeta.SnapshotDomain{}
}

func TestNamespaceSnapshotInstallThenRaftTailReplay(t *testing.T) {
	for _, engineKind := range []string{meta.EngineBolt, meta.EngineNative} {
		t.Run(engineKind, func(t *testing.T) {
			root := t.TempDir()
			source := newNamespaceInstallAuthorityNode(t, root, true)
			if _, err := source.namespace.Create(source.ctx, 1, "before-tail", meta.KindFile, 0o600, 1, 1); err != nil {
				t.Fatal(err)
			}
			waitNamespaceInstallAuthority(t, source.ctx, source.authority)
			snapshot, err := source.authority.CreateLocalSnapshot(source.ctx)
			if err != nil {
				t.Fatal(err)
			}
			info, err := source.authority.InspectLocalSnapshot(source.ctx, snapshot)
			if err != nil {
				t.Fatal(err)
			}
			cut := namespaceDomainFromInfo(t, info)
			if _, err = source.namespace.Create(source.ctx, 1, "tail", meta.KindFile, 0o600, 1, 1); err != nil {
				t.Fatal(err)
			}
			tailStatus := waitNamespaceInstallAuthority(t, source.ctx, source.authority)
			if tailStatus.Applied <= cut.Applied {
				t.Fatalf("tail did not advance authority: status=%+v cut=%d", tailStatus, cut.Applied)
			}
			source.close(t)

			restartCtx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()
			authority, err := clustermeta.Open(namespaceInstallAuthorityConfig(root))
			if err != nil {
				t.Fatal(err)
			}
			var target meta.Engine
			var restarted *replica.Engine
			t.Cleanup(func() {
				if restarted != nil {
					if err := restarted.Close(); err != nil {
						t.Errorf("close restarted namespace engine: %v", err)
					}
				}
				if err := authority.Close(); err != nil {
					t.Errorf("close restarted authority: %v", err)
				}
			})
			raftConfig := namespaceInstallRaftConfig(root)
			pending, err := authority.PendingWeightedSnapshot(restartCtx, raftConfig)
			if err != nil {
				t.Fatal(err)
			}
			if pending == nil {
				t.Fatal("restart did not expose the persisted Authority snapshot")
			}
			restoredInfo, err := authority.InspectLocalSnapshot(restartCtx, *pending)
			if err != nil {
				t.Fatal(err)
			}
			restoredCut := namespaceDomainFromInfo(t, restoredInfo)
			if restoredCut.Applied != cut.Applied || !bytes.Equal(restoredCut.Payload, cut.Payload) {
				t.Fatal("restart exposed a different namespace cut")
			}
			targetPath := filepath.Join(root, "installed")
			if engineKind == meta.EngineBolt {
				targetPath += ".db"
			}
			result, err := installNamespaceSnapshotTarget(restartCtx, restoredCut, meta.Options{Path: targetPath, Engine: engineKind})
			if err != nil {
				t.Fatal(err)
			}
			if result.Applied != cut.Applied || result.Backup != "" {
				t.Fatalf("fresh target install result=%+v", result)
			}
			target, err = meta.Open(meta.Options{Path: targetPath, Engine: engineKind, SyncPolicy: meta.SyncAlways})
			if err != nil {
				t.Fatal(err)
			}
			restarted, err = replica.NewEngine(target, authority, "namespace")
			if err != nil {
				t.Fatal(err)
			}
			if err = authority.StartWeightedRaft(restartCtx, raftConfig, func(context.Context, clustermeta.Status) error { return nil }); err != nil {
				t.Fatal(err)
			}
			waitNamespaceInstallAuthority(t, restartCtx, authority)
			marker, err := meta.ReadReplicatedSequence(restartCtx, restarted.Base(), "namespace")
			if err != nil {
				t.Fatal(err)
			}
			if marker != tailStatus.Applied && marker < cut.Applied+1 {
				t.Fatalf("tail replay marker=%d cut=%d tail applied=%d", marker, cut.Applied, tailStatus.Applied)
			}
			namespace, err := meta.OpenNamespace(restartCtx, restarted.Base())
			if err != nil {
				t.Fatal(err)
			}
			if _, err = namespace.Lookup(1, "before-tail"); err != nil {
				t.Fatalf("snapshot state missing after restart: %v", err)
			}
			if _, err = namespace.Lookup(1, "tail"); err != nil {
				t.Fatalf("tail state missing after replay: %v", err)
			}
		})
	}
}
