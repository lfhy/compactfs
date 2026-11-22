package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils"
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
	for _, engine := range []string{meta.EngineBolt, meta.EngineNative, meta.EnginePebble} {
		t.Run(engine, func(t *testing.T) {
			for _, state := range []string{"absent", "behind", "ahead", "same-cut"} {
				t.Run(state, func(t *testing.T) {
					root := t.TempDir()
					target := filepath.Join(root, "namespace.db")
					if engine != meta.EngineBolt {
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
					if result.Applied != image.Applied || result.SourceBytes != int64(len(image.Payload)) {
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
	for _, engine := range []string{meta.EngineBolt, meta.EngineNative, meta.EnginePebble} {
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

func testNamespaceTargetPlan(t *testing.T, image clustermeta.SnapshotDomain, options meta.Options, ops snapshotTargetOps, installs *atomic.Int32, verifier func(context.Context, string) (snapshotCandidateMetadata, error)) snapshotTargetPlan {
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
		verify = func(ctx context.Context, path string) (snapshotCandidateMetadata, error) {
			return verifyNamespaceSnapshotTarget(ctx, path, engine, image)
		}
	}
	return snapshotTargetPlan{
		Domain: "namespace", Applied: image.Applied, SourceBytes: int64(len(image.Payload)),
		SourceSHA256: hex.EncodeToString(digest[:]), Target: target, Engine: engine, TargetKind: kind,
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
	candidatePath := ""
	plan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: meta.EngineBolt}, snapshotTargetOps{},
		&installs, func(_ context.Context, path string) (snapshotCandidateMetadata, error) {
			candidatePath = path
			return snapshotCandidateMetadata{}, failure
		})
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
	if candidatePath == "" {
		t.Fatal("candidate verifier did not receive a path")
	}
	if _, err := os.Lstat(candidatePath); err != nil {
		t.Fatalf("pre-journal candidate evidence was removed without ownership proof: %v", err)
	}
}

func TestSnapshotInstallJournalAtomicPublicationAndCrashTemporary(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "target")
	candidate, err := newSnapshotSiblingPath(target, "candidate")
	if err != nil {
		t.Fatal(err)
	}
	backup, err := newSnapshotSiblingPath(target, "backup")
	if err != nil {
		t.Fatal(err)
	}
	journal := &snapshotInstallJournal{
		Version: snapshotInstallJournalVersion, Domain: "namespace", Applied: 4,
		Target: target, Candidate: candidate, Backup: backup,
		Engine: meta.EngineBolt, TargetKind: snapshotTargetFile, HadTarget: true,
	}
	seedSnapshotInstallJournal(journal, []byte("complete cut digest"), []byte("candidate cut digest"))
	journalPath := snapshotInstallJournalPath(target)
	orphan, err := os.CreateTemp(root, filepath.Base(journalPath)+".tmp-crash-*")
	if err != nil {
		t.Fatal(err)
	}
	orphanPath := orphan.Name()
	if _, err = orphan.WriteString(`{"version":1,"domain":`); err != nil {
		_ = orphan.Close()
		t.Fatal(err)
	}
	if err = orphan.Close(); err != nil {
		t.Fatal(err)
	}
	if _, found, err := readSnapshotInstallJournal(target); err != nil || found {
		t.Fatalf("unpublished truncated journal was accepted: found=%v err=%v", found, err)
	}
	if err = writeSnapshotInstallJournal(journal, snapshotTargetOps{}); err != nil {
		t.Fatal(err)
	}
	read, found, err := readSnapshotInstallJournal(target)
	if err != nil || !found || read.Candidate != candidate || read.Backup != backup {
		t.Fatalf("published journal=%+v found=%v err=%v", read, found, err)
	}
	matches, err := filepath.Glob(journalPath + ".tmp-*")
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 1 || matches[0] != orphanPath {
		t.Fatalf("unexpected journal temporary files: %v, crash orphan=%q", matches, orphanPath)
	}
	info, err := os.Stat(journalPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() == 0 || info.Size() > snapshotInstallJournalLimit {
		t.Fatalf("published journal size=%d", info.Size())
	}
	if err = os.Truncate(journalPath, info.Size()/2); err != nil {
		t.Fatal(err)
	}
	if _, found, err = readSnapshotInstallJournal(target); err == nil || found {
		t.Fatalf("truncated journal was accepted: found=%v err=%v", found, err)
	}
}

func TestSnapshotInstallJournalRejectsForeignSiblingPaths(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "target")
	candidate, err := newSnapshotSiblingPath(target, "candidate")
	if err != nil {
		t.Fatal(err)
	}
	backup, err := newSnapshotSiblingPath(target, "backup")
	if err != nil {
		t.Fatal(err)
	}
	base := snapshotInstallJournal{
		Version: snapshotInstallJournalVersion, Domain: "namespace", Applied: 4,
		Target: target, Candidate: candidate, Backup: backup,
		Engine: meta.EngineBolt, TargetKind: snapshotTargetFile, HadTarget: true,
	}
	seedSnapshotInstallJournal(&base, []byte("cut digest"), []byte("candidate digest"))
	if err = validateSnapshotInstallJournalShape(base, target); err != nil {
		t.Fatalf("generated sibling shape rejected: %v", err)
	}
	for name, mutate := range map[string]func(*snapshotInstallJournal){
		"candidate-user-path": func(journal *snapshotInstallJournal) {
			journal.Candidate = filepath.Join(root, "user-data")
		},
		"candidate-wrong-label": func(journal *snapshotInstallJournal) {
			journal.Candidate = strings.Replace(candidate, ".compactfs-candidate-", ".compactfs-backup-", 1)
		},
		"candidate-uppercase": func(journal *snapshotInstallJournal) {
			journal.Candidate = strings.ToUpper(candidate)
		},
		"backup-parent-escape": func(journal *snapshotInstallJournal) {
			journal.Backup = filepath.Join(filepath.Dir(root), ".target.compactfs-backup-0123456789abcdef01234567")
		},
	} {
		t.Run(name, func(t *testing.T) {
			journal := base
			mutate(&journal)
			if err := validateSnapshotInstallJournalShape(journal, target); err == nil {
				t.Fatalf("foreign journal sibling was accepted: %+v", journal)
			}
		})
	}
}

func TestSnapshotInstallJournalV1FailsClosedBeforeTargetMutation(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	target := filepath.Join(root, "target")
	installNamespaceImageAt(t, newNamespaceInstallImage(t, 2, "old-v1-journal"), target, meta.EngineBolt)
	oldDigest := namespaceTargetDigest(t, target)
	image := newNamespaceInstallImage(t, 4, "new-v1-journal")
	plan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: meta.EngineBolt}, snapshotTargetOps{}, nil, nil)
	candidate, err := newSnapshotSiblingPath(target, "candidate")
	if err != nil {
		t.Fatal(err)
	}
	backup, err := newSnapshotSiblingPath(target, "backup")
	if err != nil {
		t.Fatal(err)
	}
	legacyDigest := sha256.Sum256([]byte("legacy source"))
	legacy, err := json.Marshal(map[string]any{
		"version": 1, "domain": "namespace", "applied": image.Applied,
		"payload_bytes": 13, "payload_sha256": hex.EncodeToString(legacyDigest[:]),
		"target": target, "candidate": candidate, "backup": backup,
		"engine": meta.EngineBolt, "target_kind": snapshotTargetFile, "had_target": true,
	})
	if err != nil {
		t.Fatal(err)
	}
	journalPath := snapshotInstallJournalPath(target)
	if err = os.WriteFile(journalPath, legacy, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = replaceSnapshotTarget(ctx, plan); err == nil {
		t.Fatal("version 1 journal was accepted")
	}
	shape := snapshotInstallJournal{
		Version: 1, Domain: "namespace", Applied: image.Applied,
		Target: target, Candidate: candidate, Backup: backup,
		Engine: meta.EngineBolt, TargetKind: snapshotTargetFile, HadTarget: true,
	}
	seedSnapshotInstallJournal(&shape, []byte("legacy source"), []byte("legacy candidate"))
	if err = validateSnapshotInstallJournalShape(shape, target); err == nil || !strings.Contains(err.Error(), "unsupported snapshot install journal version 1") {
		t.Fatalf("version 1 journal shape was not rejected explicitly: %v", err)
	}
	if got := namespaceTargetDigest(t, target); got != oldDigest {
		t.Fatal("version 1 journal changed the old target")
	}
	if _, err = os.Lstat(candidate); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("version 1 journal let a candidate be installed: %v", err)
	}
	if _, err = os.Lstat(journalPath); err != nil {
		t.Fatalf("version 1 journal was not preserved for operator inspection: %v", err)
	}
}

func TestReplaceSnapshotTargetRollsBackCandidateReplacement(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	target := filepath.Join(root, "target")
	installNamespaceImageAt(t, newNamespaceInstallImage(t, 2, "old"), target, meta.EngineBolt)
	oldDigest := namespaceTargetDigest(t, target)
	image := newNamespaceInstallImage(t, 4, "new")
	actualVerify := func(ctx context.Context, path string) (snapshotCandidateMetadata, error) {
		return verifyNamespaceSnapshotTarget(ctx, path, meta.EngineBolt, image)
	}
	replaced := false
	var candidateVerifications atomic.Int32
	var installs atomic.Int32
	plan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: meta.EngineBolt}, snapshotTargetOps{},
		&installs, func(ctx context.Context, path string) (snapshotCandidateMetadata, error) {
			if !replaced && strings.Contains(filepath.Base(path), ".compactfs-candidate-") &&
				candidateVerifications.Add(1) == 2 {
				metadata, err := actualVerify(ctx, path)
				if err != nil {
					return snapshotCandidateMetadata{}, err
				}
				stash := path + ".verified"
				if err := os.Rename(path, stash); err != nil {
					return snapshotCandidateMetadata{}, err
				}
				wrong := newNamespaceInstallImage(t, 3, "raced-wrong-cut")
				installNamespaceImageAt(t, wrong, path, meta.EngineBolt)
				replaced = true
				return metadata, nil
			}
			return actualVerify(ctx, path)
		})
	if _, err := replaceSnapshotTarget(ctx, plan); err == nil || !strings.Contains(err.Error(), "verify final snapshot target") {
		t.Fatalf("replacement race error=%v", err)
	}
	if !replaced {
		t.Fatal("candidate replacement race was not injected")
	}
	if got := namespaceTargetDigest(t, target); got != oldDigest {
		t.Fatal("rollback did not restore the original target")
	}
	failed, err := filepath.Glob(filepath.Join(root, ".target.compactfs-failed-*"))
	if err != nil || len(failed) != 1 {
		t.Fatalf("failed siblings=%v err=%v", failed, err)
	}
	failedBase, _, failedMarker := openNamespaceInstallTarget(t, failed[0], meta.EngineBolt)
	if failedMarker != 3 {
		_ = failedBase.Close()
		t.Fatalf("quarantined raced target marker=%d", failedMarker)
	}
	if err = failedBase.Close(); err != nil {
		t.Fatal(err)
	}
	if _, found, err := readSnapshotInstallJournal(target); err != nil || found {
		t.Fatalf("rollback left journal found=%v err=%v", found, err)
	}
	backups, err := filepath.Glob(filepath.Join(root, ".target.compactfs-backup-*"))
	if err != nil || len(backups) != 0 {
		t.Fatalf("rollback unexpectedly retained backup paths=%v err=%v", backups, err)
	}
}

func TestReplaceSnapshotTargetRollsBackPublicationFailure(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	target := filepath.Join(root, "target")
	installNamespaceImageAt(t, newNamespaceInstallImage(t, 2, "old"), target, meta.EngineBolt)
	oldDigest := namespaceTargetDigest(t, target)
	image := newNamespaceInstallImage(t, 4, "new")
	raced := false
	ops := snapshotTargetOps{SyncDir: func(parent string) error {
		if raced {
			return nil
		}
		journal, found, err := readSnapshotInstallJournal(target)
		if err != nil || !found {
			return errors.Join(err, errors.New("journal missing before publication sync"))
		}
		_, targetErr := os.Lstat(target)
		_, backupErr := os.Lstat(journal.Backup)
		_, candidateErr := os.Lstat(journal.Candidate)
		if errors.Is(targetErr, os.ErrNotExist) && backupErr == nil && candidateErr == nil {
			if err = os.WriteFile(target, []byte("concurrent user data"), 0o600); err != nil {
				return err
			}
			raced = true
		}
		return nil
	}}
	var installs atomic.Int32
	plan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: meta.EngineBolt}, ops, &installs, nil)
	if _, err := replaceSnapshotTarget(ctx, plan); err == nil || !strings.Contains(err.Error(), "publish snapshot candidate") {
		t.Fatalf("publication race error=%v", err)
	}
	if !raced {
		t.Fatal("publication race was not injected")
	}
	if got := namespaceTargetDigest(t, target); got != oldDigest {
		t.Fatal("publication failure rollback did not restore the original target")
	}
	failed, err := filepath.Glob(filepath.Join(root, ".target.compactfs-failed-*"))
	if err != nil || len(failed) != 1 {
		t.Fatalf("failed siblings=%v err=%v", failed, err)
	}
	if body, err := os.ReadFile(failed[0]); err != nil || string(body) != "concurrent user data" {
		t.Fatalf("quarantined publication racer body=%q err=%v", body, err)
	}
	if _, found, err := readSnapshotInstallJournal(target); err != nil || found {
		t.Fatalf("publication rollback left journal found=%v err=%v", found, err)
	}
}

func TestReplaceSnapshotTargetRollsBackTargetReplacement(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	target := filepath.Join(root, "target")
	installNamespaceImageAt(t, newNamespaceInstallImage(t, 2, "old"), target, meta.EngineBolt)
	originalDigest := namespaceTargetDigest(t, target)
	image := newNamespaceInstallImage(t, 4, "new")
	actualVerify := func(ctx context.Context, path string) (snapshotCandidateMetadata, error) {
		return verifyNamespaceSnapshotTarget(ctx, path, meta.EngineBolt, image)
	}
	stashed := filepath.Join(root, "original-target")
	replaced := false
	var candidateChecks atomic.Int32
	var installs atomic.Int32
	plan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: meta.EngineBolt}, snapshotTargetOps{},
		&installs, func(ctx context.Context, path string) (snapshotCandidateMetadata, error) {
			if !replaced && strings.Contains(filepath.Base(path), ".compactfs-candidate-") &&
				candidateChecks.Add(1) == 2 {
				if _, err := actualVerify(ctx, path); err != nil {
					return snapshotCandidateMetadata{}, err
				}
				if err := os.Rename(target, stashed); err != nil {
					return snapshotCandidateMetadata{}, err
				}
				if err := os.WriteFile(target, []byte("concurrent target replacement"), 0o600); err != nil {
					return snapshotCandidateMetadata{}, err
				}
				replaced = true
				return actualVerify(ctx, path)
			}
			return actualVerify(ctx, path)
		})
	if _, err := replaceSnapshotTarget(ctx, plan); err == nil || !strings.Contains(err.Error(), "target identity changed") {
		t.Fatalf("target replacement race error=%v", err)
	}
	if !replaced {
		t.Fatal("target replacement race was not injected")
	}
	if got := namespaceTargetDigest(t, stashed); got != originalDigest {
		t.Fatal("pre-race original target was not preserved")
	}
	body, err := os.ReadFile(target)
	if err != nil || string(body) != "concurrent target replacement" {
		t.Fatalf("restored raced target=%q err=%v", body, err)
	}
	if _, found, err := readSnapshotInstallJournal(target); err != nil || found {
		t.Fatalf("target race rollback left journal found=%v err=%v", found, err)
	}
}

func TestSnapshotTargetRollbackFailurePreservesJournalAndPaths(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "target")
	if err := os.WriteFile(target, []byte("rejected target"), 0o600); err != nil {
		t.Fatal(err)
	}
	backup, err := newSnapshotSiblingPath(target, "backup")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(backup, []byte("old target"), 0o600); err != nil {
		t.Fatal(err)
	}
	candidate, err := newSnapshotSiblingPath(target, "candidate")
	if err != nil {
		t.Fatal(err)
	}
	journal := &snapshotInstallJournal{
		Version: snapshotInstallJournalVersion, Domain: "namespace", Applied: 4,
		Target: target, Candidate: candidate, Backup: backup,
		Engine: meta.EngineBolt, TargetKind: snapshotTargetFile, HadTarget: true,
	}
	seedSnapshotInstallJournal(journal, []byte("payload"), []byte("rejected target"))
	if err = writeSnapshotInstallJournal(journal, snapshotTargetOps{}); err != nil {
		t.Fatal(err)
	}
	rollbackFailure := errors.New("injected rollback sync failure")
	var syncs atomic.Int32
	err = rollbackSnapshotTargetPublication(journal, snapshotTargetOps{SyncDir: func(parent string) error {
		// The first sync durably publishes rolling_back before any path move. Fail
		// the following quarantine sync to leave a replayable, evidence-preserving
		// journal rather than changing paths without a durable rollback intent.
		if syncs.Add(1) == 2 {
			return rollbackFailure
		}
		return utils.SyncDir(parent)
	}}, errors.New("final verification failed"))
	if err == nil || !errors.Is(err, rollbackFailure) || !strings.Contains(err.Error(), "journal") {
		t.Fatalf("rollback failure=%v", err)
	}
	if _, found, readErr := readSnapshotInstallJournal(target); readErr != nil || !found {
		t.Fatalf("rollback failure did not preserve journal: found=%v err=%v", found, readErr)
	}
	if _, err = os.Lstat(backup); err != nil {
		t.Fatalf("rollback failure removed backup: %v", err)
	}
	pending, found, readErr := readSnapshotInstallJournal(target)
	if readErr != nil || !found || pending.phase() != snapshotInstallPhaseRollback {
		t.Fatalf("rollback intent was not durable: pending=%+v found=%v err=%v", pending, found, readErr)
	}
	failed, err := filepath.Glob(filepath.Join(root, ".target.compactfs-failed-*"))
	if err != nil || len(failed) != 1 {
		t.Fatalf("rollback failed target siblings=%v err=%v", failed, err)
	}
}

func TestReplaceSnapshotTargetRejectsEmptyAndRootPaths(t *testing.T) {
	image := newNamespaceInstallImage(t, 4, "path-check")
	for name, path := range map[string]string{
		"empty": "", "whitespace": " \t ", "root": string(filepath.Separator),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := installNamespaceSnapshotTarget(context.Background(), image,
				meta.Options{Path: path, Engine: meta.EngineBolt}); err == nil {
				t.Fatalf("snapshot target path %q was accepted", path)
			}
		})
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
			candidate, err := newSnapshotSiblingPath(target, "candidate")
			if err != nil {
				t.Fatal(err)
			}
			backup, err := newSnapshotSiblingPath(target, "backup")
			if err != nil {
				t.Fatal(err)
			}
			installNamespaceImageAt(t, image, candidate, meta.EngineBolt)
			candidateMetadata, err := verifyNamespaceSnapshotTarget(ctx, candidate, meta.EngineBolt, image)
			if err != nil {
				t.Fatal(err)
			}
			digest := sha256.Sum256(image.Payload)
			journal := &snapshotInstallJournal{
				Version: snapshotInstallJournalVersion, Domain: "namespace", Applied: image.Applied,
				SourceBytes: int64(len(image.Payload)), SourceSHA256: hex.EncodeToString(digest[:]),
				CandidateBytes: candidateMetadata.Bytes, CandidateSHA256: candidateMetadata.SHA256,
				Target: target, Candidate: candidate, Backup: backup,
				Engine: meta.EngineBolt, TargetKind: snapshotTargetFile, HadTarget: true,
			}
			if err = writeSnapshotInstallJournal(journal, snapshotTargetOps{}); err != nil {
				t.Fatal(err)
			}
			if err = renameSnapshotNoReplace(target, backup); err != nil {
				t.Fatal(err)
			}
			if boundary == "after-publication-rename" {
				if err = renameSnapshotNoReplace(candidate, target); err != nil {
					t.Fatal(err)
				}
			}
			if backupDigest := namespaceTargetDigest(t, backup); backupDigest != oldDigest {
				t.Fatal("simulated backup does not contain the exact old target")
			}

			var installs atomic.Int32
			var parentSyncs atomic.Int32
			ops := snapshotTargetOps{SyncDir: func(parent string) error {
				parentSyncs.Add(1)
				return utils.SyncDir(parent)
			}}
			plan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: meta.EngineBolt}, ops, &installs, nil)
			result, err := replaceSnapshotTarget(ctx, plan)
			if err != nil {
				t.Fatal(err)
			}
			if installs.Load() != 0 {
				t.Fatalf("journal retry reinstalled candidate: calls=%d", installs.Load())
			}
			if parentSyncs.Load() == 0 {
				t.Fatal("journal retry did not sync the target parent")
			}
			if result.Backup != backup {
				t.Fatalf("retry backup=%q want=%q", result.Backup, backup)
			}
			if _, err = os.Lstat(backup); err != nil {
				t.Fatalf("backup was not retained: %v", err)
			}
			base, namespace, marker := openNamespaceInstallTarget(t, target, meta.EngineBolt)
			if marker != image.Applied {
				_ = base.Close()
				t.Fatalf("target marker=%d want=%d", marker, image.Applied)
			}
			if _, err = namespace.Lookup(1, "new-boundary"); err != nil {
				_ = base.Close()
				t.Fatal(err)
			}
			if err = base.Close(); err != nil {
				t.Fatal(err)
			}
			if _, found, err := readSnapshotInstallJournal(target); err != nil || found {
				t.Fatalf("completed journal found=%v err=%v", found, err)
			}
		})
	}
}

func TestReplaceSnapshotTargetExactCutIsIdempotent(t *testing.T) {
	ctx := context.Background()
	for _, engine := range []string{meta.EngineBolt, meta.EngineNative} {
		t.Run(engine, func(t *testing.T) {
			root := t.TempDir()
			target := filepath.Join(root, "target")
			image := newNamespaceInstallImage(t, 4, "already-exact")
			installNamespaceImageAt(t, image, target, engine)
			targetDigest := namespaceTargetDigest(t, target)
			backup, err := newSnapshotSiblingPath(target, "backup")
			if err != nil {
				t.Fatal(err)
			}
			if engine == meta.EngineBolt {
				if err = os.WriteFile(backup, []byte("retained old backup"), 0o600); err != nil {
					t.Fatal(err)
				}
			} else if err = os.Mkdir(backup, 0o700); err != nil {
				t.Fatal(err)
			}
			var installs atomic.Int32
			plan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: engine}, snapshotTargetOps{}, &installs, nil)
			result, err := replaceSnapshotTarget(ctx, plan)
			if err != nil {
				t.Fatal(err)
			}
			if installs.Load() != 0 {
				t.Fatalf("exact-cut retry installed %d candidates", installs.Load())
			}
			if result.Applied != image.Applied || result.Backup != "" {
				t.Fatalf("exact-cut retry result=%+v", result)
			}
			if got := namespaceTargetDigest(t, target); got != targetDigest {
				t.Fatal("exact-cut retry rewrote the target")
			}
			if _, err = os.Lstat(backup); err != nil {
				t.Fatalf("exact-cut retry removed the retained backup: %v", err)
			}
			backups, err := filepath.Glob(filepath.Join(root, ".target.compactfs-backup-*"))
			if err != nil || len(backups) != 1 || backups[0] != backup {
				t.Fatalf("exact-cut retry created a new backup: paths=%v err=%v", backups, err)
			}
			if _, found, err := readSnapshotInstallJournal(target); err != nil || found {
				t.Fatalf("exact-cut retry left journal found=%v err=%v", found, err)
			}
		})
	}
}

func TestReplaceSnapshotTargetResumesRollbackAfterJournalRemovalFailure(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	target := filepath.Join(root, "target")
	old := newNamespaceInstallImage(t, 2, "old-rollback")
	installNamespaceImageAt(t, old, target, meta.EngineBolt)
	oldDigest := namespaceTargetDigest(t, target)
	image := newNamespaceInstallImage(t, 4, "new-rollback")
	actualVerify := func(ctx context.Context, path string) (snapshotCandidateMetadata, error) {
		return verifyNamespaceSnapshotTarget(ctx, path, meta.EngineBolt, image)
	}
	finalRejected := false
	verify := func(ctx context.Context, path string) (snapshotCandidateMetadata, error) {
		if path == target && !finalRejected {
			if _, err := actualVerify(ctx, path); err == nil {
				finalRejected = true
				return snapshotCandidateMetadata{}, errors.New("reject published target to force rollback")
			}
		}
		return actualVerify(ctx, path)
	}
	removeFailure := errors.New("injected journal removal failure")
	var removes atomic.Int32
	ops := snapshotTargetOps{Remove: func(path string) error {
		if path == snapshotInstallJournalPath(target) && removes.Add(1) == 1 {
			return removeFailure
		}
		return os.Remove(path)
	}}
	var installs atomic.Int32
	plan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: meta.EngineBolt}, ops, &installs, verify)
	if _, err := replaceSnapshotTarget(ctx, plan); !errors.Is(err, removeFailure) {
		t.Fatalf("rollback journal removal error=%v", err)
	}
	if !finalRejected || installs.Load() != 1 {
		t.Fatalf("rollback setup rejected=%t installs=%d", finalRejected, installs.Load())
	}
	if got := namespaceTargetDigest(t, target); got != oldDigest {
		t.Fatalf("rollback did not restore the old target before journal cleanup: got=%s want=%s", got, oldDigest)
	}
	if _, err := os.Lstat(snapshotInstallJournalPath(target)); err != nil {
		t.Fatalf("injected journal removal did not preserve journal: %v", err)
	}
	if backups, err := filepath.Glob(filepath.Join(root, ".target.compactfs-backup-*")); err != nil || len(backups) != 0 {
		t.Fatalf("restored rollback unexpectedly retained backup paths=%v err=%v", backups, err)
	}
	failed, err := filepath.Glob(filepath.Join(root, ".target.compactfs-failed-*"))
	if err != nil || len(failed) != 1 {
		t.Fatalf("rollback failed evidence=%v err=%v", failed, err)
	}

	// Simulate a process restart: the target is restored, backup and candidate are
	// gone, but the durable rollback-complete journal was not removed.
	retryPlan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: meta.EngineBolt}, snapshotTargetOps{}, &installs, nil)
	if _, err = replaceSnapshotTarget(ctx, retryPlan); err != nil {
		t.Fatalf("restart could not finish the durable rollback: %v", err)
	}
	if installs.Load() != 2 {
		t.Fatalf("restart install calls=%d want=2", installs.Load())
	}
	base, _, marker := openNamespaceInstallTarget(t, target, meta.EngineBolt)
	if marker != image.Applied {
		_ = base.Close()
		t.Fatalf("restart target marker=%d want=%d", marker, image.Applied)
	}
	if err = base.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Lstat(failed[0]); err != nil {
		t.Fatalf("retry removed retained rollback evidence: %v", err)
	}
	if _, found, err := readSnapshotInstallJournal(target); err != nil || found {
		t.Fatalf("restart left journal found=%v err=%v", found, err)
	}
}

func TestReplaceSnapshotTargetResumesRollbackAfterJournalRemovalSyncFailure(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	target := filepath.Join(root, "target")
	old := newNamespaceInstallImage(t, 2, "old-sync")
	installNamespaceImageAt(t, old, target, meta.EngineBolt)
	image := newNamespaceInstallImage(t, 4, "new-sync")
	actualVerify := func(ctx context.Context, path string) (snapshotCandidateMetadata, error) {
		return verifyNamespaceSnapshotTarget(ctx, path, meta.EngineBolt, image)
	}
	finalRejected := false
	verify := func(ctx context.Context, path string) (snapshotCandidateMetadata, error) {
		if path == target && !finalRejected {
			if _, err := actualVerify(ctx, path); err == nil {
				finalRejected = true
				return snapshotCandidateMetadata{}, errors.New("force durable rollback before parent sync failure")
			}
		}
		return actualVerify(ctx, path)
	}
	journalPath := snapshotInstallJournalPath(target)
	syncFailure := errors.New("injected journal-removal directory sync failure")
	var failedOnce atomic.Bool
	ops := snapshotTargetOps{SyncDir: func(parent string) error {
		if _, err := os.Lstat(journalPath); errors.Is(err, os.ErrNotExist) && failedOnce.CompareAndSwap(false, true) {
			return syncFailure
		}
		return utils.SyncDir(parent)
	}}
	var installs atomic.Int32
	plan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: meta.EngineBolt}, ops, &installs, verify)
	if _, err := replaceSnapshotTarget(ctx, plan); !errors.Is(err, syncFailure) {
		t.Fatalf("journal removal sync error=%v", err)
	}
	if !finalRejected {
		t.Fatal("rollback was not triggered")
	}
	if _, err := os.Lstat(journalPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("journal removal was not durable before sync failure: %v", err)
	}
	retryPlan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: meta.EngineBolt}, snapshotTargetOps{}, &installs, nil)
	if _, err := replaceSnapshotTarget(ctx, retryPlan); err != nil {
		t.Fatalf("restart after journal-removal sync failure: %v", err)
	}
	base, _, marker := openNamespaceInstallTarget(t, target, meta.EngineBolt)
	if marker != image.Applied {
		_ = base.Close()
		t.Fatalf("target marker=%d want=%d", marker, image.Applied)
	}
	if err := base.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReplaceSnapshotTargetFinishesAbsentRollbackJournal(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	target := filepath.Join(root, "target")
	image := newNamespaceInstallImage(t, 4, "absent-rollback")
	candidate, err := newSnapshotSiblingPath(target, "candidate")
	if err != nil {
		t.Fatal(err)
	}
	failed, err := newSnapshotSiblingPath(target, "failed")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(failed, []byte("rejected absent candidate"), 0o600); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(image.Payload)
	journal := &snapshotInstallJournal{
		Version: snapshotInstallJournalVersion, Domain: "namespace", Applied: image.Applied,
		SourceBytes: int64(len(image.Payload)), SourceSHA256: hex.EncodeToString(digest[:]),
		Target: target, Candidate: candidate, Engine: meta.EngineBolt, TargetKind: snapshotTargetFile,
		Phase: snapshotInstallPhaseRollback, Failed: failed,
	}
	seedSnapshotInstallJournal(journal, image.Payload, []byte("rejected absent candidate"))
	if err = writeSnapshotInstallJournal(journal, snapshotTargetOps{}); err != nil {
		t.Fatal(err)
	}
	removalFailure := errors.New("injected absent rollback journal removal")
	var installs atomic.Int32
	firstPlan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: meta.EngineBolt}, snapshotTargetOps{
		Remove: func(path string) error {
			if path == snapshotInstallJournalPath(target) {
				return removalFailure
			}
			return os.Remove(path)
		},
	}, &installs, nil)
	if _, err = replaceSnapshotTarget(ctx, firstPlan); !errors.Is(err, removalFailure) {
		t.Fatalf("absent rollback removal error=%v", err)
	}
	if _, found, err := readSnapshotInstallJournal(target); err != nil || !found {
		t.Fatalf("absent rollback journal found=%v err=%v", found, err)
	}
	retryPlan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: meta.EngineBolt}, snapshotTargetOps{}, &installs, nil)
	if _, err = replaceSnapshotTarget(ctx, retryPlan); err != nil {
		t.Fatal(err)
	}
	if installs.Load() != 1 {
		t.Fatalf("absent rollback retry installs=%d", installs.Load())
	}
	base, namespace, marker := openNamespaceInstallTarget(t, target, meta.EngineBolt)
	if marker != image.Applied {
		_ = base.Close()
		t.Fatalf("target marker=%d want=%d", marker, image.Applied)
	}
	if _, err = namespace.Lookup(1, "absent-rollback"); err != nil {
		_ = base.Close()
		t.Fatal(err)
	}
	if err = base.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Lstat(failed); err != nil {
		t.Fatalf("retry removed absent rollback evidence: %v", err)
	}
	if _, found, err := readSnapshotInstallJournal(target); err != nil || found {
		t.Fatalf("retry left journal found=%v err=%v", found, err)
	}
}

func TestReplaceSnapshotTargetResumesRollbackThatStartedWithoutFinalTarget(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	target := filepath.Join(root, "target")
	old := newNamespaceInstallImage(t, 2, "restored-without-target")
	installNamespaceImageAt(t, old, target, meta.EngineBolt)
	oldDigest := namespaceTargetDigest(t, target)
	image := newNamespaceInstallImage(t, 4, "after-without-target")
	candidate, err := newSnapshotSiblingPath(target, "candidate")
	if err != nil {
		t.Fatal(err)
	}
	failed, err := newSnapshotSiblingPath(target, "failed")
	if err != nil {
		t.Fatal(err)
	}
	backup, err := newSnapshotSiblingPath(target, "backup")
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(image.Payload)
	journal := &snapshotInstallJournal{
		Version: snapshotInstallJournalVersion, Domain: "namespace", Applied: image.Applied,
		SourceBytes: int64(len(image.Payload)), SourceSHA256: hex.EncodeToString(digest[:]),
		Target: target, Candidate: candidate, Backup: backup, Failed: failed,
		Engine: meta.EngineBolt, TargetKind: snapshotTargetFile, HadTarget: true,
		Phase: snapshotInstallPhaseRollback,
	}
	seedSnapshotInstallJournal(journal, image.Payload, []byte("rejected candidate"))
	if err = writeSnapshotInstallJournal(journal, snapshotTargetOps{}); err != nil {
		t.Fatal(err)
	}
	var installs atomic.Int32
	plan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: meta.EngineBolt}, snapshotTargetOps{}, &installs, nil)
	if _, err = replaceSnapshotTarget(ctx, plan); err != nil {
		t.Fatal(err)
	}
	if installs.Load() != 1 {
		t.Fatalf("rollback recovery install calls=%d", installs.Load())
	}
	base, _, marker := openNamespaceInstallTarget(t, target, meta.EngineBolt)
	if marker != image.Applied {
		_ = base.Close()
		t.Fatalf("target marker=%d want=%d", marker, image.Applied)
	}
	if err = base.Close(); err != nil {
		t.Fatal(err)
	}
	backups, err := filepath.Glob(filepath.Join(root, ".target.compactfs-backup-*"))
	if err != nil || len(backups) != 1 {
		t.Fatalf("rollback-start-without-target backup paths=%v err=%v", backups, err)
	}
	if got := namespaceTargetDigest(t, backups[0]); got != oldDigest {
		t.Fatal("rollback-start-without-target did not preserve the restored old target as backup")
	}
	if matches, err := filepath.Glob(filepath.Join(root, ".target.compactfs-failed-*")); err != nil || len(matches) != 0 {
		t.Fatalf("restored target was quarantined as failed: %v err=%v", matches, err)
	}
}

func TestReplaceSnapshotTargetReplaysLegacyRollbackResidue(t *testing.T) {
	ctx := context.Background()
	for _, hadTarget := range []bool{true, false} {
		name := "absent-target"
		if hadTarget {
			name = "had-target"
		}
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			target := filepath.Join(root, "target")
			image := newNamespaceInstallImage(t, 4, "legacy-"+name)
			if hadTarget {
				installNamespaceImageAt(t, newNamespaceInstallImage(t, 2, "legacy-old"), target, meta.EngineBolt)
			}
			candidate, err := newSnapshotSiblingPath(target, "candidate")
			if err != nil {
				t.Fatal(err)
			}
			backup := ""
			if hadTarget {
				backup, err = newSnapshotSiblingPath(target, "backup")
				if err != nil {
					t.Fatal(err)
				}
			}
			digest := sha256.Sum256(image.Payload)
			legacy := &snapshotInstallJournal{
				Version: snapshotInstallJournalVersion, Domain: "namespace", Applied: image.Applied,
				SourceBytes: int64(len(image.Payload)), SourceSHA256: hex.EncodeToString(digest[:]),
				Target: target, Candidate: candidate, Backup: backup,
				Engine: meta.EngineBolt, TargetKind: snapshotTargetFile, HadTarget: hadTarget,
			}
			seedSnapshotInstallJournal(legacy, image.Payload, []byte("legacy candidate"))
			if err = writeSnapshotInstallJournal(legacy, snapshotTargetOps{}); err != nil {
				t.Fatal(err)
			}
			var installs atomic.Int32
			plan := testNamespaceTargetPlan(t, image, meta.Options{Path: target, Engine: meta.EngineBolt}, snapshotTargetOps{}, &installs, nil)
			if _, err = replaceSnapshotTarget(ctx, plan); err != nil {
				t.Fatal(err)
			}
			if installs.Load() != 1 {
				t.Fatalf("legacy rollback did not reinstall: calls=%d", installs.Load())
			}
			base, _, marker := openNamespaceInstallTarget(t, target, meta.EngineBolt)
			if marker != image.Applied {
				_ = base.Close()
				t.Fatalf("legacy rollback target marker=%d want=%d", marker, image.Applied)
			}
			if err = base.Close(); err != nil {
				t.Fatal(err)
			}
			if hadTarget {
				if backups := snapshotBackupPaths(t, target); len(backups) != 1 {
					t.Fatalf("legacy had-target reinstall backups=%v", backups)
				}
			} else if backups := snapshotBackupPaths(t, target); len(backups) != 0 {
				t.Fatalf("legacy absent-target reinstall backups=%v", backups)
			}
			if _, found, err := readSnapshotInstallJournal(target); err != nil || found {
				t.Fatalf("legacy journal found=%v err=%v", found, err)
			}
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
			wantMarker := tailStatus.DomainApplied["namespace"]
			if marker != wantMarker {
				t.Fatalf("tail replay marker=%d want exact namespace domain applied=%d (cut=%d, authority=%d)",
					marker, wantMarker, cut.Applied, tailStatus.Applied)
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
