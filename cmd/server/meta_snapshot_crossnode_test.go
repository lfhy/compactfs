package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils/raft"
	"github.com/zeebo/xxh3"
)

func testRaftBytesChecksum(data []byte) string {
	sum := xxh3.Hash128(data).Bytes()
	return hex.EncodeToString(sum[:])
}

// installTestPendingRaftSnapshot exercises the durable Raft publication path
// directly. Production InstallSnapshot remains disabled; startup observes the
// resulting on-disk anchor exactly as it would after a process interruption.
func installTestPendingRaftSnapshot(t *testing.T, cfg raft.Config, sourceID string, snapshot raft.Snapshot) {
	t.Helper()
	cfg.Apply = func(context.Context, uint64, uint64, []byte) error { return nil }
	cfg.RestoreSnapshot = func(context.Context, raft.Snapshot) error { return nil }
	cfg.Call = func(context.Context, string, raft.Request) (raft.Response, error) {
		return raft.Response{}, errors.New("test Raft transport is offline")
	}
	node, err := raft.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	startCtx, stop := context.WithCancel(context.Background())
	defer stop()
	if err = node.Start(startCtx); err != nil {
		_ = node.Close()
		t.Fatal(err)
	}
	status := node.Status()
	if status.ConfigHash == "" {
		_ = node.Close()
		t.Fatal("destination Raft hard state has no configuration hash")
	}
	payload := append([]byte(nil), snapshot.Payload...)
	chunk := &raft.SnapshotInstall{
		Generation:        snapshot.Generation,
		LastIncludedIndex: snapshot.LastIncludedIndex,
		LastIncludedTerm:  snapshot.LastIncludedTerm,
		Commit:            snapshot.LastIncludedIndex,
		Applied:           snapshot.LastIncludedIndex,
		TotalBytes:        int64(len(payload)),
		PayloadChecksum:   testRaftBytesChecksum(payload),
		ChunkChecksum:     testRaftBytesChecksum(payload),
		Data:              payload,
	}
	response, err := node.Handle(context.Background(), sourceID, raft.Request{
		Operation: "install_snapshot", ClusterID: cfg.ClusterID, ConfigHash: status.ConfigHash,
		NodeID: sourceID, Term: snapshot.LastIncludedTerm, Snapshot: chunk,
	})
	err = errors.Join(err, node.Close())
	if err != nil {
		t.Fatalf("install destination Raft pending snapshot: %v", err)
	}
	if !response.Success || response.SnapshotGeneration != snapshot.Generation {
		t.Fatalf("destination Raft install response=%+v snapshot generation=%d", response, snapshot.Generation)
	}
}

func crossNodeDestinationConfigs(root string) (clustermeta.Config, raft.Config) {
	authority := namespaceInstallAuthorityConfig(root)
	authority.NodeID = "meta-destination"
	raftCfg := namespaceInstallRaftConfig(root)
	raftCfg.NodeID = authority.NodeID
	raftCfg.Members = []raft.Member{
		{ID: "meta", Weight: 2, Priority: 10},
		{ID: authority.NodeID, Weight: 1, Priority: 1},
	}
	raftCfg.Call = func(context.Context, string, raft.Request) (raft.Response, error) {
		return raft.Response{}, errors.New("test Raft transport is offline")
	}
	return authority, raftCfg
}

func TestCrossNodePendingMetaSnapshotStartupRebasesAndRetries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	sourceRoot := t.TempDir()
	destinationRoot := t.TempDir()
	sourceMetadata := filepath.Join(sourceRoot, "source-metadata.db")
	sourceIndex := filepath.Join(sourceRoot, "source-index.db")
	source := newPlacementPendingNode(t, sourceRoot, sourceMetadata, sourceIndex, meta.EngineBolt, true)
	volumeFormat, err := fsformat.New(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = meta.EnsureFormat(source.ctx, source.namespace, volumeFormat); err != nil {
		t.Fatal(err)
	}
	sourceNamespace, err := meta.OpenNamespace(source.ctx, source.namespace)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = sourceNamespace.Create(source.ctx, 1, "cross-node-source", meta.KindFile, 0o600, 1, 1); err != nil {
		t.Fatal(err)
	}
	if err = source.store.BindAuthorityIdentity(source.ctx); err != nil {
		t.Fatal(err)
	}
	waitNamespaceInstallAuthority(t, source.ctx, source.authority)
	snapshot, err := source.authority.CreateLocalSnapshot(source.ctx)
	if err != nil {
		t.Fatal(err)
	}
	sourceInfo, err := source.authority.InspectLocalSnapshot(source.ctx, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	sourceIdentity := source.store.StorageIdentity()
	if sourceInfo.Authority.NodeID != "meta" {
		t.Fatalf("source snapshot NodeID=%q want meta", sourceInfo.Authority.NodeID)
	}
	source.close(t)

	destinationMetadata := filepath.Join(destinationRoot, "destination-metadata.db")
	destinationIndex := filepath.Join(destinationRoot, "destination-index.db")
	oldNamespace := newNamespaceInstallImage(t, 1, "destination-old")
	installNamespaceImageAt(t, oldNamespace, destinationMetadata, meta.EngineBolt)
	oldNamespaceDigest := namespaceTargetDigest(t, destinationMetadata)
	oldClient, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	oldStore, err := clusterstore.Open(clusterstore.Config{
		Path: destinationIndex, Client: oldClient, Nodes: func() []clusterstore.Member { return nil },
	})
	if err != nil {
		oldClient.Close()
		t.Fatal(err)
	}
	oldPlacementIdentity := oldStore.StorageIdentity()
	if err = oldStore.Close(); err != nil {
		oldClient.Close()
		t.Fatal(err)
	}
	oldClient.Close()
	oldPlacementBytes, err := os.ReadFile(destinationIndex)
	if err != nil {
		t.Fatal(err)
	}
	oldPlacementDigest := sha256.Sum256(oldPlacementBytes)

	authorityCfg, raftCfg := crossNodeDestinationConfigs(destinationRoot)
	installTestPendingRaftSnapshot(t, raftCfg, sourceInfo.Authority.NodeID, snapshot)

	placementCut := snapshotDomainForTest(t, sourceInfo, clusterstore.SnapshotDomain)
	placementDigest := sha256.Sum256(placementCut.Payload)
	limits := metaPlacementSnapshotLimits()
	localIdentity := "clusterstore/v1:" + filepath.Clean(destinationIndex)
	if localIdentity == sourceIdentity {
		t.Fatalf("source and destination placement identities unexpectedly match: %q", localIdentity)
	}
	sourceExpectation := clusterstore.SnapshotExpectation{
		AppliedSequence: placementCut.Applied, StorageIdentity: localIdentity, SourceStorageIdentity: sourceIdentity,
		Bytes: int64(len(placementCut.Payload)), SHA256: hex.EncodeToString(placementDigest[:]),
	}

	// Invalid source metadata and hash fail before publication and cannot touch
	// either pre-existing destination database.
	for name, mutate := range map[string]func(*clusterstore.SnapshotExpectation){
		"source-identity": func(expected *clusterstore.SnapshotExpectation) {
			expected.SourceStorageIdentity = "clusterstore/v1:untrusted-source"
		},
		"source-hash": func(expected *clusterstore.SnapshotExpectation) {
			expected.SHA256 = strings.Repeat("0", sha256.Size*2)
		},
	} {
		t.Run(name, func(t *testing.T) {
			expected := sourceExpectation
			mutate(&expected)
			badTarget := filepath.Join(destinationRoot, "rejected-"+name+".db")
			if _, installErr := clusterstore.InstallSnapshot(ctx, bytes.NewReader(placementCut.Payload), badTarget, expected, limits); installErr == nil {
				t.Fatal("untrusted placement source was published")
			}
			if _, statErr := os.Lstat(badTarget); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("failed source verification left target: %v", statErr)
			}
			if got := namespaceTargetDigest(t, destinationMetadata); got != oldNamespaceDigest {
				t.Fatal("untrusted placement source changed the old namespace target")
			}
			afterBytes, readErr := os.ReadFile(destinationIndex)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if after := sha256.Sum256(afterBytes); after != oldPlacementDigest {
				t.Fatal("untrusted placement source changed the old placement target")
			}
		})
	}

	forgedNodeID := bytes.Replace(snapshot.Payload, []byte(`"node_id":"meta"`), []byte(`"node_id":"meat"`), 1)
	if bytes.Equal(forgedNodeID, snapshot.Payload) {
		t.Fatal("could not forge the source NodeID in the CPFSAUS1 header")
	}
	forged := snapshot
	forged.Payload = forgedNodeID
	if _, err = clustermeta.InspectSnapshotForConfig(ctx, authorityCfg, forged); err == nil {
		t.Fatal("forged source NodeID passed independent CPFSAUS1 validation")
	}
	crossConfig := authorityCfg
	crossConfig.PeerNodeID = "raft:different-authority-generation"
	if _, err = clustermeta.InspectSnapshotForConfig(ctx, crossConfig, snapshot); err == nil {
		t.Fatal("cross-configuration CPFSAUS1 snapshot was accepted")
	}
	if got := namespaceTargetDigest(t, destinationMetadata); got != oldNamespaceDigest {
		t.Fatal("rejected source NodeID/config changed the old namespace target")
	}

	destinationAuthority, err := clustermeta.Open(authorityCfg)
	if err != nil {
		t.Fatal(err)
	}
	preparedStartup, err := prepareMetaSnapshotStartup(ctx, destinationAuthority, authorityCfg, raftCfg,
		meta.Options{Path: destinationMetadata, Engine: meta.EngineBolt, SyncPolicy: meta.SyncNever}, destinationIndex)
	if err != nil {
		_ = destinationAuthority.Close()
		t.Fatal(err)
	}
	if preparedStartup == nil || !preparedStartup.InstallAuthorityBase {
		_ = destinationAuthority.Close()
		t.Fatalf("cross-node pending startup=%+v did not request Authority base install", preparedStartup)
	}
	if preparedStartup.Info.Authority.NodeID == authorityCfg.NodeID || preparedStartup.Info.Authority.NodeID == "" {
		_ = destinationAuthority.Close()
		t.Fatalf("startup source NodeID=%q destination=%q", preparedStartup.Info.Authority.NodeID, authorityCfg.NodeID)
	}
	prepared := preparedStartup.PreparedNativeInstall
	if prepared == nil || prepared.PlacementSourceIdentity != sourceIdentity || prepared.PlacementStorageIdentity != localIdentity {
		_ = destinationAuthority.Close()
		t.Fatalf("prepared placement=%+v source=%q local=%q", prepared, sourceIdentity, localIdentity)
	}
	if err = destinationAuthority.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = clustermeta.InstallSnapshotBase(ctx, authorityCfg, preparedStartup.Snapshot); err != nil {
		t.Fatalf("install cross-node Authority base: %v", err)
	}
	destinationAuthority, err = clustermeta.Open(authorityCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = verifyMetaAuthorityBaseCut(destinationAuthority.Status(), preparedStartup.Info, authorityCfg.NodeID); err != nil {
		_ = destinationAuthority.Close()
		t.Fatal(err)
	}
	if err = destinationAuthority.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err = installNamespaceSnapshotTarget(ctx, prepared.Namespace, prepared.MetadataOptions); err != nil {
		t.Fatal(err)
	}
	namespaceBackups := snapshotBackupPaths(t, destinationMetadata)
	if len(namespaceBackups) != 1 || namespaceTargetDigest(t, namespaceBackups[0]) != oldNamespaceDigest {
		t.Fatalf("namespace backups=%v did not retain the old destination image", namespaceBackups)
	}
	base, namespace, marker := openNamespaceInstallTarget(t, destinationMetadata, meta.EngineBolt)
	if marker != prepared.Namespace.Applied {
		_ = base.Close()
		t.Fatalf("installed namespace marker=%d want=%d", marker, prepared.Namespace.Applied)
	}
	if _, err = namespace.Lookup(1, "cross-node-source"); err != nil {
		_ = base.Close()
		t.Fatalf("installed namespace lost source tree: %v", err)
	}
	if _, err = namespace.Lookup(1, "destination-old"); err == nil {
		_ = base.Close()
		t.Fatal("installed namespace retained old destination data")
	}
	if err = base.Close(); err != nil {
		t.Fatal(err)
	}
	reopenedBase, reopenedNamespace, reopenedMarker := openNamespaceInstallTarget(t, destinationMetadata, meta.EngineBolt)
	if reopenedMarker != prepared.Namespace.Applied {
		_ = reopenedBase.Close()
		t.Fatalf("reopened namespace marker=%d want=%d", reopenedMarker, prepared.Namespace.Applied)
	}
	if _, err = reopenedNamespace.Lookup(1, "cross-node-source"); err != nil {
		_ = reopenedBase.Close()
		t.Fatalf("reopened namespace lost source tree: %v", err)
	}
	if err = reopenedBase.Close(); err != nil {
		t.Fatal(err)
	}

	candidate, err := newSnapshotSiblingPath(destinationIndex, "candidate")
	if err != nil {
		t.Fatal(err)
	}
	candidatePublished, err := clusterstore.InstallSnapshot(ctx, bytes.NewReader(placementCut.Payload), candidate, sourceExpectation, limits)
	if err != nil {
		t.Fatal(err)
	}
	if !candidatePublished.Published || !candidatePublished.Durable ||
		candidatePublished.StorageIdentity != localIdentity || candidatePublished.SourceStorageIdentity != sourceIdentity {
		t.Fatalf("rebase candidate publication=%+v", candidatePublished)
	}
	candidateInfo, err := os.Lstat(candidate)
	if err != nil {
		t.Fatal(err)
	}
	candidateBytes, candidateDigest, err := hashSnapshotFile(ctx, candidate)
	if err != nil {
		t.Fatal(err)
	}
	backup, err := newSnapshotSiblingPath(destinationIndex, "backup")
	if err != nil {
		t.Fatal(err)
	}
	journal := &snapshotInstallJournal{
		Version: snapshotInstallJournalVersion, Domain: prepared.Placement.Domain, Applied: prepared.Placement.Applied,
		SourceBytes: sourceExpectation.Bytes, SourceSHA256: sourceExpectation.SHA256,
		SourceStorageIdentity: sourceIdentity, StorageIdentity: localIdentity,
		CandidateBytes: candidateBytes, CandidateSHA256: candidateDigest,
		Target: destinationIndex, Candidate: candidate, Backup: backup,
		Engine: meta.EngineBolt, TargetKind: snapshotTargetFile, HadTarget: true,
		Phase: snapshotInstallPhasePrepared,
	}
	if err = writeSnapshotInstallJournal(journal, snapshotTargetOps{}); err != nil {
		t.Fatal(err)
	}
	if err = renameSnapshotNoReplace(destinationIndex, backup); err != nil {
		t.Fatal(err)
	}
	if journal.SourceSHA256 != sourceExpectation.SHA256 || journal.SourceBytes != sourceExpectation.Bytes ||
		journal.SourceStorageIdentity != sourceIdentity || journal.StorageIdentity != localIdentity {
		t.Fatalf("placement journal source/local binding=%+v", journal)
	}
	if journal.CandidateBytes != candidateBytes || journal.CandidateSHA256 != candidateDigest {
		t.Fatalf("placement journal candidate %d/%s want file %d/%s", journal.CandidateBytes, journal.CandidateSHA256, candidateBytes, candidateDigest)
	}
	if candidateDigest == journal.SourceSHA256 {
		t.Fatal("rebase was not persisted: local candidate physical SHA equals source payload SHA")
	}
	if _, err = os.Lstat(destinationIndex); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("recovery boundary did not leave the target absent for retry: %v", err)
	}
	result, err := installPlacementSnapshotTarget(ctx, prepared, snapshotTargetOps{})
	if err != nil {
		t.Fatal(err)
	}
	if result.SourceSHA256 != sourceExpectation.SHA256 || result.CandidateSHA256 != candidateDigest ||
		result.CandidateBytes != candidateBytes || result.Backup == "" {
		t.Fatalf("placement retry result=%+v", result)
	}
	repeated, err := installPlacementSnapshotTarget(ctx, prepared, snapshotTargetOps{})
	if err != nil {
		t.Fatal(err)
	}
	if repeated.Backup != "" || repeated.SourceSHA256 != sourceExpectation.SHA256 ||
		repeated.CandidateSHA256 != candidateDigest || repeated.CandidateBytes != candidateBytes {
		t.Fatalf("exact-cut placement retry=%+v", repeated)
	}
	if backups := snapshotBackupPaths(t, destinationIndex); len(backups) != 1 {
		t.Fatalf("exact-cut retry created another backup: %v", backups)
	}
	if candidates, globErr := filepath.Glob(filepath.Join(destinationRoot, ".destination-index.db.compactfs-candidate-*")); globErr != nil || len(candidates) != 0 {
		t.Fatalf("exact-cut retry left candidate files=%v err=%v", candidates, globErr)
	}
	targetInfo, err := os.Lstat(destinationIndex)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(candidateInfo, targetInfo) {
		t.Fatal("placement journal retry reinstalled instead of publishing the verified candidate")
	}
	backupBytes, err := os.ReadFile(result.Backup)
	if err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(backupBytes) != oldPlacementDigest {
		t.Fatal("placement retry did not retain the exact old destination target")
	}
	installed, err := clusterstore.CheckSnapshot(ctx, destinationIndex, limits)
	if err != nil {
		t.Fatal(err)
	}
	if installed.AppliedSequence != prepared.Placement.Applied || installed.StorageIdentity != localIdentity {
		t.Fatalf("installed placement=%+v want applied=%d local=%q", installed, prepared.Placement.Applied, localIdentity)
	}
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	store, err := clusterstore.Open(clusterstore.Config{Path: destinationIndex, Client: client, Nodes: func() []clusterstore.Member { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	if got := store.StorageIdentity(); got != localIdentity {
		_ = store.Close()
		t.Fatalf("reopened placement identity=%q want=%q", got, localIdentity)
	}
	if got, err := store.AppliedSequence(ctx); err != nil || got != prepared.Placement.Applied {
		_ = store.Close()
		t.Fatalf("reopened placement applied=%d want=%d err=%v", got, prepared.Placement.Applied, err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = clusterstore.Open(clusterstore.Config{Path: destinationIndex, Client: client, Nodes: func() []clusterstore.Member { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	if got := store.StorageIdentity(); got != localIdentity {
		_ = store.Close()
		t.Fatalf("second reopened placement identity=%q want=%q", got, localIdentity)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	if oldPlacementIdentity == sourceIdentity {
		t.Fatal("old destination placement identity was not a distinct local identity")
	}
}

func snapshotDomainForTest(t *testing.T, info clustermeta.LocalSnapshotInfo, domain string) clustermeta.SnapshotDomain {
	t.Helper()
	for _, candidate := range info.Domains {
		if candidate.Domain == domain {
			return candidate
		}
	}
	t.Fatalf("snapshot has no %q domain", domain)
	return clustermeta.SnapshotDomain{}
}
