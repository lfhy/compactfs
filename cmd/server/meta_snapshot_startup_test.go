package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils/raft"
)

func testSnapshotMetadata(seed []byte) snapshotCandidateMetadata {
	digest := sha256.Sum256(seed)
	return snapshotCandidateMetadata{Bytes: int64(len(seed)), SHA256: hex.EncodeToString(digest[:])}
}

func seedSnapshotInstallJournal(journal *snapshotInstallJournal, source, candidate []byte) {
	sourceMetadata := testSnapshotMetadata(source)
	candidateMetadata := testSnapshotMetadata(candidate)
	journal.SourceBytes = sourceMetadata.Bytes
	journal.SourceSHA256 = sourceMetadata.SHA256
	journal.CandidateBytes = candidateMetadata.Bytes
	journal.CandidateSHA256 = candidateMetadata.SHA256
}

func TestNormalizeMetaServerPathsUsesOneAbsoluteSpelling(t *testing.T) {
	working := t.TempDir()
	t.Chdir(working)
	paths, err := normalizeMetaServerPathValues("state/meta.db", "state/objects.db", "state/authority")
	if err != nil {
		t.Fatal(err)
	}
	if paths.Metadata != filepath.Join(working, "state/meta.db") ||
		paths.Index != filepath.Join(working, "state/objects.db") ||
		paths.Authority != filepath.Join(working, "state/authority") {
		t.Fatalf("normalized paths=%+v", paths)
	}
	if _, err = normalizeMetaServerPathValues("same.db", "same.db", "authority"); err == nil {
		t.Fatal("identical metadata/index paths accepted")
	}
	if _, err = normalizeMetaServerPathValues("", "state/objects.db", "state/authority"); err == nil {
		t.Fatal("empty metadata path accepted")
	}
	if _, err = normalizeMetaServerPathValues("state/meta.db", "state/objects.db", string(filepath.Separator)); err == nil {
		t.Fatal("root authority path accepted")
	}
	if err = os.MkdirAll(filepath.Dir(paths.Index), 0o700); err != nil {
		t.Fatal(err)
	}
	limits := metaPlacementSnapshotLimits()
	derived, err := metaPlacementStorageIdentity(context.Background(), paths.Index, limits)
	if err != nil {
		t.Fatal(err)
	}
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	store, err := clusterstore.Open(clusterstore.Config{Path: paths.Index, Client: client, Nodes: func() []clusterstore.Member { return nil }})
	if err != nil {
		client.Close()
		t.Fatal(err)
	}
	if opened := store.StorageIdentity(); opened != derived {
		_ = store.Close()
		client.Close()
		t.Fatalf("relative configured index opened as %q, pending install derived %q", opened, derived)
	}
	if err = store.Close(); err != nil {
		client.Close()
		t.Fatal(err)
	}
	client.Close()
}

func TestNormalizeMetaServerPathsRejectsAuthorityNesting(t *testing.T) {
	root := t.TempDir()
	metadata := filepath.Join(root, "state", "meta.db")
	index := filepath.Join(root, "state", "objects.db")
	authority := filepath.Join(root, "state", "authority")
	for name, paths := range map[string][3]string{
		"authority-equals-metadata": {metadata, index, metadata},
		"authority-equals-index":    {metadata, index, index},
		"authority-parent-metadata": {filepath.Join(authority, "meta.db"), index, authority},
		"authority-parent-index":    {metadata, filepath.Join(authority, "objects.db"), authority},
		"metadata-parent-authority": {metadata, index, filepath.Join(metadata, "authority")},
		"index-parent-authority":    {metadata, index, filepath.Join(index, "authority")},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := normalizeMetaServerPathValues(paths[0], paths[1], paths[2]); err == nil {
				t.Fatalf("nested Meta paths were accepted: %+v", paths)
			}
		})
	}
	if _, err := normalizeMetaServerPathValues(
		filepath.Join(root, "metadata-extra", "meta.db"),
		filepath.Join(root, "index-extra", "objects.db"),
		filepath.Join(root, "authority-extra"),
	); err != nil {
		t.Fatalf("common path prefix was mistaken for nesting: %v", err)
	}
}

func TestMetaSnapshotLimitsCoverProductObjectCount(t *testing.T) {
	// Keep this quota as an independent product invariant: deriving it from the
	// production constant would let both values regress together.
	const productMaxObjects = 1_000_000
	placement := metaPlacementSnapshotLimits()
	if placement.MaxBytes != clustermeta.MaxSnapshotBytes || placement.MaxBytes <= 0 {
		t.Fatalf("placement MaxBytes=%d", placement.MaxBytes)
	}
	if placement.MaxRecords < productMaxObjects {
		t.Fatalf("placement MaxRecords=%d below the %d-object product bound", placement.MaxRecords, productMaxObjects)
	}
	if placement.MaxObjectBytes != clusterdata.DefaultMaxObjectBytes || placement.MaxObjectBytes <= 0 {
		t.Fatalf("placement MaxObjectBytes=%d want=%d", placement.MaxObjectBytes, clusterdata.DefaultMaxObjectBytes)
	}
	namespace := metaNamespaceSnapshotLimits()
	if namespace.MaxBytes != clustermeta.MaxSnapshotBytes || namespace.MaxRecords < productMaxObjects ||
		namespace.MaxNamespaces < 64 || namespace.MaxManifestSlots < productMaxObjects {
		t.Fatalf("namespace limits do not cover the product bounds: %+v", namespace)
	}
}

func newPlacementSnapshotFixture(t *testing.T, path string) (*clusterstore.Store, *clusterdata.Client, []byte, string) {
	t.Helper()
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	store, err := clusterstore.Open(clusterstore.Config{
		Path: path, Client: client, Nodes: func() []clusterstore.Member { return nil },
	})
	if err != nil {
		client.Close()
		t.Fatal(err)
	}
	var image bytes.Buffer
	if err = store.Snapshot(context.Background(), &image); err != nil {
		_ = store.Close()
		client.Close()
		t.Fatal(err)
	}
	return store, client, append([]byte(nil), image.Bytes()...), store.StorageIdentity()
}

func TestPlacementStorageIdentityDoesNotLearnFromCandidate(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	target := filepath.Join(root, "objects.db")
	limits := metaPlacementSnapshotLimits()
	want := "clusterstore/v1:" + filepath.Clean(target)
	if got, err := metaPlacementStorageIdentity(ctx, target, limits); err != nil || got != want {
		t.Fatalf("absent identity=%q want=%q err=%v", got, want, err)
	}
	store, client, image, identity := newPlacementSnapshotFixture(t, target)
	if identity != want {
		t.Fatalf("Store.Open identity=%q want derived=%q", identity, want)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	client.Close()
	if got, err := metaPlacementStorageIdentity(ctx, target, limits); err != nil || got != identity {
		t.Fatalf("existing identity=%q want=%q err=%v", got, identity, err)
	}
	valid := clustermeta.SnapshotDomain{Version: clustermeta.SnapshotDomainVersion, Domain: clusterstore.SnapshotDomain, Payload: image}
	payloadInfo, err := checkPlacementSnapshotPayload(ctx, valid, limits)
	if err != nil || payloadInfo.StorageIdentity != identity {
		t.Fatalf("placement payload source identity=%q want=%q err=%v", payloadInfo.StorageIdentity, identity, err)
	}
	corrupt := append([]byte(nil), image...)
	corrupt[0] ^= 0xff
	domain := clustermeta.SnapshotDomain{Version: clustermeta.SnapshotDomainVersion, Domain: clusterstore.SnapshotDomain, Payload: corrupt}
	if _, err := checkPlacementSnapshotPayload(ctx, domain, limits); err == nil {
		t.Fatal("corrupt placement payload passed preflight")
	}
}

func metaSnapshotRunConfig(t *testing.T, root, address string) (string, cluster.Config) {
	t.Helper()
	endpoint := "http://" + address
	replicaSecret := strings.Repeat("r", 32)
	cfg := cluster.Config{
		Version: cluster.ProtocolVersion, Role: "meta",
		ClusterID: "namespace-install-authority", Incarnation: "generation",
		MetaNodeID: "meta", MetaServer: endpoint, NodeID: "meta", ReplicaID: "meta",
		AuthEpoch: 9, ReplicaAccessKeyID: "meta", ReplicaSecretAccessKey: replicaSecret,
		Identities: map[string]cluster.Identity{
			"meta":   {Principal: "meta", SecretAccessKey: replicaSecret, Roles: []string{"meta"}},
			"client": {Principal: "client", SecretAccessKey: strings.Repeat("c", 32), Roles: []string{"client"}},
		},
		NodeKeys: map[string]cluster.NodeKeys{
			"meta": {
				TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32),
				ReceiptKey: strings.Repeat("q", 32),
			},
		},
		Consensus: &cluster.ConsensusConfig{
			Version: 1, GroupID: "namespace-install-authority", Generation: 1,
			Members: []cluster.ConsensusMember{{ID: "meta", Endpoint: endpoint, Weight: 1, Priority: 1}},
		},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "meta.json")
	if err = os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	return path, cfg
}

type placementPendingNode struct {
	ctx       context.Context
	cancel    context.CancelFunc
	authority *clustermeta.Authority
	namespace *replica.Engine
	store     *clusterstore.Store
	client    *clusterdata.Client
	leases    *writerlease.Manager
	closed    bool
}

func newPlacementPendingNode(t *testing.T, root, metadataPath, indexPath, engineKind string, initialize bool) *placementPendingNode {
	return newPlacementPendingNodeWithWriterlease(t, root, metadataPath, indexPath, engineKind, initialize, nil)
}

func newPlacementPendingNodeWithWriterlease(t *testing.T, root, metadataPath, indexPath, engineKind string, initialize bool,
	registerWriterlease func(*clustermeta.Authority) error) *placementPendingNode {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	authority, err := clustermeta.Open(namespaceInstallAuthorityConfig(root))
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	base, err := meta.Open(meta.Options{Path: metadataPath, Engine: engineKind, SyncPolicy: meta.SyncAlways})
	if err != nil {
		_ = authority.Close()
		cancel()
		t.Fatal(err)
	}
	namespace, err := replica.NewEngine(base, authority, "namespace")
	if err != nil {
		_ = base.Close()
		_ = authority.Close()
		cancel()
		t.Fatal(err)
	}
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		_ = namespace.Close()
		_ = authority.Close()
		cancel()
		t.Fatal(err)
	}
	store, err := clusterstore.Open(clusterstore.Config{Path: indexPath, Client: client, Nodes: func() []clusterstore.Member { return nil }})
	if err != nil {
		client.Close()
		_ = namespace.Close()
		_ = authority.Close()
		cancel()
		t.Fatal(err)
	}
	if err = registerPlacement(authority, store); err != nil {
		_ = store.Close()
		client.Close()
		_ = namespace.Close()
		_ = authority.Close()
		cancel()
		t.Fatal(err)
	}
	participant, err := clusterstore.NewSnapshotParticipant(clusterstore.SnapshotParticipantConfig{
		Store: store, StorageIdentity: store.StorageIdentity(), Limits: metaPlacementSnapshotLimits(),
	})
	if err != nil {
		_ = store.Close()
		client.Close()
		_ = namespace.Close()
		_ = authority.Close()
		cancel()
		t.Fatal(err)
	}
	if err = authority.RegisterSnapshotParticipant(clusterstore.SnapshotDomain, participant.Callbacks()); err != nil {
		_ = store.Close()
		client.Close()
		_ = namespace.Close()
		_ = authority.Close()
		cancel()
		t.Fatal(err)
	}
	var leases *writerlease.Manager
	if registerWriterlease != nil {
		err = registerWriterlease(authority)
	} else {
		leases, err = writerlease.New(authority, 4096)
	}
	if err != nil {
		_ = store.Close()
		client.Close()
		_ = namespace.Close()
		_ = authority.Close()
		cancel()
		t.Fatal(err)
	}
	cfg := namespaceInstallRaftConfig(root)
	if initialize {
		if err = raft.Initialize(cfg); err != nil {
			_ = store.Close()
			client.Close()
			_ = namespace.Close()
			_ = authority.Close()
			cancel()
			t.Fatal(err)
		}
	}
	if err = authority.StartWeightedRaft(ctx, cfg, func(context.Context, clustermeta.Status) error { return nil }); err != nil {
		_ = store.Close()
		client.Close()
		_ = namespace.Close()
		_ = authority.Close()
		cancel()
		t.Fatal(err)
	}
	waitNamespaceInstallAuthority(t, ctx, authority)
	node := &placementPendingNode{ctx: ctx, cancel: cancel, authority: authority, namespace: namespace, store: store, client: client, leases: leases}
	t.Cleanup(func() { node.close(t) })
	return node
}

func registerInvalidPendingWriterlease(authority *clustermeta.Authority) error {
	var applied atomic.Uint64
	if err := authority.Register(writerlease.Domain, func(_ context.Context, sequence uint64, _ []byte) error {
		applied.Store(sequence)
		return nil
	}); err != nil {
		return err
	}
	if err := authority.RegisterWatermark(writerlease.Domain, func(context.Context) (uint64, error) {
		return applied.Load(), nil
	}); err != nil {
		return err
	}
	return authority.RegisterSnapshotParticipant(writerlease.Domain, clustermeta.SnapshotParticipant{
		Capture: func(_ context.Context, cut clustermeta.SnapshotDomain) ([]byte, error) {
			// This is exactly the insufficient {version,applied} shape the old
			// preflight accepted. A real SnapshotState restore must reject it
			// because nonzero applied state requires an event epoch.
			return []byte(fmt.Sprintf(`{"version":1,"applied":%d}`, cut.Applied)), nil
		},
		Restore: func(context.Context, clustermeta.SnapshotDomain) error { return nil },
	})
}

func (n *placementPendingNode) close(t *testing.T) {
	t.Helper()
	if n == nil || n.closed {
		return
	}
	n.closed = true
	if err := n.namespace.Close(); err != nil {
		t.Errorf("close namespace: %v", err)
	}
	if err := n.store.Close(); err != nil {
		t.Errorf("close placement: %v", err)
	}
	n.client.Close()
	if err := n.authority.Close(); err != nil {
		t.Errorf("close authority: %v", err)
	}
	n.cancel()
}

func snapshotBackupPaths(t *testing.T, path string) []string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".compactfs-backup-*"))
	if err != nil {
		t.Fatal(err)
	}
	return matches
}

func waitMetaServerRunApplied(t *testing.T, service *backupService, endpoint string, want clustermeta.Status) clustermeta.Status {
	t.Helper()
	client := &http.Client{Timeout: 500 * time.Millisecond}
	defer client.CloseIdleConnections()
	deadline := time.Now().Add(12 * time.Second)
	var last clustermeta.Status
	for time.Now().Before(deadline) {
		select {
		case err := <-service.done:
			service.cancel = nil
			t.Fatalf("MetaServer.Run exited before applying the pending tail: %v", err)
		default:
		}
		response, err := client.Get(endpoint + "/replicaz")
		if err == nil {
			decodeErr := json.NewDecoder(response.Body).Decode(&last)
			_ = response.Body.Close()
			if decodeErr != nil {
				t.Fatalf("decode Meta authority status: %v", decodeErr)
			}
			// Opening the Authority restores persisted watermarks before Raft
			// starts. Ready+leader proves this observation comes from the live
			// runtime after RestoreLocalSnapshot and tail replay, not that stale
			// pre-Start state.
			if last.Ready && last.Role == clustermeta.Leader &&
				last.Applied == want.Applied && !last.Pending &&
				last.DomainApplied["namespace"] == want.DomainApplied["namespace"] &&
				last.DomainApplied[clusterstore.SnapshotDomain] == want.DomainApplied[clusterstore.SnapshotDomain] {
				return last
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("MetaServer.Run did not replay through %+v; last status %+v", want, last)
	return clustermeta.Status{}
}

func TestPendingMetaSnapshotInstallsNamespaceAndPlacementBeforeRaft(t *testing.T) {
	for _, engineKind := range []string{meta.EngineBolt, meta.EngineNative} {
		t.Run(engineKind, func(t *testing.T) {
			root := t.TempDir()
			metadataPath := filepath.Join(root, "meta.db")
			if engineKind == meta.EngineNative {
				metadataPath = filepath.Join(root, "meta")
			}
			indexPath := filepath.Join(root, "objects.db")
			source := newPlacementPendingNode(t, root, metadataPath, indexPath, engineKind, true)
			volumeFormat, err := fsformat.New(64 << 10)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = meta.EnsureFormat(source.ctx, source.namespace, volumeFormat); err != nil {
				t.Fatal(err)
			}
			namespace, err := meta.OpenNamespace(source.ctx, source.namespace)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = namespace.Create(source.ctx, 1, "before-tail", meta.KindFile, 0o600, 1, 1); err != nil {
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
			var placementCut clustermeta.SnapshotDomain
			for _, domain := range info.Domains {
				if domain.Domain == clusterstore.SnapshotDomain {
					placementCut = domain
				}
			}
			sourceIdentity := source.store.StorageIdentity()
			if placementCut.Applied != 0 || len(placementCut.Payload) == 0 {
				t.Fatalf("source placement cut=%+v", placementCut)
			}
			if err = source.store.BindAuthorityIdentity(source.ctx); err != nil {
				t.Fatal(err)
			}
			if _, err = namespace.Create(source.ctx, 1, "tail", meta.KindFile, 0o600, 1, 1); err != nil {
				t.Fatal(err)
			}
			tailStatus := waitNamespaceInstallAuthority(t, source.ctx, source.authority)
			placementTail := tailStatus.DomainApplied[clusterstore.SnapshotDomain]
			if placementTail <= placementCut.Applied {
				t.Fatalf("placement tail did not advance: cut=%d status=%+v", placementCut.Applied, tailStatus)
			}
			source.close(t)

			restartCtx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()
			authority, err := clustermeta.Open(namespaceInstallAuthorityConfig(root))
			if err != nil {
				t.Fatal(err)
			}
			selection := meta.Options{Path: metadataPath, Engine: engineKind, SyncPolicy: meta.SyncNever}
			raftConfig := namespaceInstallRaftConfig(root)
			prepared, err := prepareMetaSnapshotInstall(restartCtx, authority, raftConfig, selection, indexPath)
			if err != nil {
				_ = authority.Close()
				t.Fatal(err)
			}
			if prepared == nil || prepared.PlacementSourceIdentity != sourceIdentity || prepared.PlacementStorageIdentity != sourceIdentity {
				_ = authority.Close()
				t.Fatalf("prepared cut=%+v source=%q local=%q want=%q", prepared, prepared.PlacementSourceIdentity, prepared.PlacementStorageIdentity, sourceIdentity)
			}
			if err = installPreparedMetaSnapshot(restartCtx, prepared); err != nil {
				_ = authority.Close()
				t.Fatal(err)
			}
			placementBackups := snapshotBackupPaths(t, indexPath)
			if len(placementBackups) == 0 {
				_ = authority.Close()
				t.Fatal("placement target was replaced without retaining its old backup")
			}
			namespaceBackups := snapshotBackupPaths(t, metadataPath)
			if len(namespaceBackups) == 0 {
				_ = authority.Close()
				t.Fatal("namespace target was replaced without retaining its old backup")
			}
			backupBase, backupNamespace, backupMarker := openNamespaceInstallTarget(t, namespaceBackups[0], engineKind)
			if backupMarker <= prepared.Namespace.Applied {
				_ = backupBase.Close()
				_ = authority.Close()
				t.Fatalf("namespace backup marker=%d did not preserve the ahead target beyond cut=%d", backupMarker, prepared.Namespace.Applied)
			}
			if _, lookupErr := backupNamespace.Lookup(1, "tail"); lookupErr != nil {
				_ = backupBase.Close()
				_ = authority.Close()
				t.Fatalf("namespace backup lost its ahead state: %v", lookupErr)
			}
			if err = backupBase.Close(); err != nil {
				_ = authority.Close()
				t.Fatal(err)
			}
			placementBackup, err := clusterstore.CheckSnapshot(restartCtx, placementBackups[0], metaPlacementSnapshotLimits())
			if err != nil {
				_ = authority.Close()
				t.Fatal(err)
			}
			if placementBackup.AppliedSequence != placementTail || placementBackup.StorageIdentity != sourceIdentity {
				_ = authority.Close()
				t.Fatalf("placement backup=%+v want applied=%d identity=%q", placementBackup, placementTail, sourceIdentity)
			}
			installedBase, installedNamespace, installedMarker := openNamespaceInstallTarget(t, metadataPath, engineKind)
			if installedMarker != prepared.Namespace.Applied {
				_ = installedBase.Close()
				_ = authority.Close()
				t.Fatalf("installed namespace marker=%d want cut=%d", installedMarker, prepared.Namespace.Applied)
			}
			if _, lookupErr := installedNamespace.Lookup(1, "tail"); lookupErr == nil {
				_ = installedBase.Close()
				_ = authority.Close()
				t.Fatal("installed namespace target retained state beyond the candidate cut")
			}
			if err = installedBase.Close(); err != nil {
				_ = authority.Close()
				t.Fatal(err)
			}
			installedPlacement, err := clusterstore.CheckSnapshot(restartCtx, indexPath, metaPlacementSnapshotLimits())
			if err != nil {
				_ = authority.Close()
				t.Fatal(err)
			}
			if installedPlacement.AppliedSequence != prepared.Placement.Applied || installedPlacement.StorageIdentity != prepared.PlacementStorageIdentity {
				_ = authority.Close()
				t.Fatalf("installed placement=%+v want cut=%d identity=%q", installedPlacement, prepared.Placement.Applied, prepared.PlacementStorageIdentity)
			}

			base, err := meta.Open(meta.Options{Path: metadataPath, Engine: engineKind, SyncPolicy: meta.SyncAlways})
			if err != nil {
				_ = authority.Close()
				t.Fatal(err)
			}
			namespaceEngine, err := replica.NewEngine(base, authority, "namespace")
			if err != nil {
				_ = base.Close()
				_ = authority.Close()
				t.Fatal(err)
			}
			client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
			if err != nil {
				_ = namespaceEngine.Close()
				_ = authority.Close()
				t.Fatal(err)
			}
			store, err := clusterstore.Open(clusterstore.Config{Path: indexPath, Client: client, Nodes: func() []clusterstore.Member { return nil }})
			if err != nil {
				client.Close()
				_ = namespaceEngine.Close()
				_ = authority.Close()
				t.Fatal(err)
			}
			closed := false
			t.Cleanup(func() {
				if closed {
					return
				}
				closed = true
				if err := store.Close(); err != nil {
					t.Errorf("close restored placement: %v", err)
				}
				client.Close()
				if err := namespaceEngine.Close(); err != nil {
					t.Errorf("close restored namespace: %v", err)
				}
				if err := authority.Close(); err != nil {
					t.Errorf("close restored authority: %v", err)
				}
			})
			if err = registerPlacement(authority, store); err != nil {
				t.Fatal(err)
			}
			participant, err := clusterstore.NewSnapshotParticipant(clusterstore.SnapshotParticipantConfig{
				Store: store, StorageIdentity: prepared.PlacementStorageIdentity,
				SourceStorageIdentity: prepared.PlacementSourceIdentity, Limits: metaPlacementSnapshotLimits(),
			})
			if err != nil {
				t.Fatal(err)
			}
			if err = authority.RegisterSnapshotParticipant(clusterstore.SnapshotDomain, participant.Callbacks()); err != nil {
				t.Fatal(err)
			}
			if _, err = writerlease.New(authority, 4096); err != nil {
				t.Fatal(err)
			}
			if err = authority.StartWeightedRaft(restartCtx, raftConfig, func(context.Context, clustermeta.Status) error { return nil }); err != nil {
				t.Fatal(err)
			}
			waitNamespaceInstallAuthority(t, restartCtx, authority)
			namespace, err = meta.OpenNamespace(restartCtx, namespaceEngine)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = namespace.Lookup(1, "before-tail"); err != nil {
				t.Fatalf("snapshot namespace state missing: %v", err)
			}
			if _, err = namespace.Lookup(1, "tail"); err != nil {
				t.Fatalf("namespace tail was not replayed: %v", err)
			}
			finalStatus := waitNamespaceInstallAuthority(t, restartCtx, authority)
			wantPlacement := finalStatus.DomainApplied[clusterstore.SnapshotDomain]
			if wantPlacement != placementTail {
				t.Fatalf("placement tail replay=%d want=%d status=%+v", wantPlacement, placementTail, finalStatus)
			}
			if got, err := store.AppliedSequence(restartCtx); err != nil || got != wantPlacement {
				t.Fatalf("restored placement sequence=%d want=%d err=%v", got, wantPlacement, err)
			}
		})
	}
}

func TestMetaServerRunRebuildsLostAuthorityBeforeNativeSnapshotAndTail(t *testing.T) {
	root := t.TempDir()
	metadataPath := filepath.Join(root, "namespace.db")
	indexPath := filepath.Join(root, "placement.db")
	source := newPlacementPendingNode(t, root, metadataPath, indexPath, meta.EngineBolt, true)
	volumeFormat, err := fsformat.New(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = meta.EnsureFormat(source.ctx, source.namespace, volumeFormat); err != nil {
		t.Fatal(err)
	}
	namespace, err := meta.OpenNamespace(source.ctx, source.namespace)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = namespace.Create(source.ctx, 1, "before-run-tail", meta.KindFile, 0o600, 1, 1); err != nil {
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
	namespaceCut := namespaceDomainFromInfo(t, info)
	var placementCut clustermeta.SnapshotDomain
	for _, domain := range info.Domains {
		if domain.Domain == clusterstore.SnapshotDomain {
			placementCut = domain
		}
	}
	if placementCut.Applied != 0 || len(placementCut.Payload) == 0 {
		t.Fatalf("source placement cut=%+v", placementCut)
	}
	if err = source.store.BindAuthorityIdentity(source.ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = namespace.Create(source.ctx, 1, "run-tail", meta.KindFile, 0o600, 1, 1); err != nil {
		t.Fatal(err)
	}
	tailStatus := waitNamespaceInstallAuthority(t, source.ctx, source.authority)
	if tailStatus.DomainApplied["namespace"] <= namespaceCut.Applied ||
		tailStatus.DomainApplied[clusterstore.SnapshotDomain] <= placementCut.Applied {
		t.Fatalf("source tail did not advance both domains: %+v", tailStatus)
	}
	source.close(t)
	authorityDatabase := filepath.Join(root, "authority", "authority.db")
	if err = os.Remove(authorityDatabase); err != nil {
		t.Fatalf("remove source Authority journal: %v", err)
	}

	address := backupFreeAddress(t)
	configPath, cfg := metaSnapshotRunConfig(t, root, address)
	toml := filepath.Join(root, "empty.toml")
	if err = os.WriteFile(toml, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	command := backupMetaCommand(t, toml, configPath, address, root)
	service := startBackupService(t, func(ctx context.Context) error {
		return (&MetaServer{command: command, Identity: cfg}).Run(ctx)
	})
	waitMetaServerRunApplied(t, service, "http://"+address, tailStatus)
	service.stop(t)
	if err = checkMetaAuthorityReleased(cfg, root); err != nil {
		t.Fatalf("production startup retained its Authority journal after shutdown: %v", err)
	}
	authorityBackups, err := filepath.Glob(filepath.Join(filepath.Dir(authorityDatabase), ".authority.db.backup-*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(authorityBackups) == 0 {
		t.Fatal("Authority base install did not retain the empty pre-snapshot journal")
	}
	emptyBackup := false
	for _, path := range authorityBackups {
		file, openErr := os.Open(path)
		if openErr != nil {
			t.Fatal(openErr)
		}
		backupStatus, inspectErr := clustermeta.InspectRecord(file)
		closeErr := file.Close()
		if err = errors.Join(inspectErr, closeErr); err != nil {
			t.Fatal(err)
		}
		emptyBackup = emptyBackup || backupStatus.Last == 0
	}
	if !emptyBackup {
		t.Fatal("Authority backups do not retain the empty journal replaced by the pending cut")
	}

	namespaceBackups := snapshotBackupPaths(t, metadataPath)
	if len(namespaceBackups) == 0 {
		t.Fatal("production startup did not retain the ahead namespace target")
	}
	backupBase, backupNamespace, backupMarker := openNamespaceInstallTarget(t, namespaceBackups[0], meta.EngineBolt)
	if backupMarker <= namespaceCut.Applied {
		_ = backupBase.Close()
		t.Fatalf("production namespace backup marker=%d cut=%d", backupMarker, namespaceCut.Applied)
	}
	if _, err = backupNamespace.Lookup(1, "run-tail"); err != nil {
		_ = backupBase.Close()
		t.Fatalf("production namespace backup lost ahead state: %v", err)
	}
	if err = backupBase.Close(); err != nil {
		t.Fatal(err)
	}
	placementBackups := snapshotBackupPaths(t, indexPath)
	if len(placementBackups) == 0 {
		t.Fatal("production startup did not retain the ahead placement target")
	}
	placementBackup, err := clusterstore.CheckSnapshot(context.Background(), placementBackups[0], metaPlacementSnapshotLimits())
	if err != nil {
		t.Fatal(err)
	}
	if placementBackup.AppliedSequence != tailStatus.DomainApplied[clusterstore.SnapshotDomain] {
		t.Fatalf("production placement backup applied=%d want=%d", placementBackup.AppliedSequence, tailStatus.DomainApplied[clusterstore.SnapshotDomain])
	}

	base, err := meta.Open(meta.Options{Path: metadataPath, Engine: meta.EngineBolt, SyncPolicy: meta.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	restoredNamespace, err := meta.OpenNamespace(context.Background(), base)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"before-run-tail", "run-tail"} {
		if _, err = restoredNamespace.Lookup(1, name); err != nil {
			t.Fatalf("production startup lost namespace entry %q: %v", name, err)
		}
	}
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	store, err := clusterstore.Open(clusterstore.Config{Path: indexPath, Client: client, Nodes: func() []clusterstore.Member { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if got, err := store.AppliedSequence(context.Background()); err != nil || got != tailStatus.DomainApplied[clusterstore.SnapshotDomain] {
		t.Fatalf("production startup placement applied=%d want=%d err=%v", got, tailStatus.DomainApplied[clusterstore.SnapshotDomain], err)
	}
}

func TestVerifyMetaAuthorityBaseCutRejectsDynamicOrWatermarkChanges(t *testing.T) {
	expected := clustermeta.LocalSnapshotInfo{Authority: clustermeta.Status{
		Version: clustermeta.Version, ClusterID: "cluster", NodeID: "source-meta", PeerNodeID: "raft:group",
		Incarnation: "incarnation", Epoch: 7, Role: clustermeta.Follower, Consensus: "weighted-raft",
		Last: 4, Committed: 4, Applied: 4, HeadHash: "head",
		DomainApplied: map[string]uint64{"namespace": 2, clusterstore.SnapshotDomain: 4},
	}}
	installed := expected.Authority
	installed.NodeID = "destination-meta"
	if err := verifyMetaAuthorityBaseCut(installed, expected, "destination-meta"); err != nil {
		t.Fatalf("valid installed base rejected: %v", err)
	}

	testcases := []struct {
		name   string
		mutate func(*clustermeta.Status)
	}{
		{name: "ready", mutate: func(status *clustermeta.Status) { status.Ready = true }},
		{name: "term", mutate: func(status *clustermeta.Status) { status.Term = 9 }},
		{name: "head", mutate: func(status *clustermeta.Status) { status.HeadHash = "different" }},
		{name: "watermark", mutate: func(status *clustermeta.Status) { status.DomainApplied["namespace"] = 1 }},
		{name: "extra domain", mutate: func(status *clustermeta.Status) { status.DomainApplied["extra"] = 5 }},
		{name: "missing domain", mutate: func(status *clustermeta.Status) { delete(status.DomainApplied, "namespace") }},
		{name: "wrong destination", mutate: func(status *clustermeta.Status) { status.NodeID = "other-meta" }},
		{name: "destination aliases peer", mutate: func(status *clustermeta.Status) { status.NodeID = status.PeerNodeID }},
	}
	for _, testcase := range testcases {
		t.Run(testcase.name, func(t *testing.T) {
			status := installed
			status.DomainApplied = map[string]uint64{
				"namespace": 2, clusterstore.SnapshotDomain: 4,
			}
			testcase.mutate(&status)
			if err := verifyMetaAuthorityBaseCut(status, expected, "destination-meta"); err == nil {
				t.Fatal("mutated installed base was accepted")
			}
		})
	}
}

func TestPendingMetaSnapshotInstallsIntoAbsentTargets(t *testing.T) {
	for _, engineKind := range []string{meta.EngineBolt, meta.EngineNative} {
		t.Run(engineKind, func(t *testing.T) {
			root := t.TempDir()
			metadataPath := filepath.Join(root, "meta.db")
			if engineKind == meta.EngineNative {
				metadataPath = filepath.Join(root, "meta")
			}
			indexPath := filepath.Join(root, "objects.db")
			source := newPlacementPendingNode(t, root, metadataPath, indexPath, engineKind, true)
			volumeFormat, err := fsformat.New(64 << 10)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = meta.EnsureFormat(source.ctx, source.namespace, volumeFormat); err != nil {
				t.Fatal(err)
			}
			namespace, err := meta.OpenNamespace(source.ctx, source.namespace)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = namespace.Create(source.ctx, 1, "absent-target", meta.KindFile, 0o600, 1, 1); err != nil {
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
			namespaceCut := namespaceDomainFromInfo(t, info)
			sourceIdentity := source.store.StorageIdentity()
			source.close(t)
			if err = os.Rename(metadataPath, metadataPath+".lost"); err != nil {
				t.Fatal(err)
			}
			if err = os.Rename(indexPath, indexPath+".lost"); err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			authority, err := clustermeta.Open(namespaceInstallAuthorityConfig(root))
			if err != nil {
				t.Fatal(err)
			}
			defer authority.Close()
			prepared, err := prepareMetaSnapshotInstall(ctx, authority, namespaceInstallRaftConfig(root), meta.Options{
				Path: metadataPath, Engine: engineKind, SyncPolicy: meta.SyncNever,
			}, indexPath)
			if err != nil {
				t.Fatal(err)
			}
			wantIdentity := "clusterstore/v1:" + filepath.Clean(indexPath)
			if prepared == nil {
				t.Fatal("absent targets did not expose a pending snapshot")
			}
			if prepared.PlacementStorageIdentity != wantIdentity || prepared.PlacementSourceIdentity != sourceIdentity {
				t.Fatalf("absent target prepared=%+v source=%q local=%q want-local=%q",
					prepared, prepared.PlacementSourceIdentity, prepared.PlacementStorageIdentity, wantIdentity)
			}
			if err = installPreparedMetaSnapshot(ctx, prepared); err != nil {
				t.Fatal(err)
			}
			if backups := snapshotBackupPaths(t, metadataPath); len(backups) != 0 {
				t.Fatalf("absent metadata target produced backups: %v", backups)
			}
			if backups := snapshotBackupPaths(t, indexPath); len(backups) != 0 {
				t.Fatalf("absent placement target produced backups: %v", backups)
			}
			installedNamespace, err := meta.Open(meta.Options{Path: metadataPath, Engine: engineKind, SyncPolicy: meta.SyncNever})
			if err != nil {
				t.Fatal(err)
			}
			marker, err := meta.ReadReplicatedSequence(ctx, installedNamespace, "namespace")
			if err != nil {
				_ = installedNamespace.Close()
				t.Fatal(err)
			}
			if marker != namespaceCut.Applied {
				_ = installedNamespace.Close()
				t.Fatalf("installed namespace marker=%d want=%d", marker, namespaceCut.Applied)
			}
			restoredNamespace, err := meta.OpenNamespace(ctx, installedNamespace)
			if err != nil {
				_ = installedNamespace.Close()
				t.Fatal(err)
			}
			if _, err = restoredNamespace.Lookup(1, "absent-target"); err != nil {
				_ = installedNamespace.Close()
				t.Fatal(err)
			}
			if err = installedNamespace.Close(); err != nil {
				t.Fatal(err)
			}
			client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
			if err != nil {
				t.Fatal(err)
			}
			store, err := clusterstore.Open(clusterstore.Config{Path: indexPath, Client: client, Nodes: func() []clusterstore.Member { return nil }})
			if err != nil {
				client.Close()
				t.Fatal(err)
			}
			if got := store.StorageIdentity(); got != wantIdentity {
				_ = store.Close()
				client.Close()
				t.Fatalf("reopened placement identity=%q want=%q", got, wantIdentity)
			}
			if got, err := store.AppliedSequence(ctx); err != nil || got != prepared.Placement.Applied {
				_ = store.Close()
				client.Close()
				t.Fatalf("reopened placement marker=%d want=%d err=%v", got, prepared.Placement.Applied, err)
			}
			if err = store.Close(); err != nil {
				client.Close()
				t.Fatal(err)
			}
			client.Close()
		})
	}
}

func TestPendingMetaSnapshotRejectsInvalidWriterleaseBeforeTargetMutation(t *testing.T) {
	root := t.TempDir()
	metadataPath := filepath.Join(root, "meta.db")
	indexPath := filepath.Join(root, "objects.db")
	source := newPlacementPendingNodeWithWriterlease(t, root, metadataPath, indexPath, meta.EngineBolt, true,
		registerInvalidPendingWriterlease)
	volumeFormat, err := fsformat.New(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = meta.EnsureFormat(source.ctx, source.namespace, volumeFormat); err != nil {
		t.Fatal(err)
	}
	namespace, err := meta.OpenNamespace(source.ctx, source.namespace)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = namespace.Create(source.ctx, 1, "before-invalid-lease", meta.KindFile, 0o600, 1, 1); err != nil {
		t.Fatal(err)
	}
	if _, err = source.authority.Commit(source.ctx, writerlease.Domain, []byte("advance-weak-writerlease-image")); err != nil {
		t.Fatal(err)
	}
	waitNamespaceInstallAuthority(t, source.ctx, source.authority)
	snapshot, err := source.authority.CreateLocalSnapshot(source.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = source.authority.InspectLocalSnapshot(source.ctx, snapshot); err != nil {
		t.Fatal(err)
	}
	if err = source.store.BindAuthorityIdentity(source.ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = namespace.Create(source.ctx, 1, "after-invalid-lease-cut", meta.KindFile, 0o600, 1, 1); err != nil {
		t.Fatal(err)
	}
	waitNamespaceInstallAuthority(t, source.ctx, source.authority)
	source.close(t)

	namespaceBefore := namespaceTargetDigest(t, metadataPath)
	placementBefore := namespaceTargetDigest(t, indexPath)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	authority, err := clustermeta.Open(namespaceInstallAuthorityConfig(root))
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := prepareMetaSnapshotInstall(ctx, authority, namespaceInstallRaftConfig(root), meta.Options{
		Path: metadataPath, Engine: meta.EngineBolt, SyncPolicy: meta.SyncNever,
	}, indexPath)
	closeErr := authority.Close()
	if err == nil || !strings.Contains(err.Error(), "writerlease") {
		t.Fatalf("invalid writerlease prepare result=%+v err=%v close=%v", prepared, err, closeErr)
	}
	if closeErr != nil {
		t.Fatal(closeErr)
	}
	if got := namespaceTargetDigest(t, metadataPath); got != namespaceBefore {
		t.Fatal("writerlease preflight changed the namespace target")
	}
	if got := namespaceTargetDigest(t, indexPath); got != placementBefore {
		t.Fatal("writerlease preflight changed the placement target")
	}
	for _, target := range []string{metadataPath, indexPath} {
		if _, found, err := readSnapshotInstallJournal(target); err != nil || found {
			t.Fatalf("writerlease preflight left journal for %q: found=%v err=%v", target, found, err)
		}
		backups, err := filepath.Glob(filepath.Join(root, "."+filepath.Base(target)+".compactfs-*"))
		if err != nil || len(backups) != 0 {
			t.Fatalf("writerlease preflight left siblings for %q: paths=%v err=%v", target, backups, err)
		}
	}
}

func TestNoPendingMetaStartupLeavesNativeTargetsUntouched(t *testing.T) {
	for _, engineKind := range []string{meta.EngineBolt, meta.EngineNative} {
		t.Run(engineKind, func(t *testing.T) {
			root := t.TempDir()
			metadataPath := filepath.Join(root, "meta.db")
			if engineKind == meta.EngineNative {
				metadataPath = filepath.Join(root, "meta")
			}
			indexPath := filepath.Join(root, "objects.db")
			source := newPlacementPendingNode(t, root, metadataPath, indexPath, engineKind, true)
			volumeFormat, err := fsformat.New(64 << 10)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = meta.EnsureFormat(source.ctx, source.namespace, volumeFormat); err != nil {
				t.Fatal(err)
			}
			namespace, err := meta.OpenNamespace(source.ctx, source.namespace)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = namespace.Create(source.ctx, 1, "live-state", meta.KindFile, 0o600, 1, 1); err != nil {
				t.Fatal(err)
			}
			waitNamespaceInstallAuthority(t, source.ctx, source.authority)
			source.close(t)
			namespaceBefore, placementBefore := namespaceTargetDigest(t, metadataPath), namespaceTargetDigest(t, indexPath)

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			authority, err := clustermeta.Open(namespaceInstallAuthorityConfig(root))
			if err != nil {
				t.Fatal(err)
			}
			prepared, err := prepareMetaSnapshotInstall(ctx, authority, namespaceInstallRaftConfig(root), meta.Options{
				Path: metadataPath, Engine: engineKind, SyncPolicy: meta.SyncNever,
			}, indexPath)
			if err != nil {
				_ = authority.Close()
				t.Fatal(err)
			}
			if prepared != nil {
				_ = authority.Close()
				t.Fatalf("journal without a local checkpoint produced pending install %+v", prepared)
			}
			if err = installPreparedMetaSnapshot(ctx, prepared); err != nil {
				_ = authority.Close()
				t.Fatal(err)
			}
			if err = authority.Close(); err != nil {
				t.Fatal(err)
			}
			if got := namespaceTargetDigest(t, metadataPath); got != namespaceBefore {
				t.Fatal("no-pending startup rewrote the namespace target")
			}
			if got := namespaceTargetDigest(t, indexPath); got != placementBefore {
				t.Fatal("no-pending startup rewrote the placement target")
			}
		})
	}
}
