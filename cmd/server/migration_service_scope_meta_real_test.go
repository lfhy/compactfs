package server

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cr "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	files "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils/raft"
)

// This producer runs the production Meta migration adapter around real Files,
// Bolt namespace and weighted Authority. It does not assemble RF3/Data or a
// complete MetaServer lifecycle; its scope is local service-fence evidence.
func TestMigrationAuthorityServiceRealMetaEvidence(t *testing.T) {
	out := migrationServiceScopeEvidenceRoot(t, true)
	migrationServiceScopeLogELF(t)
	root := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	a, err := cm.Open(cm.Config{Directory: filepath.Join(root, "authority"), ClusterID: "scope-real-cluster", NodeID: "meta-a", PeerNodeID: "raft:independent-meta-group", Incarnation: "scope-real-generation", Epoch: 3, Role: cm.Follower, Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, Weighted: true, ReplicationTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	base, err := meta.OpenBolt(filepath.Join(root, "namespace.db"), meta.BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := replica.NewEngine(base, a, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	rc := raft.Config{Directory: filepath.Join(root, "authority", "raft"), ClusterID: "independent-meta-group", NodeID: "meta-a", Members: []raft.Member{{ID: "meta-a", Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err := raft.Initialize(rc); err != nil {
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(ctx, rc, func(context.Context, cm.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	for !a.Status().Active {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	ns, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	fs, err := core.New(core.Config{Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, ChunkSize: 4096, Workers: 1, Read: &core.ReadConfig{Workers: 1}, SyncBackend: true})
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	tickets, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: "scope-real-cluster", Incarnation: "scope-real-generation", AuthEpoch: 3, Nodes: map[string]cluster.NodeKeys{"data-1": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}}})
	if err != nil {
		t.Fatal(err)
	}
	service, err := files.NewServer(files.ServerConfig{NamespaceID: "default", FileSystem: fs, ClusterID: "scope-real-cluster", NodeID: "meta", Authority: tickets, Gate: a.Check, Keys: map[string]cluster.Identity{"admin-ak": {Principal: "operator", Roles: []string{"admin"}, SecretAccessKey: strings.Repeat("a", 32)}}})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close(context.Background())
	status := a.Status()
	if !status.Active || status.Last == 0 || status.Last != status.Committed || status.Last != status.Applied {
		t.Fatalf("Meta cut not stable/nonempty: %+v", status)
	}
	fence := cm.MigrationFence{Format: "compactfs-authority-migration-fence", FormatVersion: 1, MigrationID: strings.Repeat("a", 32), AuthorityMigrationID: strings.Repeat("b", 32), NativeMigrationID: strings.Repeat("c", 32), Destination: cm.MigrationEngine{Engine: cm.EngineWeightedRaft, Version: cm.EngineVersionV1}, Source: cm.MigrationCut{Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, ClusterID: status.ClusterID, NodeID: status.NodeID, Incarnation: status.Incarnation, Epoch: status.Epoch, Last: status.Last, Committed: status.Committed, Applied: status.Applied, HeadHash: status.HeadHash}}
	raw, err := json.Marshal(cm.MigrationFenceRequest{Fence: fence})
	if err != nil {
		t.Fatal(err)
	}
	handler := newMetaMigrationAdminHandler(a, func() *files.Server { return service })
	value, err := handler(ctx, cluster.Principal{ID: "operator", Roles: []string{"admin"}}, cm.MethodMigrationFence, raw)
	if err != nil {
		t.Fatalf("real Meta fence: %v", err)
	}
	response, ok := value.(cm.MigrationAdminResult)
	if !ok || !response.Quiesced || response.StableCut != fence.Source || response.Fence == nil || *response.Fence != fence {
		t.Fatalf("real Meta response binding: %#v", value)
	}
	defer func() {
		if err := a.ClearMigrationFence(context.Background(), fence.MigrationID); err != nil {
			t.Error(err)
		}
	}()
	record := cr.MigrationFenceEvidence{Format: cr.MigrationFenceEvidenceFormat, FormatVersion: cr.MigrationFenceEvidenceVersion, Kind: cr.MigrationEvidenceKindMeta, Phase: cr.MigrationRolloutPhaseFence, MigrationID: fence.MigrationID, AuthorityMigrationID: fence.AuthorityMigrationID, NativeMigrationID: fence.NativeMigrationID, Destination: fence.Destination, Response: response}
	encoded, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	migrationServiceScopeWriteNewEvidence(t, filepath.Join(out, "meta-evidence.json"), encoded)
	t.Logf("real Meta evidence SHA256=%x source=%+v domains=%v", sha256.Sum256(encoded), response.StableCut, response.DomainApplied)
}

// migrationServiceScopeEvidenceRoot accepts only an explicit, private and
// symlink-free isolated directory on the two authorized test disks. The marker
// is evidence ownership, not a serving/durability token. Each test owns only its
// own TempDir and new no-replace evidence files beneath this directory.
func migrationServiceScopeEvidenceRoot(t *testing.T, create bool) string {
	t.Helper()
	root := os.Getenv("COMPACTFS_MIGRATION_SCOPE_EVIDENCE_ROOT")
	if root == "" {
		t.Skip("set COMPACTFS_MIGRATION_SCOPE_EVIDENCE_ROOT to an owned 0700 disk2/disk4 directory; run Meta, Auth, then consumer")
	}
	if !filepath.IsAbs(root) || filepath.Clean(root) != root {
		t.Fatal("scope evidence root must be a canonical absolute path")
	}
	allowed := false
	for _, base := range []string{"/srv/compactfs-xfs/disk2", "/srv/compactfs-xfs/disk4"} {
		if strings.HasPrefix(root, base+string(filepath.Separator)) {
			allowed = true
		}
	}
	if !allowed {
		t.Fatal("scope evidence root must be an isolated directory under disk2 or disk4")
	}
	info, err := os.Lstat(root)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
		t.Fatalf("scope evidence root must be an existing private 0700 directory: %v", err)
	}
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil || resolved != root {
		t.Fatalf("scope evidence root contains a symlink: %v", err)
	}
	marker := filepath.Join(root, "compactfs-migration-scope-evidence-owned-v1")
	const ownership = "compactfs-migration-scope-evidence-v1\n"
	if create {
		f, err := os.OpenFile(marker, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err == nil {
			if _, err := f.WriteString(ownership); err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
		} else if !os.IsExist(err) {
			t.Fatal(err)
		}
	}
	info, err = os.Lstat(marker)
	if err != nil || !info.Mode().IsRegular() {
		t.Fatalf("scope evidence root has no regular ownership marker: %v", err)
	}
	raw, err := os.ReadFile(marker)
	if err != nil || string(raw) != ownership {
		t.Fatalf("scope evidence ownership marker differs: %v", err)
	}
	t.Setenv("TMPDIR", root)
	return root
}

func migrationServiceScopeWriteNewEvidence(t *testing.T, path string, raw []byte) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write(raw); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

func migrationServiceScopeLogELF(t *testing.T) {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(executable)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("test producer/consumer ELF SHA256=%x", sha256.Sum256(raw))
}
