package auth

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	cr "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	nativeauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMigrationAuthorityServiceRealAuthEvidence(t *testing.T) {
	out := migrationServiceScopeEvidenceRoot(t, false)
	migrationServiceScopeLogELF(t)
	metaBytes, err := os.ReadFile(filepath.Join(out, "meta-evidence.json"))
	if err != nil {
		t.Fatal(err)
	}
	var metaEvidence cr.MigrationFenceEvidence
	if err := json.Unmarshal(metaBytes, &metaEvidence); err != nil {
		t.Fatal(err)
	}
	if metaEvidence.Response.Fence == nil || metaEvidence.Response.StableCut.NodeID != "meta-a" || metaEvidence.Kind != cr.MigrationEvidenceKindMeta {
		t.Fatal("missing real Meta producer evidence")
	}
	root := t.TempDir()
	identity := cluster.Config{Version: cluster.ProtocolVersion, Role: "auth", ClusterID: "scope-real-cluster", NodeID: nativeauth.NodeID, MultiUser: true, Namespaces: map[string]string{"": ""}, MetaNodeID: "meta", MetaServer: "http://127.0.0.1:1", AuthEpoch: 3, Incarnation: "scope-real-generation", Identities: map[string]cluster.Identity{"admin-ak": {Principal: "operator", Roles: []string{"admin"}, SecretAccessKey: strings.Repeat("a", 32)}}, NodeKeys: map[string]cluster.NodeKeys{"data-1": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}}}
	directory := filepath.Join(root, "authority")
	a, err := cm.Open(cm.Config{Directory: directory, ClusterID: identity.ClusterID, NodeID: "auth-a", PeerNodeID: "raft:independent-auth-group", Incarnation: identity.Incarnation, Epoch: identity.AuthEpoch, Role: cm.Follower, Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, Weighted: true, ReplicationTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	native, err := nativeauth.NewServer(nativeauth.Config{Identity: identity, StatePath: filepath.Join(root, "auth.db"), Gate: a.Check})
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	defer func() { _ = a.Close(); _ = native.Close(context.Background()) }()
	if err := registerAuthAuthority(a, native); err != nil {
		t.Fatal(err)
	}
	rc := raft.Config{Directory: filepath.Join(directory, "raft"), ClusterID: "independent-auth-group", NodeID: "auth-a", Members: []raft.Member{{ID: "auth-a", Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err := raft.Initialize(rc); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := a.StartWeightedRaft(ctx, rc, func(ctx context.Context, _ cm.Status) error {
		seed, err := native.ReplicationSeed(ctx)
		if err != nil {
			return err
		}
		return a.Bootstrap(ctx, "auth", seed)
	}); err != nil {
		t.Fatal(err)
	}
	for !a.Status().Active {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	status := a.Status()
	if !status.Active || status.Last == 0 || status.Last != status.Committed || status.Last != status.Applied {
		t.Fatalf("Auth cut not stable/nonempty: %+v", status)
	}
	metaFence := *metaEvidence.Response.Fence
	if metaFence.Source.ClusterID != status.ClusterID || metaFence.Source.Incarnation != status.Incarnation || metaFence.Source.Epoch != status.Epoch || metaFence.Source.NodeID == status.NodeID {
		t.Fatalf("fixture did not preserve shared deployment generation with independent physical services: meta=%+v auth=%+v", metaFence.Source, status)
	}
	handler := authMigrationAdmin(a, func() *nativeauth.Server { return native })
	principal := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
	wrong, err := json.Marshal(cm.MigrationFenceRequest{Fence: metaFence})
	if err != nil {
		t.Fatal(err)
	}
	_, err = handler(ctx, principal, cm.MethodMigrationFence, wrong)
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeInvalidArgument || !strings.Contains(err.Error(), "fence source cut differs") {
		t.Fatalf("actual independent Meta cut must be refused by Auth source binding: %v", err)
	}
	if _, exists := a.MigrationFence(); exists {
		t.Fatal("refused independent Meta fence installed Auth state")
	}
	if err := a.Check(ctx); err != nil {
		t.Fatalf("refused Meta cut poisoned correct Auth admission: %v", err)
	}
	t.Logf("real Meta source rejected by real Auth handler before any Auth fence: %v", err)
	fence := metaFence
	fence.Source = cm.MigrationCut{Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, ClusterID: status.ClusterID, NodeID: status.NodeID, Incarnation: status.Incarnation, Epoch: status.Epoch, Last: status.Last, Committed: status.Committed, Applied: status.Applied, HeadHash: status.HeadHash}
	request, err := json.Marshal(cm.MigrationFenceRequest{Fence: fence})
	if err != nil {
		t.Fatal(err)
	}
	value, err := handler(ctx, principal, cm.MethodMigrationFence, request)
	if err != nil {
		t.Fatalf("real Auth own cut fence: %v", err)
	}
	first, ok := value.(cm.MigrationAdminResult)
	if !ok || !first.Quiesced || first.StableCut != fence.Source || first.Fence == nil || *first.Fence != fence {
		t.Fatalf("Auth initial binding: %#v", value)
	}
	value, err = handler(ctx, principal, cm.MethodMigrationFence, request)
	if err != nil {
		t.Fatalf("real Auth canonical self-cut renewal: %v", err)
	}
	renewed, ok := value.(cm.MigrationAdminResult)
	if !ok || !renewed.Quiesced || renewed.StableCut != fence.Source || renewed.Fence == nil || *renewed.Fence != fence {
		t.Fatalf("Auth renewal binding: %#v", value)
	}
	if string(first.QuiesceEvidence) != string(renewed.QuiesceEvidence) {
		t.Fatal("renewed native Auth proof differs")
	}
	if err := a.Check(ctx); !errors.Is(err, cm.ErrMigrationFenced) {
		t.Fatalf("Auth canonical retry reopened admission: %v", err)
	}
	record := cr.MigrationFenceEvidence{Format: cr.MigrationFenceEvidenceFormat, FormatVersion: cr.MigrationFenceEvidenceVersion, Kind: cr.MigrationEvidenceKindAuth, Phase: cr.MigrationRolloutPhaseFence, MigrationID: fence.MigrationID, AuthorityMigrationID: fence.AuthorityMigrationID, NativeMigrationID: fence.NativeMigrationID, Destination: fence.Destination, Response: renewed}
	encoded, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	migrationServiceScopeWriteNewEvidence(t, filepath.Join(out, "auth-evidence.json"), encoded)
	t.Logf("real Auth evidence SHA256=%x source=%+v domains=%v; Meta input SHA256=%x", sha256.Sum256(encoded), renewed.StableCut, renewed.DomainApplied, sha256.Sum256(metaBytes))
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
