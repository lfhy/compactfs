//go:build linux

package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// Actual three weighted Auth products plus the current compactfs CLI. This
// exercises source preparation, an exact-cut fence with the real native plan
// ID, stopped-owner inspection and the existing native executor. It does not
// start a HashiCorp target, produce an external drain proof or qualify power.
func TestAuthMigrationSourceCheckpointProcesses(t *testing.T) {
	base := os.Getenv("COMPACTFS_AUTH_NATIVE_SOURCE_ROOT")
	if base == "" {
		t.Skip("set COMPACTFS_AUTH_NATIVE_SOURCE_ROOT to an owned disk2/disk4 directory")
	}
	t.Setenv("COMPACTFS_AUTH_SOURCE_CAPTURE_ROOT", base)
	root, binary := authSourceCaptureRoot(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	ids := []string{"auth-1", "auth-2", "auth-3"}
	listeners := make([]net.Listener, len(ids))
	addresses := make([]string, len(ids))
	var members []string
	for i, id := range ids {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = listener
		t.Cleanup(func() { _ = listener.Close() })
		addresses[i] = listener.Addr().String()
		members = append(members, fmt.Sprintf("%s@http://%s@1@%d", id, addresses[i], 100-i*10))
	}
	roles := filepath.Join(root, "roles")
	authSourceCaptureCLI(t, ctx, root, binary, "initialize", "server", "init", "--directory", roles, "--data-nodes", "3", "--compute-nodes", "0", "--meta-server", "http://127.0.0.1:1", "--auth-raft-members", strings.Join(members, ","))
	adminPath := filepath.Join(roles, "admin.json")
	admin, err := cluster.LoadConfig(adminPath)
	if err != nil {
		t.Fatal(err)
	}
	nodes := make([]*authFirstStartServingProcess, len(ids))
	var records []map[string]any
	report := map[string]any{"scope": "same-host actual weighted Auth source/native checkpoint/plan/fence/stopped executor; no target serving or external proof", "helper_elf": os.Args[0], "helper_elf_sha256": authSourceCaptureFileSHA(t, os.Args[0]), "product_binary": binary, "product_binary_sha256": authSourceCaptureFileSHA(t, binary)}
	t.Cleanup(func() {
		for i := len(nodes) - 1; i >= 0; i-- {
			if nodes[i] != nil {
				stopWeightedAuthSourceCaptureProcess(t, nodes[i])
			}
		}
		for i, p := range nodes {
			if p == nil {
				continue
			}
			waited := false
			select {
			case <-p.done:
				waited = true
			default:
			}
			records[i]["waited"], records[i]["clean_exit"] = waited, waited && p.err == nil
			listener, err := net.Listen("tcp", p.spec.Host+":"+strconv.Itoa(p.spec.Port))
			records[i]["listeners_rebound"] = err == nil
			if err != nil {
				t.Errorf("checkpoint source listener did not rebind: %v", err)
			} else {
				_ = listener.Close()
			}
		}
		report["products"], report["success"] = records, !t.Failed()
		authSourceCaptureWriteJSON(t, filepath.Join(root, "native-source-runtime.json"), report)
	})
	for i, id := range ids {
		path := filepath.Join(roles, id+".json")
		cfg, err := cluster.LoadConfig(path)
		if err != nil {
			t.Fatal(err)
		}
		clusterruntime.ResolveBootstrap(&cfg, path)
		if cfg.Consensus == nil || cfg.Consensus.GroupID == cfg.ClusterID || len(cfg.Consensus.Members) != 3 {
			t.Fatal("checkpoint source requires actual distinct product/group three-voter configuration")
		}
		host, portText, err := net.SplitHostPort(addresses[i])
		if err != nil {
			t.Fatal(err)
		}
		port, err := strconv.Atoi(portText)
		if err != nil {
			t.Fatal(err)
		}
		if err := listeners[i].Close(); err != nil {
			t.Fatal(err)
		}
		p := startAuthFirstStartServingProcess(t, root, authHashiCorpNetNSSpec{Config: cfg, StatePath: filepath.Join(root, id, "auth.db"), AuthorityDirectory: filepath.Join(root, id, "authority"), Host: host, Port: port, Advertise: "http://" + addresses[i]})
		nodes[i] = p
		t.Cleanup(func() { stopWeightedAuthSourceCaptureProcess(t, p) })
		records = append(records, map[string]any{"node_id": id, "pid": p.cmd.Process.Pid, "executable": p.cmd.Path, "argv": p.cmd.Args, "listener": addresses[i], "log_path": p.logPath, "state_path": p.spec.StatePath, "authority_directory": p.spec.AuthorityDirectory, "config_path": path})
	}
	httpClient := &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: 500 * time.Millisecond}
	t.Cleanup(httpClient.CloseIdleConnections)
	leader, status := waitAuthSourceCaptureLeader(t, ctx, httpClient, nodes, 1)
	cfg := nodes[leader].spec.Config
	rpc := authSourceCaptureRPC(t, ctx, nodes[leader].spec.Advertise, cfg, admin)
	business := authRaftTestClient(t, nodes[leader].spec.Advertise, cfg, admin.AccessKeyID, admin.SecretAccessKey)
	namespace, err := business.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "native-checkpoint", QuotaBytes: 4567})
	if err != nil {
		t.Fatal(err)
	}
	key, err := business.CreateKey(ctx, clusterauth.KeyRequest{NamespaceID: namespace.ID, Principal: "retained-checkpoint-user", Roles: []string{"client"}})
	if err != nil {
		t.Fatal(err)
	}
	rotated, err := business.RotateKey(ctx, key.AccessKeyID)
	if err != nil {
		t.Fatal(err)
	}
	if err := business.DisableKey(ctx, key.AccessKeyID); err != nil {
		t.Fatal(err)
	}
	if err := business.DeleteKey(ctx, key.AccessKeyID); err != nil {
		t.Fatal(err)
	}
	leader, _ = waitAuthSourceCaptureLeader(t, ctx, httpClient, nodes, status.Last+5)
	if nodes[leader].spec.Config.ReplicaID != cfg.ReplicaID {
		t.Fatal("fixed source leader changed; no automatic capture refresh")
	}
	old := authSourceCapture(t, ctx, root, binary, adminPath, nodes[leader].spec.Advertise, "old", strings.Repeat("d", 32), cfg)
	oldPath, oldInfo, oldNative := prepareAuthCheckpointProductPlan(t, ctx, root, binary, filepath.Join(roles, cfg.ReplicaID+".json"), "old", old, key.SecretAccessKey, rotated.SecretAccessKey)
	oldSHA := authSourceCaptureFileSHA(t, oldPath)
	if _, err := clusterauth.InspectCheckpoint(ctx, nodes[leader].spec.StatePath, cfg); err == nil {
		t.Fatal("source inspector unexpectedly acquired a live native owner")
	}
	if _, err := business.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "invalidates-original-native-plan"}); err != nil {
		t.Fatal(err)
	}
	_, advanced := waitAuthSourceCaptureLeader(t, ctx, httpClient, nodes, old.Live.Last+1)
	oldFence := authSourceCaptureFence(old)
	oldFence.NativeMigrationID = oldNative.MigrationID
	var rejected cm.MigrationAdminResult
	err = rpc.Call(ctx, cm.MethodMigrationFence, cm.MigrationFenceRequest{Fence: oldFence}, &rejected)
	var remote *cluster.RPCError
	if !errors.As(err, &remote) || remote.Code != cluster.CodeInvalidArgument {
		t.Fatalf("original real native plan/capture cut was not refused: %v", err)
	}
	if authSourceCaptureFileSHA(t, oldPath) != oldSHA {
		t.Fatal("later source business mutated the prepared old checkpoint")
	}
	var unfenced cm.MigrationAdminResult
	if err := rpc.Call(ctx, cm.MethodMigrationStatus, struct{}{}, &unfenced); err != nil || unfenced.Fence != nil || !unfenced.Status.Active || unfenced.Status.Last != advanced.Last {
		t.Fatal("original native-plan fence refusal changed active source state")
	}
	fresh := authSourceCapture(t, ctx, root, binary, adminPath, nodes[leader].spec.Advertise, "fresh", strings.Repeat("e", 32), cfg)
	freshPath, freshInfo, freshNative := prepareAuthCheckpointProductPlan(t, ctx, root, binary, filepath.Join(roles, cfg.ReplicaID+".json"), "fresh", fresh, key.SecretAccessKey, rotated.SecretAccessKey)
	if oldInfo.Sequence >= freshInfo.Sequence || oldInfo.Digest == freshInfo.Digest || oldNative.MigrationID == freshNative.MigrationID {
		t.Fatal("new source business did not change the native checkpoint and actual migration identity")
	}
	fence := authSourceCaptureFence(fresh)
	fence.NativeMigrationID = freshNative.MigrationID
	var fenced cm.MigrationAdminResult
	if err := rpc.Call(ctx, cm.MethodMigrationFence, cm.MigrationFenceRequest{Fence: fence}, &fenced); err != nil || fenced.Fence == nil || *fenced.Fence != fence || !fenced.Quiesced || fenced.StableCut != fresh.Authority.Source {
		t.Fatalf("real native plan/capture fence: %v", err)
	}
	if _, err := business.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "must-not-ack-after-native-fence"}); err == nil {
		t.Fatal("native-fenced source acknowledged later business")
	}
	authSourceCaptureWriteJSON(t, filepath.Join(root, "real-native-fence.json"), fenced)
	for i := len(nodes) - 1; i >= 0; i-- {
		stopWeightedAuthSourceCaptureProcess(t, nodes[i])
	}
	var stopped []map[string]any
	for _, p := range nodes {
		info, err := clusterauth.ValidateCheckpointAgainstStoppedSource(ctx, freshPath, p.spec.StatePath, fresh, p.spec.Config)
		if err != nil || info != freshInfo {
			t.Fatalf("stopped actual source differs from captured complete native checkpoint: %v", err)
		}
		stopped = append(stopped, map[string]any{"node_id": p.spec.Config.ReplicaID, "path": p.spec.StatePath, "sha256": authSourceCaptureFileSHA(t, p.spec.StatePath), "info": info})
	}
	source := nodes[leader].spec.AuthorityDirectory
	created, err := time.Parse(time.RFC3339, fresh.Authority.CreatedAt)
	if err != nil {
		t.Fatal(err)
	}
	planned, err := cm.PlanAuthorityMigrationTo(source, cm.EngineHashiCorpRaft, created)
	if err != nil || planned != fresh.Authority {
		t.Fatalf("stopped public Authority planner changed captured original cut/manifest: %v", err)
	}
	if err := cm.ValidateWeightedSourceMembershipEvidenceAtSource(source, fresh.Authority, fresh.Membership); err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(root, "fresh-native.json")
	destination := filepath.Join(root, "native-executed")
	executed, err := clusterruntime.ExecuteNativeMigration(manifestPath, destination)
	if err != nil || executed.MigrationID != freshNative.MigrationID {
		t.Fatalf("existing native migration executor rejected real source checkpoint plan: %v", err)
	}
	installed, err := clusterauth.InspectCheckpoint(ctx, filepath.Join(destination, "auth.db"), cfg)
	if err != nil || installed != freshInfo || authSourceCaptureFileSHA(t, filepath.Join(destination, "auth.db")) != authSourceCaptureFileSHA(t, freshPath) {
		t.Fatal("native executor lost raw bytes/native sequence/full logical contents", err)
	}
	bundle, err := clusterruntime.ValidateMigrationBundleForHashiCorpFirstStart(source, manifestPath, destination, fresh.Authority.Destination)
	if err != nil || bundle.Authority != fresh.Authority || bundle.Native.MigrationID != freshNative.MigrationID {
		t.Fatalf("real stopped source/native installed bundle preflight: %v", err)
	}
	report["old_capture_sha256"], report["fresh_capture_sha256"] = old.SHA256, fresh.SHA256
	report["old_native_migration_id"], report["fresh_native_migration_id"] = oldNative.MigrationID, freshNative.MigrationID
	report["old_native_path"], report["fresh_native_path"] = oldPath, freshPath
	report["old_native_info"], report["fresh_native_info"] = oldInfo, freshInfo
	report["original_native_plan_cut_refused"], report["source_unfenced_after_original_refusal"] = true, true
	report["actual_native_id_fenced"], report["source_business_after_fence_not_acknowledged"] = true, true
	report["stopped_source_checkpoints"], report["stopped_source_authority"] = stopped, source
	report["original_authority_manifest_replanned_equal"], report["stopped_membership_at_source_verified"] = true, true
	report["native_executor_destination"], report["native_executor_id"] = destination, executed.MigrationID
	report["first_start_bundle_validated"] = true
}

func prepareAuthCheckpointProductPlan(t *testing.T, ctx context.Context, root, binary, configPath, label string, capture cm.MigrationSourceCapture, secrets ...string) (string, clusterauth.CheckpointInfo, clusterruntime.NativeMigrationManifest) {
	t.Helper()
	path := filepath.Join(root, label+"-checkpoint.db")
	summary := authSourceCaptureCLI(t, ctx, root, binary, label+"-checkpoint", "auth", "migration-source", "checkpoint", "--config=", "--cluster-config", configPath, "--capture-file", filepath.Join(root, label+"-capture.json"), "--out", path, "--timeout", "30s")
	for _, secret := range secrets {
		if secret != "" && bytes.Contains(summary, []byte(secret)) {
			t.Fatal("checkpoint CLI disclosed a captured user secret")
		}
	}
	var result struct {
		Version           uint32          `json:"version"`
		CaptureSHA256     string          `json:"capture_sha256"`
		SourceImageSHA256 string          `json:"source_image_sha256"`
		NativeApplied     uint64          `json:"native_applied"`
		SourceCut         cm.MigrationCut `json:"source_cut"`
	}
	if err := json.Unmarshal(summary, &result); err != nil || result.Version != 1 || result.CaptureSHA256 != capture.SHA256 || result.SourceImageSHA256 != capture.SourceImageSHA256 || result.NativeApplied != capture.Live.DomainApplied["auth"] || result.SourceCut != capture.Authority.Source {
		t.Fatal("checkpoint CLI summary lost original capture/cut", err)
	}
	identity, err := cluster.LoadConfig(configPath)
	if err != nil {
		t.Fatal(err)
	}
	info, err := clusterauth.InspectCheckpoint(ctx, path, identity)
	if err != nil || info.Sequence != result.NativeApplied || info.Digest == "" {
		t.Fatal("actual CLI did not publish a valid exact-generation raw Auth database", err)
	}
	cut := capture.Authority.Source
	nativeCut := clusterruntime.NativeMigrationCut{ClusterID: cut.ClusterID, NodeID: cut.NodeID, Incarnation: cut.Incarnation, Epoch: cut.Epoch, Last: cut.Last, Committed: cut.Committed, Applied: cut.Applied, HeadHash: cut.HeadHash, AuthorityDigest: capture.Authority.SourceDigest}
	if err := clusterruntime.ValidateNativeMigrationCutAgainstAuthorityManifest(nativeCut, capture.Authority, capture.Authority.Destination); err != nil {
		t.Fatal(err)
	}
	created, err := time.Parse(time.RFC3339, capture.Authority.CreatedAt)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := clusterruntime.PlanNativeMigration(filepath.Join(root, label+"-native.json"), nativeCut, []clusterruntime.NativeMigrationDomainSpec{{Name: "auth", SourcePath: path, Target: "auth.db", Applied: info.Sequence}}, created)
	if err != nil || manifest.MigrationID == strings.Repeat("b", 32) || len(manifest.Domains) != 1 || manifest.Domains[0].Applied != info.Sequence {
		t.Fatal("real native planner failed or retained the old fixture identity", err)
	}
	return path, info, manifest
}
