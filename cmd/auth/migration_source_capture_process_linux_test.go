//go:build linux

package auth

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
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

// Auth source capture uses actual product owners. The image is sensitive and
// stays in a protected artifact; only the product CLI's nonsecret summary is
// accepted on stdout. These are same-host mechanism checks, not an operator
// drain, a complete migration, busy availability or physical qualification.
func authSourceCaptureRoot(t *testing.T) (string, string) {
	t.Helper()
	base := os.Getenv("COMPACTFS_AUTH_SOURCE_CAPTURE_ROOT")
	if base == "" {
		t.Skip("set COMPACTFS_AUTH_SOURCE_CAPTURE_ROOT to an owned disk2/disk4 directory")
	}
	base, err := filepath.Abs(base)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := filepath.EvalSymlinks(base)
	if err != nil || resolved != base || !(strings.HasPrefix(base, "/srv/compactfs-xfs/disk2/") || strings.HasPrefix(base, "/srv/compactfs-xfs/disk4/")) {
		t.Fatal("source capture root must be a symlink-free disk2/disk4 descendant")
	}
	binary := os.Getenv("CPFS_PRODUCT_BINARY")
	if binary == "" {
		t.Skip("set CPFS_PRODUCT_BINARY to an already built current compactfs ELF")
	}
	binary, err = filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(binary)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		t.Fatal("source capture requires a regular executable product ELF")
	}
	root, err := os.MkdirTemp(base, "auth-source-capture-")
	if err != nil {
		t.Fatal(err)
	}
	for _, directory := range []string{"tmp", "home"} {
		if err := os.Mkdir(filepath.Join(root, directory), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("TMPDIR", filepath.Join(root, "tmp"))
	t.Setenv("HOME", filepath.Join(root, "home"))
	t.Logf("retained actual Auth source capture artifacts: %s", root)
	return root, binary
}

func authSourceCaptureFileSHA(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func authSourceCaptureWriteJSON(t *testing.T, path string, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func authSourceCaptureCLI(t *testing.T, ctx context.Context, root, binary, label string, args ...string) []byte {
	t.Helper()
	stdout, err := os.OpenFile(filepath.Join(root, label+".stdout.json"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	stderr, err := os.OpenFile(filepath.Join(root, label+".stderr.log"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		_ = stdout.Close()
		t.Fatal(err)
	}
	call, cancel := context.WithTimeout(ctx, 35*time.Second)
	defer cancel()
	command := exec.CommandContext(call, binary, args...)
	command.Dir = root
	command.Env = os.Environ()
	command.Stdout, command.Stderr = stdout, stderr
	started := time.Now()
	runErr := command.Start()
	pid := 0
	waited := false
	exitCode := -1
	if runErr == nil {
		pid = command.Process.Pid
		runErr = command.Wait()
		waited = true
		exitCode = command.ProcessState.ExitCode()
	}
	elapsed := time.Since(started).Seconds()
	closeErr := errors.Join(stdout.Close(), stderr.Close())
	raw, readErr := os.ReadFile(filepath.Join(root, label+".stdout.json"))
	errRaw, stderrReadErr := os.ReadFile(filepath.Join(root, label+".stderr.log"))
	outSum, errSum := sha256.Sum256(raw), sha256.Sum256(errRaw)
	authSourceCaptureWriteJSON(t, filepath.Join(root, label+"-command.json"), map[string]any{"executable": binary, "executable_sha256": authSourceCaptureFileSHA(t, binary), "argv": command.Args, "pid": pid, "started_at": started.UTC().Format(time.RFC3339Nano), "elapsed_seconds": elapsed, "exit_code": exitCode, "waited": waited, "stdout_path": filepath.Join(root, label+".stdout.json"), "stderr_path": filepath.Join(root, label+".stderr.log"), "stdout_bytes": len(raw), "stdout_sha256": hex.EncodeToString(outSum[:]), "stderr_bytes": len(errRaw), "stderr_sha256": hex.EncodeToString(errSum[:])})
	if err := errors.Join(runErr, closeErr, readErr, stderrReadErr); err != nil {
		t.Fatalf("%s product CLI failed: %v; protected stderr=%s", label, err, filepath.Join(root, label+".stderr.log"))
	}
	return raw
}

func authSourceCapture(t *testing.T, ctx context.Context, root, binary, adminPath, endpoint, label, fenceID string, cfg cluster.Config) cm.MigrationSourceCapture {
	t.Helper()
	request := cm.MigrationSourceCaptureRequest{Version: cm.MigrationSourceCaptureVersion, AuthorityService: "auth", SourceFenceID: fenceID, Destination: cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1}, CreatedAt: time.Now().UTC().Format(time.RFC3339), MaxImageBytes: cm.SourceCaptureMaxImageBytes}
	requestRaw, err := cm.MarshalMigrationSourceCaptureRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	requestPath, evidencePath := filepath.Join(root, label+"-request.json"), filepath.Join(root, label+"-capture.json")
	if err := os.WriteFile(requestPath, requestRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	summaryRaw := authSourceCaptureCLI(t, ctx, root, binary, label, "server", "migration-fence", "capture-source", "--config=", "--cluster-config", adminPath, "--service", "auth", "--server", endpoint, "--request-file", requestPath, "--evidence-file", evidencePath, "--timeout", "30s")
	info, err := os.Lstat(evidencePath)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 || info.Size() > cm.SourceCaptureMaxJSONBytes {
		t.Fatal("source capture artifact is not a protected bounded regular file")
	}
	raw, err := os.ReadFile(evidencePath)
	if err != nil {
		t.Fatal(err)
	}
	capture, err := cm.DecodeMigrationSourceCapture(raw)
	if err != nil {
		t.Fatal("product source capture artifact failed strict decode")
	}
	if capture.AuthorityService != "auth" || capture.SourceFenceID != fenceID || capture.MaxImageBytes != request.MaxImageBytes || capture.Authority.CreatedAt != request.CreatedAt || capture.Membership.CreatedAt != request.CreatedAt || capture.Authority.Destination != request.Destination {
		t.Fatal("product source capture drifted from fixed request")
	}
	if capture.Membership.FormatVersion != 2 || capture.Membership.ClusterID != cfg.ClusterID || capture.Membership.RaftGroupID != cfg.Consensus.GroupID || capture.Membership.RaftGroupID == capture.Membership.ClusterID || len(capture.Membership.Members) != 3 {
		t.Fatal("source membership lost actual product/group identity or complete three-voter set")
	}
	image, err := cm.DecodeAuthoritySnapshotImage(capture.SourceImage)
	if err != nil {
		t.Fatal("product source image failed decode")
	}
	if err := cm.ValidateAuthoritySnapshotImageAtMigrationCut(image, capture.Authority); err != nil {
		t.Fatal(err)
	}
	if len(image.Domains) != 1 || len(image.DomainApplied) != 1 || len(capture.Live.DomainApplied) != 1 || image.Last != capture.Live.Last || image.HeadHash != capture.Live.HeadHash || cm.AuthoritySnapshotImageSHA256(capture.SourceImage) != capture.SourceImageSHA256 {
		t.Fatal("source image did not bind all product native participants at the returned cut")
	}
	var summary map[string]json.RawMessage
	if err := json.Unmarshal(summaryRaw, &summary); err != nil {
		t.Fatal("source capture CLI stdout is not a summary object")
	}
	allowed := map[string]bool{"version": true, "authority_service": true, "source_fence_id": true, "authority_migration_id": true, "source_digest": true, "destination": true, "source_image_sha256": true, "source_image_bytes": true, "sha256": true}
	if len(summary) != len(allowed) {
		t.Fatal("source capture CLI stdout has unexpected fields")
	}
	for key := range summary {
		if !allowed[key] {
			t.Fatal("source capture CLI stdout exposed an unexpected field")
		}
	}
	var gotSHA, gotService string
	var gotBytes int
	if json.Unmarshal(summary["sha256"], &gotSHA) != nil || json.Unmarshal(summary["authority_service"], &gotService) != nil || json.Unmarshal(summary["source_image_bytes"], &gotBytes) != nil || gotSHA != capture.SHA256 || gotService != "auth" || gotBytes != len(capture.SourceImage) {
		t.Fatal("source capture nonsecret summary differs from protected artifact")
	}
	return capture
}

func authSourceCaptureFence(capture cm.MigrationSourceCapture) cm.MigrationFence {
	return cm.MigrationFence{Format: "compactfs-authority-migration-fence", FormatVersion: 1, MigrationID: capture.SourceFenceID, AuthorityMigrationID: capture.Authority.MigrationID, NativeMigrationID: strings.Repeat("b", 32), Destination: capture.Authority.Destination, Source: capture.Authority.Source}
}

func authSourceCaptureRPC(t *testing.T, ctx context.Context, endpoint string, cfg, admin cluster.Config) *cluster.RPCClient {
	t.Helper()
	rpc, err := cluster.DialRPC(ctx, endpoint+clusterauth.ControlPath, cluster.RPCClientConfig{ClusterID: cfg.ClusterID, NodeID: clusterauth.NodeID, AccessKeyID: admin.AccessKeyID, SecretAccessKey: admin.SecretAccessKey, MaxMessageBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rpc.Close() })
	return rpc
}

// TestAuthMigrationSourceCaptureProcesses starts actual three-voter weighted
// AuthServer.Run children, not the Authority/native source helper used by the
// target bootstrap fixtures. Original Auth quiesce locks are exercised here;
// this serial mechanism test does not discharge their concurrent lock-order risk.
func TestAuthMigrationSourceCaptureProcesses(t *testing.T) {
	root, binary := authSourceCaptureRoot(t)
	ctx, cancel := context.WithTimeout(t.Context(), 130*time.Second)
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
	var finalCapture *cm.MigrationSourceCapture
	sourceDirectory := ""
	report := map[string]any{"scope": "same-host actual three-voter weighted Auth product source capture and cut fencing only", "product_binary": binary, "product_binary_sha256": authSourceCaptureFileSHA(t, binary), "helper_elf": os.Args[0], "helper_elf_sha256": authSourceCaptureFileSHA(t, os.Args[0]), "concurrent_auth_quiesce_lock_order": "unqualified; serial product regression only"}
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
			records[i]["waited"] = waited
			records[i]["clean_exit"] = waited && p.err == nil
		}
		for _, record := range records {
			addresses := []string{}
			addresses = append(addresses, record["listener"].(string))
			rebound := true
			for _, address := range addresses {
				listener, err := net.Listen("tcp", address)
				if err != nil {
					rebound = false
					t.Errorf("source process listener did not rebind: %s: %v", address, err)
				} else {
					_ = listener.Close()
				}
			}
			record["listeners_rebound"] = rebound
		}
		if finalCapture != nil {
			err := cm.ValidateWeightedSourceMembershipEvidenceAtSource(sourceDirectory, finalCapture.Authority, finalCapture.Membership)
			report["stopped_membership_at_source_verified"] = err == nil
			report["offline_source"] = map[string]any{"leader_node_id": finalCapture.Live.NodeID, "authority_directory": sourceDirectory, "at_source_validated": err == nil}
			if err != nil {
				t.Errorf("stopped actual source membership/fence verification: %v", err)
			}
		}
		report["products"] = records
		report["success"] = !t.Failed()
		authSourceCaptureWriteJSON(t, filepath.Join(root, "runtime.json"), report)
	})
	for i, id := range ids {
		configPath := filepath.Join(roles, id+".json")
		cfg, err := cluster.LoadConfig(configPath)
		if err != nil {
			t.Fatal(err)
		}
		clusterruntime.ResolveBootstrap(&cfg, configPath)
		if cfg.Consensus == nil || (cfg.Consensus.Engine != "" && cfg.Consensus.Engine != "weighted-raft") || cfg.Consensus.GroupID == cfg.ClusterID || len(cfg.Consensus.Members) != 3 {
			t.Fatal("actual Auth source must retain distinct product cluster/group and three weighted voters")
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
		nodes[i] = startAuthFirstStartServingProcess(t, root, authHashiCorpNetNSSpec{Config: cfg, StatePath: filepath.Join(root, id, "auth.db"), AuthorityDirectory: filepath.Join(root, id, "authority"), Host: host, Port: port, Advertise: "http://" + addresses[i]})
		p := nodes[i]
		// Registered after the original HashiCorp-only cleanup. Ours sets stopped,
		// so the original callback returns without dereferencing Hashicorp.Bind.
		t.Cleanup(func() { stopWeightedAuthSourceCaptureProcess(t, p) })
		records = append(records, map[string]any{"node_id": id, "pid": p.cmd.Process.Pid, "executable": p.cmd.Path, "argv": p.cmd.Args, "listener": addresses[i], "log_path": p.logPath})
	}
	httpClient := &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: 500 * time.Millisecond}
	t.Cleanup(httpClient.CloseIdleConnections)
	leader, before := waitAuthSourceCaptureLeader(t, ctx, httpClient, nodes, 1)
	cfg := nodes[leader].spec.Config
	rpc := authSourceCaptureRPC(t, ctx, nodes[leader].spec.Advertise, cfg, admin)
	business := authRaftTestClient(t, nodes[leader].spec.Advertise, cfg, admin.AccessKeyID, admin.SecretAccessKey)
	if _, err := business.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "before-source-capture"}); err != nil {
		t.Fatal(err)
	}
	leader, before = waitAuthSourceCaptureLeader(t, ctx, httpClient, nodes, before.Last+1)
	if nodes[leader].spec.Config.ReplicaID != cfg.ReplicaID {
		t.Fatal("source fixture leader changed before fixed capture; no automatic capture refresh")
	}
	old := authSourceCapture(t, ctx, root, binary, adminPath, nodes[leader].spec.Advertise, "old", strings.Repeat("a", 32), cfg)
	var proof clusterauth.QuiesceProof
	if err := json.Unmarshal(old.QuiesceEvidence, &proof); err != nil || proof.Version != 1 || proof.ClusterID != cfg.ClusterID || proof.NodeID != clusterauth.NodeID || proof.Epoch != cfg.AuthEpoch || proof.Incarnation != cfg.Incarnation || proof.Sequence != old.Live.DomainApplied["auth"] {
		t.Fatal("actual Auth owner proof does not bind source native sequence/generation")
	}
	// The capture releases its local barrier. This real native catalog commit
	// must invalidate the old cut, and must leave the source able to recapture.
	if _, err := business.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "after-source-capture"}); err != nil {
		t.Fatalf("actual business did not resume after capture: %v", err)
	}
	_, after := waitAuthSourceCaptureLeader(t, ctx, httpClient, nodes, old.Live.Last+1)
	var rejected cm.MigrationAdminResult
	err = rpc.Call(ctx, cm.MethodMigrationFence, cm.MigrationFenceRequest{Fence: authSourceCaptureFence(old)}, &rejected)
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeInvalidArgument {
		t.Fatalf("old source cut did not fail exact mismatch: %v", err)
	}
	authSourceCaptureWriteJSON(t, filepath.Join(root, "old-fence-refusal.json"), map[string]any{"code": rpcErr.Code, "message": rpcErr.Message, "captured_cut": old.Authority.Source, "observed_after_business": after})
	var status cm.MigrationAdminResult
	if err := rpc.Call(ctx, cm.MethodMigrationStatus, struct{}{}, &status); err != nil || status.Fence != nil || !status.Status.Active || status.Status.Last != after.Last {
		t.Fatal("old-cut refusal changed the real product fence/application state")
	}
	fresh := authSourceCapture(t, ctx, root, binary, adminPath, nodes[leader].spec.Advertise, "fresh", strings.Repeat("c", 32), cfg)
	if fresh.Authority.Source == old.Authority.Source || bytes.Equal(fresh.SourceImage, old.SourceImage) {
		t.Fatal("fresh source capture did not include real business mutation")
	}
	fence := authSourceCaptureFence(fresh)
	var fenced cm.MigrationAdminResult
	if err := rpc.Call(ctx, cm.MethodMigrationFence, cm.MigrationFenceRequest{Fence: fence}, &fenced); err != nil {
		t.Fatalf("fresh actual product source fence: %v", err)
	}
	if fenced.Fence == nil || *fenced.Fence != fence || !fenced.Quiesced || fenced.ProofVersion != 1 || fenced.StableCut != fresh.Authority.Source {
		t.Fatal("fresh product fence lost canonical cut/quiesce acknowledgement")
	}
	if _, err := business.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "must-remain-fenced"}); err == nil {
		t.Fatal("fenced actual Auth product acknowledged business mutation")
	}
	authSourceCaptureWriteJSON(t, filepath.Join(root, "fresh-fence-rpc-result.json"), fenced)
	finalCapture = &fresh
	sourceDirectory = filepath.Join(root, cfg.ReplicaID, "authority")
	authSourceCaptureWriteJSON(t, filepath.Join(root, "fresh-authority.json"), fresh.Authority)
	if err := cm.PublishWeightedSourceMembershipEvidence(filepath.Join(root, "fresh-membership.json"), fresh.Authority, fresh.Membership); err != nil {
		t.Fatal(err)
	}
	report["source_authority_directory"] = sourceDirectory
	report["fresh_authority_manifest_path"] = filepath.Join(root, "fresh-authority.json")
	report["fresh_membership_path"] = filepath.Join(root, "fresh-membership.json")
	report["cluster_id"], report["raft_group_id"] = cfg.ClusterID, cfg.Consensus.GroupID
	report["old_capture_sha256"], report["fresh_capture_sha256"] = old.SHA256, fresh.SHA256
	report["old_cut_rejected"], report["business_after_capture"], report["fresh_fence_installed"] = true, true, true
}

func waitAuthSourceCaptureLeader(t *testing.T, ctx context.Context, httpClient *http.Client, nodes []*authFirstStartServingProcess, minimum uint64) (int, cm.Status) {
	t.Helper()
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		statuses := make([]cm.Status, len(nodes))
		leader := -1
		converged := true
		for i, p := range nodes {
			p.assertAlive(t)
			status, err := authFirstStartServingStatus(httpClient, p.spec.Advertise)
			statuses[i] = status
			if err != nil || status.Pending || status.Last < minimum || status.Last != status.Committed || status.Committed != status.Applied || status.DomainApplied["auth"] != status.Applied {
				converged = false
			}
			if err == nil && status.Role == cm.Leader && status.Active && status.Ready {
				leader = i
			}
		}
		if leader >= 0 && converged {
			for _, status := range statuses {
				if status.Last != statuses[leader].Last || status.HeadHash != statuses[leader].HeadHash {
					converged = false
				}
			}
			if converged {
				return leader, statuses[leader]
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("actual weighted Auth sources did not converge to active complete native cut")
	return -1, cm.Status{}
}

func stopWeightedAuthSourceCaptureProcess(t *testing.T, p *authFirstStartServingProcess) {
	t.Helper()
	if p.stopped {
		return
	}
	p.stopped = true
	_ = p.stdin.Close()
	joined := false
	select {
	case <-p.done:
		joined = true
	case <-time.After(12 * time.Second):
		_ = p.cmd.Process.Kill()
		t.Errorf("weighted Auth source required forced termination; log=%s", p.logPath)
		select {
		case <-p.done:
			joined = true
		case <-time.After(5 * time.Second):
			t.Errorf("weighted Auth source Wait did not join; pid=%d", p.cmd.Process.Pid)
		}
	}
	if joined && p.err != nil {
		t.Errorf("weighted Auth source exited unsuccessfully: %v; log=%s", p.err, p.logPath)
	}
	if joined {
		assertAuthFirstStartServingProcessLog(t, p.logPath)
	}
	address := net.JoinHostPort(p.spec.Host, strconv.Itoa(p.spec.Port))
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Errorf("weighted Auth source retained listener %s: %v", address, err)
	} else {
		_ = listener.Close()
	}
}
