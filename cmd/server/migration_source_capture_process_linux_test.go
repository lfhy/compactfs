//go:build linux

package server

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
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// Meta source capture uses actual product owners. The image is sensitive and
// stays in a protected artifact; only the product CLI's nonsecret summary is
// accepted on stdout. These are same-host mechanism checks, not an operator
// drain, a complete migration, busy availability or physical qualification.
func metaSourceCaptureRoot(t *testing.T) (string, string) {
	t.Helper()
	base := os.Getenv("COMPACTFS_META_SOURCE_CAPTURE_ROOT")
	if base == "" {
		t.Skip("set COMPACTFS_META_SOURCE_CAPTURE_ROOT to an owned disk2/disk4 directory")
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
	root, err := os.MkdirTemp(base, "meta-source-capture-")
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
	t.Logf("retained actual Meta source capture artifacts: %s", root)
	return root, binary
}

func metaSourceCaptureFileSHA(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func metaSourceCaptureWriteJSON(t *testing.T, path string, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func metaSourceCaptureCLI(t *testing.T, ctx context.Context, root, binary, label string, args ...string) []byte {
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
	metaSourceCaptureWriteJSON(t, filepath.Join(root, label+"-command.json"), map[string]any{"executable": binary, "executable_sha256": metaSourceCaptureFileSHA(t, binary), "argv": command.Args, "pid": pid, "started_at": started.UTC().Format(time.RFC3339Nano), "elapsed_seconds": elapsed, "exit_code": exitCode, "waited": waited, "stdout_path": filepath.Join(root, label+".stdout.json"), "stderr_path": filepath.Join(root, label+".stderr.log"), "stdout_bytes": len(raw), "stdout_sha256": hex.EncodeToString(outSum[:]), "stderr_bytes": len(errRaw), "stderr_sha256": hex.EncodeToString(errSum[:])})
	if err := errors.Join(runErr, closeErr, readErr, stderrReadErr); err != nil {
		t.Fatalf("%s product CLI failed: %v; protected stderr=%s", label, err, filepath.Join(root, label+".stderr.log"))
	}
	return raw
}

func metaSourceCapture(t *testing.T, ctx context.Context, root, binary, adminPath, endpoint, label, fenceID string, cfg cluster.Config) cm.MigrationSourceCapture {
	t.Helper()
	request := cm.MigrationSourceCaptureRequest{Version: cm.MigrationSourceCaptureVersion, AuthorityService: "meta", SourceFenceID: fenceID, Destination: cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1}, CreatedAt: time.Now().UTC().Format(time.RFC3339), MaxImageBytes: cm.SourceCaptureMaxImageBytes}
	requestRaw, err := cm.MarshalMigrationSourceCaptureRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	requestPath, evidencePath := filepath.Join(root, label+"-request.json"), filepath.Join(root, label+"-capture.json")
	if err := os.WriteFile(requestPath, requestRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	summaryRaw := metaSourceCaptureCLI(t, ctx, root, binary, label, "server", "migration-fence", "capture-source", "--config=", "--cluster-config", adminPath, "--service", "meta", "--server", endpoint, "--request-file", requestPath, "--evidence-file", evidencePath, "--timeout", "30s")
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
	if capture.AuthorityService != "meta" || capture.SourceFenceID != fenceID || capture.MaxImageBytes != request.MaxImageBytes || capture.Authority.CreatedAt != request.CreatedAt || capture.Membership.CreatedAt != request.CreatedAt || capture.Authority.Destination != request.Destination {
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
	if len(image.Domains) != 3 || len(image.DomainApplied) != 3 || len(capture.Live.DomainApplied) != 3 || image.Last != capture.Live.Last || image.HeadHash != capture.Live.HeadHash || cm.AuthoritySnapshotImageSHA256(capture.SourceImage) != capture.SourceImageSHA256 {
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
	if json.Unmarshal(summary["sha256"], &gotSHA) != nil || json.Unmarshal(summary["authority_service"], &gotService) != nil || json.Unmarshal(summary["source_image_bytes"], &gotBytes) != nil || gotSHA != capture.SHA256 || gotService != "meta" || gotBytes != len(capture.SourceImage) {
		t.Fatal("source capture nonsecret summary differs from protected artifact")
	}
	return capture
}

func metaSourceCaptureFence(capture cm.MigrationSourceCapture) cm.MigrationFence {
	return cm.MigrationFence{Format: "compactfs-authority-migration-fence", FormatVersion: 1, MigrationID: capture.SourceFenceID, AuthorityMigrationID: capture.Authority.MigrationID, NativeMigrationID: strings.Repeat("b", 32), Destination: capture.Authority.Destination, Source: capture.Authority.Source}
}

func metaSourceCaptureRPC(t *testing.T, ctx context.Context, endpoint string, cfg, admin cluster.Config) *cluster.RPCClient {
	t.Helper()
	rpc, err := cluster.DialRPC(ctx, endpoint+"/v1/control", cluster.RPCClientConfig{ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID, AccessKeyID: admin.AccessKeyID, SecretAccessKey: admin.SecretAccessKey, MaxMessageBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rpc.Close() })
	return rpc
}

// TestMetaMigrationSourceCaptureProcesses uses real three-voter weighted
// MetaServer.Run and three RF3 Data product children. Files.Quiesce/Proof are
// the production adapter, without fake owner evidence or direct Authority open.
func TestMetaMigrationSourceCaptureProcesses(t *testing.T) {
	root, binary := metaSourceCaptureRoot(t)
	startedRollback := os.Getenv("COMPACTFS_META_SOURCE_CAPTURE_STARTED_ROLLBACK") == "1"
	ctx, cancel := context.WithTimeout(t.Context(), 240*time.Second)
	defer cancel()
	ids := []string{"meta-1", "meta-2", "meta-3"}
	listeners := make([]net.Listener, 6)
	addresses := make([]string, 6)
	var members []string
	for i := range listeners {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = listener
		t.Cleanup(func() { _ = listener.Close() })
		addresses[i] = listener.Addr().String()
		if i < len(ids) {
			members = append(members, fmt.Sprintf("%s@http://%s@1@%d", ids[i], addresses[i], 100-i*10))
		}
	}
	roles := filepath.Join(root, "roles")
	metaSourceCaptureCLI(t, ctx, root, binary, "initialize", "server", "init", "--directory", roles, "--data-nodes", "3", "--compute-nodes", "0", "--meta-server", "http://"+addresses[0], "--meta-raft-members", strings.Join(members, ","))
	adminPath := filepath.Join(roles, "admin.json")
	admin, err := cluster.LoadConfig(adminPath)
	if err != nil {
		t.Fatal(err)
	}
	clientIdentity, err := cluster.LoadConfig(filepath.Join(roles, "client.json"))
	if err != nil {
		t.Fatal(err)
	}
	toml := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(toml, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	nodes := make([]*metaFirstStartServingProcess, len(ids))
	data := make([]*metaFirstStartServingProcess, 3)
	var records []map[string]any
	var finalCapture *cm.MigrationSourceCapture
	sourceDirectory := ""
	report := map[string]any{"scope": "same-host actual three-voter weighted Meta + RF3 Data source capture and cut fencing only", "product_binary": binary, "product_binary_sha256": metaSourceCaptureFileSHA(t, binary), "helper_elf": os.Args[0], "helper_elf_sha256": metaSourceCaptureFileSHA(t, os.Args[0]), "busy_availability": "unqualified; serial small owned fixture"}
	t.Cleanup(func() {
		for i := len(data) - 1; i >= 0; i-- {
			if data[i] != nil {
				data[i].stop(t)
			}
		}
		for i := len(nodes) - 1; i >= 0; i-- {
			if nodes[i] != nil {
				nodes[i].stop(t)
			}
		}
		for _, p := range append(append([]*metaFirstStartServingProcess(nil), nodes...), data...) {
			if p == nil {
				continue
			}
			waited := false
			select {
			case <-p.done:
				waited = true
			default:
			}
			// A failure may leave a prefix of records; use the actual child PID.
			for _, record := range records {
				if record["pid"] == p.cmd.Process.Pid {
					record["waited"] = waited
					record["clean_exit"] = waited && p.err == nil
				}
			}
		}
		for _, record := range records {
			addresses := []string{}
			addresses = append(addresses, record["listeners"].([]string)...)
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
		metaSourceCaptureWriteJSON(t, filepath.Join(root, "runtime.json"), report)
	})
	record := func(p *metaFirstStartServingProcess) {
		records = append(records, map[string]any{"role": p.spec.Config.Role, "node_id": p.spec.Label, "pid": p.cmd.Process.Pid, "executable": p.cmd.Path, "argv": p.cmd.Args, "listeners": p.spec.Ports, "log_path": p.logPath})
	}
	for i, id := range ids {
		configPath := filepath.Join(roles, id+".json")
		cfg, err := cluster.LoadConfig(configPath)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Consensus == nil || (cfg.Consensus.Engine != "" && cfg.Consensus.Engine != "weighted-raft") || cfg.Consensus.GroupID == cfg.ClusterID || len(cfg.Consensus.Members) != 3 {
			t.Fatal("actual Meta source must retain distinct product cluster/group and three weighted voters")
		}
		state := filepath.Join(root, id)
		args := []string{"meta", "-c", toml, "--cluster-config", configPath, "--listen", addresses[i], "--advertise", "http://" + addresses[i], "--metadata", filepath.Join(state, "namespace.db"), "--metadata-engine", "bbolt", "--cluster-index", filepath.Join(state, "placement.db"), "--authority-directory", filepath.Join(state, "authority"), "--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local", "--chunk-size", "64KiB", "--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false", "--gw", "http://127.0.0.1:1", "--consensus-engine", "weighted-raft"}
		if err := listeners[i].Close(); err != nil {
			t.Fatal(err)
		}
		nodes[i] = startMetaFirstStartServingProcess(t, root, metaFirstStartServingSpec{Config: cfg, Args: args, Label: id, Advertise: "http://" + addresses[i], Ports: []string{addresses[i]}})
		record(nodes[i])
	}
	for i := range data {
		id := fmt.Sprintf("data-%d", i+1)
		configPath := filepath.Join(roles, id+".json")
		cfg, err := cluster.LoadConfig(configPath)
		if err != nil {
			t.Fatal(err)
		}
		args := []string{"data", "-c", toml, "--cluster-config", configPath, "--listen", addresses[i+3], "--advertise", "http://" + addresses[i+3], "--directory", filepath.Join(root, id), "--heartbeat", "100ms", "--request-timeout", "10s", "--gw", "http://127.0.0.1:1"}
		if err := listeners[i+3].Close(); err != nil {
			t.Fatal(err)
		}
		data[i] = startMetaFirstStartServingProcess(t, root, metaFirstStartServingSpec{Config: cfg, Args: args, Label: id, Advertise: "http://" + addresses[i+3], Ports: []string{addresses[i+3]}})
		record(data[i])
	}
	httpClient := &http.Client{Transport: metaRestartTransport(), Timeout: 500 * time.Millisecond}
	t.Cleanup(httpClient.CloseIdleConnections)
	leader, _ := waitMetaFirstStartServingHealth(t, httpClient, nodes, 1, 0)
	cfg := nodes[leader].spec.Config
	rpc := metaSourceCaptureRPC(t, ctx, nodes[leader].spec.Advertise, cfg, admin)
	writeBusiness := func(name string, payload []byte) {
		t.Helper()
		client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: nodes[leader].spec.Advertise, DataRoute: "direct", HTTPClient: httpClient, ClusterID: clientIdentity.ClusterID, NodeID: clientIdentity.MetaNodeID, AccessKeyID: clientIdentity.AccessKeyID, SecretAccessKey: clientIdentity.SecretAccessKey})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := client.Close(); err != nil {
				t.Errorf("source business client close: %v", err)
			}
		}()
		writeMetaRestartFile(t, ctx, client, name, payload)
		readMetaRestartFile(t, ctx, client, name, payload)
	}
	waitLeases := func() {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) && ctx.Err() == nil {
			var leases writerlease.ListResult
			if err := rpc.Call(ctx, writerlease.MethodList, writerlease.ListRequest{Limit: 4096}, &leases); err != nil {
				t.Fatal(err)
			}
			if leases.Fence > 0 && len(leases.Leases) == 0 {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("source business handles did not finish durable writerlease cleanup")
	}
	writeBusiness("before-source-capture", metaRestartPayload("before-source-capture", 8192))
	waitLeases()
	old := metaSourceCapture(t, ctx, root, binary, adminPath, nodes[leader].spec.Advertise, "old", strings.Repeat("a", 32), cfg)
	var proof clusterfs.QuiesceProof
	if err := json.Unmarshal(old.QuiesceEvidence, &proof); err != nil || proof.Version != clusterfs.QuiesceProofVersion || proof.ClusterID != cfg.ClusterID || proof.NodeID != cfg.MetaNodeID || len(proof.Namespaces) != 1 || proof.Namespaces[0].MetadataInstance == "" || proof.Namespaces[0].MutationOps != 0 {
		t.Fatal("actual Files owner proof does not describe its drained native service")
	}
	// Every file above completed backend Sync, Close and RF3 full readback.
	// The independent capture releases its barrier before this second write.
	writeBusiness("after-source-capture", metaRestartPayload("after-source-capture", 8192))
	waitLeases()
	var status cm.MigrationAdminResult
	if err := rpc.Call(ctx, cm.MethodMigrationStatus, struct{}{}, &status); err != nil || !status.Status.Active || status.Status.Last <= old.Live.Last {
		t.Fatal("actual product business did not advance after source capture")
	}
	after := status.Status
	var rejected cm.MigrationAdminResult
	err = rpc.Call(ctx, cm.MethodMigrationFence, cm.MigrationFenceRequest{Fence: metaSourceCaptureFence(old)}, &rejected)
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeInvalidArgument {
		t.Fatalf("old source cut did not fail exact mismatch: %v", err)
	}
	metaSourceCaptureWriteJSON(t, filepath.Join(root, "old-fence-refusal.json"), map[string]any{"code": rpcErr.Code, "message": rpcErr.Message, "captured_cut": old.Authority.Source, "observed_after_business": after})
	if err := rpc.Call(ctx, cm.MethodMigrationStatus, struct{}{}, &status); err != nil || status.Fence != nil || !status.Status.Active || status.Status.Last != after.Last {
		t.Fatal("old-cut refusal changed real Meta product fence/application state")
	}
	fresh := metaSourceCapture(t, ctx, root, binary, adminPath, nodes[leader].spec.Advertise, "fresh", strings.Repeat("c", 32), cfg)
	if fresh.Authority.Source == old.Authority.Source || bytes.Equal(fresh.SourceImage, old.SourceImage) {
		t.Fatal("fresh source capture did not include real RF3 business mutation")
	}
	stateDir := filepath.Join(root, cfg.ReplicaID)
	writerleasePath := filepath.Join(stateDir, "writerlease.snapshot.json")
	if err := clusterruntime.MaterializeMigrationSnapshotDomain(filepath.Join(root, "fresh-capture.json"), writerlease.Domain, writerleasePath); err != nil {
		t.Fatalf("materialize writerlease snapshot domain from the authenticated capture: %v", err)
	}
	previewDomains := []cm.MigrationNativePreviewDomain{
		{Name: "namespace", SourcePath: filepath.Join(stateDir, "namespace.db"), Target: "namespace.db", Applied: fresh.Live.DomainApplied["namespace"]},
		{Name: "placement", SourcePath: filepath.Join(stateDir, "placement.db"), Target: "placement.db", Applied: fresh.Live.DomainApplied["placement"]},
		{Name: writerlease.Domain, SourcePath: writerleasePath, Target: "writerlease.snapshot.json", Applied: fresh.Live.DomainApplied[writerlease.Domain]},
	}
	preview := cm.MigrationNativePreviewRequest{Source: fresh.Authority.Source, AuthorityDigest: fresh.Authority.SourceDigest, Domains: previewDomains}
	fence := cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: fresh.SourceFenceID, AuthorityMigrationID: fresh.Authority.MigrationID,
		Destination: fresh.Authority.Destination, Source: fresh.Authority.Source,
	}
	var fenced cm.MigrationAdminResult
	if err := rpc.Call(ctx, cm.MethodMigrationFence, cm.MigrationFenceRequest{Fence: fence, NativePreview: &preview}, &fenced); err != nil {
		t.Fatalf("fresh actual Meta source native-preview fence: %v", err)
	}
	if fenced.Fence == nil || fenced.Fence.NativeMigrationID == "" || fenced.NativePreview == nil ||
		fenced.NativePreview.ManifestID != fenced.Fence.NativeMigrationID || !fenced.Quiesced || fenced.ProofVersion != 1 || fenced.StableCut != fresh.Authority.Source {
		t.Fatalf("fresh Meta native-preview fence lost the computed native identity or quiesce acknowledgement: %+v", fenced)
	}
	client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: nodes[leader].spec.Advertise, DataRoute: "direct", HTTPClient: httpClient, ClusterID: clientIdentity.ClusterID, NodeID: clientIdentity.MetaNodeID, AccessKeyID: clientIdentity.AccessKeyID, SecretAccessKey: clientIdentity.SecretAccessKey})
	if err == nil {
		file, createErr := client.CreateData(ctx, 1, "must-remain-fenced", 0)
		if createErr == nil {
			_ = file.Close(ctx)
			t.Error("fenced actual Meta product acknowledged business mutation")
		}
		_ = client.Close()
	}
	for i := len(data) - 1; i >= 0; i-- {
		data[i].stop(t)
	}
	for i := len(nodes) - 1; i >= 0; i-- {
		nodes[i].stop(t)
	}
	stoppedAt, err := time.Parse(time.RFC3339, fresh.Authority.CreatedAt)
	if err != nil {
		t.Fatalf("parse captured Authority created_at for the exact offline plan: %v", err)
	}
	stoppedManifest, err := cm.PlanAuthorityMigrationTo(filepath.Join(stateDir, "authority"), fresh.Authority.Destination.Engine, stoppedAt)
	if err != nil {
		t.Fatalf("publish stopped source Authority migration manifest: %v", err)
	}
	if stoppedManifest.Source != fresh.Authority.Source || stoppedManifest.SourceDigest != fresh.Authority.SourceDigest || stoppedManifest.Destination != fresh.Authority.Destination {
		t.Fatalf("stopped Authority plan drifted from the preview cut: plan=%+v preview=%+v", stoppedManifest, fresh.Authority)
	}
	nativeManifestPath := filepath.Join(root, "native-migration.json")
	nativeSpecs := make([]clusterruntime.NativeMigrationDomainSpec, 0, len(previewDomains))
	for _, domain := range previewDomains {
		nativeSpecs = append(nativeSpecs, clusterruntime.NativeMigrationDomainSpec{Name: domain.Name, SourcePath: domain.SourcePath, Target: domain.Target, Applied: domain.Applied})
	}
	nativeManifest, err := clusterruntime.PlanNativeMigrationFromAuthority(nativeManifestPath, filepath.Join(stateDir, "authority"), fresh.Authority.Destination, nativeSpecs, time.Now().UTC())
	if err != nil {
		t.Fatalf("stopped source native plan after the live preview fence: %v", err)
	}
	wantCut := clusterruntime.NativeMigrationCut{
		ClusterID: fresh.Authority.Source.ClusterID, NodeID: fresh.Authority.Source.NodeID, Incarnation: fresh.Authority.Source.Incarnation,
		Epoch: fresh.Authority.Source.Epoch, Last: fresh.Authority.Source.Last, Committed: fresh.Authority.Source.Committed,
		Applied: fresh.Authority.Source.Applied, HeadHash: fresh.Authority.Source.HeadHash, AuthorityDigest: preview.AuthorityDigest,
	}
	if nativeManifest.MigrationID != fenced.Fence.NativeMigrationID || nativeManifest.Source != wantCut || len(nativeManifest.Domains) != len(previewDomains) {
		t.Fatalf("stopped native plan did not reproduce the fence identity: fence=%s plan=%s", fenced.Fence.NativeMigrationID, nativeManifest.MigrationID)
	}
	membershipPath := filepath.Join(root, "fresh-membership.json")
	if err := cm.PublishWeightedSourceMembershipEvidence(membershipPath, fresh.Authority, fresh.Membership); err != nil {
		t.Fatalf("publish captured source membership: %v", err)
	}
	targetIDs := []string{"target-meta-1", "target-meta-2", "target-meta-3"}
	targetTLS := writeMetaHashiCorpTLS(t, filepath.Join(root, "target-tls"), targetIDs)
	targetMembers := make([]cm.HashiCorpTargetMember, 0, len(targetIDs))
	for _, id := range targetIDs {
		targetMembers = append(targetMembers, cm.HashiCorpTargetMember{
			NodeID: id, Address: backupFreeAddress(t), PeerNodeID: "raft:" + id,
			Incarnation: cfg.Incarnation, Epoch: cfg.AuthEpoch, CertificateFingerprint: targetTLS.pins[id],
		})
	}
	target, err := cm.NewHashiCorpTargetManifest(fresh.Authority, cfg.ClusterID, "meta-source-capture-target", 2, cfg.AuthEpoch, targetMembers, time.Now().UTC())
	if err != nil {
		t.Fatalf("build real target manifest for the captured source: %v", err)
	}
	targetPath := filepath.Join(root, "target-manifest.json")
	if err := cm.PublishHashiCorpTargetManifest(targetPath, target); err != nil {
		t.Fatalf("publish target manifest: %v", err)
	}
	conversionSpec := clusterruntime.AuthorityConversionSpec{
		AuthoritySource: filepath.Join(stateDir, "authority"), SourceCapture: filepath.Join(root, "fresh-capture.json"),
		SourceMembership: membershipPath, NativeManifest: nativeManifestPath, TargetManifest: targetPath,
		ImageDirectory: filepath.Join(root, "conversion-image"), Receipt: filepath.Join(root, "conversion-receipt.json"),
		Now: time.Now().UTC().Truncate(time.Second),
	}
	if err := os.Mkdir(conversionSpec.ImageDirectory, 0o700); err != nil {
		t.Fatalf("create conversion image directory: %v", err)
	}
	conversion, err := clusterruntime.PlanHashiCorpAuthorityConversion(conversionSpec)
	if err != nil {
		t.Fatalf("real captured source to conversion receipt: %v", err)
	}
	if conversion.NativeMigrationID != fenced.Fence.NativeMigrationID || conversion.SourceFenceID != fresh.SourceFenceID ||
		conversion.AuthorityMigrationID != fresh.Authority.MigrationID || conversion.TargetDigest != target.TargetDigest {
		t.Fatalf("conversion receipt did not bind the real source fence/native/target identity: %+v", conversion)
	}
	inspected, err := clusterruntime.VerifyHashiCorpAuthorityConversion(conversionSpec)
	if err != nil || inspected.ReceiptSHA256 != conversion.ReceiptSHA256 || inspected.NativeMigrationID != conversion.NativeMigrationID {
		t.Fatalf("conversion inspect drifted from the real captured source: %+v err=%v", inspected, err)
	}
	targetImage, err := cm.DecodeAuthoritySnapshotImage(fresh.SourceImage)
	if err != nil {
		t.Fatalf("decode captured source image for target start: %v", err)
	}
	targetRoots := map[string]string{}
	targetStates := map[string]string{}
	for _, id := range targetIDs {
		targetRoots[id] = filepath.Join(root, id, "authority")
		targetStates[id] = filepath.Join(targetRoots[id], "hashicorp")
	}
	if err := cm.PrepareHashiCorpAuthorityRootSet(filepath.Join(stateDir, "authority"), target, targetRoots, filepath.Join(root, "target-root-quarantine")); err != nil {
		t.Fatalf("materialize target Authority roots from the captured source: %v", err)
	}
	seedInventory := filepath.Join(root, "seed-inventory.json")
	seed, err := cm.PrepareHashiCorpAuthoritySeed(cm.HashiCorpAuthoritySeedSpec{
		Authority: fresh.Authority, Target: target, SourceDirectory: filepath.Join(stateDir, "authority"),
		SourceFenceID: fresh.SourceFenceID, SourceMembershipPath: membershipPath, ConversionReceiptPath: conversionSpec.Receipt,
		ImageDir: conversionSpec.ImageDirectory, Destinations: targetStates, Quarantine: filepath.Join(root, "target-seed-quarantine"), Inventory: seedInventory,
	})
	if err != nil {
		t.Fatalf("seed real HashiCorp target roots from the captured receipt: %v", err)
	}
	seedSHA, err := cm.HashiCorpAuthoritySeedInventorySHA256(target, seed)
	if err != nil {
		t.Fatal(err)
	}
	conversionReceipt, err := cm.LoadAuthorityConversionReceipt(conversionSpec.Receipt)
	if err != nil {
		t.Fatalf("load the real conversion receipt for target materialization: %v", err)
	}
	holdAt := time.Now().UTC()
	targetSidecars := map[string]cm.HashiCorpFirstStartRestore{}
	for _, id := range targetIDs {
		sidecar, err := cm.BuildHashiCorpFirstStartRestore(fresh.Authority, target, conversionReceipt, seed, id, holdAt)
		if err != nil {
			t.Fatalf("build first-start restore sidecar for %s: %v", id, err)
		}
		if err := cm.PublishHashiCorpFirstStartRestore(cm.HashiCorpFirstStartRestorePath(targetRoots[id]), sidecar); err != nil {
			t.Fatalf("publish first-start restore sidecar for %s: %v", id, err)
		}
		targetSidecars[id] = sidecar
	}
	bundle, err := cm.BuildHashiCorpFirstStartRestoreBundle(fresh.Authority, target, conversionReceipt, seed, targetSidecars, holdAt)
	if err != nil {
		t.Fatalf("build first-start restore bundle: %v", err)
	}
	bundlePath := filepath.Join(root, "restore-bundle.json")
	if err := cm.PublishHashiCorpFirstStartRestoreBundle(bundlePath, bundle); err != nil {
		t.Fatalf("publish first-start restore bundle: %v", err)
	}
	bundleRaw, err := cm.MarshalHashiCorpFirstStartRestoreBundle(bundle)
	if err != nil {
		t.Fatal(err)
	}
	bundleSum := sha256.Sum256(bundleRaw)
	hold, err := cm.BuildHashiCorpFirstStartActivationHoldWithServingHistory(fenced.Fence.MigrationID, fresh.Authority, target, hex.EncodeToString(bundleSum[:]), seedSHA, holdAt, "meta")
	if err != nil {
		t.Fatalf("build target activation hold: %v", err)
	}
	for _, id := range targetIDs {
		if err := cm.PublishHashiCorpFirstStartActivationHold(targetRoots[id], hold); err != nil {
			t.Fatalf("publish target activation hold for %s: %v", id, err)
		}
		if err := cm.PublishHashiCorpFirstStartServingHold(targetRoots[id], id, "meta"); err != nil {
			t.Fatalf("publish target serving hold for %s: %v", id, err)
		}
	}
	targetMetaURLs := make([]string, len(targetIDs))
	targetHTTP := make([]string, len(targetIDs))
	for i := range targetIDs {
		targetHTTP[i] = backupFreeAddress(t)
		targetMetaURLs[i] = "http://" + targetHTTP[i]
	}
	targetDataIDs := []string{"target-data-1", "target-data-2", "target-data-3"}
	targetIdentity := cluster.Config{
		Version: cluster.ProtocolVersion, Role: "meta", ClusterID: cfg.ClusterID, Incarnation: cfg.Incarnation, AuthEpoch: cfg.AuthEpoch,
		NodeID: cfg.MetaNodeID, MetaNodeID: cfg.MetaNodeID, MetaServer: targetMetaURLs[0], MetaServers: targetMetaURLs,
		Namespaces: map[string]string{"": ""}, Identities: map[string]cluster.Identity{}, NodeKeys: map[string]cluster.NodeKeys{}, DataNodeIDs: targetDataIDs,
	}
	targetIdentity.Identities["client"] = cluster.Identity{Principal: "client", Roles: []string{"client"}, SecretAccessKey: strings.Repeat("c", 32)}
	targetIdentity.Identities["admin-ak"] = cluster.Identity{Principal: "operator", Roles: []string{"admin"}, SecretAccessKey: strings.Repeat("a", 32)}
	for i, id := range targetDataIDs {
		targetIdentity.Identities[id] = cluster.Identity{Principal: id, Roles: []string{"node"}, SecretAccessKey: strings.Repeat(fmt.Sprint(i+4), 32)}
		targetIdentity.NodeKeys[id] = cluster.NodeKeys{TokenKey: strings.Repeat(fmt.Sprint(i+1), 32), SecretKey: strings.Repeat(fmt.Sprint(i+4), 32), ReceiptKey: strings.Repeat(fmt.Sprint(i+7), 32)}
	}
	for i, id := range targetIDs {
		targetIdentity.Identities["replica-"+id] = cluster.Identity{Principal: id, Roles: []string{"meta"}, SecretAccessKey: strings.Repeat(fmt.Sprint(i+1), 32)}
	}
	raftMembers := make([]cluster.HashicorpConsensusMember, 0, len(targetMembers))
	consensusMembers := make([]cluster.ConsensusMember, 0, len(targetMembers))
	for i, member := range targetMembers {
		raftMembers = append(raftMembers, cluster.HashicorpConsensusMember{ID: member.NodeID, Address: member.Address})
		consensusMembers = append(consensusMembers, cluster.ConsensusMember{ID: member.NodeID, Endpoint: targetMetaURLs[i], Weight: 1, Priority: 100})
	}
	targetTOML := filepath.Join(root, "target-empty.toml")
	if err := os.WriteFile(targetTOML, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	gatewayURL := "http://" + backupFreeAddress(t)
	targetSpecs := make([]metaFirstStartServingSpec, 0, len(targetIDs))
	targetNodes := make([]*metaFirstStartServingProcess, 0, len(targetIDs))
	for i, id := range targetIDs {
		nativeRoot := filepath.Join(root, id, "native")
		if _, err := clusterruntime.ExecuteNativeMigration(nativeManifestPath, nativeRoot); err != nil {
			t.Fatalf("materialize native target root for %s: %v", id, err)
		}
		metaCfg := targetIdentity
		metaCfg.ReplicaID, metaCfg.ReplicaAccessKeyID = id, "replica-"+id
		metaCfg.ReplicaSecretAccessKey = metaCfg.Identities[metaCfg.ReplicaAccessKeyID].SecretAccessKey
		metaCfg.Consensus = &cluster.ConsensusConfig{Version: 1, GroupID: target.GroupID, Generation: target.Generation, Engine: "hashicorp-raft", Members: consensusMembers,
			Hashicorp: &cluster.HashicorpConsensusConfig{GroupID: target.GroupID, Generation: target.Generation, Bind: targetMembers[i].Address, Advertise: targetMembers[i].Address,
				Members: raftMembers, CAFile: targetTLS.caFile, CertificateFile: targetTLS.certFiles[i], PrivateKeyFile: targetTLS.keyFiles[i], ServerName: "127.0.0.1", PeerCertificates: targetTLS.pins}}
		configPath := filepath.Join(root, id+".json")
		raw, err := json.Marshal(metaCfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(configPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		args := []string{"meta", "-c", targetTOML, "--cluster-config", configPath, "--listen", targetHTTP[i], "--advertise", targetMetaURLs[i],
			"--metadata", filepath.Join(nativeRoot, "namespace.db"), "--metadata-engine", "bbolt", "--cluster-index", filepath.Join(nativeRoot, "placement.db"),
			"--authority-directory", targetRoots[id], "--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local",
			"--chunk-size", "64KiB", "--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false", "--gw", gatewayURL}
		if startedRollback {
			args = append(args, "--audit-log", filepath.Join(root, id+".audit.jsonl"))
		}
		spec := metaFirstStartServingSpec{Config: metaCfg, Args: args, Label: id, Advertise: targetMetaURLs[i], Ports: []string{targetHTTP[i], targetMembers[i].Address},
			TargetStop: startedRollback, AuthorityDirectory: targetRoots[id]}
		targetSpecs = append(targetSpecs, spec)
		targetNodes = append(targetNodes, startMetaFirstStartServingRuntimeProcess(t, root, spec))
	}
	targetClient := &http.Client{Transport: metaRestartTransport(), Timeout: 500 * time.Millisecond}
	t.Cleanup(targetClient.CloseIdleConnections)
	targetLeader, targetStatus := waitMetaFirstStartServingLeader(t, targetClient, targetNodes, targetImage.Last, false, 0)
	if targetLeader < 0 || targetLeader >= len(targetNodes) {
		t.Fatal("real target HashiCorp cluster did not elect a leader from the captured receipt")
	}
	assertMetaFirstStartServingHeld(t, targetClient, targetNodes, targetLeader, targetIdentity)
	targetDataNodes := make([]*metaFirstStartServingProcess, len(targetDataIDs))
	targetDataSpecs := make([]metaFirstStartServingSpec, len(targetDataIDs))
	for i, id := range targetDataIDs {
		keys := targetIdentity.NodeKeys[id]
		dataCfg := cluster.Config{Version: cluster.ProtocolVersion, Role: "data", ClusterID: targetIdentity.ClusterID, Incarnation: targetIdentity.Incarnation, AuthEpoch: targetIdentity.AuthEpoch,
			NodeID: id, MetaNodeID: targetIdentity.MetaNodeID, MetaServer: targetMetaURLs[0], MetaServers: targetMetaURLs,
			AccessKeyID: id, SecretAccessKey: targetIdentity.Identities[id].SecretAccessKey, OwnKeys: &keys}
		configPath := filepath.Join(root, id+".json")
		raw, err := json.Marshal(dataCfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(configPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		address := backupFreeAddress(t)
		args := []string{"data", "-c", targetTOML, "--cluster-config", configPath, "--listen", address, "--advertise", "http://" + address,
			"--directory", filepath.Join(root, id), "--heartbeat", "40ms", "--request-timeout", "10s", "--gw", gatewayURL}
		spec := metaFirstStartServingSpec{Config: dataCfg, Args: args, Label: id, Advertise: "http://" + address, Ports: []string{address}}
		targetDataSpecs[i] = spec
		targetDataNodes[i] = startMetaFirstStartServingRuntimeProcess(t, root, spec)
	}
	holdSHA, err := cm.HashiCorpFirstStartActivationHoldSHA256(hold)
	if err != nil {
		t.Fatal(err)
	}
	report["target_leader"], report["target_leader_node"], report["target_leader_term"], report["target_held"] = targetLeader, targetIDs[targetLeader], targetStatus.Term, true
	_ = metaFirstStartPrepareActivationTransition(t, root, fresh.Authority, target, targetIDs, targetRoots, targetStates, conversionSpec.Receipt, conversionSpec.ImageDirectory, hold)
	targetLeader, targetActive := waitMetaFirstStartServingLeader(t, targetClient, targetNodes, targetImage.Last, true, 0)
	if complete, err := cm.HashiCorpFirstStartActivationCompleted(targetRoots[targetIDs[targetLeader]]); err != nil || !complete {
		t.Fatalf("real captured target has no durable activation Complete: %t %v", complete, err)
	}
	assertMetaFirstStartServingHeld(t, targetClient, targetNodes, targetLeader, targetIdentity)
	report["target_activation_completed"] = true
	report["target_active"], report["target_ready"], report["target_leader_after_activation"] = targetActive.Active, targetActive.Ready, targetIDs[targetLeader]
	report["target_leader_term_after_activation"] = targetActive.Term
	report["target_roots"], report["target_seed_inventory"] = targetRoots, seedInventory
	report["target_restore_bundle"], report["target_activation_hold_sha256"] = bundlePath, holdSHA
	report["target_native_roots_materialized"] = len(targetIDs)
	sourceImagePath := filepath.Join(root, "captured-source-image.bin")
	if err := os.WriteFile(sourceImagePath, fresh.SourceImage, 0o600); err != nil {
		t.Fatal(err)
	}
	// The target Data heartbeat is a real leader barrier every 40ms, so the
	// live log can never hold last==commit==applied long enough for a whole
	// member capture. Quiesce ONLY this fixture's owned Data children, then
	// read the leader cut from the resulting stable window. This is a local
	// capture quiescence, not a product drain or busy-cluster qualification.
	resumeTargetData := pauseMetaMemberCaptureData(t, targetDataNodes)
	targetLeader, targetActive = waitMetaFirstStartServingLeader(t, targetClient, targetNodes, targetImage.Last, true, 0)
	// SIGSTOP freezes the Data children, but a few heartbeat requests already
	// queued at the leader are still ordered and applied afterwards. Wait for
	// that bounded in-flight burst to drain before fixing the capture cut.
	stableSince, stableDeadline := time.Now(), time.Now().Add(15*time.Second)
	stableLast := uint64(0)
	var quiesced cm.Status
	var statusErr error
	for {
		quiesced, statusErr = metaFirstStartServingStatus(targetClient, targetSpecs[targetLeader].Advertise)
		if statusErr == nil && quiesced.Last != 0 && quiesced.Last == quiesced.Committed && quiesced.Committed == quiesced.Applied {
			if quiesced.Last != stableLast {
				stableLast, stableSince = quiesced.Last, time.Now()
			}
			if time.Since(stableSince) >= 250*time.Millisecond {
				targetActive = quiesced
				break
			}
		} else {
			stableSince = time.Now()
		}
		if time.Now().After(stableDeadline) {
			t.Fatalf("owned target Data did not quiesce to a stable Raft frontier: %+v %v", quiesced, statusErr)
		}
		time.Sleep(20 * time.Millisecond)
	}
	report["target_capture_quiesced_leader"], report["target_capture_quiesced_term"] = targetIDs[targetLeader], targetActive.Term
	captureRequest := cm.ProductInitializationCaptureRequest{Version: cm.ProductInitializationCaptureVersion, AuthorityService: "meta", RolloutMigrationID: fenced.Fence.MigrationID, TargetDigest: target.TargetDigest,
		ReceiptSHA256: conversion.ReceiptSHA256, ActivationHoldSHA256: holdSHA, SourceImageSHA256: cm.AuthoritySnapshotImageSHA256(fresh.SourceImage), SourceImage: fresh.SourceImage,
		Limits: raftstore.ObservationLimits{Records: raftstore.MaxObservationRecords, Bytes: raftstore.MaxObservationBytes}}
	expectedCut := cm.HashiCorpApplicationCut{Version: targetActive.Version, ClusterID: targetActive.ClusterID, NodeID: targetActive.NodeID, PeerNodeID: targetActive.PeerNodeID, Incarnation: targetActive.Incarnation,
		Epoch: targetActive.Epoch, Last: targetActive.Last, Committed: targetActive.Committed, Applied: targetActive.Applied, HeadHash: targetActive.HeadHash, DomainApplied: targetActive.DomainApplied}
	metaFirstStartCollectWholeInitializationTransition(t, root, targetIDs, targetRoots, targetStates, targetSpecs, targetLeader, captureRequest, expectedCut)
	resumeTargetData()
	proofPath := filepath.Join(root, "whole-initialization-transition-proof.json")
	proofRaw, err := os.ReadFile(proofPath)
	if err != nil {
		t.Fatal(err)
	}
	planPath := filepath.Join(root, "serving-release-plan.json")
	authorizedAt := time.Now().UTC()
	plan, err := cm.PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition(t.Context(), planPath, targetRoots, "meta", targetRoots[targetIDs[targetLeader]], proofRaw, authorizedAt)
	if err != nil {
		t.Fatalf("prepare real whole-transition serving release: %v", err)
	}
	releaseResult, err := cm.ResumeHashiCorpFirstStartServingRelease(t.Context(), planPath, targetRoots)
	if err != nil || !releaseResult.Complete {
		t.Fatalf("resume real whole-transition serving release: %+v %v", releaseResult, err)
	}
	servedLeader, servedStatus := waitMetaFirstStartServingHealth(t, targetClient, targetNodes, targetActive.Last, 0)
	served, err := clusterfs.Dial(t.Context(), clusterfs.ClientConfig{Server: targetMetaURLs[servedLeader], DataRoute: "direct", HTTPClient: targetClient,
		ClusterID: targetIdentity.ClusterID, NodeID: targetIdentity.MetaNodeID, AccessKeyID: "client", SecretAccessKey: targetIdentity.Identities["client"].SecretAccessKey})
	if err != nil {
		t.Fatalf("dial served actual target: %v", err)
	}
	t.Cleanup(func() { _ = served.Close() })
	preCut, err := served.Lookup(t.Context(), 1, "before-source-capture")
	if err != nil || preCut.Size != 8192 {
		t.Fatalf("served target lost the migrated pre-cut namespace entry: %+v %v", preCut, err)
	}
	postCut := metaRestartPayload("post-cut target write", 4096)
	writeMetaRestartFile(t, t.Context(), served, "after-cut-target.bin", postCut)
	readMetaRestartFile(t, t.Context(), served, "after-cut-target.bin", postCut)
	proofSum := sha256.Sum256(proofRaw)
	report["target_serving"] = true
	report["target_served_leader_node"], report["target_served_leader_term"] = targetIDs[servedLeader], servedStatus.Term
	report["target_serving_release_plan_sha256"], report["target_serving_proof_sha256"] = plan.SHA256, hex.EncodeToString(proofSum[:])
	report["target_pre_cut_entry"], report["target_pre_cut_size"] = preCut.Inode, preCut.Size
	report["target_post_cut_write"] = true
	// Real serving-leader SIGKILL over the same target. A published-but-
	// uncommitted writer session stays on the old leader; the replacement must
	// fence it before expiry, reject its handle/lease, and keep both the
	// migrated pre-cut entry and the post-cut file readable after restart.
	pausedCreds := filepath.Join(root, "paused-writer-creds")
	if err := os.MkdirAll(pausedCreds, 0o700); err != nil {
		t.Fatal(err)
	}
	writeCredential := func(name string, config cluster.Config) {
		raw, err := json.Marshal(config)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(pausedCreds, name+".json"), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	clientCredential := cluster.Config{Version: cluster.ProtocolVersion, Role: "client", ClusterID: targetIdentity.ClusterID, Incarnation: targetIdentity.Incarnation,
		AuthEpoch: targetIdentity.AuthEpoch, MetaNodeID: targetIdentity.MetaNodeID, MetaServer: targetMetaURLs[0], MetaServers: targetMetaURLs,
		Namespaces: map[string]string{"": ""}, AccessKeyID: "client", SecretAccessKey: targetIdentity.Identities["client"].SecretAccessKey}
	adminCredential := clientCredential
	adminCredential.Role, adminCredential.AccessKeyID = "admin", "admin-ak"
	adminCredential.SecretAccessKey = targetIdentity.Identities["admin-ak"].SecretAccessKey
	writeCredential("client", clientCredential)
	writeCredential("admin", adminCredential)
	writeCredential("meta-1", targetSpecs[servedLeader].Config)
	pausedWriter := prepareNamedHashiCorpPausedWriter(t, t.Context(), targetMetaURLs[servedLeader], pausedCreds, root, targetClient, "before-kill-target.bin", "serving-kill")
	preKillStatus, err := metaFirstStartServingStatus(targetClient, targetMetaURLs[servedLeader])
	if err != nil {
		t.Fatalf("pre-kill served leader status: %v", err)
	}
	killedLeader := servedLeader
	killMetaFirstStartServingProcess(t, targetNodes[killedLeader])
	servedReplacement, replacementStatus := waitMetaFirstStartServingHealth(t, targetClient, targetNodes, preKillStatus.Last, servedStatus.Term)
	if servedReplacement == killedLeader {
		t.Fatal("SIGKILLed Meta still reports itself as serving leader")
	}
	pausedWriter.assertOldSessionFenced(t, t.Context(), targetMetaURLs[servedReplacement])
	pausedWriter.assertReplacement(t, t.Context(), targetMetaURLs[servedReplacement])
	targetNodes[killedLeader] = startMetaFirstStartServingRuntimeProcess(t, root, targetSpecs[killedLeader])
	recoveredLeader, recoveredStatus := waitMetaFirstStartServingHealth(t, targetClient, targetNodes, replacementStatus.Last, servedStatus.Term)
	recovered, err := clusterfs.Dial(t.Context(), clusterfs.ClientConfig{Server: targetMetaURLs[recoveredLeader], DataRoute: "direct", HTTPClient: targetClient,
		ClusterID: targetIdentity.ClusterID, NodeID: targetIdentity.MetaNodeID, AccessKeyID: "client", SecretAccessKey: targetIdentity.Identities["client"].SecretAccessKey})
	if err != nil {
		t.Fatalf("dial recovered actual target: %v", err)
	}
	t.Cleanup(func() { _ = recovered.Close() })
	recoveredPreCut, err := recovered.Lookup(t.Context(), 1, "before-source-capture")
	if err != nil || recoveredPreCut.Inode != preCut.Inode || recoveredPreCut.Size != 8192 {
		t.Fatalf("recovered target changed the migrated pre-cut entry: %+v %v", recoveredPreCut, err)
	}
	readMetaRestartFile(t, t.Context(), recovered, "after-cut-target.bin", postCut)
	readMetaRestartFile(t, t.Context(), recovered, "before-kill-target.bin", metaRestartPayload("netns-replacement-committed", 4096))
	report["target_sigkill_old_leader_node"], report["target_sigkill_old_term"] = targetIDs[killedLeader], servedStatus.Term
	report["target_sigkill_replacement_node"], report["target_sigkill_replacement_term"] = targetIDs[servedReplacement], replacementStatus.Term
	report["target_sigkill_restarted_recovered_node"], report["target_sigkill_recovered_term"] = targetIDs[recoveredLeader], recoveredStatus.Term
	report["target_sigkill_old_writer_rejected"], report["target_sigkill_readback"] = true, true
	metaSourceCaptureWriteJSON(t, filepath.Join(root, "fresh-fence-rpc-result.json"), fenced)
	finalCapture = &fresh
	sourceDirectory = filepath.Join(root, cfg.ReplicaID, "authority")
	metaSourceCaptureWriteJSON(t, filepath.Join(root, "fresh-authority.json"), fresh.Authority)
	report["source_authority_directory"] = sourceDirectory
	report["fresh_authority_manifest_path"] = filepath.Join(root, "fresh-authority.json")
	report["fresh_membership_path"] = membershipPath
	report["target_manifest_path"], report["target_digest"] = targetPath, target.TargetDigest
	report["conversion_receipt_path"], report["conversion_receipt_sha256"] = conversionSpec.Receipt, conversion.ReceiptSHA256
	report["conversion_receipt_bound_real_capture"] = true
	report["cluster_id"], report["raft_group_id"] = cfg.ClusterID, cfg.Consensus.GroupID
	report["old_capture_sha256"], report["fresh_capture_sha256"] = old.SHA256, fresh.SHA256
	report["old_cut_rejected"], report["business_after_capture"], report["fresh_fence_installed"] = true, true, true
	report["native_preview_fence_id"] = fenced.Fence.NativeMigrationID
	report["native_preview_manifest_sha256"] = fenced.NativePreview.ManifestSHA256
	report["native_plan_reproduced_fence_identity"] = true
	report["native_plan_path"] = nativeManifestPath
	if startedRollback {
		productBinary := os.Getenv("CPFS_META_ROLLOUT_PRODUCT_BINARY")
		if productBinary == "" {
			t.Fatal("COMPACTFS_META_SOURCE_CAPTURE_STARTED_ROLLBACK=1 requires CPFS_META_ROLLOUT_PRODUCT_BINARY")
		}
		rollout := newMetaMigratedStartedRollbackRollout(t, root, sourceDirectory, nativeManifestPath,
			conversionSpec.ImageDirectory, membershipPath, conversionSpec.Receipt, fresh.Authority, target, targetRoots, targetStates, nil, targetIdentity)
		writeMetaMigratedStartedRollbackState(t, rollout, target, *fenced.Fence)
		endpoints := make(map[string]string, len(targetIDs))
		for i, id := range targetIDs {
			endpoints[id] = targetMetaURLs[i]
		}
		runMetaStartedRollbackOperatorSnapshot(t, root, targetClient, targetNodes, targetSpecs, rollout)
		runMetaStartedRollbackPrepareOwnerProduct(t, targetClient, root, rollout,
			targetIDs[recoveredLeader], targetMetaURLs[recoveredLeader], targetIdentity, target, endpoints)
		report["started_rollback_prepare"] = true
		if metaStartedRollbackFullEnabled() {
			runMetaStartedRollbackFullLifecycle(t, root, rollout, targetNodes, targetDataNodes, targetSpecs, targetDataSpecs,
				targetIDs, targetRoots, targetStates, target, targetIdentity, targetIDs[recoveredLeader], targetMetaURLs[recoveredLeader], targetClient,
				[]metaPostClosedRead{
					{Name: "after-cut-target.bin", Payload: metaRestartPayload("post-cut target write", 4096)},
					{Name: "before-kill-target.bin", Payload: metaRestartPayload("netns-replacement-committed", 4096)},
				}, true)
			report["started_rollback_full"] = true
			report["started_rollback_audit_events"] = assertMetaSourceCaptureStartedRollbackAudit(t, root, targetIDs)
		}
	}
}

// assertMetaSourceCaptureStartedRollbackAudit proves the same product
// processes that executed the migrated target also durably audited the target
// stop and exact operation End. It does not turn the local append-only files
// into remote/non-repudiable audit evidence.
func assertMetaSourceCaptureStartedRollbackAudit(t *testing.T, root string, ids []string) int {
	t.Helper()
	total, stops, ends := 0, 0, 0
	for _, id := range ids {
		path := filepath.Join(root, id+".audit.jsonl")
		for _, event := range readMetaAuditEvents(t, path) {
			total++
			if event.Phase != "end" || event.Outcome != "ok" {
				continue
			}
			switch event.Method {
			case cm.MethodHashiCorpTargetStop:
				stops++
			case cm.MethodMigrationOperationEnd:
				ends++
			}
		}
	}
	if stops == 0 || ends == 0 {
		t.Fatalf("started-rollback audit missing successful stop/end: events=%d stops=%d ends=%d", total, stops, ends)
	}
	return total
}
