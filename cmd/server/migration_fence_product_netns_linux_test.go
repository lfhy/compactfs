//go:build linux

package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

const (
	migrationFenceCLINetNSOptIn = "COMPACTFS_MIGRATION_FENCE_CLI_NETNS"
	migrationFenceCLIWorkRoot   = "CPFS_MIGRATION_FENCE_CLI_NETNS_WORK_ROOT"
	migrationFenceCLIKeep       = "CPFS_MIGRATION_FENCE_CLI_NETNS_KEEP"
	migrationFenceCLIDisk4      = "/srv/compactfs-xfs/disk4"
)

// TestMigrationFenceCLIProductNetNS runs three weighted Meta voters, three RF3
// Data services and a real gateway process on one host. Every migration fence
// operation is a separate invocation of the same product ELF used for those
// services. The test proves the authenticated Meta control path can durably
// fence a live majority, reject file/lease mutations, reject an inexact clear,
// and reactivate the same application cut only after an exact clear.
//
// It is intentionally opt-in and same-host only. veth/netns loss and process
// lifetime do not qualify cross-host networking, physical power loss, external
// operator fencing, or a weighted-to-HashiCorp WAL/native conversion.
func TestMigrationFenceCLIProductNetNS(t *testing.T) {
	if os.Getenv(migrationFenceCLINetNSOptIn) != "1" {
		t.Skip("set COMPACTFS_MIGRATION_FENCE_CLI_NETNS=1 for the product netns migration-fence gate")
	}
	if os.Geteuid() != 0 {
		t.Skip("product migration-fence netns gate requires root")
	}
	binary := os.Getenv("CPFS_PRODUCT_BINARY")
	if binary == "" {
		t.Skip("set CPFS_PRODUCT_BINARY to an already built product compactfs binary")
	}
	binary, err := filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(binary)
	if err != nil {
		t.Fatalf("stat product binary: %v", err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("product binary is not an executable regular file: %s", binary)
	}
	binaryDigest, err := metaRestartFileSHA256(binary)
	if err != nil {
		t.Fatal(err)
	}

	workRoot := os.Getenv(migrationFenceCLIWorkRoot)
	if workRoot == "" {
		workRoot = migrationFenceCLIDisk4
	}
	workRoot, err = filepath.Abs(workRoot)
	if err != nil {
		t.Fatal(err)
	}
	if !migrationFenceCLIUnderDisk4(workRoot) {
		t.Fatalf("migration-fence CLI work root must be inside %s, got %s", migrationFenceCLIDisk4, workRoot)
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-fence-cli-netns-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	testHome := filepath.Join(root, "home")
	if err := os.Mkdir(testHome, 0o700); err != nil {
		t.Fatal(err)
	}
	// Product service sidecars use HOME/.compactfs. Keep gateway peer files
	// inside this run's disk4 root even when the test is launched as root.
	t.Setenv("HOME", testHome)
	keep := os.Getenv(migrationFenceCLIKeep) == "1"
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	t.Logf("migration-fence product CLI artifacts: %s", root)

	// Four namespaces put the product gateway beside the three Meta voters.
	// Data services run on the owned bridge host address, exactly as RF3 peers
	// rather than migration-control participants.
	netns := newProductNetNS(t, 4)
	var processes []*metaRestartProcess
	var commands [][]string
	report := map[string]any{
		"topology":           "one host, four Linux netns/veth members, 3 weighted Meta voters + 3 RF3 Data + 1 product gateway",
		"scope":              "same-host product ELF control-plane lifecycle only",
		"binary":             binary,
		"binary_sha256":      binaryDigest,
		"binary_bytes":       info.Size(),
		"isolated_from_user": true,
		"work_root":          root,
	}
	appendCommand := func(argv []string) {
		commands = append(commands, append([]string(nil), argv...))
	}
	t.Cleanup(func() {
		for i := len(processes) - 1; i >= 0; i-- {
			if processes[i] != nil {
				processes[i].terminate(t)
			}
		}
		netns.close()
		report["success"] = !t.Failed()
		report["commands"] = commands
		report["cleanup_complete"] = true
		if t.Failed() {
			logMetaRestartArtifacts(t, root)
		}
		if data, marshalErr := json.MarshalIndent(report, "", "  "); marshalErr == nil {
			if writeErr := os.WriteFile(filepath.Join(root, "report.json"), append(data, '\n'), 0o600); writeErr != nil {
				t.Errorf("write migration-fence CLI report: %v", writeErr)
			}
		} else {
			t.Errorf("marshal migration-fence CLI report: %v", marshalErr)
		}
		if t.Failed() || keep {
			t.Logf("retained migration-fence product CLI artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove migration-fence product CLI artifacts: %v", err)
		}
	})

	reservePort := func() int {
		t.Helper()
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := listener.Addr().(*net.TCPAddr).Port
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
		return port
	}
	usedPorts := map[int]bool{}
	reserveDistinct := func() int {
		for {
			port := reservePort()
			if !usedPorts[port] {
				usedPorts[port] = true
				return port
			}
		}
	}
	httpPort := reserveDistinct()
	dataPorts := []int{reserveDistinct(), reserveDistinct(), reserveDistinct()}
	gatewayPort := reserveDistinct()
	addresses := make([]string, 3)
	for i := range addresses {
		addresses[i] = netns.address(i, httpPort)
	}
	gatewayAddress := netns.address(3, gatewayPort)
	gatewayURL := "http://" + gatewayAddress
	report["gateway"] = gatewayURL
	report["meta_addresses"] = addresses

	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	gatewayConfig := filepath.Join(root, "gateway.toml")
	if err := os.WriteFile(gatewayConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	credentials := filepath.Join(root, "credentials")
	specs := make([]string, 0, len(addresses))
	for i, address := range addresses {
		specs = append(specs, fmt.Sprintf("meta-%d@http://%s@1@%d", i+1, address, 100-i))
	}
	initResult := runMetaRestartCLI(t, ctx, root, temp, "init", binary,
		"server", "init", "--directory", credentials, "--data-nodes", "3", "--compute-nodes", "0",
		"--meta-server", gatewayURL, "--meta-raft-members", strings.Join(specs, ","))
	appendCommand([]string{binary, "server", "init", "--directory", credentials, "--data-nodes", "3", "--compute-nodes", "0", "--meta-server", gatewayURL, "--meta-raft-members", strings.Join(specs, ",")})
	t.Logf("server init through product gateway address: %s", strings.TrimSpace(string(initResult.stdout)))
	identity, err := cluster.LoadConfig(filepath.Join(credentials, "client.json"))
	if err != nil {
		t.Fatal(err)
	}

	start := func(name string, namespace int, args ...string) *metaRestartProcess {
		t.Helper()
		process := startProductNetNSProcess(t, root, temp, name, binary, args, netns.namespaces[namespace])
		processes = append(processes, process)
		appendCommand(append([]string{"ip", "netns", "exec", netns.namespaces[namespace], binary}, args...))
		return process
	}
	gatewayProcess := start("gateway", 3,
		"gw", "--config", gatewayConfig, "--host", "10.252.0.4", "--port", strconv.Itoa(gatewayPort), "--advertise", gatewayURL)
	waitMetaRestartProcessHealth(t, ctx, gatewayURL, gatewayProcess)

	metaArgs := make([][]string, 3)
	for i := range addresses {
		state := filepath.Join(root, fmt.Sprintf("meta-%d", i+1))
		metaArgs[i] = []string{
			"server", "meta", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, fmt.Sprintf("meta-%d.json", i+1)),
			"--listen", addresses[i], "--advertise", "http://" + addresses[i], "--metadata", filepath.Join(state, "namespace.db"),
			"--cluster-index", filepath.Join(state, "placement.db"), "--authority-directory", filepath.Join(state, "authority"),
			"--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local",
			"--chunk-size", "64KiB", "--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false",
			"--gw", gatewayURL, "--consensus-engine", "weighted-raft",
		}
	}
	metaProcesses := make([]*metaRestartProcess, 3)
	for i := range metaProcesses {
		metaProcesses[i] = start(fmt.Sprintf("meta-%d", i+1), i, metaArgs[i]...)
	}
	dataProcesses := make([]*metaRestartProcess, 3)
	for i := range dataProcesses {
		name := fmt.Sprintf("data-%d", i+1)
		dataProcesses[i] = startMetaRestartProcess(t, root, temp, name, binary, []string{
			"server", "data", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", "10.252.0.254:" + strconv.Itoa(dataPorts[i]), "--advertise", "http://10.252.0.254:" + strconv.Itoa(dataPorts[i]),
			"--directory", filepath.Join(root, name), "--heartbeat", "100ms", "--request-timeout", "30s",
			"--meta-server", "http://" + addresses[0],
		})
		processes = append(processes, dataProcesses[i])
		appendCommand([]string{binary, "server", "data", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", "10.252.0.254:" + strconv.Itoa(dataPorts[i]), "--advertise", "http://10.252.0.254:" + strconv.Itoa(dataPorts[i]),
			"--directory", filepath.Join(root, name), "--heartbeat", "100ms", "--request-timeout", "30s", "--meta-server", "http://" + addresses[0]})
	}
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer clientHTTP.CloseIdleConnections()
	for i := range dataProcesses {
		waitMetaRestartProcessHealth(t, ctx, "http://10.252.0.254:"+strconv.Itoa(dataPorts[i]), dataProcesses[i])
	}
	leader := waitMetaRuntimeLeader(t, ctx, addresses, metaProcesses, clientHTTP)
	report["initial_leader"] = leader.status.NodeID

	adminConfig := filepath.Join(credentials, "admin.json")
	runCLI := func(label string, args ...string) migrationFenceCLIResult {
		t.Helper()
		result := runMigrationFenceProductCLI(t, ctx, root, temp, label, binary, args, migrationFenceCLIEnv(os.Environ(), temp, nil))
		appendCommand(result.command)
		return result
	}
	runResponse := func(label string, args ...string) authority.MigrationAdminResult {
		t.Helper()
		result := runCLI(label, args...)
		if result.err != nil {
			t.Fatalf("%s failed: %v\nstdout:\n%s\nstderr:\n%s", label, result.err, result.stdout, result.stderr)
		}
		var response authority.MigrationAdminResult
		if err := json.Unmarshal(result.stdout, &response); err != nil {
			t.Fatalf("decode %s response %q: %v", label, result.stdout, err)
		}
		return response
	}
	baselineStatus := waitMigrationFenceProductStatus(t, ctx, root, temp, binary, adminConfig, gatewayURL, true)
	report["baseline_cut"] = migrationFenceCutSummary(baselineStatus.Status)

	clientConfig := clusterfs.ClientConfig{Server: leader.endpoint, DataRoute: "direct", HTTPClient: clientHTTP,
		ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey}
	client, err := clusterfs.Dial(ctx, clientConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	baselinePayload := metaRestartPayload("migration-fence-baseline", 8192)
	writeMetaRestartFile(t, ctx, client, "fence-baseline.bin", baselinePayload)
	readMetaRestartFile(t, ctx, client, "fence-baseline.bin", baselinePayload)
	entry, err := client.Lookup(ctx, 1, "fence-baseline.bin")
	if err != nil {
		t.Fatal(err)
	}
	// The baseline write advances namespace/placement/lease domains. Sample the
	// stable cut only after that write and the read-only writerlease probe.
	baselineStatus = waitMigrationFenceProductStatus(t, ctx, root, temp, binary, adminConfig, gatewayURL, true)
	report["baseline_cut"] = migrationFenceCutSummary(baselineStatus.Status)

	var leaseBefore writerlease.ListResult
	leaseDeadline := time.Now().Add(30 * time.Second)
	leasePolls := 0
	for time.Now().Before(leaseDeadline) && ctx.Err() == nil {
		leasePolls++
		leaseListResult := runMigrationFenceProductCLIResult(t, ctx, root, temp, "writerlease-list-before-poll", binary,
			[]string{"server", "writerlease", "list", "--config=", "--cluster-config", adminConfig, "--server", gatewayURL, "--limit", "4096", "--timeout", "45s"},
			migrationFenceCLIEnv(os.Environ(), temp, nil), false)
		if leaseListResult.err != nil {
			t.Fatalf("writerlease list before fence: %v\nstderr:\n%s", leaseListResult.err, leaseListResult.stderr)
		}
		if err := json.Unmarshal(leaseListResult.stdout, &leaseBefore); err != nil {
			t.Fatalf("decode writerlease baseline %q: %v", leaseListResult.stdout, err)
		}
		if leaseBefore.Fence > 0 && len(leaseBefore.Leases) == 0 {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if leaseBefore.Fence == 0 || len(leaseBefore.Leases) != 0 {
		t.Fatalf("writerlease baseline did not become an empty durable view after %d polls: %+v", leasePolls, leaseBefore)
	}
	t.Logf("writerlease baseline detached after %d product CLI polls", leasePolls)
	// Release cleanup can advance writer-lease after the data/namespace write.
	// Require the application cut to remain equal across a short observation
	// window before testing a negative fence that must not change it.
	baselineStatus = waitStableMigrationFenceProductStatus(t, ctx, root, temp, binary, adminConfig, gatewayURL)
	report["baseline_cut"] = migrationFenceCutSummary(baselineStatus.Status)
	report["writerlease_before"] = leaseBefore

	// A syntactically valid fence with a stale application cut must never make
	// it into the durable control marker. Use a standalone response so this
	// exercises the Authority cut gate rather than CLI rollout environment checks.
	wrongSource := migrationFenceCut(baselineStatus.Status)
	wrongSource.Last++
	wrongSource.Committed++
	wrongSource.Applied++
	wrongFence := migrationFenceFixture(strings.Repeat("4", 32), wrongSource)
	wrongFencePath := filepath.Join(root, "wrong-fence.json")
	writeMigrationFenceRequestFile(t, wrongFencePath, wrongFence)
	wrongEvidencePath := filepath.Join(root, "wrong-fence-evidence.json")
	wrongFenceResult := runCLI("fence-wrong-cut", "server", "migration-fence", "fence", "--config=", "--cluster-config", adminConfig,
		"--server", gatewayURL, "--fence-file", wrongFencePath, "--evidence-file", wrongEvidencePath, "--timeout", "45s")
	requireMigrationFenceCLIRejected(t, "wrong source cut", wrongFenceResult)
	if _, err := os.Stat(wrongEvidencePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected fence left evidence at %s: %v", wrongEvidencePath, err)
	}
	afterWrongFence := waitMigrationFenceProductStatus(t, ctx, root, temp, binary, adminConfig, gatewayURL, true)
	requireSameMigrationFenceCut(t, baselineStatus.Status, afterWrongFence.Status)
	if afterWrongFence.Fence != nil {
		t.Fatalf("wrong fence changed durable fence state: %+v", afterWrongFence.Fence)
	}

	baselineStatus = waitMigrationFenceProductStatus(t, ctx, root, temp, binary, adminConfig, gatewayURL, true)
	// Open the handle immediately before fencing so a post-fence write failure
	// cannot be explained by an unrelated five-second/lease lifetime expiry.
	preFencedHandle, err := client.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	fence := migrationFenceFixture(strings.Repeat("1", 32), migrationFenceCut(baselineStatus.Status))
	fencePath := filepath.Join(root, "fence.json")
	writeMigrationFenceRequestFile(t, fencePath, fence)
	evidenceDir := filepath.Join(root, "evidence")
	if err := os.Mkdir(evidenceDir, 0o700); err != nil {
		t.Fatal(err)
	}
	evidencePath := filepath.Join(evidenceDir, "meta-quiesce.json")
	rolloutEnv := map[string]string{
		migrationRolloutPhaseEnv:        clusterruntime.MigrationRolloutPhaseFence,
		migrationRolloutIDEnv:           fence.MigrationID,
		migrationRolloutAuthorityIDEnv:  fence.AuthorityMigrationID,
		migrationRolloutNativeIDEnv:     fence.NativeMigrationID,
		migrationRolloutMetaEvidenceEnv: evidencePath,
	}
	fenceCLIResult := runMigrationFenceProductCLI(t, ctx, root, temp, "fence-authenticated", binary, []string{
		"server", "migration-fence", "fence", "--config=", "--cluster-config", adminConfig,
		"--server", gatewayURL, "--fence-file", fencePath, "--evidence-file", evidencePath, "--timeout", "45s",
	}, migrationFenceCLIEnv(os.Environ(), temp, rolloutEnv))
	appendCommand(fenceCLIResult.command)
	if fenceCLIResult.err != nil {
		t.Fatalf("authenticated fence failed: %v\nstdout:\n%s\nstderr:\n%s", fenceCLIResult.err, fenceCLIResult.stdout, fenceCLIResult.stderr)
	}
	var fenceResponse authority.MigrationAdminResult
	if err := json.Unmarshal(fenceCLIResult.stdout, &fenceResponse); err != nil {
		t.Fatalf("decode fence stdout %q: %v", fenceCLIResult.stdout, err)
	}
	requireMigrationFenceProof(t, fenceResponse, fence, baselineStatus.Status, identity.MetaNodeID)
	evidenceInfo, err := os.Stat(evidencePath)
	if err != nil {
		t.Fatalf("stat authenticated evidence: %v", err)
	}
	if !evidenceInfo.Mode().IsRegular() || evidenceInfo.Mode().Perm() != 0o600 {
		t.Fatalf("authenticated evidence mode=%v size=%d", evidenceInfo.Mode(), evidenceInfo.Size())
	}
	evidenceRaw, err := os.ReadFile(evidencePath)
	if err != nil {
		t.Fatal(err)
	}
	var evidence clusterruntime.MigrationFenceEvidence
	if err := json.Unmarshal(evidenceRaw, &evidence); err != nil {
		t.Fatalf("decode authenticated evidence %q: %v", evidenceRaw, err)
	}
	if evidence.Format != clusterruntime.MigrationFenceEvidenceFormat || evidence.FormatVersion != clusterruntime.MigrationFenceEvidenceVersion ||
		evidence.Kind != clusterruntime.MigrationEvidenceKindMeta || evidence.Phase != clusterruntime.MigrationRolloutPhaseFence ||
		evidence.MigrationID != fence.MigrationID || evidence.AuthorityMigrationID != fence.AuthorityMigrationID ||
		evidence.NativeMigrationID != fence.NativeMigrationID || evidence.Destination != fence.Destination {
		t.Fatalf("unexpected authenticated evidence identity: %+v", evidence)
	}
	if !reflect.DeepEqual(evidence.Response, fenceResponse) {
		t.Fatalf("evidence response differs from stdout:\nfile=%+v\nstdout=%+v", evidence.Response, fenceResponse)
	}
	evidenceDigest, err := metaRestartFileSHA256(evidencePath)
	if err != nil {
		t.Fatal(err)
	}
	report["fence_evidence_path"] = evidencePath
	report["fence_evidence_sha256"] = evidenceDigest
	report["fence_source_cut"] = migrationFenceSourceSummary(fence.Source)

	statusAfterFence := waitMigrationFenceProductStatus(t, ctx, root, temp, binary, adminConfig, gatewayURL, false)
	if statusAfterFence.Fence == nil || *statusAfterFence.Fence != fence {
		t.Fatalf("status did not read back the durable fence: got=%+v want=%+v", statusAfterFence.Fence, fence)
	}
	requireSameMigrationFenceCut(t, baselineStatus.Status, statusAfterFence.Status)
	report["status_after_fence"] = migrationFenceCutSummary(statusAfterFence.Status)

	// Fence is not a replacement for quorum: every voter and Data process stays
	// alive. At least a majority must still answer direct diagnostics while all
	// new authority-backed writes are refused.
	liveVoters := 0
	for i, process := range metaProcesses {
		if process == nil || process.hasExited() {
			t.Fatalf("Meta voter %d exited during fence: %v", i, process.exitError())
		}
		if _, err := readMetaRuntimeStatus(ctx, "http://"+addresses[i], clientHTTP); err == nil {
			liveVoters++
		}
	}
	if liveVoters < 2 {
		t.Fatalf("fenced cluster lost a live majority: live voters=%d", liveVoters)
	}
	for i, process := range dataProcesses {
		if process.hasExited() {
			t.Fatalf("Data process %d exited during fence: %v", i, process.exitError())
		}
	}
	if gatewayProcess.hasExited() {
		t.Fatalf("product gateway exited during fence: %v", gatewayProcess.exitError())
	}
	report["live_voters_during_fence"] = liveVoters

	appendPayload := metaRestartPayload("migration-fence-must-not-commit", 4096)
	n, writeErr := preFencedHandle.WriteAt(ctx, appendPayload, int64(len(baselinePayload)))
	if writeErr == nil || n != 0 {
		_ = preFencedHandle.Close(ctx)
		t.Fatalf("fenced file write committed: n=%d err=%v", n, writeErr)
	}
	_ = preFencedHandle.Close(ctx)
	report["fenced_file_write_error"] = writeErr.Error()
	if rejected, createErr := client.CreateData(ctx, 1, "fence-must-not-create.bin", 0); createErr == nil {
		_ = rejected.Close(ctx)
		t.Fatal("fenced namespace create committed")
	} else {
		report["fenced_create_error"] = createErr.Error()
	}

	leaseFenceResult := runCLI("writerlease-fence-during-fence", "server", "writerlease", "fence", "--config=", "--cluster-config", adminConfig,
		"--server", gatewayURL, "--expected-fence", strconv.FormatUint(leaseBefore.Fence, 10), "--reason", "must be rejected by migration fence", "--timeout", "45s")
	requireMigrationFenceCLIRejected(t, "writerlease mutation", leaseFenceResult)
	report["fenced_writerlease_error"] = strings.TrimSpace(string(leaseFenceResult.stderr))
	cutAfterRejectedMutations := waitMigrationFenceProductStatus(t, ctx, root, temp, binary, adminConfig, gatewayURL, false)
	requireSameMigrationFenceSource(t, fence.Source, cutAfterRejectedMutations.Status)
	if cutAfterRejectedMutations.Fence == nil || *cutAfterRejectedMutations.Fence != fence {
		t.Fatalf("rejected mutations changed durable fence: %+v", cutAfterRejectedMutations.Fence)
	}

	wrongMigrationID := strings.Repeat("2", 32)
	wrongClear := runCLI("clear-wrong-id", "server", "migration-fence", "clear", "--config=", "--cluster-config", adminConfig,
		"--server", gatewayURL, "--migration-id", wrongMigrationID, "--timeout", "45s")
	requireMigrationFenceCLIRejected(t, "wrong migration ID", wrongClear)
	afterWrongClear := waitMigrationFenceProductStatus(t, ctx, root, temp, binary, adminConfig, gatewayURL, false)
	if afterWrongClear.Fence == nil || *afterWrongClear.Fence != fence {
		t.Fatalf("wrong clear changed durable fence: %+v", afterWrongClear.Fence)
	}
	requireSameMigrationFenceSource(t, fence.Source, afterWrongClear.Status)

	clearResult := runResponse("clear-exact", "server", "migration-fence", "clear", "--config=", "--cluster-config", adminConfig,
		"--server", gatewayURL, "--migration-id", fence.MigrationID, "--timeout", "45s")
	if clearResult.Fence != nil {
		t.Fatalf("exact clear returned a durable fence: %+v", clearResult.Fence)
	}
	// The exact clear must observe and release the same durable source cut. Its
	// subsequent activation may legitimately fence/clean native domains, so the
	// live status is checked below instead of requiring that control work to
	// leave the application cut byte-for-byte unchanged.
	requireSameMigrationFenceSource(t, fence.Source, clearResult.Status)
	activeLeader := waitMetaRuntimeLeader(t, ctx, addresses, metaProcesses, clientHTTP)
	postClearStatus := waitMigrationFenceProductStatus(t, ctx, root, temp, binary, adminConfig, gatewayURL, true)
	if postClearStatus.Fence != nil {
		t.Fatalf("exact clear left a durable fence: %+v", postClearStatus.Fence)
	}
	report["post_clear_activation_cut"] = migrationFenceCutSummary(postClearStatus.Status)
	report["post_clear_leader"] = activeLeader.status.NodeID

	// FenceAll during activation advances writerlease generation by design. A
	// fresh client and lease after exact clear must commit while the bytes
	// rejected during the fence remain absent.
	clientConfig.Server = activeLeader.endpoint
	postClearClient, err := clusterfs.Dial(ctx, clientConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = postClearClient.Close() }()
	if _, err := postClearClient.Lookup(ctx, 1, "fence-must-not-create.bin"); err == nil {
		t.Fatal("rejected fenced create became visible after clear")
	}
	readMetaRestartFile(t, ctx, postClearClient, "fence-baseline.bin", baselinePayload)
	postClearPayload := metaRestartPayload("migration-fence-after-exact-clear", 6144)
	writeMetaRestartFile(t, ctx, postClearClient, "fence-after-clear.bin", postClearPayload)
	readMetaRestartFile(t, ctx, postClearClient, "fence-after-clear.bin", postClearPayload)
	postWrite := waitMigrationFenceProductStatus(t, ctx, root, temp, binary, adminConfig, gatewayURL, true)
	if postWrite.Fence != nil || postWrite.Status.Last <= fence.Source.Last || postWrite.Status.HeadHash == fence.Source.HeadHash {
		t.Fatalf("post-clear write did not advance and clear the exact cut: fence=%+v before=%+v after=%+v", postWrite.Fence, fence.Source, postWrite.Status)
	}
	report["post_clear_cut"] = migrationFenceCutSummary(postWrite.Status)

	for i, process := range metaProcesses {
		if process == nil || process.hasExited() {
			t.Fatalf("Meta voter %d exited before successful cleanup: %v", i, process.exitError())
		}
	}
	for i, process := range dataProcesses {
		if process.hasExited() {
			t.Fatalf("Data process %d exited before successful cleanup: %v", i, process.exitError())
		}
	}
	if gatewayProcess.hasExited() {
		t.Fatalf("product gateway exited before successful cleanup: %v", gatewayProcess.exitError())
	}
}

type migrationFenceCLIResult struct {
	command    []string
	stdout     []byte
	stderr     []byte
	exitCode   int
	err        error
	stdoutPath string
	stderrPath string
}

func runMigrationFenceProductCLI(t *testing.T, parent context.Context, root, temp, label, binary string, args, environment []string) migrationFenceCLIResult {
	t.Helper()
	return runMigrationFenceProductCLIResult(t, parent, root, temp, label, binary, args, environment, true)
}

// runMigrationFenceProductCLIResult executes the real product CLI without
// making one artifact and one verbose log line per readiness poll. The stable
// stdout/stderr paths still retain the latest response for diagnosis.
func runMigrationFenceProductCLIResult(t *testing.T, parent context.Context, root, temp, label, binary string, args, environment []string, verbose bool) migrationFenceCLIResult {
	t.Helper()
	stdoutPath := filepath.Join(root, label+".stdout.log")
	stderrPath := filepath.Join(root, label+".stderr.log")
	stdoutFile, err := os.OpenFile(stdoutPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	stderrFile, err := os.OpenFile(stderrPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		_ = stdoutFile.Close()
		t.Fatal(err)
	}
	commandCtx, cancel := context.WithTimeout(parent, 2*time.Minute)
	defer cancel()
	command := exec.CommandContext(commandCtx, binary, args...)
	command.Dir = root
	command.Env = environment
	command.Stdout, command.Stderr = stdoutFile, stderrFile
	runErr := command.Run()
	stdoutClose, stderrClose := stdoutFile.Close(), stderrFile.Close()
	stdout, stdoutReadErr := os.ReadFile(stdoutPath)
	stderr, stderrReadErr := os.ReadFile(stderrPath)
	if err := errors.Join(stdoutClose, stderrClose, stdoutReadErr, stderrReadErr); err != nil {
		t.Fatalf("collect %s product CLI result: %v", label, err)
	}
	exitCode := 0
	if runErr != nil {
		var exitErr *exec.ExitError
		if errors.As(runErr, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			exitCode = -1
		}
	}
	result := migrationFenceCLIResult{command: append([]string{binary}, args...), stdout: stdout, stderr: stderr,
		exitCode: exitCode, err: runErr, stdoutPath: stdoutPath, stderrPath: stderrPath}
	if verbose {
		t.Logf("product CLI %s exit=%d command=%q log=%s", label, exitCode, result.command, stderrPath)
	}
	return result
}

func migrationFenceCLIEnv(base []string, temp string, overrides map[string]string) []string {
	result := make([]string, 0, len(base)+len(overrides)+1)
	for _, value := range metaRestartEnvironment(base, temp) {
		if strings.HasPrefix(value, "CPFS_MIGRATION_") {
			continue
		}
		result = append(result, value)
	}
	keys := make([]string, 0, len(overrides))
	for key := range overrides {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		result = append(result, key+"="+overrides[key])
	}
	return result
}

func waitMigrationFenceProductStatus(t *testing.T, ctx context.Context, root, temp, binary, adminConfig, gatewayURL string, requireActive bool) authority.MigrationAdminResult {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var last string
	for attempt := 0; time.Now().Before(deadline) && ctx.Err() == nil; attempt++ {
		label := "status-poll-" + map[bool]string{true: "active", false: "fenced"}[requireActive]
		result := runMigrationFenceProductCLIResult(t, ctx, root, temp, label, binary, []string{
			"server", "migration-fence", "status", "--config=", "--cluster-config", adminConfig,
			"--server", gatewayURL, "--timeout", "45s",
		}, migrationFenceCLIEnv(os.Environ(), temp, nil), false)
		if result.err == nil {
			var response authority.MigrationAdminResult
			if decodeErr := json.Unmarshal(result.stdout, &response); decodeErr != nil {
				last = fmt.Sprintf("decode: %v output=%q", decodeErr, result.stdout)
			} else if requireActive && (response.Status.Role != authority.Leader || !response.Status.Active || !response.Status.Ready ||
				response.Status.Pending || response.Status.Last != response.Status.Committed || response.Status.Committed != response.Status.Applied) {
				last = fmt.Sprintf("inactive/unstable status: %+v", response.Status)
			} else if !requireActive && response.Fence == nil {
				last = fmt.Sprintf("expected durable fenced status: %+v", response.Status)
			} else {
				return response
			}
		} else {
			last = fmt.Sprintf("exit=%d stderr=%s", result.exitCode, strings.TrimSpace(string(result.stderr)))
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("migration-fence status did not reach active=%t via gateway %s: %s ctx=%v", requireActive, gatewayURL, last, ctx.Err())
	return authority.MigrationAdminResult{}
}

func waitStableMigrationFenceProductStatus(t *testing.T, ctx context.Context, root, temp, binary, adminConfig, gatewayURL string) authority.MigrationAdminResult {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	var previous authority.MigrationAdminResult
	var stableSince time.Time
	for time.Now().Before(deadline) && ctx.Err() == nil {
		current := waitMigrationFenceProductStatus(t, ctx, root, temp, binary, adminConfig, gatewayURL, true)
		if stableSince.IsZero() || !sameMigrationFenceCutObservation(previous.Status, current.Status) {
			previous, stableSince = current, time.Now()
		} else if time.Since(stableSince) >= 300*time.Millisecond {
			return current
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("Authority cut did not remain stable before negative fence: last=%+v ctx=%v", previous.Status, ctx.Err())
	return authority.MigrationAdminResult{}
}

func sameMigrationFenceCutObservation(a, b authority.Status) bool {
	return a.ClusterID == b.ClusterID && a.NodeID == b.NodeID && a.Incarnation == b.Incarnation && a.Epoch == b.Epoch &&
		a.Last == b.Last && a.Committed == b.Committed && a.Applied == b.Applied && a.HeadHash == b.HeadHash &&
		reflect.DeepEqual(a.DomainApplied, b.DomainApplied)
}

func requireMigrationFenceCLIRejected(t *testing.T, action string, result migrationFenceCLIResult) {
	t.Helper()
	if result.err == nil {
		t.Fatalf("%s was accepted\nstdout:\n%s\nstderr:\n%s", action, result.stdout, result.stderr)
	}
	if errors.Is(result.err, context.DeadlineExceeded) || errors.Is(result.err, context.Canceled) {
		t.Fatalf("%s did not reach a product rejection: %v", action, result.err)
	}
	combined := strings.ToLower(string(result.stdout) + "\n" + string(result.stderr))
	matched := false
	for _, token := range []string{"migration", "fence", "not ready", "stable", "differs", "stale"} {
		if strings.Contains(combined, token) {
			matched = true
			break
		}
	}
	if !matched {
		t.Fatalf("%s failed without a migration-fence rejection: %v\nstdout:\n%s\nstderr:\n%s", action, result.err, result.stdout, result.stderr)
	}
}

func migrationFenceFixture(migrationID string, source authority.MigrationCut) authority.MigrationFence {
	return authority.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: migrationID, AuthorityMigrationID: strings.Repeat("2", 32), NativeMigrationID: strings.Repeat("3", 32),
		Destination: authority.MigrationEngine{Engine: authority.EngineWeightedRaft, Version: authority.EngineVersionV1},
		Source:      source,
	}
}

func migrationFenceCut(status authority.Status) authority.MigrationCut {
	return authority.MigrationCut{
		Engine: authority.EngineWeightedRaft, EngineVersion: authority.EngineVersionV1,
		ClusterID: status.ClusterID, NodeID: status.NodeID, Incarnation: status.Incarnation, Epoch: status.Epoch,
		Last: status.Last, Committed: status.Committed, Applied: status.Applied, HeadHash: status.HeadHash,
	}
}

func writeMigrationFenceRequestFile(t *testing.T, path string, fence authority.MigrationFence) {
	t.Helper()
	raw, err := json.Marshal(authority.MigrationFenceRequest{Fence: fence})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(raw, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
}

func requireMigrationFenceProof(t *testing.T, result authority.MigrationAdminResult, fence authority.MigrationFence, before authority.Status, filesNodeID string) {
	t.Helper()
	if result.Fence == nil || *result.Fence != fence {
		t.Fatalf("fence response identity: got=%+v want=%+v", result.Fence, fence)
	}
	if result.ProofVersion != authority.MigrationProofVersion || !result.Quiesced || result.StableCut != fence.Source {
		t.Fatalf("fence response lacks the stable quiesce proof: %+v", result)
	}
	requireSameMigrationFenceCut(t, before, result.AuthorityStatus)
	var proof clusterfs.QuiesceProof
	if err := json.Unmarshal(result.QuiesceEvidence, &proof); err != nil {
		t.Fatalf("decode Files quiesce proof %q: %v", result.QuiesceEvidence, err)
	}
	// The Files service node is the Meta gateway identity ("meta"); the
	// Authority source node identifies the voting member. Both are required,
	// but they are intentionally distinct namespaces.
	if filesNodeID == "" || proof.Version != clusterfs.QuiesceProofVersion ||
		proof.ClusterID != fence.Source.ClusterID || proof.NodeID != filesNodeID || len(proof.Namespaces) == 0 {
		t.Fatalf("unexpected Files quiesce proof: %+v want_node=%q", proof, filesNodeID)
	}
	seenNamespaces := make(map[string]bool, len(proof.Namespaces))
	for _, namespace := range proof.Namespaces {
		if namespace.MutationOps != 0 || namespace.MetadataInstance == "" || seenNamespaces[namespace.NamespaceID] {
			t.Fatalf("quiesce proof has an undrained or duplicate namespace: %+v", namespace)
		}
		seenNamespaces[namespace.NamespaceID] = true
	}
}

func requireSameMigrationFenceCut(t *testing.T, want, got authority.Status) {
	t.Helper()
	if want.ClusterID != got.ClusterID || want.NodeID != got.NodeID || want.Incarnation != got.Incarnation || want.Epoch != got.Epoch ||
		want.Last != got.Last || want.Committed != got.Committed || want.Applied != got.Applied || want.HeadHash != got.HeadHash ||
		!reflect.DeepEqual(want.DomainApplied, got.DomainApplied) {
		t.Fatalf("Authority cut changed:\nwant=%+v\n got=%+v", want, got)
	}
}

func migrationFenceCutSummary(status authority.Status) map[string]any {
	return map[string]any{"cluster_id": status.ClusterID, "node_id": status.NodeID, "incarnation": status.Incarnation,
		"epoch": status.Epoch, "term": status.Term, "last": status.Last, "committed": status.Committed,
		"applied": status.Applied, "head_hash": status.HeadHash, "active": status.Active, "ready": status.Ready,
		"role": status.Role, "domain_applied": status.DomainApplied}
}

func migrationFenceSourceSummary(source authority.MigrationCut) map[string]any {
	return map[string]any{"engine": source.Engine, "engine_version": source.EngineVersion, "cluster_id": source.ClusterID,
		"node_id": source.NodeID, "incarnation": source.Incarnation, "epoch": source.Epoch, "last": source.Last,
		"committed": source.Committed, "applied": source.Applied, "head_hash": source.HeadHash}
}

func requireSameMigrationFenceSource(t *testing.T, want authority.MigrationCut, got authority.Status) {
	t.Helper()
	if want.ClusterID != got.ClusterID || want.NodeID != got.NodeID || want.Incarnation != got.Incarnation || want.Epoch != got.Epoch ||
		want.Last != got.Last || want.Committed != got.Committed || want.Applied != got.Applied || want.HeadHash != got.HeadHash {
		t.Fatalf("Authority cut advanced from fenced source:\nsource=%+v\nstatus=%+v", want, got)
	}
}

func migrationFenceCLIUnderDisk4(path string) bool {
	rel, err := filepath.Rel(migrationFenceCLIDisk4, filepath.Clean(path))
	if err != nil || filepath.IsAbs(rel) {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}
