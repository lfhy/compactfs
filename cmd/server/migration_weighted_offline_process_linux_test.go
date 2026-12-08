//go:build linux

package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// TestMetaWeightedOfflineMigrationPrepareRollbackProcess drives the real
// product ELF as a three-Meta/three-RF3-Data weighted cluster, stops every
// process as an operator drain, then runs the offline authority staging and
// rollback commands once per member. It does not start a HashiCorp target.
//
// This is same-host loopback evidence. The per-member migration plan is
// produced by the same exported planner the rollout coordinator calls; only
// the prepare and rollback executors run through the product CLI. Cross-host,
// power loss and a full serving conversion remain OPEN.
func TestMetaWeightedOfflineMigrationPrepareRollbackProcess(t *testing.T) {
	if os.Getenv("COMPACTFS_WEIGHTED_OFFLINE_MIGRATION") != "1" {
		t.Skip("set COMPACTFS_WEIGHTED_OFFLINE_MIGRATION=1 for the real weighted offline migration gate")
	}
	binary := os.Getenv("CPFS_META_RESTART_BINARY")
	if binary == "" {
		t.Skip("set CPFS_META_RESTART_BINARY to an already built product compactfs binary")
	}
	var err error
	binary, err = filepath.Abs(binary)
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

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	workRoot := os.Getenv("COMPACTFS_WEIGHTED_OFFLINE_MIGRATION_WORK_ROOT")
	if workRoot == "" {
		workRoot = "/srv/compactfs-xfs/disk4"
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	resolvedWorkRoot, err := filepath.EvalSymlinks(workRoot)
	ownedRoot := workRoot == "/srv/compactfs-xfs/disk2" || workRoot == "/srv/compactfs-xfs/disk4" ||
		strings.HasPrefix(workRoot, "/srv/compactfs-xfs/disk2/") || strings.HasPrefix(workRoot, "/srv/compactfs-xfs/disk4/")
	if err != nil || resolvedWorkRoot != workRoot || !ownedRoot {
		t.Fatalf("work root must be a symlink-free disk2/disk4 descendant: %s %v", workRoot, err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-weighted-offline-migration-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("COMPACTFS_WEIGHTED_OFFLINE_MIGRATION_KEEP") == "1"
	var processes []*metaRestartProcess
	t.Cleanup(func() {
		for i := len(processes) - 1; i >= 0; i-- {
			if processes[i] != nil {
				processes[i].terminate(t)
			}
		}
		if t.Failed() || keep {
			t.Logf("retained weighted offline migration artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove offline migration artifacts: %v", err)
		}
	})

	reserve := func() string {
		t.Helper()
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		address := listener.Addr().String()
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
		return address
	}
	metaAddresses := []string{reserve(), reserve(), reserve()}
	dataAddresses := []string{reserve(), reserve(), reserve()}
	gatewayURL := "http://" + reserve()

	credentials := filepath.Join(root, "credentials")
	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	specs := make([]string, 0, len(metaAddresses))
	for i, address := range metaAddresses {
		specs = append(specs, fmt.Sprintf("meta-%d@http://%s@1@%d", i+1, address, 100-i))
	}
	initResult := runMetaRestartCLI(t, ctx, root, temp, "init", binary,
		"server", "init", "--directory", credentials, "--data-nodes", "3", "--compute-nodes", "0",
		"--meta-server", "http://"+metaAddresses[0], "--meta-raft-members", strings.Join(specs, ","))
	t.Logf("weighted server init: %s", strings.TrimSpace(string(initResult.stdout)))

	metaArgs := make([][]string, len(metaAddresses))
	for i := range metaAddresses {
		state := filepath.Join(root, fmt.Sprintf("meta-%d", i+1))
		metaArgs[i] = []string{
			"server", "meta", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, fmt.Sprintf("meta-%d.json", i+1)),
			"--listen", metaAddresses[i], "--advertise", "http://" + metaAddresses[i], "--metadata", filepath.Join(state, "namespace.db"),
			"--cluster-index", filepath.Join(state, "placement.db"), "--authority-directory", filepath.Join(state, "authority"),
			"--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local",
			"--chunk-size", "64KiB", "--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false",
			"--gw", gatewayURL, "--consensus-engine", "weighted-raft",
		}
	}
	start := func(name string, args []string) *metaRestartProcess {
		t.Helper()
		p := startMetaRestartProcess(t, root, temp, name, binary, args)
		processes = append(processes, p)
		return p
	}
	metaProcesses := make([]*metaRestartProcess, len(metaAddresses))
	for i := range metaAddresses {
		metaProcesses[i] = start(fmt.Sprintf("meta-%d", i+1), metaArgs[i])
	}
	dataArgs := make([][]string, len(dataAddresses))
	for i := range dataAddresses {
		name := fmt.Sprintf("data-%d", i+1)
		dataArgs[i] = []string{
			"server", "data", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", dataAddresses[i], "--advertise", "http://" + dataAddresses[i], "--directory", filepath.Join(root, name),
			"--heartbeat", "100ms", "--request-timeout", "30s", "--meta-server", "http://" + metaAddresses[0],
		}
		start(name, dataArgs[i])
	}
	dataProcesses := processes[len(metaProcesses):]
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer clientHTTP.CloseIdleConnections()
	for i := range dataProcesses {
		waitMetaRestartProcessHealth(t, ctx, "http://"+dataAddresses[i], dataProcesses[i])
	}
	leader := waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	identity, err := cluster.LoadConfig(filepath.Join(credentials, "client.json"))
	if err != nil {
		t.Fatal(err)
	}
	dial := func(address string) *clusterfs.Client {
		t.Helper()
		dialCtx, stop := context.WithTimeout(ctx, 10*time.Second)
		defer stop()
		client, err := clusterfs.Dial(dialCtx, clusterfs.ClientConfig{
			Server: "http://" + address, DataRoute: "direct", HTTPClient: clientHTTP,
			ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID,
			AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey,
		})
		if err != nil {
			t.Fatalf("dial weighted leader %s: %v", address, err)
		}
		return client
	}
	client := dial(metaAddresses[leader.index])
	payload := metaRestartPayload("weighted-offline-migration", 4096)
	writeMetaRestartFile(t, ctx, client, "pre-cut.bin", payload)
	readMetaRestartFile(t, ctx, client, "pre-cut.bin", payload)
	before, err := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[leader.index], clientHTTP)
	if err != nil {
		t.Fatalf("read weighted status before drain: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("close pre-cut client: %v", err)
	}
	if !before.Active || before.Last == 0 {
		t.Fatalf("weighted cluster was not serving a committed cut: %+v", before)
	}

	// Operator drain: stop every Data, then every Meta, through the same
	// SIGTERM path the product uses. No process survives into the offline
	// staging step.
	for i := len(dataProcesses) - 1; i >= 0; i-- {
		dataProcesses[i].terminate(t)
	}
	for i := len(metaProcesses) - 1; i >= 0; i-- {
		metaProcesses[i].terminate(t)
	}
	for _, address := range append(append([]string{}, dataAddresses...), metaAddresses...) {
		waitMetaRestartPortFree(t, address, 10*time.Second)
	}

	sourceDatabases := make(map[string][32]byte)
	members := make([]string, 0, len(metaAddresses))
	for i := range metaAddresses {
		member := fmt.Sprintf("meta-%d", i+1)
		members = append(members, member)
		source := filepath.Join(root, member, "authority")
		digest, err := fileSHA256(filepath.Join(source, "authority.db"))
		if err != nil {
			t.Fatalf("hash stopped source %s: %v", member, err)
		}
		sourceDatabases[member] = digest
		if _, err := clusterauthority.PlanAuthorityMigrationTo(source, clusterauthority.EngineHashiCorpRaft, time.Now().UTC()); err != nil {
			t.Fatalf("plan %s migration: %v", member, err)
		}
	}

	type preparedMember struct {
		destination, quarantine string
		manifestSHA             string
		migrationID             string
	}
	prepared := make(map[string]preparedMember, len(members))
	for _, member := range members {
		source := filepath.Join(root, member, "authority")
		parent := filepath.Join(root, "prepared", member)
		if err := os.MkdirAll(parent, 0o700); err != nil {
			t.Fatal(err)
		}
		destination := filepath.Join(parent, "authority")
		result := runMetaRestartCLI(t, ctx, root, temp, "prepare-"+member, binary,
			"server", "migration-authority", "prepare", "-c", emptyConfig,
			"--source", source, "--destination", destination,
			"--destination-engine", string(clusterauthority.EngineHashiCorpRaft), "--destination-version", "1")
		var staged migrationAuthorityResult
		if err := json.Unmarshal(bytes.TrimSpace(result.stdout), &staged); err != nil {
			t.Fatalf("decode %s prepare result %q: %v", member, result.stdout, err)
		}
		if staged.Action != "prepare" || staged.Mode != "authority-directory-staging" || staged.WALConverted ||
			staged.Manifest.Destination.Engine != clusterauthority.EngineHashiCorpRaft || staged.Manifest.Destination.Version != clusterauthority.EngineVersionV1 ||
			staged.MigrationID == "" || staged.MigrationID != staged.Manifest.MigrationID {
			t.Fatalf("unexpected %s prepare result: %+v", member, staged)
		}
		wantDigest, err := migrationManifestSHA256ForCLI(staged.Manifest)
		if err != nil || wantDigest != staged.ManifestSHA256 {
			t.Fatalf("%s prepare digest=%q computed=%q err=%v", member, staged.ManifestSHA256, wantDigest, err)
		}
		if _, err := os.Stat(filepath.Join(destination, "authority.db")); err != nil {
			t.Fatalf("%s prepared destination database: %v", member, err)
		}
		if _, err := os.Stat(filepath.Join(destination, "authority-migration.json")); err != nil {
			t.Fatalf("%s prepared destination manifest: %v", member, err)
		}
		if _, err := os.Lstat(filepath.Join(destination, "raft")); !os.IsNotExist(err) {
			t.Fatalf("%s prepared destination unexpectedly carries HashiCorp raft state: %v", member, err)
		}
		if _, err := os.Lstat(filepath.Join(destination, "raft.db")); !os.IsNotExist(err) {
			t.Fatalf("%s prepared destination unexpectedly carries a HashiCorp raft database: %v", member, err)
		}
		validated, err := clusterauthority.ValidatePreparedAuthorityMigration(source, destination, clusterauthority.EngineHashiCorpRaft)
		if err != nil {
			t.Fatalf("%s offline validation: %v", member, err)
		}
		if validated.MigrationID != staged.MigrationID || validated.SourceDigest != staged.Manifest.SourceDigest {
			t.Fatalf("%s validation changed manifest: prepared=%+v validated=%+v", member, staged.Manifest, validated)
		}
		prepared[member] = preparedMember{destination: destination, quarantine: filepath.Join(root, "quarantine", member), manifestSHA: staged.ManifestSHA256, migrationID: staged.MigrationID}
	}

	for _, member := range members {
		entry := prepared[member]
		result := runMetaRestartCLI(t, ctx, root, temp, "rollback-"+member, binary,
			"server", "migration-authority", "rollback", "-c", emptyConfig,
			"--destination", entry.destination, "--quarantine", entry.quarantine)
		var rolled migrationAuthorityResult
		if err := json.Unmarshal(bytes.TrimSpace(result.stdout), &rolled); err != nil {
			t.Fatalf("decode %s rollback result %q: %v", member, result.stdout, err)
		}
		if rolled.Action != "rollback" || !rolled.Quarantined || rolled.MigrationID != entry.migrationID || rolled.ManifestSHA256 != entry.manifestSHA {
			t.Fatalf("unexpected %s rollback result: %+v", member, rolled)
		}
		if _, err := os.Lstat(entry.destination); !os.IsNotExist(err) {
			t.Fatalf("%s destination remains after rollback: %v", member, err)
		}
		if _, err := os.Stat(filepath.Join(entry.quarantine, "authority.db")); err != nil {
			t.Fatalf("%s quarantine lost prepared database: %v", member, err)
		}
		quarantineBefore, err := os.ReadDir(entry.quarantine)
		if err != nil {
			t.Fatal(err)
		}
		if _, stderr, err := runMetaRestartCLIExpectFailure(t, ctx, root, temp, "rollback-again-"+member, binary,
			"server", "migration-authority", "rollback", "-c", emptyConfig,
			"--destination", entry.destination, "--quarantine", entry.quarantine); err == nil {
			t.Fatalf("%s repeated rollback succeeded: %s", member, stderr)
		}
		quarantineAfter, err := os.ReadDir(entry.quarantine)
		if err != nil {
			t.Fatal(err)
		}
		if len(quarantineAfter) != len(quarantineBefore) {
			t.Fatalf("%s failed repeated rollback changed quarantine entries: before=%d after=%d", member, len(quarantineBefore), len(quarantineAfter))
		}
		digest, err := fileSHA256(filepath.Join(root, member, "authority", "authority.db"))
		if err != nil {
			t.Fatalf("hash rolled-back source %s: %v", member, err)
		}
		if digest != sourceDatabases[member] {
			t.Fatalf("%s source authority.db changed across prepare/rollback", member)
		}
	}

	// Restart the same weighted cluster from the original source roots. The
	// file committed before the drain must still be readable, which proves the
	// rollback kept the source writable and did not consume its only copy.
	restartedMeta := make([]*metaRestartProcess, len(metaAddresses))
	for i := range metaAddresses {
		restartedMeta[i] = start(fmt.Sprintf("meta-%d-restarted", i+1), metaArgs[i])
	}
	restartedData := make([]*metaRestartProcess, len(dataAddresses))
	for i := range dataAddresses {
		restartedData[i] = start(fmt.Sprintf("data-%d-restarted", i+1), dataArgs[i])
	}
	for i := range restartedData {
		waitMetaRestartProcessHealth(t, ctx, "http://"+dataAddresses[i], restartedData[i])
	}
	restartedLeader := waitMetaRuntimeLeader(t, ctx, metaAddresses, restartedMeta, clientHTTP)
	restartedClient := dial(metaAddresses[restartedLeader.index])
	defer restartedClient.Close()
	readMetaRestartFile(t, ctx, restartedClient, "pre-cut.bin", payload)
	after, err := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[restartedLeader.index], clientHTTP)
	if err != nil || after.Last < before.Last {
		t.Fatalf("restarted weighted cut regressed: before=%+v after=%+v err=%v", before, after, err)
	}
	t.Logf("weighted offline prepare/rollback PASS members=%d cut_before=%d cut_after=%d prepared_and_quarantined=%d", len(members), before.Last, after.Last, len(prepared))
}

func fileSHA256(path string) ([32]byte, error) {
	var digest [32]byte
	raw, err := os.ReadFile(path)
	if err != nil {
		return digest, err
	}
	digest = sha256.Sum256(raw)
	return digest, nil
}

func runMetaRestartCLIExpectFailure(t *testing.T, ctx context.Context, root, temp, label, binary string, args ...string) ([]byte, string, error) {
	t.Helper()
	commandCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	command := exec.CommandContext(commandCtx, binary, args...)
	command.Dir = root
	command.Env = metaRestartEnvironment(os.Environ(), temp)
	var stdout, stderr bytes.Buffer
	command.Stdout, command.Stderr = &stdout, &stderr
	err := command.Run()
	t.Logf("%s expected failure: %v stdout=%q stderr=%q", label, err, strings.TrimSpace(stdout.String()), strings.TrimSpace(stderr.String()))
	return stdout.Bytes(), stderr.String(), err
}
