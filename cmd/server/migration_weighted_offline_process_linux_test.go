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
	sourceStateBefore := make(map[string]map[string][32]byte, len(members))
	for _, member := range members {
		sourceStateBefore[member] = regularFileSHA256Map(t, filepath.Join(root, member), filepath.Join(root, member, "authority", "authority-migration.json"))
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
	assertSourceStateMapsEqual(t, "per-member migration", sourceStateBefore, sourceStateAtMembers(t, root, members))

	// Exercise the multi-member set executor against the same three stopped
	// product Authority roots. The per-member cycle above remains covered; this
	// leg additionally proves that the set adopts every exact destination on a
	// retry, publishes one shared cut with distinct NodeIDs, and can resume a
	// repeated rollback from all three quarantines.
	setDestinations := make(map[string]string, len(members))
	setQuarantines := make(map[string]string, len(members))
	migrationSet := clusterauthority.AuthorityMigrationSet{
		Format:        "compactfs-authority-migration-set",
		FormatVersion: 1,
		Destination: clusterauthority.MigrationEngine{
			Engine: clusterauthority.EngineHashiCorpRaft, Version: clusterauthority.EngineVersionV1,
		},
	}
	for _, member := range members {
		destination := filepath.Join(root, "set-prepared", member, "authority")
		quarantine := filepath.Join(root, "set-quarantine", member)
		setDestinations[member] = destination
		setQuarantines[member] = quarantine
		migrationSet.Members = append(migrationSet.Members, clusterauthority.AuthorityMigrationSetMember{
			ID: member, Source: filepath.Join(root, member, "authority"),
			Destination: destination, Quarantine: quarantine,
		})
	}
	setRaw, err := json.MarshalIndent(migrationSet, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	setPath := filepath.Join(root, "migration-set.json")
	if err := os.WriteFile(setPath, setRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	prepareSet := func(label string) clusterauthority.AuthorityMigrationSetResult {
		t.Helper()
		result := runMetaRestartCLI(t, ctx, root, temp, label, binary,
			"server", "migration-authority-set", "prepare", "-c", emptyConfig, "--set", setPath)
		var prepared clusterauthority.AuthorityMigrationSetResult
		if err := json.Unmarshal(bytes.TrimSpace(result.stdout), &prepared); err != nil {
			t.Fatalf("decode %s result %q: %v", label, result.stdout, err)
		}
		if prepared.Format != "compactfs-authority-migration-set" || prepared.FormatVersion != 1 ||
			prepared.Mode != "prepare" || prepared.SetDigest == "" || prepared.Destination != migrationSet.Destination ||
			len(prepared.Members) != len(members) {
			t.Fatalf("unexpected %s result: %+v", label, prepared)
		}
		return prepared
	}

	setPrepared := prepareSet("set-prepare")
	preparedByID := make(map[string]clusterauthority.AuthorityMigrationSetMemberResult, len(members))
	nodeIDs := make(map[string]string, len(members))
	for _, member := range setPrepared.Members {
		source := filepath.Join(root, member.ID, "authority")
		if member.Action != "prepared" || member.Source != source ||
			member.Destination != setDestinations[member.ID] || member.Quarantine != setQuarantines[member.ID] {
			t.Fatalf("unexpected set prepare member: %+v", member)
		}
		if previous, exists := nodeIDs[member.Manifest.Source.NodeID]; exists {
			t.Fatalf("set members %s and %s share Authority NodeID %s", previous, member.ID, member.Manifest.Source.NodeID)
		}
		nodeIDs[member.Manifest.Source.NodeID] = member.ID
		digest, err := migrationManifestSHA256ForCLI(member.Manifest)
		if err != nil || digest != member.ManifestSHA256 {
			t.Fatalf("%s set manifest digest=%q computed=%q err=%v", member.ID, member.ManifestSHA256, digest, err)
		}
		validated, err := clusterauthority.ValidatePreparedAuthorityMigration(source, member.Destination, clusterauthority.EngineHashiCorpRaft)
		if err != nil {
			t.Fatalf("%s set destination validation: %v", member.ID, err)
		}
		if validated.MigrationID != member.Manifest.MigrationID || validated.SourceDigest != member.Manifest.SourceDigest {
			t.Fatalf("%s set destination changed during validation: result=%+v validated=%+v", member.ID, member.Manifest, validated)
		}
		preparedByID[member.ID] = member
	}
	if len(nodeIDs) != len(members) {
		t.Fatalf("set prepare returned %d distinct NodeIDs for %d members", len(nodeIDs), len(members))
	}
	sharedCut := setPrepared.Members[0].Manifest.Source
	for _, member := range setPrepared.Members[1:] {
		cut := member.Manifest.Source
		if cut.ClusterID != sharedCut.ClusterID || cut.Incarnation != sharedCut.Incarnation ||
			cut.Epoch != sharedCut.Epoch || cut.Last != sharedCut.Last || cut.Committed != sharedCut.Committed ||
			cut.Applied != sharedCut.Applied || cut.HeadHash != sharedCut.HeadHash {
			t.Fatalf("set member %s source cut differs from %s: %+v vs %+v", member.ID, setPrepared.Members[0].ID, cut, sharedCut)
		}
	}
	preparedTrees := make(map[string]map[string][32]byte, len(members))
	for member, destination := range setDestinations {
		preparedTrees[member] = regularFileSHA256Map(t, destination)
	}
	setAdopted := prepareSet("set-prepare-adopt")
	if setAdopted.SetDigest != setPrepared.SetDigest {
		t.Fatalf("set prepare digest changed on retry: %s -> %s", setPrepared.SetDigest, setAdopted.SetDigest)
	}
	for _, member := range setAdopted.Members {
		if member.Action != "adopted" || member.Manifest.MigrationID != preparedByID[member.ID].Manifest.MigrationID ||
			member.ManifestSHA256 != preparedByID[member.ID].ManifestSHA256 {
			t.Fatalf("unexpected set adoption result for %s: %+v", member.ID, member)
		}
	}
	for member, destination := range setDestinations {
		assertRegularFileSHA256MapsEqual(t, member+" set destination after adoption", preparedTrees[member], regularFileSHA256Map(t, destination))
	}

	rollbackSet := func(label string) clusterauthority.AuthorityMigrationSetResult {
		t.Helper()
		result := runMetaRestartCLI(t, ctx, root, temp, label, binary,
			"server", "migration-authority-set", "rollback", "-c", emptyConfig, "--set", setPath)
		var rolledBack clusterauthority.AuthorityMigrationSetResult
		if err := json.Unmarshal(bytes.TrimSpace(result.stdout), &rolledBack); err != nil {
			t.Fatalf("decode %s result %q: %v", label, result.stdout, err)
		}
		if rolledBack.Format != "compactfs-authority-migration-set" || rolledBack.FormatVersion != 1 ||
			rolledBack.Mode != "rollback" || rolledBack.SetDigest != setPrepared.SetDigest ||
			rolledBack.Destination != migrationSet.Destination || len(rolledBack.Members) != len(members) {
			t.Fatalf("unexpected %s result: %+v", label, rolledBack)
		}
		return rolledBack
	}

	setRolledBack := rollbackSet("set-rollback")
	for _, member := range setRolledBack.Members {
		want := preparedByID[member.ID]
		if member.Action != "rolled-back" || member.Manifest.MigrationID != want.Manifest.MigrationID ||
			member.ManifestSHA256 != want.ManifestSHA256 {
			t.Fatalf("unexpected set rollback result for %s: %+v", member.ID, member)
		}
		if _, err := os.Lstat(member.Destination); !os.IsNotExist(err) {
			t.Fatalf("%s set destination remains after rollback: %v", member.ID, err)
		}
		if _, err := os.Stat(filepath.Join(member.Quarantine, "authority.db")); err != nil {
			t.Fatalf("%s set quarantine lost prepared database: %v", member.ID, err)
		}
	}
	quarantineTrees := make(map[string]map[string][32]byte, len(members))
	for member, quarantine := range setQuarantines {
		quarantineTrees[member] = regularFileSHA256Map(t, quarantine)
	}
	setAlreadyQuarantined := rollbackSet("set-rollback-again")
	for _, member := range setAlreadyQuarantined.Members {
		want := preparedByID[member.ID]
		if member.Action != "already-quarantined" || member.Manifest.MigrationID != want.Manifest.MigrationID ||
			member.ManifestSHA256 != want.ManifestSHA256 {
			t.Fatalf("unexpected repeated set rollback result for %s: %+v", member.ID, member)
		}
	}
	for member, quarantine := range setQuarantines {
		assertRegularFileSHA256MapsEqual(t, member+" set quarantine after repeated rollback", quarantineTrees[member], regularFileSHA256Map(t, quarantine))
	}
	assertSourceStateMapsEqual(t, "set migration", sourceStateBefore, sourceStateAtMembers(t, root, members))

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
	t.Logf("weighted offline prepare/rollback PASS members=%d cut_before=%d cut_after=%d prepared_and_quarantined=%d set_digest=%s",
		len(members), before.Last, after.Last, len(prepared), setPrepared.SetDigest)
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

func sourceStateAtMembers(t *testing.T, root string, members []string) map[string]map[string][32]byte {
	t.Helper()
	state := make(map[string]map[string][32]byte, len(members))
	for _, member := range members {
		state[member] = regularFileSHA256Map(t, filepath.Join(root, member), filepath.Join(root, member, "authority", "authority-migration.json"))
	}
	return state
}

func regularFileSHA256Map(t *testing.T, root string, excluded ...string) map[string][32]byte {
	t.Helper()
	skip := make(map[string]struct{}, len(excluded))
	for _, path := range excluded {
		absolute, err := filepath.Abs(path)
		if err != nil {
			t.Fatal(err)
		}
		skip[filepath.Clean(absolute)] = struct{}{}
	}
	root, err := filepath.Abs(root)
	if err != nil {
		t.Fatal(err)
	}
	digests := make(map[string][32]byte)
	if err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("unexpected non-regular file %s (%s)", path, info.Mode())
		}
		path = filepath.Clean(path)
		if _, ok := skip[path]; ok {
			return nil
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		digest, err := fileSHA256(path)
		if err != nil {
			return err
		}
		digests[relative] = digest
		return nil
	}); err != nil {
		t.Fatalf("hash regular files below %s: %v", root, err)
	}
	if len(digests) == 0 {
		t.Fatalf("no regular files below %s", root)
	}
	return digests
}

func assertRegularFileSHA256MapsEqual(t *testing.T, label string, before, after map[string][32]byte) {
	t.Helper()
	if len(before) != len(after) {
		t.Fatalf("%s regular file count changed: %d -> %d", label, len(before), len(after))
	}
	for path, digest := range before {
		got, exists := after[path]
		if !exists || got != digest {
			t.Fatalf("%s regular file changed: %s", label, path)
		}
	}
}

func assertSourceStateMapsEqual(t *testing.T, label string, before, after map[string]map[string][32]byte) {
	t.Helper()
	if len(before) != len(after) {
		t.Fatalf("%s source member count changed: %d -> %d", label, len(before), len(after))
	}
	for member, digest := range before {
		got, exists := after[member]
		if !exists {
			t.Fatalf("%s source member disappeared: %s", label, member)
		}
		assertRegularFileSHA256MapsEqual(t, label+" source "+member, digest, got)
	}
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
