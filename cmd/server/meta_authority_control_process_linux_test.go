//go:build linux

package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// TestMetaAuthorityControlOnlyThreeProcess is an opt-in real-process gate for
// the started-rollback control plane. Three product Meta processes form a
// HashiCorp Authority, commit one durable fence plus held operation, stop, and
// their exact state roots are copied into retained control roots. Three new
// product processes then start only the control plane from those copies and
// must elect one leader, refuse every serving method, keep the exact hold
// visible, and release only that hold through an authenticated End.
//
// The copies are deliberate: opening a target root through --authority-control-only
// starts HashiCorp Raft and therefore changes the root's inventory. Keeping the
// stopped originals untouched is what allows a later started-rollback
// quarantine to verify the post-stop inventory it already proved.
func TestMetaAuthorityControlOnlyThreeProcess(t *testing.T) {
	if os.Getenv("COMPACTFS_META_CONTROL_ONLY_PROCESS") != "1" {
		t.Skip("set COMPACTFS_META_CONTROL_ONLY_PROCESS=1 for the real three-process control-plane gate")
	}
	binary := os.Getenv("CPFS_META_CONTROL_ONLY_BINARY")
	if binary == "" {
		t.Skip("set CPFS_META_CONTROL_ONLY_BINARY to an already built product compactfs binary")
	}
	var err error
	binary, err = filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	if info, statErr := os.Stat(binary); statErr != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		if statErr != nil {
			t.Fatalf("stat product binary: %v", statErr)
		}
		t.Fatalf("product binary is not an executable regular file: %s", binary)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	workRoot := os.Getenv("CPFS_META_CONTROL_ONLY_WORK_ROOT")
	if workRoot == "" {
		workRoot = "/srv/compactfs-xfs/disk4"
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatalf("create isolated work root %s: %v", workRoot, err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-control-only-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("CPFS_META_CONTROL_ONLY_KEEP") == "1"
	var processes []*metaRestartProcess
	t.Cleanup(func() {
		for i := len(processes) - 1; i >= 0; i-- {
			if processes[i] != nil {
				processes[i].terminate(t)
			}
		}
		if t.Failed() || keep {
			t.Logf("retained control-only process artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove control-only artifacts: %v", err)
		}
	})
	reserve := func() string {
		t.Helper()
		return backupFreeAddress(t)
	}
	metaAddresses := []string{reserve(), reserve(), reserve()}
	dataAddresses := []string{reserve(), reserve(), reserve()}
	hashicorpAddresses := []string{reserve(), reserve(), reserve()}
	credentials := filepath.Join(root, "credentials")
	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	specs := make([]string, 0, len(metaAddresses))
	for i, address := range metaAddresses {
		specs = append(specs, fmt.Sprintf("meta-%d@http://%s@1@%d", i+1, address, 100-i))
	}
	runMetaRestartCLI(t, ctx, root, temp, "init", binary,
		"server", "init", "--directory", credentials, "--data-nodes", "3", "--compute-nodes", "0",
		"--meta-server", "http://"+metaAddresses[0], "--meta-raft-members", strings.Join(specs, ","))

	tlsFixture := writeMetaHashiCorpTLS(t, filepath.Join(root, "tls"), []string{"meta-1", "meta-2", "meta-3"})
	hashicorpMembers := make([]string, 0, len(hashicorpAddresses))
	pins := make([]string, 0, len(hashicorpAddresses))
	for i, address := range hashicorpAddresses {
		id := fmt.Sprintf("meta-%d", i+1)
		hashicorpMembers = append(hashicorpMembers, id+"@"+address)
		pins = append(pins, id+"="+tlsFixture.pins[id])
	}
	flagArgs := func(i int) []string {
		return []string{
			"--consensus-engine", "hashicorp-raft", "--hashicorp-bind", hashicorpAddresses[i],
			"--hashicorp-advertise", hashicorpAddresses[i], "--hashicorp-ca-file", tlsFixture.caFile,
			"--hashicorp-certificate-file", tlsFixture.certFiles[i], "--hashicorp-private-key-file", tlsFixture.keyFiles[i],
			"--hashicorp-server-name", "127.0.0.1", "--hashicorp-members", strings.Join(hashicorpMembers, ","),
			"--hashicorp-peer-certificates", strings.Join(pins, ","),
		}
	}
	start := func(name string, args ...string) *metaRestartProcess {
		t.Helper()
		p := startMetaRestartProcess(t, root, temp, name, binary, args)
		processes = append(processes, p)
		return p
	}
	metaProcesses := make([]*metaRestartProcess, 3)
	metaArgs := make([][]string, 3)
	for i := range metaAddresses {
		name := fmt.Sprintf("meta-%d", i+1)
		state := filepath.Join(root, name)
		args := []string{
			"server", "meta", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", metaAddresses[i], "--advertise", "http://" + metaAddresses[i],
			"--metadata", filepath.Join(state, "namespace.db"), "--cluster-index", filepath.Join(state, "placement.db"),
			"--authority-directory", filepath.Join(state, "authority"),
			"--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local",
			"--chunk-size", "64KiB", "--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false",
		}
		metaArgs[i] = append(append([]string(nil), args...), flagArgs(i)...)
		metaProcesses[i] = start(name, metaArgs[i]...)
	}
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer clientHTTP.CloseIdleConnections()
	dataProcesses := make([]*metaRestartProcess, 3)
	for i := range dataAddresses {
		name := fmt.Sprintf("data-%d", i+1)
		dataProcesses[i] = start(name, "server", "data", "-c", emptyConfig,
			"--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", dataAddresses[i], "--advertise", "http://"+dataAddresses[i],
			"--directory", filepath.Join(root, name), "--heartbeat", "100ms", "--request-timeout", "30s",
			"--meta-server", "http://"+metaAddresses[0])
	}
	for i := range dataAddresses {
		waitMetaRestartProcessHealth(t, ctx, "http://"+dataAddresses[i], dataProcesses[i])
	}
	leader := waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	t.Logf("target HashiCorp leader is meta-%d", leader.index+1)

	adminCfg, err := cluster.LoadConfig(filepath.Join(credentials, "admin.json"))
	if err != nil {
		t.Fatal(err)
	}
	if adminCfg.Role != "admin" {
		t.Fatalf("init admin credential role = %q", adminCfg.Role)
	}
	fenceRequest := cm.MigrationFenceBeginRequest{
		MigrationID:          strings.Repeat("1", 32),
		AuthorityMigrationID: strings.Repeat("2", 32),
		NativeMigrationID:    strings.Repeat("3", 32),
		Destination:          cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1},
		Token:                strings.Repeat("a", 64),
	}
	adminRPC := func(address string) *cluster.RPCClient {
		t.Helper()
		client, err := cluster.DialRPC(ctx, "http://"+address+"/v1/control", adminCfg.RPCConfig())
		if err != nil {
			t.Fatalf("dial admin control on %s: %v", address, err)
		}
		return client
	}
	rpc := adminRPC(metaAddresses[leader.index])
	var held cm.MigrationAdminResult
	if err := rpc.Call(ctx, cm.MethodMigrationFenceBegin, fenceRequest, &held); err != nil {
		_ = rpc.Close()
		t.Fatalf("install fence and hold through the serving leader: %v", err)
	}
	_ = rpc.Close()
	if held.Fence == nil || held.Operation == nil || held.Fence.OperationToken != fenceRequest.Token {
		t.Fatalf("fence begin did not return the exact durable hold: %+v", held)
	}
	operation := *held.Operation
	if err := cm.ValidateMigrationOperationBeginResult(held, operation); err != nil {
		t.Fatalf("fence begin response is not a valid operation hold: %v", err)
	}
	t.Logf("durable fence=%s operation=%s term=%d cut=%d", operation.FenceSHA256, operation.MigrationID, held.Status.Term, held.Status.Committed)

	// A target may be stopped only after every member has applied the exact
	// hold. The leader's acknowledgement is a quorum commit, not proof that a
	// follower has already applied the entry; stopping laggards would leave
	// their retained roots without the fence needed by control-only recovery.
	applied := make([]bool, len(metaAddresses))
	applyDeadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(applyDeadline) && ctx.Err() == nil {
		all := true
		for i, address := range metaAddresses {
			if applied[i] {
				continue
			}
			rpc := adminRPC(address)
			var status cm.MigrationAdminResult
			err := rpc.Call(ctx, cm.MethodMigrationStatus, struct{}{}, &status)
			_ = rpc.Close()
			if err == nil && status.Operation != nil && *status.Operation == operation {
				applied[i] = true
			} else {
				all = false
			}
		}
		if all {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i := range applied {
		if !applied[i] {
			t.Fatalf("meta-%d did not apply the exact held operation before target stop", i+1)
		}
	}

	// Stop every target member before any copy. The stop is the parent-owned
	// lifecycle used by the existing restart gate; it is not the target-stop
	// RPC marker, which remains a separate acceptance item. Data members are
	// stopped first so Meta shutdown is not waiting on their heartbeats.
	for i := range dataProcesses {
		dataProcesses[i].terminate(t)
		dataProcesses[i] = nil
	}
	for i := range metaProcesses {
		metaProcesses[i].terminate(t)
		metaProcesses[i] = nil
	}
	originals := make([]string, 3)
	for i := range originals {
		originals[i] = filepath.Join(root, fmt.Sprintf("meta-%d", i+1), "authority")
	}
	originalDigests := make([]string, 3)
	for i := range originals {
		originalDigests[i] = digestControlTree(t, originals[i])
	}
	controlRoots := make([]string, 3)
	for i := range controlRoots {
		controlRoots[i] = filepath.Join(root, "control", fmt.Sprintf("meta-%d", i+1), "authority")
		copyControlTree(t, originals[i], controlRoots[i])
		if got := digestControlTree(t, controlRoots[i]); got != originalDigests[i] {
			t.Fatalf("control copy meta-%d digest %s differs from stopped original %s", i+1, got, originalDigests[i])
		}
	}
	if got := digestControlTree(t, originals[0]); got != originalDigests[0] {
		t.Fatalf("copying changed the stopped original meta-1 root: %s != %s", got, originalDigests[0])
	}

	controlProcesses := make([]*metaRestartProcess, 3)
	for i := range controlRoots {
		name := fmt.Sprintf("control-%d", i+1)
		args := []string{
			"server", "meta", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, fmt.Sprintf("meta-%d.json", i+1)),
			"--listen", metaAddresses[i], "--advertise", "http://" + metaAddresses[i],
			"--authority-directory", controlRoots[i], "--authority-control-only", "--external-auth=false",
		}
		args = append(args, flagArgs(i)...)
		controlProcesses[i] = start(name, args...)
	}
	controlLeader := -1
	var controlStatus cm.Status
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		leaders := 0
		ready := 0
		for i, address := range metaAddresses {
			status, err := readMetaRuntimeStatus(ctx, "http://"+address, clientHTTP)
			if err != nil {
				continue
			}
			if status.Ready {
				ready++
			}
			if status.Ready && status.Role == cm.Leader && !status.Pending {
				leaders++
				controlLeader = i
				controlStatus = status
			}
		}
		if leaders == 1 && ready == 3 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if controlLeader < 0 {
		for i := range controlProcesses {
			exited, exitErr := controlProcesses[i].exitState()
			t.Logf("control-%d exited=%t err=%v", i+1, exited, exitErr)
		}
		t.Fatalf("three control-only processes did not converge to one ready leader")
	}
	t.Logf("control-only leader is control-%d term=%d cut=%d", controlLeader+1, controlStatus.Term, controlStatus.Committed)
	controlMembers := make(map[string]startedRollbackControlMemberDescriptor, len(metaAddresses))
	controlConfigs := make(map[string]cluster.RPCClientConfig, len(metaAddresses))
	for i := range metaAddresses {
		id := fmt.Sprintf("meta-%d", i+1)
		controlMembers[id] = startedRollbackControlMemberDescriptor{
			Endpoint:    "http://" + metaAddresses[i] + "/v1/control",
			AdminConfig: filepath.Join(credentials, "admin.json"),
			Directory:   controlRoots[i],
		}
		controlConfigs[id] = adminCfg.RPCConfig()
	}
	resolvedID, resolvedMember, resolvedStatus, err := resolveStartedRollbackControlLeader(ctx, controlMembers, operation, adminCfg.ClusterID, 30*time.Second, controlMemberStatusReader(controlConfigs))
	if err != nil {
		t.Fatalf("product control-leader resolution: %v", err)
	}
	wantLeader := fmt.Sprintf("meta-%d", controlLeader+1)
	if resolvedID != wantLeader {
		t.Fatalf("product control-leader resolution chose %q, expected %q (term=%d)", resolvedID, wantLeader, resolvedStatus.Status.Term)
	}
	if resolvedMember.Directory != controlRoots[controlLeader] || resolvedStatus.Status.Term != controlStatus.Term {
		t.Fatalf("product control-leader resolution drifted: %+v term=%d vs %d", resolvedMember, resolvedStatus.Status.Term, controlStatus.Term)
	}
	t.Logf("product control-leader resolution selected %s term=%d from %d copied members", resolvedID, resolvedStatus.Status.Term, len(controlMembers))
	for i, process := range controlProcesses {
		if exited, exitErr := process.exitState(); exited {
			t.Fatalf("control-only process %d exited before End: %v", i+1, exitErr)
		}
	}

	rpc = adminRPC(metaAddresses[controlLeader])
	var refused any
	if err := rpc.Call(ctx, "namespace.get", map[string]string{"namespace": "default"}, &refused); err == nil || !strings.Contains(err.Error(), "control-only") {
		_ = rpc.Close()
		t.Fatalf("control-only cluster served a data-plane method: %v", err)
	}
	var live cm.MigrationAdminResult
	if err := rpc.Call(ctx, cm.MethodMigrationStatus, struct{}{}, &live); err != nil {
		_ = rpc.Close()
		t.Fatalf("control-only status of the exact hold: %v", err)
	}
	if live.Operation == nil || *live.Operation != operation {
		_ = rpc.Close()
		t.Fatalf("control-only hold drifted: %+v", live)
	}
	var resumed cm.MigrationAdminResult
	if err := rpc.Call(ctx, cm.MethodMigrationOperationBegin, cm.MigrationOperationBeginRequest{
		MigrationID: operation.MigrationID, Token: operation.Token,
	}, &resumed); err != nil {
		_ = rpc.Close()
		t.Fatalf("control-only owner-drain Begin: %v", err)
	}
	if resumed.Operation == nil || *resumed.Operation != operation {
		_ = rpc.Close()
		t.Fatalf("control-only owner-drain Begin did not return the exact hold: %+v", resumed)
	}
	var foreign cm.MigrationAdminResult
	if err := rpc.Call(ctx, cm.MethodMigrationOperationBegin, cm.MigrationOperationBeginRequest{
		MigrationID: operation.MigrationID, Token: strings.Repeat("b", 64),
	}, &foreign); err == nil {
		_ = rpc.Close()
		t.Fatalf("control-only Begin accepted a foreign token: %+v", foreign)
	}
	var ended cm.MigrationAdminResult
	if err := rpc.Call(ctx, cm.MethodMigrationOperationEnd, cm.MigrationOperationEndRequest{Operation: operation}, &ended); err != nil {
		_ = rpc.Close()
		t.Fatalf("control-only exact End: %v", err)
	}
	_ = rpc.Close()
	if ended.Operation != nil || ended.Fence == nil || ended.Fence.OperationToken != "" {
		t.Fatalf("control-only End did not release the exact hold: %+v", ended)
	}
	// A second authenticated End of the same identity must not resurrect the
	// hold or report success for a foreign token.
	rpc = adminRPC(metaAddresses[controlLeader])
	var again cm.MigrationAdminResult
	if err := rpc.Call(ctx, cm.MethodMigrationOperationEnd, cm.MigrationOperationEndRequest{Operation: operation}, &again); err == nil {
		_ = rpc.Close()
		t.Fatalf("control-only cluster accepted a duplicate End: %+v", again)
	}
	_ = rpc.Close()

	for i := range controlProcesses {
		controlProcesses[i].terminate(t)
		controlProcesses[i] = nil
	}
	// The stopped originals are still byte-identical to their post-stop state,
	// so a later quarantine stage can verify the inventory it proved.
	for i := range originals {
		if got := digestControlTree(t, originals[i]); got != originalDigests[i] {
			t.Fatalf("control lifecycle changed stopped original meta-%d: %s != %s", i+1, got, originalDigests[i])
		}
	}
}

// digestControlTree hashes relative paths, file modes and contents of a
// stopped Authority root. It is a same-host copy guard for this test only.
func digestControlTree(t *testing.T, root string) string {
	t.Helper()
	hasher := sha256.New()
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		fmt.Fprintf(hasher, "%s\x00%o\x00", filepath.ToSlash(relative), info.Mode().Perm())
		if entry.IsDir() {
			return nil
		}
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(hasher, file)
		closeErr := file.Close()
		return firstControlError(copyErr, closeErr)
	})
	if err != nil {
		t.Fatalf("digest control tree %s: %v", root, err)
	}
	return hex.EncodeToString(hasher.Sum(nil))
}

func copyControlTree(t *testing.T, source, destination string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(destination), 0o700); err != nil {
		t.Fatal(err)
	}
	err := filepath.WalkDir(source, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		relative, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		target := filepath.Join(destination, relative)
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return os.MkdirAll(target, info.Mode().Perm())
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("control copy source %s is not a regular file", path)
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, info.Mode().Perm())
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(out, in)
		syncErr := out.Sync()
		closeErr := out.Close()
		return firstControlError(copyErr, syncErr, closeErr)
	})
	if err != nil {
		t.Fatalf("copy control tree %s to %s: %v", source, destination, err)
	}
}

func firstControlError(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
