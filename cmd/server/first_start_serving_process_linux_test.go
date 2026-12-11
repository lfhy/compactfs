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
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	cr "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils/raftstore"
)

type metaFirstStartServingSpec struct {
	Config    cluster.Config
	Args      []string
	Label     string
	Advertise string
	Ports     []string
	// TargetStop opts this member into the production target-stop lifecycle:
	// the helper wraps MetaServer.Run in the same accepted-response/stopped
	// marker supervisor the CLI uses. AuthorityDirectory is where that marker
	// is published. Defaults preserve the original parent-controlled process.
	TargetStop         bool
	AuthorityDirectory string
}

const metaFirstStartServingHelperEnv = "CPFS_META_FIRST_START_SERVING_HELPER"

// This child owns the real product supervisor, without substituting its Gate,
// native participant, activation callback or TLS transport. Unexpected Run
// return is an immediate test failure; only parent EOF requests cancellation.
func TestMetaFirstStartServingProcessHelper(t *testing.T) {
	path := os.Getenv(metaFirstStartServingHelperEnv)
	if path == "" {
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var spec metaFirstStartServingSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatal(err)
	}
	if err := spec.Config.Validate(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		command := &Command{}
		if err := command.Init(spec.Args...); err != nil {
			done <- err
			return
		}
		if spec.Config.Role == "data" {
			done <- command.runData(ctx, spec.Config)
			return
		}
		if spec.TargetStop {
			authority := spec.AuthorityDirectory
			done <- cr.RunWithHashiCorpTargetStopResponseAndStopped(ctx, func(life context.Context, enqueue func(context.Context, cm.HashiCorpTargetStopRequest) error) error {
				return (&MetaServer{command: command, Identity: spec.Config, TargetStopAcceptedWithContext: enqueue}).Run(life)
			}, func(request cm.HashiCorpTargetStopRequest, runErr error) error {
				return cm.PublishHashiCorpTargetStopStoppedMarker(authority, request, time.Now().UTC(), runErr)
			})
			return
		}
		// Use the product supervisor, not a bare MetaServer.Run. A fresh voter
		// that receives its first authoritative InstallSnapshot cannot replace
		// running native engines in place; the FSM records an exact restart cut
		// and the supervisor closes every owner before reopening the same
		// process. Tests without snapshot restarts still fail on any other
		// early return because the supervisor returns the original error.
		done <- superviseWeightedMetaRestarts(ctx, func(runCtx context.Context) error {
			return (&MetaServer{command: command, Identity: spec.Config}).Run(runCtx)
		}, os.Stderr)
	}()
	control := make(chan error, 1)
	go func() { _, err := io.Copy(io.Discard, os.Stdin); control <- err }()
	select {
	case err := <-done:
		if !spec.TargetStop {
			t.Fatalf("MetaServer.Run returned before parent cancellation: %v", err)
		}
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case err := <-control:
		cancel()
		runErr := <-done
		if err != nil {
			t.Errorf("parent control did not end with EOF: %v", err)
		}
		if runErr != nil && !errors.Is(runErr, context.Canceled) {
			t.Fatal(runErr)
		}
	}
}

type metaFirstStartServingProcess struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	done    chan struct{}
	err     error // published by closing done
	stopped bool  // parent owns all lifecycle calls
	logPath string
	spec    metaFirstStartServingSpec

	// external is set when the product ELF (optionally under a real systemd
	// transient unit) is the process owner instead of the test helper.
	external *externalMetaChild
}

// startMetaFirstStartServingRuntimeProcess selects the product ELF lane when
// the fixture is explicitly running under the external systemd supervisor.
// Without CPFS_META_SYSTEMD_SUPERVISOR=1 the original in-package helper lane is
// preserved so existing non-supervisor tests keep their exact topology.
func startMetaFirstStartServingRuntimeProcess(t *testing.T, root string, spec metaFirstStartServingSpec) *metaFirstStartServingProcess {
	t.Helper()
	if os.Getenv(metaSystemdSupervisorEnv) != "1" {
		return startMetaFirstStartServingProcess(t, root, spec)
	}
	binary := os.Getenv("CPFS_META_ROLLOUT_PRODUCT_BINARY")
	if binary == "" {
		t.Fatal("CPFS_META_SYSTEMD_SUPERVISOR=1 requires CPFS_META_ROLLOUT_PRODUCT_BINARY for the product process lane")
	}
	return startMetaFirstStartServingProductProcess(t, root, binary, spec)
}

func startMetaFirstStartServingProductProcess(t *testing.T, root, binary string, spec metaFirstStartServingSpec) *metaFirstStartServingProcess {
	t.Helper()
	temp := filepath.Join(root, "tmp")
	if err := os.MkdirAll(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	external, err := startExternalMetaChild(root, temp, spec.Label, append([]string{binary}, productCommandArgs(spec.Args)...))
	if err != nil {
		t.Fatalf("start product Meta/Data %s: %v", spec.Label, err)
	}
	p := &metaFirstStartServingProcess{
		done:     make(chan struct{}),
		logPath:  filepath.Join(root, spec.Label+".log"),
		spec:     spec,
		external: external,
	}
	go func() {
		for !external.hasExited() {
			time.Sleep(20 * time.Millisecond)
		}
		p.err = external.exitError()
		close(p.done)
	}()
	t.Cleanup(func() { p.stop(t) })
	return p
}

func startMetaFirstStartServingProcess(t *testing.T, root string, spec metaFirstStartServingSpec) *metaFirstStartServingProcess {
	t.Helper()
	file, err := os.CreateTemp(root, spec.Label+"-product-*.json")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if _, err := file.Write(raw); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	logPath := file.Name() + ".log"
	log, err := os.OpenFile(logPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestMetaFirstStartServingProcessHelper$", "-test.count=1", "-test.timeout=180s")
	cmd.Env = append(os.Environ(), metaFirstStartServingHelperEnv+"="+file.Name(), "GOMAXPROCS=2")
	cmd.Stdout, cmd.Stderr = log, log
	stdin, err := cmd.StdinPipe()
	if err != nil {
		_ = log.Close()
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = log.Close()
		t.Fatal(err)
	}
	p := &metaFirstStartServingProcess{cmd: cmd, stdin: stdin, done: make(chan struct{}), logPath: logPath, spec: spec}
	go func() { p.err = cmd.Wait(); _ = log.Close(); close(p.done) }()
	t.Cleanup(func() { p.stop(t) })
	return p
}

func (p *metaFirstStartServingProcess) processPID() int {
	if p.external != nil && p.external.cmd != nil && p.external.cmd.Process != nil {
		return p.external.cmd.Process.Pid
	}
	if p.cmd != nil && p.cmd.Process != nil {
		return p.cmd.Process.Pid
	}
	return 0
}

func (p *metaFirstStartServingProcess) signal(signal syscall.Signal) error {
	if p.external != nil && p.external.cmd != nil && p.external.cmd.Process != nil {
		return p.external.cmd.Process.Signal(signal)
	}
	if p.cmd != nil && p.cmd.Process != nil {
		return p.cmd.Process.Signal(signal)
	}
	return errors.New("meta first-start process has no pid")
}

func (p *metaFirstStartServingProcess) assertAlive(t *testing.T) {
	t.Helper()
	if p.external != nil {
		if p.external.hasExited() {
			t.Fatalf("Meta/Data product %s exited unexpectedly; log=%s", p.spec.Label, p.logPath)
		}
		return
	}
	select {
	case <-p.done:
		t.Fatalf("Meta product %s exited unexpectedly: %v; log=%s", p.spec.Label, p.err, p.logPath)
	default:
	}
}

func (p *metaFirstStartServingProcess) stop(t *testing.T) {
	t.Helper()
	if p.stopped {
		return
	}
	p.stopped = true
	if p.external != nil {
		if err := p.external.stop(syscall.SIGTERM); err != nil {
			t.Errorf("stop product %s: %v; log=%s", p.spec.Label, err, p.logPath)
		}
		select {
		case <-p.done:
		case <-time.After(15 * time.Second):
			t.Errorf("product %s did not exit after systemd stop; log=%s", p.spec.Label, p.logPath)
		}
		assertMetaFirstStartServingProcessLog(t, p.logPath)
		for _, address := range p.spec.Ports {
			listener, err := net.Listen("tcp", address)
			if err != nil {
				t.Errorf("stopped product retained listener %s: %v", address, err)
			} else {
				_ = listener.Close()
			}
		}
		return
	}
	_ = p.stdin.Close()
	select {
	case <-p.done:
		if p.err != nil {
			t.Errorf("Meta product %s did not exit cleanly: %v; log=%s", p.spec.Label, p.err, p.logPath)
		}
	case <-time.After(12 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.done
		t.Errorf("Meta product %s required forced termination; log=%s", p.spec.Label, p.logPath)
	}
	assertMetaFirstStartServingProcessLog(t, p.logPath)
	for _, address := range p.spec.Ports {
		listener, err := net.Listen("tcp", address)
		if err != nil {
			t.Errorf("stopped Meta product retained listener %s: %v", address, err)
		} else {
			_ = listener.Close()
		}
	}
}

// pauseMetaMemberCaptureData owns ONLY this fixture's Data children. Their
// 40ms heartbeats retain their original settings; each is a real leader barrier
// and can keep a follower's Last ahead of Commit continuously. This explicit
// quiesced window qualifies local capture only, not availability under load.
// Meta/Raft processes are never paused. Register restoration before first STOP,
// including partial failure, and resume before the original business checks.
func pauseMetaMemberCaptureData(t *testing.T, data []*metaFirstStartServingProcess) func() {
	t.Helper()
	var paused []*metaFirstStartServingProcess
	resumed := false
	resume := func() {
		if resumed {
			return
		}
		resumed = true
		for _, p := range paused {
			if err := p.signal(syscall.SIGCONT); err != nil {
				t.Errorf("resume owned Data child %s pid=%d: %v", p.spec.Label, p.processPID(), err)
			}
		}
		for _, p := range paused {
			deadline := time.Now().Add(3 * time.Second)
			for {
				p.assertAlive(t)
				raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", p.processPID()))
				if err != nil {
					t.Errorf("observe resumed owned Data %s: %v", p.spec.Label, err)
					break
				}
				if !bytes.Contains(raw, []byte("State:\tT")) && !bytes.Contains(raw, []byte("State:\tt")) {
					break
				}
				if time.Now().After(deadline) {
					t.Errorf("owned Data %s stayed stopped after CONT", p.spec.Label)
					break
				}
				time.Sleep(time.Millisecond)
			}
		}
	}
	t.Cleanup(resume)
	for _, p := range data {
		if p == nil || p.stopped || p.spec.Config.Role != "data" || p.processPID() == 0 {
			t.Fatal("member capture may pause only this fixture's owned running Data children")
		}
		p.assertAlive(t)
		if err := p.signal(syscall.SIGSTOP); err != nil {
			t.Fatalf("pause owned Data %s: %v", p.spec.Label, err)
		}
		paused = append(paused, p)
		deadline := time.Now().Add(3 * time.Second)
		for {
			p.assertAlive(t)
			raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", p.processPID()))
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(raw, []byte("State:\tT")) || bytes.Contains(raw, []byte("State:\tt")) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("owned Data %s did not enter STOP", p.spec.Label)
			}
			time.Sleep(time.Millisecond)
		}
	}
	return resume
}

// killMetaFirstStartServingProcess SIGKILLs ONLY this fixture's owned running
// child, unlike stop's graceful parent-EOF path. It waits for the real signal
// exit and proves every listener was released. A clean exit is an error.
func killMetaFirstStartServingProcess(t *testing.T, p *metaFirstStartServingProcess) {
	t.Helper()
	if p == nil || p.stopped || p.spec.Config.Role != "meta" {
		t.Fatal("SIGKILL requires this fixture's owned running Meta child")
	}
	p.stopped = true
	if p.external != nil {
		if err := p.external.stop(syscall.SIGKILL); err != nil {
			t.Fatalf("SIGKILL external Meta %s: %v", p.spec.Label, err)
		}
		select {
		case <-p.done:
		case <-time.After(12 * time.Second):
			t.Fatalf("external Meta %s did not exit after SIGKILL", p.spec.Label)
		}
		assertMetaFirstStartServingProcessLog(t, p.logPath)
		assertMetaFirstStartServingPortsFree(t, p.spec.Ports)
		return
	}
	if p.cmd == nil || p.cmd.Process == nil {
		t.Fatal("SIGKILL requires this fixture's owned running Meta child")
	}
	_ = p.stdin.Close()
	if err := p.cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL owned Meta %s: %v", p.spec.Label, err)
	}
	select {
	case <-p.done:
		if p.err == nil {
			t.Errorf("owned Meta %s exited cleanly instead of SIGKILL", p.spec.Label)
		}
	case <-time.After(12 * time.Second):
		t.Fatalf("owned Meta %s stayed running after SIGKILL", p.spec.Label)
	}
	assertMetaFirstStartServingProcessLog(t, p.logPath)
	assertMetaFirstStartServingPortsFree(t, p.spec.Ports)
}

func assertMetaFirstStartServingPortsFree(t *testing.T, ports []string) {
	t.Helper()
	for _, address := range ports {
		listener, err := net.Listen("tcp", address)
		if err != nil {
			t.Errorf("SIGKILLed Meta product retained listener %s: %v", address, err)
		} else {
			_ = listener.Close()
		}
	}
}

func assertMetaFirstStartServingProcessLog(t *testing.T, path string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Errorf("read joined child log %s: %v", path, err)
		return
	}
	if strings.Contains(string(raw), "WARNING: DATA RACE") || strings.Contains(string(raw), "race detected during execution") {
		t.Errorf("child race report retained in %s", path)
	}
}

func metaFirstStartServingStatus(client *http.Client, endpoint string) (cm.Status, error) {
	var out cm.Status
	response, err := client.Get(endpoint + "/replicaz")
	if err != nil {
		return out, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return out, fmt.Errorf("replicaz HTTP %d", response.StatusCode)
	}
	decoder := json.NewDecoder(io.LimitReader(response.Body, 64<<10))
	err = decoder.Decode(&out)
	return out, err
}

func waitMetaFirstStartServingLeader(t *testing.T, client *http.Client, nodes []*metaFirstStartServingProcess, sequence uint64, active bool, previousTerm uint64) (int, cm.Status) {
	t.Helper()
	deadline := time.Now().Add(40 * time.Second)
	last := make([]cm.Status, len(nodes))
	for time.Now().Before(deadline) {
		leader, converged := -1, true
		for i, p := range nodes {
			if p == nil || p.stopped {
				continue
			}
			p.assertAlive(t)
			status, err := metaFirstStartServingStatus(client, p.spec.Advertise)
			last[i] = status
			if err != nil || status.Last < sequence || status.Pending || status.Last != status.Committed || status.Committed != status.Applied {
				converged = false
			}
			if err == nil && status.Role == cm.Leader && status.Ready && status.Active == active && status.Term > previousTerm {
				leader = i
			}
			if !active && status.Active {
				t.Fatalf("Meta activated before activation release: %+v", status)
			}
		}
		if leader >= 0 && converged {
			for i, p := range nodes {
				if p != nil && !p.stopped && !sameMetaFirstStartServingApplicationCut(last[leader], last[i]) {
					converged = false
				}
			}
			if converged {
				return leader, last[leader]
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("Meta product did not reach active=%t seq=%d term>%d: %+v", active, sequence, previousTerm, last)
	return -1, cm.Status{}
}

func metaFirstStartServingRPC(t *testing.T, endpoint string, identity cluster.Config, access string) *cluster.RPCClient {
	t.Helper()
	rpc, err := cluster.DialRPC(t.Context(), endpoint+"/v1/control", cluster.RPCClientConfig{ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: access, SecretAccessKey: identity.Identities[access].SecretAccessKey})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rpc.Close() })
	return rpc
}

func assertMetaFirstStartServingHeld(t *testing.T, client *http.Client, nodes []*metaFirstStartServingProcess, leader int, identity cluster.Config) {
	t.Helper()
	for _, p := range nodes {
		p.assertAlive(t)
		for _, path := range []string{"/healthz", "/nodes/data-1/v1/data/objects/probe"} {
			response, err := client.Get(p.spec.Advertise + path)
			if err != nil {
				t.Fatal(err)
			}
			_ = response.Body.Close()
			if response.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("held %s %s HTTP=%d", p.spec.Label, path, response.StatusCode)
			}
		}
	}
	rpc := metaFirstStartServingRPC(t, nodes[leader].spec.Advertise, identity, "admin-ak")
	for _, method := range []string{"lookup", "create", writerlease.MethodList} {
		var result any
		err := rpc.Call(t.Context(), method, map[string]any{"parent": 1, "name": "held-must-not-exist"}, &result)
		var rpcErr *cluster.RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeUnavailable || rpcErr.Message != "Meta first-start serving authorization unavailable" {
			t.Fatalf("held %s did not reject at serving policy: %v", method, err)
		}
	}
}

func waitMetaFirstStartServingHealth(t *testing.T, client *http.Client, nodes []*metaFirstStartServingProcess, floor, previousTerm uint64) (int, cm.Status) {
	t.Helper()
	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) {
		for i, p := range nodes {
			if p == nil || p.stopped {
				continue
			}
			p.assertAlive(t)
			status, err := metaFirstStartServingStatus(client, p.spec.Advertise)
			if err != nil || !status.Active || status.Role != cm.Leader || status.Term <= previousTerm || status.Last < floor {
				continue
			}
			response, err := client.Get(p.spec.Advertise + "/healthz")
			if err != nil {
				continue
			}
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return i, status
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("Meta Files runtime did not become healthy after real FenceAll/BindAuthorityIdentity")
	return -1, cm.Status{}
}

// This is same-host mechanism evidence. The weighted source below is the real
// three-domain native helper, not a product operator drain. Its exact stopped
// native checkpoint is copied by the public executor for a same-cut source
// fence reopen and each target. Placement deliberately retains its original
// persisted identity; this does not qualify cross-path identity rebasing. The
// trusted operator's external proof-set digest is explicitly a fixture.
func TestMetaFirstStartServingWeightedToHashiCorpProcesses(t *testing.T) {
	runMetaFirstStartServingWeightedToHashiCorpProcesses(t, false)
}

// This opt-in lane exercises only public coordinator Steps for prepared,
// stop, fence, real external-command product Start, actual activation,
// authenticated whole-target collection, release_pending and serving.
// The source remains the original real weighted/native helper lifecycle;
// this does not qualify a full production source supervisor/operator drain.
func TestMetaInitializationTransitionRolloutProcesses(t *testing.T) {
	runMetaFirstStartServingWeightedToHashiCorpProcesses(t, true)
}

// This opt-in lane replaces the test coordinator helper with the real current
// product ELF invoked as `compactfs server migration-rollout step ...`. The
// source, target, external lifecycle commands and TLS/Authority services stay
// the same real processes; only the coordinator executable changes.
func TestMetaInitializationTransitionProductRolloutProcesses(t *testing.T) {
	if os.Getenv("CPFS_META_ROLLOUT_PRODUCT_BINARY") == "" {
		t.Skip("set CPFS_META_ROLLOUT_PRODUCT_BINARY to an already built current compactfs ELF")
	}
	runMetaFirstStartServingWeightedToHashiCorpProcesses(t, true)
}

func runMetaFirstStartServingWeightedToHashiCorpProcesses(t *testing.T, useCoordinator bool) {
	rootVariable := "COMPACTFS_META_FIRST_START_SERVING_ROOT"
	if useCoordinator {
		rootVariable = "COMPACTFS_META_INITIALIZATION_ROLLOUT_ROOT"
	}
	base := os.Getenv(rootVariable)
	if base == "" {
		t.Skip("set COMPACTFS_META_FIRST_START_SERVING_ROOT to an owned disk2/disk4 artifact directory")
	}
	base, err := filepath.Abs(base)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := filepath.EvalSymlinks(base)
	if err != nil || resolved != base || !(strings.HasPrefix(base, "/srv/compactfs-xfs/disk2/") || strings.HasPrefix(base, "/srv/compactfs-xfs/disk4/")) {
		t.Fatalf("artifact root must be an isolated symlink-free disk2/disk4 descendant: %s %v", base, err)
	}
	artifactPrefix := "meta-first-start-serving-"
	if useCoordinator {
		artifactPrefix = "meta-initialization-rollout-"
	}
	root, err := os.MkdirTemp(base, artifactPrefix)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("retained Meta product first-start evidence: %s", root)
	var rollout *metaInitializationTransitionRollout
	var sourceQuiesce cm.MigrationAdminResult
	sourceRoot := filepath.Join(root, "weighted-source")
	sourceAuthorityDirectory := filepath.Join(sourceRoot, "authority")
	metadataPath, indexPath := filepath.Join(sourceRoot, "namespace.db"), filepath.Join(sourceRoot, "placement.db")
	source := newPlacementPendingNode(t, sourceRoot, metadataPath, indexPath, meta.EngineBolt, true)
	format, err := fsformat.New(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := meta.EnsureFormat(source.ctx, source.namespace, format); err != nil {
		t.Fatal(err)
	}
	namespace, err := meta.OpenNamespace(source.ctx, source.namespace)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := namespace.Create(source.ctx, 1, "source-native-marker", meta.KindFile, 0o600, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := source.store.BindAuthorityIdentity(source.ctx); err != nil {
		t.Fatal(err)
	}
	oldLease, err := source.leases.Acquire(source.ctx, writerlease.Request{FileID: entry.Inode, WriterID: "source-writer", SessionID: "source-session", HandleID: "source-handle", Start: 0, End: 4096, TTL: 3 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if err := source.leases.Validate(source.ctx, oldLease); err != nil {
		t.Fatalf("source token was not valid before checkpoint: %v", err)
	}
	sourcePlacementIdentity := source.store.StorageIdentity()
	imageRaw, err := source.authority.CaptureAuthoritySnapshotImage(source.ctx)
	if err != nil {
		t.Fatal(err)
	}
	image, err := cm.DecodeAuthoritySnapshotImage(imageRaw)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "captured-source-image.bin"), imageRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	sourceCut := source.authority.Status()
	if len(image.Domains) != 3 || len(image.DomainApplied) != 3 || sourceCut.Last != image.Last || sourceCut.HeadHash != image.HeadHash {
		t.Fatalf("source image does not cover all real Meta domains: %+v", image.DomainApplied)
	}
	writerleasePath := filepath.Join(sourceRoot, "writerlease.snapshot.json")
	for _, domain := range image.Domains {
		if domain.Domain == writerlease.Domain {
			if err := os.WriteFile(writerleasePath, domain.Payload, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	source.close(t)
	manifest, err := cm.PlanAuthorityMigrationTo(sourceAuthorityDirectory, cm.EngineHashiCorpRaft, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	nativePath := filepath.Join(root, "native-migration.json")
	nativeSpecs := []cr.NativeMigrationDomainSpec{{Name: "namespace", SourcePath: metadataPath, Target: "namespace.db", Applied: image.DomainApplied["namespace"]}, {Name: "placement", SourcePath: indexPath, Target: "placement.db", Applied: image.DomainApplied["placement"]}, {Name: writerlease.Domain, SourcePath: writerleasePath, Target: "writerlease.snapshot.json", Applied: image.DomainApplied[writerlease.Domain]}}
	native, err := cr.PlanNativeMigrationFromAuthority(nativePath, sourceAuthorityDirectory, manifest.Destination, nativeSpecs, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	reopenNative := filepath.Join(root, "fence-source-native")
	if _, err := cr.ExecuteNativeMigration(nativePath, reopenNative); err != nil {
		t.Fatal(err)
	}
	source = newPlacementPendingNode(t, sourceRoot, filepath.Join(reopenNative, "namespace.db"), filepath.Join(reopenNative, "placement.db"), meta.EngineBolt, false)
	sameCut := func(status cm.Status) bool {
		return status.Last == sourceCut.Last && status.Committed == sourceCut.Committed && status.Applied == sourceCut.Applied && status.HeadHash == sourceCut.HeadHash && reflect.DeepEqual(status.DomainApplied, sourceCut.DomainApplied)
	}
	if !sameCut(source.authority.Status()) {
		t.Fatal("verified native copy changed the source application cut")
	}
	reopenedImageRaw, err := source.authority.CaptureAuthoritySnapshotImage(source.ctx)
	if err != nil {
		t.Fatal(err)
	}
	reopenedImage, err := cm.DecodeAuthoritySnapshotImage(reopenedImageRaw)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "reopened-source-image.bin"), reopenedImageRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	if len(image.Domains) != len(reopenedImage.Domains) {
		t.Fatal("source native domain set changed across verified copy reopen")
	}
	for i, d := range image.Domains {
		reopened := reopenedImage.Domains[i]
		if d.Version != reopened.Version || d.Domain != reopened.Domain || d.Applied != reopened.Applied {
			t.Fatal("source native domain metadata drifted")
		}
		switch d.Domain {
		case "namespace":
			for _, payload := range [][]byte{d.Payload, reopened.Payload} {
				if _, err := meta.CheckNamespaceSnapshot(source.ctx, bytes.NewReader(payload), meta.NamespaceExpectation{Domain: d.Domain, AppliedSequence: d.Applied}, meta.NamespaceLimits{}); err != nil {
					t.Fatal(err)
				}
			}
			before, err := namespacePayloadFingerprint(source.ctx, d.Payload)
			if err != nil {
				t.Fatal(err)
			}
			after, err := namespacePayloadFingerprint(source.ctx, reopened.Payload)
			if err != nil || before != after {
				t.Fatalf("complete namespace logical native state changed: before=%+v after=%+v err=%v", before, after, err)
			}
		case "placement":
			candidate := filepath.Join(root, "reopened-placement-payload.db")
			if err := os.WriteFile(candidate, reopened.Payload, 0o600); err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256(d.Payload)
			if source.store.StorageIdentity() != sourcePlacementIdentity {
				t.Fatal("verified source copy changed placement identity")
			}
			if _, err := clusterstore.VerifySnapshotRebase(source.ctx, d.Payload, candidate, clusterstore.SnapshotExpectation{AppliedSequence: d.Applied, StorageIdentity: sourcePlacementIdentity, SourceStorageIdentity: sourcePlacementIdentity, Bytes: int64(len(d.Payload)), SHA256: hex.EncodeToString(sum[:])}, metaPlacementSnapshotLimits()); err != nil {
				t.Fatalf("complete placement logical native state changed: %v", err)
			}
		case writerlease.Domain:
			if !bytes.Equal(d.Payload, reopened.Payload) {
				t.Fatal("exact writerlease participant payload changed across source copy reopen")
			}
		default:
			t.Fatalf("unverified source domain %s", d.Domain)
		}
	}
	fence := cm.MigrationFence{Format: "compactfs-authority-migration-fence", FormatVersion: 1, MigrationID: strings.Repeat("a", 32), AuthorityMigrationID: manifest.MigrationID, NativeMigrationID: native.MigrationID, Destination: manifest.Destination, Source: manifest.Source}
	membership, err := source.authority.CaptureWeightedSourceMembershipEvidence(source.ctx, manifest, fence.MigrationID, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	membershipPath := filepath.Join(root, "source-membership.json")
	if err := cm.PublishWeightedSourceMembershipEvidence(membershipPath, manifest, membership); err != nil {
		t.Fatal(err)
	}
	if useCoordinator {
		sourceQuiesce = metaInitializationTransitionFence(t, source, fence)
	} else {
		if err := source.authority.InstallMigrationFence(source.ctx, fence); err != nil {
			t.Fatal(err)
		}
	}
	if !sameCut(source.authority.Status()) {
		t.Fatal("source fence changed its application cut")
	}
	source.close(t)
	if _, err := cr.PlanNativeMigrationFromAuthority(nativePath, sourceAuthorityDirectory, manifest.Destination, nativeSpecs, time.Now().UTC()); err != nil {
		t.Fatalf("original native checkpoint drifted: %v", err)
	}
	for _, domain := range native.Domains {
		raw, err := os.ReadFile(domain.SourcePath)
		if err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(domain.SourcePath)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(raw)
		if int64(len(raw)) != domain.Size || hex.EncodeToString(sum[:]) != domain.SHA256 || uint32(info.Mode().Perm()) != domain.Mode {
			t.Fatalf("original native checkpoint differs from real manifest: %s", domain.SourcePath)
		}
	}
	identity := cluster.Config{Version: cluster.ProtocolVersion, Role: "meta", ClusterID: sourceCut.ClusterID, Incarnation: sourceCut.Incarnation, AuthEpoch: sourceCut.Epoch, NodeID: "meta", MetaNodeID: "meta", MetaServer: "http://127.0.0.1:1", Namespaces: map[string]string{"": ""}, Identities: map[string]cluster.Identity{
		"client": {Principal: "client", Roles: []string{"client"}, SecretAccessKey: strings.Repeat("c", 32)}, "admin-ak": {Principal: "operator", Roles: []string{"admin"}, SecretAccessKey: strings.Repeat("a", 32)},
	}, NodeKeys: map[string]cluster.NodeKeys{}, DataNodeIDs: []string{"data-1", "data-2", "data-3"}}
	for i, id := range identity.DataNodeIDs {
		identity.Identities[id] = cluster.Identity{Principal: id, Roles: []string{"node"}, SecretAccessKey: strings.Repeat(fmt.Sprint(i+4), 32)}
		identity.NodeKeys[id] = cluster.NodeKeys{TokenKey: strings.Repeat(fmt.Sprint(i+1), 32), SecretKey: strings.Repeat(fmt.Sprint(i+4), 32), ReceiptKey: strings.Repeat(fmt.Sprint(i+7), 32)}
	}

	imageDirectory := filepath.Join(root, "image")
	if err := os.Mkdir(imageDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	artifact, err := cm.PublishAuthoritySnapshotImageArtifact(imageDirectory, manifest, imageRaw, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{"meta-1", "meta-2", "meta-3"}
	// The add-voter lane deliberately keeps the migrated target at three
	// members. The membership plan authorizes one or more plan-added processes,
	// but the immutable hashicorp-target.json and its conversion receipt remain
	// the original three-member target.
	addVoter := !useCoordinator && os.Getenv(metaMigratedAddVoterEnv) == "1"
	allMetaIDs := append([]string(nil), ids...)
	var addedVoterIDs []string
	if addVoter {
		addedVoterIDs = metaMigratedAddVoterIDs(t)
		allMetaIDs = append(allMetaIDs, addedVoterIDs...)
	}
	tlsFixture := writeMetaHashiCorpTLS(t, filepath.Join(root, "tls"), allMetaIDs)
	roots, states := map[string]string{}, map[string]string{}
	var targetMembers []cm.HashiCorpTargetMember
	var raftMembers []cluster.HashicorpConsensusMember
	var consensusMembers []cluster.ConsensusMember
	httpAddresses := make([]string, len(allMetaIDs))
	for i, id := range allMetaIDs {
		httpAddresses[i] = backupFreeAddress(t)
		raftAddress := backupFreeAddress(t)
		raftMembers = append(raftMembers, cluster.HashicorpConsensusMember{ID: id, Address: raftAddress})
		consensusMembers = append(consensusMembers, cluster.ConsensusMember{ID: id, Endpoint: "http://" + httpAddresses[i], Weight: 1, Priority: 100})
		if i >= len(ids) {
			continue
		}
		targetMembers = append(targetMembers, cm.HashiCorpTargetMember{NodeID: id, Address: raftAddress, PeerNodeID: "raft:" + id, Incarnation: identity.Incarnation, Epoch: identity.AuthEpoch, CertificateFingerprint: tlsFixture.pins[id]})
		roots[id] = filepath.Join(root, id, "authority")
		states[id] = filepath.Join(roots[id], "hashicorp")
	}
	bootstrapRaftMembers := raftMembers[:len(ids)]
	target, err := cm.NewHashiCorpTargetManifest(manifest, identity.ClusterID, "meta-first-start-serving-target", 2, identity.AuthEpoch, targetMembers, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	nativeRaw, err := json.Marshal(native)
	if err != nil {
		t.Fatal(err)
	}
	nativeSum := sha256.Sum256(nativeRaw)
	var domains []cm.AuthorityConversionDomain
	for _, domain := range native.Domains {
		domains = append(domains, cm.AuthorityConversionDomain{Domain: domain.Name, Applied: domain.Applied, Bytes: domain.Size, Mode: domain.Mode, SHA256: domain.SHA256})
	}
	receipt, err := cm.NewAuthorityConversionReceipt(manifest, fence, membership, artifact, image, hex.EncodeToString(nativeSum[:]), domains, target, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	receiptPath := filepath.Join(root, "conversion-receipt.json")
	if err := cm.PublishAuthorityConversionReceipt(receiptPath, receipt); err != nil {
		t.Fatal(err)
	}
	if err := cm.PrepareHashiCorpAuthorityRootSet(sourceAuthorityDirectory, target, roots, filepath.Join(root, "root-quarantine")); err != nil {
		t.Fatal(err)
	}
	seed, err := cm.PrepareHashiCorpAuthoritySeed(cm.HashiCorpAuthoritySeedSpec{Authority: manifest, Target: target, SourceDirectory: sourceAuthorityDirectory, SourceFenceID: fence.MigrationID,
		SourceMembershipPath: membershipPath, ConversionReceiptPath: receiptPath, ImageDir: imageDirectory, Destinations: states, Quarantine: filepath.Join(root, "seed-quarantine"), Inventory: filepath.Join(root, "seed-inventory.json")})
	if err != nil {
		t.Fatal(err)
	}
	seedSHA, err := cm.HashiCorpAuthoritySeedInventorySHA256(target, seed)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	sidecars := map[string]cm.HashiCorpFirstStartRestore{}
	for _, id := range ids {
		sidecar, err := cm.BuildHashiCorpFirstStartRestore(manifest, target, receipt, seed, id, now)
		if err != nil {
			t.Fatal(err)
		}
		if err := cm.PublishHashiCorpFirstStartRestore(cm.HashiCorpFirstStartRestorePath(roots[id]), sidecar); err != nil {
			t.Fatal(err)
		}
		sidecars[id] = sidecar
	}
	bundle, err := cm.BuildHashiCorpFirstStartRestoreBundle(manifest, target, receipt, seed, sidecars, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := cm.PublishHashiCorpFirstStartRestoreBundle(filepath.Join(root, "restore-bundle.json"), bundle); err != nil {
		t.Fatal(err)
	}
	bundleRaw, err := cm.MarshalHashiCorpFirstStartRestoreBundle(bundle)
	if err != nil {
		t.Fatal(err)
	}
	bundleSum := sha256.Sum256(bundleRaw)
	hold, err := cm.BuildHashiCorpFirstStartActivationHoldWithServingHistory(fence.MigrationID, manifest, target, hex.EncodeToString(bundleSum[:]), seedSHA, now, "meta")
	if err != nil {
		t.Fatal(err)
	}
	if hold.ServingProtocolVersion != 2 {
		t.Fatal("actual meta fixture did not opt into durable serving history protocol")
	}
	if !useCoordinator {
		for _, id := range ids {
			if err := cm.PublishHashiCorpFirstStartActivationHold(roots[id], hold); err != nil {
				t.Fatal(err)
			}
			if err := cm.PublishHashiCorpFirstStartServingHold(roots[id], id, "meta"); err != nil {
				t.Fatal(err)
			}
		}
	}
	toml := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(toml, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	gatewayURL := "http://" + backupFreeAddress(t)
	writeConfig := func(name string, cfg cluster.Config) string {
		t.Helper()
		if err := cfg.Validate(); err != nil {
			t.Fatalf("%s config: %v", name, err)
		}
		raw, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(root, name+".json")
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	for i, id := range allMetaIDs {
		identity.Identities["replica-"+id] = cluster.Identity{Principal: id, Roles: []string{"meta"}, SecretAccessKey: strings.Repeat(fmt.Sprint(i+1), 32)}
	}
	metaURLs := make([]string, len(allMetaIDs))
	for i := range allMetaIDs {
		metaURLs[i] = "http://" + httpAddresses[i]
	}
	identity.MetaServer, identity.MetaServers = metaURLs[0], metaURLs
	var addVoterPlanPath string
	var addedVoterSpecs []metaFirstStartServingSpec
	var addedVoterNodes []*metaFirstStartServingProcess
	runtimeConfigPaths := make(map[string]string, len(allMetaIDs))
	if addVoter {
		// Author the same revision-1 plan every process receives. The plan's
		// bootstrap set is the original three voters; its target set adds every
		// requested plan member with a complete producer identity. The target
		// manifest and conversion receipt above stay untouched at three members.
		planAuthor := identity
		planAuthor.ReplicaID, planAuthor.ReplicaAccessKeyID = ids[0], "replica-"+ids[0]
		planAuthor.ReplicaSecretAccessKey = planAuthor.Identities[planAuthor.ReplicaAccessKeyID].SecretAccessKey
		planAuthor.Consensus = &cluster.ConsensusConfig{Version: 1, GroupID: target.GroupID, Generation: target.Generation, Members: consensusMembers}
		planAuthorPath := writeConfig("membership-plan-author", planAuthor)
		addVoterPlanPath = filepath.Join(root, "membership-plan", "membership-plan.json")
		publishMetaMigratedAddVoterPlan(t, planAuthorPath, addVoterPlanPath, target, identity, bootstrapRaftMembers, raftMembers, tlsFixture.pins)
	}
	specs := make([]metaFirstStartServingSpec, len(ids))
	nodes := make([]*metaFirstStartServingProcess, len(ids))
	for i, id := range ids {
		nativeRoot := filepath.Join(root, id, "native")
		if _, err := cr.ExecuteNativeMigration(nativePath, nativeRoot); err != nil {
			t.Fatal(err)
		}
		cfg := identity
		cfg.ReplicaID, cfg.ReplicaAccessKeyID = id, "replica-"+id
		cfg.ReplicaSecretAccessKey = cfg.Identities[cfg.ReplicaAccessKeyID].SecretAccessKey
		cfg.Consensus = &cluster.ConsensusConfig{Version: 1, GroupID: target.GroupID, Generation: target.Generation, Engine: "hashicorp-raft", Members: consensusMembers, Hashicorp: &cluster.HashicorpConsensusConfig{GroupID: target.GroupID, Generation: target.Generation, Bind: raftMembers[i].Address, Advertise: raftMembers[i].Address, Members: bootstrapRaftMembers, MembershipPlanFile: addVoterPlanPath, CAFile: tlsFixture.caFile, CertificateFile: tlsFixture.certFiles[i], PrivateKeyFile: tlsFixture.keyFiles[i], ServerName: "127.0.0.1", PeerCertificates: tlsFixture.pins}}
		configPath := writeConfig(id, cfg)
		runtimeConfigPaths[id] = configPath
		args := []string{"meta", "-c", toml, "--cluster-config", configPath, "--listen", httpAddresses[i], "--advertise", metaURLs[i], "--metadata", filepath.Join(nativeRoot, "namespace.db"), "--metadata-engine", meta.EngineBolt, "--cluster-index", filepath.Join(nativeRoot, "placement.db"), "--authority-directory", roots[id], "--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local", "--chunk-size", "64KiB", "--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false", "--gw", gatewayURL}
		if addVoter {
			args = append(args, "--consensus-engine", "hashicorp-raft", "--hashicorp-bind", raftMembers[i].Address, "--hashicorp-advertise", raftMembers[i].Address,
				"--hashicorp-ca-file", tlsFixture.caFile, "--hashicorp-certificate-file", tlsFixture.certFiles[i], "--hashicorp-private-key-file", tlsFixture.keyFiles[i],
				"--hashicorp-server-name", "127.0.0.1", "--hashicorp-members", hashicorpConsensusVoterSpec(bootstrapRaftMembers),
				"--hashicorp-peer-certificates", strings.Join(hashicorpPins(tlsFixture, allMetaIDs), ","), "--hashicorp-membership-plan", addVoterPlanPath)
		}
		specs[i] = metaFirstStartServingSpec{Config: cfg, Args: args, Label: id, Advertise: metaURLs[i], Ports: []string{httpAddresses[i], raftMembers[i].Address},
			TargetStop: os.Getenv(metaStartedRollbackFullEnv) == "1", AuthorityDirectory: roots[id]}
		if !useCoordinator {
			nodes[i] = startMetaFirstStartServingRuntimeProcess(t, root, specs[i])
		}
	}
	if addVoter {
		addedVoterSpecs = make([]metaFirstStartServingSpec, len(addedVoterIDs))
		addedVoterNodes = make([]*metaFirstStartServingProcess, len(addedVoterIDs))
		for j, id := range addedVoterIDs {
			index := len(ids) + j
			memberRoot := filepath.Join(root, id)
			memberNative := filepath.Join(memberRoot, "native")
			if err := os.MkdirAll(memberNative, 0o700); err != nil {
				t.Fatal(err)
			}
			cfg := identity
			cfg.ReplicaID, cfg.ReplicaAccessKeyID = id, "replica-"+id
			cfg.ReplicaSecretAccessKey = cfg.Identities[cfg.ReplicaAccessKeyID].SecretAccessKey
			hashicorp := &cluster.HashicorpConsensusConfig{GroupID: target.GroupID, Generation: target.Generation, Bind: raftMembers[index].Address, Advertise: raftMembers[index].Address,
				Members: bootstrapRaftMembers, MembershipPlanFile: addVoterPlanPath, CAFile: tlsFixture.caFile, CertificateFile: tlsFixture.certFiles[index],
				PrivateKeyFile: tlsFixture.keyFiles[index], ServerName: "127.0.0.1", PeerCertificates: tlsFixture.pins}
			cfg.Consensus = &cluster.ConsensusConfig{Version: 1, GroupID: target.GroupID, Generation: target.Generation, Engine: "hashicorp-raft", Members: consensusMembers, Hashicorp: hashicorp}
			configPath := writeConfig(id, cfg)
			runtimeConfigPaths[id] = configPath
			args := []string{"meta", "-c", toml, "--cluster-config", configPath, "--listen", httpAddresses[index], "--advertise", metaURLs[index], "--metadata", filepath.Join(memberNative, "namespace.db"), "--metadata-engine", meta.EngineBolt, "--cluster-index", filepath.Join(memberNative, "placement.db"), "--authority-directory", filepath.Join(memberRoot, "authority"), "--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local", "--chunk-size", "64KiB", "--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false", "--gw", gatewayURL,
				"--consensus-engine", "hashicorp-raft", "--hashicorp-bind", raftMembers[index].Address, "--hashicorp-advertise", raftMembers[index].Address,
				"--hashicorp-ca-file", tlsFixture.caFile, "--hashicorp-certificate-file", tlsFixture.certFiles[index], "--hashicorp-private-key-file", tlsFixture.keyFiles[index],
				"--hashicorp-server-name", "127.0.0.1", "--hashicorp-members", hashicorpConsensusVoterSpec(bootstrapRaftMembers),
				"--hashicorp-peer-certificates", strings.Join(hashicorpPins(tlsFixture, allMetaIDs), ","), "--hashicorp-membership-plan", addVoterPlanPath, "--hashicorp-join-existing"}
			addedVoterSpecs[j] = metaFirstStartServingSpec{Config: cfg, Args: args, Label: id, Advertise: metaURLs[index], Ports: []string{httpAddresses[index], raftMembers[index].Address}}
			initial := addedVoterSpecs[j]
			initialCfg := cfg
			initialHashicorp := *hashicorp
			initialHashicorp.JoinExisting = true
			initialCfg.Consensus = &cluster.ConsensusConfig{Version: 1, GroupID: target.GroupID, Generation: target.Generation, Engine: "hashicorp-raft", Members: consensusMembers, Hashicorp: &initialHashicorp}
			initial.Config = initialCfg
			addedVoterNodes[j] = startMetaFirstStartServingRuntimeProcess(t, root, initial)
		}
	}
	// The third native manifest file is the actual WAL-only writerlease
	// participant payload. Its copied bytes are evidence; the product manager
	// reconstructs from Authority snapshot/WAL, never from this evidence file.
	dataNodes := make([]*metaFirstStartServingProcess, len(identity.DataNodeIDs))
	dataSpecs := make([]metaFirstStartServingSpec, len(identity.DataNodeIDs))
	for i, id := range identity.DataNodeIDs {
		keys := identity.NodeKeys[id]
		cfg := cluster.Config{Version: cluster.ProtocolVersion, Role: "data", ClusterID: identity.ClusterID, Incarnation: identity.Incarnation, AuthEpoch: identity.AuthEpoch, NodeID: id, MetaNodeID: identity.MetaNodeID, MetaServer: identity.MetaServer, MetaServers: metaURLs, AccessKeyID: id, SecretAccessKey: identity.Identities[id].SecretAccessKey, OwnKeys: &keys}
		address := backupFreeAddress(t)
		configPath := writeConfig(id, cfg)
		args := []string{"data", "-c", toml, "--cluster-config", configPath, "--listen", address, "--advertise", "http://" + address, "--directory", filepath.Join(root, id), "--heartbeat", "40ms", "--request-timeout", "10s", "--gw", gatewayURL}
		dataSpecs[i] = metaFirstStartServingSpec{Config: cfg, Args: args, Label: id, Advertise: "http://" + address, Ports: []string{address}}
		if !useCoordinator {
			dataNodes[i] = startMetaFirstStartServingRuntimeProcess(t, root, dataSpecs[i])
		}
	}
	if useCoordinator {
		endpoints := map[string]string{}
		for i, id := range ids {
			endpoints[id] = specs[i].Advertise
		}
		rollout = newMetaInitializationTransitionRollout(t, root, sourceAuthorityDirectory, nativePath, imageDirectory, membershipPath, receiptPath, manifest, target, fence, sourceQuiesce, roots, states, endpoints, identity, func() {
			for i := range specs {
				nodes[i] = startMetaFirstStartServingRuntimeProcess(t, root, specs[i])
			}
			for i := range dataSpecs {
				dataNodes[i] = startMetaFirstStartServingRuntimeProcess(t, root, dataSpecs[i])
			}
		})
		hold = rollout.start(t)
	} else if addVoter && os.Getenv(metaMigratedStartedRollbackEnv) == "1" {
		// The four-member started-rollback lane only needs the durable
		// product configuration paths and admin identity that the real
		// started-rollback CLI stages consume. It deliberately does not run
		// the legacy Step/Start lifecycle: all four real Meta processes are
		// already owned by this fixture.
		rollout = newMetaMigratedStartedRollbackRollout(t, root, sourceAuthorityDirectory, nativePath, imageDirectory, membershipPath, receiptPath, manifest, target, roots, states, runtimeConfigPaths, identity)
	}
	httpClient := &http.Client{Transport: metaRestartTransport(), Timeout: 500 * time.Millisecond}
	t.Cleanup(httpClient.CloseIdleConnections)
	receiptSHA, err := cm.AuthorityConversionReceiptSHA256(receipt)
	if err != nil {
		t.Fatal(err)
	}
	holdSHA, err := cm.HashiCorpFirstStartActivationHoldSHA256(hold)
	if err != nil {
		t.Fatal(err)
	}
	// A history result carries the exact local typed observation. The input
	// request and actual owner remain their original v1 schemas.
	assertCaptureServingHistory := func(label, node string, got *cm.HashiCorpFirstStartServingHistory, attempted, granted bool) {
		t.Helper()
		local, err := cm.ReadHashiCorpFirstStartServingHistory(t.Context(), roots[node], node, "meta")
		if err != nil || got == nil || !reflect.DeepEqual(*got, local) {
			t.Fatalf("meta captured history differs from exact local Read label=%s node=%s: captured=%+v local=%+v err=%v", label, node, got, local, err)
		}
		originRaw, err := os.ReadFile(cm.HashiCorpFirstStartServingHistoryOriginPath(roots[node]))
		if err != nil {
			t.Fatal(err)
		}
		originSum := sha256.Sum256(originRaw)
		leafRaw, err := os.ReadFile(cm.HashiCorpFirstStartServingHoldPath(roots[node]))
		if err != nil {
			t.Fatal(err)
		}
		leafSum := sha256.Sum256(leafRaw)
		initialBootstrapSHA := ""
		for _, member := range seed.Members {
			if member.NodeID == node {
				initialBootstrapSHA = member.BootstrapSHA256
			}
		}
		if local.Version != 1 || local.NodeID != node || local.AuthorityService != "meta" ||
			local.OriginSHA256 != hex.EncodeToString(originSum[:]) || local.ActivationHoldSHA256 != holdSHA ||
			local.ServingHoldSHA256 != hex.EncodeToString(leafSum[:]) || local.SeedInventorySHA256 != seedSHA ||
			initialBootstrapSHA == "" || local.BootstrapSHA256 != initialBootstrapSHA ||
			local.AuthorizationAttempted != attempted || local.Granted != granted || (!attempted && local.AuthorizationSHA256 != "") {
			t.Fatalf("meta captured history lost initial bootstrap/static/attempt binding label=%s node=%s: %+v", label, node, local)
		}
	}
	captureRequest := cm.ProductInitializationCaptureRequest{Version: cm.ProductInitializationCaptureVersion, AuthorityService: "meta", RolloutMigrationID: fence.MigrationID, TargetDigest: target.TargetDigest, ReceiptSHA256: receiptSHA, ActivationHoldSHA256: holdSHA, SourceImageSHA256: cm.AuthoritySnapshotImageSHA256(imageRaw), SourceImage: imageRaw, Limits: raftstore.ObservationLimits{Records: raftstore.MaxObservationRecords, Bytes: raftstore.MaxObservationBytes}}
	captureRequestRaw, err := cm.MarshalProductInitializationCaptureRequest(captureRequest)
	if err != nil {
		t.Fatal(err)
	}
	captureMetadata := captureRequest
	captureMetadata.SourceImage = nil
	captureMetadataRaw, err := json.Marshal(captureMetadata)
	if err != nil {
		t.Fatal(err)
	}
	captureMetadataPath := filepath.Join(root, "capture-init-request.json")
	if err := os.WriteFile(captureMetadataPath, captureMetadataRaw, 0600); err != nil {
		t.Fatal(err)
	}
	leader, _ := waitMetaFirstStartServingLeader(t, httpClient, nodes, image.Last, false, 0)
	assertMetaFirstStartServingHeld(t, httpClient, nodes, leader, identity)
	captureRPC := metaFirstStartServingCaptureRPC(t, specs[leader].Advertise, identity, "admin-ak")
	var prematureCapture json.RawMessage
	if err := captureRPC.Call(t.Context(), cm.MethodMigrationCaptureInit, json.RawMessage(captureRequestRaw), &prematureCapture); err == nil || len(prematureCapture) != 0 {
		t.Fatalf("uninitialized held product supplied capture: %s %v", prematureCapture, err)
	}
	var prematureEffects json.RawMessage
	if err := captureRPC.Call(t.Context(), cm.MethodMigrationCaptureInitEffects, json.RawMessage(captureRequestRaw), &prematureEffects); err == nil || len(prematureEffects) != 0 {
		t.Fatalf("effects capture admitted before actual Meta initialization: %v", err)
	}
	// The exact method bypass reaches its own admin authorization even while
	// business calls remain held; an ordinary authenticated client is refused.
	nonadminCapture := metaFirstStartServingCaptureRPC(t, specs[leader].Advertise, identity, "client")
	var deniedCapture json.RawMessage
	deniedErr := nonadminCapture.Call(t.Context(), cm.MethodMigrationCaptureInit, json.RawMessage(captureRequestRaw), &deniedCapture)
	var deniedRPC *cluster.RPCError
	if !errors.As(deniedErr, &deniedRPC) || deniedRPC.Code != cluster.CodePermissionDenied || len(deniedCapture) != 0 {
		t.Fatalf("non-admin capture admitted or masked by business hold: %v", deniedErr)
	}

	var deniedEffects json.RawMessage
	deniedEffectsErr := nonadminCapture.Call(t.Context(), cm.MethodMigrationCaptureInitEffects, json.RawMessage(captureRequestRaw), &deniedEffects)
	if !errors.As(deniedEffectsErr, &deniedRPC) || deniedRPC.Code != cluster.CodePermissionDenied || len(deniedEffects) != 0 {
		t.Fatalf("non-admin effects capture admitted or masked by hold: %v", deniedEffectsErr)
	}

	for _, p := range nodes {
		status, err := metaFirstStartServingStatus(httpClient, p.spec.Advertise)
		if err != nil || !sameCut(status) {
			t.Fatalf("held pre-release target changed application cut: %+v %v", status, err)
		}
	}
	var resumeActivationTransition func(string)
	if useCoordinator {
		resumeActivationTransition = rollout.activation(t)
	} else {
		resumeActivationTransition = metaFirstStartPrepareActivationTransition(t, root, manifest, target, ids, roots, states, receiptPath, imageDirectory, hold)
	}
	completedPath := filepath.Join(root, "completed-inventory.json")
	completed, err := cm.LoadHashiCorpTargetStateInventory(completedPath, target)
	if err != nil {
		t.Fatal(err)
	}
	if err := cm.PublishHashiCorpTargetStateInventory(completedPath, target, completed); err != nil {
		t.Fatal(err)
	}
	completedSHA, err := cm.HashiCorpTargetStateInventorySHA256(target, completed)
	if err != nil {
		t.Fatal(err)
	}
	releaseAt, err := time.Parse(time.RFC3339, hold.CreatedAt)
	if err != nil {
		t.Fatal(err)
	}
	if !useCoordinator {
		for _, id := range ids {
			if err := cm.PublishHashiCorpConversionEvidence(roots[id], manifest, target, receiptPath, completedPath); err != nil {
				t.Fatal(err)
			}
			if err := cm.PublishHashiCorpFirstStartActivationRelease(roots[id], hold, completedSHA, releaseAt); err != nil {
				t.Fatal(err)
			}
		}
	}
	leader, completeStatus := waitMetaFirstStartServingLeader(t, httpClient, nodes, image.Last, true, 0)
	if complete, err := cm.HashiCorpFirstStartActivationCompleted(roots[ids[leader]]); err != nil || !complete {
		t.Fatalf("real leader has no durable Complete: %t %v", complete, err)
	}
	// Complete is before Meta's separate service assembly. Wait for the real
	// lease fence and placement bind while every external business entry is held.
	deadline := time.Now().Add(20 * time.Second)
	var initializedStatus cm.Status
	initialized := false
	for time.Now().Before(deadline) {
		nodes[leader].assertAlive(t)
		initializedStatus, err = metaFirstStartServingStatus(httpClient, specs[leader].Advertise)
		if err == nil && initializedStatus.Active && initializedStatus.Ready && initializedStatus.Role == cm.Leader && initializedStatus.DomainApplied[writerlease.Domain] > image.DomainApplied[writerlease.Domain] && initializedStatus.DomainApplied["placement"] > image.DomainApplied["placement"] {
			initialized = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !initialized {
		t.Fatalf("real Meta initialization did not FenceAll/BindIdentity: source=%+v after=%+v", image.DomainApplied, initializedStatus)
	}
	assertMetaFirstStartServingHeld(t, httpClient, nodes, leader, identity)
	// Exercise the actual operator CLI/client against the real held product.
	// It supplies the original image locally, never a pathname for server reads.
	adminConfig := cluster.Config{Version: cluster.ProtocolVersion, Role: "admin", ClusterID: identity.ClusterID, Incarnation: identity.Incarnation, AuthEpoch: identity.AuthEpoch, MetaNodeID: identity.MetaNodeID, MetaServer: specs[leader].Advertise, AccessKeyID: "admin-ak", SecretAccessKey: identity.Identities["admin-ak"].SecretAccessKey}
	adminConfigPath := writeConfig("capture-admin", adminConfig)
	captureEvidencePath := filepath.Join(root, "product-initialization-capture.json")
	var captureCommand Command
	if err := captureCommand.Init("migration-fence", "capture-init", "--config=", "--cluster-config", adminConfigPath, "--service", "meta", "--server", specs[leader].Advertise, "--request-file", captureMetadataPath, "--image-file", filepath.Join(root, "captured-source-image.bin"), "--evidence-file", captureEvidencePath); err != nil {
		t.Fatal(err)
	}
	captureDeadline := time.Now().Add(20 * time.Second)
	var capture cm.ProductInitializationCapture
	var captureErr error
	var captureOutput bytes.Buffer
	for time.Now().Before(captureDeadline) {
		captureOutput.Reset()
		captureCtx, stopCapture := context.WithTimeout(t.Context(), 5*time.Second)
		captureErr = captureCommand.migrationFence.run(captureCtx, &captureOutput)
		stopCapture()
		if captureErr == nil {
			capture, captureErr = cm.DecodeProductInitializationCapture(captureOutput.Bytes())
			break
		}
		nodes[leader].assertAlive(t)
		time.Sleep(25 * time.Millisecond)
	}
	if captureErr != nil || capture.SHA256 == "" {
		t.Fatalf("real initialized held Meta capture failed: %v", captureErr)
	}
	if capture.Version != cm.ProductInitializationCaptureHistoryVersion {
		t.Fatalf("history protocol Meta capture returned wrong result version: %d", capture.Version)
	}
	assertCaptureServingHistory("initial", ids[leader], capture.Binding.ServingHistory, false, false)
	if capture.AuthorityService != "meta" || capture.Owner.NodeID != ids[leader] || capture.Owner.ClusterID != identity.ClusterID || capture.Owner.Incarnation != identity.Incarnation || capture.Owner.Epoch != identity.AuthEpoch || capture.Owner.Term != capture.Live.Term || capture.Owner.Activation != capture.Live.Activation || !capture.Owner.MetaFenceAll || !capture.Owner.MetaAuthorityBound || !capture.Owner.MetaServicesOpened || capture.Owner.AuthBootstrapped || !capture.Live.Active || !capture.Live.Ready {
		t.Fatalf("capture is not actual current Meta owner: %+v", capture.Owner)
	}
	if capture.Binding.RolloutMigrationID != fence.MigrationID || capture.Binding.TargetDigest != target.TargetDigest || capture.Binding.ReceiptSHA256 != receiptSHA || capture.Binding.ActivationHoldSHA256 != holdSHA || capture.Binding.CompletedInventorySHA256 != completedSHA || capture.Durable.Native.SourceImageSHA256 != captureRequest.SourceImageSHA256 || capture.Durable.Native.SourceLast != image.Last || len(capture.Durable.Native.Domains) != 3 || capture.Live.Last < initializedStatus.Last {
		t.Fatalf("capture source/target/cut binding changed: %+v", capture.Binding)
	}
	completeRaw, err := os.ReadFile(cm.HashiCorpFirstStartActivationCompletePath(roots[ids[leader]]))
	if err != nil {
		t.Fatal(err)
	}
	completeSum := sha256.Sum256(completeRaw)
	if capture.Binding.ActivationCompleteSHA256 != hex.EncodeToString(completeSum[:]) {
		t.Fatal("capture did not bind original durable Complete bytes")
	}
	captureSaved, err := os.ReadFile(captureEvidencePath)
	if err != nil || !bytes.Equal(captureSaved, captureOutput.Bytes()) || bytes.Contains(captureSaved, []byte(`"source_image":`)) {
		t.Fatal("CLI did not retain only sanitized capture evidence")
	}
	for _, id := range ids {
		if _, err := os.Lstat(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id])); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("capture created serving authorization for %s: %v", id, err)
		}
	}
	assertMetaFirstStartServingHeld(t, httpClient, nodes, leader, identity)
	postInitClient := metaFirstStartServingCaptureRPC(t, specs[leader].Advertise, identity, "client")
	var postInitDenied json.RawMessage
	postInitErr := postInitClient.Call(t.Context(), cm.MethodMigrationCaptureInit, json.RawMessage(captureRequestRaw), &postInitDenied)
	var postInitRPC *cluster.RPCError
	if !errors.As(postInitErr, &postInitRPC) || postInitRPC.Code != cluster.CodePermissionDenied || len(postInitDenied) != 0 {
		t.Fatalf("active held Files admitted non-admin capture: %v", postInitErr)
	}
	adminCapture := metaFirstStartServingCaptureRPC(t, specs[leader].Advertise, identity, "admin-ak")
	for _, method := range []string{"lookup", "create", cm.MethodMigrationCaptureInit + ".unknown", cm.MethodMigrationCaptureInitEffects + ".unknown"} {
		var held any
		err := adminCapture.Call(t.Context(), method, map[string]any{"parent": 1, "name": "admin-held-must-not-exist"}, &held)
		var unavailable *cluster.RPCError
		if !errors.As(err, &unavailable) || unavailable.Code != cluster.CodeUnavailable || unavailable.Message != "Meta first-start serving authorization unavailable" {
			t.Fatalf("admin ordinary/unknown method escaped hold %s: %v", method, err)
		}
	}
	t.Logf("real held Meta capture owner=%s term=%d activation=%d digest=%s source=%s target=%s; no serving grant", capture.Owner.NodeID, capture.Owner.Term, capture.Owner.Activation, capture.SHA256, captureRequest.SourceImageSHA256, target.TargetDigest)
	// A separate schema proves the narrow application effects in the same
	// actual owner window. The original capture method above returns explicit
	// history result v2 while its request and owner keep their v1 schemas.
	effectsEvidencePath := filepath.Join(root, "product-initialization-effects.json")
	var effectsCommand Command
	if err := effectsCommand.Init("migration-fence", "capture-init-effects", "--config=", "--cluster-config", adminConfigPath, "--service", "meta", "--server", specs[leader].Advertise, "--request-file", captureMetadataPath, "--image-file", filepath.Join(root, "captured-source-image.bin"), "--evidence-file", effectsEvidencePath); err != nil {
		t.Fatal(err)
	}
	var effectsOutput bytes.Buffer
	effectsCtx, stopEffects := context.WithTimeout(t.Context(), 10*time.Second)
	effectsErr := effectsCommand.migrationFence.run(effectsCtx, &effectsOutput)
	stopEffects()
	if effectsErr != nil {
		t.Fatalf("actual held Meta initialization effects CLI: %v", effectsErr)
	}
	effects, err := cm.DecodeProductInitializationEffectsCapture(effectsOutput.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if effects.Version != 1 || effects.TailEntries < 4 || effects.TailEntries != effects.Capture.Live.Last-image.Last || len(effects.Domains) != 3 || effects.Capture.Durable.Native.SourceImageSHA256 != captureRequest.SourceImageSHA256 || !reflect.DeepEqual(effects.Capture.Binding, capture.Binding) || effects.Capture.Owner.NodeID != ids[leader] {
		t.Fatalf("actual effects lost source/target/owner/tail binding: %+v", effects)
	}
	if effects.Capture.Version != cm.ProductInitializationCaptureHistoryVersion {
		t.Fatalf("history protocol Meta effects nested capture returned wrong result version: %d", effects.Capture.Version)
	}
	assertCaptureServingHistory("initial-effects", ids[leader], effects.Capture.Binding.ServingHistory, false, false)
	var namespaceIdentity, placementIdentity string
	for _, domain := range effects.Domains {
		switch domain.Domain {
		case "namespace":
			if domain.Kind != "namespace_markers" || domain.Entries < 2 {
				t.Fatalf("missing native namespace initialization effects: %+v", domain)
			}
			namespaceIdentity = domain.BackendIdentitySHA256
		case "placement":
			if domain.Kind != "placement_identity" || domain.Entries < 1 {
				t.Fatalf("missing native placement initialization effects: %+v", domain)
			}
			placementIdentity = domain.BackendIdentitySHA256
		case writerlease.Domain:
			if domain.Kind != "writerlease_fences" || domain.Entries < 1 {
				t.Fatalf("missing native writerlease initialization effects: %+v", domain)
			}
		default:
			t.Fatalf("foreign initialization effects domain: %+v", domain)
		}
	}
	if namespaceIdentity == "" || namespaceIdentity != placementIdentity {
		t.Fatal("namespace/placement initialization identity mismatch")
	}
	effectsSaved, err := os.ReadFile(effectsEvidencePath)
	if err != nil || !bytes.Equal(effectsSaved, effectsOutput.Bytes()) || bytes.Contains(effectsSaved, []byte(`"source_image":`)) {
		t.Fatal("effects CLI did not save sanitized exact evidence")
	}
	for _, id := range ids {
		if _, err := os.Lstat(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id])); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("effects capture created serving authorization for %s: %v", id, err)
		}
	}
	assertMetaFirstStartServingHeld(t, httpClient, nodes, leader, identity)
	var effectsDenied json.RawMessage
	if err := postInitClient.Call(t.Context(), cm.MethodMigrationCaptureInitEffects, json.RawMessage(captureRequestRaw), &effectsDenied); !errors.As(err, &postInitRPC) || postInitRPC.Code != cluster.CodePermissionDenied || len(effectsDenied) != 0 {
		t.Fatalf("non-admin initialized effects capture: %v", err)
	}
	t.Logf("real held Meta initialization effects tail=%d digest=%s source=%s target=%s; application effects only, no serving grant", effects.TailEntries, effects.SHA256, captureRequest.SourceImageSHA256, target.TargetDigest)

	// The original leader capture is an external anchor for a DIFFERENT local
	// member-only evidence scope. No member call below obtains a ReadBarrier,
	// supplies a product owner, or authorizes serving.
	memberExpected := capture.Durable.Native.Application
	memberExpected.DomainApplied = make(map[string]uint64, len(capture.Durable.Native.Application.DomainApplied))
	for domain, applied := range capture.Durable.Native.Application.DomainApplied {
		memberExpected.DomainApplied[domain] = applied
	}
	sameMemberSharedCut := func(a, b cm.HashiCorpApplicationCut) bool {
		return a.Version == b.Version && a.ClusterID == b.ClusterID && a.Incarnation == b.Incarnation && a.Epoch == b.Epoch &&
			a.Last == b.Last && a.Committed == b.Committed && a.Applied == b.Applied && a.HeadHash == b.HeadHash && reflect.DeepEqual(a.DomainApplied, b.DomainApplied)
	}
	if !sameMemberSharedCut(memberExpected, effects.Capture.Durable.Native.Application) {
		t.Fatal("member anchor drifted between original leader v1 and effects capture")
	}
	leaderEvidenceSum := sha256.Sum256(captureSaved)
	leaderEvidenceSHA := hex.EncodeToString(leaderEvidenceSum[:])
	memberRequest := cm.HashiCorpMemberStateCaptureRequest{Version: cm.HashiCorpMemberStateCaptureVersion, Base: captureRequest,
		ExpectedApplication: memberExpected, LeaderNodeID: capture.Owner.NodeID, LeaderTerm: capture.Owner.Term, LeaderEvidenceSHA256: leaderEvidenceSHA}
	// Replication can still be catching up with the leader's initialization
	// and barriers; wait for the SAME fixed application anchor, never recapture it.
	waitedMemberLeader, waitedMemberStatus := waitMetaFirstStartServingLeader(t, httpClient, nodes, memberExpected.Last, true, 0)
	if waitedMemberLeader != leader || waitedMemberStatus.Term != memberRequest.LeaderTerm {
		t.Fatal("leader changed before fixed-anchor member capture")
	}
	memberStatusBefore := make(map[string]cm.Status, len(ids))
	unactivatedFollower := -1
	for i, id := range ids {
		status, err := metaFirstStartServingStatus(httpClient, specs[i].Advertise)
		if err != nil || status.NodeID != id || status.Term != memberRequest.LeaderTerm || status.Last != memberExpected.Last || status.Committed != memberExpected.Committed || status.Applied != memberExpected.Applied || status.HeadHash != memberExpected.HeadHash || !reflect.DeepEqual(status.DomainApplied, memberExpected.DomainApplied) {
			t.Fatalf("member has not reached the fixed leader application anchor: %s %+v %v", id, status, err)
		}
		memberStatusBefore[id] = status
		if i != leader && status.Role == cm.Follower && status.Activation == 0 && !status.Active {
			if _, err := os.Lstat(cm.HashiCorpFirstStartActivationCompletePath(roots[id])); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unactivated follower unexpectedly has local Complete: %s %v", id, err)
			}
			if unactivatedFollower < 0 {
				unactivatedFollower = i
			}
		}
	}
	if unactivatedFollower < 0 {
		t.Fatal("fixture has no current follower with zero activation and no local Complete")
	}
	callMemberMethod := func(index int, key, secret, method string, request any) (json.RawMessage, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
		defer cancel()
		rpc, err := cluster.DialRPC(ctx, specs[index].Advertise+"/v1/control", cluster.RPCClientConfig{ClusterID: identity.ClusterID,
			NodeID: identity.MetaNodeID, AccessKeyID: key, SecretAccessKey: secret, MaxMessageBytes: 64 << 20})
		if err != nil {
			return nil, err
		}
		defer rpc.Close()
		var raw json.RawMessage
		err = rpc.Call(ctx, method, request, &raw)
		return raw, err
	}
	checkMemberCapture := func(index int, raw []byte) cm.HashiCorpMemberStateCapture {
		t.Helper()
		proof, err := cm.DecodeHashiCorpMemberStateCapture(raw)
		if err != nil {
			t.Fatalf("strict member evidence decode: %v", err)
		}
		id := ids[index]
		var targetMember cm.HashiCorpTargetMember
		for _, candidate := range target.Members {
			if candidate.NodeID == id {
				targetMember = candidate
			}
		}
		if targetMember.NodeID == "" || !proof.LocalOnly || proof.Version != cm.HashiCorpMemberStateCaptureHistoryVersion || proof.AuthorityService != "meta" || proof.ExpectedNodeID != id ||
			proof.Identity.NodeID != id || proof.Identity.PeerNodeID != targetMember.PeerNodeID || proof.Identity.ClusterID != identity.ClusterID || proof.Identity.Incarnation != targetMember.Incarnation || proof.Identity.Epoch != targetMember.Epoch || proof.Identity.GroupID != target.GroupID || proof.Identity.Generation != target.Generation || len(proof.Identity.ConfigurationSHA256) != 64 ||
			proof.Application.NodeID != id || proof.Application.PeerNodeID != targetMember.PeerNodeID || !sameMemberSharedCut(proof.Application, memberExpected) || !reflect.DeepEqual(proof.ExpectedApplication, memberExpected) ||
			proof.LeaderNodeID != memberRequest.LeaderNodeID || proof.LeaderTerm != memberRequest.LeaderTerm || proof.LeaderEvidenceSHA256 != leaderEvidenceSHA || proof.SourceImageSHA256 != captureRequest.SourceImageSHA256 || proof.SourceLast != image.Last ||
			proof.Binding.RolloutMigrationID != fence.MigrationID || proof.Binding.TargetDigest != target.TargetDigest || proof.Binding.ReceiptSHA256 != receiptSHA || proof.Binding.ActivationHoldSHA256 != holdSHA || proof.Binding.CompletedInventorySHA256 != completedSHA || proof.Binding.RestoreSidecarSHA256 == "" || proof.Binding.ServingHoldSHA256 == "" || proof.Binding.CanonicalRecordsSHA256 == "" ||
			proof.StoreSHA256 == "" || proof.DurableSHA256 == "" || proof.SHA256 == "" || proof.Records == 0 || proof.Bytes == 0 || len(proof.Domains) != 3 {
			t.Fatalf("local member evidence lost source/target/application/identity binding: member=%s proof=%+v", id, proof)
		}
		assertCaptureServingHistory("local-member", id, proof.Binding.ServingHistory, false, false)
		if proof.RaftBefore.NodeID != id || proof.RaftAfter.NodeID != id || proof.RaftBefore.Term != memberRequest.LeaderTerm || proof.RaftAfter.Term != memberRequest.LeaderTerm || proof.RaftBefore.LeaderID != memberRequest.LeaderNodeID || proof.RaftAfter.LeaderID != memberRequest.LeaderNodeID ||
			proof.RaftBefore.Last != proof.RaftBefore.Commit || proof.RaftBefore.Commit != proof.RaftBefore.Applied || proof.RaftBefore.Last != proof.RaftAfter.Last || proof.RaftAfter.Last != proof.RaftAfter.Commit || proof.RaftAfter.Commit != proof.RaftAfter.Applied || proof.CoveredThrough != proof.RaftBefore.Applied {
			t.Fatalf("member lacks a complete stable local recovery frontier: %s", id)
		}
		for _, domain := range proof.Domains {
			sourceApplied, sourceKnown := image.DomainApplied[domain.Domain]
			expectedApplied, expectedKnown := memberExpected.DomainApplied[domain.Domain]
			if !sourceKnown || !expectedKnown || domain.SourceApplied != sourceApplied || domain.Applied != expectedApplied || domain.SourcePayloadSHA256 == "" || domain.TailSHA256 == "" {
				t.Fatalf("member native domain proof lost exact source/current cut: %s %+v", id, domain)
			}
		}
		if bytes.Contains(raw, []byte(`"source_image":`)) || bytes.Contains(raw, []byte("secret_access_key")) || bytes.Contains(raw, []byte(`"owner":`)) || bytes.Contains(raw, []byte(`"activation_complete_sha256":`)) {
			t.Fatal("member-only response disclosed input/secret or borrowed leader product/Complete scope")
		}
		// Deliberately do not compare per-member FSM Kind/PayloadSHA256 or
		// Raft indices against the leader: snapshot install and command replay
		// can legitimately differ while the full application/native cut agrees.
		return proof
	}
	// Quiesce this test's high-frequency control traffic explicitly. This is
	// neither a product drain API nor busy-cluster capture qualification. The
	// failed busy attempts are retained in the engineering execution record.
	memberDataPausedAt := time.Now().UTC()
	resumeMemberData := pauseMetaMemberCaptureData(t, dataNodes)
	defer resumeMemberData() // runs before child stop cleanups, including Fatal
	memberDataPIDs := make(map[string]int, len(dataNodes))
	for _, p := range dataNodes {
		memberDataPIDs[p.spec.Label] = p.processPID()
	}
	// This is joint LOCAL transition evidence only. Keep the original leader
	// and member methods/anchors below intact; grants still use the explicit
	// existing operator fixture until a real whole-target consumer is wired.
	callTransition := func(index int, method string, request any) json.RawMessage {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for {
			raw, err := callMemberMethod(index, "admin-ak", strings.Repeat("a", 32), method, request)
			if err == nil {
				return raw
			}
			var unavailable *cluster.RPCError
			if len(raw) != 0 || !errors.As(err, &unavailable) || unavailable.Code != cluster.CodeUnavailable || time.Now().After(deadline) {
				t.Fatalf("joint transition RPC %s member=%s: %v raw=%d", method, ids[index], err, len(raw))
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	checkTransitionSeed := func(h cm.HashiCorpSeedHistory, through, term uint64) {
		t.Helper()
		producerBound := false
		for _, member := range target.Members {
			producerBound = producerBound || (member.NodeID == h.SeedProducerNodeID && member.PeerNodeID == h.SeedProducerPeerNodeID)
		}
		if h.Version != cm.HashiCorpSeedHistoryVerificationVersion || h.SeedID == "" || h.SeedIndex != 1 || h.SeedTerm != 1 || !producerBound ||
			h.SourceImageSHA256 != captureRequest.SourceImageSHA256 || h.Through != through || h.ThroughTerm != term || h.Through <= 1 || h.LogCount != h.Through-1 ||
			h.LogCount != h.Commands+h.Configurations+h.Noops+h.Barriers || h.Barriers == 0 {
			t.Fatalf("joint transition omitted exact original seed/full history binding: %+v", h)
		}
		for _, digest := range []string{h.SourceImageSHA256, h.SeedMetadataSHA256, h.SeedStateSHA256, h.LogsSHA256} {
			decoded, err := hex.DecodeString(digest)
			if err != nil || len(decoded) != sha256.Size || hex.EncodeToString(decoded) != digest {
				t.Fatalf("joint transition invalid seed digest: %q", digest)
			}
		}
	}
	checkTransitionSeedTree := func(node, seedID string, version uint32, files, size uint64, digest string) {
		t.Helper()
		matched := false
		for _, original := range seed.Members {
			if original.NodeID != node {
				continue
			}
			matched = true
			if version != 1 || seedID == "" || files != 2 || files != original.SnapshotFiles || size == 0 || size != original.SnapshotBytes || digest != original.SnapshotsSHA256 {
				t.Fatalf("joint seed tree differs from original staged member inventory: %s id=%s files=%d bytes=%d sha=%s original=%+v", node, seedID, files, size, digest, original)
			}
		}
		if !matched {
			t.Fatalf("joint seed tree lacks original staged member: %s", node)
		}
	}
	checkTransitionLeader := func(raw []byte) cm.ProductInitializationTransitionCapture {
		t.Helper()
		proof, err := cm.DecodeProductInitializationTransitionCapture(raw)
		if err != nil {
			t.Fatalf("strict joint leader decode: %v", err)
		}
		product := proof.Product
		captured := product.Capture
		if proof.Version != cm.ProductInitializationTransitionCaptureVersion || product.Version != cm.ProductInitializationEffectsCaptureVersion || captured.Version != cm.ProductInitializationCaptureHistoryVersion ||
			captured.AuthorityService != "meta" || captured.Owner != capture.Owner || !captured.Live.Active || !captured.Live.Ready ||
			!sameMemberSharedCut(captured.Durable.Native.Application, memberExpected) || captured.Durable.Native.SourceImageSHA256 != captureRequest.SourceImageSHA256 ||
			!reflect.DeepEqual(captured.Binding, capture.Binding) || product.TailEntries != effects.TailEntries || product.TailSHA256 != effects.TailSHA256 || !reflect.DeepEqual(product.Domains, effects.Domains) {
			t.Fatalf("joint leader lost real owner/effects/fixed application/static binding: %+v", proof)
		}
		assertCaptureServingHistory("joint-leader", ids[leader], captured.Binding.ServingHistory, false, false)
		checkTransitionSeed(proof.SeedHistory, captured.Durable.CoveredThrough, captured.Durable.Native.RaftBefore.Term)
		if proof.SeedTree.ID != proof.SeedHistory.SeedID {
			t.Fatal("joint leader seed/tree ID mismatch")
		}
		checkTransitionSeedTree(ids[leader], proof.SeedTree.ID, proof.SeedTree.Version, proof.SeedTree.Files, proof.SeedTree.Bytes, proof.SeedTree.SHA256)
		want := proof.SHA256
		proof.SHA256 = ""
		canonical, err := json.Marshal(proof)
		sum := sha256.Sum256(canonical)
		if err != nil || hex.EncodeToString(sum[:]) != want {
			t.Fatalf("joint leader full digest mismatch: %v", err)
		}
		proof.SHA256 = want
		if bytes.Contains(raw, []byte(`"source_image":`)) || bytes.Contains(raw, []byte("secret_access_key")) {
			t.Fatal("joint leader disclosed source/auth payload")
		}
		// Rehashing a cross-field contradiction must not manufacture evidence.
		bad := proof
		bad.SeedHistory.SourceImageSHA256 = strings.Repeat("0", 64)
		bad.SHA256 = ""
		badRaw, err := json.Marshal(bad)
		badSum := sha256.Sum256(badRaw)
		bad.SHA256 = hex.EncodeToString(badSum[:])
		badRaw, err = json.Marshal(bad)
		if err != nil {
			t.Fatal(err)
		}
		if rejected, err := cm.DecodeProductInitializationTransitionCapture(badRaw); err == nil || !reflect.DeepEqual(rejected, cm.ProductInitializationTransitionCapture{}) {
			t.Fatal("joint leader decoder accepted rehashed foreign source")
		}
		return proof
	}
	transitionLeaderRaw := callTransition(leader, cm.MethodMigrationCaptureInitTransition, captureRequest)
	transitionLeader := checkTransitionLeader(transitionLeaderRaw)
	// Keep direct RPC and actual CLI evidence at separate owned paths.
	transitionLeaderRPCPath := filepath.Join(root, "product-initialization-transition-rpc.json")
	if err := os.WriteFile(transitionLeaderRPCPath, transitionLeaderRaw, 0600); err != nil {
		t.Fatal(err)
	}
	transitionLeaderPath := filepath.Join(root, "product-initialization-transition.json")
	var transitionCommand Command
	if err := transitionCommand.Init("migration-fence", "capture-init-transition", "--config=", "--cluster-config", adminConfigPath, "--service", "meta", "--server", specs[leader].Advertise, "--request-file", captureMetadataPath, "--image-file", filepath.Join(root, "captured-source-image.bin"), "--evidence-file", transitionLeaderPath); err != nil {
		t.Fatal(err)
	}
	var transitionOutput bytes.Buffer
	transitionCLIContext, stopTransitionCLI := context.WithTimeout(t.Context(), 12*time.Second)
	transitionCLIError := transitionCommand.migrationFence.run(transitionCLIContext, &transitionOutput)
	stopTransitionCLI()
	if transitionCLIError != nil {
		t.Fatalf("actual joint leader CLI: %v", transitionCLIError)
	}
	transitionLeaderRaw = append(json.RawMessage(nil), transitionOutput.Bytes()...)
	transitionLeader = checkTransitionLeader(transitionLeaderRaw)
	if saved, err := os.ReadFile(transitionLeaderPath); err != nil || !bytes.Equal(saved, transitionLeaderRaw) {
		t.Fatal("joint leader CLI did not preserve exact sanitized bytes")
	}
	transitionOutput.Reset()
	transitionRetryContext, stopTransitionRetry := context.WithTimeout(t.Context(), 12*time.Second)
	transitionRetryError := transitionCommand.migrationFence.run(transitionRetryContext, &transitionOutput)
	stopTransitionRetry()
	if transitionRetryError == nil {
		t.Fatal("joint leader CLI replaced existing evidence")
	}
	if saved, err := os.ReadFile(transitionLeaderPath); err != nil || !bytes.Equal(saved, transitionLeaderRaw) {
		t.Fatal("joint leader CLI changed prior no-replace evidence")
	}

	transitionLeaderSum := sha256.Sum256(transitionLeaderRaw)
	transitionLeaderSHA := hex.EncodeToString(transitionLeaderSum[:])
	transitionMemberRequest := memberRequest
	transitionMemberRequest.LeaderEvidenceSHA256 = transitionLeaderSHA
	checkTransitionMember := func(index int, raw []byte) cm.HashiCorpMemberInitializationTransitionCapture {
		t.Helper()
		proof, err := cm.DecodeHashiCorpMemberInitializationTransitionCapture(raw)
		if err != nil {
			t.Fatalf("strict joint local member decode: %v", err)
		}
		member := proof.Member
		id := ids[index]
		var targetMember cm.HashiCorpTargetMember
		for _, candidate := range target.Members {
			if candidate.NodeID == id {
				targetMember = candidate
			}
		}
		if proof.Version != cm.HashiCorpMemberInitializationTransitionCaptureVersion || !member.LocalOnly || member.Version != cm.HashiCorpMemberStateCaptureHistoryVersion || member.AuthorityService != "meta" || member.ExpectedNodeID != id ||
			member.Identity.NodeID != id || member.Identity.PeerNodeID != targetMember.PeerNodeID || member.Identity.ClusterID != identity.ClusterID || member.Identity.Incarnation != targetMember.Incarnation || member.Identity.Epoch != targetMember.Epoch || member.Identity.GroupID != target.GroupID || member.Identity.Generation != target.Generation ||
			member.Application.NodeID != id || member.Application.PeerNodeID != targetMember.PeerNodeID || !sameMemberSharedCut(member.Application, memberExpected) || !reflect.DeepEqual(member.ExpectedApplication, memberExpected) ||
			member.LeaderNodeID != transitionMemberRequest.LeaderNodeID || member.LeaderTerm != transitionMemberRequest.LeaderTerm || member.LeaderEvidenceSHA256 != transitionLeaderSHA || member.SourceImageSHA256 != captureRequest.SourceImageSHA256 || member.SourceLast != image.Last ||
			member.Binding.RolloutMigrationID != fence.MigrationID || member.Binding.TargetDigest != target.TargetDigest || member.Binding.ReceiptSHA256 != receiptSHA || member.Binding.ActivationHoldSHA256 != holdSHA || member.Binding.CompletedInventorySHA256 != completedSHA || member.Binding.CanonicalRecordsSHA256 == "" ||
			proof.TailEntries != transitionLeader.Product.TailEntries || !reflect.DeepEqual(proof.Domains, transitionLeader.Product.Domains) || len(proof.TailSHA256) != 64 || member.Control != nil || member.StoreSHA256 == "" || member.DurableSHA256 == "" || member.Records == 0 || member.Bytes == 0 {
			t.Fatalf("joint member lost target/source/shared cut/effects/original whole leader raw anchor: %s %+v", id, proof)
		}
		if member.RaftBefore.NodeID != id || member.RaftAfter.NodeID != id || member.RaftBefore.Term != memberRequest.LeaderTerm || member.RaftAfter.Term != memberRequest.LeaderTerm || member.RaftBefore.LeaderID != memberRequest.LeaderNodeID || member.RaftAfter.LeaderID != memberRequest.LeaderNodeID ||
			member.RaftBefore.Last != member.RaftBefore.Commit || member.RaftBefore.Commit != member.RaftBefore.Applied || member.RaftBefore.Last != member.RaftAfter.Last || member.RaftAfter.Last != member.RaftAfter.Commit || member.RaftAfter.Commit != member.RaftAfter.Applied || member.CoveredThrough != member.RaftBefore.Applied {
			t.Fatalf("joint member lacks stable local complete frontier: %s", id)
		}
		assertCaptureServingHistory("joint-member", id, member.Binding.ServingHistory, false, false)
		checkTransitionSeed(proof.SeedHistory, member.CoveredThrough, member.RaftBefore.Term)
		if proof.SeedTree.ID != proof.SeedHistory.SeedID {
			t.Fatal("joint member seed/tree ID mismatch")
		}
		checkTransitionSeedTree(id, proof.SeedTree.ID, proof.SeedTree.Version, proof.SeedTree.Files, proof.SeedTree.Bytes, proof.SeedTree.SHA256)
		want := proof.SHA256
		proof.SHA256 = ""
		canonical, err := json.Marshal(proof)
		sum := sha256.Sum256(canonical)
		if err != nil || hex.EncodeToString(sum[:]) != want {
			t.Fatalf("joint member full digest mismatch: %v", err)
		}
		proof.SHA256 = want
		if bytes.Contains(raw, []byte(`"source_image":`)) || bytes.Contains(raw, []byte("secret_access_key")) || bytes.Contains(raw, []byte(`"owner":`)) || bytes.Contains(raw, []byte(`"activation_complete_sha256":`)) {
			t.Fatal("joint member leaked source/owner/Complete scope")
		}
		// TailSHA and LogsSHA contain member-local identities/timestamps. They
		// must NOT be compared byte-for-byte across different members.
		return proof
	}
	for index, id := range ids {
		request := transitionMemberRequest
		request.ExpectedNodeID = id
		raw := callTransition(index, cm.MethodMigrationCaptureMemberInitTransition, request)
		proof := checkTransitionMember(index, raw)
		if index == unactivatedFollower && proof.Member.RaftBefore.State != "Follower" {
			t.Fatal("joint member did not exercise the actual zero-activation follower")
		}
		if err := os.WriteFile(filepath.Join(root, "member-initialization-transition-"+id+".json"), raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	transitionMetadata := transitionMemberRequest
	transitionMetadata.ExpectedNodeID = ids[unactivatedFollower]
	transitionMetadata.Base.SourceImage = nil
	transitionMetadataRaw, err := json.Marshal(transitionMetadata)
	if err != nil {
		t.Fatal(err)
	}
	transitionMetadataPath := filepath.Join(root, "member-initialization-transition-request.json")
	if err := os.WriteFile(transitionMetadataPath, transitionMetadataRaw, 0600); err != nil {
		t.Fatal(err)
	}
	transitionMemberCLIPath := filepath.Join(root, "member-initialization-transition-"+ids[unactivatedFollower]+"-cli.json")
	var transitionMemberCommand Command
	if err := transitionMemberCommand.Init("migration-fence", "capture-member-transition", "--config=", "--cluster-config", adminConfigPath, "--service", "meta", "--server", specs[unactivatedFollower].Advertise, "--request-file", transitionMetadataPath, "--image-file", filepath.Join(root, "captured-source-image.bin"), "--leader-evidence-file", transitionLeaderPath, "--evidence-file", transitionMemberCLIPath); err != nil {
		t.Fatal(err)
	}
	var transitionMemberOutput bytes.Buffer
	transitionMemberContext, stopTransitionMember := context.WithTimeout(t.Context(), 12*time.Second)
	transitionMemberError := transitionMemberCommand.migrationFence.run(transitionMemberContext, &transitionMemberOutput)
	stopTransitionMember()
	if transitionMemberError != nil {
		t.Fatalf("actual follower joint transition CLI: %v", transitionMemberError)
	}
	checkTransitionMember(unactivatedFollower, transitionMemberOutput.Bytes())
	if saved, err := os.ReadFile(transitionMemberCLIPath); err != nil || !bytes.Equal(saved, transitionMemberOutput.Bytes()) {
		t.Fatal("joint member CLI did not preserve exact sanitized bytes")
	}
	transitionMemberSaved := append([]byte(nil), transitionMemberOutput.Bytes()...)
	transitionMemberOutput.Reset()
	transitionMemberRetryContext, stopTransitionMemberRetry := context.WithTimeout(t.Context(), 12*time.Second)
	transitionMemberRetryError := transitionMemberCommand.migrationFence.run(transitionMemberRetryContext, &transitionMemberOutput)
	stopTransitionMemberRetry()
	if transitionMemberRetryError == nil {
		t.Fatal("joint member CLI replaced existing evidence")
	}
	if saved, err := os.ReadFile(transitionMemberCLIPath); err != nil || !bytes.Equal(saved, transitionMemberSaved) {
		t.Fatal("joint member CLI changed prior no-replace evidence")
	}

	transitionNegative := transitionMemberRequest
	transitionNegative.ExpectedNodeID = ids[unactivatedFollower]
	transitionMissingSource := transitionNegative
	transitionMissingSource.Base.SourceImage = nil
	transitionWrongSource := transitionNegative
	transitionWrongSource.Base.SourceImageSHA256 = strings.Repeat("0", 64)
	transitionWrongCut := transitionNegative
	transitionWrongCut.ExpectedApplication.Last++
	transitionWrongCut.ExpectedApplication.Committed++
	transitionWrongCut.ExpectedApplication.Applied++
	transitionWrongNode := transitionNegative
	transitionWrongNode.ExpectedNodeID = ids[leader]
	transitionWrongTarget := transitionNegative
	transitionWrongTarget.Base.TargetDigest = strings.Repeat("0", 64)
	for name, bad := range map[string]cm.HashiCorpMemberStateCaptureRequest{"missing-source": transitionMissingSource, "wrong-source": transitionWrongSource, "wrong-cut": transitionWrongCut, "wrong-node": transitionWrongNode, "wrong-target": transitionWrongTarget} {
		raw, err := callMemberMethod(unactivatedFollower, "admin-ak", strings.Repeat("a", 32), cm.MethodMigrationCaptureMemberInitTransition, bad)
		if err == nil || len(raw) != 0 {
			t.Fatalf("joint member accepted invalid exact request %s: %v raw=%d", name, err, len(raw))
		}
	}
	rawJointFollower, errJointFollower := callMemberMethod(unactivatedFollower, "admin-ak", strings.Repeat("a", 32), cm.MethodMigrationCaptureInitTransition, captureRequest)
	if errJointFollower == nil || len(rawJointFollower) != 0 {
		t.Fatal("joint leader-only transition admitted an inactive follower")
	}
	for _, method := range []string{cm.MethodMigrationCaptureInitTransition, cm.MethodMigrationCaptureMemberInitTransition} {
		var request any = captureRequest
		if method == cm.MethodMigrationCaptureMemberInitTransition {
			request = transitionNegative
		}
		raw, err := callMemberMethod(unactivatedFollower, "client", identity.Identities["client"].SecretAccessKey, method, request)
		var denied *cluster.RPCError
		if !errors.As(err, &denied) || denied.Code != cluster.CodePermissionDenied || len(raw) != 0 {
			t.Fatalf("joint transition nonadmin admitted/masked by hold: %s %v", method, err)
		}
	}
	for _, id := range ids {
		state, err := cm.ReadHashiCorpFirstStartServingHistory(t.Context(), roots[id], id, "meta")
		if err != nil || state.AuthorizationAttempted || state.Granted || state.AuthorizationSHA256 != "" {
			t.Fatalf("joint transition created an authorization attempt: %s %+v %v", id, state, err)
		}
		if _, err := os.Lstat(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id])); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("joint transition published a grant")
		}
		if _, err := os.Lstat(cm.HashiCorpFirstStartServingHistoryIntentPath(roots[id])); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("joint transition published an authorization intent")
		}
	}
	if _, err := os.Lstat(cm.HashiCorpFirstStartActivationCompletePath(roots[ids[unactivatedFollower]])); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("joint member manufactured local follower Complete")
	}
	t.Logf("real held meta joint transition leader=%s members=3 source=%s target=%s; seed/control/effects/no-attempt same-window only, not a whole-target consumer", transitionLeaderSHA, captureRequest.SourceImageSHA256, target.TargetDigest)

	// New authenticated collector evidence only; preserve the original opaque
	// operator plan/grants below and all existing quiet-window assertions.
	if useCoordinator {
		rollout.pending(t)
	} else {
		metaFirstStartCollectWholeInitializationTransition(t, root, ids, roots, states, specs, leader, captureRequest, memberExpected)
	}

	for i, id := range ids {
		if i != leader {
			for _, method := range []string{cm.MethodMigrationCaptureInit, cm.MethodMigrationCaptureInitEffects} {
				raw, err := callMemberMethod(i, "admin-ak", strings.Repeat("a", 32), method, captureRequest)
				if err == nil || len(raw) != 0 {
					t.Fatalf("old leader/product capture accepted a follower or returned evidence on error: %s %s %v", id, method, err)
				}
			}
		}
		request := memberRequest
		request.ExpectedNodeID = id
		var raw json.RawMessage
		var captureErr error
		deadline := time.Now().Add(20 * time.Second)
		for {
			raw, captureErr = callMemberMethod(i, "admin-ak", strings.Repeat("a", 32), cm.MethodMigrationCaptureMember, request)
			if captureErr == nil {
				break
			}
			var unavailable *cluster.RPCError
			if len(raw) != 0 || !errors.As(captureErr, &unavailable) || unavailable.Code != cluster.CodeUnavailable || time.Now().After(deadline) {
				t.Fatalf("fixed-anchor local member capture failed: %s %v raw=%d", id, captureErr, len(raw))
			}
			time.Sleep(25 * time.Millisecond)
		}
		proof := checkMemberCapture(i, raw)
		if i == unactivatedFollower && proof.RaftBefore.State != "Follower" {
			t.Fatal("zero-activation fixture did not exercise follower-local evidence")
		}
		if err := os.WriteFile(filepath.Join(root, "member-state-"+id+".json"), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// Exercise the real CLI on an unactivated follower with the ORIGINAL v1
	// leader response file. CLI does not refresh the fixed request/cut/hash.
	memberMetadata := memberRequest
	memberMetadata.ExpectedNodeID = ids[unactivatedFollower]
	memberMetadata.Base.SourceImage = nil
	memberMetadataRaw, err := json.Marshal(memberMetadata)
	if err != nil {
		t.Fatal(err)
	}
	memberMetadataPath := filepath.Join(root, "member-capture-request.json")
	if err := os.WriteFile(memberMetadataPath, memberMetadataRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	memberCLIEvidencePath := filepath.Join(root, "member-state-"+ids[unactivatedFollower]+"-cli.json")
	var memberCommand Command
	if err := memberCommand.Init("migration-fence", "capture-member", "--config=", "--cluster-config", adminConfigPath, "--service", "meta", "--server", specs[unactivatedFollower].Advertise, "--request-file", memberMetadataPath, "--image-file", filepath.Join(root, "captured-source-image.bin"), "--leader-evidence-file", captureEvidencePath, "--evidence-file", memberCLIEvidencePath); err != nil {
		t.Fatal(err)
	}
	var memberCLIOutput bytes.Buffer
	memberCLIContext, stopMemberCLI := context.WithTimeout(t.Context(), 12*time.Second)
	memberCLIError := memberCommand.migrationFence.run(memberCLIContext, &memberCLIOutput)
	stopMemberCLI()
	if memberCLIError != nil {
		t.Fatalf("actual follower member-capture CLI: %v", memberCLIError)
	}
	memberCLIProof := checkMemberCapture(unactivatedFollower, memberCLIOutput.Bytes())
	if memberCLIProof.RaftBefore.State != "Follower" {
		t.Fatal("actual member-capture CLI did not run on a follower")
	}
	memberCLISaved, err := os.ReadFile(memberCLIEvidencePath)
	if err != nil || !bytes.Equal(memberCLISaved, memberCLIOutput.Bytes()) {
		t.Fatalf("CLI member evidence differs from sanitized output: %v", err)
	}

	negativeMember := unactivatedFollower
	negativeRequest := memberRequest
	negativeRequest.ExpectedNodeID = ids[negativeMember]
	missingSource := negativeRequest
	missingSource.Base.SourceImage = nil
	wrongSource := negativeRequest
	wrongSource.Base.SourceImage = append(append([]byte(nil), captureRequest.SourceImage...), 0)
	wrongSource.Base.SourceImageSHA256 = cm.AuthoritySnapshotImageSHA256(wrongSource.Base.SourceImage)
	wrongSourceSHA := negativeRequest
	wrongSourceSHA.Base.SourceImageSHA256 = strings.Repeat("0", 64)
	wrongExpectedCut := negativeRequest
	wrongExpectedCut.ExpectedApplication.Last++
	wrongExpectedCut.ExpectedApplication.Committed++
	wrongExpectedCut.ExpectedApplication.Applied++
	wrongNode := negativeRequest
	wrongNode.ExpectedNodeID = ids[leader]
	for name, bad := range map[string]cm.HashiCorpMemberStateCaptureRequest{"missing-source": missingSource, "wrong-source-bytes": wrongSource, "wrong-source-sha": wrongSourceSHA, "wrong-expected-cut": wrongExpectedCut, "wrong-local-member": wrongNode} {
		raw, err := callMemberMethod(negativeMember, "admin-ak", strings.Repeat("a", 32), cm.MethodMigrationCaptureMember, bad)
		if err == nil || len(raw) != 0 {
			t.Fatalf("invalid member request produced evidence: %s %v raw=%d", name, err, len(raw))
		}
	}
	rawDeniedMember, deniedMemberErr := callMemberMethod(negativeMember, "client", identity.Identities["client"].SecretAccessKey, cm.MethodMigrationCaptureMember, negativeRequest)
	var memberPermission *cluster.RPCError
	if !errors.As(deniedMemberErr, &memberPermission) || memberPermission.Code != cluster.CodePermissionDenied || len(rawDeniedMember) != 0 {
		t.Fatalf("non-admin member capture admitted or masked by business hold: %v", deniedMemberErr)
	}
	memberStatusAfter := make(map[string]cm.Status, len(ids))
	for i, id := range ids {
		status, err := metaFirstStartServingStatus(httpClient, specs[i].Advertise)
		if err != nil || status.Last != memberExpected.Last || status.Committed != memberExpected.Committed || status.Applied != memberExpected.Applied || status.HeadHash != memberExpected.HeadHash || !reflect.DeepEqual(status.DomainApplied, memberExpected.DomainApplied) {
			t.Fatalf("member observation changed the fixed application cut: %s %+v %v", id, status, err)
		}
		memberStatusAfter[id] = status
		if _, err := os.Lstat(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id])); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("local member evidence created a serving grant: %s %v", id, err)
		}
	}
	followerID := ids[unactivatedFollower]
	if memberStatusAfter[followerID].Activation != 0 || memberStatusAfter[followerID].Active || memberStatusAfter[followerID].Role != cm.Follower {
		t.Fatal("member observation activated or promoted the zero-activation follower")
	}
	if _, err := os.Lstat(cm.HashiCorpFirstStartActivationCompletePath(roots[followerID])); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("member observation manufactured local Complete: %v", err)
	}
	resumeMemberData()
	memberDataResumedAt := time.Now().UTC()
	if memberDataResumedAt.Sub(memberDataPausedAt) >= time.Minute {
		t.Fatal("member-only capture exceeded its bounded test heartbeat quiescence")
	}
	assertMetaFirstStartServingHeld(t, httpClient, nodes, leader, identity)
	memberRuntimeRaw, err := json.Marshal(struct {
		Version              uint32               `json:"version"`
		LeaderEvidenceSHA256 string               `json:"leader_evidence_sha256"`
		Before               map[string]cm.Status `json:"before"`
		After                map[string]cm.Status `json:"after"`
		DataPIDs             map[string]int       `json:"quiesced_owned_data_pids"`
		DataPausedAt         time.Time            `json:"owned_data_paused_at"`
		DataResumedAt        time.Time            `json:"owned_data_resumed_at"`
	}{1, leaderEvidenceSHA, memberStatusBefore, memberStatusAfter, memberDataPIDs, memberDataPausedAt, memberDataResumedAt})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "member-capture-runtime.json"), memberRuntimeRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("real held meta local member captures=3 leaderEvidence=%s zeroActivationFollower=%s; explicit owned-Data heartbeat quiescence; no busy availability/quorum/product-owner/Complete/serving inference", leaderEvidenceSHA, followerID)

	// This is durable local serving history, not a verified transition proof.
	// Preserve the actual initial origin and each first authorization intent
	// across Prepare, partial publication, business, re-election and cold join.
	type servingHistoryState struct {
		Version                uint32 `json:"version"`
		NodeID                 string `json:"node_id"`
		AuthorityService       string `json:"authority_service"`
		OriginSHA256           string `json:"origin_sha256"`
		ActivationHoldSHA256   string `json:"activation_hold_sha256"`
		ServingHoldSHA256      string `json:"serving_hold_sha256"`
		SeedInventorySHA256    string `json:"seed_inventory_sha256"`
		BootstrapSHA256        string `json:"bootstrap_sha256"`
		IntentSHA256           string `json:"intent_sha256,omitempty"`
		AuthorizationAttempted bool   `json:"authorization_attempted"`
		AuthorizationSHA256    string `json:"authorization_sha256,omitempty"`
		Granted                bool   `json:"granted"`
	}
	servingHistoryRuntime := make(map[string]map[string]servingHistoryState)
	servingHistoryOrigins := make(map[string][]byte, len(ids))
	servingHistoryIntents := make(map[string][]byte, len(ids))
	servingHistoryBootstrap := make(map[string]string, len(ids))
	for _, member := range seed.Members {
		servingHistoryBootstrap[member.NodeID] = member.BootstrapSHA256
	}
	recordServingHistory := func(phase string, authorized map[string][]byte) {
		t.Helper()
		if _, exists := servingHistoryRuntime[phase]; exists {
			t.Fatalf("duplicate serving history phase %q", phase)
		}
		observed := make(map[string]servingHistoryState, len(ids))
		for _, id := range ids {
			state, err := cm.ReadHashiCorpFirstStartServingHistory(t.Context(), roots[id], id, "meta")
			if err != nil {
				t.Fatalf("read actual meta serving history phase=%s node=%s: %v", phase, id, err)
			}
			originRaw, err := os.ReadFile(cm.HashiCorpFirstStartServingHistoryOriginPath(roots[id]))
			if err != nil || len(originRaw) == 0 {
				t.Fatalf("actual meta history origin missing phase=%s node=%s: %v", phase, id, err)
			}
			if original, exists := servingHistoryOrigins[id]; exists {
				if !bytes.Equal(originRaw, original) {
					t.Fatalf("meta serving history origin changed phase=%s node=%s", phase, id)
				}
			} else {
				servingHistoryOrigins[id] = append([]byte(nil), originRaw...)
			}
			originSum := sha256.Sum256(originRaw)
			leafRaw, err := os.ReadFile(cm.HashiCorpFirstStartServingHoldPath(roots[id]))
			if err != nil {
				t.Fatal(err)
			}
			leafSum := sha256.Sum256(leafRaw)
			bootstrap, bootstrapErr := hex.DecodeString(state.BootstrapSHA256)
			if state.Version != 1 || state.NodeID != id || state.AuthorityService != "meta" ||
				state.OriginSHA256 != hex.EncodeToString(originSum[:]) || state.ActivationHoldSHA256 != holdSHA ||
				state.ServingHoldSHA256 != hex.EncodeToString(leafSum[:]) || state.SeedInventorySHA256 != seedSHA ||
				bootstrapErr != nil || len(bootstrap) != sha256.Size || state.BootstrapSHA256 != strings.ToLower(state.BootstrapSHA256) {
				t.Fatalf("meta serving history lost exact origin/hold/member/seed binding phase=%s node=%s: %+v", phase, id, state)
			}
			if original, exists := servingHistoryBootstrap[id]; !exists || original != state.BootstrapSHA256 {
				t.Fatalf("meta serving history differs from the actual initializing seed bootstrap phase=%s node=%s", phase, id)
			}
			wantGrant, shouldBeGranted := authorized[id]
			if state.AuthorizationAttempted != shouldBeGranted || state.Granted != shouldBeGranted {
				t.Fatalf("meta serving history wrong attempted/granted phase=%s node=%s: %+v", phase, id, state)
			}
			intentRaw, intentErr := os.ReadFile(cm.HashiCorpFirstStartServingHistoryIntentPath(roots[id]))
			intentSHA := ""
			if !shouldBeGranted {
				if !errors.Is(intentErr, os.ErrNotExist) || state.AuthorizationSHA256 != "" {
					t.Fatalf("meta Prepare/capture created authorization intent phase=%s node=%s: %v", phase, id, intentErr)
				}
			} else {
				if intentErr != nil || len(intentRaw) == 0 {
					t.Fatalf("meta authorization lacks durable intent phase=%s node=%s: %v", phase, id, intentErr)
				}
				if original, exists := servingHistoryIntents[id]; exists {
					if !bytes.Equal(intentRaw, original) {
						t.Fatalf("meta serving intent changed phase=%s node=%s", phase, id)
					}
				} else {
					servingHistoryIntents[id] = append([]byte(nil), intentRaw...)
				}
				intentSum := sha256.Sum256(intentRaw)
				intentSHA = hex.EncodeToString(intentSum[:])
				grantSum := sha256.Sum256(wantGrant)
				grantRaw, grantErr := os.ReadFile(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id]))
				if grantErr != nil || !bytes.Equal(grantRaw, wantGrant) || state.AuthorizationSHA256 != hex.EncodeToString(grantSum[:]) {
					t.Fatalf("meta intent/grant drifted from original exact plan phase=%s node=%s: %v", phase, id, grantErr)
				}
			}
			observed[id] = servingHistoryState{Version: state.Version, NodeID: state.NodeID, AuthorityService: state.AuthorityService,
				OriginSHA256: state.OriginSHA256, ActivationHoldSHA256: state.ActivationHoldSHA256, ServingHoldSHA256: state.ServingHoldSHA256,
				SeedInventorySHA256: state.SeedInventorySHA256, BootstrapSHA256: state.BootstrapSHA256, IntentSHA256: intentSHA,
				AuthorizationAttempted: state.AuthorizationAttempted, AuthorizationSHA256: state.AuthorizationSHA256, Granted: state.Granted}
		}
		servingHistoryRuntime[phase] = observed
		// Publish only typed status and digests; raw origin/intent/grant bytes
		// remain private to the exact-byte assertions above.
		runtimeRaw, err := json.Marshal(struct {
			Version          uint32                                    `json:"version"`
			AuthorityService string                                    `json:"authority_service"`
			Phases           map[string]map[string]servingHistoryState `json:"phases"`
		}{1, "meta", servingHistoryRuntime})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "serving-history-runtime.json"), runtimeRaw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	recordServingHistory("before", nil)

	var proofBytes []byte
	var proofSHA string
	authorizationSHA := map[string]string{}
	var authorizedAt time.Time
	completionNodeID := ids[leader]
	planPath := filepath.Join(root, "serving-release-plan.json")
	var plan cm.HashiCorpFirstStartServingReleasePlan
	rootsMapPath := filepath.Join(root, "serving-release-destination-dirs.json")
	if useCoordinator {
		proofBytes, err = os.ReadFile(rollout.cfg.HashiCorpInitializationTransition.ProofPath)
		if err != nil {
			t.Fatal(err)
		}
		plan, err = cm.LoadHashiCorpFirstStartServingReleasePlan(planPath)
		if err != nil {
			t.Fatal(err)
		}
		proofSum := sha256.Sum256(proofBytes)
		proofSHA = hex.EncodeToString(proofSum[:])
		authorizedAt, err = time.Parse(time.RFC3339, plan.AuthorizedAt)
		if err != nil || plan.ProofSHA256 != proofSHA || !bytes.Equal(plan.ProofBytes, proofBytes) || plan.CompletionNodeID != completionNodeID {
			t.Fatalf("public Step's original whole proof/plan mismatch: %v", err)
		}
		rollout.assertFixed(t, "pending-before-prefix")
	} else {
		proofBytes = []byte("explicit operator fixture: Meta product serving admission only")
		fixtureProof := sha256.Sum256(proofBytes)
		proofSHA = hex.EncodeToString(fixtureProof[:])
		if err := os.WriteFile(filepath.Join(root, "EXTERNAL-PROOF-SET-IS-A-FIXTURE.txt"), []byte(proofSHA+"\nNo whole-transition proof-set consumer ran. Writerlease native evidence is actual participant payload, not an independently installed DB.\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		authorizationSHA = map[string]string{}
		authorizedAt = time.Now().UTC()
		completionNodeID = ids[leader]
		planPath = filepath.Join(root, "serving-release-plan.json")
		rootsRaw, err := json.Marshal(roots)
		if err != nil {
			t.Fatal(err)
		}
		rootsMapPath = filepath.Join(root, "serving-release-destination-dirs.json")
		if err := os.WriteFile(rootsMapPath, rootsRaw, 0o600); err != nil {
			t.Fatal(err)
		}
		proofPath := filepath.Join(root, "serving-release-explicit-operator-fixture.txt")
		if err := os.WriteFile(proofPath, proofBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		var prepareCommand Command
		if err := prepareCommand.Init("migration-serving-release", "prepare", "--config=", "--plan-file", planPath, "--destination-dirs", rootsMapPath, "--service", "meta", "--completion-directory", roots[completionNodeID], "--proof-file", proofPath, "--authorized-at", authorizedAt.UTC().Format(time.RFC3339)); err != nil {
			t.Fatal(err)
		}
		var prepareOutput bytes.Buffer
		if err := prepareCommand.migrationServingRelease.run(t.Context(), &prepareOutput); err != nil {
			t.Fatalf("actual serving release CLI prepare: %v", err)
		}
		plan, err = cm.PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition(t.Context(), planPath, roots, "meta", roots[completionNodeID], proofBytes, authorizedAt)
		if err != nil {
			t.Fatal(err)
		}
		var prepared struct {
			Action     string `json:"action"`
			PlanSHA256 string `json:"plan_sha256"`
			Members    int    `json:"members"`
		}
		if err := json.Unmarshal(prepareOutput.Bytes(), &prepared); err != nil || prepared.Action != "prepare" || prepared.PlanSHA256 != plan.SHA256 || prepared.Members != len(ids) || bytes.Contains(prepareOutput.Bytes(), proofBytes) {
			t.Fatalf("CLI prepare result is not a sanitized fixed-target result: %+v %v", prepared, err)
		}
	}
	planRaw, err := os.ReadFile(planPath)
	if err != nil {
		t.Fatal(err)
	}
	plannedAuthorization := map[string][]byte{}
	for _, member := range plan.Members {
		plannedAuthorization[member.NodeID] = append([]byte(nil), member.AuthorizationBytes...)
	}
	if len(plannedAuthorization) != len(ids) || plan.ProofSHA256 != proofSHA || plan.CompletionNodeID != completionNodeID {
		t.Fatal("release plan changed the explicit operator fixture or fixed target")
	}
	assertMetaFirstStartServingHeld(t, httpClient, nodes, leader, identity)
	for _, id := range ids {
		if _, err := os.Lstat(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id])); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("Prepare published a serving grant for %s: %v", id, err)
		}
	}
	recordServingHistory("prepared", nil)
	// Simulate a stopped all-member publication: only the actual current leader
	// receives its exact planned bytes through the original single-member API.
	if err := cm.PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(roots[completionNodeID], completionNodeID, "meta", roots[completionNodeID], proofSHA, authorizedAt); err != nil {
		t.Fatal(err)
	}
	partialAuthorization, err := os.ReadFile(cm.HashiCorpFirstStartServingAuthorizationPath(roots[completionNodeID]))
	if err != nil || !bytes.Equal(partialAuthorization, plannedAuthorization[completionNodeID]) {
		t.Fatalf("partial leader grant differs from the persisted plan: %v", err)
	}
	assertPartialRelease := func() {
		t.Helper()
		for _, id := range ids {
			raw, err := os.ReadFile(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id]))
			if id == completionNodeID {
				if err != nil || !bytes.Equal(raw, partialAuthorization) {
					t.Fatalf("partial leader grant changed: %v", err)
				}
			} else if !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("partial publication unexpectedly authorized %s: %v", id, err)
			}
			gate, err := cm.NewHashiCorpFirstStartServingGate(roots[id], id, "meta")
			if err != nil {
				t.Fatal(err)
			}
			err = gate.Check(t.Context())
			if (id == completionNodeID && err != nil) || (id != completionNodeID && !errors.Is(err, cm.ErrFirstStartServingHeld)) {
				t.Fatalf("partial publication did not preserve member serving admission: %s %v", id, err)
			}
		}
	}
	assertPartialRelease()
	recordServingHistory("partial", map[string][]byte{completionNodeID: plannedAuthorization[completionNodeID]})

	// A durable authorization attempt excludes the new strict lane even when
	// the application tail is still initialization-only. Legacy capture remains.
	for _, method := range []string{cm.MethodMigrationCaptureInitTransition, cm.MethodMigrationCaptureMemberInitTransition} {
		var request any = captureRequest
		if method == cm.MethodMigrationCaptureMemberInitTransition {
			local := transitionMemberRequest
			local.ExpectedNodeID = ids[leader]
			request = local
		}
		raw, err := callMemberMethod(leader, "admin-ak", strings.Repeat("a", 32), method, request)
		if err == nil || len(raw) != 0 {
			t.Fatalf("authorized meta still supplied strict no-attempt transition: %s %v", method, err)
		}
	}
	legacyGrantedRaw := callTransition(leader, cm.MethodMigrationCaptureInit, captureRequest)
	legacyGranted, legacyGrantedErr := cm.DecodeProductInitializationCapture(legacyGrantedRaw)
	if legacyGrantedErr != nil || legacyGranted.Version != cm.ProductInitializationCaptureHistoryVersion {
		t.Fatalf("legacy meta capture narrowed after grant: %v", legacyGrantedErr)
	}
	assertCaptureServingHistory("legacy-granted-after-joint", ids[leader], legacyGranted.Binding.ServingHistory, true, true)
	resumeServingRelease := func() {
		t.Helper()
		if useCoordinator {
			rollout.step(t, "serving", true)
			rollout.assertFixed(t, "public-serving-resume")
			for _, id := range ids {
				raw, err := os.ReadFile(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id]))
				if err != nil || !bytes.Equal(raw, plannedAuthorization[id]) {
					t.Fatalf("public resume changed original exact planned authorization: %s %v", id, err)
				}
			}
			return
		}
		var command Command
		if err := command.Init("migration-serving-release", "resume", "--config=", "--plan-file", planPath, "--destination-dirs", rootsMapPath); err != nil {
			t.Fatal(err)
		}
		var output bytes.Buffer
		if err := command.migrationServingRelease.run(t.Context(), &output); err != nil {
			t.Fatalf("actual serving release CLI resume: %v", err)
		}
		var result struct {
			Action     string `json:"action"`
			PlanSHA256 string `json:"plan_sha256"`
			Members    uint64 `json:"members"`
			Complete   bool   `json:"complete"`
		}
		if err := json.Unmarshal(output.Bytes(), &result); err != nil || result.Action != "resume" || result.PlanSHA256 != plan.SHA256 || result.Members != uint64(len(ids)) || !result.Complete || bytes.Contains(output.Bytes(), proofBytes) {
			t.Fatalf("CLI release result is not a sanitized complete fixed-target result: %+v %v", result, err)
		}
		currentPlan, err := os.ReadFile(planPath)
		if err != nil || !bytes.Equal(currentPlan, planRaw) {
			t.Fatalf("resume rewrote the original durable plan: %v", err)
		}
		for _, id := range ids {
			raw, err := os.ReadFile(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id]))
			if err != nil || !bytes.Equal(raw, plannedAuthorization[id]) {
				t.Fatalf("resume changed planned authorization bytes: %s %v", id, err)
			}
		}
	}
	leader, readyStatus := waitMetaFirstStartServingHealth(t, httpClient, nodes, initializedStatus.Last, 0)
	dial := func(index int) *clusterfs.Client {
		t.Helper()
		client, err := clusterfs.Dial(t.Context(), clusterfs.ClientConfig{Server: specs[index].Advertise, DataRoute: "direct", HTTPClient: httpClient, ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: "client", SecretAccessKey: identity.Identities["client"].SecretAccessKey})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		return client
	}
	listLeases := func(index int) writerlease.ListResult {
		t.Helper()
		rpc := metaFirstStartServingRPC(t, specs[index].Advertise, identity, "admin-ak")
		var result writerlease.ListResult
		if err := rpc.Call(t.Context(), writerlease.MethodList, struct{}{}, &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	firstFence := listLeases(leader)
	if !time.Now().Before(oldLease.Expires) || firstFence.Fence <= oldLease.Fence || firstFence.Epoch <= oldLease.Epoch || len(firstFence.Leases) != 0 {
		t.Fatalf("Meta did not fence restored source token before its real expiry: source=%+v target=%+v now=%s", oldLease, firstFence, time.Now())
	}
	client := dial(leader)
	marker, err := client.Lookup(t.Context(), 1, "source-native-marker")
	if err != nil || marker.Inode != entry.Inode {
		t.Fatalf("real native namespace marker lost: %+v %v", marker, err)
	}
	// Reuse the restored source inode/range while its original owner would
	// still be valid by time alone. The original active record was proven
	// above; durable FenceAll, rather than expiry, permits this real new writer.
	markerBody := metaRestartPayload("first-start reuses source lease range", 4096)
	markerFile, err := client.OpenData(t.Context(), marker.Inode)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := markerFile.WriteAt(t.Context(), markerBody, 0); err != nil || n != len(markerBody) {
		_ = markerFile.Close(t.Context())
		t.Fatalf("reuse fenced source range: n=%d err=%v", n, err)
	}
	if err := markerFile.Sync(t.Context(), true); err != nil {
		_ = markerFile.Close(t.Context())
		t.Fatal(err)
	}
	if err := markerFile.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !time.Now().Before(oldLease.Expires) {
		t.Fatal("source range was not reused before original token expiry")
	}
	readMetaRestartFile(t, t.Context(), client, "source-native-marker", markerBody)
	for _, name := range []string{"held-must-not-exist", "minority-must-not-exist"} {
		if _, err := client.Lookup(t.Context(), 1, name); !errors.Is(err, syscall.ENOENT) {
			t.Fatalf("rejected pre-service create appeared: %s %v", name, err)
		}
	}
	baseline := metaRestartPayload("Meta actual first-start baseline", 8192)
	writeMetaRestartFile(t, t.Context(), client, "authorized-first-start.bin", baseline)
	readMetaRestartFile(t, t.Context(), client, "authorized-first-start.bin", baseline)
	// The same source is still a legitimate v1 native replay after real file
	// writes, while the strict effects endpoint must reject its business tail.
	afterBusinessEffectsPath := filepath.Join(root, "business-tail-must-not-publish-effects.json")
	var afterBusinessEffects Command
	if err := afterBusinessEffects.Init("migration-fence", "capture-init-effects", "--config=", "--cluster-config", adminConfigPath, "--service", "meta", "--server", specs[leader].Advertise, "--request-file", captureMetadataPath, "--image-file", filepath.Join(root, "captured-source-image.bin"), "--evidence-file", afterBusinessEffectsPath); err != nil {
		t.Fatal(err)
	}
	var rejectedEffects bytes.Buffer
	rejectedCtx, stopRejected := context.WithTimeout(t.Context(), 10*time.Second)
	rejectedErr := afterBusinessEffects.migrationFence.run(rejectedCtx, &rejectedEffects)
	stopRejected()
	if rejectedErr == nil || rejectedEffects.Len() != 0 {
		t.Fatalf("business tail accepted by initialization effects CLI: %v", rejectedErr)
	}
	if _, err := os.Lstat(afterBusinessEffectsPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected business effects published evidence: %v", err)
	}
	var afterBusinessRaw json.RawMessage
	if err := adminCapture.Call(t.Context(), cm.MethodMigrationCaptureInit, json.RawMessage(captureRequestRaw), &afterBusinessRaw); err != nil {
		t.Fatalf("original v1 no longer accepts legitimate business tail: %v", err)
	}
	afterBusiness, err := cm.DecodeProductInitializationCapture(afterBusinessRaw)
	if err != nil || afterBusiness.Durable.Native.SourceLast != image.Last || afterBusiness.Live.Last <= effects.Capture.Live.Last || afterBusiness.Durable.Native.SourceImageSHA256 != captureRequest.SourceImageSHA256 {
		t.Fatalf("original v1 business-tail binding lost: %+v %v", afterBusiness, err)
	}
	if afterBusiness.Version != cm.ProductInitializationCaptureHistoryVersion {
		t.Fatalf("history protocol Meta business-tail capture returned wrong result version: %d", afterBusiness.Version)
	}
	assertCaptureServingHistory("business-tail", ids[leader], afterBusiness.Binding.ServingHistory, true, true)
	if err := os.WriteFile(filepath.Join(root, "product-capture-v1-after-business.json"), afterBusinessRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("actual business tail strict effects rejected; unchanged v1 capture=%s currentLast=%d", afterBusiness.SHA256, afterBusiness.Live.Last)
	// Resume uses the persisted original completion/time/proof even after the
	// granted leader has committed real Files and native business mutations.
	assertPartialRelease()
	resumeServingRelease()
	resumeActivationTransition("business")
	recordServingHistory("final", plannedAuthorization)
	var commonReleaseSHA string
	for _, id := range ids {
		record, err := cm.LoadHashiCorpFirstStartServingAuthorization(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id]))
		if err != nil {
			t.Fatal(err)
		}
		if commonReleaseSHA == "" {
			commonReleaseSHA = record.ActivationReleaseSHA256
		}
		if record.NodeID != id || record.AuthorityService != "meta" || record.CompletionNodeID != completionNodeID || record.TransitionProofSetSHA256 != proofSHA || record.ActivationReleaseSHA256 != commonReleaseSHA || record.CompletedInventorySHA256 != completedSHA {
			t.Fatalf("member authorization chain mismatch: %+v", record)
		}
		gate, err := cm.NewHashiCorpFirstStartServingGate(roots[id], id, "meta")
		if err != nil {
			t.Fatal(err)
		}
		if err := gate.Check(t.Context()); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id]))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(raw, plannedAuthorization[id]) || record.AuthorizedAt != authorizedAt.UTC().Format(time.RFC3339) {
			t.Fatalf("member authorization differs from the durable plan: %s", id)
		}
		sum := sha256.Sum256(raw)
		authorizationSHA[id] = hex.EncodeToString(sum[:])
	}
	t.Logf("actual Meta partial release resumed after business: plan=%s completion=%s members=%d", plan.SHA256, completionNodeID, len(ids))
	if addVoter {
		runMetaMigratedAddVoterColdRestart(t, root, nodes, specs, addedVoterNodes, addedVoterSpecs, ids, target, fence, addVoterPlanPath, roots, identity, httpClient, leader, client, rollout, dataNodes, dataSpecs)
		return
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	beforeFailover, err := metaFirstStartServingStatus(httpClient, specs[leader].Advertise)
	if err != nil {
		t.Fatal(err)
	}
	oldLeader, oldTerm := leader, beforeFailover.Term
	nodes[oldLeader].stop(t)
	leader, replacementStatus := waitMetaFirstStartServingHealth(t, httpClient, nodes, beforeFailover.Last, oldTerm)
	replacementFence := listLeases(leader)
	if replacementFence.Fence <= firstFence.Fence {
		t.Fatalf("replacement did not run its real Meta FenceAll: first=%+v replacement=%+v", firstFence, replacementFence)
	}
	client = dial(leader)
	readMetaRestartFile(t, t.Context(), client, "authorized-first-start.bin", baseline)
	afterBody := metaRestartPayload("Meta actual replacement", 8192)
	writeMetaRestartFile(t, t.Context(), client, "authorized-after-failover.bin", afterBody)
	readMetaRestartFile(t, t.Context(), client, "authorized-after-failover.bin", afterBody)
	resumeServingRelease()
	resumeActivationTransition("reelected")
	recordServingHistory("reelected", plannedAuthorization)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	stable, err := metaFirstStartServingStatus(httpClient, specs[leader].Advertise)
	if err != nil {
		t.Fatal(err)
	}
	waitMetaFirstStartServingLeader(t, httpClient, nodes, stable.Last, true, oldTerm)
	minorityFollower := 3 - oldLeader - leader
	client = dial(leader)
	nodes[minorityFollower].stop(t)
	minorityBefore, err := metaFirstStartServingStatus(httpClient, specs[leader].Advertise)
	if err != nil {
		t.Fatal(err)
	}
	call, stop := context.WithTimeout(t.Context(), 5*time.Second)
	if file, err := client.CreateData(call, 1, "minority-must-not-exist", 0); err == nil {
		_ = file.Close(call)
		stop()
		t.Fatal("permanent operator grant bypassed fresh quorum for Files mutation")
	}
	stop()
	if err := client.Close(); err != nil {
		var rpcErr *cluster.RPCError
		if !errors.Is(err, syscall.EIO) && !errors.Is(err, syscall.ESTALE) && !errors.Is(err, io.EOF) && !(errors.As(err, &rpcErr) && rpcErr.Code == cluster.CodeUnavailable) {
			t.Fatalf("unexpected minority session close error: %v", err)
		}
		t.Logf("minority remote session close unconfirmed after local client join (gate refusal or generation/connection retirement): %v", err)
	}
	nodes[leader].assertAlive(t)
	response, err := httpClient.Get(specs[leader].Advertise + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("minority health=%d", response.StatusCode)
	}
	minorityAfter, err := metaFirstStartServingStatus(httpClient, specs[leader].Advertise)
	if err != nil || !sameMetaFirstStartServingApplicationCut(minorityBefore, minorityAfter) {
		t.Fatalf("minority accepted application suffix: before=%+v after=%+v err=%v", minorityBefore, minorityAfter, err)
	}
	nodes[oldLeader] = startMetaFirstStartServingRuntimeProcess(t, root, specs[oldLeader])
	leader, recoveredStatus := waitMetaFirstStartServingHealth(t, httpClient, nodes, stable.Last, oldTerm)
	client = dial(leader)
	readMetaRestartFile(t, t.Context(), client, "authorized-first-start.bin", baseline)
	readMetaRestartFile(t, t.Context(), client, "authorized-after-failover.bin", afterBody)
	readMetaRestartFile(t, t.Context(), client, "source-native-marker", markerBody)
	for _, name := range []string{"held-must-not-exist", "minority-must-not-exist"} {
		if _, err := client.Lookup(t.Context(), 1, name); !errors.Is(err, syscall.ENOENT) {
			t.Fatalf("refused operation appeared after majority recovery: %s %v", name, err)
		}
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	nodes[minorityFollower] = startMetaFirstStartServingRuntimeProcess(t, root, specs[minorityFollower])
	waitMetaFirstStartServingLeader(t, httpClient, nodes, recoveredStatus.Last, true, oldTerm)
	resumeServingRelease()
	resumeActivationTransition("cold")
	recordServingHistory("cold", plannedAuthorization)
	for _, id := range ids {
		raw, err := os.ReadFile(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id]))
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(raw)
		if hex.EncodeToString(sum[:]) != authorizationSHA[id] {
			t.Fatalf("authorization changed across term/reopen: %s", id)
		}
	}
	if os.Getenv(metaStartedRollbackPrepareEnv) == "1" {
		rollbackLeader, _ := waitMetaFirstStartServingLeader(t, httpClient, nodes, recoveredStatus.Last, true, oldTerm)
		runMetaStartedRollbackOperatorSnapshot(t, root, httpClient, nodes, specs, rollout)
		runMetaStartedRollbackPrepareOwnerProduct(t, httpClient, root, rollout, ids[rollbackLeader], specs[rollbackLeader].Advertise, identity, target, rollout.cfg.HashiCorpInitializationTransition.Endpoints)
		if metaStartedRollbackFullEnabled() {
			runMetaStartedRollbackFullLifecycle(t, root, rollout, nodes, dataNodes, specs, dataSpecs, ids, roots, states, target, identity, ids[rollbackLeader], specs[rollbackLeader].Advertise, httpClient, metaFirstStartPostClosedReads(), false)
			return
		}
		if metaStartedRollbackRestartEnabled() {
			runMetaStartedRollbackRestartAuthorityControl(t, root, nodes, specs, httpClient, ids)
		}
	}
	for _, p := range nodes {
		p.stop(t)
	}
	for _, p := range dataNodes {
		p.stop(t)
	}
	if useCoordinator {
		rollout.assertFixed(t, "cold-reopen-final")
		t.Logf("public state8 meta Steps prepared/stop/fence/actual Start/activation/authenticated whole/release_pending/serving passed; exact prefix publication fixture; source helper is not full product operator drain")
	}
	if !useCoordinator {
		t.Logf("actual MetaServer.Run voters=3 RF3 Data=3 sourcecut=%d Complete observed=%d initialized=%d ready=%d replacementterm=%d recoveredterm=%d; operator proof-set fixture only", image.Last, completeStatus.Last, initializedStatus.Last, readyStatus.Last, replacementStatus.Term, recoveredStatus.Term)
	}
}

func sameMetaFirstStartServingApplicationCut(a, b cm.Status) bool {
	return a.Last == b.Last && a.Committed == b.Committed && a.Applied == b.Applied && a.HeadHash == b.HeadHash && reflect.DeepEqual(a.DomainApplied, b.DomainApplied)
}

func metaFirstStartServingCaptureRPC(t *testing.T, endpoint string, identity cluster.Config, access string) *cluster.RPCClient {
	t.Helper()
	rpc, err := cluster.DialRPC(t.Context(), endpoint+"/v1/control", cluster.RPCClientConfig{ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: access, SecretAccessKey: identity.Identities[access].SecretAccessKey, MaxMessageBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rpc.Close() })
	return rpc
}
