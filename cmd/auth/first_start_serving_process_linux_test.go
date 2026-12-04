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
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raftstore"
)

const authFirstStartServingHelperEnv = "CPFS_AUTH_FIRST_START_SERVING_HELPER"

// This child owns the real product supervisor, without substituting its Gate,
// native participant, activation callback or TLS transport. Unexpected Run
// return is an immediate test failure; only parent EOF requests cancellation.
func TestAuthFirstStartServingProcessHelper(t *testing.T) {
	path := os.Getenv(authFirstStartServingHelperEnv)
	if path == "" {
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var spec authHashiCorpNetNSSpec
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
		done <- (&AuthServer{Identity: spec.Config, StatePath: spec.StatePath, AuthorityDirectory: spec.AuthorityDirectory,
			Host: spec.Host, Port: spec.Port, Advertise: spec.Advertise}).Run(ctx)
	}()
	control := make(chan error, 1)
	go func() { _, err := io.Copy(io.Discard, os.Stdin); control <- err }()
	select {
	case err := <-done:
		t.Fatalf("AuthServer.Run returned before parent cancellation: %v", err)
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

type authFirstStartServingProcess struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	done    chan struct{}
	err     error // published by closing done
	stopped bool  // parent owns all lifecycle calls
	logPath string
	spec    authHashiCorpNetNSSpec
}

func startAuthFirstStartServingProcess(t *testing.T, root string, spec authHashiCorpNetNSSpec) *authFirstStartServingProcess {
	t.Helper()
	file, err := os.CreateTemp(root, spec.Config.ReplicaID+"-product-*.json")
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
	cmd := exec.Command(os.Args[0], "-test.run=^TestAuthFirstStartServingProcessHelper$", "-test.count=1", "-test.timeout=180s")
	cmd.Env = append(os.Environ(), authFirstStartServingHelperEnv+"="+file.Name(), "GOMAXPROCS=2")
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
	p := &authFirstStartServingProcess{cmd: cmd, stdin: stdin, done: make(chan struct{}), logPath: logPath, spec: spec}
	go func() { p.err = cmd.Wait(); _ = log.Close(); close(p.done) }()
	t.Cleanup(func() { p.stop(t) })
	return p
}

func (p *authFirstStartServingProcess) assertAlive(t *testing.T) {
	t.Helper()
	select {
	case <-p.done:
		t.Fatalf("Auth product %s exited unexpectedly: %v; log=%s", p.spec.Config.ReplicaID, p.err, p.logPath)
	default:
	}
}

func (p *authFirstStartServingProcess) stop(t *testing.T) {
	t.Helper()
	if p.stopped {
		return
	}
	p.stopped = true
	_ = p.stdin.Close()
	select {
	case <-p.done:
		if p.err != nil {
			t.Errorf("Auth product %s did not exit cleanly: %v; log=%s", p.spec.Config.ReplicaID, p.err, p.logPath)
		}
	case <-time.After(12 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.done
		t.Errorf("Auth product %s required forced termination; log=%s", p.spec.Config.ReplicaID, p.logPath)
	}
	assertAuthFirstStartServingProcessLog(t, p.logPath)
	for _, address := range []string{net.JoinHostPort(p.spec.Host, fmt.Sprint(p.spec.Port)), p.spec.Config.Consensus.Hashicorp.Bind} {
		listener, err := net.Listen("tcp", address)
		if err != nil {
			t.Errorf("stopped Auth product retained listener %s: %v", address, err)
		} else {
			_ = listener.Close()
		}
	}
}

func assertAuthFirstStartServingProcessLog(t *testing.T, path string) {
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

func authFirstStartServingStatus(client *http.Client, endpoint string) (cm.Status, error) {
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

func waitAuthFirstStartServingLeader(t *testing.T, client *http.Client, nodes []*authFirstStartServingProcess, sequence uint64, active bool, previousTerm uint64) (int, cm.Status) {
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
			status, err := authFirstStartServingStatus(client, p.spec.Advertise)
			last[i] = status
			if err != nil || status.Last != sequence || status.Committed != sequence || status.Applied != sequence || status.DomainApplied["auth"] != sequence {
				converged = false
			}
			if err == nil && status.Role == cm.Leader && status.Ready && status.Active == active && status.Term > previousTerm {
				leader = i
			}
			if !active && status.Active {
				t.Fatalf("Auth activated before activation release: %+v", status)
			}
		}
		if leader >= 0 && converged {
			return leader, last[leader]
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("Auth product did not reach active=%t seq=%d term>%d: %+v", active, sequence, previousTerm, last)
	return -1, cm.Status{}
}

func assertAuthFirstStartServingHeld(t *testing.T, httpClient *http.Client, nodes []*authFirstStartServingProcess, leader int, identity cluster.Config) {
	t.Helper()
	for _, p := range nodes {
		p.assertAlive(t)
		response, err := httpClient.Get(p.spec.Advertise + "/healthz")
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("held Auth %s health=%d", p.spec.Config.ReplicaID, response.StatusCode)
		}
	}
	meta := authRaftTestClient(t, nodes[leader].spec.Advertise, identity, "meta-ak", strings.Repeat("m", 32))
	admin := authRaftTestClient(t, nodes[leader].spec.Advertise, identity, "admin-ak", strings.Repeat("a", 32))
	_, catalogErr := meta.Catalog(t.Context())
	_, issueErr := meta.Issue(t.Context(), "meta-ak", authFirstStartServingGrant())
	_, mutationErr := admin.CreateNamespace(t.Context(), clusterauth.NamespacePolicy{Name: "held-must-not-exist"})
	for _, err := range []error{catalogErr, issueErr, mutationErr} {
		if err == nil || !strings.Contains(err.Error(), cm.ErrFirstStartServingHeld.Error()) {
			t.Fatalf("ordinary product RPC did not reject at required serving policy: %v", err)
		}
	}
}

func authFirstStartServingGrant() cluster.Grant {
	return cluster.Grant{TargetNodeID: "data-1", StorageIncarnation: "disk", Operation: "read", VolumeID: "volume", PlanID: "first-start-product-plan", Objects: []cluster.ObjectScope{{ID: "object", Size: 6, Hash: strings.Repeat("0", 32)}}, Expires: time.Now().UTC().Add(time.Minute)}
}

// This opt-in gate runs actual AuthServer.Run processes and the real native
// snapshot importer. The external whole-target transition proof-set digest is
// an explicit operator fixture: no coordinator proof consumer or full operator
// conversion, cross-host, power-loss or throughput qualification is claimed.
func TestAuthFirstStartServingWeightedToHashiCorpProcesses(t *testing.T) {
	runAuthFirstStartServingWeightedToHashiCorpProcesses(t, false)
}

// This opt-in lane exercises only public coordinator Steps for prepared,
// stop, fence, real external-command product Start, actual activation,
// authenticated whole-target collection, release_pending and serving.
// The source remains the original real weighted/native helper lifecycle;
// this does not qualify a full production source supervisor/operator drain.
func TestAuthInitializationTransitionRolloutProcesses(t *testing.T) {
	runAuthFirstStartServingWeightedToHashiCorpProcesses(t, true)
}

func runAuthFirstStartServingWeightedToHashiCorpProcesses(t *testing.T, useCoordinator bool) {
	rootVariable := "COMPACTFS_AUTH_FIRST_START_SERVING_ROOT"
	if useCoordinator {
		rootVariable = "COMPACTFS_AUTH_INITIALIZATION_ROLLOUT_ROOT"
	}
	base := os.Getenv(rootVariable)
	if base == "" {
		t.Skip("set COMPACTFS_AUTH_FIRST_START_SERVING_ROOT to an owned disk2/disk4 artifact directory")
	}
	base, err := filepath.Abs(base)
	if err != nil {
		t.Fatal(err)
	}
	allowed := false
	for _, disk := range []string{"/srv/compactfs-xfs/disk2", "/srv/compactfs-xfs/disk4"} {
		if relative, err := filepath.Rel(disk, base); err == nil && relative != "." && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
			allowed = true
		}
	}
	if !allowed {
		t.Fatalf("artifact root must be an isolated disk2/disk4 descendant: %s", base)
	}
	artifactPrefix := "auth-first-start-serving-"
	if useCoordinator {
		artifactPrefix = "auth-initialization-rollout-"
	}
	root, err := os.MkdirTemp(base, artifactPrefix)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("retained Auth product first-start evidence: %s", root)
	var rollout *authInitializationTransitionRollout
	var sourceQuiesce cm.MigrationAdminResult
	identity := cluster.Config{Version: cluster.ProtocolVersion, Role: "auth", ClusterID: "auth-first-start-serving", NodeID: clusterauth.NodeID, MultiUser: true, Namespaces: map[string]string{"": ""},
		MetaNodeID: "meta", MetaServer: "http://127.0.0.1:1", AuthEpoch: 3, Incarnation: "exact-first-start-native-generation",
		Identities: map[string]cluster.Identity{
			"meta-ak": {Principal: "meta", Roles: []string{"meta"}, SecretAccessKey: strings.Repeat("m", 32)}, "admin-ak": {Principal: "operator", Roles: []string{"admin"}, SecretAccessKey: strings.Repeat("a", 32)},
			"client-ak": {Principal: "writer", Roles: []string{"client"}, SecretAccessKey: strings.Repeat("c", 32)}},
		NodeKeys: map[string]cluster.NodeKeys{"data-1": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}}}
	sourceSpec := authNativeSnapshotProcessSpec{Identity: identity, Directory: filepath.Join(root, "weighted-authority"), StatePath: filepath.Join(root, "weighted-auth.db"), NodeID: "weighted-source", PeerNodeID: "raft:weighted-native-source", Engine: string(cm.EngineWeightedRaft), Initial: true}
	source := startAuthNativeSnapshotProcess(t, root, sourceSpec, nil)
	stopSource := func(process *authNativeSnapshotProcess) {
		t.Helper()
		process.stop(t)
		assertAuthFirstStartServingProcessLog(t, strings.TrimSuffix(process.failurePath, ".start-error")+".log")
	}
	waitAuthNativeSnapshotLeader(t, []*authNativeSnapshotProcess{source}, 1)
	source.call(t, authNativeSnapshotRequest{Op: "disable"})
	imagePath := filepath.Join(root, "source-image.bin")
	captured := source.call(t, authNativeSnapshotRequest{Op: "capture", Path: imagePath})
	if captured.Sequence != 2 || captured.Status.DomainApplied["auth"] != 2 {
		t.Fatalf("source native cut is not exact: %+v", captured)
	}
	stopSource(source)
	manifest, err := cm.PlanAuthorityMigrationTo(sourceSpec.Directory, cm.EngineHashiCorpRaft, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	nativePath := filepath.Join(root, "native-migration.json")
	native, err := clusterruntime.PlanNativeMigrationFromAuthority(nativePath, sourceSpec.Directory, manifest.Destination,
		[]clusterruntime.NativeMigrationDomainSpec{{Name: "auth", SourcePath: sourceSpec.StatePath, Target: "auth.db", Applied: captured.Sequence}}, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	// Auth.Open writes its header even on a same-generation reopen. Preserve
	// the exact stopped source bytes named by the native manifest; use the
	// real verified offline executor's copy for the source's fence-only reopen.
	// This controlled native-owner relocation is not an operator-drain proof.
	reopenNative := filepath.Join(root, "fence-source-native")
	if _, err := clusterruntime.ExecuteNativeMigration(nativePath, reopenNative); err != nil {
		t.Fatal(err)
	}
	reopenSourceSpec := sourceSpec
	reopenSourceSpec.Initial = false
	reopenSourceSpec.StatePath = filepath.Join(reopenNative, "auth.db")
	source = startAuthNativeSnapshotProcess(t, root, reopenSourceSpec, nil)
	waitAuthNativeSnapshotLeader(t, []*authNativeSnapshotProcess{source}, 2)
	sameSourceCut := func(observed authNativeSnapshotResponse) bool {
		return observed.Digest == captured.Digest && observed.Sequence == captured.Sequence &&
			observed.Status.Last == captured.Status.Last && observed.Status.Committed == captured.Status.Committed && observed.Status.Applied == captured.Status.Applied &&
			observed.Status.HeadHash == captured.Status.HeadHash && len(observed.Status.DomainApplied) == len(captured.Status.DomainApplied) && observed.Status.DomainApplied["auth"] == captured.Status.DomainApplied["auth"]
	}
	if observed := source.call(t, authNativeSnapshotRequest{Op: "status"}); !sameSourceCut(observed) {
		t.Fatalf("verified native copy changed source state: before=%+v after=%+v", captured, observed)
	}
	membershipPath := filepath.Join(root, "source-membership.json")
	fenceOperation := "fence-hashicorp"
	quiesceResponsePath := filepath.Join(root, "source-service-quiesce-response.json")
	if useCoordinator {
		fenceOperation = "fence-hashicorp-rollout"
	}
	if fenced := source.call(t, authNativeSnapshotRequest{Op: fenceOperation, Path: native.MigrationID, MembershipPath: membershipPath, EvidencePath: quiesceResponsePath}); !sameSourceCut(fenced) {
		t.Fatalf("fence changed the source native/application cut: before=%+v after=%+v", captured, fenced)
	}
	stopSource(source)
	if useCoordinator {
		raw, err := os.ReadFile(quiesceResponsePath)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &sourceQuiesce); err != nil {
			t.Fatal(err)
		}
	}
	// The original stopped native file must remain byte-identical to its fixed
	// real manifest throughout the controlled source/fence rehearsal.
	if _, err := clusterruntime.PlanNativeMigrationFromAuthority(nativePath, sourceSpec.Directory, manifest.Destination,
		[]clusterruntime.NativeMigrationDomainSpec{{Name: "auth", SourcePath: sourceSpec.StatePath, Target: "auth.db", Applied: captured.Sequence}}, time.Now().UTC()); err != nil {
		t.Fatalf("source native file changed across fenced reopen: %v", err)
	}
	for _, domain := range native.Domains {
		raw, err := os.ReadFile(domain.SourcePath)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(raw)
		info, err := os.Stat(domain.SourcePath)
		if err != nil || int64(len(raw)) != domain.Size || hex.EncodeToString(sum[:]) != domain.SHA256 || uint32(info.Mode().Perm()) != domain.Mode {
			t.Fatalf("original stopped native source drifted from full manifest: %s err=%v", domain.SourcePath, err)
		}
	}
	fence, err := cm.ReadMigrationFence(sourceSpec.Directory, strings.Repeat("a", 32))
	if err != nil {
		t.Fatal(err)
	}
	membership, err := cm.LoadWeightedSourceMembershipEvidence(membershipPath, manifest)
	if err != nil {
		t.Fatal(err)
	}
	imageRaw, err := os.ReadFile(imagePath)
	if err != nil {
		t.Fatal(err)
	}
	image, err := cm.DecodeAuthoritySnapshotImage(imageRaw)
	if err != nil {
		t.Fatal(err)
	}
	imageDirectory := filepath.Join(root, "image")
	if err := os.Mkdir(imageDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	artifact, err := cm.PublishAuthoritySnapshotImageArtifact(imageDirectory, manifest, imageRaw, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{"auth-1", "auth-2", "auth-3"}
	tlsFixture := writeAuthHashiCorpTLS(t, filepath.Join(root, "tls"), ids)
	roots, states := map[string]string{}, map[string]string{}
	var targetMembers []cm.HashiCorpTargetMember
	var raftMembers []cluster.HashicorpConsensusMember
	var consensusMembers []cluster.ConsensusMember
	httpAddresses := make([]string, len(ids))
	for i, id := range ids {
		httpAddresses[i] = backupFreeAddress(t)
		raftAddress := backupFreeAddress(t)
		raftMembers = append(raftMembers, cluster.HashicorpConsensusMember{ID: id, Address: raftAddress})
		consensusMembers = append(consensusMembers, cluster.ConsensusMember{ID: id, Endpoint: "http://" + httpAddresses[i], Weight: 1, Priority: 100})
		targetMembers = append(targetMembers, cm.HashiCorpTargetMember{NodeID: id, Address: raftAddress, PeerNodeID: "raft:" + id, Incarnation: identity.Incarnation, Epoch: identity.AuthEpoch, CertificateFingerprint: tlsFixture.pins[id]})
		roots[id] = filepath.Join(root, id)
		states[id] = filepath.Join(roots[id], "hashicorp")
	}
	target, err := cm.NewHashiCorpTargetManifest(manifest, identity.ClusterID, "auth-first-start-serving-target", 2, identity.AuthEpoch, targetMembers, time.Now().UTC())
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
	if err := cm.PrepareHashiCorpAuthorityRootSet(sourceSpec.Directory, target, roots, filepath.Join(root, "root-quarantine")); err != nil {
		t.Fatal(err)
	}
	seed, err := cm.PrepareHashiCorpAuthoritySeed(cm.HashiCorpAuthoritySeedSpec{Authority: manifest, Target: target, SourceDirectory: sourceSpec.Directory, SourceFenceID: fence.MigrationID,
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
	hold, err := cm.BuildHashiCorpFirstStartActivationHoldWithServingHistory(fence.MigrationID, manifest, target, hex.EncodeToString(bundleSum[:]), seedSHA, now, "auth")
	if err != nil {
		t.Fatal(err)
	}
	if hold.ServingProtocolVersion != 2 {
		t.Fatal("actual auth fixture did not opt into durable serving history protocol")
	}
	if !useCoordinator {
		for _, id := range ids {
			if err := cm.PublishHashiCorpFirstStartActivationHold(roots[id], hold); err != nil {
				t.Fatal(err)
			}
			if err := cm.PublishHashiCorpFirstStartServingHold(roots[id], id, "auth"); err != nil {
				t.Fatal(err)
			}
		}
	}
	specs := make([]authHashiCorpNetNSSpec, len(ids))
	nodes := make([]*authFirstStartServingProcess, len(ids))
	// Physical consensus credentials belong to the product transport, not the
	// imported ordinary Auth catalog. Preserve the source identity map itself.
	productIdentities := make(map[string]cluster.Identity, len(identity.Identities)+len(ids))
	for key, value := range identity.Identities {
		productIdentities[key] = value
	}
	for i, id := range ids {
		productIdentities["replica-"+id] = cluster.Identity{Principal: id, Roles: []string{"meta"}, SecretAccessKey: strings.Repeat(fmt.Sprint(i+1), 32)}
	}
	for i, id := range ids {
		cfg := identity
		cfg.ReplicaID = id
		cfg.Identities = productIdentities
		cfg.ReplicaAccessKeyID = "replica-" + id
		cfg.ReplicaSecretAccessKey = productIdentities[cfg.ReplicaAccessKeyID].SecretAccessKey
		cfg.Consensus = &cluster.ConsensusConfig{Version: 1, GroupID: target.GroupID, Generation: target.Generation, Engine: "hashicorp-raft", Members: consensusMembers,
			Hashicorp: &cluster.HashicorpConsensusConfig{GroupID: target.GroupID, Generation: target.Generation, Bind: raftMembers[i].Address, Advertise: raftMembers[i].Address, Members: raftMembers,
				CAFile: tlsFixture.caFile, CertificateFile: tlsFixture.certFiles[i], PrivateKeyFile: tlsFixture.keyFiles[i], ServerName: "127.0.0.1", PeerCertificates: tlsFixture.pins}}
		if err := cfg.Validate(); err != nil {
			t.Fatal(err)
		}
		specs[i] = authHashiCorpNetNSSpec{Config: cfg, StatePath: filepath.Join(roots[id], "auth.db"), AuthorityDirectory: roots[id], Host: "127.0.0.1", Port: authTestPort(t, httpAddresses[i]), Advertise: "http://" + httpAddresses[i]}
		if !useCoordinator {
			nodes[i] = startAuthFirstStartServingProcess(t, root, specs[i])
		}
	}
	if useCoordinator {
		endpoints := map[string]string{}
		for i, id := range ids {
			endpoints[id] = specs[i].Advertise
		}
		rollout = newAuthInitializationTransitionRollout(t, root, sourceSpec.Directory, nativePath, imageDirectory, membershipPath, receiptPath, manifest, target, fence, sourceQuiesce, roots, states, endpoints, identity, func() {
			for i := range specs {
				nodes[i] = startAuthFirstStartServingProcess(t, root, specs[i])
			}
		})
		hold = rollout.start(t)
	}
	httpClient := &http.Client{Timeout: 500 * time.Millisecond}
	t.Cleanup(httpClient.CloseIdleConnections)
	leader, _ := waitAuthFirstStartServingLeader(t, httpClient, nodes, 2, false, 0)
	assertAuthFirstStartServingHeld(t, httpClient, nodes, leader, identity)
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
		local, err := cm.ReadHashiCorpFirstStartServingHistory(t.Context(), roots[node], node, "auth")
		if err != nil || got == nil || !reflect.DeepEqual(*got, local) {
			t.Fatalf("auth captured history differs from exact local Read label=%s node=%s: captured=%+v local=%+v err=%v", label, node, got, local, err)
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
		if local.Version != 1 || local.NodeID != node || local.AuthorityService != "auth" ||
			local.OriginSHA256 != hex.EncodeToString(originSum[:]) || local.ActivationHoldSHA256 != holdSHA ||
			local.ServingHoldSHA256 != hex.EncodeToString(leafSum[:]) || local.SeedInventorySHA256 != seedSHA ||
			initialBootstrapSHA == "" || local.BootstrapSHA256 != initialBootstrapSHA ||
			local.AuthorizationAttempted != attempted || local.Granted != granted || (!attempted && local.AuthorizationSHA256 != "") {
			t.Fatalf("auth captured history lost initial bootstrap/static/attempt binding label=%s node=%s: %+v", label, node, local)
		}
	}
	captureRequest := cm.ProductInitializationCaptureRequest{Version: cm.ProductInitializationCaptureVersion, AuthorityService: "auth",
		RolloutMigrationID: fence.MigrationID, TargetDigest: target.TargetDigest, ReceiptSHA256: receiptSHA, ActivationHoldSHA256: holdSHA,
		SourceImageSHA256: cm.AuthoritySnapshotImageSHA256(imageRaw), SourceImage: imageRaw,
		Limits: raftstore.ObservationLimits{Records: raftstore.MaxObservationRecords, Bytes: raftstore.MaxObservationBytes}}
	captureRaw := func(index int, key, secret string, request cm.ProductInitializationCaptureRequest) (cm.ProductInitializationCapture, json.RawMessage, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
		defer cancel()
		rpc, err := cluster.DialRPC(ctx, specs[index].Advertise+clusterauth.ControlPath, cluster.RPCClientConfig{ClusterID: identity.ClusterID,
			NodeID: clusterauth.NodeID, AccessKeyID: key, SecretAccessKey: secret, MaxMessageBytes: 64 << 20})
		if err != nil {
			return cm.ProductInitializationCapture{}, nil, err
		}
		defer rpc.Close()
		var raw json.RawMessage
		if err := rpc.Call(ctx, cm.MethodMigrationCaptureInit, request, &raw); err != nil {
			return cm.ProductInitializationCapture{}, raw, err
		}
		value, err := cm.DecodeProductInitializationCapture(raw)
		if err != nil {
			return cm.ProductInitializationCapture{}, raw, err
		}
		return value, append(json.RawMessage(nil), raw...), nil
	}
	capture := func(index int, key, secret string, request cm.ProductInitializationCaptureRequest) (cm.ProductInitializationCapture, error) {
		value, _, err := captureRaw(index, key, secret, request)
		return value, err
	}
	captureEffects := func(index int, key, secret string, request cm.ProductInitializationCaptureRequest) (cm.ProductInitializationEffectsCapture, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
		defer cancel()
		rpc, err := cluster.DialRPC(ctx, specs[index].Advertise+clusterauth.ControlPath, cluster.RPCClientConfig{ClusterID: identity.ClusterID,
			NodeID: clusterauth.NodeID, AccessKeyID: key, SecretAccessKey: secret, MaxMessageBytes: 64 << 20})
		if err != nil {
			return cm.ProductInitializationEffectsCapture{}, err
		}
		defer rpc.Close()
		var raw json.RawMessage
		if err := rpc.Call(ctx, cm.MethodMigrationCaptureInitEffects, request, &raw); err != nil {
			return cm.ProductInitializationEffectsCapture{}, err
		}
		return cm.DecodeProductInitializationEffectsCapture(raw)
	}
	// Before activation there is neither an initialized owner nor its complete
	// binding. A valid-looking request must never turn status into init evidence.
	if _, err := capture(leader, "admin-ak", strings.Repeat("a", 32), captureRequest); err == nil {
		t.Fatal("uninitialized Auth returned product capture")
	}
	if _, err := captureEffects(leader, "admin-ak", strings.Repeat("a", 32), captureRequest); err == nil {
		t.Fatal("uninitialized Auth returned application effects")
	}

	var resumeActivationTransition func(string)
	if useCoordinator {
		resumeActivationTransition = rollout.activation(t)
	} else {
		resumeActivationTransition = authFirstStartPrepareActivationTransition(t, root, manifest, target, ids, roots, states, receiptPath, imageDirectory, hold)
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
	leader, leaderStatus := waitAuthFirstStartServingLeader(t, httpClient, nodes, 2, true, 0)
	complete, err := cm.HashiCorpFirstStartActivationCompleted(roots[ids[leader]])
	if err != nil || !complete {
		t.Fatalf("real activated leader has no durable completion: %t %v", complete, err)
	}
	assertAuthFirstStartServingHeld(t, httpClient, nodes, leader, identity)
	initializedCapture, initializedCaptureRaw, err := captureRaw(leader, "admin-ak", strings.Repeat("a", 32), captureRequest)
	if err != nil {
		t.Fatalf("actual held Auth initialization capture: %v", err)
	}
	if initializedCapture.Version != cm.ProductInitializationCaptureHistoryVersion {
		t.Fatalf("history protocol Auth capture returned wrong result version: %d", initializedCapture.Version)
	}
	assertCaptureServingHistory("initial", ids[leader], initializedCapture.Binding.ServingHistory, false, false)
	if initializedCapture.AuthorityService != "auth" || !initializedCapture.Owner.AuthBootstrapped || initializedCapture.Owner.MetaFenceAll || initializedCapture.Owner.MetaAuthorityBound || initializedCapture.Owner.MetaServicesOpened ||
		initializedCapture.Owner.NodeID != ids[leader] || initializedCapture.Owner.Term != leaderStatus.Term || initializedCapture.Owner.Activation != leaderStatus.Activation ||
		initializedCapture.Live.Term != leaderStatus.Term || !initializedCapture.Live.Active || initializedCapture.Durable.Native.SourceImageSHA256 != captureRequest.SourceImageSHA256 ||
		initializedCapture.Durable.Native.Application.Last != 2 || initializedCapture.Durable.Native.Application.DomainApplied["auth"] != 2 || initializedCapture.Binding.ActivationHoldSHA256 != holdSHA || initializedCapture.Binding.ReceiptSHA256 != receiptSHA {
		t.Fatalf("capture does not bind real Auth initialization: owner=%+v live=%+v", initializedCapture.Owner, initializedCapture.Live)
	}
	initializedEffects, err := captureEffects(leader, "admin-ak", strings.Repeat("a", 32), captureRequest)
	if err != nil {
		t.Fatalf("actual held Auth application effects: %v", err)
	}
	if initializedEffects.Version != 1 || initializedEffects.TailEntries != 0 || len(initializedEffects.Domains) != 1 || initializedEffects.Domains[0] != (cm.NativeInitializationEffects{Version: 1, Domain: "auth", SourceApplied: 2, Applied: 2, Kind: "auth_unchanged"}) ||
		initializedEffects.Capture.Owner != initializedCapture.Owner || initializedEffects.Capture.Durable.Native.SourceImageSHA256 != captureRequest.SourceImageSHA256 || initializedEffects.Capture.Durable.Native.Application.Last != 2 {
		t.Fatalf("effects do not bind unchanged Auth native/application state: %+v", initializedEffects)
	}
	if initializedEffects.Capture.Version != cm.ProductInitializationCaptureHistoryVersion {
		t.Fatalf("history protocol Auth effects nested capture returned wrong result version: %d", initializedEffects.Capture.Version)
	}
	assertCaptureServingHistory("initial-effects", ids[leader], initializedEffects.Capture.Binding.ServingHistory, false, false)
	sanitizedEffects, err := json.Marshal(initializedEffects)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(sanitizedEffects), "secret_access_key") || strings.Contains(string(sanitizedEffects), `"source_image":`) {
		t.Fatal("effects disclosed input image or credentials")
	}
	if err := os.WriteFile(filepath.Join(root, "actual-held-auth-initialization-effects.json"), sanitizedEffects, 0o600); err != nil {
		t.Fatal(err)
	}
	sanitizedCapture, err := json.Marshal(initializedCapture)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(sanitizedCapture), "secret_access_key") || strings.Contains(string(sanitizedCapture), `"source_image":`) {
		t.Fatal("product capture disclosed source image or credential fields")
	}
	if err := os.WriteFile(filepath.Join(root, "actual-held-auth-initialization-capture.json"), sanitizedCapture, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if _, err := os.Lstat(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id])); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("capture created serving authorization for %s: %v", id, err)
		}
	}
	for _, key := range []string{"meta-ak", specs[leader].Config.ReplicaAccessKeyID} {
		secret := strings.Repeat("m", 32)
		if key != "meta-ak" {
			secret = specs[leader].Config.ReplicaSecretAccessKey
		}
		if _, err := capture(leader, key, secret, captureRequest); err == nil {
			t.Fatalf("non-admin %s captured initialization", key)
		}
		if _, err := captureEffects(leader, key, secret, captureRequest); err == nil {
			t.Fatalf("non-admin %s captured effects", key)
		}
	}
	for _, bad := range []cm.ProductInitializationCaptureRequest{
		func() cm.ProductInitializationCaptureRequest { q := captureRequest; q.Version++; return q }(),
		func() cm.ProductInitializationCaptureRequest {
			q := captureRequest
			q.AuthorityService = "meta"
			return q
		}(),
		func() cm.ProductInitializationCaptureRequest {
			q := captureRequest
			q.SourceImageSHA256 = strings.Repeat("0", 64)
			return q
		}(),
	} {
		if _, err := capture(leader, "admin-ak", strings.Repeat("a", 32), bad); err == nil {
			t.Fatal("malformed/mismatched capture request accepted")
		}
		if _, err := captureEffects(leader, "admin-ak", strings.Repeat("a", 32), bad); err == nil {
			t.Fatal("malformed effects request accepted")
		}
	}
	assertAuthFirstStartServingHeld(t, httpClient, nodes, leader, identity)
	// This named fixture is deliberately NOT a verified coordinator proof set.

	if err := os.WriteFile(filepath.Join(root, "actual-held-auth-leader-capture-raw.json"), initializedCaptureRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	// The original leader capture is an external anchor for a DIFFERENT local
	// member-only evidence scope. No member call below obtains a ReadBarrier,
	// supplies a product owner, or authorizes serving.
	memberExpected := initializedCapture.Durable.Native.Application
	memberExpected.DomainApplied = make(map[string]uint64, len(initializedCapture.Durable.Native.Application.DomainApplied))
	for domain, applied := range initializedCapture.Durable.Native.Application.DomainApplied {
		memberExpected.DomainApplied[domain] = applied
	}
	sameMemberSharedCut := func(a, b cm.HashiCorpApplicationCut) bool {
		return a.Version == b.Version && a.ClusterID == b.ClusterID && a.Incarnation == b.Incarnation && a.Epoch == b.Epoch &&
			a.Last == b.Last && a.Committed == b.Committed && a.Applied == b.Applied && a.HeadHash == b.HeadHash && reflect.DeepEqual(a.DomainApplied, b.DomainApplied)
	}
	if !sameMemberSharedCut(memberExpected, initializedEffects.Capture.Durable.Native.Application) {
		t.Fatal("member anchor drifted between original leader v1 and effects capture")
	}
	leaderEvidenceSum := sha256.Sum256(initializedCaptureRaw)
	leaderEvidenceSHA := hex.EncodeToString(leaderEvidenceSum[:])
	memberRequest := cm.HashiCorpMemberStateCaptureRequest{Version: cm.HashiCorpMemberStateCaptureVersion, Base: captureRequest,
		ExpectedApplication: memberExpected, LeaderNodeID: initializedCapture.Owner.NodeID, LeaderTerm: initializedCapture.Owner.Term, LeaderEvidenceSHA256: leaderEvidenceSHA}
	// Replication can still be catching up with the leader's initialization
	// and barriers; wait for the SAME fixed application anchor, never recapture it.
	waitedMemberLeader, waitedMemberStatus := waitAuthFirstStartServingLeader(t, httpClient, nodes, memberExpected.Last, true, 0)
	if waitedMemberLeader != leader || waitedMemberStatus.Term != memberRequest.LeaderTerm {
		t.Fatal("leader changed before fixed-anchor member capture")
	}
	memberStatusBefore := make(map[string]cm.Status, len(ids))
	unactivatedFollower := -1
	for i, id := range ids {
		status, err := authFirstStartServingStatus(httpClient, specs[i].Advertise)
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
		rpc, err := cluster.DialRPC(ctx, specs[index].Advertise+clusterauth.ControlPath, cluster.RPCClientConfig{ClusterID: identity.ClusterID,
			NodeID: clusterauth.NodeID, AccessKeyID: key, SecretAccessKey: secret, MaxMessageBytes: 64 << 20})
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
		if targetMember.NodeID == "" || !proof.LocalOnly || proof.Version != cm.HashiCorpMemberStateCaptureHistoryVersion || proof.AuthorityService != "auth" || proof.ExpectedNodeID != id ||
			proof.Identity.NodeID != id || proof.Identity.PeerNodeID != targetMember.PeerNodeID || proof.Identity.ClusterID != identity.ClusterID || proof.Identity.Incarnation != targetMember.Incarnation || proof.Identity.Epoch != targetMember.Epoch || proof.Identity.GroupID != target.GroupID || proof.Identity.Generation != target.Generation || len(proof.Identity.ConfigurationSHA256) != 64 ||
			proof.Application.NodeID != id || proof.Application.PeerNodeID != targetMember.PeerNodeID || !sameMemberSharedCut(proof.Application, memberExpected) || !reflect.DeepEqual(proof.ExpectedApplication, memberExpected) ||
			proof.LeaderNodeID != memberRequest.LeaderNodeID || proof.LeaderTerm != memberRequest.LeaderTerm || proof.LeaderEvidenceSHA256 != leaderEvidenceSHA || proof.SourceImageSHA256 != captureRequest.SourceImageSHA256 || proof.SourceLast != image.Last ||
			proof.Binding.RolloutMigrationID != fence.MigrationID || proof.Binding.TargetDigest != target.TargetDigest || proof.Binding.ReceiptSHA256 != receiptSHA || proof.Binding.ActivationHoldSHA256 != holdSHA || proof.Binding.CompletedInventorySHA256 != completedSHA || proof.Binding.RestoreSidecarSHA256 == "" || proof.Binding.ServingHoldSHA256 == "" || proof.Binding.CanonicalRecordsSHA256 == "" ||
			proof.StoreSHA256 == "" || proof.DurableSHA256 == "" || proof.SHA256 == "" || proof.Records == 0 || proof.Bytes == 0 || len(proof.Domains) != 1 {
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
			captured.AuthorityService != "auth" || captured.Owner != initializedCapture.Owner || !captured.Live.Active || !captured.Live.Ready ||
			!sameMemberSharedCut(captured.Durable.Native.Application, memberExpected) || captured.Durable.Native.SourceImageSHA256 != captureRequest.SourceImageSHA256 ||
			!reflect.DeepEqual(captured.Binding, initializedCapture.Binding) || product.TailEntries != initializedEffects.TailEntries || product.TailSHA256 != initializedEffects.TailSHA256 || !reflect.DeepEqual(product.Domains, initializedEffects.Domains) {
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
	transitionLeaderPath := filepath.Join(root, "actual-held-auth-initialization-transition.json")
	if err := os.WriteFile(transitionLeaderPath, transitionLeaderRaw, 0600); err != nil {
		t.Fatal(err)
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
		if proof.Version != cm.HashiCorpMemberInitializationTransitionCaptureVersion || !member.LocalOnly || member.Version != cm.HashiCorpMemberStateCaptureHistoryVersion || member.AuthorityService != "auth" || member.ExpectedNodeID != id ||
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
		raw, err := callMemberMethod(unactivatedFollower, "meta-ak", strings.Repeat("m", 32), method, request)
		var denied *cluster.RPCError
		if !errors.As(err, &denied) || denied.Code != cluster.CodePermissionDenied || len(raw) != 0 {
			t.Fatalf("joint transition nonadmin admitted/masked by hold: %s %v", method, err)
		}
	}
	for _, id := range ids {
		state, err := cm.ReadHashiCorpFirstStartServingHistory(t.Context(), roots[id], id, "auth")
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
	t.Logf("real held auth joint transition leader=%s members=3 source=%s target=%s; seed/control/effects/no-attempt same-window only, not a whole-target consumer", transitionLeaderSHA, captureRequest.SourceImageSHA256, target.TargetDigest)

	// New authenticated collector evidence only; preserve the original opaque
	// operator plan/grants below and all existing quiet-window assertions.
	if useCoordinator {
		rollout.pending(t)
	} else {
		authFirstStartCollectWholeInitializationTransition(t, root, ids, roots, states, specs, leader, captureRequest, memberExpected)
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
	for _, key := range []string{"meta-ak", specs[negativeMember].Config.ReplicaAccessKeyID} {
		secret := strings.Repeat("m", 32)
		if key != "meta-ak" {
			secret = specs[negativeMember].Config.ReplicaSecretAccessKey
		}
		raw, err := callMemberMethod(negativeMember, key, secret, cm.MethodMigrationCaptureMember, negativeRequest)
		var denied *cluster.RPCError
		if err == nil || len(raw) != 0 || !errors.As(err, &denied) || (denied.Code != cluster.CodePermissionDenied && denied.Code != cluster.CodeUnauthenticated) {
			t.Fatalf("non-admin/physical member capture admitted or masked by serving hold: %s %v", key, err)
		}
	}
	memberStatusAfter := make(map[string]cm.Status, len(ids))
	for i, id := range ids {
		status, err := authFirstStartServingStatus(httpClient, specs[i].Advertise)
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
	assertAuthFirstStartServingHeld(t, httpClient, nodes, leader, identity)
	memberRuntimeRaw, err := json.Marshal(struct {
		Version              uint32               `json:"version"`
		LeaderEvidenceSHA256 string               `json:"leader_evidence_sha256"`
		Before               map[string]cm.Status `json:"before"`
		After                map[string]cm.Status `json:"after"`
	}{1, leaderEvidenceSHA, memberStatusBefore, memberStatusAfter})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "member-capture-runtime.json"), memberRuntimeRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("real held auth local member captures=3 leaderEvidence=%s zeroActivationFollower=%s; no quorum/product-owner/Complete/serving inference", leaderEvidenceSHA, followerID)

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
			state, err := cm.ReadHashiCorpFirstStartServingHistory(t.Context(), roots[id], id, "auth")
			if err != nil {
				t.Fatalf("read actual auth serving history phase=%s node=%s: %v", phase, id, err)
			}
			originRaw, err := os.ReadFile(cm.HashiCorpFirstStartServingHistoryOriginPath(roots[id]))
			if err != nil || len(originRaw) == 0 {
				t.Fatalf("actual auth history origin missing phase=%s node=%s: %v", phase, id, err)
			}
			if original, exists := servingHistoryOrigins[id]; exists {
				if !bytes.Equal(originRaw, original) {
					t.Fatalf("auth serving history origin changed phase=%s node=%s", phase, id)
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
			if state.Version != 1 || state.NodeID != id || state.AuthorityService != "auth" ||
				state.OriginSHA256 != hex.EncodeToString(originSum[:]) || state.ActivationHoldSHA256 != holdSHA ||
				state.ServingHoldSHA256 != hex.EncodeToString(leafSum[:]) || state.SeedInventorySHA256 != seedSHA ||
				bootstrapErr != nil || len(bootstrap) != sha256.Size || state.BootstrapSHA256 != strings.ToLower(state.BootstrapSHA256) {
				t.Fatalf("auth serving history lost exact origin/hold/member/seed binding phase=%s node=%s: %+v", phase, id, state)
			}
			if original, exists := servingHistoryBootstrap[id]; !exists || original != state.BootstrapSHA256 {
				t.Fatalf("auth serving history differs from the actual initializing seed bootstrap phase=%s node=%s", phase, id)
			}
			wantGrant, shouldBeGranted := authorized[id]
			if state.AuthorizationAttempted != shouldBeGranted || state.Granted != shouldBeGranted {
				t.Fatalf("auth serving history wrong attempted/granted phase=%s node=%s: %+v", phase, id, state)
			}
			intentRaw, intentErr := os.ReadFile(cm.HashiCorpFirstStartServingHistoryIntentPath(roots[id]))
			intentSHA := ""
			if !shouldBeGranted {
				if !errors.Is(intentErr, os.ErrNotExist) || state.AuthorizationSHA256 != "" {
					t.Fatalf("auth Prepare/capture created authorization intent phase=%s node=%s: %v", phase, id, intentErr)
				}
			} else {
				if intentErr != nil || len(intentRaw) == 0 {
					t.Fatalf("auth authorization lacks durable intent phase=%s node=%s: %v", phase, id, intentErr)
				}
				if original, exists := servingHistoryIntents[id]; exists {
					if !bytes.Equal(intentRaw, original) {
						t.Fatalf("auth serving intent changed phase=%s node=%s", phase, id)
					}
				} else {
					servingHistoryIntents[id] = append([]byte(nil), intentRaw...)
				}
				intentSum := sha256.Sum256(intentRaw)
				intentSHA = hex.EncodeToString(intentSum[:])
				grantSum := sha256.Sum256(wantGrant)
				grantRaw, grantErr := os.ReadFile(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id]))
				if grantErr != nil || !bytes.Equal(grantRaw, wantGrant) || state.AuthorizationSHA256 != hex.EncodeToString(grantSum[:]) {
					t.Fatalf("auth intent/grant drifted from original exact plan phase=%s node=%s: %v", phase, id, grantErr)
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
		}{1, "auth", servingHistoryRuntime})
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
		proofBytes = []byte("explicit operator fixture: Auth product serving admission only")
		fixtureProof := sha256.Sum256(proofBytes)
		proofSHA = hex.EncodeToString(fixtureProof[:])
		if err := os.WriteFile(filepath.Join(root, "EXTERNAL-PROOF-SET-IS-A-FIXTURE.txt"), []byte(proofSHA+"\nNo external transition proof-set consumer ran.\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		authorizationSHA = map[string]string{}
		authorizedAt = time.Now().UTC()
		completionNodeID = ids[leader]
		planPath = filepath.Join(root, "serving-release-plan.json")
		plan, err = cm.PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition(t.Context(), planPath, roots, "auth", roots[completionNodeID], proofBytes, authorizedAt)
		if err != nil {
			t.Fatal(err)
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
	assertAuthFirstStartServingHeld(t, httpClient, nodes, leader, identity)
	for _, id := range ids {
		if _, err := os.Lstat(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id])); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("Prepare published a serving grant for %s: %v", id, err)
		}
	}
	recordServingHistory("prepared", nil)
	// Simulate a stopped all-member publication with the exact original bytes
	// for the current leader; the other two members remain durably held.
	if err := cm.PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(roots[completionNodeID], completionNodeID, "auth", roots[completionNodeID], proofSHA, authorizedAt); err != nil {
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
			gate, err := cm.NewHashiCorpFirstStartServingGate(roots[id], id, "auth")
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
			t.Fatalf("authorized auth still supplied strict no-attempt transition: %s %v", method, err)
		}
	}
	legacyGrantedRaw := callTransition(leader, cm.MethodMigrationCaptureInit, captureRequest)
	legacyGranted, legacyGrantedErr := cm.DecodeProductInitializationCapture(legacyGrantedRaw)
	if legacyGrantedErr != nil || legacyGranted.Version != cm.ProductInitializationCaptureHistoryVersion {
		t.Fatalf("legacy auth capture narrowed after grant: %v", legacyGrantedErr)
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
		result, err := cm.ResumeHashiCorpFirstStartServingRelease(t.Context(), planPath, roots)
		if err != nil || !result.Complete || result.PlanSHA256 != plan.SHA256 || result.Members != len(ids) {
			t.Fatalf("actual Auth serving release resume: %+v %v", result, err)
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
	// A grant does not itself change application state. This operation does not
	// claim a never-served phase, absence of Issue calls or serving permission.
	if grantedEffects, err := captureEffects(leader, "admin-ak", strings.Repeat("a", 32), captureRequest); err != nil || grantedEffects.TailEntries != 0 {
		t.Fatalf("unchanged application effects rejected merely for a grant: %+v %v", grantedEffects, err)
	} else {
		if grantedEffects.Capture.Version != cm.ProductInitializationCaptureHistoryVersion {
			t.Fatalf("history protocol Auth granted effects nested capture returned wrong result version: %d", grantedEffects.Capture.Version)
		}
		assertCaptureServingHistory("granted-effects", ids[leader], grantedEffects.Capture.Binding.ServingHistory, true, true)
	}
	expectedCatalog := map[string]bool{"": true}
	assertServices := func(index int, name string) {
		t.Helper()
		meta := authRaftTestClient(t, specs[index].Advertise, identity, "meta-ak", strings.Repeat("m", 32))
		admin := authRaftTestClient(t, specs[index].Advertise, identity, "admin-ak", strings.Repeat("a", 32))
		grant := authFirstStartServingGrant()
		credentials, err := meta.Issue(t.Context(), "meta-ak", grant)
		if err != nil {
			t.Fatalf("authorized product Issue: %v", err)
		}
		verifier, err := identity.Authority()
		if err != nil {
			t.Fatal(err)
		}
		claims, secret, err := verifier.VerifyCredentials(credentials.AccessKeyID, credentials.SecurityToken, grant.TargetNodeID)
		if err != nil || secret != credentials.SecretAccessKey || claims.Principal != identity.Identities["meta-ak"].Principal || claims.ClusterID != identity.ClusterID || claims.AuthEpoch != identity.AuthEpoch || claims.Incarnation != identity.Incarnation || claims.Grant.Operation != grant.Operation || claims.Grant.PlanID != grant.PlanID || claims.Grant.VolumeID != grant.VolumeID || claims.Grant.StorageIncarnation != grant.StorageIncarnation || !claims.Grant.Expires.Equal(grant.Expires) || len(claims.Grant.Objects) != 1 || claims.Grant.Objects[0] != grant.Objects[0] {
			t.Fatalf("product Issue did not preserve the exact source signing identity/grant: claims=%+v err=%v", claims, err)
		}
		if name != "" {
			if _, err := admin.CreateNamespace(t.Context(), clusterauth.NamespacePolicy{Name: name}); err != nil {
				t.Fatalf("authorized namespace commit: %v", err)
			}
			expectedCatalog[name] = true
		}
		catalog, err := meta.Catalog(t.Context())
		if err != nil || len(catalog) != len(expectedCatalog) || authHashiCorpNetNSHasPolicy(catalog, "held-must-not-exist") || authHashiCorpNetNSHasPolicy(catalog, "minority-must-not-exist") {
			t.Fatalf("authorized product catalog=%+v err=%v", catalog, err)
		}
		for expected := range expectedCatalog {
			if !authHashiCorpNetNSHasPolicy(catalog, expected) {
				t.Fatalf("catalog lost expected namespace %q: %+v", expected, catalog)
			}
		}
		if _, err := meta.Lookup("client-ak", ""); err == nil {
			t.Fatal("native snapshot lost the source's disabled identity")
		} else {
			var rpcErr *cluster.RPCError
			if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeUnauthenticated {
				t.Fatalf("disabled identity failed outside native revocation: %v", err)
			}
		}
		response, err := httpClient.Get(specs[index].Advertise + "/healthz")
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("authorized leader health=%d", response.StatusCode)
		}
	}
	assertServices(leader, "authorized-first-start")
	leader, leaderStatus = waitAuthFirstStartServingLeader(t, httpClient, nodes, 3, true, 0)
	if _, err := captureEffects(leader, "admin-ak", strings.Repeat("a", 32), captureRequest); err == nil {
		t.Fatal("business namespace suffix classified as Auth initialization")
	}
	// The persisted original plan must survive actual application advancement;
	// resumption fills only the missing fixed-target grants.
	assertPartialRelease()
	resumeServingRelease()
	resumeActivationTransition("business")
	recordServingHistory("final", plannedAuthorization)
	var commonReleaseSHA string
	for _, id := range ids {
		authorization, err := cm.LoadHashiCorpFirstStartServingAuthorization(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id]))
		if err != nil {
			t.Fatal(err)
		}
		if commonReleaseSHA == "" {
			commonReleaseSHA = authorization.ActivationReleaseSHA256
		}
		if authorization.NodeID != id || authorization.AuthorityService != "auth" || authorization.TransitionProofSetSHA256 != proofSHA || authorization.CompletionNodeID != completionNodeID || authorization.CompletedInventorySHA256 != completedSHA || authorization.ActivationReleaseSHA256 != commonReleaseSHA {
			t.Fatalf("member authorization is not bound to the same operator/release chain: %+v", authorization)
		}
		memberGate, err := cm.NewHashiCorpFirstStartServingGate(roots[id], id, "auth")
		if err != nil {
			t.Fatal(err)
		}
		if err := memberGate.Check(t.Context()); err != nil {
			t.Fatalf("member %s durable authorization rejected: %v", id, err)
		}
		raw, err := os.ReadFile(cm.HashiCorpFirstStartServingAuthorizationPath(roots[id]))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(raw, plannedAuthorization[id]) || authorization.AuthorizedAt != authorizedAt.UTC().Format(time.RFC3339) {
			t.Fatalf("member authorization differs from the durable plan: %s", id)
		}
		sum := sha256.Sum256(raw)
		authorizationSHA[id] = hex.EncodeToString(sum[:])
	}
	t.Logf("actual Auth partial release resumed after business: plan=%s completion=%s members=%d", plan.SHA256, completionNodeID, len(ids))
	oldLeader, oldTerm := leader, leaderStatus.Term
	nodes[oldLeader].stop(t)
	leader, leaderStatus = waitAuthFirstStartServingLeader(t, httpClient, nodes, 3, true, oldTerm)
	replacementCapture, err := capture(leader, "admin-ak", strings.Repeat("a", 32), captureRequest)
	if err != nil || replacementCapture.Owner.NodeID != ids[leader] || replacementCapture.Owner.Term != leaderStatus.Term || replacementCapture.Owner.Term <= initializedCapture.Owner.Term || replacementCapture.Owner.Activation != leaderStatus.Activation || replacementCapture.Durable.Native.Application.Last != 3 || replacementCapture.Durable.Native.Application.DomainApplied["auth"] != 3 {
		t.Fatalf("replacement capture did not bind its current owner and original-image tail: owner=%+v err=%v", replacementCapture.Owner, err)
	}
	if replacementCapture.Version != cm.ProductInitializationCaptureHistoryVersion {
		t.Fatalf("history protocol Auth replacement capture returned wrong result version: %d", replacementCapture.Version)
	}
	assertCaptureServingHistory("replacement-business-tail", ids[leader], replacementCapture.Binding.ServingHistory, true, true)
	if _, err := captureEffects(leader, "admin-ak", strings.Repeat("a", 32), captureRequest); err == nil {
		t.Fatal("replacement classified original source plus business tail as initialization")
	}
	assertServices(leader, "authorized-after-failover")
	resumeServingRelease()
	resumeActivationTransition("reelected")
	recordServingHistory("reelected", plannedAuthorization)
	leader, _ = waitAuthFirstStartServingLeader(t, httpClient, nodes, 4, true, oldTerm)
	minorityFollower := 3 - oldLeader - leader
	nodes[minorityFollower].stop(t)
	minorityBefore, err := authFirstStartServingStatus(httpClient, specs[leader].Advertise)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := capture(leader, "admin-ak", strings.Repeat("a", 32), captureRequest); err == nil {
		t.Fatal("operator capture bypassed fresh quorum in minority")
	}
	if _, err := captureEffects(leader, "admin-ak", strings.Repeat("a", 32), captureRequest); err == nil {
		t.Fatal("effects capture bypassed fresh quorum in minority")
	}
	meta := authRaftTestClient(t, specs[leader].Advertise, identity, "meta-ak", strings.Repeat("m", 32))
	admin := authRaftTestClient(t, specs[leader].Advertise, identity, "admin-ak", strings.Repeat("a", 32))
	if _, err := meta.Issue(t.Context(), "meta-ak", authFirstStartServingGrant()); err == nil {
		t.Fatal("permanent operator authorization bypassed fresh quorum for Issue")
	}
	if _, err := admin.CreateNamespace(t.Context(), clusterauth.NamespacePolicy{Name: "minority-must-not-exist"}); err == nil {
		t.Fatal("permanent operator authorization bypassed fresh quorum for mutation")
	}
	response, err := httpClient.Get(specs[leader].Advertise + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("minority health=%d", response.StatusCode)
	}
	minorityAfter, err := authFirstStartServingStatus(httpClient, specs[leader].Advertise)
	if err != nil || minorityAfter.Last != minorityBefore.Last || minorityAfter.Committed != minorityBefore.Committed || minorityAfter.Applied != minorityBefore.Applied || minorityAfter.HeadHash != minorityBefore.HeadHash {
		t.Fatalf("minority accepted an application suffix: before=%+v after=%+v err=%v", minorityBefore, minorityAfter, err)
	}
	nodes[oldLeader] = startAuthFirstStartServingProcess(t, root, specs[oldLeader])
	leader, _ = waitAuthFirstStartServingLeader(t, httpClient, nodes, 4, true, oldTerm)
	assertServices(leader, "")
	nodes[minorityFollower] = startAuthFirstStartServingProcess(t, root, specs[minorityFollower])
	waitAuthFirstStartServingLeader(t, httpClient, nodes, 4, true, oldTerm)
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
			t.Fatalf("authorization was rewritten across term/reopen: %s", id)
		}
	}
	for _, p := range nodes {
		p.stop(t)
	}
	if useCoordinator {
		rollout.assertFixed(t, "cold-reopen-final")
		t.Logf("public state8 auth Steps prepared/stop/fence/actual Start/activation/authenticated whole/release_pending/serving passed; exact prefix publication fixture; source helper is not full product operator drain")
	}
	if !useCoordinator {
		t.Logf("real AuthServer.Run target voters=3; native source seq=2; complete term=%d; replacement term=%d; post-failover seq=4; external proof-set remains explicit fixture", oldTerm, leaderStatus.Term)
	}
}
