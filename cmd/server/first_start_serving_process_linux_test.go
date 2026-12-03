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
		done <- (&MetaServer{command: command, Identity: spec.Config}).Run(ctx)
	}()
	control := make(chan error, 1)
	go func() { _, err := io.Copy(io.Discard, os.Stdin); control <- err }()
	select {
	case err := <-done:
		t.Fatalf("MetaServer.Run returned before parent cancellation: %v", err)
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

func (p *metaFirstStartServingProcess) assertAlive(t *testing.T) {
	t.Helper()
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
	base := os.Getenv("COMPACTFS_META_FIRST_START_SERVING_ROOT")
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
	root, err := os.MkdirTemp(base, "meta-first-start-serving-")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("retained Meta product first-start evidence: %s", root)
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
	if err := source.authority.InstallMigrationFence(source.ctx, fence); err != nil {
		t.Fatal(err)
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
	tlsFixture := writeMetaHashiCorpTLS(t, filepath.Join(root, "tls"), ids)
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
		roots[id] = filepath.Join(root, id, "authority")
		states[id] = filepath.Join(roots[id], "hashicorp")
	}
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
	hold, err := cm.BuildHashiCorpFirstStartActivationHoldWithServing(fence.MigrationID, manifest, target, hex.EncodeToString(bundleSum[:]), seedSHA, now, "meta")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if err := cm.PublishHashiCorpFirstStartActivationHold(roots[id], hold); err != nil {
			t.Fatal(err)
		}
		if err := cm.PublishHashiCorpFirstStartServingHold(roots[id], id, "meta"); err != nil {
			t.Fatal(err)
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
	for i, id := range ids {
		identity.Identities["replica-"+id] = cluster.Identity{Principal: id, Roles: []string{"meta"}, SecretAccessKey: strings.Repeat(fmt.Sprint(i+1), 32)}
	}
	metaURLs := make([]string, len(ids))
	for i := range ids {
		metaURLs[i] = "http://" + httpAddresses[i]
	}
	identity.MetaServer, identity.MetaServers = metaURLs[0], metaURLs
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
		cfg.Consensus = &cluster.ConsensusConfig{Version: 1, GroupID: target.GroupID, Generation: target.Generation, Engine: "hashicorp-raft", Members: consensusMembers, Hashicorp: &cluster.HashicorpConsensusConfig{GroupID: target.GroupID, Generation: target.Generation, Bind: raftMembers[i].Address, Advertise: raftMembers[i].Address, Members: raftMembers, CAFile: tlsFixture.caFile, CertificateFile: tlsFixture.certFiles[i], PrivateKeyFile: tlsFixture.keyFiles[i], ServerName: "127.0.0.1", PeerCertificates: tlsFixture.pins}}
		configPath := writeConfig(id, cfg)
		args := []string{"meta", "-c", toml, "--cluster-config", configPath, "--listen", httpAddresses[i], "--advertise", metaURLs[i], "--metadata", filepath.Join(nativeRoot, "namespace.db"), "--metadata-engine", meta.EngineBolt, "--cluster-index", filepath.Join(nativeRoot, "placement.db"), "--authority-directory", roots[id], "--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local", "--chunk-size", "64KiB", "--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false", "--gw", gatewayURL}
		specs[i] = metaFirstStartServingSpec{Config: cfg, Args: args, Label: id, Advertise: metaURLs[i], Ports: []string{httpAddresses[i], raftMembers[i].Address}}
		nodes[i] = startMetaFirstStartServingProcess(t, root, specs[i])
	}
	// The third native manifest file is the actual WAL-only writerlease
	// participant payload. Its copied bytes are evidence; the product manager
	// reconstructs from Authority snapshot/WAL, never from this evidence file.
	dataNodes := make([]*metaFirstStartServingProcess, len(identity.DataNodeIDs))
	for i, id := range identity.DataNodeIDs {
		keys := identity.NodeKeys[id]
		cfg := cluster.Config{Version: cluster.ProtocolVersion, Role: "data", ClusterID: identity.ClusterID, Incarnation: identity.Incarnation, AuthEpoch: identity.AuthEpoch, NodeID: id, MetaNodeID: identity.MetaNodeID, MetaServer: identity.MetaServer, MetaServers: metaURLs, AccessKeyID: id, SecretAccessKey: identity.Identities[id].SecretAccessKey, OwnKeys: &keys}
		address := backupFreeAddress(t)
		configPath := writeConfig(id, cfg)
		args := []string{"data", "-c", toml, "--cluster-config", configPath, "--listen", address, "--advertise", "http://" + address, "--directory", filepath.Join(root, id), "--heartbeat", "40ms", "--request-timeout", "10s", "--gw", gatewayURL}
		dataNodes[i] = startMetaFirstStartServingProcess(t, root, metaFirstStartServingSpec{Config: cfg, Args: args, Label: id, Advertise: "http://" + address, Ports: []string{address}})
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
	completed, err := cm.InspectHashiCorpTargetState(target, states, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	completedPath := filepath.Join(root, "completed-inventory.json")
	if err := cm.PublishHashiCorpTargetStateInventory(completedPath, target, completed); err != nil {
		t.Fatal(err)
	}
	completedSHA, err := cm.HashiCorpTargetStateInventorySHA256(target, completed)
	if err != nil {
		t.Fatal(err)
	}
	releaseAt := time.Now().UTC()
	for _, id := range ids {
		if err := cm.PublishHashiCorpConversionEvidence(roots[id], manifest, target, receiptPath, completedPath); err != nil {
			t.Fatal(err)
		}
		if err := cm.PublishHashiCorpFirstStartActivationRelease(roots[id], hold, completedSHA, releaseAt); err != nil {
			t.Fatal(err)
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
	// actual owner window. The unchanged v1 evidence above remains available.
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
	if effects.Version != 1 || effects.TailEntries < 4 || effects.TailEntries != effects.Capture.Live.Last-image.Last || len(effects.Domains) != 3 || effects.Capture.Durable.Native.SourceImageSHA256 != captureRequest.SourceImageSHA256 || effects.Capture.Binding != capture.Binding || effects.Capture.Owner.NodeID != ids[leader] {
		t.Fatalf("actual effects lost source/target/owner/tail binding: %+v", effects)
	}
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
	proofBytes := []byte("explicit operator fixture: Meta product serving admission only")
	fixtureProof := sha256.Sum256(proofBytes)
	proofSHA := hex.EncodeToString(fixtureProof[:])
	if err := os.WriteFile(filepath.Join(root, "EXTERNAL-PROOF-SET-IS-A-FIXTURE.txt"), []byte(proofSHA+"\nNo whole-transition proof-set consumer ran. Writerlease native evidence is actual participant payload, not an independently installed DB.\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	authorizationSHA := map[string]string{}
	authorizedAt := time.Now().UTC()
	completionNodeID := ids[leader]
	planPath := filepath.Join(root, "serving-release-plan.json")
	rootsRaw, err := json.Marshal(roots)
	if err != nil {
		t.Fatal(err)
	}
	rootsMapPath := filepath.Join(root, "serving-release-destination-dirs.json")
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
	plan, err := cm.PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition(t.Context(), planPath, roots, "meta", roots[completionNodeID], proofBytes, authorizedAt)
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
	resumeServingRelease := func() {
		t.Helper()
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
	if err := os.WriteFile(filepath.Join(root, "product-capture-v1-after-business.json"), afterBusinessRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("actual business tail strict effects rejected; unchanged v1 capture=%s currentLast=%d", afterBusiness.SHA256, afterBusiness.Live.Last)
	// Resume uses the persisted original completion/time/proof even after the
	// granted leader has committed real Files and native business mutations.
	assertPartialRelease()
	resumeServingRelease()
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
	nodes[oldLeader] = startMetaFirstStartServingProcess(t, root, specs[oldLeader])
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
	nodes[minorityFollower] = startMetaFirstStartServingProcess(t, root, specs[minorityFollower])
	waitMetaFirstStartServingLeader(t, httpClient, nodes, recoveredStatus.Last, true, oldTerm)
	resumeServingRelease()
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
	for _, p := range nodes {
		p.stop(t)
	}
	for _, p := range dataNodes {
		p.stop(t)
	}
	t.Logf("actual MetaServer.Run voters=3 RF3 Data=3 sourcecut=%d Complete observed=%d initialized=%d ready=%d replacementterm=%d recoveredterm=%d; operator proof-set fixture only", image.Last, completeStatus.Last, initializedStatus.Last, readyStatus.Last, replacementStatus.Term, recoveredStatus.Term)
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
