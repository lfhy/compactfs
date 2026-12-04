//go:build linux

package auth

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raft"
)

const authNativeSnapshotHelperEnv = "CPFS_AUTH_NATIVE_SNAPSHOT_HELPER"

type authNativeSnapshotProcessSpec struct {
	Identity                                                  cluster.Config
	Directory, StatePath, NodeID, PeerNodeID, Engine, GroupID string
	NativeIncarnation, FailurePath                            string
	Initial, HoldInbound                                      bool
	Address, Certificate, PrivateKey, CA                      string
	Members                                                   []hashicorpraft.Member
	Pins                                                      map[string]string
}

// Hold only the test-owned inbound transport until Start has returned and the
// parent records the old native/Authority baseline. Close unblocks Accept.
type authNativeHeldListener struct {
	net.Listener
	resume, closed        chan struct{}
	resumeOnce, closeOnce sync.Once
}

func (l *authNativeHeldListener) Accept() (net.Conn, error) {
	select {
	case <-l.resume:
		return l.Listener.Accept()
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *authNativeHeldListener) Close() error {
	l.closeOnce.Do(func() { close(l.closed) })
	return l.Listener.Close()
}

type authNativeSnapshotRequest struct{ Op, Path, MembershipPath, EvidencePath string }
type authNativeRestoreEvent struct {
	Before, Cut, After uint64
	Runtime            bool
}
type authNativeSnapshotResponse struct {
	Status                      cm.Status
	Sequence                    uint64
	Digest, Error, RejectedCode string
	ControlAvailable            bool
	Restores                    []authNativeRestoreEvent
	GateError                   string
	EngineError                 string
	HashiCorp                   hashicorpraft.Status
}

// This helper runs the real Auth native store and the same registration helper
// as AuthServer, in a separate process. The source has one weighted voter; the
// target has three real mTLS voters. It does not implement operator rollout.
func TestAuthNativeSnapshotProcessHelper(t *testing.T) {
	path := os.Getenv(authNativeSnapshotHelperEnv)
	if path == "" {
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var spec authNativeSnapshotProcessSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := cm.Config{Directory: spec.Directory, ClusterID: spec.Identity.ClusterID, NodeID: spec.NodeID,
		PeerNodeID: spec.PeerNodeID, Epoch: spec.Identity.AuthEpoch, Incarnation: spec.Identity.Incarnation,
		Role: cm.Follower, ReplicationTimeout: 2 * time.Second, Engine: cm.EngineID(spec.Engine), EngineVersion: cm.EngineVersionV1,
		Weighted: spec.Engine == string(cm.EngineWeightedRaft)}
	var inbound *authNativeHeldListener
	if !cfg.Weighted {
		certificate, err := tls.LoadX509KeyPair(spec.Certificate, spec.PrivateKey)
		if err != nil {
			t.Fatal(err)
		}
		pem, err := os.ReadFile(spec.CA)
		if err != nil {
			t.Fatal(err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(pem) {
			t.Fatal("invalid fixture CA")
		}
		file := os.NewFile(3, "retained-raft-listener")
		listener, err := net.FileListener(file)
		_ = file.Close()
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		var accepted net.Listener = listener
		if spec.HoldInbound {
			inbound = &authNativeHeldListener{Listener: listener, resume: make(chan struct{}), closed: make(chan struct{})}
			accepted = inbound
		}
		transport := &hashicorpraft.SecureTransport{Certificate: certificate, RootCAs: roots, ServerName: "127.0.0.1", PeerCertificates: spec.Pins,
			Listen: func(string, string) (net.Listener, error) { return accepted, nil }}
		cfg.Hashicorp = &cm.HashicorpConfig{GroupID: spec.GroupID, Generation: 2, Bind: spec.Address, Advertise: spec.Address, Members: spec.Members, Transport: transport, TrailingLogs: 1, SnapshotThreshold: 1 << 20, SnapshotInterval: time.Hour, Logger: hclog.New(&hclog.LoggerOptions{Name: spec.NodeID, Level: hclog.Debug, Output: os.Stderr})}
	}
	a, err := cm.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	nativeIdentity := spec.Identity
	if spec.NativeIncarnation != "" {
		nativeIdentity.Incarnation = spec.NativeIncarnation
	}
	native, err := clusterauth.NewServer(clusterauth.Config{Identity: nativeIdentity, StatePath: spec.StatePath, Gate: a.Check})
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	defer func() { _ = a.Close(); _ = native.Close(context.Background()) }()
	var running atomic.Bool
	var restoreMu sync.Mutex
	var restores []authNativeRestoreEvent
	if cfg.Weighted {
		if err := registerAuthAuthority(a, native); err != nil {
			t.Fatal(err)
		}
	} else {
		// The target wraps the actual callback only to record whether Restore
		// occurred before or after Node.Start returned.
		if err := a.Register("auth", native.Apply); err != nil {
			t.Fatal(err)
		}
		if err := a.RegisterWatermark("auth", native.AppliedSequence); err != nil {
			t.Fatal(err)
		}
		participant := native.SnapshotParticipant()
		restore := participant.Restore
		participant.Restore = func(ctx context.Context, cut cm.SnapshotDomain) error {
			before, _ := native.AppliedSequence(ctx)
			err := restore(ctx, cut)
			after, _ := native.AppliedSequence(ctx)
			if err == nil {
				restoreMu.Lock()
				restores = append(restores, authNativeRestoreEvent{before, cut.Applied, after, running.Load()})
				restoreMu.Unlock()
			}
			return err
		}
		if err := a.RegisterSnapshotParticipant("auth", participant); err != nil {
			t.Fatal(err)
		}
		native.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
			_, err := a.Transact(ctx, "auth", prepare)
			return err
		})
	}
	activate := func(ctx context.Context, _ cm.Status) error {
		seed, err := native.ReplicationSeed(ctx)
		if err != nil {
			return err
		}
		return a.Bootstrap(ctx, "auth", seed)
	}
	if cfg.Weighted {
		rc := raft.Config{Directory: filepath.Join(spec.Directory, "raft"), ClusterID: cfg.ClusterID, NodeID: cfg.NodeID,
			Members: []raft.Member{{ID: cfg.NodeID, Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond,
			HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
		if spec.Initial {
			if err := raft.Initialize(rc); err != nil {
				t.Fatal(err)
			}
		}
		err = a.StartWeightedRaft(ctx, rc, activate)
	} else {
		err = a.StartHashiCorpRaft(ctx, activate)
	}
	if err != nil {
		if spec.FailurePath != "" {
			_ = os.WriteFile(spec.FailurePath, []byte(err.Error()), 0o600)
		}
		t.Fatal(err)
	}
	running.Store(true)
	decoder, encoder := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	for {
		var request authNativeSnapshotRequest
		if err := decoder.Decode(&request); err != nil {
			if !errors.Is(err, io.EOF) {
				t.Fatal(err)
			}
			return
		}
		operation, stop := context.WithTimeout(ctx, 4*time.Second)
		response := authNativeSnapshotResponse{}
		var operationErr error
		switch request.Op {
		case "resume-inbound":
			if inbound == nil {
				operationErr = errors.New("fixture has no held inbound listener")
			} else {
				inbound.resumeOnce.Do(func() { close(inbound.resume) })
			}
		case "disable":
			operationErr = native.DisableKey(operation, "client-ak")
		case "capture":
			var payload []byte
			payload, operationErr = a.CaptureAuthoritySnapshotImage(operation)
			if operationErr == nil {
				operationErr = os.WriteFile(request.Path, payload, 0o600)
			}
		case "fence", "fence-hashicorp", "fence-hashicorp-rollout":
			var manifest cm.AuthorityMigrationManifest
			manifest, operationErr = cm.LoadAuthorityMigrationManifest(spec.Directory)
			if operationErr == nil {
				fence := cm.MigrationFence{Format: "compactfs-authority-migration-fence", FormatVersion: 1,
					MigrationID: strings.Repeat("a", 32), AuthorityMigrationID: manifest.MigrationID, NativeMigrationID: strings.Repeat("b", 32),
					Destination: cm.MigrationEngine{Engine: cm.EngineWeightedRaft, Version: cm.EngineVersionV1}, Source: manifest.Source}
				// The separate product first-start regression binds the actual
				// native manifest and cross-engine destination. Keep the original
				// snapshot regression's legacy fence semantics unchanged.
				if request.Op == "fence-hashicorp" || request.Op == "fence-hashicorp-rollout" {
					fence.Destination = manifest.Destination
					fence.NativeMigrationID = request.Path
				}
				var evidence cm.WeightedSourceMembershipEvidence
				evidence, operationErr = a.CaptureWeightedSourceMembershipEvidence(operation, manifest, fence.MigrationID, time.Now().UTC())
				if operationErr == nil {
					operationErr = cm.PublishWeightedSourceMembershipEvidence(request.MembershipPath, manifest, evidence)
				}
				if operationErr == nil && request.Op == "fence-hashicorp-rollout" {
					var payload []byte
					payload, operationErr = json.Marshal(cm.MigrationFenceRequest{Fence: fence})
					if operationErr == nil {
						var value any
						value, operationErr = authMigrationAdmin(a, func() *clusterauth.Server { return native })(operation, cluster.Principal{ID: "operator", Roles: []string{"admin"}}, cm.MethodMigrationFence, payload)
						if operationErr == nil {
							var raw []byte
							raw, operationErr = json.Marshal(value)
							if operationErr == nil {
								operationErr = authInitializationTransitionWriteNew(request.EvidencePath, raw)
							}
						}
					}
				} else if operationErr == nil {
					operationErr = a.InstallMigrationFence(operation, fence)
				}
			}
		case "verify":
			_, operationErr = native.Lookup("meta-ak", "")
			response.ControlAvailable = operationErr == nil
			if operationErr == nil {
				_, rejected := native.Lookup("client-ak", "")
				var rpcError *cluster.RPCError
				if errors.As(rejected, &rpcError) {
					response.RejectedCode = rpcError.Code
				}
			}
		case "append":
			name := request.Path
			if name == "" {
				name = "after-native-restore"
			}
			_, operationErr = native.CreateNamespace(operation, clusterauth.NamespacePolicy{Name: name})
		case "snapshot":
			operationErr = a.CreateHashiCorpSnapshot(operation)
		case "status":
		case "gate":
			if err := a.Check(operation); err != nil {
				response.GateError = err.Error()
			}
		default:
			operationErr = fmt.Errorf("unknown fixture operation %q", request.Op)
		}
		response.Status = a.Status()
		var engineErr error
		response.HashiCorp, engineErr = a.HashiCorpStatus()
		if engineErr != nil {
			response.EngineError = engineErr.Error()
		}
		restoreMu.Lock()
		response.Restores = append([]authNativeRestoreEvent(nil), restores...)
		restoreMu.Unlock()
		response.Sequence, _ = native.AppliedSequence(operation)
		response.Digest, err = native.ReplicationDigest(operation)
		if operationErr == nil {
			operationErr = err
		}
		if operationErr != nil {
			response.Error = operationErr.Error()
		}
		stop()
		if err := encoder.Encode(response); err != nil {
			t.Fatal(err)
		}
	}
}

type authNativeSnapshotProcess struct {
	command      *exec.Cmd
	input        io.WriteCloser
	output       *os.File
	decoder      *json.Decoder
	done         chan error
	stopped      bool
	failurePath  string
	allowFailure bool
}

func startAuthNativeSnapshotProcess(t *testing.T, root string, spec authNativeSnapshotProcessSpec, listener *net.TCPListener) *authNativeSnapshotProcess {
	t.Helper()
	specFile, err := os.CreateTemp(root, spec.NodeID+"-"+spec.Engine+"-*.json")
	if err != nil {
		t.Fatal(err)
	}
	path := specFile.Name()
	if err := specFile.Close(); err != nil {
		t.Fatal(err)
	}
	if spec.FailurePath == "" {
		spec.FailurePath = path + ".start-error"
	}
	raw, _ := json.Marshal(spec)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	log, err := os.OpenFile(path+".log", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(os.Args[0], "-test.run=^TestAuthNativeSnapshotProcessHelper$", "-test.count=1", "-test.timeout=90s")
	command.Env = append(os.Environ(), authNativeSnapshotHelperEnv+"="+path, "GOMAXPROCS=2")
	command.Stderr = log
	input, err := command.StdinPipe()
	if err != nil {
		_ = log.Close()
		t.Fatal(err)
	}
	output, err := command.StdoutPipe()
	if err != nil {
		_ = input.Close()
		_ = log.Close()
		t.Fatal(err)
	}
	var file *os.File
	if listener != nil {
		file, err = listener.File()
		if err != nil {
			_ = input.Close()
			_ = output.Close()
			_ = log.Close()
			t.Fatal(err)
		}
		command.ExtraFiles = []*os.File{file}
	}
	if err := command.Start(); err != nil {
		if file != nil {
			_ = file.Close()
		}
		_ = input.Close()
		_ = output.Close()
		_ = log.Close()
		t.Fatal(err)
	}
	if file != nil {
		_ = file.Close()
	}
	p := &authNativeSnapshotProcess{command: command, input: input, output: output.(*os.File), decoder: json.NewDecoder(output), done: make(chan error, 1), failurePath: spec.FailurePath}
	go func() { err := command.Wait(); _ = log.Close(); p.done <- err }()
	t.Cleanup(func() { p.stop(t) })
	return p
}

func (p *authNativeSnapshotProcess) stop(t *testing.T) {
	t.Helper()
	if p.stopped {
		return
	}
	p.stopped = true
	_ = p.input.Close()
	select {
	case err := <-p.done:
		if err != nil && !p.allowFailure {
			t.Errorf("Auth snapshot helper exit: %v", err)
		}
	case <-time.After(8 * time.Second):
		_ = p.command.Process.Kill()
		<-p.done
		t.Error("Auth snapshot helper failed to join")
	}
}

func (p *authNativeSnapshotProcess) call(t *testing.T, request authNativeSnapshotRequest) authNativeSnapshotResponse {
	t.Helper()
	response, err := p.request(request)
	if err != nil {
		t.Fatal(err)
	}
	return response
}

func (p *authNativeSnapshotProcess) request(request authNativeSnapshotRequest) (authNativeSnapshotResponse, error) {
	var response authNativeSnapshotResponse
	if err := json.NewEncoder(p.input).Encode(request); err != nil {
		// A preflight-rejected helper may exit before the first request is
		// written. Preserve the real startup failure in either pipe ordering;
		// EPIPE/closed pipe by itself never proves the expected rejection.
		failure, _ := os.ReadFile(p.failurePath)
		return response, fmt.Errorf("Auth snapshot helper request: %v; startup failure=%q", err, failure)
	}
	if err := p.output.SetReadDeadline(time.Now().Add(12 * time.Second)); err != nil {
		return response, err
	}
	if err := p.decoder.Decode(&response); err != nil {
		failure, _ := os.ReadFile(p.failurePath)
		return response, fmt.Errorf("Auth snapshot helper response: %v; startup failure=%q", err, failure)
	}
	if response.Error != "" {
		return response, fmt.Errorf("Auth snapshot operation %s: %s", request.Op, response.Error)
	}
	return response, nil
}

func waitAuthNativeSnapshotLeader(t *testing.T, processes []*authNativeSnapshotProcess, sequence uint64) int {
	t.Helper()
	deadline := time.Now().Add(35 * time.Second)
	last := make([]authNativeSnapshotResponse, len(processes))
	for time.Now().Before(deadline) {
		leader, converged := -1, true
		for i, p := range processes {
			r := p.call(t, authNativeSnapshotRequest{Op: "status"})
			last[i] = r
			if r.Status.Active && r.Status.Role == cm.Leader {
				leader = i
			}
			if r.Sequence != sequence || r.Status.Applied != sequence {
				converged = false
			}
		}
		if leader >= 0 && converged {
			return leader
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("Auth snapshot cluster did not converge/activate at %d: %+v", sequence, last)
	return -1
}

func TestAuthNativeSnapshotWeightedToHashiCorpProcesses(t *testing.T) {
	root, err := os.MkdirTemp("", "cpfs-auth-native-process-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if t.Failed() || os.Getenv("CPFS_AUTH_NATIVE_SNAPSHOT_KEEP") == "1" {
			t.Logf("retained Auth native process evidence: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Error(err)
		}
	})
	identity := cluster.Config{Version: cluster.ProtocolVersion, Role: "auth", ClusterID: "auth-native-migration", NodeID: clusterauth.NodeID, MultiUser: true, Namespaces: map[string]string{"": ""},
		MetaNodeID: "meta", MetaServer: "http://127.0.0.1:1", AuthEpoch: 3, Incarnation: "exact-native-generation",
		Identities: map[string]cluster.Identity{
			"meta-ak":   {Principal: "meta", Roles: []string{"meta"}, SecretAccessKey: strings.Repeat("m", 32)},
			"admin-ak":  {Principal: "operator", Roles: []string{"admin"}, SecretAccessKey: strings.Repeat("a", 32)},
			"client-ak": {Principal: "writer", Roles: []string{"client"}, SecretAccessKey: strings.Repeat("c", 32)}},
		NodeKeys: map[string]cluster.NodeKeys{"data-1": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}}}
	sourceSpec := authNativeSnapshotProcessSpec{Identity: identity, Directory: filepath.Join(root, "weighted-authority"), StatePath: filepath.Join(root, "weighted-auth.db"),
		NodeID: "weighted-source", PeerNodeID: "raft:weighted-native-source", Engine: string(cm.EngineWeightedRaft), Initial: true}
	source := startAuthNativeSnapshotProcess(t, root, sourceSpec, nil)
	waitAuthNativeSnapshotLeader(t, []*authNativeSnapshotProcess{source}, 1)
	source.call(t, authNativeSnapshotRequest{Op: "disable"})
	imagePath := filepath.Join(root, "source-image.bin")
	captured := source.call(t, authNativeSnapshotRequest{Op: "capture", Path: imagePath})
	if captured.Sequence != 2 || captured.Status.DomainApplied["auth"] != 2 {
		t.Fatal("source has no exact nonzero native cut")
	}
	verified := source.call(t, authNativeSnapshotRequest{Op: "verify"})
	if !verified.ControlAvailable || verified.RejectedCode != cluster.CodeUnauthenticated {
		t.Fatal("source revocation fixture was not effective")
	}
	source.stop(t)
	manifest, err := cm.PlanAuthorityMigrationTo(sourceSpec.Directory, cm.EngineHashiCorpRaft, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	sourceSpec.Initial = false
	source = startAuthNativeSnapshotProcess(t, root, sourceSpec, nil)
	waitAuthNativeSnapshotLeader(t, []*authNativeSnapshotProcess{source}, 2)
	membershipPath := filepath.Join(root, "source-membership.json")
	source.call(t, authNativeSnapshotRequest{Op: "fence", MembershipPath: membershipPath})
	source.stop(t)
	image, err := os.ReadFile(imagePath)
	if err != nil {
		t.Fatal(err)
	}
	imageDirectory := filepath.Join(root, "image")
	if err = os.Mkdir(imageDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err = cm.PublishAuthoritySnapshotImageArtifact(imageDirectory, manifest, image, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	ids := []string{"auth-1", "auth-2", "auth-3"}
	tlsFixture := writeAuthHashiCorpTLS(t, filepath.Join(root, "tls"), ids)
	listeners := make([]*net.TCPListener, 3)
	members := make([]hashicorpraft.Member, 3)
	targetMembers := make([]cm.HashiCorpTargetMember, 3)
	authorityRoots := map[string]string{}
	destinations := map[string]string{}
	for i, id := range ids {
		listeners[i], err = net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = listeners[i].Close() })
		address := listeners[i].Addr().String()
		members[i] = hashicorpraft.Member{ID: id, Address: address}
		targetMembers[i] = cm.HashiCorpTargetMember{NodeID: id, Address: address, PeerNodeID: "raft:" + id, Incarnation: identity.Incarnation, Epoch: identity.AuthEpoch, CertificateFingerprint: tlsFixture.pins[id]}
		authorityRoots[id] = filepath.Join(root, id)
		destinations[id] = filepath.Join(authorityRoots[id], "hashicorp")
	}
	target, err := cm.NewHashiCorpTargetManifest(manifest, identity.ClusterID, "auth-native-hashicorp-target", 2, identity.AuthEpoch, targetMembers, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if err = cm.PrepareHashiCorpAuthorityRootSet(sourceSpec.Directory, target, authorityRoots, filepath.Join(root, "authority-root-quarantine")); err != nil {
		t.Fatal(err)
	}
	if err = cm.ValidateHashiCorpAuthorityRootSet(target, manifest, authorityRoots); err != nil {
		t.Fatal(err)
	}
	if _, err = cm.PrepareHashiCorpAuthoritySeed(cm.HashiCorpAuthoritySeedSpec{Authority: manifest, Target: target, SourceDirectory: sourceSpec.Directory,
		SourceFenceID: strings.Repeat("a", 32), SourceMembershipPath: membershipPath, ImageDir: imageDirectory, Destinations: destinations,
		Quarantine: filepath.Join(root, "quarantine"), Inventory: filepath.Join(root, "inventory.json")}); err != nil {
		t.Fatal(err)
	}
	negativeRoots := map[string]string{}
	negativeDestinations := map[string]string{}
	for _, id := range ids {
		negativeRoots[id] = filepath.Join(root, "negative", id)
		negativeDestinations[id] = filepath.Join(negativeRoots[id], "hashicorp")
	}
	if err = cm.PrepareHashiCorpAuthorityRootSet(sourceSpec.Directory, target, negativeRoots, filepath.Join(root, "negative-authority-root-quarantine")); err != nil {
		t.Fatal(err)
	}
	if err = cm.ValidateHashiCorpAuthorityRootSet(target, manifest, negativeRoots); err != nil {
		t.Fatal(err)
	}
	if _, err = cm.PrepareHashiCorpAuthoritySeed(cm.HashiCorpAuthoritySeedSpec{Authority: manifest, Target: target, SourceDirectory: sourceSpec.Directory,
		SourceFenceID: strings.Repeat("a", 32), SourceMembershipPath: membershipPath, ImageDir: imageDirectory, Destinations: negativeDestinations,
		Quarantine: filepath.Join(root, "negative-quarantine")}); err != nil {
		t.Fatal(err)
	}
	badSpec := authNativeSnapshotProcessSpec{Identity: identity, Directory: filepath.Join(root, "negative", ids[0]), StatePath: filepath.Join(root, "negative", ids[0], "auth.db"),
		NodeID: ids[0], PeerNodeID: "raft:" + ids[0], Engine: string(cm.EngineHashiCorpRaft), GroupID: target.GroupID, Address: members[0].Address, Members: members, Pins: tlsFixture.pins,
		Certificate: tlsFixture.certFiles[0], PrivateKey: tlsFixture.keyFiles[0], CA: tlsFixture.caFile,
		NativeIncarnation: "wrong-native-generation", FailurePath: filepath.Join(root, "negative-start-error.txt")}
	negative := startAuthNativeSnapshotProcess(t, root, badSpec, listeners[0])
	select {
	case exitErr := <-negative.done:
		negative.stopped = true
		_ = negative.input.Close()
		if exitErr == nil {
			t.Fatal("mismatched native generation process started")
		}
	case <-time.After(15 * time.Second):
		t.Fatal("mismatched native generation process did not fail closed")
	}
	failure, err := os.ReadFile(badSpec.FailurePath)
	if err != nil || !strings.Contains(string(failure), "Auth snapshot generation, signing identity or watermark mismatch") {
		t.Fatalf("negative failed outside the native restore gate: %q %v", failure, err)
	}
	badIdentity := identity
	badIdentity.Incarnation = badSpec.NativeIncarnation
	checkpoint, err := clusterauth.InspectCheckpoint(context.Background(), badSpec.StatePath, badIdentity)
	if err != nil || checkpoint.Sequence != 0 {
		t.Fatalf("failed native restore modified or retained the owned database: %+v %v", checkpoint, err)
	}
	processes := make([]*authNativeSnapshotProcess, 3)
	specs := make([]authNativeSnapshotProcessSpec, 3)
	for i, id := range ids {
		spec := authNativeSnapshotProcessSpec{Identity: identity, Directory: filepath.Join(root, id), StatePath: filepath.Join(root, id, "auth.db"), NodeID: id, PeerNodeID: "raft:" + id,
			Engine: string(cm.EngineHashiCorpRaft), GroupID: target.GroupID, Address: members[i].Address, Members: members, Pins: tlsFixture.pins,
			Certificate: tlsFixture.certFiles[i], PrivateKey: tlsFixture.keyFiles[i], CA: tlsFixture.caFile}
		specs[i] = spec
		processes[i] = startAuthNativeSnapshotProcess(t, root, spec, listeners[i])
	}
	leader := waitAuthNativeSnapshotLeader(t, processes, 2)
	for _, p := range processes {
		r := p.call(t, authNativeSnapshotRequest{Op: "status"})
		if r.Digest != captured.Digest || r.Status.HeadHash != captured.Status.HeadHash || r.Status.DomainApplied["auth"] != 2 {
			t.Fatal("HashiCorp restored a different native or Authority cut")
		}
	}
	r := processes[leader].call(t, authNativeSnapshotRequest{Op: "verify"})
	if !r.ControlAvailable || r.RejectedCode != cluster.CodeUnauthenticated {
		t.Fatal("restored revoke rejection was not bound to an available Auth leader")
	}
	processes[leader].call(t, authNativeSnapshotRequest{Op: "snapshot"})
	processes[leader].call(t, authNativeSnapshotRequest{Op: "append"})
	waitAuthNativeSnapshotLeader(t, processes, 3)
	for _, p := range processes {
		p.stop(t)
	}
	runAuthNativeTailNegatives(t, root, specs, listeners)
	for i, spec := range specs {
		processes[i] = startAuthNativeSnapshotProcess(t, root, spec, listeners[i])
	}
	leader = waitAuthNativeSnapshotLeader(t, processes, 3)
	for _, p := range processes {
		r := p.call(t, authNativeSnapshotRequest{Op: "status"})
		retained := false
		for _, event := range r.Restores {
			retained = retained || !event.Runtime && event.Before == 3 && event.Cut == 2 && event.After == 3
		}
		if !retained {
			t.Fatalf("startup did not retain native tail for verified older snapshot: %+v", r.Restores)
		}
	}
	t.Run("runtime-install-snapshot", func(t *testing.T) {
		lagging := (leader + 1) % len(processes)
		beforeRestart := processes[lagging].call(t, authNativeSnapshotRequest{Op: "status"})
		if beforeRestart.Sequence != 3 || beforeRestart.Status.Last != 3 || beforeRestart.Status.Committed != 3 ||
			beforeRestart.Status.Applied != 3 || beforeRestart.Status.DomainApplied["auth"] != 3 {
			t.Fatalf("lagging follower has no exact native and Authority tail baseline: %+v", beforeRestart)
		}
		processes[lagging].stop(t)
		var live []*authNativeSnapshotProcess
		for i, p := range processes {
			if i != lagging {
				live = append(live, p)
			}
		}
		processes[leader].call(t, authNativeSnapshotRequest{Op: "append", Path: "runtime-four"})
		waitAuthNativeSnapshotLeader(t, live, 4)
		processes[leader].call(t, authNativeSnapshotRequest{Op: "append", Path: "runtime-five"})
		waitAuthNativeSnapshotLeader(t, live, 5)
		processes[leader].call(t, authNativeSnapshotRequest{Op: "snapshot"})
		// The retained parent listener prevents port reuse but can queue TCP while
		// the child is stopped. Retire those owned queued sockets before restart.
		if err := listeners[lagging].SetDeadline(time.Now().Add(10 * time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		for {
			connection, err := listeners[lagging].Accept()
			if err != nil {
				if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
					break
				}
				t.Fatal(err)
			}
			_ = connection.Close()
		}
		if err := listeners[lagging].SetDeadline(time.Time{}); err != nil {
			t.Fatal(err)
		}
		restartSpec := specs[lagging]
		restartSpec.HoldInbound = true
		processes[lagging] = startAuthNativeSnapshotProcess(t, root, restartSpec, listeners[lagging])
		held := processes[lagging].call(t, authNativeSnapshotRequest{Op: "status"})
		// Startup verifies the older seed snapshot against the complete original
		// durable tail and native contents without rewinding Authority. Retaining
		// that local cut does not supply fresh quorum or lifecycle readiness.
		if held.Sequence != beforeRestart.Sequence || held.Digest != beforeRestart.Digest ||
			held.Status.Last != beforeRestart.Status.Last || held.Status.Committed != beforeRestart.Status.Committed ||
			held.Status.Applied != beforeRestart.Status.Applied || held.Status.HeadHash != beforeRestart.Status.HeadHash ||
			!reflect.DeepEqual(held.Status.DomainApplied, beforeRestart.Status.DomainApplied) || held.Status.Active || held.Status.Ready {
			t.Fatalf("held follower changed its complete durable native/Authority cut or became ready without quorum: before=%+v held=%+v", beforeRestart, held)
		}
		for _, event := range held.Restores {
			if event.Runtime {
				t.Fatalf("runtime Restore ran before inbound release: %+v", held.Restores)
			}
		}
		processes[lagging].call(t, authNativeSnapshotRequest{Op: "resume-inbound"})
		processes[leader].call(t, authNativeSnapshotRequest{Op: "append", Path: "runtime-six"})
		waitAuthNativeSnapshotLeader(t, processes, 6)
		caught := processes[lagging].call(t, authNativeSnapshotRequest{Op: "status"})
		runtimeRestore := false
		for _, event := range caught.Restores {
			runtimeRestore = runtimeRestore || event.Runtime && event.Before < 5 && event.Cut == 5 && event.After == 5
		}
		if !runtimeRestore || len(caught.Restores) <= len(held.Restores) {
			t.Fatalf("lagging follower did not execute runtime InstallSnapshot after explicit release: held=%+v caught=%+v", held.Restores, caught.Restores)
		}
		t.Logf("actual runtime native Restore after Start/held release: before=%d events=%+v final=%d", held.Sequence, caught.Restores[len(held.Restores):], caught.Sequence)
		current := processes[leader].call(t, authNativeSnapshotRequest{Op: "verify"})
		if !current.ControlAvailable || current.RejectedCode != cluster.CodeUnauthenticated || current.Digest != caught.Digest {
			t.Fatal("runtime snapshot lost native state or revocation")
		}
		// No more restarts need the parent's listener copies. Release them before
		// stopping peers so a stopped child's address cannot keep accepting TCP
		// into an unserved parent backlog while the remaining Raft nodes join.
		for _, listener := range listeners {
			if err := listener.Close(); err != nil {
				t.Fatal(err)
			}
		}
		for _, p := range processes {
			p.stop(t)
		}
	})
	for _, p := range processes {
		p.stop(t)
	}
	t.Logf("real weighted source voters=1, fresh HashiCorp voters=3; imported native sequence=2, continued sequence=3; revoked identity rejected with %s; wrong native generation process failed at restore and retained sequence=0", r.RejectedCode)
}
