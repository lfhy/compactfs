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
	"path/filepath"
	"strings"
	"testing"
	"time"

	cr "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfiles "github.com/lfhy/compactfs/fs/cluster/files"
)

const metaInitializationTransitionLifecycleEnv = "CPFS_META_ROLLOUT_LIFECYCLE_HELPER"

type metaInitializationTransitionLifecycleRequest struct {
	Operation   string            `json:"operation"`
	PID         int               `json:"pid"`
	Token       string            `json:"token"`
	Environment map[string]string `json:"environment"`
}
type metaInitializationTransitionLifecycleEvent struct {
	Request metaInitializationTransitionLifecycleRequest
	Reply   chan error
}

// This external command performs a real request to its owned parent. Only the
// parent owns product stdin, Wait, listeners and cleanup; Start cannot return
// successfully until the original product launchers have actually started.
func TestMetaInitializationTransitionLifecycleHelper(t *testing.T) {
	raw := os.Getenv(metaInitializationTransitionLifecycleEnv)
	if raw == "" {
		return
	}
	var control struct{ Endpoint, Token string }
	if err := json.Unmarshal([]byte(raw), &control); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{}
	for _, item := range os.Environ() {
		key, value, ok := strings.Cut(item, "=")
		if ok && strings.HasPrefix(key, "CPFS_MIGRATION_") {
			env[key] = value
		}
	}
	request := metaInitializationTransitionLifecycleRequest{Operation: os.Args[len(os.Args)-1], PID: os.Getpid(), Token: control.Token, Environment: env}
	payload, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, control.Endpoint, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 45 * time.Second}
	defer client.CloseIdleConnections()
	response, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 4096))
	if err != nil || response.StatusCode != http.StatusOK {
		t.Fatalf("owned lifecycle %s HTTP=%d body=%s err=%v", request.Operation, response.StatusCode, body, err)
	}
	// This deliberately opaque stdout is NOT an authenticated target proof.
	fmt.Println(`{"owned_lifecycle_completed":true}`)
}

type metaInitializationTransitionRollout struct {
	cfg                           cr.MigrationRolloutConfig
	events                        chan metaInitializationTransitionLifecycleEvent
	handle                        func(metaInitializationTransitionLifecycleRequest) error
	calls                         []string
	fixed                         map[string][]byte
	roots, states                 map[string]string
	stages                        []cr.MigrationRolloutStatus
	sourceCut                     cm.MigrationCut
	controlAddress                string
	controlJoined, controlRebound bool
	commandPIDs                   []int
	completedCommands             int
	coordinatorProcesses          []metaInitializationCoordinatorRecord
	servingCoordinatorKilled      bool
	productBinary                 string
	productArgs                   []string
	adminConfig                   cluster.Config
}

// The source is the real weighted/native fixture, already stopped and fenced.
// Its durable Authority fence/membership/native cut are real. The selected
// Meta service quiesce response is an EXPLICIT FIXTURE because this source
// helper has no product Files lifecycle. The native-drain envelope is also an
// owned stopped-source fixture. Neither qualifies a full source product,
// authenticated source administration or production operator drain.
func newMetaInitializationTransitionRollout(t *testing.T, root, source, nativePath, imageDirectory, membershipPath, receiptPath string, authority cm.AuthorityMigrationManifest, target cm.HashiCorpTargetManifest, fence cm.MigrationFence, response cm.MigrationAdminResult, roots, states map[string]string, endpoints map[string]string, identity cluster.Config, start func()) *metaInitializationTransitionRollout {
	t.Helper()
	targetPath := filepath.Join(root, "rollout-target-manifest.json")
	if err := cm.PublishHashiCorpTargetManifest(targetPath, target); err != nil {
		t.Fatal(err)
	}
	nativeDestination := filepath.Join(root, "rollout-native-prepared")
	if _, err := cr.ExecuteNativeMigration(nativePath, nativeDestination); err != nil {
		t.Fatal(err)
	}
	quarantines := map[string]string{}
	for id := range roots {
		quarantines[id] = filepath.Join(root, "rollout-root-quarantine", id)
	}
	r := &metaInitializationTransitionRollout{events: make(chan metaInitializationTransitionLifecycleEvent), roots: roots, states: states, sourceCut: fence.Source}
	r.cfg = cr.MigrationRolloutConfig{
		AuthorityService: "meta", StatePath: filepath.Join(root, "rollout-state.json"), AuthoritySourceDirectory: source,
		NativeManifestPath: nativePath, NativeDestinationDirectory: nativeDestination, NativeQuarantineDirectory: filepath.Join(root, "rollout-native-quarantine"),
		MetaQuiesceEvidencePath: filepath.Join(root, "rollout-meta-quiesce.json"), NativeDrainEvidencePath: filepath.Join(root, "rollout-native-drain.json"),
		HashiCorpTargetManifestPath: targetPath, HashiCorpTargetInventoryPath: filepath.Join(root, "completed-inventory.json"), HashiCorpConversionReceiptPath: receiptPath,
		HashiCorpFirstStartRestoreBundlePath: filepath.Join(root, "restore-bundle.json"), HashiCorpFirstStartSeedInventoryPath: filepath.Join(root, "seed-inventory.json"),
		HashiCorpFirstStartServingHold: true, HashiCorpFirstStartServingHistory: true,
		HashiCorpTargetStateDirectories: states, HashiCorpAuthorityDestinationDirectories: roots, HashiCorpAuthorityQuarantineDirectories: quarantines,
		HashiCorpSourceMembershipEvidencePath: membershipPath, HashiCorpTargetQuarantineDirectory: filepath.Join(root, "rollout-target-quarantine"),
		Destination: authority.Destination, OperationTimeout: 45 * time.Second,
		HashiCorpInitializationTransition: &cr.MigrationHashiCorpInitializationTransitionConfig{
			SourceImageDirectory: imageDirectory, ActivationIntentPath: filepath.Join(root, "activation-transition-intent.json"),
			ProofPath: filepath.Join(root, "rollout-whole-transition-proof.json"), ServingReleasePlanPath: filepath.Join(root, "serving-release-plan.json"),
			Endpoints: endpoints, RPC: cluster.RPCClientConfig{ClusterID: identity.ClusterID, NodeID: "meta", AccessKeyID: "admin-ak", SecretAccessKey: identity.Identities["admin-ak"].SecretAccessKey, MaxMessageBytes: 64 << 20},
		},
	}
	r.productBinary = os.Getenv("CPFS_META_ROLLOUT_PRODUCT_BINARY")
	if r.productBinary != "" {
		info, statErr := os.Stat(r.productBinary)
		if statErr != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
			t.Fatalf("CPFS_META_ROLLOUT_PRODUCT_BINARY must be a regular executable product ELF: %v", statErr)
		}
	}
	r.adminConfig = cluster.Config{Version: cluster.ProtocolVersion, Role: "admin", ClusterID: identity.ClusterID, Incarnation: identity.Incarnation,
		AuthEpoch: identity.AuthEpoch, MetaNodeID: identity.MetaNodeID, MetaServer: identity.MetaServer, Namespaces: identity.Namespaces,
		AccessKeyID: r.cfg.HashiCorpInitializationTransition.RPC.AccessKeyID, SecretAccessKey: r.cfg.HashiCorpInitializationTransition.RPC.SecretAccessKey}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r.controlAddress = listener.Addr().String()
	tokenSum := sha256.Sum256([]byte(root + time.Now().UTC().String()))
	token := hex.EncodeToString(tokenSum[:])
	server := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		defer req.Body.Close()
		var request metaInitializationTransitionLifecycleRequest
		if req.Method != http.MethodPost || json.NewDecoder(io.LimitReader(req.Body, 64<<10)).Decode(&request) != nil || request.Token != token {
			http.Error(w, "invalid owned lifecycle request", http.StatusForbidden)
			return
		}
		event := metaInitializationTransitionLifecycleEvent{Request: request, Reply: make(chan error, 1)}
		select {
		case r.events <- event:
		case <-req.Context().Done():
			return
		}
		select {
		case err := <-event.Reply:
			if err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			_, _ = io.WriteString(w, "completed")
		case <-req.Context().Done():
		}
	})}
	joined := make(chan error, 1)
	go func() { joined <- server.Serve(listener) }()
	t.Cleanup(func() {
		shutdown, stopShutdown := context.WithTimeout(context.Background(), 5*time.Second)
		shutdownErr := server.Shutdown(shutdown)
		stopShutdown()
		_ = server.Close()
		if shutdownErr != nil {
			t.Errorf("owned lifecycle handler did not join gracefully: %v", shutdownErr)
		}
		if err := <-joined; err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		} else {
			r.controlJoined = true
		}
		rebound, err := net.Listen("tcp", listener.Addr().String())
		if err != nil {
			t.Errorf("owned lifecycle listener did not release: %v", err)
		} else {
			_ = rebound.Close()
			r.controlRebound = true
		}
		r.recordRuntime(t)
	})
	control, err := json.Marshal(struct{ Endpoint, Token string }{"http://" + listener.Addr().String(), token})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(metaInitializationTransitionLifecycleEnv, string(control))
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	command := func(op string) []string {
		return []string{executable, "-test.run=^TestMetaInitializationTransitionLifecycleHelper$", "-test.timeout=50s", "--", op}
	}
	r.cfg.StopCommand, r.cfg.FenceCommand, r.cfg.StartCommand = command("stop"), command("fence"), command("start")
	r.cfg.ConfirmCommand, r.cfg.RollbackCommand = command("confirm"), command("rollback")
	started := false
	r.handle = func(request metaInitializationTransitionLifecycleRequest) error {
		env := request.Environment
		if env["CPFS_MIGRATION_ID"] != fence.MigrationID || env["CPFS_MIGRATION_AUTHORITY_ID"] != authority.MigrationID || env["CPFS_MIGRATION_NATIVE_ID"] != fence.NativeMigrationID || env["CPFS_MIGRATION_AUTHORITY_SERVICE"] != "meta" {
			return errors.New("public lifecycle command lost exact original source/bundle/service binding")
		}
		if request.PID <= 1 || request.PID == os.Getpid() {
			return errors.New("lifecycle did not execute in a separate external command process")
		}
		r.calls = append(r.calls, request.Operation)
		r.commandPIDs = append(r.commandPIDs, request.PID)
		switch request.Operation {
		case "stop":
			if started {
				return errors.New("stop command ran after target start")
			}
			got, err := cm.ReadMigrationFence(source, fence.MigrationID)
			if err != nil || got != fence {
				return fmt.Errorf("already stopped source fence drift: %v", err)
			}
		case "fence":
			got, err := cm.ReadMigrationFence(source, fence.MigrationID)
			if err != nil || got != fence || response.Fence == nil || *response.Fence != fence || !response.Quiesced || response.StableCut != fence.Source {
				return fmt.Errorf("explicit source quiesce fixture or real Authority fence drift: %v", err)
			}
			evidence := cr.MigrationFenceEvidence{Format: cr.MigrationFenceEvidenceFormat, FormatVersion: cr.MigrationFenceEvidenceVersion, Kind: "meta_quiesce", Phase: cr.MigrationRolloutPhaseFence, MigrationID: fence.MigrationID, AuthorityMigrationID: authority.MigrationID, NativeMigrationID: fence.NativeMigrationID, Destination: fence.Destination, Response: response}
			raw, err := json.Marshal(evidence)
			if err != nil {
				return err
			}
			if err := metaInitializationTransitionWriteNew(r.cfg.MetaQuiesceEvidencePath, raw); err != nil {
				return err
			}
		case "start":
			if started {
				return errors.New("test unexpectedly repeated actual Start")
			}
			start()
			started = true
		case "confirm":
			if !started {
				return errors.New("confirm ran before owned product launch")
			}
			evidence := cr.MigrationDrainEvidence{Format: cr.MigrationDrainEvidenceFormat, FormatVersion: cr.MigrationDrainEvidenceVersion, Kind: cr.MigrationEvidenceKindNative, Phase: "target_confirming", MigrationID: fence.MigrationID, AuthorityMigrationID: authority.MigrationID, NativeMigrationID: fence.NativeMigrationID, Destination: fence.Destination, Drained: true, Payload: json.RawMessage(`{"owned_stopped_source_fixture":true,"production_operator_drain":false}`)}
			raw, err := json.Marshal(evidence)
			if err != nil {
				return err
			}
			if err := metaInitializationTransitionWriteNew(r.cfg.NativeDrainEvidencePath, raw); err != nil {
				return err
			}
		default:
			return errors.New("unexpected external rollback or unknown lifecycle operation")
		}
		raw, err := json.Marshal(struct {
			Version     uint32   `json:"version"`
			Calls       []string `json:"calls"`
			SourceScope string   `json:"source_scope"`
		}{1, r.calls, "real weighted/native helper; EXPLICIT Meta selected-service quiesce fixture; stopped-source native drain fixture; no source product lifecycle or authentication"})
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(root, "rollout-lifecycle-runtime.json"), raw, 0600)
	}
	return r
}

func metaInitializationTransitionWriteNew(path string, raw []byte) error {
	if old, err := os.ReadFile(path); err == nil {
		if bytes.Equal(old, raw) {
			return nil
		}
		return errors.New("owned lifecycle evidence drift")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err := file.Write(raw); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	parent, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer parent.Close()
	return parent.Sync()
}

// Every call executes public Step+Status in a separate owned coordinator OS
// process. It has no private-state writer and never fabricates activation or
// serving records. The parent still owns product launches and all cleanup.
func (r *metaInitializationTransitionRollout) step(t *testing.T, want string, done bool) {
	t.Helper()
	status := r.stepProcess(t, want, done)
	raw, err := os.ReadFile(r.cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	var header struct {
		Version uint32 `json:"format_version"`
		Proof   struct {
			Version uint32 `json:"format_version"`
		} `json:"proof"`
	}
	if json.Unmarshal(raw, &header) != nil || header.Version != 8 {
		t.Fatalf("new explicit public lane did not persist state8: %s", raw)
	}
	if done && header.Proof.Version != 5 {
		t.Fatalf("new public serving state did not retain proof5: %s", raw)
	}
	r.completedCommands = len(r.calls) // Step returns after exec.CommandContext's Wait.
	r.stages = append(r.stages, status)
	r.recordRuntime(t)
	return
}

func (r *metaInitializationTransitionRollout) start(t *testing.T) cm.HashiCorpFirstStartActivationHold {
	t.Helper()
	for _, phase := range []string{"prepared", "fencing", "starting", "target_confirming"} {
		r.step(t, phase, false)
	}
	var hold cm.HashiCorpFirstStartActivationHold
	for _, root := range r.roots {
		got, err := cm.LoadHashiCorpFirstStartActivationHold(root)
		if err != nil {
			t.Fatal(err)
		}
		if hold.RolloutMigrationID != "" && got != hold {
			t.Fatal("public Start published differing activation holds")
		}
		hold = got
	}
	return hold
}

func (r *metaInitializationTransitionRollout) activation(t *testing.T) func(string) {
	t.Helper()
	r.step(t, "target_confirming", false)
	rollout, err := cr.NewMigrationRollout(r.cfg)
	if err != nil {
		t.Fatal(err)
	}
	status, exists, err := rollout.Status()
	if err != nil || !exists || status.HashiCorpInitializationTransition == nil || !status.HashiCorpInitializationTransition.ActivationReleased {
		t.Fatalf("public target Step failed real activation checkpoint: %+v %v", status, err)
	}
	intentPath := r.cfg.HashiCorpInitializationTransition.ActivationIntentPath
	raw, err := os.ReadFile(intentPath)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := cm.DecodeHashiCorpFirstStartActivationTransitionIntent(raw)
	if err != nil {
		t.Fatal(err)
	}
	return func(label string) {
		t.Helper()
		got, err := cm.ResumeHashiCorpFirstStartActivationTransition(t.Context(), intentPath, r.roots, r.states)
		current, readErr := os.ReadFile(intentPath)
		if err != nil || readErr != nil || !got.ActivationReleased || got.IntentSHA256 != intent.SHA256 || !bytes.Equal(current, raw) {
			t.Fatalf("coordinator activation exact Resume phase=%s result=%+v err=%v read=%v", label, got, err, readErr)
		}
		r.assertFixed(t, label)
	}
}

func (r *metaInitializationTransitionRollout) pending(t *testing.T) {
	t.Helper()
	r.step(t, "release_pending", false)
	for id, root := range r.roots {
		history, err := cm.ReadHashiCorpFirstStartServingHistory(t.Context(), root, id, "meta")
		if err != nil || history.AuthorizationAttempted || history.Granted {
			t.Fatalf("public pending created any authorization: %s %+v %v", id, history, err)
		}
	}
	c := r.cfg.HashiCorpInitializationTransition
	r.fixed = map[string][]byte{}
	for _, path := range []string{c.ActivationIntentPath, r.cfg.HashiCorpTargetInventoryPath, c.ProofPath, c.ServingReleasePlanPath} {
		raw, err := os.ReadFile(path)
		if err != nil || len(raw) == 0 {
			t.Fatalf("public pending missing immutable artifact: %s %v", path, err)
		}
		r.fixed[path] = append([]byte(nil), raw...)
	}
	proof, err := cm.DecodeHashiCorpInitializationTransitionProofSet(r.fixed[c.ProofPath])
	if err != nil || proof.AuthorityService != "meta" || proof.LeaderNodeID == "" || len(proof.Members) != len(r.roots) || proof.SHA256 == "" || len(proof.InitialLeaderRaw) == 0 || len(proof.FinalLeaderRaw) == 0 {
		t.Fatalf("public pending lacks strict whole-target authenticated proof: %+v %v", proof, err)
	}
	plan, err := cm.LoadHashiCorpFirstStartServingReleasePlan(c.ServingReleasePlanPath)
	if err != nil || !bytes.Equal(plan.ProofBytes, r.fixed[c.ProofPath]) || plan.CompletionNodeID != proof.LeaderNodeID || len(plan.Members) != len(r.roots) {
		t.Fatalf("public pending did not prepare the original complete fixed release plan: %v", err)
	}
	rollout, err := cr.NewMigrationRollout(r.cfg)
	if err != nil {
		t.Fatal(err)
	}
	status, exists, err := rollout.Status()
	rawProofSum := sha256.Sum256(r.fixed[c.ProofPath])
	if err != nil || !exists || status.HashiCorpInitializationTransition == nil || !status.HashiCorpInitializationTransition.ActivationReleased || status.HashiCorpInitializationTransition.ProofSHA256 != hex.EncodeToString(rawProofSum[:]) || status.HashiCorpInitializationTransition.ServingReleasePlanSHA256 != plan.SHA256 || status.HashiCorpInitializationTransition.AuthorizedAt != plan.AuthorizedAt || status.HashiCorpInitializationTransition.CompletionNodeID != plan.CompletionNodeID {
		t.Fatalf("public pending lost original whole/plan/time/completion bindings: %+v %v", status, err)
	}
	r.recordRuntime(t)
}

func (r *metaInitializationTransitionRollout) assertFixed(t *testing.T, label string) {
	t.Helper()
	for path, original := range r.fixed {
		raw, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(raw, original) {
			t.Fatalf("public coordinator replaced immutable artifact after %s: %s %v", label, path, err)
		}
	}
}

// The source helper has no real product Files service. Supply a visibly named
// selected-service quiesce FIXTURE; never construct a filesystem after the
// frozen source cut, because core.New's normal metadata initialization would
// advance Authority even for no-op namespace transactions. The real Authority
// handler still takes its original fresh quorum/native cut and installs its
// durable fence. This fixture does not prove a Files drain, source RPC/admin
// authentication or a complete production operator migration lifecycle.
func metaInitializationTransitionFence(t *testing.T, source *placementPendingNode, fence cm.MigrationFence) cm.MigrationAdminResult {
	t.Helper()
	proof := clusterfiles.QuiesceProof{Version: clusterfiles.QuiesceProofVersion,
		ClusterID: fence.Source.ClusterID, NodeID: "meta",
		Namespaces: []clusterfiles.QuiesceNamespaceProof{{NamespaceID: "default", MetadataInstance: "EXPLICIT-META-SOURCE-SERVICE-QUIESCE-FIXTURE", MutationOps: 0}}}
	fixtureRaw, err := json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	handler := cm.AdminMigrationHandlerWithQuiesce(source.authority, func(ctx context.Context, install func() error) (json.RawMessage, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := install(); err != nil {
			return nil, err
		}
		return append(json.RawMessage(nil), fixtureRaw...), nil
	})
	request, err := json.Marshal(cm.MigrationFenceRequest{Fence: fence})
	if err != nil {
		t.Fatal(err)
	}
	value, err := handler(source.ctx, cluster.Principal{ID: "operator", Roles: []string{"admin"}}, cm.MethodMigrationFence, request)
	if err != nil {
		t.Fatal(err)
	}
	response, ok := value.(cm.MigrationAdminResult)
	if !ok || !response.Quiesced || response.StableCut != fence.Source || response.Fence == nil || *response.Fence != fence || !bytes.Equal(response.QuiesceEvidence, fixtureRaw) {
		t.Fatalf("real Authority fence with explicit Meta service-quiesce fixture differs: %#v", value)
	}
	return response
}

// This record contains only typed status/digests and source-scope limits.
// Raw proofs, image payloads and credentials remain in their private inputs.
func (r *metaInitializationTransitionRollout) recordRuntime(t *testing.T) {
	t.Helper()
	artifacts := map[string]string{}
	for path, raw := range r.fixed {
		sum := sha256.Sum256(raw)
		artifacts[filepath.Base(path)] = hex.EncodeToString(sum[:])
	}
	var planSHA, proofSHA, authorizedAt, completionNode string
	if plan, err := cm.LoadHashiCorpFirstStartServingReleasePlan(r.cfg.HashiCorpInitializationTransition.ServingReleasePlanPath); err == nil {
		planSHA, proofSHA, authorizedAt, completionNode = plan.SHA256, plan.ProofSHA256, plan.AuthorizedAt, plan.CompletionNodeID
	} else if !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	record := struct {
		Version                uint32                                `json:"version"`
		Service                string                                `json:"service"`
		SourceScope            string                                `json:"source_scope"`
		PrefixScope            string                                `json:"partial_publication_scope"`
		SourceCut              cm.MigrationCut                       `json:"source_cut"`
		Calls                  []string                              `json:"external_lifecycle_calls"`
		ExternalCommandPIDs    []int                                 `json:"external_command_pids"`
		ExternalCommandsJoined int                                   `json:"external_commands_joined"`
		ControlAddress         string                                `json:"owned_control_address"`
		ControlServerJoined    bool                                  `json:"owned_control_server_joined"`
		ControlPortRebound     bool                                  `json:"owned_control_port_rebound"`
		Stages                 []cr.MigrationRolloutStatus           `json:"public_step_stages"`
		ArtifactRawSHA256      map[string]string                     `json:"fixed_artifact_raw_sha256"`
		PlanSHA256             string                                `json:"plan_sha256,omitempty"`
		ProofSHA256            string                                `json:"proof_sha256,omitempty"`
		AuthorizedAt           string                                `json:"authorized_at,omitempty"`
		CompletionNodeID       string                                `json:"completion_node_id,omitempty"`
		Configuration          cr.MigrationRolloutConfig             `json:"public_configuration"`
		CoordinatorProcesses   []metaInitializationCoordinatorRecord `json:"coordinator_processes"`
	}{1, "meta", "actual weighted/native helper; EXPLICIT Meta selected-service quiesce fixture and stopped-source native drain fixture; no source product/operator lifecycle or authentication", "exact one-leader grant prefix fixture; not a process kill at publication", r.sourceCut, r.calls, r.commandPIDs, r.completedCommands, r.controlAddress, r.controlJoined, r.controlRebound, r.stages, artifacts, planSHA, proofSHA, authorizedAt, completionNode, r.cfg, r.coordinatorProcesses}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("secret_access_key")) || bytes.Contains(raw, []byte("SecretAccessKey")) || bytes.Contains(raw, []byte(`"source_image":`)) {
		t.Fatal("coordinator runtime disclosed credentials or input payload")
	}
	if err := os.WriteFile(filepath.Join(filepath.Dir(r.cfg.StatePath), "initialization-rollout-runtime.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
}
