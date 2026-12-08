package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"

	lfhflag "github.com/lfhy/flag"
)

const (
	migrationFenceRequestMaxBytes  = 64 << 10
	migrationFenceEvidenceMaxBytes = 1 << 20
)

const (
	migrationRolloutAuthorityServiceEnv = "CPFS_MIGRATION_AUTHORITY_SERVICE"
	migrationRolloutIDEnv               = "CPFS_MIGRATION_ID"
	migrationRolloutPhaseEnv            = "CPFS_MIGRATION_PHASE"
	migrationRolloutAuthorityIDEnv      = "CPFS_MIGRATION_AUTHORITY_ID"
	migrationRolloutNativeIDEnv         = "CPFS_MIGRATION_NATIVE_ID"
	migrationRolloutMetaEvidenceEnv     = "CPFS_MIGRATION_META_QUIESCE_EVIDENCE_PATH"
	migrationRolloutAuthEvidenceEnv     = "CPFS_MIGRATION_AUTH_QUIESCE_EVIDENCE_PATH"
)

// migrationFenceCommand exposes the authenticated Authority migration fence
// lifecycle. It only sends an already prepared canonical fence to the serving
// control plane; it does not stop services, copy native files, or claim a
// cross-host rollout.
type migrationFenceCommand struct {
	gatewayOptions     conf.GatewayOptions
	action             string
	config, server     string
	service            string
	fenceFile          string
	nativePreviewFile  string
	captureRequestFile string
	sourceImageFile    string
	leaderEvidenceFile string
	evidenceFile       string
	migrationID        string
	timeout            time.Duration
}

func (c *migrationFenceCommand) Init(args ...string) error {
	if len(args) == 0 {
		return errors.New("server migration-fence requires fence, clear, status, capture-init, capture-init-effects, capture-init-transition, capture-member, capture-member-transition or capture-source")
	}
	c.action, args = args[0], args[1:]
	if c.action != "fence" && c.action != "clear" && c.action != "status" && c.action != "capture-init" && c.action != "capture-init-effects" && c.action != "capture-member" && c.action != "capture-init-transition" && c.action != "capture-member-transition" && c.action != "capture-source" {
		return errors.New("server migration-fence action must be fence, clear, status, capture-init, capture-init-effects, capture-init-transition, capture-member, capture-member-transition or capture-source")
	}
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server migration-fence "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	f.StringConfigVar(&c.config, "cluster-config", "migration_fence", "credentials", "", "admin.json identity")
	f.StringConfigVar(&c.server, "server", "migration_fence", "server", "", "Meta/Gateway URL; defaults to the identity meta_server")
	f.StringConfigVar(&c.service, "service", "migration_fence", "service", "meta", "control service: meta or auth")
	f.DurationConfigVar(&c.timeout, "timeout", "migration_fence", "timeout", 2*time.Minute, "whole RPC deadline")
	originalGateway := c.gatewayOptions
	gatewayDefault := clusterruntime.GatewayDefault(originalGateway)
	f.StringConfigVar(&c.gatewayOptions.Gateway, "gw", "cluster", "gw", gatewayDefault, "gateway base URL")
	switch c.action {
	case "fence":
		f.StringConfigVar(&c.fenceFile, "fence-file", "migration_fence", "fence_file", "", "JSON file containing {\"fence\":{...}}")
		f.StringConfigVar(&c.nativePreviewFile, "native-preview-file", "migration_fence", "native_preview_file", "", "optional strict native preview JSON; the fence native id must be empty")
		f.StringConfigVar(&c.evidenceFile, "evidence-file", "migration_fence", "evidence_file", "", "durably publish the authenticated quiesce response")
	case "capture-source":
		f.StringConfigVar(&c.captureRequestFile, "request-file", "migration_fence", "capture_source_request_file", "", "strict v1 weighted source capture metadata JSON")
		f.StringConfigVar(&c.evidenceFile, "evidence-file", "migration_fence", "capture_source_evidence_file", "", "publish sensitive source image evidence as 0600 without replacing an existing path")
	case "capture-init", "capture-init-effects", "capture-init-transition", "capture-member", "capture-member-transition":
		f.StringConfigVar(&c.captureRequestFile, "request-file", "migration_fence", "capture_request_file", "", "strict v1 capture metadata JSON; local source_image must be empty")
		f.StringConfigVar(&c.sourceImageFile, "image-file", "migration_fence", "capture_image_file", "", "local original CPFSAIM1 image, bounded to32MiB; never sent as a server path")
		f.StringConfigVar(&c.evidenceFile, "evidence-file", "migration_fence", "capture_evidence_file", "", "publish sanitized migration capture evidence without replacing an existing path")
		if c.action == "capture-member" || c.action == "capture-member-transition" {
			f.StringConfigVar(&c.leaderEvidenceFile, "leader-evidence-file", "migration_fence", "capture_leader_evidence_file", "", "original canonical leader product-initialization capture; exact supplied hash/cut must match")
		}
	case "clear":
		f.StringConfigVar(&c.migrationID, "migration-id", "migration_fence", "migration_id", "", "exact migration ID")
	}
	if err := f.Parse(args); err != nil {
		return err
	}
	if originalGateway.FromCLI {
		c.gatewayOptions.Gateway = originalGateway.Gateway
	}
	if c.server == "" && (originalGateway.Explicit || f.GetConfig().IsSet("cluster.gw") || c.gatewayOptions.Gateway != gatewayDefault) {
		c.server, err = clusterruntime.GatewayURL(c.gatewayOptions.Gateway)
		if err != nil {
			return err
		}
	}
	if len(f.Args()) != 0 {
		return errors.New("server migration-fence does not accept positional arguments")
	}
	if c.config == "" || c.timeout <= 0 {
		return errors.New("server migration-fence requires an admin cluster config and positive timeout")
	}
	if c.service != "meta" && c.service != "auth" {
		return errors.New("migration-fence service must be meta or auth")
	}
	if c.server != "" {
		if _, err := conf.NormalizeBaseURL(c.server, false); err != nil {
			return err
		}
	}
	switch c.action {
	case "fence":
		if c.fenceFile == "" {
			return errors.New("migration-fence fence requires --fence-file")
		}
	case "capture-source":
		if c.captureRequestFile == "" || c.evidenceFile == "" {
			return errors.New("migration-fence capture-source requires --request-file and --evidence-file")
		}
	case "capture-init", "capture-init-effects", "capture-init-transition", "capture-member", "capture-member-transition":
		if (c.action == "capture-member" || c.action == "capture-member-transition") && c.leaderEvidenceFile == "" {
			return errors.New("capture-member requires --leader-evidence-file")
		}
		if c.captureRequestFile == "" || c.sourceImageFile == "" {
			return fmt.Errorf("migration-fence %s requires --request-file and --image-file", c.action)
		}
	case "clear":
		if c.migrationID == "" {
			return errors.New("migration-fence clear requires --migration-id")
		}
	}
	return nil
}

func (c *migrationFenceCommand) Run(...string) error {
	signals, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}

func (c *migrationFenceCommand) run(ctx context.Context, output io.Writer) error {
	// A scoped rollout must never send its fence/clear/status to the other
	// Authority group. Validate before dialing; later evidence checks cannot undo
	// a successful mutation at the wrong service. Empty retains legacy routing.
	if service := os.Getenv(migrationRolloutAuthorityServiceEnv); service != "" {
		if (service != "meta" && service != "auth") || c.service != service {
			return errors.New("migration-fence --service must match rollout Authority service meta or auth")
		}
	}
	if c.action == "capture-source" {
		return c.runSourceCapture(ctx, output)
	}
	var captureRequest json.RawMessage
	if c.action == "capture-init" || c.action == "capture-init-effects" || c.action == "capture-init-transition" || c.action == "capture-member" || c.action == "capture-member-transition" {
		var err error
		if c.action == "capture-member" || c.action == "capture-member-transition" {
			captureRequest, err = readMemberStateCaptureRequestProfile(ctx, c.captureRequestFile, c.sourceImageFile, c.leaderEvidenceFile, c.service, c.action == "capture-member-transition")
		} else {
			captureRequest, err = readProductInitializationCaptureRequest(ctx, c.captureRequestFile, c.sourceImageFile, c.service)
		}
		if err != nil {
			return err
		}
	}
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "admin" {
		return errors.New("migration fence control requires admin credentials")
	}
	endpoint := c.server
	rpcConfig := cfg.RPCConfig()
	if c.action == "capture-init" || c.action == "capture-init-effects" || c.action == "capture-init-transition" || c.action == "capture-member" || c.action == "capture-member-transition" {
		rpcConfig.MaxMessageBytes = 64 << 20
	}
	if c.service == "auth" {
		if endpoint == "" {
			endpoint = c.gatewayOptions.Gateway
		}
		if endpoint == "" {
			return errors.New("auth migration-fence requires --server or --gw")
		}
		endpoint, err = clusterruntime.AuthControlEndpoint(endpoint)
		rpcConfig.NodeID = clusterauth.NodeID
	} else {
		if endpoint == "" {
			endpoint = cfg.MetaServer
		}
		endpoint, err = clusterruntime.ControlEndpoint(endpoint)
	}
	if err != nil {
		return err
	}
	rpc, err := cluster.DialRPC(ctx, endpoint, rpcConfig)
	if err != nil {
		return err
	}
	defer rpc.Close()
	if c.action == "capture-init" || c.action == "capture-init-effects" || c.action == "capture-init-transition" || c.action == "capture-member" || c.action == "capture-member-transition" {
		if c.action == "capture-member" || c.action == "capture-member-transition" {
			return c.runCaptureMember(ctx, rpc, captureRequest, output)
		}
		return c.runCaptureInitialization(ctx, rpc, captureRequest, output)
	}
	var request any
	var method string
	switch c.action {
	case "fence":
		fenceRequest, fenceErr := readMigrationFenceRequest(c.fenceFile)
		err = fenceErr
		if err == nil && c.nativePreviewFile != "" {
			if fenceRequest.NativePreview != nil {
				err = errors.New("migration fence file and --native-preview-file cannot both carry a native preview")
			} else if fenceRequest.Fence.NativeMigrationID != "" {
				err = errors.New("native preview requires an empty fence native migration id")
			}
			if err == nil {
				var preview authority.MigrationNativePreviewRequest
				preview, err = readMigrationNativePreviewRequest(c.nativePreviewFile)
				if err == nil {
					fenceRequest.NativePreview = &preview
				}
			}
		}
		request = fenceRequest
		method = authority.MethodMigrationFence
	case "clear":
		request = authority.MigrationClearRequest{MigrationID: c.migrationID}
		method = authority.MethodMigrationClear
	case "status":
		request = struct{}{}
		method = authority.MethodMigrationStatus
	}
	if err != nil {
		return err
	}
	var result authority.MigrationAdminResult
	if err := rpc.Call(ctx, method, request, &result); err != nil {
		return err
	}
	if c.action == "fence" && result.Fence == nil {
		return errors.New("authority returned a fence response without the durable fence")
	}
	evidenceFile := c.evidenceFile
	if evidenceFile == "" && c.action == "fence" {
		if c.service == "auth" {
			evidenceFile = os.Getenv(migrationRolloutAuthEvidenceEnv)
		} else {
			evidenceFile = os.Getenv(migrationRolloutMetaEvidenceEnv)
		}
	}
	if c.action == "fence" {
		if err := validateMigrationFenceRolloutBinding(result.Fence, c.service, evidenceFile); err != nil {
			return err
		}
		if migrationFenceRolloutProofRequired(evidenceFile) {
			if err := validateMigrationFenceRolloutResponse(result, c.service); err != nil {
				return err
			}
		}
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	if evidenceFile != "" {
		if c.action != "fence" {
			return errors.New("migration-fence evidence file requires fence action")
		}
		phase := os.Getenv(migrationRolloutPhaseEnv)
		evidence := encoded
		if phase == clusterruntime.MigrationRolloutPhaseFence && os.Getenv(migrationRolloutIDEnv) != "" &&
			os.Getenv(migrationRolloutAuthorityIDEnv) != "" && os.Getenv(migrationRolloutNativeIDEnv) != "" {
			kind := clusterruntime.MigrationEvidenceKindMeta
			if c.service == "auth" {
				kind = clusterruntime.MigrationEvidenceKindAuth
			}
			evidence, err = json.Marshal(clusterruntime.MigrationFenceEvidence{
				Format: clusterruntime.MigrationFenceEvidenceFormat, FormatVersion: clusterruntime.MigrationFenceEvidenceVersion,
				Kind: kind, Phase: phase, MigrationID: result.Fence.MigrationID,
				AuthorityMigrationID: result.Fence.AuthorityMigrationID, NativeMigrationID: result.Fence.NativeMigrationID,
				Destination: result.Fence.Destination, Response: result,
			})
			if err != nil {
				return err
			}
		}
		if err := writeMigrationFenceEvidence(evidenceFile, evidence); err != nil {
			return err
		}
	}
	n, err := output.Write(encoded)
	if err != nil {
		return err
	}
	if n != len(encoded) {
		return io.ErrShortWrite
	}
	return nil
}

func migrationFenceRolloutProofRequired(evidenceFile string) bool {
	return evidenceFile != "" && os.Getenv(migrationRolloutPhaseEnv) == clusterruntime.MigrationRolloutPhaseFence &&
		os.Getenv(migrationRolloutIDEnv) != "" && os.Getenv(migrationRolloutAuthorityIDEnv) != "" &&
		os.Getenv(migrationRolloutNativeIDEnv) != ""
}

// validateMigrationFenceRolloutResponse prevents the CLI from publishing an
// evidence wrapper that the coordinator will inevitably reject. Standalone
// migration-fence invocations without the complete rollout environment keep
// their legacy raw-response behavior; the coordinator remains the authority
// for the concrete Meta/Auth proof schemas.
func validateMigrationFenceRolloutResponse(result authority.MigrationAdminResult, service string) error {
	if result.Fence == nil {
		return errors.New("migration fence rollout proof requires a durable fence")
	}
	if result.ProofVersion != authority.MigrationProofVersion || !result.Quiesced || result.StableCut != result.Fence.Source {
		return fmt.Errorf("migration fence %s response is missing the source-cut quiesce proof", service)
	}
	proof := bytes.TrimSpace(result.QuiesceEvidence)
	if len(proof) == 0 || bytes.Equal(proof, []byte("null")) || !json.Valid(proof) {
		return fmt.Errorf("migration fence %s response has no valid quiesce evidence", service)
	}
	return nil
}

func validateMigrationFenceRolloutBinding(fence *authority.MigrationFence, service, explicitEvidencePath string) error {
	if fence == nil {
		return errors.New("migration fence rollout binding requires a durable fence")
	}
	if phase := os.Getenv(migrationRolloutPhaseEnv); phase != "" && phase != "fencing" {
		return fmt.Errorf("migration-fence can only run in rollout fencing phase, got %q", phase)
	}
	for name, expected := range map[string]string{
		migrationRolloutIDEnv:          os.Getenv(migrationRolloutIDEnv),
		migrationRolloutAuthorityIDEnv: os.Getenv(migrationRolloutAuthorityIDEnv),
		migrationRolloutNativeIDEnv:    os.Getenv(migrationRolloutNativeIDEnv),
	} {
		if expected == "" {
			continue
		}
		var got string
		switch name {
		case migrationRolloutIDEnv:
			got = fence.MigrationID
		case migrationRolloutAuthorityIDEnv:
			got = fence.AuthorityMigrationID
		case migrationRolloutNativeIDEnv:
			got = fence.NativeMigrationID
		}
		if got != expected {
			return fmt.Errorf("migration fence %s=%q does not match rollout value %q", name, got, expected)
		}
	}
	rolloutEvidencePath := os.Getenv(migrationRolloutMetaEvidenceEnv)
	if service == "auth" {
		rolloutEvidencePath = os.Getenv(migrationRolloutAuthEvidenceEnv)
	}
	if explicitEvidencePath != "" && rolloutEvidencePath != "" && filepath.Clean(conf.ExpandUser(explicitEvidencePath)) != filepath.Clean(conf.ExpandUser(rolloutEvidencePath)) {
		return errors.New("migration fence evidence path does not match rollout evidence path")
	}
	return nil
}

func writeMigrationFenceEvidence(path string, encoded []byte) error {
	path = conf.ExpandUser(path)
	if path == "" {
		return errors.New("migration fence evidence path is empty")
	}
	if err := rejectServerPathSymlinks(path); err != nil {
		return err
	}
	if len(encoded) == 0 || len(encoded) > migrationFenceEvidenceMaxBytes {
		return errors.New("migration fence evidence exceeds the bounded output size")
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return errors.New("migration fence evidence path must be a regular non-symlink file")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".compactfs-migration-fence-evidence-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return err
	}
	n, writeErr := tmp.Write(encoded)
	if writeErr == nil && n != len(encoded) {
		writeErr = io.ErrShortWrite
	}
	syncErr := tmp.Sync()
	closeErr := tmp.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	return utils.SyncDir(filepath.Dir(path))
}

func readMigrationNativePreviewRequest(path string) (authority.MigrationNativePreviewRequest, error) {
	var request authority.MigrationNativePreviewRequest
	path = conf.ExpandUser(path)
	raw, err := readServerBoundedRegularFile(path, migrationFenceRequestMaxBytes, "migration native preview file must be a bounded regular non-symlink file")
	if err != nil {
		return request, err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return request, errors.New("migration native preview file must contain one JSON object")
	}
	if err := rejectDuplicateMigrationJSONKeys(trimmed); err != nil {
		return request, err
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return request, fmt.Errorf("decode migration native preview file: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return request, errors.New("migration native preview file contains trailing JSON")
		}
		return request, fmt.Errorf("decode migration native preview file trailing data: %w", err)
	}
	return request, nil
}

func readMigrationFenceRequest(path string) (authority.MigrationFenceRequest, error) {
	var request authority.MigrationFenceRequest
	path = conf.ExpandUser(path)
	raw, err := readServerBoundedRegularFile(path, migrationFenceRequestMaxBytes, "migration fence file must be a bounded regular non-symlink file")
	if err != nil {
		return request, err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return request, errors.New("migration fence file must contain one JSON object")
	}
	if err := rejectDuplicateMigrationJSONKeys(trimmed); err != nil {
		return request, err
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return request, fmt.Errorf("decode migration fence file: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return request, errors.New("migration fence file contains trailing JSON")
		}
		return request, fmt.Errorf("decode migration fence file trailing data: %w", err)
	}
	return request, nil
}

// rejectDuplicateMigrationJSONKeys keeps the operator file from silently
// changing meaning when a JSON object repeats a key. The authenticated RPC
// handler applies the same fail-closed rule after transport; the CLI must not
// discard the first value before that check can run.
func rejectDuplicateMigrationJSONKeys(raw []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if err := walkMigrationJSONValue(decoder); err != nil {
		return fmt.Errorf("migration fence file contains invalid JSON: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("migration fence file contains trailing JSON")
		}
		return fmt.Errorf("migration fence file trailing data: %w", err)
	}
	return nil
}

func walkMigrationJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := make(map[string]struct{})
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return err
			}
			key, ok := keyToken.(string)
			if !ok {
				return errors.New("object key is not a string")
			}
			if _, exists := seen[key]; exists {
				return fmt.Errorf("migration fence file contains duplicate JSON field %q", key)
			}
			seen[key] = struct{}{}
			if err := walkMigrationJSONValue(decoder); err != nil {
				return err
			}
		}
		closeToken, err := decoder.Token()
		if err != nil {
			return err
		}
		if closeToken != json.Delim('}') {
			return errors.New("object is not closed")
		}
	case '[':
		for decoder.More() {
			if err := walkMigrationJSONValue(decoder); err != nil {
				return err
			}
		}
		closeToken, err := decoder.Token()
		if err != nil {
			return err
		}
		if closeToken != json.Delim(']') {
			return errors.New("array is not closed")
		}
	default:
		return errors.New("invalid JSON delimiter")
	}
	return nil
}
