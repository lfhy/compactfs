package clusterruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

const (
	migrationRolloutInitializationTransitionVersion                         = uint32(8)
	migrationInitializationTransitionConfigDigestVersion                    = uint32(2)
	migrationInitializationTransitionConfigDigestVersionWithSourceCapture   = uint32(3)
	migrationInitializationTransitionConfigDigestVersionWithPreStart        = uint32(4)
	migrationInitializationTransitionConfigDigestVersionWithMaterialization = uint32(5)
	migrationInitializationTransitionProofVersion                           = uint32(5)
	migrationRolloutPhaseReleasePending                                     = "release_pending"
)

// MigrationHashiCorpInitializationTransitionConfig explicitly enables the
// authenticated first-start consumer. RPC credentials remain call-owned and
// are never included in durable state, status, proof, or process arguments.
// Endpoints are HTTP origins keyed by exact target Raft member, not Raft TLS
// addresses. The RPC NodeID remains the shared product service identity.
type MigrationHashiCorpInitializationTransitionConfig struct {
	SourceImageDirectory   string                  `json:"source_image_directory"`
	ActivationIntentPath   string                  `json:"activation_intent_path"`
	ProofPath              string                  `json:"proof_path"`
	ServingReleasePlanPath string                  `json:"serving_release_plan_path"`
	Endpoints              map[string]string       `json:"endpoints"`
	RPC                    cluster.RPCClientConfig `json:"-"`
}

// MigrationHashiCorpInitializationTransitionState is only durable provenance
// metadata. The immutable files retain original bytes; a partial phase never
// proves that no target grant or business mutation exists.
type MigrationHashiCorpInitializationTransitionState struct {
	ConfigDigestVersion      uint32                    `json:"config_digest_version"`
	ConfigSHA256             string                    `json:"config_sha256"`
	Evidence                 *MigrationEvidenceDigests `json:"evidence,omitempty"`
	ActivationIntentSHA256   string                    `json:"activation_intent_sha256,omitempty"`
	ActivationReleased       bool                      `json:"activation_released,omitempty"`
	ProofSHA256              string                    `json:"proof_sha256,omitempty"`
	ServingReleasePlanSHA256 string                    `json:"serving_release_plan_sha256,omitempty"`
	AuthorizedAt             string                    `json:"authorized_at,omitempty"`
	CompletionNodeID         string                    `json:"completion_node_id,omitempty"`
}

func migrationTransitionSHA(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func migrationTransitionCanonical(raw []byte, value any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return ErrMigrationRolloutState
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if !bytes.Equal(raw, canonical) {
		return ErrMigrationRolloutState
	}
	return nil
}

func migrationTransitionAbsolute(path string) (string, error) {
	if strings.TrimSpace(path) == "" || !utf8.ValidString(path) || strings.IndexByte(path, 0) >= 0 {
		return "", fmt.Errorf("%w: initialization transition path %q is empty or invalid", ErrMigrationRollout, path)
	}
	absolute, err := filepath.Abs(filepath.Clean(path))
	if err != nil {
		return "", fmt.Errorf("%w: initialization transition path %q cannot be made absolute: %v", ErrMigrationRollout, path, err)
	}
	if absolute == string(filepath.Separator) {
		return "", fmt.Errorf("%w: initialization transition path %q resolves to the filesystem root", ErrMigrationRollout, path)
	}
	if err := validateMigrationRolloutPath("initialization transition", absolute); err != nil {
		return "", err
	}
	return absolute, nil
}

func migrationTransitionOverlap(left, right string) bool {
	if left == "" || right == "" {
		return false
	}
	left, right = filepath.Clean(left), filepath.Clean(right)
	return left == right || strings.HasPrefix(left, right+string(filepath.Separator)) || strings.HasPrefix(right, left+string(filepath.Separator))
}

func ownMigrationInitializationTransitionConfig(cfg *MigrationRolloutConfig) error {
	if cfg.HashiCorpInitializationTransition == nil {
		return nil
	}
	if cfg.Destination.Engine != cm.EngineHashiCorpRaft || !cfg.HashiCorpFirstStartServingHold || !cfg.HashiCorpFirstStartServingHistory || (cfg.AuthorityService != "meta" && cfg.AuthorityService != "auth") || cfg.HashiCorpConversionReceiptPath == "" || cfg.HashiCorpFirstStartRestoreBundlePath == "" || cfg.HashiCorpFirstStartSeedInventoryPath == "" || len(cfg.HashiCorpAuthorityDestinationDirectories) == 0 || len(cfg.HashiCorpAuthorityQuarantineDirectories) == 0 {
		return fmt.Errorf("%w: initialization transition requires scoped protocol2 fresh first-start roots and receipt", ErrMigrationRollout)
	}
	own := *cfg.HashiCorpInitializationTransition
	own.Endpoints = make(map[string]string, len(cfg.HashiCorpInitializationTransition.Endpoints))
	for id, endpoint := range cfg.HashiCorpInitializationTransition.Endpoints {
		own.Endpoints[id] = endpoint
	}
	cfg.HashiCorpInitializationTransition = &own
	required := []struct {
		name string
		path *string
	}{
		{"state", &cfg.StatePath}, {"authority_source", &cfg.AuthoritySourceDirectory}, {"native_manifest", &cfg.NativeManifestPath},
		{"native_destination", &cfg.NativeDestinationDirectory}, {"native_quarantine", &cfg.NativeQuarantineDirectory}, {"native_drain_evidence", &cfg.NativeDrainEvidencePath},
		{"target_manifest", &cfg.HashiCorpTargetManifestPath}, {"target_inventory", &cfg.HashiCorpTargetInventoryPath}, {"conversion_receipt", &cfg.HashiCorpConversionReceiptPath},
		{"first_start_restore_bundle", &cfg.HashiCorpFirstStartRestoreBundlePath}, {"first_start_seed_inventory", &cfg.HashiCorpFirstStartSeedInventoryPath},
		{"source_membership_evidence", &cfg.HashiCorpSourceMembershipEvidencePath}, {"target_quarantine", &cfg.HashiCorpTargetQuarantineDirectory},
		{"initialization_source_image", &own.SourceImageDirectory}, {"activation_intent", &own.ActivationIntentPath}, {"proof", &own.ProofPath}, {"serving_release_plan", &own.ServingReleasePlanPath},
	}
	for _, field := range required {
		normalized, err := migrationTransitionAbsolute(*field.path)
		if err != nil {
			return fmt.Errorf("required %s: %w", field.name, err)
		}
		*field.path = normalized
	}
	for _, field := range []*string{&cfg.AuthorityDestinationDirectory, &cfg.AuthorityQuarantineDirectory, &cfg.MetaQuiesceEvidencePath, &cfg.AuthQuiesceEvidencePath, &cfg.HashiCorpTargetRollbackInventoryPath, &cfg.HashiCorpSourceCapturePath, &cfg.HashiCorpPreStartPlanPath, &cfg.HashiCorpPreStartCheckpointPath, &cfg.HashiCorpMaterializationCheckpointPath} {
		if *field == "" {
			continue
		}
		normalized, err := migrationTransitionAbsolute(*field)
		if err != nil {
			return err
		}
		*field = normalized
	}
	if cfg.HashiCorpTargetRollbackInventoryPath == "" {
		cfg.HashiCorpTargetRollbackInventoryPath = cfg.HashiCorpTargetInventoryPath + ".rollback"
	}
	maps := []*map[string]string{&cfg.HashiCorpAuthorityDestinationDirectories, &cfg.HashiCorpAuthorityQuarantineDirectories, &cfg.HashiCorpTargetStateDirectories}
	for _, field := range maps {
		owned := make(map[string]string, len(*field))
		for id, path := range *field {
			if id == "" || !utf8.ValidString(id) {
				return fmt.Errorf("%w: initialization map contains an empty or invalid member id", ErrMigrationRollout)
			}
			normalized, err := migrationTransitionAbsolute(path)
			if err != nil {
				return fmt.Errorf("member %q path: %w", id, err)
			}
			owned[id] = normalized
		}
		*field = owned
	}
	target, err := cm.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		return err
	}
	if own.RPC.ClusterID != target.ClusterID || own.RPC.NodeID != cfg.AuthorityService || own.RPC.AccessKeyID == "" || len(own.RPC.SecretAccessKey) < 32 {
		return fmt.Errorf("%w: initialization RPC requires exact cluster/service and admin credentials", ErrMigrationRollout)
	}
	if own.RPC.HandshakeTimeout < 0 || own.RPC.WriteTimeout < 0 || own.RPC.PingInterval < 0 || own.RPC.MaxInflight < 0 || own.RPC.MaxInflight > 4096 || own.RPC.WriteQueue < 0 || own.RPC.WriteQueue > 4096 {
		return fmt.Errorf("%w: invalid initialization RPC resource bounds", ErrMigrationRollout)
	}
	if own.RPC.MaxMessageBytes == 0 {
		own.RPC.MaxMessageBytes = 64 << 20
	}
	if own.RPC.MaxMessageBytes != 64<<20 {
		return fmt.Errorf("%w: initialization RPC requires a 64MiB message limit", ErrMigrationRollout)
	}
	if len(own.Endpoints) != len(target.Members) {
		return fmt.Errorf("%w: initialization endpoints (%d) differ from target members (%d)", ErrMigrationRollout, len(own.Endpoints), len(target.Members))
	}
	for _, paths := range []map[string]string{cfg.HashiCorpAuthorityDestinationDirectories, cfg.HashiCorpAuthorityQuarantineDirectories, cfg.HashiCorpTargetStateDirectories} {
		if len(paths) != len(target.Members) {
			return fmt.Errorf("%w: initialization roots require the exact target member set", ErrMigrationRollout)
		}
		for _, member := range target.Members {
			if paths[member.NodeID] == "" {
				return fmt.Errorf("%w: initialization roots lack member %q", ErrMigrationRollout, member.NodeID)
			}
		}
	}
	for _, member := range target.Members {
		if cfg.HashiCorpTargetStateDirectories[member.NodeID] != filepath.Join(cfg.HashiCorpAuthorityDestinationDirectories[member.NodeID], "hashicorp") {
			return fmt.Errorf("%w: target state directory must equal its Authority root/hashicorp", ErrMigrationRollout)
		}
	}
	seen := make(map[string]bool, len(own.Endpoints))
	for _, member := range target.Members {
		endpoint, ok := own.Endpoints[member.NodeID]
		if !ok {
			return fmt.Errorf("%w: initialization endpoints lack member %q", ErrMigrationRollout, member.NodeID)
		}
		u, err := url.Parse(endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawFragment != "" || u.Opaque != "" || u.RawPath != "" || (u.Path != "" && u.Path != "/") || strings.TrimSpace(endpoint) != endpoint {
			return fmt.Errorf("%w: target endpoint must be an HTTP origin", ErrMigrationRollout)
		}
		origin := strings.ToLower(u.Scheme + "://" + u.Host)
		if seen[origin] {
			return fmt.Errorf("%w: duplicate initialization endpoint", ErrMigrationRollout)
		}
		seen[origin] = true
	}
	if err := validateMigrationInitializationTransitionPaths(*cfg); err != nil {
		return err
	}
	return nil
}

func validateMigrationInitializationTransitionPaths(cfg MigrationRolloutConfig) error {
	c := cfg.HashiCorpInitializationTransition
	if c == nil {
		return nil
	}
	outputs := []struct{ field, path string }{
		{"activation_intent", c.ActivationIntentPath},
		{"proof", c.ProofPath},
		{"activation_readback", migrationActivationReadbackPath(c.ProofPath)},
		{"serving_release_plan", c.ServingReleasePlanPath},
		{"serving_release_complete", cm.HashiCorpFirstStartServingReleaseCompletePath(c.ServingReleasePlanPath)},
	}
	servingComplete := cm.HashiCorpFirstStartServingReleaseCompletePath(c.ServingReleasePlanPath)
	support := []string{cfg.StatePath, cfg.StatePath + ".lock", cfg.MetaQuiesceEvidencePath, cfg.AuthQuiesceEvidencePath, cfg.NativeDrainEvidencePath, cfg.NativeManifestPath, cfg.HashiCorpTargetManifestPath, cfg.HashiCorpTargetInventoryPath, cfg.HashiCorpTargetRollbackInventoryPath, cfg.HashiCorpConversionReceiptPath, cfg.HashiCorpFirstStartRestoreBundlePath, cfg.HashiCorpFirstStartSeedInventoryPath, cfg.HashiCorpSourceMembershipEvidencePath, cfg.HashiCorpSourceCapturePath, cfg.HashiCorpPreStartPlanPath, cfg.HashiCorpPreStartCheckpointPath, cfg.HashiCorpMaterializationCheckpointPath}
	markerIndex := -1
	if cfg.HashiCorpMaterializationCheckpointPath != "" {
		markerIndex = len(support) - 1
	}
	directories := []string{cfg.AuthoritySourceDirectory, cfg.AuthorityDestinationDirectory, cfg.AuthorityQuarantineDirectory, cfg.NativeDestinationDirectory, cfg.NativeQuarantineDirectory, cfg.HashiCorpTargetQuarantineDirectory}
	for _, m := range []map[string]string{cfg.HashiCorpAuthorityDestinationDirectories, cfg.HashiCorpAuthorityQuarantineDirectories, cfg.HashiCorpTargetStateDirectories} {
		for _, path := range m {
			directories = append(directories, path)
		}
	}
	native, err := readNativeMigrationManifest(cfg.NativeManifestPath)
	if err != nil {
		return err
	}
	for _, domain := range native.Domains {
		support = append(support, domain.SourcePath)
	}
	if marker := cfg.HashiCorpMaterializationCheckpointPath; marker != "" {
		// Exclude the marker's original support entry while retaining any
		// later native domain path that aliases it.
		protected := make([]string, 0, len(support)+len(directories)-1)
		for i, other := range support {
			if i == markerIndex {
				continue
			}
			protected = append(protected, other)
		}
		protected = append(protected, directories...)
		for _, other := range protected {
			if other != "" && migrationTransitionOverlap(marker, other) {
				return fmt.Errorf("%w: materialization checkpoint overlaps managed path", ErrMigrationRollout)
			}
		}
	}
	for i, output := range outputs {
		path := output.path
		if migrationTransitionOverlap(path, c.SourceImageDirectory) {
			return fmt.Errorf("%w: initialization output %q overlaps the source image", ErrMigrationRollout, path)
		}
		if _, err := migrationTransitionAbsolute(path); err != nil {
			return fmt.Errorf("initialization output %q: %w", output.field, err)
		}
		for _, other := range outputs[:i] {
			if migrationTransitionOverlap(path, other.path) && !((path == c.ServingReleasePlanPath && other.path == servingComplete) || (path == servingComplete && other.path == c.ServingReleasePlanPath)) {
				return fmt.Errorf("%w: initialization output %q aliases another output", ErrMigrationRollout, path)
			}
		}
		for _, other := range append(append([]string{}, support...), directories...) {
			if migrationTransitionOverlap(path, other) {
				return fmt.Errorf("%w: initialization output overlaps protected path", ErrMigrationRollout)
			}
		}
	}
	for _, path := range append(support, directories...) {
		if path != "" {
			if err := validateMigrationRolloutPath("initialization protected path", path); err != nil {
				return err
			}
		}
	}
	for _, path := range directories {
		if migrationTransitionOverlap(c.SourceImageDirectory, path) {
			return fmt.Errorf("%w: initialization source image overlaps protected path %q", ErrMigrationRollout, path)
		}
	}
	if err := validateMigrationRolloutPath("initialization source image", c.SourceImageDirectory); err != nil {
		return err
	}
	for _, path := range support {
		if migrationTransitionOverlap(c.SourceImageDirectory, path) {
			return fmt.Errorf("%w: initialization source image overlaps managed directory %q", ErrMigrationRollout, path)
		}
	}
	return nil
}

func migrationInitializationTransitionConfigDigest(cfg MigrationRolloutConfig) (string, error) {
	c := cfg.HashiCorpInitializationTransition
	if c == nil {
		return "", ErrMigrationRolloutState
	}
	raw, err := readMigrationBoundedFile(cm.AuthoritySnapshotImageArtifactPath(c.SourceImageDirectory), 64<<10)
	if err != nil {
		return "", err
	}
	authIdentity, err := json.Marshal(struct{ ClusterID, NodeID, AccessKeyID string }{c.RPC.ClusterID, c.RPC.NodeID, c.RPC.AccessKeyID})
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(cfg.HashiCorpSourceCapturePath) != "" || strings.TrimSpace(cfg.HashiCorpPreStartPlanPath) != "" {
		if strings.TrimSpace(cfg.HashiCorpPreStartPlanPath) != "" {
			if strings.TrimSpace(cfg.HashiCorpMaterializationCheckpointPath) != "" {
				public := struct {
					Version                                                                                                                                                                                                   uint32
					SourceImageDirectory, ActivationIntentPath, ProofPath, ServingReleasePlanPath                                                                                                                             string
					StatePath, AuthoritySourceDirectory, AuthorityDestinationDirectory, AuthorityQuarantineDirectory                                                                                                          string
					NativeManifestPath, NativeDestinationDirectory, NativeQuarantineDirectory                                                                                                                                 string
					NativeDrainEvidencePath, MetaQuiesceEvidencePath, AuthQuiesceEvidencePath                                                                                                                                 string
					HashiCorpTargetManifestPath, HashiCorpTargetInventoryPath, HashiCorpTargetRollbackInventoryPath                                                                                                           string
					HashiCorpConversionReceiptPath, HashiCorpFirstStartRestoreBundlePath, HashiCorpFirstStartSeedInventoryPath                                                                                                string
					HashiCorpSourceMembershipEvidencePath, HashiCorpSourceCapturePath, HashiCorpPreStartPlanPath, HashiCorpPreStartCheckpointPath, HashiCorpMaterializationCheckpointPath, HashiCorpTargetQuarantineDirectory string
					HashiCorpAuthorityDestinationDirectories, HashiCorpAuthorityQuarantineDirectories, HashiCorpTargetStateDirectories                                                                                        map[string]string
					Endpoints                                                                                                                                                                                                 map[string]string
					RPCIdentitySHA256, SourceArtifactSHA256                                                                                                                                                                   string
				}{migrationInitializationTransitionConfigDigestVersionWithMaterialization, c.SourceImageDirectory, c.ActivationIntentPath, c.ProofPath, c.ServingReleasePlanPath,
					cfg.StatePath, cfg.AuthoritySourceDirectory, cfg.AuthorityDestinationDirectory, cfg.AuthorityQuarantineDirectory,
					cfg.NativeManifestPath, cfg.NativeDestinationDirectory, cfg.NativeQuarantineDirectory,
					cfg.NativeDrainEvidencePath, cfg.MetaQuiesceEvidencePath, cfg.AuthQuiesceEvidencePath,
					cfg.HashiCorpTargetManifestPath, cfg.HashiCorpTargetInventoryPath, cfg.HashiCorpTargetRollbackInventoryPath,
					cfg.HashiCorpConversionReceiptPath, cfg.HashiCorpFirstStartRestoreBundlePath, cfg.HashiCorpFirstStartSeedInventoryPath,
					cfg.HashiCorpSourceMembershipEvidencePath, cfg.HashiCorpSourceCapturePath, cfg.HashiCorpPreStartPlanPath, cfg.HashiCorpPreStartCheckpointPath, cfg.HashiCorpMaterializationCheckpointPath, cfg.HashiCorpTargetQuarantineDirectory,
					cfg.HashiCorpAuthorityDestinationDirectories, cfg.HashiCorpAuthorityQuarantineDirectories, cfg.HashiCorpTargetStateDirectories,
					c.Endpoints, migrationTransitionSHA(authIdentity), migrationTransitionSHA(raw)}
				data, err := json.Marshal(public)
				if err != nil {
					return "", err
				}
				return migrationTransitionSHA(data), nil
			}
			public := struct {
				Version                                                                                                                                                           uint32
				SourceImageDirectory, ActivationIntentPath, ProofPath, ServingReleasePlanPath                                                                                     string
				StatePath, AuthoritySourceDirectory, AuthorityDestinationDirectory, AuthorityQuarantineDirectory                                                                  string
				NativeManifestPath, NativeDestinationDirectory, NativeQuarantineDirectory                                                                                         string
				NativeDrainEvidencePath, MetaQuiesceEvidencePath, AuthQuiesceEvidencePath                                                                                         string
				HashiCorpTargetManifestPath, HashiCorpTargetInventoryPath, HashiCorpTargetRollbackInventoryPath                                                                   string
				HashiCorpConversionReceiptPath, HashiCorpFirstStartRestoreBundlePath, HashiCorpFirstStartSeedInventoryPath                                                        string
				HashiCorpSourceMembershipEvidencePath, HashiCorpSourceCapturePath, HashiCorpPreStartPlanPath, HashiCorpPreStartCheckpointPath, HashiCorpTargetQuarantineDirectory string
				HashiCorpAuthorityDestinationDirectories, HashiCorpAuthorityQuarantineDirectories, HashiCorpTargetStateDirectories                                                map[string]string
				Endpoints                                                                                                                                                         map[string]string
				RPCIdentitySHA256, SourceArtifactSHA256                                                                                                                           string
			}{migrationInitializationTransitionConfigDigestVersionWithPreStart, c.SourceImageDirectory, c.ActivationIntentPath, c.ProofPath, c.ServingReleasePlanPath,
				cfg.StatePath, cfg.AuthoritySourceDirectory, cfg.AuthorityDestinationDirectory, cfg.AuthorityQuarantineDirectory,
				cfg.NativeManifestPath, cfg.NativeDestinationDirectory, cfg.NativeQuarantineDirectory,
				cfg.NativeDrainEvidencePath, cfg.MetaQuiesceEvidencePath, cfg.AuthQuiesceEvidencePath,
				cfg.HashiCorpTargetManifestPath, cfg.HashiCorpTargetInventoryPath, cfg.HashiCorpTargetRollbackInventoryPath,
				cfg.HashiCorpConversionReceiptPath, cfg.HashiCorpFirstStartRestoreBundlePath, cfg.HashiCorpFirstStartSeedInventoryPath,
				cfg.HashiCorpSourceMembershipEvidencePath, cfg.HashiCorpSourceCapturePath, cfg.HashiCorpPreStartPlanPath, cfg.HashiCorpPreStartCheckpointPath, cfg.HashiCorpTargetQuarantineDirectory,
				cfg.HashiCorpAuthorityDestinationDirectories, cfg.HashiCorpAuthorityQuarantineDirectories, cfg.HashiCorpTargetStateDirectories,
				c.Endpoints, migrationTransitionSHA(authIdentity), migrationTransitionSHA(raw)}
			data, err := json.Marshal(public)
			if err != nil {
				return "", err
			}
			return migrationTransitionSHA(data), nil
		}
		public := struct {
			Version                                                                                                            uint32
			SourceImageDirectory, ActivationIntentPath, ProofPath, ServingReleasePlanPath                                      string
			StatePath, AuthoritySourceDirectory, AuthorityDestinationDirectory, AuthorityQuarantineDirectory                   string
			NativeManifestPath, NativeDestinationDirectory, NativeQuarantineDirectory                                          string
			NativeDrainEvidencePath, MetaQuiesceEvidencePath, AuthQuiesceEvidencePath                                          string
			HashiCorpTargetManifestPath, HashiCorpTargetInventoryPath, HashiCorpTargetRollbackInventoryPath                    string
			HashiCorpConversionReceiptPath, HashiCorpFirstStartRestoreBundlePath, HashiCorpFirstStartSeedInventoryPath         string
			HashiCorpSourceMembershipEvidencePath, HashiCorpSourceCapturePath, HashiCorpTargetQuarantineDirectory              string
			HashiCorpAuthorityDestinationDirectories, HashiCorpAuthorityQuarantineDirectories, HashiCorpTargetStateDirectories map[string]string
			Endpoints                                                                                                          map[string]string
			RPCIdentitySHA256, SourceArtifactSHA256                                                                            string
		}{migrationInitializationTransitionConfigDigestVersionWithSourceCapture, c.SourceImageDirectory, c.ActivationIntentPath, c.ProofPath, c.ServingReleasePlanPath,
			cfg.StatePath, cfg.AuthoritySourceDirectory, cfg.AuthorityDestinationDirectory, cfg.AuthorityQuarantineDirectory,
			cfg.NativeManifestPath, cfg.NativeDestinationDirectory, cfg.NativeQuarantineDirectory,
			cfg.NativeDrainEvidencePath, cfg.MetaQuiesceEvidencePath, cfg.AuthQuiesceEvidencePath,
			cfg.HashiCorpTargetManifestPath, cfg.HashiCorpTargetInventoryPath, cfg.HashiCorpTargetRollbackInventoryPath,
			cfg.HashiCorpConversionReceiptPath, cfg.HashiCorpFirstStartRestoreBundlePath, cfg.HashiCorpFirstStartSeedInventoryPath,
			cfg.HashiCorpSourceMembershipEvidencePath, cfg.HashiCorpSourceCapturePath, cfg.HashiCorpTargetQuarantineDirectory,
			cfg.HashiCorpAuthorityDestinationDirectories, cfg.HashiCorpAuthorityQuarantineDirectories, cfg.HashiCorpTargetStateDirectories,
			c.Endpoints, migrationTransitionSHA(authIdentity), migrationTransitionSHA(raw)}
		data, err := json.Marshal(public)
		if err != nil {
			return "", err
		}
		return migrationTransitionSHA(data), nil
	}
	public := struct {
		Version                                                                                                            uint32
		SourceImageDirectory, ActivationIntentPath, ProofPath, ServingReleasePlanPath                                      string
		StatePath, AuthoritySourceDirectory, AuthorityDestinationDirectory, AuthorityQuarantineDirectory                   string
		NativeManifestPath, NativeDestinationDirectory, NativeQuarantineDirectory                                          string
		NativeDrainEvidencePath, MetaQuiesceEvidencePath, AuthQuiesceEvidencePath                                          string
		HashiCorpTargetManifestPath, HashiCorpTargetInventoryPath, HashiCorpTargetRollbackInventoryPath                    string
		HashiCorpConversionReceiptPath, HashiCorpFirstStartRestoreBundlePath, HashiCorpFirstStartSeedInventoryPath         string
		HashiCorpSourceMembershipEvidencePath, HashiCorpTargetQuarantineDirectory                                          string
		HashiCorpAuthorityDestinationDirectories, HashiCorpAuthorityQuarantineDirectories, HashiCorpTargetStateDirectories map[string]string
		Endpoints                                                                                                          map[string]string
		RPCIdentitySHA256, SourceArtifactSHA256                                                                            string
	}{migrationInitializationTransitionConfigDigestVersion, c.SourceImageDirectory, c.ActivationIntentPath, c.ProofPath, c.ServingReleasePlanPath,
		cfg.StatePath, cfg.AuthoritySourceDirectory, cfg.AuthorityDestinationDirectory, cfg.AuthorityQuarantineDirectory,
		cfg.NativeManifestPath, cfg.NativeDestinationDirectory, cfg.NativeQuarantineDirectory,
		cfg.NativeDrainEvidencePath, cfg.MetaQuiesceEvidencePath, cfg.AuthQuiesceEvidencePath,
		cfg.HashiCorpTargetManifestPath, cfg.HashiCorpTargetInventoryPath, cfg.HashiCorpTargetRollbackInventoryPath,
		cfg.HashiCorpConversionReceiptPath, cfg.HashiCorpFirstStartRestoreBundlePath, cfg.HashiCorpFirstStartSeedInventoryPath,
		cfg.HashiCorpSourceMembershipEvidencePath, cfg.HashiCorpTargetQuarantineDirectory,
		cfg.HashiCorpAuthorityDestinationDirectories, cfg.HashiCorpAuthorityQuarantineDirectories, cfg.HashiCorpTargetStateDirectories,
		c.Endpoints, migrationTransitionSHA(authIdentity), migrationTransitionSHA(raw)}
	data, err := json.Marshal(public)
	if err != nil {
		return "", err
	}
	return migrationTransitionSHA(data), nil
}

func validateMigrationInitializationTransitionState(state migrationRolloutState) (result error) {
	defer func() {
		if result != nil && !errors.Is(result, ErrMigrationRolloutState) {
			result = fmt.Errorf("%w: %w", ErrMigrationRolloutState, result)
		}
	}()
	tr := state.HashiCorpInitializationTransition
	if !migrationRolloutHasInitializationTransition(state.FormatVersion) {
		if tr != nil || state.Phase == migrationRolloutPhaseReleasePending {
			return fmt.Errorf("%w: legacy state cannot carry initialization transition", ErrMigrationRolloutState)
		}
		return nil
	}
	if (state.FormatVersion == migrationRolloutTargetRuntimeConfigVersion || state.FormatVersion == migrationRolloutTargetProductionVersion) && tr == nil {
		// v12/v13 are also the opt-in state versions for HashiCorp deployments that
		// predate the authenticated first-start transition. It must still bind
		// the exact target runtime-config map; otherwise use v7/v11 unchanged.
		if state.HashiCorpTargetRuntimeConfigSHA256 == "" {
			return fmt.Errorf("%w: v12/v13 state requires target runtime config binding", ErrMigrationRolloutState)
		}
		return nil
	}
	if tr == nil || !state.HashiCorpFirstStartServingHold || !state.HashiCorpFirstStartServingHistory || state.AuthorityService == "" || !state.HashiCorpConversionReceiptRequired || state.HashiCorpFirstStartBundleSHA256 == "" || state.HashiCorpFirstStartSeedSHA256 == "" {
		return ErrMigrationRolloutState
	}
	expectedDigestVersion := migrationInitializationTransitionConfigDigestVersion
	if state.HashiCorpPreStartPlanPath != "" {
		expectedDigestVersion = migrationInitializationTransitionConfigDigestVersionWithPreStart
		if state.HashiCorpMaterializationCheckpointPath != "" {
			expectedDigestVersion = migrationInitializationTransitionConfigDigestVersionWithMaterialization
		}
	} else if state.HashiCorpSourceCaptureSHA256 != "" {
		expectedDigestVersion = migrationInitializationTransitionConfigDigestVersionWithSourceCapture
	}
	if tr.ConfigDigestVersion != expectedDigestVersion {
		return fmt.Errorf("%w: unsupported initialization transition config digest version %d", ErrMigrationRolloutState, tr.ConfigDigestVersion)
	}
	if err := validateSHA256Digest("transition config", tr.ConfigSHA256); err != nil {
		return err
	}
	for _, digest := range []string{tr.ActivationIntentSHA256, tr.ProofSHA256, tr.ServingReleasePlanSHA256} {
		if digest != "" {
			if err := validateSHA256Digest("transition artifact", digest); err != nil {
				return err
			}
		}
	}
	if tr.Evidence != nil {
		if err := validateMigrationEvidenceDigestsForService(*tr.Evidence, state.AuthorityService); err != nil {
			return err
		}
	}
	if tr.ActivationIntentSHA256 != "" && (tr.Evidence == nil || !state.StartAttempted) {
		return ErrMigrationRolloutState
	}
	if tr.ActivationReleased && tr.ActivationIntentSHA256 == "" {
		return ErrMigrationRolloutState
	}
	if tr.ProofSHA256 != "" && !tr.ActivationReleased {
		return ErrMigrationRolloutState
	}
	planned := tr.ServingReleasePlanSHA256 != ""
	if planned != (tr.AuthorizedAt != "") || planned != (tr.CompletionNodeID != "") || (planned && tr.ProofSHA256 == "") {
		return ErrMigrationRolloutState
	}
	if planned {
		at, err := time.Parse(time.RFC3339, tr.AuthorizedAt)
		if err != nil || at.UTC().Format(time.RFC3339) != tr.AuthorizedAt {
			return ErrMigrationRolloutState
		}
	}
	switch state.Phase {
	case migrationRolloutPhaseReady, migrationRolloutPhaseStop, migrationRolloutPhaseFence, migrationRolloutPhaseStart, migrationRolloutPhaseClosed:
		if tr.Evidence != nil || tr.ActivationIntentSHA256 != "" || tr.ActivationReleased || tr.ProofSHA256 != "" || planned {
			return ErrMigrationRolloutState
		}
	case migrationRolloutPhaseRoll:
		if state.StartedRollbackIntent == nil {
			if tr.Evidence != nil || tr.ActivationIntentSHA256 != "" || tr.ActivationReleased || tr.ProofSHA256 != "" || planned {
				return ErrMigrationRolloutState
			}
		}
	case migrationRolloutPhaseTarget:
	case migrationRolloutPhaseReleasePending, migrationRolloutPhaseServe:
		if !planned || !state.StartAttempted {
			return ErrMigrationRolloutState
		}
	default:
		return ErrMigrationRolloutState
	}
	return nil
}

func validateMigrationInitializationTransitionProof(proof MigrationTargetProof, state migrationRolloutState) error {
	tr := state.HashiCorpInitializationTransition
	if !migrationRolloutHasInitializationTransition(state.FormatVersion) || tr == nil || proof.FormatVersion != migrationInitializationTransitionProofVersion || proof.AuthorityService != state.AuthorityService || proof.Format != migrationProofFormat || proof.MigrationID != state.MigrationID || proof.AuthorityMigrationID != state.AuthorityMigrationID || proof.NativeMigrationID != state.NativeMigrationID || proof.Destination != state.Destination || proof.AcceptedWrites != 0 || proof.TargetIdentity != tr.CompletionNodeID || tr.Evidence == nil || proof.Evidence != *tr.Evidence || proof.HashiCorpActivationIntentSHA256 != tr.ActivationIntentSHA256 || proof.HashiCorpInitializationTransitionSHA256 != tr.ProofSHA256 || proof.HashiCorpServingReleasePlanSHA256 != tr.ServingReleasePlanSHA256 {
		return ErrMigrationRolloutProof
	}
	if err := validateSHA256Digest("original target inventory", proof.TargetStateInventorySHA256); err != nil {
		return err
	}
	for _, digest := range []string{proof.HashiCorpActivationIntentSHA256, proof.HashiCorpInitializationTransitionSHA256, proof.HashiCorpServingReleasePlanSHA256} {
		if err := validateSHA256Digest("transition proof binding", digest); err != nil {
			return err
		}
	}
	return validateMigrationEvidenceDigestsForService(proof.Evidence, state.AuthorityService)
}

func (r *MigrationRollout) validateInitializationTransitionConfigBinding(state migrationRolloutState) error {
	if err := validateMigrationInitializationTransitionState(state); err != nil {
		return err
	}
	if (r.cfg.HashiCorpInitializationTransition != nil) != (state.HashiCorpInitializationTransition != nil) {
		return ErrMigrationRolloutState
	}
	if state.HashiCorpInitializationTransition == nil {
		return nil
	}
	if err := validateMigrationInitializationTransitionPaths(r.cfg); err != nil {
		return err
	}
	digest, err := migrationInitializationTransitionConfigDigest(r.cfg)
	if err != nil {
		return err
	}
	if state.HashiCorpInitializationTransition.ConfigSHA256 != digest {
		return fmt.Errorf("%w: initialization transition configuration drift", ErrMigrationRolloutState)
	}
	_, _, _, _, err = loadMigrationInitializationTransitionSource(context.Background(), r.cfg)
	return err
}

func (r *MigrationRollout) rejectPreexistingInitializationTransition() error {
	if r.cfg.HashiCorpInitializationTransition == nil {
		return nil
	}
	c := r.cfg.HashiCorpInitializationTransition
	for _, path := range []string{c.ActivationIntentPath, c.ProofPath, migrationActivationReadbackPath(c.ProofPath), c.ServingReleasePlanPath, cm.HashiCorpFirstStartServingReleaseCompletePath(c.ServingReleasePlanPath)} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			if err != nil {
				return err
			}
			return fmt.Errorf("%w: a new rollout cannot import preexisting initialization records", ErrMigrationRolloutState)
		}
	}
	for _, roots := range []map[string]string{r.cfg.HashiCorpAuthorityDestinationDirectories, r.cfg.HashiCorpAuthorityQuarantineDirectories} {
		for _, root := range roots {
			for _, path := range []string{cm.HashiCorpFirstStartActivationReleasePath(root), cm.HashiCorpFirstStartActivationAttemptPath(root), cm.HashiCorpFirstStartActivationCompletePath(root)} {
				if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
					if err != nil {
						return err
					}
					return fmt.Errorf("%w: per-member activation artifact exists before rollback", ErrMigrationRolloutState)
				}
			}
		}
	}
	return nil
}

func loadMigrationInitializationTransitionSource(ctx context.Context, cfg MigrationRolloutConfig) (cm.AuthorityMigrationManifest, cm.HashiCorpTargetManifest, cm.AuthorityConversionReceipt, []byte, error) {
	var a cm.AuthorityMigrationManifest
	var t cm.HashiCorpTargetManifest
	var receipt cm.AuthorityConversionReceipt
	if ctx == nil {
		return a, t, receipt, nil, ErrMigrationRolloutState
	}
	if err := ctx.Err(); err != nil {
		return a, t, receipt, nil, err
	}
	a, err := cm.ValidateAuthorityMigrationSource(cfg.AuthoritySourceDirectory, cfg.Destination.Engine)
	if err != nil {
		return a, t, receipt, nil, err
	}
	t, err = cm.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		return a, t, receipt, nil, err
	}
	if err := cm.ValidateHashiCorpTargetManifestForAuthority(t, a); err != nil {
		return a, t, receipt, nil, err
	}
	receipt, err = cm.LoadAuthorityConversionReceipt(cfg.HashiCorpConversionReceiptPath)
	if err != nil {
		return a, t, receipt, nil, err
	}
	if err := cm.ValidateAuthorityConversionReceiptForTarget(receipt, a, t); err != nil {
		return a, t, receipt, nil, err
	}
	directory := cfg.HashiCorpInitializationTransition.SourceImageDirectory
	artifactRaw, err := readMigrationBoundedFile(cm.AuthoritySnapshotImageArtifactPath(directory), 64<<10)
	if err != nil {
		return a, t, receipt, nil, err
	}
	var artifact cm.AuthoritySnapshotImageArtifact
	if err := migrationTransitionCanonical(artifactRaw, &artifact); err != nil {
		return a, t, receipt, nil, err
	}
	if artifact.Format != "compactfs-authority-snapshot-image-artifact" || artifact.FormatVersion != 1 || artifact.MigrationID != a.MigrationID || artifact.SourceDigest != a.SourceDigest || artifact.Destination != a.Destination || artifact.ImageSHA256 != receipt.ImageSHA256 || artifact.ImageBytes != receipt.ImageBytes || artifact.ImageBytes <= 0 || artifact.ImageBytes > cm.MaxProductInitializationSourceImageBytes {
		return a, t, receipt, nil, ErrMigrationRolloutState
	}
	stamp, err := time.Parse(time.RFC3339, artifact.CreatedAt)
	if err != nil || stamp.UTC().Format(time.RFC3339) != artifact.CreatedAt {
		return a, t, receipt, nil, ErrMigrationRolloutState
	}
	payload, err := readMigrationBoundedFile(cm.AuthoritySnapshotImagePayloadPath(directory), artifact.ImageBytes)
	if err != nil {
		return a, t, receipt, nil, err
	}
	if int64(len(payload)) != artifact.ImageBytes || cm.AuthoritySnapshotImageSHA256(payload) != artifact.ImageSHA256 {
		return a, t, receipt, nil, ErrMigrationRolloutState
	}
	image, err := cm.DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		return a, t, receipt, nil, err
	}
	if err := cm.ValidateAuthoritySnapshotImageAtMigrationCut(image, a); err != nil {
		return a, t, receipt, nil, err
	}
	if image.Last != receipt.JournalEntries || image.HeadHash != receipt.JournalHeadHash {
		return a, t, receipt, nil, ErrMigrationRolloutState
	}
	if err := ctx.Err(); err != nil {
		return a, t, receipt, nil, err
	}
	return a, t, receipt, payload, nil
}

func migrationTransitionIDs(roots map[string]string) []string {
	ids := make([]string, 0, len(roots))
	for id := range roots {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}
func migrationTransitionSame(left, right any) bool { return reflect.DeepEqual(left, right) }
