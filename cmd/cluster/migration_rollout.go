package clusterruntime

// This file contains the operator-owned rollout coordinator for a prepared
// Authority/native migration bundle. It persists intent before every external
// command and uses a process-shared state lock; it does not provide a
// cross-directory transaction or replace the service's fencing contract.

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfiles "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/utils"
)

const (
	migrationRolloutFormat                         = "compactfs-migration-rollout"
	migrationRolloutLegacyVersion                  = uint32(1)
	migrationRolloutVersionV2                      = uint32(2)
	migrationRolloutVersionV3                      = uint32(3)
	migrationRolloutVersion                        = uint32(4) // Preserve the legacy first-start/marker boundary.
	migrationRolloutScopedVersion                  = uint32(5)
	migrationRolloutServingHoldVersion             = uint32(6)  // Explicit staged serving quarantine; legacy proof cannot authorize service.
	migrationRolloutServingHistoryVersion          = uint32(7)  // Explicit history protocol2 staging; still requires a future verified transition consumer.
	migrationRolloutSourceCaptureVersion           = uint32(9)  // Legacy weighted-to-HashiCorp rollout bound to a source capture artifact.
	migrationRolloutSourceCaptureReceiptVersion    = uint32(10) // Source capture plus conversion receipt, still legacy/unscoped.
	migrationRolloutSourceCaptureFirstStartVersion = uint32(11) // Source capture plus scoped first-start/state8 transition.
	migrationRolloutTargetRuntimeConfigVersion     = uint32(12) // State 11 plus durable target runtime-config binding.
	migrationRolloutTargetProductionVersion        = uint32(13) // State 12 plus durable target production-address policy.
	migrationScopedProofVersion                    = uint32(4)
	migrationRolloutMaxBytes                       = int64(64 << 10)
	migrationProofFormat                           = "compactfs-migration-target-proof"
	migrationProofVersionV2                        = uint32(2)
	migrationProofVersion                          = uint32(3)
	migrationRollbackProofFormat                   = "compactfs-migration-rollback-proof"
	migrationRollbackProofVersionV2                = uint32(2)
	migrationRollbackProofVersion                  = uint32(3)
	migrationEvidenceDigestBytes                   = sha256.Size
	migrationDrainEvidenceFormat                   = "compactfs-migration-drain-evidence"
	migrationDrainEvidenceVersion                  = uint32(1)
	migrationEvidenceKindNative                    = "native_drain"
	migrationFenceEvidenceFormat                   = "compactfs-migration-fence-evidence"
	migrationFenceEvidenceVersion                  = uint32(1)
	migrationEvidenceKindMeta                      = "meta_quiesce"
	migrationEvidenceKindAuth                      = "auth_quiesce"
	migrationRolloutPhaseReady                     = "prepared"
	migrationRolloutPhaseStop                      = "stopping"
	migrationRolloutPhaseFence                     = "fencing"
	migrationRolloutPhaseStart                     = "starting"
	migrationRolloutPhaseTarget                    = "target_confirming"
	migrationRolloutPhaseServe                     = "serving"
	migrationRolloutPhaseRoll                      = "rollback_in_progress"
	migrationRolloutPhaseClosed                    = "rolled_back"
)

const (
	MigrationFenceEvidenceFormat  = migrationFenceEvidenceFormat
	MigrationFenceEvidenceVersion = migrationFenceEvidenceVersion
	MigrationEvidenceKindMeta     = migrationEvidenceKindMeta
	MigrationEvidenceKindAuth     = migrationEvidenceKindAuth
	MigrationDrainEvidenceFormat  = migrationDrainEvidenceFormat
	MigrationDrainEvidenceVersion = migrationDrainEvidenceVersion
	MigrationEvidenceKindNative   = migrationEvidenceKindNative
	MigrationRolloutPhaseFence    = migrationRolloutPhaseFence
)

var (
	ErrMigrationRollout      = errors.New("migration rollout rejected")
	ErrMigrationRolloutState = errors.New("migration rollout state is invalid")
	ErrMigrationRolloutProof = errors.New("migration target proof rejected")
)

// MigrationRolloutConfig describes external lifecycle commands. Each command
// must be an argv array, must be idempotent for CPFS_MIGRATION_ID, and must
// leave the old writer fenced until the target proof has been accepted.
// HashiCorp target source fields opt into durable transfer during the
// starting phase. The target manifest and destination directory map remain
// the same preflight inputs; the source inventory/map are rechecked only after
// stop and fence, then the destination inventory is published before start.
type MigrationRolloutConfig struct {
	// StartedRollbackRuntime selects the explicit executor-only constructor
	// path. It is process-local configuration and is never persisted in rollout
	// state; the runtime action still requires all durable evidence and hooks.
	StartedRollbackRuntime            bool `json:"-"`
	HashiCorpInitializationTransition *MigrationHashiCorpInitializationTransitionConfig
	// AuthorityService scopes this one Authority/native bundle to meta or auth.
	// Empty retains the historical two-service evidence contract.
	AuthorityService               string
	StatePath                      string
	AuthoritySourceDirectory       string
	AuthorityDestinationDirectory  string
	NativeManifestPath             string
	NativeDestinationDirectory     string
	AuthorityQuarantineDirectory   string
	NativeQuarantineDirectory      string
	MetaQuiesceEvidencePath        string
	AuthQuiesceEvidencePath        string
	NativeDrainEvidencePath        string
	HashiCorpTargetManifestPath    string
	HashiCorpTargetInventoryPath   string
	HashiCorpConversionReceiptPath string
	// HashiCorpStartedRollbackPlanPath binds the derived started-rollback
	// effective target to an explicit operator plan. It is optional and only
	// meaningful for the started-rollback actions. The immutable
	// HashiCorpTargetManifestPath/rollout state keep binding the original
	// migrated member set; the plan can only widen that set through an exact,
	// re-derived version-2 target and the byte-exact live membership plan.
	HashiCorpStartedRollbackPlanPath string
	// HashiCorpMembershipPlanPath is the live HashiCorp membership plan file
	// the plan was derived from. Every started-rollback action reloads and
	// re-derives the effective target from this exact file, so a swapped or
	// edited plan fails closed before target stop, control copy or quarantine.
	HashiCorpMembershipPlanPath string
	// First-start fields bind an initializing seed to the offline sidecar
	// bundle. They are intentionally separate from the completed target
	// inventory: a seed marker must never satisfy the serving evidence gate.
	HashiCorpFirstStartRestoreBundlePath string
	HashiCorpFirstStartSeedInventoryPath string
	// HashiCorpFirstStartServingHold stages all target services behind explicit v2 holds.
	// A complete authorized-transition consumer is required before this lane may serve.
	HashiCorpFirstStartServingHold bool
	// HashiCorpFirstStartServingHistory additionally fixes protocol2 before Start.
	HashiCorpFirstStartServingHistory    bool
	HashiCorpTargetRollbackInventoryPath string
	HashiCorpTargetStateDirectories      map[string]string
	// HashiCorpAuthorityDestinationDirectories explicitly maps each target
	// member to its prepared Authority runtime root. It is required for a
	// multi-member receipt promotion; deriving roots from state directories
	// would silently publish evidence to the wrong runtime.
	HashiCorpAuthorityDestinationDirectories map[string]string
	HashiCorpAuthorityQuarantineDirectories  map[string]string
	// HashiCorpTargetRuntimeConfigPaths maps each effective target member to
	// the exact cluster identity file its product process will open. When set,
	// preflight assembles the complete mTLS/membership identity and rejects
	// drift before any external Stop or Fence command. This is a read-only
	// operator gate; it does not start a process or authorize serving.
	HashiCorpTargetRuntimeConfigPaths map[string]string
	// HashiCorpTargetRuntimeConfigsRequired makes an absent runtime-config map
	// a hard preflight failure instead of an optional compatibility omission.
	HashiCorpTargetRuntimeConfigsRequired bool
	// HashiCorpTargetProductionPreflight requires every configured target
	// member to pass the same non-loopback address gate as the target process.
	// It is bound into rollout state so a later invocation cannot silently
	// weaken the policy after the source has been stopped or fenced.
	HashiCorpTargetProductionPreflight bool
	// SourceQuorumPreflight is a read-only live check of the source Authority
	// cluster before the first destructive Stop. It is process-local because it
	// carries credentials; the durable production policy is already bound by
	// HashiCorpTargetProductionPreflight. A configured callback is also useful
	// for explicit opt-in tests and non-production rehearsals.
	SourceQuorumPreflight                 func(context.Context, clusterauthority.AuthorityMigrationManifest) error `json:"-"`
	HashiCorpTargetSourceInventoryPath    string
	HashiCorpTargetSourceStateDirectories map[string]string
	HashiCorpSourceMembershipEvidencePath string
	// HashiCorpSourceCapturePath binds a portable weighted source capture to
	// the exact Authority/native bundle before the first rollout state. The
	// v9/v10 are legacy weighted-to-HashiCorp lanes. v11 binds the same
	// authenticated capture to the scoped first-start/state8 transition.
	HashiCorpSourceCapturePath string
	// HashiCorpPreStartPlanPath and CheckpointPath bind the offline fresh-root
	// package to this rollout. They are consumed immediately before
	// StartCommand and are required together for the scoped state8 lane.
	HashiCorpPreStartPlanPath       string
	HashiCorpPreStartCheckpointPath string
	// HashiCorpMaterializationCheckpointPath binds the validated offline
	// package marker to the durable rollout state. It is optional and requires
	// the pre-start plan/checkpoint pair.
	HashiCorpMaterializationCheckpointPath string
	HashiCorpTargetQuarantineDirectory     string
	Destination                            clusterauthority.MigrationEngine
	StopCommand                            []string
	FenceCommand                           []string
	StartCommand                           []string
	ConfirmCommand                         []string
	RollbackCommand                        []string
	OperationTimeout                       time.Duration
}

// MigrationEvidenceDigests binds the target proof to the three independently
// produced drain/quiesce observations. The digests must be SHA-256 of the
// canonical evidence records carrying the same rollout and bundle IDs; this
// coordinator validates the binding shape, while the operator commands own
// producing and retaining the evidence records.
type MigrationEvidenceDigests struct {
	MetaQuiesce string `json:"meta_quiesce_sha256"`
	AuthQuiesce string `json:"auth_quiesce_sha256"`
	NativeDrain string `json:"native_drain_sha256"`
}

// MigrationDrainEvidence is the canonical operator record for the native
// domain drain. Meta/Auth evidence keeps the authenticated
// authority.MigrationAdminResult wire format; native has no RPC response, so
// its record carries an explicit type, phase and rollout identity.
type MigrationDrainEvidence struct {
	Format               string                           `json:"format"`
	FormatVersion        uint32                           `json:"format_version"`
	Kind                 string                           `json:"kind"`
	Phase                string                           `json:"phase"`
	MigrationID          string                           `json:"migration_id"`
	AuthorityMigrationID string                           `json:"authority_migration_id"`
	NativeMigrationID    string                           `json:"native_migration_id"`
	Destination          clusterauthority.MigrationEngine `json:"destination"`
	Drained              bool                             `json:"drained"`
	Payload              json.RawMessage                  `json:"payload"`
}

// MigrationFenceEvidence wraps the authenticated Meta/Auth response before it
// is written to the rollout evidence path. The command's stdout remains the
// existing MigrationAdminResult response for CLI compatibility; the wrapper
// gives the coordinator an explicit service kind and fencing phase so Meta and
// Auth evidence cannot be swapped by path or replayed as native evidence.
type MigrationFenceEvidence struct {
	Format               string                                `json:"format"`
	FormatVersion        uint32                                `json:"format_version"`
	Kind                 string                                `json:"kind"`
	Phase                string                                `json:"phase"`
	MigrationID          string                                `json:"migration_id"`
	AuthorityMigrationID string                                `json:"authority_migration_id"`
	NativeMigrationID    string                                `json:"native_migration_id"`
	Destination          clusterauthority.MigrationEngine      `json:"destination"`
	Response             clusterauthority.MigrationAdminResult `json:"response"`
}

// MigrationTargetProof is the canonical, operator-produced target-serving
// assertion. HashiCorp proof v3 also binds the post-start state readback;
// an exit code without this exact proof is insufficient.
type MigrationTargetProof struct {
	HashiCorpActivationIntentSHA256         string                           `json:"hashicorp_activation_intent_sha256,omitempty"`
	HashiCorpInitializationTransitionSHA256 string                           `json:"hashicorp_initialization_transition_sha256,omitempty"`
	HashiCorpServingReleasePlanSHA256       string                           `json:"hashicorp_serving_release_plan_sha256,omitempty"`
	AuthorityService                        string                           `json:"authority_service,omitempty"`
	Format                                  string                           `json:"format"`
	FormatVersion                           uint32                           `json:"format_version"`
	MigrationID                             string                           `json:"migration_id"`
	AuthorityMigrationID                    string                           `json:"authority_migration_id"`
	NativeMigrationID                       string                           `json:"native_migration_id"`
	Destination                             clusterauthority.MigrationEngine `json:"destination"`
	AcceptedWrites                          uint64                           `json:"accepted_writes"`
	TargetIdentity                          string                           `json:"target_identity"`
	TargetStateInventorySHA256              string                           `json:"target_state_inventory_sha256,omitempty"`
	Evidence                                MigrationEvidenceDigests         `json:"evidence"`
}

// MigrationRollbackProof is the canonical assertion required before prepared
// destinations are quarantined. The rollback command owns the target fence;
// an exit code alone cannot prove that it stopped serving or accepted no
// writes.
type MigrationRollbackProof struct {
	AuthorityService           string                           `json:"authority_service,omitempty"`
	Format                     string                           `json:"format"`
	FormatVersion              uint32                           `json:"format_version"`
	MigrationID                string                           `json:"migration_id"`
	AuthorityMigrationID       string                           `json:"authority_migration_id"`
	NativeMigrationID          string                           `json:"native_migration_id"`
	Destination                clusterauthority.MigrationEngine `json:"destination"`
	AcceptedWrites             uint64                           `json:"accepted_writes"`
	TargetServing              bool                             `json:"target_serving"`
	TargetIdentity             string                           `json:"target_identity"`
	TargetStateInventorySHA256 string                           `json:"target_state_inventory_sha256,omitempty"`
	Evidence                   MigrationEvidenceDigests         `json:"evidence"`
}

type migrationRolloutState struct {
	HashiCorpInitializationTransition        *MigrationHashiCorpInitializationTransitionState `json:"hashicorp_initialization_transition,omitempty"`
	AuthorityService                         string                                           `json:"authority_service,omitempty"`
	Format                                   string                                           `json:"format"`
	FormatVersion                            uint32                                           `json:"format_version"`
	MigrationID                              string                                           `json:"migration_id"`
	Phase                                    string                                           `json:"phase"`
	AuthorityMigrationID                     string                                           `json:"authority_migration_id"`
	NativeMigrationID                        string                                           `json:"native_migration_id"`
	HashiCorpTargetID                        string                                           `json:"hashicorp_target_id,omitempty"`
	HashiCorpTargetDigest                    string                                           `json:"hashicorp_target_digest,omitempty"`
	HashiCorpSourceDigest                    string                                           `json:"hashicorp_source_digest,omitempty"`
	HashiCorpSourceCaptureSHA256             string                                           `json:"hashicorp_source_capture_sha256,omitempty"`
	HashiCorpPreStartPlanPath                string                                           `json:"hashicorp_pre_start_plan_path,omitempty"`
	HashiCorpPreStartCheckpointPath          string                                           `json:"hashicorp_pre_start_checkpoint_path,omitempty"`
	HashiCorpPreStartPlanSHA256              string                                           `json:"hashicorp_pre_start_plan_sha256,omitempty"`
	HashiCorpMaterializationCheckpointPath   string                                           `json:"hashicorp_materialization_checkpoint_path,omitempty"`
	HashiCorpMaterializationCheckpointSHA256 string                                           `json:"hashicorp_materialization_checkpoint_sha256,omitempty"`
	HashiCorpTargetTransferStarted           bool                                             `json:"hashicorp_target_transfer_started,omitempty"`
	HashiCorpConversionReceiptRequired       bool                                             `json:"hashicorp_conversion_receipt_required,omitempty"`
	HashiCorpConversionReceiptSHA256         string                                           `json:"hashicorp_conversion_receipt_sha256,omitempty"`
	HashiCorpFirstStartBundleSHA256          string                                           `json:"hashicorp_first_start_bundle_sha256,omitempty"`
	HashiCorpFirstStartSeedSHA256            string                                           `json:"hashicorp_first_start_seed_sha256,omitempty"`
	HashiCorpFirstStartServingHold           bool                                             `json:"hashicorp_first_start_serving_hold,omitempty"`
	HashiCorpFirstStartServingHistory        bool                                             `json:"hashicorp_first_start_serving_history,omitempty"`
	HashiCorpAuthorityDestinationSHA256      string                                           `json:"hashicorp_authority_destination_sha256,omitempty"`
	HashiCorpAuthorityQuarantineSHA256       string                                           `json:"hashicorp_authority_quarantine_sha256,omitempty"`
	HashiCorpTargetRuntimeConfigSHA256       string                                           `json:"hashicorp_target_runtime_config_sha256,omitempty"`
	HashiCorpTargetRuntimeConfigsRequired    bool                                             `json:"hashicorp_target_runtime_configs_required,omitempty"`
	HashiCorpTargetProductionPreflight       bool                                             `json:"hashicorp_target_production_preflight,omitempty"`
	StartAttempted                           bool                                             `json:"start_attempted,omitempty"`
	RollbackOriginPhase                      string                                           `json:"rollback_origin_phase,omitempty"`
	StartedRollbackIntent                    *MigrationStartedRollbackIntent                  `json:"started_rollback_intent,omitempty"`
	Destination                              clusterauthority.MigrationEngine                 `json:"destination"`
	Proof                                    MigrationTargetProof                             `json:"proof,omitempty"`
	ProofSHA256                              string                                           `json:"proof_sha256,omitempty"`
	UpdatedAt                                string                                           `json:"updated_at"`
}

// MigrationRollout coordinates one prepared bundle. It intentionally has no
// process mutex: every Step/Rollback acquires the durable state lock instead.
type MigrationRollout struct {
	cfg MigrationRolloutConfig
}

// MigrationRolloutStatus is the durable state visible to an operator after a
// transition. It contains identity and proof digest metadata, never command
// output or credentials.
type MigrationRolloutStatus struct {
	HashiCorpInitializationTransition        *MigrationHashiCorpInitializationTransitionState `json:"hashicorp_initialization_transition,omitempty"`
	AuthorityService                         string                                           `json:"authority_service,omitempty"`
	MigrationID                              string                                           `json:"migration_id"`
	Phase                                    string                                           `json:"phase"`
	AuthorityMigrationID                     string                                           `json:"authority_migration_id"`
	NativeMigrationID                        string                                           `json:"native_migration_id"`
	HashiCorpTargetID                        string                                           `json:"hashicorp_target_id,omitempty"`
	HashiCorpTargetDigest                    string                                           `json:"hashicorp_target_digest,omitempty"`
	HashiCorpSourceDigest                    string                                           `json:"hashicorp_source_digest,omitempty"`
	HashiCorpSourceCaptureSHA256             string                                           `json:"hashicorp_source_capture_sha256,omitempty"`
	HashiCorpPreStartPlanPath                string                                           `json:"hashicorp_pre_start_plan_path,omitempty"`
	HashiCorpPreStartCheckpointPath          string                                           `json:"hashicorp_pre_start_checkpoint_path,omitempty"`
	HashiCorpPreStartPlanSHA256              string                                           `json:"hashicorp_pre_start_plan_sha256,omitempty"`
	HashiCorpMaterializationCheckpointPath   string                                           `json:"hashicorp_materialization_checkpoint_path,omitempty"`
	HashiCorpMaterializationCheckpointSHA256 string                                           `json:"hashicorp_materialization_checkpoint_sha256,omitempty"`
	HashiCorpTargetTransferStarted           bool                                             `json:"hashicorp_target_transfer_started,omitempty"`
	HashiCorpConversionReceiptRequired       bool                                             `json:"hashicorp_conversion_receipt_required,omitempty"`
	HashiCorpConversionReceiptSHA256         string                                           `json:"hashicorp_conversion_receipt_sha256,omitempty"`
	HashiCorpFirstStartBundleSHA256          string                                           `json:"hashicorp_first_start_bundle_sha256,omitempty"`
	HashiCorpFirstStartSeedSHA256            string                                           `json:"hashicorp_first_start_seed_sha256,omitempty"`
	HashiCorpFirstStartServingHold           bool                                             `json:"hashicorp_first_start_serving_hold,omitempty"`
	HashiCorpFirstStartServingHistory        bool                                             `json:"hashicorp_first_start_serving_history,omitempty"`
	HashiCorpAuthorityDestinationSHA256      string                                           `json:"hashicorp_authority_destination_sha256,omitempty"`
	HashiCorpAuthorityQuarantineSHA256       string                                           `json:"hashicorp_authority_quarantine_sha256,omitempty"`
	HashiCorpTargetRuntimeConfigSHA256       string                                           `json:"hashicorp_target_runtime_config_sha256,omitempty"`
	HashiCorpTargetRuntimeConfigsRequired    bool                                             `json:"hashicorp_target_runtime_configs_required,omitempty"`
	HashiCorpTargetProductionPreflight       bool                                             `json:"hashicorp_target_production_preflight,omitempty"`
	StartAttempted                           bool                                             `json:"start_attempted,omitempty"`
	RollbackOriginPhase                      string                                           `json:"rollback_origin_phase,omitempty"`
	StartedRollbackIntent                    *MigrationStartedRollbackIntent                  `json:"started_rollback_intent,omitempty"`
	Destination                              clusterauthority.MigrationEngine                 `json:"destination"`
	ProofSHA256                              string                                           `json:"proof_sha256,omitempty"`
	UpdatedAt                                string                                           `json:"updated_at"`
}

// NewMigrationRollout validates the operator-owned rollout configuration and
// returns a stateless handle. Existing state is read on each Step, so a new
// process can resume the same migration after a crash.
func NewMigrationRollout(cfg MigrationRolloutConfig) (*MigrationRollout, error) {
	if err := ownMigrationInitializationTransitionConfig(&cfg); err != nil {
		return nil, err
	}
	preStartPlan := strings.TrimSpace(cfg.HashiCorpPreStartPlanPath)
	preStartCheckpoint := strings.TrimSpace(cfg.HashiCorpPreStartCheckpointPath)
	materializationCheckpoint := strings.TrimSpace(cfg.HashiCorpMaterializationCheckpointPath)
	if (preStartPlan == "") != (preStartCheckpoint == "") {
		return nil, fmt.Errorf("%w: HashiCorp pre-start plan and checkpoint must be provided together", ErrMigrationRollout)
	}
	if materializationCheckpoint != "" && preStartPlan == "" {
		return nil, fmt.Errorf("%w: HashiCorp materialization checkpoint requires pre-start plan and checkpoint", ErrMigrationRollout)
	}
	if preStartPlan != "" {
		firstStartConfigured := strings.TrimSpace(cfg.HashiCorpFirstStartRestoreBundlePath) != "" && strings.TrimSpace(cfg.HashiCorpFirstStartSeedInventoryPath) != ""
		if cfg.Destination.Engine != clusterauthority.EngineHashiCorpRaft || strings.TrimSpace(cfg.HashiCorpSourceCapturePath) == "" || !firstStartConfigured || cfg.HashiCorpInitializationTransition == nil || !cfg.HashiCorpFirstStartServingHold || !cfg.HashiCorpFirstStartServingHistory || strings.TrimSpace(cfg.HashiCorpConversionReceiptPath) == "" {
			return nil, fmt.Errorf("%w: HashiCorp pre-start package requires scoped v11 source-capture first-start with serving hold/history and receipt", ErrMigrationRollout)
		}
		for label, path := range map[string]string{"HashiCorp pre-start plan": preStartPlan, "HashiCorp pre-start checkpoint": preStartCheckpoint} {
			absolute, err := filepath.Abs(filepath.Clean(path))
			if err != nil || absolute == "." || absolute == string(filepath.Separator) {
				return nil, fmt.Errorf("%w: invalid %s path", ErrMigrationRollout, label)
			}
			if err := validateMigrationRolloutPath(label, absolute); err != nil {
				return nil, err
			}
			if label == "HashiCorp pre-start plan" {
				cfg.HashiCorpPreStartPlanPath = absolute
			} else {
				cfg.HashiCorpPreStartCheckpointPath = absolute
			}
		}
		if materializationCheckpoint != "" {
			absolute, err := filepath.Abs(filepath.Clean(materializationCheckpoint))
			if err != nil || absolute == "." || absolute == string(filepath.Separator) {
				return nil, fmt.Errorf("%w: invalid HashiCorp materialization checkpoint path", ErrMigrationRollout)
			}
			if err := validateMigrationRolloutPath("HashiCorp materialization checkpoint", absolute); err != nil {
				return nil, err
			}
			cfg.HashiCorpMaterializationCheckpointPath = absolute
		}
	}
	if err := validateMigrationAuthorityEvidencePaths(cfg); err != nil {
		return nil, err
	}
	freshAuthorityRootSet := cfg.Destination.Engine == clusterauthority.EngineHashiCorpRaft &&
		strings.TrimSpace(cfg.HashiCorpFirstStartRestoreBundlePath) != "" &&
		strings.TrimSpace(cfg.HashiCorpFirstStartSeedInventoryPath) != "" &&
		len(cfg.HashiCorpAuthorityDestinationDirectories) != 0 &&
		len(cfg.HashiCorpAuthorityQuarantineDirectories) != 0
	if cfg.HashiCorpFirstStartServingHistory && !cfg.HashiCorpFirstStartServingHold {
		return nil, fmt.Errorf("%w: serving history requires explicit serving hold", ErrMigrationRollout)
	}
	if cfg.HashiCorpFirstStartServingHold && (!freshAuthorityRootSet || cfg.AuthorityService == "" || strings.TrimSpace(cfg.HashiCorpConversionReceiptPath) == "") {
		return nil, fmt.Errorf("%w: serving hold requires a scoped fresh HashiCorp first-start root set and receipt", ErrMigrationRollout)
	}
	if strings.TrimSpace(cfg.HashiCorpSourceCapturePath) != "" {
		if cfg.Destination.Engine != clusterauthority.EngineHashiCorpRaft {
			return nil, fmt.Errorf("%w: HashiCorp source capture requires a HashiCorp destination", ErrMigrationRollout)
		}
		firstStart := strings.TrimSpace(cfg.HashiCorpFirstStartRestoreBundlePath) != "" || strings.TrimSpace(cfg.HashiCorpFirstStartSeedInventoryPath) != ""
		if firstStart {
			if cfg.AuthorityService == "" || cfg.HashiCorpInitializationTransition == nil || !cfg.HashiCorpFirstStartServingHold || !cfg.HashiCorpFirstStartServingHistory || strings.TrimSpace(cfg.HashiCorpConversionReceiptPath) == "" {
				return nil, fmt.Errorf("%w: source capture with first-start requires scoped state8 transition, serving hold/history and conversion receipt", ErrMigrationRollout)
			}
		} else if cfg.AuthorityService != "" {
			return nil, fmt.Errorf("%w: HashiCorp source capture bridge requires the legacy unscoped rollout", ErrMigrationRollout)
		}
	}
	if cfg.StatePath == "" || cfg.AuthoritySourceDirectory == "" || (!freshAuthorityRootSet && cfg.AuthorityDestinationDirectory == "") ||
		cfg.NativeManifestPath == "" || cfg.NativeDestinationDirectory == "" || (!freshAuthorityRootSet && cfg.AuthorityQuarantineDirectory == "") ||
		cfg.NativeQuarantineDirectory == "" ||
		cfg.NativeDrainEvidencePath == "" || cfg.Destination.Engine == "" || cfg.Destination.Version == 0 {
		return nil, fmt.Errorf("%w: rollout paths and destination are required", ErrMigrationRollout)
	}
	evidencePaths := map[string]string{
		"rollout state":         cfg.StatePath,
		"native drain evidence": cfg.NativeDrainEvidencePath,
	}
	if cfg.AuthorityService != "auth" {
		evidencePaths["meta quiesce evidence"] = cfg.MetaQuiesceEvidencePath
	}
	if cfg.AuthorityService != "meta" {
		evidencePaths["Auth quiesce evidence"] = cfg.AuthQuiesceEvidencePath
	}
	if strings.TrimSpace(cfg.HashiCorpConversionReceiptPath) != "" {
		evidencePaths["HashiCorp conversion receipt"] = cfg.HashiCorpConversionReceiptPath
	}
	if strings.TrimSpace(cfg.HashiCorpFirstStartRestoreBundlePath) != "" {
		evidencePaths["HashiCorp first-start restore bundle"] = cfg.HashiCorpFirstStartRestoreBundlePath
	}
	if strings.TrimSpace(cfg.HashiCorpFirstStartSeedInventoryPath) != "" {
		evidencePaths["HashiCorp first-start seed inventory"] = cfg.HashiCorpFirstStartSeedInventoryPath
	}
	if strings.TrimSpace(cfg.HashiCorpSourceCapturePath) != "" {
		evidencePaths["HashiCorp source capture"] = cfg.HashiCorpSourceCapturePath
	}
	if strings.TrimSpace(cfg.HashiCorpPreStartPlanPath) != "" {
		evidencePaths["HashiCorp pre-start plan"] = cfg.HashiCorpPreStartPlanPath
		evidencePaths["HashiCorp pre-start checkpoint"] = cfg.HashiCorpPreStartCheckpointPath
		if strings.TrimSpace(cfg.HashiCorpMaterializationCheckpointPath) != "" {
			evidencePaths["HashiCorp materialization checkpoint"] = cfg.HashiCorpMaterializationCheckpointPath
		}
	}
	if strings.TrimSpace(cfg.HashiCorpStartedRollbackPlanPath) != "" || strings.TrimSpace(cfg.HashiCorpMembershipPlanPath) != "" {
		if strings.TrimSpace(cfg.HashiCorpStartedRollbackPlanPath) == "" || strings.TrimSpace(cfg.HashiCorpMembershipPlanPath) == "" {
			return nil, fmt.Errorf("%w: started rollback plan and live membership plan must be provided together", ErrMigrationRollout)
		}
		evidencePaths["HashiCorp started rollback plan"] = cfg.HashiCorpStartedRollbackPlanPath
		evidencePaths["HashiCorp live membership plan"] = cfg.HashiCorpMembershipPlanPath
	}
	if len(cfg.HashiCorpTargetRuntimeConfigPaths) != 0 {
		for nodeID, path := range cfg.HashiCorpTargetRuntimeConfigPaths {
			evidencePaths["HashiCorp target runtime config "+nodeID] = path
		}
	}
	seenEvidencePaths := make(map[string]string, len(evidencePaths))
	for name, path := range evidencePaths {
		clean := filepath.Clean(path)
		if clean == "." || clean == string(filepath.Separator) {
			return nil, fmt.Errorf("%w: %s path is invalid", ErrMigrationRollout, name)
		}
		clean, err := filepath.Abs(clean)
		if err != nil {
			return nil, fmt.Errorf("%w: resolve %s path: %v", ErrMigrationRollout, name, err)
		}
		if previous, exists := seenEvidencePaths[clean]; exists {
			return nil, fmt.Errorf("%w: %s path aliases %s", ErrMigrationRollout, name, previous)
		}
		seenEvidencePaths[clean] = name
	}
	if !cfg.StartedRollbackRuntime {
		for name, command := range map[string][]string{
			"stop": cfg.StopCommand, "fence": cfg.FenceCommand, "start": cfg.StartCommand,
			"confirm": cfg.ConfirmCommand, "rollback": cfg.RollbackCommand,
		} {
			if err := validateMigrationRolloutCommand(name, command); err != nil {
				return nil, err
			}
		}
	}
	if cfg.OperationTimeout == 0 {
		cfg.OperationTimeout = 5 * time.Minute
	}
	if cfg.OperationTimeout <= 0 {
		return nil, fmt.Errorf("%w: operation timeout must be positive", ErrMigrationRollout)
	}
	if strings.TrimSpace(cfg.HashiCorpFirstStartRestoreBundlePath) != "" || strings.TrimSpace(cfg.HashiCorpFirstStartSeedInventoryPath) != "" {
		paths := map[string]string{
			"HashiCorp target manifest":            cfg.HashiCorpTargetManifestPath,
			"HashiCorp target inventory":           cfg.HashiCorpTargetInventoryPath,
			"HashiCorp conversion receipt":         cfg.HashiCorpConversionReceiptPath,
			"HashiCorp first-start bundle":         cfg.HashiCorpFirstStartRestoreBundlePath,
			"HashiCorp first-start seed":           cfg.HashiCorpFirstStartSeedInventoryPath,
			"HashiCorp source capture":             cfg.HashiCorpSourceCapturePath,
			"HashiCorp pre-start plan":             cfg.HashiCorpPreStartPlanPath,
			"HashiCorp pre-start checkpoint":       cfg.HashiCorpPreStartCheckpointPath,
			"HashiCorp materialization checkpoint": cfg.HashiCorpMaterializationCheckpointPath,
		}
		seen := make(map[string]string, len(paths))
		for name, path := range paths {
			if strings.TrimSpace(path) == "" {
				continue
			}
			absolute, err := filepath.Abs(filepath.Clean(path))
			if err != nil {
				return nil, fmt.Errorf("%w: resolve %s path: %v", ErrMigrationRollout, name, err)
			}
			if previous, exists := seen[absolute]; exists {
				return nil, fmt.Errorf("%w: %s path aliases %s", ErrMigrationRollout, name, previous)
			}
			seen[absolute] = name
		}
	}
	if cfg.Destination.Engine == clusterauthority.EngineHashiCorpRaft {
		if cfg.HashiCorpTargetManifestPath == "" || cfg.HashiCorpTargetInventoryPath == "" || len(cfg.HashiCorpTargetStateDirectories) == 0 {
			return nil, fmt.Errorf("%w: HashiCorp rollout requires target manifest, inventory and state directories", ErrMigrationRollout)
		}
		firstStartBundle := strings.TrimSpace(cfg.HashiCorpFirstStartRestoreBundlePath) != ""
		firstStartSeed := strings.TrimSpace(cfg.HashiCorpFirstStartSeedInventoryPath) != ""
		if firstStartBundle != firstStartSeed {
			return nil, fmt.Errorf("%w: HashiCorp first-start bundle and seed inventory must be provided together", ErrMigrationRollout)
		}
		if firstStartBundle && strings.TrimSpace(cfg.HashiCorpConversionReceiptPath) == "" {
			return nil, fmt.Errorf("%w: HashiCorp first-start restore requires a conversion receipt", ErrMigrationRollout)
		}
		if firstStartBundle && (cfg.HashiCorpTargetSourceInventoryPath != "" || len(cfg.HashiCorpTargetSourceStateDirectories) != 0) {
			return nil, fmt.Errorf("%w: HashiCorp first-start restore cannot combine target transfer with a fresh seed", ErrMigrationRollout)
		}
		if cfg.HashiCorpTargetQuarantineDirectory == "" {
			return nil, fmt.Errorf("%w: HashiCorp rollout requires target quarantine directory", ErrMigrationRollout)
		}
		if cfg.HashiCorpTargetRollbackInventoryPath == "" {
			cfg.HashiCorpTargetRollbackInventoryPath = cfg.HashiCorpTargetInventoryPath + ".rollback"
		}
		hasSourceInventory := cfg.HashiCorpTargetSourceInventoryPath != ""
		hasSourceDirectories := len(cfg.HashiCorpTargetSourceStateDirectories) != 0
		if hasSourceInventory != hasSourceDirectories {
			return nil, fmt.Errorf("%w: HashiCorp target source inventory and directories must be provided together", ErrMigrationRollout)
		}
		if len(cfg.HashiCorpAuthorityDestinationDirectories) != 0 && strings.TrimSpace(cfg.HashiCorpConversionReceiptPath) == "" {
			return nil, fmt.Errorf("%w: HashiCorp Authority destination directories require a conversion receipt", ErrMigrationRollout)
		}
		if len(cfg.HashiCorpAuthorityQuarantineDirectories) != 0 && len(cfg.HashiCorpAuthorityDestinationDirectories) == 0 {
			return nil, fmt.Errorf("%w: HashiCorp Authority quarantine directories require destination directories", ErrMigrationRollout)
		}
		if len(cfg.HashiCorpAuthorityDestinationDirectories) != len(cfg.HashiCorpAuthorityQuarantineDirectories) {
			return nil, fmt.Errorf("%w: HashiCorp Authority destination and quarantine directory maps must have equal size", ErrMigrationRollout)
		}
		if len(cfg.HashiCorpTargetRuntimeConfigPaths) != 0 || cfg.HashiCorpTargetRuntimeConfigsRequired || cfg.HashiCorpTargetProductionPreflight {
			if cfg.AuthorityService != "meta" && cfg.AuthorityService != "auth" {
				return nil, fmt.Errorf("%w: HashiCorp target runtime configs require a meta or auth Authority service", ErrMigrationRollout)
			}
			if len(cfg.HashiCorpAuthorityDestinationDirectories) == 0 {
				return nil, fmt.Errorf("%w: HashiCorp target runtime configs require the exact Authority destination directories", ErrMigrationRollout)
			}
			if len(cfg.HashiCorpTargetRuntimeConfigPaths) == 0 {
				return nil, fmt.Errorf("%w: HashiCorp target runtime configs are required", ErrMigrationRollout)
			}
			if cfg.HashiCorpTargetProductionPreflight && !cfg.HashiCorpTargetRuntimeConfigsRequired {
				return nil, fmt.Errorf("%w: target production preflight requires required target runtime configs", ErrMigrationRollout)
			}
		}
	} else if strings.TrimSpace(cfg.HashiCorpConversionReceiptPath) != "" || strings.TrimSpace(cfg.HashiCorpFirstStartRestoreBundlePath) != "" || strings.TrimSpace(cfg.HashiCorpFirstStartSeedInventoryPath) != "" || len(cfg.HashiCorpAuthorityDestinationDirectories) != 0 || len(cfg.HashiCorpAuthorityQuarantineDirectories) != 0 || len(cfg.HashiCorpTargetRuntimeConfigPaths) != 0 || cfg.HashiCorpTargetRuntimeConfigsRequired || cfg.HashiCorpTargetProductionPreflight {
		return nil, fmt.Errorf("%w: HashiCorp conversion evidence requires a HashiCorp destination", ErrMigrationRollout)
	}
	if err := validateMigrationRolloutManagedPaths(cfg); err != nil {
		return nil, err
	}
	if len(cfg.HashiCorpAuthorityDestinationDirectories) != 0 || len(cfg.HashiCorpAuthorityQuarantineDirectories) != 0 || strings.TrimSpace(cfg.HashiCorpConversionReceiptPath) != "" {
		if err := validateHashiCorpAuthorityDestinationPaths(cfg.HashiCorpAuthorityDestinationDirectories); err != nil {
			return nil, err
		}
		if err := validateHashiCorpAuthorityDestinationPaths(cfg.HashiCorpAuthorityQuarantineDirectories); err != nil {
			return nil, err
		}
	}
	if cfg.HashiCorpInitializationTransition != nil {
		if _, _, _, _, err := loadMigrationInitializationTransitionSource(context.Background(), cfg); err != nil {
			return nil, err
		}
	}
	if err := utils.MkdirAll(filepath.Dir(cfg.StatePath), 0700); err != nil {
		return nil, err
	}
	return &MigrationRollout{cfg: cfg}, nil
}

// Status reads the durable state under the same process-shared lock used by
// Step and Rollback. A missing state returns exists=false and no error.
func (r *MigrationRollout) Status() (MigrationRolloutStatus, bool, error) {
	if err := r.validateManagedPaths(); err != nil {
		return MigrationRolloutStatus{}, false, err
	}
	release, err := utils.LockState(r.cfg.StatePath)
	if err != nil {
		return MigrationRolloutStatus{}, false, err
	}
	defer release()
	state, exists, err := readMigrationRolloutState(r.cfg.StatePath)
	if err != nil || !exists {
		return MigrationRolloutStatus{}, exists, err
	}
	if err := r.validateStateConfig(state); err != nil {
		return MigrationRolloutStatus{}, false, err
	}
	if err := r.validateInitializationTransitionStatus(context.Background(), state); err != nil {
		return MigrationRolloutStatus{}, false, err
	}
	return migrationRolloutStatusFromState(state), true, nil
}

// validateSourceQuorumPreflight is the last read-only boundary before the
// rollout creates or advances durable intent toward the first StopCommand. The
// callback owns the live RPC read and must bind the observed cluster identity
// to the prepared migration manifest; the coordinator rejects a production
// rollout that omitted it. Once the source has been stopped, resume paths do
// not require a live callback because the fencing evidence remains the
// authority for recovery.
func (r *MigrationRollout) validateSourceQuorumPreflight(ctx context.Context, authorityManifest clusterauthority.AuthorityMigrationManifest) error {
	if r.cfg.SourceQuorumPreflight == nil {
		if r.cfg.HashiCorpTargetProductionPreflight {
			return fmt.Errorf("%w: production source quorum preflight is not configured", ErrMigrationRollout)
		}
		return nil
	}
	if err := r.cfg.SourceQuorumPreflight(ctx, authorityManifest); err != nil {
		return fmt.Errorf("%w: source Authority quorum preflight: %v", ErrMigrationRollout, err)
	}
	return nil
}

// Step performs one durable rollout transition. A false result means the
// next phase remains to be performed; true means serving or terminal rollback.
// A rollback_in_progress state is resumed through the same idempotent proof
// and quarantine sequence after a process crash.
func (r *MigrationRollout) Step(ctx context.Context) (bool, error) {
	if err := r.validateManagedPaths(); err != nil {
		return false, err
	}
	release, err := utils.LockState(r.cfg.StatePath)
	if err != nil {
		return false, err
	}
	defer release()
	state, exists, err := readMigrationRolloutState(r.cfg.StatePath)
	if err != nil {
		return false, err
	}
	if !exists {
		if err := r.rejectPreexistingInitializationTransition(); err != nil {
			return false, err
		}
		bundle, err := r.validateBundle()
		if err != nil {
			return false, err
		}
		if err := r.validateHashiCorpTargetSourceState(bundle.Authority); err != nil {
			return false, err
		}
		if err := r.validateHashiCorpSourceMembership(bundle.Authority); err != nil {
			return false, err
		}
		sourceCaptureDigest, sourceCapture, err := r.validateHashiCorpSourceCapture(bundle.Authority, bundle.Native.MigrationID)
		if err != nil {
			return false, err
		}
		if err := r.validateHashiCorpTargetRuntimePreflightForAuthority(bundle.Authority); err != nil {
			return false, err
		}
		if err := r.validateSourceQuorumPreflight(ctx, bundle.Authority); err != nil {
			return false, err
		}
		var migrationIDBytes [16]byte
		if _, err := rand.Read(migrationIDBytes[:]); err != nil {
			return false, err
		}
		migrationID := hex.EncodeToString(migrationIDBytes[:])
		if sourceFenceID, fenceErr := r.hashiCorpSourceFenceID(bundle.Authority); fenceErr != nil {
			return false, fenceErr
		} else if sourceFenceID != "" {
			// A legacy weighted source without a conversion receipt already
			// owns a pre-bound fence ID in its authenticated membership sidecar.
			// Reuse it so evidence, durable fence and the rollout state share one
			// identity before the first external command.
			migrationID = sourceFenceID
		}
		var preStartPlanSHA string
		var materializationCheckpointSHA string
		if strings.TrimSpace(r.cfg.HashiCorpPreStartPlanPath) != "" {
			_, preStartPlanSHA, err = r.loadHashiCorpPreStartPlanBinding(bundle.Authority)
			if err != nil {
				return false, err
			}
			if strings.TrimSpace(r.cfg.HashiCorpMaterializationCheckpointPath) != "" {
				materializationCheckpointSHA, err = r.loadHashiCorpMaterializationBinding(bundle.Authority)
				if err != nil {
					return false, err
				}
			}
		}
		state = migrationRolloutState{
			Format: migrationRolloutFormat, FormatVersion: migrationRolloutVersion,
			MigrationID: migrationID, Phase: migrationRolloutPhaseReady,
			AuthorityMigrationID: bundle.Authority.MigrationID, NativeMigrationID: bundle.Native.MigrationID,
			Destination: r.cfg.Destination,
		}
		if preStartPlanSHA != "" {
			state.HashiCorpPreStartPlanPath = r.cfg.HashiCorpPreStartPlanPath
			state.HashiCorpPreStartCheckpointPath = r.cfg.HashiCorpPreStartCheckpointPath
			state.HashiCorpPreStartPlanSHA256 = preStartPlanSHA
			if materializationCheckpointSHA != "" {
				state.HashiCorpMaterializationCheckpointPath = r.cfg.HashiCorpMaterializationCheckpointPath
				state.HashiCorpMaterializationCheckpointSHA256 = materializationCheckpointSHA
			}
		}
		if sourceCaptureDigest != "" {
			state.FormatVersion = migrationRolloutSourceCaptureVersion
			state.HashiCorpSourceCaptureSHA256 = sourceCaptureDigest
		}
		if r.cfg.AuthorityService != "" {
			state.FormatVersion = migrationRolloutScopedVersion
			state.AuthorityService = r.cfg.AuthorityService
		}
		if r.cfg.HashiCorpFirstStartServingHold {
			state.FormatVersion = migrationRolloutServingHoldVersion
			state.HashiCorpFirstStartServingHold = true
		}
		if r.cfg.HashiCorpFirstStartServingHistory {
			state.FormatVersion = migrationRolloutServingHistoryVersion
			state.HashiCorpFirstStartServingHistory = true
		}
		var targetForReceipt clusterauthority.HashiCorpTargetManifest
		if bundle.HashiCorp != nil {
			state.HashiCorpTargetID = bundle.HashiCorp.Manifest.MigrationID
			state.HashiCorpTargetDigest = bundle.HashiCorp.Manifest.TargetDigest
			targetForReceipt = bundle.HashiCorp.Manifest
		} else if r.hashiCorpTargetTransferConfigured() {
			target, targetErr := r.loadHashiCorpTargetManifest(bundle.Authority)
			if targetErr != nil {
				return false, targetErr
			}
			sourceDigest, digestErr := r.hashiCorpTargetSourceDigest(target)
			if digestErr != nil {
				return false, digestErr
			}
			state.HashiCorpTargetID = target.MigrationID
			state.HashiCorpTargetDigest = target.TargetDigest
			state.HashiCorpSourceDigest = sourceDigest
			targetForReceipt = target
		} else if r.hashiCorpFirstStartConfigured() {
			target, targetErr := r.validateHashiCorpFirstStartPreflight(bundle.Authority)
			if targetErr != nil {
				return false, targetErr
			}
			state.HashiCorpTargetID = target.MigrationID
			state.HashiCorpTargetDigest = target.TargetDigest
			targetForReceipt = target
		}
		if r.hashiCorpConversionReceiptConfigured() {
			if targetForReceipt.MigrationID == "" {
				return false, fmt.Errorf("%w: HashiCorp conversion receipt requires a target manifest", ErrMigrationRollout)
			}
			if err := r.validateHashiCorpAuthorityDestinationManifests(bundle.Authority, targetForReceipt); err != nil {
				return false, err
			}
			digest, fenceID, bindErr := r.bindHashiCorpConversionReceipt(bundle.Authority, targetForReceipt, bundle.Native.MigrationID)
			if bindErr != nil {
				return false, bindErr
			}
			if sourceCaptureDigest != "" {
				if err := r.validateHashiCorpSourceCaptureReceiptBinding(bundle.Authority, bundle.Native.MigrationID, sourceCapture); err != nil {
					return false, err
				}
				state.FormatVersion = migrationRolloutSourceCaptureReceiptVersion
			}
			state.MigrationID = fenceID
			state.HashiCorpConversionReceiptRequired = true
			state.HashiCorpConversionReceiptSHA256 = digest
			destinationDigest, destinationErr := hashicorpAuthorityDestinationDirectoriesDigest(r.cfg.HashiCorpAuthorityDestinationDirectories)
			if destinationErr != nil {
				return false, destinationErr
			}
			state.HashiCorpAuthorityDestinationSHA256 = destinationDigest
			quarantineDigest, quarantineErr := hashicorpAuthorityDestinationDirectoriesDigest(r.cfg.HashiCorpAuthorityQuarantineDirectories)
			if quarantineErr != nil {
				return false, quarantineErr
			}
			state.HashiCorpAuthorityQuarantineSHA256 = quarantineDigest
		}
		if r.hashiCorpFirstStartConfigured() {
			bundleDigest, seedDigest, digestErr := r.hashicorpFirstStartEvidenceDigests(bundle.Authority, targetForReceipt)
			if digestErr != nil {
				return false, digestErr
			}
			state.HashiCorpFirstStartBundleSHA256 = bundleDigest
			state.HashiCorpFirstStartSeedSHA256 = seedDigest
		}
		if r.cfg.HashiCorpInitializationTransition != nil {
			if _, _, _, _, err := loadMigrationInitializationTransitionSource(ctx, r.cfg); err != nil {
				return false, err
			}
			digest, err := migrationInitializationTransitionConfigDigest(r.cfg)
			if err != nil {
				return false, err
			}
			transitionVersion := migrationRolloutInitializationTransitionVersion
			digestVersion := migrationInitializationTransitionConfigDigestVersion
			if strings.TrimSpace(r.cfg.HashiCorpSourceCapturePath) != "" {
				transitionVersion = migrationRolloutSourceCaptureFirstStartVersion
				digestVersion = migrationInitializationTransitionConfigDigestVersionWithSourceCapture
			}
			if strings.TrimSpace(r.cfg.HashiCorpPreStartPlanPath) != "" {
				digestVersion = migrationInitializationTransitionConfigDigestVersionWithPreStart
			}
			if strings.TrimSpace(r.cfg.HashiCorpMaterializationCheckpointPath) != "" {
				digestVersion = migrationInitializationTransitionConfigDigestVersionWithMaterialization
			}
			state.FormatVersion = transitionVersion
			state.HashiCorpInitializationTransition = &MigrationHashiCorpInitializationTransitionState{ConfigDigestVersion: digestVersion, ConfigSHA256: digest}
		}
		if err := r.bindHashiCorpTargetRuntimeState(&state); err != nil {
			return false, err
		}
		if err := writeMigrationRolloutState(r.cfg.StatePath, state); err != nil {
			return false, err
		}
		return false, nil
	}
	if err := r.validateStateConfig(state); err != nil {
		return false, err
	}
	if err := r.bindHashiCorpTargetRuntimeState(&state); err != nil {
		return false, err
	}
	if state.HashiCorpConversionReceiptRequired && state.Phase != migrationRolloutPhaseServe && state.Phase != migrationRolloutPhaseClosed {
		if err := r.validateExistingReceiptRolloutID(state); err != nil {
			return false, err
		}
	}
	switch state.Phase {
	case migrationRolloutPhaseReady:
		bundle, err := r.validateBundleForState(state)
		if err != nil {
			return false, err
		}
		if err := r.validateExternalCommandPreflight(bundle.Authority); err != nil {
			return false, err
		}
		if err := r.validateSourceQuorumPreflight(ctx, bundle.Authority); err != nil {
			return false, err
		}
		if state.HashiCorpConversionReceiptRequired {
			target, targetErr := r.loadHashiCorpTargetManifest(bundle.Authority)
			if targetErr != nil {
				return false, targetErr
			}
			if err := r.validateHashiCorpAuthorityDestinationManifests(bundle.Authority, target); err != nil {
				return false, err
			}
		}
		state.Phase = migrationRolloutPhaseStop
		if err := writeMigrationRolloutState(r.cfg.StatePath, state); err != nil {
			return false, err
		}
		if err := r.runCommand(ctx, state, r.cfg.StopCommand); err != nil {
			return false, err
		}
		state.Phase = migrationRolloutPhaseFence
		return false, writeMigrationRolloutState(r.cfg.StatePath, state)
	case migrationRolloutPhaseStop:
		// A crash after the stop command returned but before the next intent
		// was persisted leaves this phase. Stop commands are required to be
		// idempotent for the rollout ID, so retrying is the only safe way to
		// establish the fence phase instead of treating the durable intent as
		// an unknown state.
		bundle, err := r.validateBundleForState(state)
		if err != nil {
			return false, err
		}
		if err := r.validateExternalCommandPreflight(bundle.Authority); err != nil {
			return false, err
		}
		if err := r.runCommand(ctx, state, r.cfg.StopCommand); err != nil {
			return false, err
		}
		state.Phase = migrationRolloutPhaseFence
		return false, writeMigrationRolloutState(r.cfg.StatePath, state)
	case migrationRolloutPhaseFence:
		// A crash after stop returned but before the fence command returned leaves
		// this durable phase. Revalidate the prepared source before repeating an
		// external fence so a changed HashiCorp source cannot be fenced under a
		// stale rollout identity.
		bundle, err := r.validateBundleForState(state)
		if err != nil {
			return false, err
		}
		if err := r.validateExternalCommandPreflight(bundle.Authority); err != nil {
			return false, err
		}
		state.Phase = migrationRolloutPhaseFence
		if err := writeMigrationRolloutState(r.cfg.StatePath, state); err != nil {
			return false, err
		}
		if err := r.runCommand(ctx, state, r.cfg.FenceCommand); err != nil {
			return false, err
		}
		if err := r.validateFenceEvidence(state, bundle.Authority.Source); err != nil {
			return false, err
		}
		if sourceRequiresDurableFence(bundle.Authority.Source.Engine) {
			if err := r.validateCurrentSourceFence(state, bundle.Authority.Source); err != nil {
				return false, err
			}
		}
		state.Phase = migrationRolloutPhaseStart
		return false, writeMigrationRolloutState(r.cfg.StatePath, state)
	case migrationRolloutPhaseStart:
		bundle, err := r.validateBundleForState(state)
		if err != nil {
			return false, err
		}
		if err := r.validateHashiCorpSourceMembership(bundle.Authority); err != nil {
			return false, err
		}
		// The starting intent is durable and may be resumed after a crash.
		// Recheck the source-cut-bound Meta/Auth fence evidence before any
		// transfer or target start so tampering after the fence phase cannot
		// turn a resumed rollout into an unfenced start.
		if err := r.validateFenceEvidence(state, bundle.Authority.Source); err != nil {
			return false, err
		}
		if sourceRequiresDurableFence(bundle.Authority.Source.Engine) {
			if err := r.validateCurrentSourceFence(state, bundle.Authority.Source); err != nil {
				return false, err
			}
		}
		if state.StartAttempted {
			// The durable marker is written immediately before StartCommand. A
			// crash or ambiguous command result must never cause a second start;
			// move to confirmation so the operator proof or rollback path decides
			// whether the target is actually serving.
			state.Phase = migrationRolloutPhaseTarget
			return false, writeMigrationRolloutState(r.cfg.StatePath, state)
		}
		state.Phase = migrationRolloutPhaseStart
		if err := writeMigrationRolloutState(r.cfg.StatePath, state); err != nil {
			return false, err
		}
		if r.hashiCorpTargetTransferConfigured() {
			// Bind the transfer attempt before any destination materialization. A
			// later all-missing target cannot be mistaken for a pre-transfer
			// no-op after this durable intent is written.
			state.HashiCorpTargetTransferStarted = true
			if err := writeMigrationRolloutState(r.cfg.StatePath, state); err != nil {
				return false, err
			}
		}
		if err := r.transferHashiCorpTargetState(); err != nil {
			return false, err
		}
		if err := r.materializeHashiCorpTargetManifest(state); err != nil {
			return false, err
		}
		if r.hashiCorpFirstStartConfigured() {
			if _, err := r.validateHashiCorpFirstStartPreflight(bundle.Authority); err != nil {
				return false, err
			}
		}
		if r.hashiCorpTargetTransferConfigured() {
			if _, err := r.validateBundleForStateWithTarget(state); err != nil {
				return false, err
			}
		}
		if state.HashiCorpPreStartPlanPath != "" {
			planSHA, inspectErr := r.inspectHashiCorpPreStartPackage(bundle.Authority)
			if inspectErr != nil {
				return false, inspectErr
			}
			if planSHA != state.HashiCorpPreStartPlanSHA256 {
				return false, fmt.Errorf("%w: HashiCorp pre-start plan changed before Start", ErrMigrationRolloutProof)
			}
		}
		if state.HashiCorpMaterializationCheckpointPath != "" {
			markerSHA, inspectErr := r.inspectHashiCorpMaterializationPackage(bundle.Authority)
			if inspectErr != nil {
				return false, inspectErr
			}
			if markerSHA != state.HashiCorpMaterializationCheckpointSHA256 {
				return false, fmt.Errorf("%w: HashiCorp materialization checkpoint changed before Start", ErrMigrationRolloutProof)
			}
		}
		if err := r.validateHashiCorpTargetRuntimePreflightForAuthority(bundle.Authority); err != nil {
			return false, err
		}
		state.StartAttempted = true
		if err := writeMigrationRolloutState(r.cfg.StatePath, state); err != nil {
			return false, err
		}
		if err := r.runCommand(ctx, state, r.cfg.StartCommand); err != nil {
			return false, err
		}
		state.Phase = migrationRolloutPhaseTarget
		return false, writeMigrationRolloutState(r.cfg.StatePath, state)
	case migrationRolloutPhaseReleasePending:
		return r.stepHashiCorpInitializationTransition(ctx, &state, defaultMigrationInitializationTransitionIO())
	case migrationRolloutPhaseTarget:
		// The source fence must remain durable until target confirmation has
		// produced its proof.  Fence evidence files are immutable operator
		// outputs, so a source-side clear after StartAttempted cannot be
		// detected from those files alone.  Re-read the consensus-owned fence
		// before either the legacy Confirm command or the state8 transition
		// consumer; PhaseServe is the first durable point where this check is no
		// needed because the target proof has already been committed.
		bundle, err := r.validateBundleWithoutTargetForState(state)
		if err != nil {
			return false, err
		}
		if sourceRequiresDurableFence(bundle.Authority.Source.Engine) {
			if err := r.validateCurrentSourceFence(state, bundle.Authority.Source); err != nil {
				return false, err
			}
		}
		if err := r.validateHashiCorpMaterializationBeforeTargetReadback(state, bundle.Authority); err != nil {
			return false, err
		}
		if state.HashiCorpInitializationTransition != nil {
			return r.stepHashiCorpInitializationTransition(ctx, &state, defaultMigrationInitializationTransitionIO())
		}
		proofRaw, readbackDigest, err := r.runProofCommand(ctx, state)
		if err != nil {
			return false, err
		}
		if err := r.validateHashiCorpMaterializationBeforeTargetReadback(state, bundle.Authority); err != nil {
			return false, err
		}
		proof, err := decodeMigrationTargetProof(proofRaw)
		if err != nil {
			return false, err
		}
		if err := validateMigrationTargetProof(proof, state); err != nil {
			return false, err
		}
		if state.Destination.Engine == clusterauthority.EngineHashiCorpRaft && proof.TargetStateInventorySHA256 != readbackDigest {
			return false, fmt.Errorf("%w: target state readback digest does not match the coordinator observation", ErrMigrationRolloutProof)
		}
		if state.Destination.Engine == clusterauthority.EngineHashiCorpRaft {
			if r.hashiCorpFirstStartConfigured() {
				// Finalize publishes conversion evidence and releases activation.
				// Reject an invalid operator proof before either side effect;
				// retain the later recheck before persisting serving state.
				if err := r.validateEvidenceFiles(state, migrationRolloutPhaseTarget, bundle.Authority.Source, proof.Evidence); err != nil {
					return false, err
				}
				if err := r.finalizeHashiCorpFirstStart(ctx, state, bundle.Authority, readbackDigest); err != nil {
					return false, err
				}
			} else if err := r.validateHashiCorpTargetReadback(state, readbackDigest); err != nil {
				return false, err
			}
		}
		if err := r.validateEvidenceFiles(state, migrationRolloutPhaseTarget, bundle.Authority.Source, proof.Evidence); err != nil {
			return false, err
		}
		if state.HashiCorpFirstStartServingHold {
			return false, fmt.Errorf("%w: first-start service remains held until a versioned authorized-transition proof is verified", ErrMigrationRolloutProof)
		}
		sum := sha256.Sum256(proofRaw)
		state.Proof, state.ProofSHA256 = proof, hex.EncodeToString(sum[:])
		state.Phase = migrationRolloutPhaseServe
		if err := writeMigrationRolloutState(r.cfg.StatePath, state); err != nil {
			return false, err
		}
		return true, nil
	case migrationRolloutPhaseServe:
		if state.HashiCorpInitializationTransition != nil {
			return r.stepHashiCorpInitializationTransition(ctx, &state, defaultMigrationInitializationTransitionIO())
		}
		return true, nil
	case migrationRolloutPhaseRoll:
		if state.StartedRollbackIntent != nil {
			return false, fmt.Errorf("%w: started rollback executor is not connected", ErrMigrationRolloutState)
		}
		// A crash can leave rollback_in_progress after the rollback proof or
		// either quarantine rename. Resume the durable intent instead of
		// treating it as terminal; each quarantine step is independently
		// idempotent and the phase is closed only after both are complete.
		if err := r.finishRollback(ctx, &state); err != nil {
			return false, err
		}
		return true, nil
	case migrationRolloutPhaseClosed:
		return true, nil
	default:
		return false, fmt.Errorf("%w: unknown phase %q", ErrMigrationRolloutState, state.Phase)
	}
}

// RunStartedRollback validates the durable rollback hand-off under the state
// lock, then releases that lock before invoking the caller-owned executor.
// StartedRollbackExecutor snapshots and advances the same state file, so
// invoking it from inside Step's lock would deadlock. The executor rechecks
// the state after this short admission check; a changed intent or phase fails
// closed there.
func (r *MigrationRollout) RunStartedRollback(ctx context.Context, executor *StartedRollbackExecutor) error {
	if err := r.validateManagedPaths(); err != nil {
		return err
	}
	if executor == nil {
		return fmt.Errorf("%w: started rollback executor is nil", ErrMigrationRolloutState)
	}
	if executor.Rollout != r {
		return fmt.Errorf("%w: started rollback executor is bound to another rollout", ErrMigrationRolloutState)
	}
	release, err := utils.LockState(r.cfg.StatePath)
	if err != nil {
		return err
	}
	state, exists, err := readMigrationRolloutState(r.cfg.StatePath)
	if err != nil {
		release()
		return err
	}
	if !exists {
		release()
		return fmt.Errorf("%w: rollout state is missing", ErrMigrationRolloutState)
	}
	if err := r.validateStateConfig(state); err != nil {
		release()
		return err
	}
	if state.Phase != migrationRolloutPhaseRoll || state.StartedRollbackIntent == nil {
		release()
		return fmt.Errorf("%w: durable started rollback is not pending", ErrMigrationRolloutState)
	}
	release()
	return executor.Run(ctx)
}

// validateExistingReceiptRolloutID is deliberately a Step-only gate. An old
// state may still be inspected or rolled back, but no external lifecycle
// command may run under a rollout ID different from the durable source fence
// that its conversion receipt names.
func (r *MigrationRollout) validateExistingReceiptRolloutID(state migrationRolloutState) error {
	authorityManifest, err := clusterauthority.ValidateAuthorityMigrationSource(r.cfg.AuthoritySourceDirectory, r.cfg.Destination.Engine)
	if err != nil {
		return fmt.Errorf("%w: validate source manifest for receipt fence binding: %v", ErrMigrationRolloutState, err)
	}
	target, err := r.loadHashiCorpTargetManifest(authorityManifest)
	if err != nil {
		return fmt.Errorf("%w: load target for receipt fence binding: %v", ErrMigrationRolloutState, err)
	}
	native, err := readNativeMigrationManifest(r.cfg.NativeManifestPath)
	if err != nil {
		return fmt.Errorf("%w: load native manifest for receipt fence binding: %v", ErrMigrationRolloutState, err)
	}
	_, fenceID, err := r.bindHashiCorpConversionReceipt(authorityManifest, target, native.MigrationID)
	if err != nil {
		return fmt.Errorf("%w: validate receipt source fence before external action: %v", ErrMigrationRolloutState, err)
	}
	if state.MigrationID != fenceID {
		return fmt.Errorf("%w: rollout ID %q differs from durable source fence ID %q", ErrMigrationRolloutState, state.MigrationID, fenceID)
	}
	return nil
}

// validateCurrentSourceFence rereads the source Authority's durable fence at
// the last pre-start boundary. Fence evidence files are operator outputs and
// can remain unchanged after an operator clears the source fence; accepting
// those stale bytes would allow an old writer to resume while the target is
// being started.
func (r *MigrationRollout) validateCurrentSourceFence(state migrationRolloutState, expectedSource clusterauthority.MigrationCut) error {
	fence, err := clusterauthority.ReadMigrationFence(r.cfg.AuthoritySourceDirectory, state.MigrationID)
	if err != nil {
		return fmt.Errorf("%w: read current source fence: %v", ErrMigrationRolloutProof, err)
	}
	if fence.AuthorityMigrationID != state.AuthorityMigrationID || fence.NativeMigrationID != state.NativeMigrationID || fence.Destination != state.Destination || fence.Source != expectedSource {
		return fmt.Errorf("%w: current source fence is not bound to rollout cut", ErrMigrationRolloutProof)
	}
	return nil
}

// sourceRequiresDurableFence identifies source engines whose migration fence
// is persisted by the consensus control path and must be reread before start.
func sourceRequiresDurableFence(engine clusterauthority.EngineID) bool {
	return engine == clusterauthority.EngineWeightedRaft || engine == clusterauthority.EngineHashiCorpRaft
}

// Rollback stops a not-yet-serving target through the operator command and
// quarantines each prepared destination independently. If one quarantine step
// fails, the persisted phase is retried; no cross-directory atomicity is
// claimed. A serving target is never rolled back by this API.
func (r *MigrationRollout) Rollback(ctx context.Context) error {
	if err := r.validateManagedPaths(); err != nil {
		return err
	}
	release, err := utils.LockState(r.cfg.StatePath)
	if err != nil {
		return err
	}
	defer release()
	state, exists, err := readMigrationRolloutState(r.cfg.StatePath)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("%w: rollout state is missing", ErrMigrationRolloutState)
	}
	if err := r.validateStateConfig(state); err != nil {
		return err
	}
	if state.StartedRollbackIntent != nil {
		return fmt.Errorf("%w: started rollback requires its fenced executor", ErrMigrationRolloutState)
	}
	if state.Phase == migrationRolloutPhaseServe {
		return fmt.Errorf("%w: serving target cannot use offline rollback", ErrMigrationRollout)
	}
	if err := r.validateServingHeldRollback(state); err != nil {
		return err
	}
	if state.Phase == migrationRolloutPhaseClosed {
		return nil
	}
	if state.Phase != migrationRolloutPhaseRoll {
		state.RollbackOriginPhase = state.Phase
	}
	state.Phase = migrationRolloutPhaseRoll
	if err := writeMigrationRolloutState(r.cfg.StatePath, state); err != nil {
		return err
	}
	return r.finishRollback(ctx, &state)
}

// validateServingHeldRollback keeps the staged serving protocol out of the
// legacy offline zero-write rollback lane. An authorization is an irreversible
// operator grant; a pending phase does not prove that the target never served.
func (r *MigrationRollout) validateServingHeldRollback(state migrationRolloutState) error {
	if state.HashiCorpInitializationTransition != nil {
		if state.StartAttempted || state.Phase == migrationRolloutPhaseReleasePending || state.Phase == migrationRolloutPhaseServe {
			return fmt.Errorf("%w: started initialization transition requires a separately fenced rollback", ErrMigrationRolloutState)
		}
		if err := r.rejectPreexistingInitializationTransition(); err != nil {
			return err
		}
	}
	if !state.HashiCorpFirstStartServingHold {
		return nil
	}
	if state.StartAttempted {
		return fmt.Errorf("%w: started serving-held targets require a new fenced rollback protocol", ErrMigrationRolloutState)
	}
	for _, directories := range []map[string]string{r.cfg.HashiCorpAuthorityDestinationDirectories, r.cfg.HashiCorpAuthorityQuarantineDirectories} {
		for _, directory := range directories {
			if state.HashiCorpFirstStartServingHistory {
				intent := clusterauthority.HashiCorpFirstStartServingHistoryIntentPath(directory)
				if _, err := os.Lstat(intent); err == nil {
					return fmt.Errorf("%w: serving authorization intent exists before rollback", ErrMigrationRolloutState)
				} else if !errors.Is(err, os.ErrNotExist) {
					return fmt.Errorf("%w: inspect serving authorization intent before rollback: %v", ErrMigrationRolloutState, err)
				}
			}
			path := clusterauthority.HashiCorpFirstStartServingAuthorizationPath(directory)
			if _, err := os.Lstat(path); err == nil {
				return fmt.Errorf("%w: serving authorization exists before rollback", ErrMigrationRolloutState)
			} else if !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("%w: inspect serving authorization before rollback: %v", ErrMigrationRolloutState, err)
			}
		}
	}
	return nil
}

// finishRollback completes a durable rollback intent. The caller must hold
// the rollout state lock. It is safe to retry after a crash between either
// quarantine rename and the final closed-state write.
func (r *MigrationRollout) finishRollback(ctx context.Context, state *migrationRolloutState) error {
	// A started required target may already be initialized or operator-authorized.
	// No offline rollback may infer zero writes from its still-pending phase.
	if err := r.validateServingHeldRollback(*state); err != nil {
		return err
	}
	proof, err := r.runRollbackProofCommand(ctx, *state)
	if err != nil {
		return err
	}
	if err := validateMigrationRollbackProof(proof, *state); err != nil {
		return err
	}
	authorityManifest, err := r.rollbackAuthorityManifest(*state)
	if err != nil {
		return err
	}
	if authorityManifest.MigrationID != state.AuthorityMigrationID || authorityManifest.Destination != state.Destination {
		return fmt.Errorf("%w: prepared Authority identity changed", ErrMigrationRolloutState)
	}
	if err := r.validateEvidenceFiles(*state, migrationRolloutPhaseRoll, authorityManifest.Source, proof.Evidence); err != nil {
		return err
	}
	openedRootsHandled, err := r.rollbackOpenedFreshHashiCorpRootsForState(*state, proof, authorityManifest)
	if err != nil {
		return err
	}
	if !openedRootsHandled {
		if err := r.rollbackHashiCorpTargetStateForState(*state, proof); err != nil {
			return err
		}
		if err := r.quarantineAuthorityDestination(*state); err != nil {
			return err
		}
	}
	if err := r.quarantineNativeDestination(*state); err != nil {
		return err
	}
	state.Phase = migrationRolloutPhaseClosed
	return writeMigrationRolloutState(r.cfg.StatePath, *state)
}

// rollbackAuthorityManifest binds a retried rollback to the prepared
// destination. A crash can leave the destination already renamed into its
// quarantine directory while the rollout state still says rollback_in_progress;
// revalidating the now-missing destination would make that durable intent
// permanently unresumable. When the destination is absent, the quarantined
// destination must still pass the same canonical prepared-migration validation
// against the persisted identity. A state where both directories are absent is
// rejected.
func (r *MigrationRollout) rollbackAuthorityManifest(state migrationRolloutState) (clusterauthority.AuthorityMigrationManifest, error) {
	var empty clusterauthority.AuthorityMigrationManifest
	if r.hashiCorpFreshAuthorityRootSetConfigured() {
		return r.rollbackFreshAuthorityManifest(state)
	}
	destination, err := os.Lstat(r.cfg.AuthorityDestinationDirectory)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return empty, err
	}
	if err == nil {
		if !destination.IsDir() {
			return empty, fmt.Errorf("%w: Authority destination is not a directory", ErrMigrationRollout)
		}
		return clusterauthority.ValidatePreparedAuthorityMigration(
			r.cfg.AuthoritySourceDirectory, r.cfg.AuthorityDestinationDirectory, state.Destination.Engine,
		)
	}
	return r.validateQuarantinedAuthority(state)
}

func (r *MigrationRollout) rollbackFreshAuthorityManifest(state migrationRolloutState) (clusterauthority.AuthorityMigrationManifest, error) {
	var empty clusterauthority.AuthorityMigrationManifest
	// The source remains the operator's stable-cut authority, while every
	// target root may already have moved to its per-member quarantine after a
	// crash. Read one canonical manifest from either side of the boundary; the
	// root-set rollback API performs the complete exactly-one validation later.
	target, err := clusterauthority.LoadHashiCorpTargetManifest(r.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		return empty, err
	}
	destinations, err := r.hashiCorpAuthorityDestinationDirectories(target)
	if err != nil {
		return empty, err
	}
	quarantines, err := r.hashiCorpAuthorityQuarantineDirectories(target, destinations)
	if err != nil {
		return empty, err
	}
	var authority clusterauthority.AuthorityMigrationManifest
	found := false
	nodes := make([]string, 0, len(target.Members))
	for _, member := range target.Members {
		nodes = append(nodes, member.NodeID)
	}
	sort.Strings(nodes)
	for _, nodeID := range nodes {
		for _, path := range []string{destinations[nodeID], quarantines[nodeID]} {
			manifest, loadErr := clusterauthority.LoadAuthorityMigrationManifest(path)
			if errors.Is(loadErr, os.ErrNotExist) || errors.Is(loadErr, clusterauthority.ErrMigrationRequired) {
				continue
			}
			if loadErr != nil {
				return empty, loadErr
			}
			if !found {
				authority, found = manifest, true
			} else if manifest != authority {
				return empty, fmt.Errorf("%w: fresh Authority root manifests differ", ErrMigrationRolloutState)
			}
		}
	}
	if !found {
		return empty, fmt.Errorf("%w: fresh Authority roots and quarantines are both absent", ErrMigrationRolloutState)
	}
	if authority.MigrationID != state.AuthorityMigrationID || authority.Destination != state.Destination {
		return empty, fmt.Errorf("%w: fresh Authority migration identity differs", ErrMigrationRolloutState)
	}
	boundTarget, err := r.loadHashiCorpTargetManifest(authority)
	if err != nil {
		return empty, err
	}
	if boundTarget.MigrationID != state.HashiCorpTargetID || boundTarget.TargetDigest != state.HashiCorpTargetDigest {
		return empty, fmt.Errorf("%w: fresh HashiCorp target identity differs", ErrMigrationRolloutState)
	}
	return authority, nil
}

// validateQuarantinedAuthority proves that an absent prepared Authority
// destination was moved into quarantine by this rollout. It runs the full
// destination validation against the quarantined directory, so a quarantined
// manifest whose engine marker, migration stamp, or migration identity differs
// is rejected rather than trusted because a directory exists. The durable
// AuthorityMigrationID covers the original source cut, so the missing source
// directory does not weaken the binding.
func (r *MigrationRollout) validateQuarantinedAuthority(state migrationRolloutState) (clusterauthority.AuthorityMigrationManifest, error) {
	var empty clusterauthority.AuthorityMigrationManifest
	quarantine, err := os.Lstat(r.cfg.AuthorityQuarantineDirectory)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, clusterauthority.ErrMigrationRequired) {
		return empty, fmt.Errorf("%w: Authority destination and quarantine are both absent", ErrMigrationRolloutState)
	}
	if err != nil {
		return empty, err
	}
	if !quarantine.IsDir() {
		return empty, fmt.Errorf("%w: Authority quarantine is not a directory", ErrMigrationRollout)
	}
	manifest, err := clusterauthority.ValidateQuarantinedAuthorityMigration(r.cfg.AuthorityQuarantineDirectory)
	if err != nil {
		return empty, err
	}
	if manifest.MigrationID != state.AuthorityMigrationID || manifest.Destination != state.Destination {
		return empty, fmt.Errorf("%w: quarantined Authority identity differs", ErrMigrationRolloutState)
	}
	if err := r.validateHashiCorpTargetManifestAt(r.cfg.AuthorityQuarantineDirectory, manifest, state); err != nil {
		return empty, err
	}
	return manifest, nil
}

// validateHashiCorpTargetManifestAt binds an already materialized target
// manifest to the Authority migration and durable rollout identity. A missing
// reserved file remains compatible with rollbacks that happened before the
// manifest publication phase; when the file exists, accepting a changed or
// malformed identity would quarantine evidence that cannot be resumed safely.
func (r *MigrationRollout) validateHashiCorpTargetManifestAt(directory string, authorityManifest clusterauthority.AuthorityMigrationManifest, state migrationRolloutState) error {
	if r.cfg.Destination.Engine != clusterauthority.EngineHashiCorpRaft {
		return nil
	}
	path := clusterauthority.HashiCorpTargetManifestPath(directory)
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	target, err := clusterauthority.LoadHashiCorpTargetManifest(path)
	if err != nil {
		return fmt.Errorf("%w: validate HashiCorp target manifest at %s: %v", ErrMigrationRolloutState, directory, err)
	}
	if err := clusterauthority.ValidateHashiCorpTargetManifestForAuthority(target, authorityManifest); err != nil {
		return fmt.Errorf("%w: HashiCorp target manifest at %s is not bound to Authority: %v", ErrMigrationRolloutState, directory, err)
	}
	if state.HashiCorpTargetID != "" && (target.MigrationID != state.HashiCorpTargetID || target.TargetDigest != state.HashiCorpTargetDigest) {
		return fmt.Errorf("%w: HashiCorp target manifest at %s differs from rollout identity", ErrMigrationRolloutState, directory)
	}
	return nil
}

func (r *MigrationRollout) validateBundle() (MigrationBundle, error) {
	if r.cfg.Destination.Engine == clusterauthority.EngineHashiCorpRaft {
		if r.hashiCorpTargetTransferConfigured() || r.hashiCorpFirstStartConfigured() {
			return r.validateBundleWithoutTarget()
		}
		return ValidateMigrationBundleWithHashiCorpTarget(r.cfg.AuthoritySourceDirectory, r.cfg.AuthorityDestinationDirectory,
			r.cfg.NativeManifestPath, r.cfg.NativeDestinationDirectory, r.cfg.Destination,
			HashiCorpTargetPreflight{ManifestPath: r.cfg.HashiCorpTargetManifestPath, InventoryPath: r.cfg.HashiCorpTargetInventoryPath, StateDirectories: r.cfg.HashiCorpTargetStateDirectories})
	}
	return ValidateMigrationBundle(r.cfg.AuthoritySourceDirectory, r.cfg.AuthorityDestinationDirectory,
		r.cfg.NativeManifestPath, r.cfg.NativeDestinationDirectory, r.cfg.Destination)
}

func (r *MigrationRollout) validateBundleForState(state migrationRolloutState) (MigrationBundle, error) {
	if r.hashiCorpFirstStartConfigured() {
		return r.validateBundleWithoutTargetForState(state)
	}
	if r.hashiCorpTargetTransferConfigured() && state.Phase != migrationRolloutPhaseTarget && state.Phase != migrationRolloutPhaseServe {
		return r.validateBundleWithoutTargetForState(state)
	}
	return r.validateBundleForStateWithTarget(state)
}

func (r *MigrationRollout) validateBundleForStateWithTarget(state migrationRolloutState) (MigrationBundle, error) {
	var (
		bundle MigrationBundle
		err    error
	)
	if r.hashiCorpTargetTransferConfigured() {
		bundle, err = ValidateMigrationBundleWithHashiCorpTarget(r.cfg.AuthoritySourceDirectory, r.cfg.AuthorityDestinationDirectory,
			r.cfg.NativeManifestPath, r.cfg.NativeDestinationDirectory, r.cfg.Destination,
			HashiCorpTargetPreflight{ManifestPath: r.cfg.HashiCorpTargetManifestPath, InventoryPath: r.cfg.HashiCorpTargetInventoryPath, StateDirectories: r.cfg.HashiCorpTargetStateDirectories})
	} else {
		bundle, err = r.validateBundle()
	}
	if err != nil {
		return MigrationBundle{}, err
	}
	if bundle.Authority.MigrationID != state.AuthorityMigrationID || bundle.Native.MigrationID != state.NativeMigrationID {
		return MigrationBundle{}, fmt.Errorf("%w: prepared bundle identity changed", ErrMigrationRolloutState)
	}
	if r.cfg.Destination.Engine == clusterauthority.EngineHashiCorpRaft {
		if bundle.HashiCorp == nil || bundle.HashiCorp.Manifest.MigrationID != state.HashiCorpTargetID ||
			bundle.HashiCorp.Manifest.TargetDigest != state.HashiCorpTargetDigest {
			return MigrationBundle{}, fmt.Errorf("%w: HashiCorp target identity changed", ErrMigrationRolloutState)
		}
	}
	return bundle, nil
}

func (r *MigrationRollout) validateBundleWithoutTarget() (MigrationBundle, error) {
	if r.hashiCorpFreshAuthorityRootSetConfigured() {
		return ValidateMigrationBundleForHashiCorpFirstStart(r.cfg.AuthoritySourceDirectory,
			r.cfg.NativeManifestPath, r.cfg.NativeDestinationDirectory, r.cfg.Destination)
	}
	return validateMigrationBundle(r.cfg.AuthoritySourceDirectory, r.cfg.AuthorityDestinationDirectory,
		r.cfg.NativeManifestPath, r.cfg.NativeDestinationDirectory, r.cfg.Destination, nil)
}

func (r *MigrationRollout) validateBundleWithoutTargetForState(state migrationRolloutState) (MigrationBundle, error) {
	bundle, err := r.validateBundleWithoutTarget()
	if err != nil {
		return MigrationBundle{}, err
	}
	if bundle.Authority.MigrationID != state.AuthorityMigrationID || bundle.Native.MigrationID != state.NativeMigrationID {
		return MigrationBundle{}, fmt.Errorf("%w: prepared bundle identity changed", ErrMigrationRolloutState)
	}
	target, err := r.loadHashiCorpTargetManifest(bundle.Authority)
	if err != nil {
		return MigrationBundle{}, err
	}
	if target.MigrationID != state.HashiCorpTargetID || target.TargetDigest != state.HashiCorpTargetDigest {
		return MigrationBundle{}, fmt.Errorf("%w: HashiCorp target identity changed", ErrMigrationRolloutState)
	}
	if r.hashiCorpTargetTransferConfigured() {
		sourceDigest, err := r.hashiCorpTargetSourceDigest(target)
		if err != nil {
			return MigrationBundle{}, fmt.Errorf("%w: source inventory cannot be revalidated: %v", ErrMigrationRolloutState, err)
		}
		if sourceDigest != state.HashiCorpSourceDigest {
			return MigrationBundle{}, fmt.Errorf("%w: HashiCorp source inventory changed", ErrMigrationRolloutState)
		}
	}
	return bundle, nil
}

func (r *MigrationRollout) loadHashiCorpTargetManifest(authorityManifest clusterauthority.AuthorityMigrationManifest) (clusterauthority.HashiCorpTargetManifest, error) {
	target, err := clusterauthority.LoadHashiCorpTargetManifest(r.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		return clusterauthority.HashiCorpTargetManifest{}, err
	}
	if err := clusterauthority.ValidateHashiCorpTargetManifestForAuthority(target, authorityManifest); err != nil {
		return clusterauthority.HashiCorpTargetManifest{}, err
	}
	return target, nil
}

func (r *MigrationRollout) hashiCorpConversionReceiptConfigured() bool {
	return r.cfg.Destination.Engine == clusterauthority.EngineHashiCorpRaft && strings.TrimSpace(r.cfg.HashiCorpConversionReceiptPath) != ""
}

func (r *MigrationRollout) hashiCorpFirstStartConfigured() bool {
	return r.cfg.Destination.Engine == clusterauthority.EngineHashiCorpRaft &&
		strings.TrimSpace(r.cfg.HashiCorpFirstStartRestoreBundlePath) != "" &&
		strings.TrimSpace(r.cfg.HashiCorpFirstStartSeedInventoryPath) != ""
}

func (r *MigrationRollout) hashiCorpFreshAuthorityRootSetConfigured() bool {
	return r.hashiCorpFirstStartConfigured() && len(r.cfg.HashiCorpAuthorityDestinationDirectories) != 0
}

// validateExternalCommandPreflight revalidates every disk-bound sidecar and
// source identity that an external Stop, Fence or Start command will act on.
// It runs on the initial ready transition and again whenever a restart resumes
// a durable stopping or fencing intent, so a sidecar removed or changed after
// the first state write cannot authorize an external command under stale
// evidence.
func (r *MigrationRollout) validateExternalCommandPreflight(authorityManifest clusterauthority.AuthorityMigrationManifest) error {
	if err := r.validateHashiCorpTargetSourceState(authorityManifest); err != nil {
		return err
	}
	if err := r.validateHashiCorpSourceMembership(authorityManifest); err != nil {
		return err
	}
	if r.hashiCorpFirstStartConfigured() {
		if _, err := r.validateHashiCorpFirstStartPreflight(authorityManifest); err != nil {
			return err
		}
	}
	if err := r.validateHashiCorpTargetRuntimePreflightForAuthority(authorityManifest); err != nil {
		return err
	}
	return nil
}

// validateHashiCorpFirstStartPreflight binds the initializing seed to the
// exact target, conversion receipt and every on-disk member sidecar. It is
// deliberately separate from ValidateMigrationBundleWithHashiCorpTarget:
// that validator requires a completed inventory and would reject a fresh seed
// before Node.Start has had a chance to publish the completed marker.
func (r *MigrationRollout) validateHashiCorpFirstStartPreflight(authorityManifest clusterauthority.AuthorityMigrationManifest) (clusterauthority.HashiCorpTargetManifest, error) {
	if !r.hashiCorpFirstStartConfigured() {
		return clusterauthority.HashiCorpTargetManifest{}, nil
	}
	target, err := r.validateHashiCorpFirstStartEvidence(authorityManifest)
	if err != nil {
		return clusterauthority.HashiCorpTargetManifest{}, err
	}
	if r.hashiCorpFreshAuthorityRootSetConfigured() {
		if err := clusterauthority.ValidateHashiCorpAuthorityRootSet(target, authorityManifest, r.cfg.HashiCorpAuthorityDestinationDirectories); err != nil {
			return clusterauthority.HashiCorpTargetManifest{}, fmt.Errorf("%w: validate fresh HashiCorp Authority root set: %v", ErrMigrationRollout, err)
		}
	}
	return target, nil
}

// validateHashiCorpFirstStartEvidence checks the immutable conversion and
// seed documents shared by the pre-start and post-Start gates. The pre-start
// gate additionally requires fresh roots, while finalize validates the roots
// after Authority has created its runtime database and engine marker.
func (r *MigrationRollout) validateHashiCorpFirstStartEvidence(authorityManifest clusterauthority.AuthorityMigrationManifest) (clusterauthority.HashiCorpTargetManifest, error) {
	if !r.hashiCorpFirstStartConfigured() {
		return clusterauthority.HashiCorpTargetManifest{}, nil
	}
	target, err := r.loadHashiCorpTargetManifest(authorityManifest)
	if err != nil {
		return clusterauthority.HashiCorpTargetManifest{}, err
	}
	receipt, err := clusterauthority.LoadAuthorityConversionReceipt(r.cfg.HashiCorpConversionReceiptPath)
	if err != nil {
		return clusterauthority.HashiCorpTargetManifest{}, fmt.Errorf("%w: load HashiCorp first-start conversion receipt: %v", ErrMigrationRollout, err)
	}
	if err := r.validateHashiCorpReceiptNativeManifest(receipt); err != nil {
		return clusterauthority.HashiCorpTargetManifest{}, err
	}
	seed, err := clusterauthority.LoadHashiCorpAuthoritySeedInventory(r.cfg.HashiCorpFirstStartSeedInventoryPath, target)
	if err != nil {
		return clusterauthority.HashiCorpTargetManifest{}, fmt.Errorf("%w: load HashiCorp first-start seed inventory: %v", ErrMigrationRollout, err)
	}
	sidecarDirectories, err := r.hashiCorpFirstStartSidecarDirectories(target)
	if err != nil {
		return clusterauthority.HashiCorpTargetManifest{}, err
	}
	if _, err := clusterauthority.LoadAndValidateHashiCorpFirstStartRestoreBundle(
		r.cfg.HashiCorpFirstStartRestoreBundlePath, authorityManifest, target, receipt, seed, sidecarDirectories); err != nil {
		return clusterauthority.HashiCorpTargetManifest{}, fmt.Errorf("%w: validate HashiCorp first-start restore bundle: %v", ErrMigrationRollout, err)
	}
	return target, nil
}

// Fresh Authority owns the restore sidecar at its runtime root; only the
// Raft state lives below root/hashicorp. Keep the legacy single-directory
// evidence lane unchanged, but never accept a detached Raft tree for a fresh
// root set or look for its sidecar in the nested tree.
func (r *MigrationRollout) hashiCorpFirstStartSidecarDirectories(target clusterauthority.HashiCorpTargetManifest) (map[string]string, error) {
	if !r.hashiCorpFreshAuthorityRootSetConfigured() {
		return r.cfg.HashiCorpTargetStateDirectories, nil
	}
	destinations, err := r.hashiCorpAuthorityDestinationDirectories(target)
	if err != nil {
		return nil, err
	}
	if len(r.cfg.HashiCorpTargetStateDirectories) != len(destinations) {
		return nil, fmt.Errorf("%w: first-start Raft state map differs from Authority root set", ErrMigrationRollout)
	}
	for nodeID, root := range destinations {
		directory, ok := r.cfg.HashiCorpTargetStateDirectories[nodeID]
		if !ok || strings.TrimSpace(directory) == "" {
			return nil, fmt.Errorf("%w: first-start Raft state is missing member %q", ErrMigrationRollout, nodeID)
		}
		absolute, err := filepath.Abs(directory)
		if err != nil || absolute != filepath.Join(root, "hashicorp") {
			return nil, fmt.Errorf("%w: first-start Raft state for %q must be below its Authority root", ErrMigrationRollout, nodeID)
		}
	}
	return destinations, nil
}

func (r *MigrationRollout) hashicorpFirstStartEvidenceDigests(authorityManifest clusterauthority.AuthorityMigrationManifest, target clusterauthority.HashiCorpTargetManifest) (string, string, error) {
	if !r.hashiCorpFirstStartConfigured() {
		return "", "", nil
	}
	bundle, err := clusterauthority.LoadHashiCorpFirstStartRestoreBundle(r.cfg.HashiCorpFirstStartRestoreBundlePath)
	if err != nil {
		return "", "", fmt.Errorf("%w: load HashiCorp first-start restore bundle: %v", ErrMigrationRollout, err)
	}
	bundleRaw, err := clusterauthority.MarshalHashiCorpFirstStartRestoreBundle(bundle)
	if err != nil {
		return "", "", err
	}
	bundleSum := sha256.Sum256(bundleRaw)
	seed, err := clusterauthority.LoadHashiCorpAuthoritySeedInventory(r.cfg.HashiCorpFirstStartSeedInventoryPath, target)
	if err != nil {
		return "", "", fmt.Errorf("%w: load HashiCorp first-start seed inventory: %v", ErrMigrationRollout, err)
	}
	seedDigest, err := clusterauthority.HashiCorpAuthoritySeedInventorySHA256(target, seed)
	if err != nil {
		return "", "", err
	}
	if _, err := r.validateHashiCorpFirstStartPreflight(authorityManifest); err != nil {
		return "", "", err
	}
	return hex.EncodeToString(bundleSum[:]), seedDigest, nil
}

func (r *MigrationRollout) hashiCorpConversionReceiptDigest(authorityManifest clusterauthority.AuthorityMigrationManifest, target clusterauthority.HashiCorpTargetManifest) (string, error) {
	receipt, err := clusterauthority.LoadAuthorityConversionReceipt(r.cfg.HashiCorpConversionReceiptPath)
	if err != nil {
		return "", fmt.Errorf("%w: load HashiCorp conversion receipt: %v", ErrMigrationRollout, err)
	}
	if err := clusterauthority.ValidateAuthorityConversionReceiptForTarget(receipt, authorityManifest, target); err != nil {
		return "", fmt.Errorf("%w: HashiCorp conversion receipt is not bound to rollout target: %v", ErrMigrationRollout, err)
	}
	if err := r.validateHashiCorpReceiptNativeManifest(receipt); err != nil {
		return "", err
	}
	return hashicorpConversionReceiptDigest(receipt)
}

// bindHashiCorpConversionReceipt performs the source-side binding that must
// precede the first durable rollout state. The receipt and membership files
// are each loaded once, then the durable fence is reread by its exact ID; a
// random coordinator ID must never be substituted for an already fenced cut.
func (r *MigrationRollout) bindHashiCorpConversionReceipt(authorityManifest clusterauthority.AuthorityMigrationManifest, target clusterauthority.HashiCorpTargetManifest, nativeMigrationID string) (string, string, error) {
	if authorityManifest.Source.Engine != clusterauthority.EngineWeightedRaft {
		return "", "", fmt.Errorf("%w: HashiCorp conversion receipt requires a weighted source Authority", ErrMigrationRollout)
	}
	receipt, err := clusterauthority.LoadAuthorityConversionReceipt(r.cfg.HashiCorpConversionReceiptPath)
	if err != nil {
		return "", "", fmt.Errorf("%w: load HashiCorp conversion receipt: %v", ErrMigrationRollout, err)
	}
	if err := clusterauthority.ValidateAuthorityConversionReceiptForTarget(receipt, authorityManifest, target); err != nil {
		return "", "", fmt.Errorf("%w: HashiCorp conversion receipt is not bound to rollout target: %v", ErrMigrationRollout, err)
	}
	if receipt.NativeMigrationID != nativeMigrationID {
		return "", "", fmt.Errorf("%w: HashiCorp conversion receipt native migration ID differs", ErrMigrationRollout)
	}
	if err := r.validateHashiCorpReceiptNativeManifest(receipt); err != nil {
		return "", "", err
	}
	fence, err := clusterauthority.ReadMigrationFence(r.cfg.AuthoritySourceDirectory, receipt.SourceFenceID)
	if err != nil {
		return "", "", fmt.Errorf("%w: read durable HashiCorp source fence: %v", ErrMigrationRollout, err)
	}
	if fence.AuthorityMigrationID != authorityManifest.MigrationID || fence.NativeMigrationID != nativeMigrationID ||
		fence.Destination != authorityManifest.Destination || fence.Source != authorityManifest.Source {
		return "", "", fmt.Errorf("%w: durable source fence identity differs from rollout bundle", ErrMigrationRollout)
	}
	fenceRaw, err := json.Marshal(fence)
	if err != nil {
		return "", "", fmt.Errorf("%w: encode durable source fence: %v", ErrMigrationRollout, err)
	}
	fenceSum := sha256.Sum256(fenceRaw)
	if receipt.SourceFenceDigest != hex.EncodeToString(fenceSum[:]) {
		return "", "", fmt.Errorf("%w: conversion receipt source fence digest differs", ErrMigrationRollout)
	}
	if authorityManifest.Source.Engine == clusterauthority.EngineWeightedRaft {
		if strings.TrimSpace(r.cfg.HashiCorpSourceMembershipEvidencePath) == "" {
			return "", "", fmt.Errorf("%w: weighted-to-HashiCorp rollout requires source membership evidence", ErrMigrationRollout)
		}
		membership, loadErr := clusterauthority.LoadWeightedSourceMembershipEvidence(r.cfg.HashiCorpSourceMembershipEvidencePath, authorityManifest)
		if loadErr != nil {
			return "", "", fmt.Errorf("%w: load source membership evidence: %v", ErrMigrationRollout, loadErr)
		}
		if err := clusterauthority.ValidateWeightedSourceMembershipEvidenceAtSource(r.cfg.AuthoritySourceDirectory, authorityManifest, membership); err != nil {
			return "", "", fmt.Errorf("%w: validate source membership evidence at source: %v", ErrMigrationRollout, err)
		}
		if membership.SourceFenceID != receipt.SourceFenceID || membership.ConfigHash != receipt.SourceConfigHash {
			return "", "", fmt.Errorf("%w: source membership identity differs from conversion receipt", ErrMigrationRollout)
		}
		membershipRaw, marshalErr := json.Marshal(membership)
		if marshalErr != nil {
			return "", "", fmt.Errorf("%w: encode source membership evidence: %v", ErrMigrationRollout, marshalErr)
		}
		membershipSum := sha256.Sum256(membershipRaw)
		if receipt.SourceMembershipDigest != hex.EncodeToString(membershipSum[:]) {
			return "", "", fmt.Errorf("%w: conversion receipt source membership digest differs", ErrMigrationRollout)
		}
	}
	digest, err := hashicorpConversionReceiptDigest(receipt)
	if err != nil {
		return "", "", err
	}
	return digest, fence.MigrationID, nil
}

func (r *MigrationRollout) validateHashiCorpReceiptNativeManifest(receipt clusterauthority.AuthorityConversionReceipt) error {
	manifest, err := readNativeMigrationManifest(r.cfg.NativeManifestPath)
	if err != nil {
		return fmt.Errorf("%w: load native manifest for HashiCorp conversion receipt: %v", ErrMigrationRollout, err)
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		return fmt.Errorf("%w: encode native manifest for HashiCorp conversion receipt: %v", ErrMigrationRollout, err)
	}
	sum := sha256.Sum256(raw)
	if receipt.NativeManifestDigest != hex.EncodeToString(sum[:]) {
		return fmt.Errorf("%w: HashiCorp conversion receipt native manifest digest differs", ErrMigrationRollout)
	}
	if len(receipt.NativeDomains) != len(manifest.Domains) {
		return fmt.Errorf("%w: HashiCorp conversion receipt native domain count differs", ErrMigrationRollout)
	}
	want := make(map[string]NativeMigrationDomain, len(manifest.Domains))
	for _, domain := range manifest.Domains {
		want[domain.Name] = domain
	}
	for _, domain := range receipt.NativeDomains {
		wantDomain, ok := want[domain.Domain]
		if !ok || wantDomain.Applied != domain.Applied || wantDomain.Size != domain.Bytes || wantDomain.Mode != domain.Mode || wantDomain.SHA256 != domain.SHA256 {
			return fmt.Errorf("%w: HashiCorp conversion receipt native domain %q differs", ErrMigrationRollout, domain.Domain)
		}
	}
	return nil
}

func (r *MigrationRollout) hashiCorpConversionReceiptDigestOnly() (string, error) {
	receipt, err := clusterauthority.LoadAuthorityConversionReceipt(r.cfg.HashiCorpConversionReceiptPath)
	if err != nil {
		return "", fmt.Errorf("%w: load HashiCorp conversion receipt: %v", ErrMigrationRolloutState, err)
	}
	if err := r.validateHashiCorpReceiptNativeManifest(receipt); err != nil {
		return "", fmt.Errorf("%w: %v", ErrMigrationRolloutState, err)
	}
	return hashicorpConversionReceiptDigest(receipt)
}

func hashicorpConversionReceiptDigest(receipt clusterauthority.AuthorityConversionReceipt) (string, error) {
	raw, err := clusterauthority.MarshalAuthorityConversionReceipt(receipt)
	if err != nil {
		return "", fmt.Errorf("%w: encode HashiCorp conversion receipt: %v", ErrMigrationRollout, err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func (r *MigrationRollout) hashiCorpTargetSourceDigest(target clusterauthority.HashiCorpTargetManifest) (string, error) {
	inventory, err := clusterauthority.LoadHashiCorpTargetStateInventory(r.cfg.HashiCorpTargetSourceInventoryPath, target)
	if err != nil {
		return "", err
	}
	raw, err := json.Marshal(inventory)
	if err != nil {
		return "", fmt.Errorf("encode HashiCorp source inventory: %w", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func (r *MigrationRollout) hashiCorpTargetTransferConfigured() bool {
	return r.cfg.Destination.Engine == clusterauthority.EngineHashiCorpRaft && r.cfg.HashiCorpTargetSourceInventoryPath != ""
}

// validateHashiCorpTargetSourceState checks every source member before the
// coordinator asks an operator to stop and fence the old service. The source
// is inspected again after that fence by ExecuteHashiCorpTargetStateMigration,
// because this early check cannot freeze a live writer. Keeping both checks
// prevents a known-bad inventory from needlessly entering the outage window
// while preserving the post-fence race check.
func (r *MigrationRollout) validateHashiCorpTargetSourceState(authorityManifest clusterauthority.AuthorityMigrationManifest) error {
	if !r.hashiCorpTargetTransferConfigured() {
		return nil
	}
	target, err := r.loadHashiCorpTargetManifest(authorityManifest)
	if err != nil {
		return err
	}
	inventory, err := clusterauthority.LoadHashiCorpTargetStateInventory(r.cfg.HashiCorpTargetSourceInventoryPath, target)
	if err != nil {
		return fmt.Errorf("%w: load HashiCorp source inventory before stop: %w", ErrMigrationRollout, err)
	}
	if err := clusterauthority.ValidateHashiCorpTargetState(target, inventory, r.cfg.HashiCorpTargetSourceStateDirectories); err != nil {
		return fmt.Errorf("%w: validate HashiCorp source state before stop: %w", ErrMigrationRollout, err)
	}
	return nil
}

// validateHashiCorpSourceMembership binds a weighted source to the canonical
// member set captured at its migration cut. It runs before every transition
// that can enter or resume the stop/fence/start window. The sidecar is only a
// durable configuration identity; live operator fence evidence remains a
// separate gate.
func (r *MigrationRollout) validateHashiCorpSourceMembership(authorityManifest clusterauthority.AuthorityMigrationManifest) error {
	_, err := r.hashiCorpSourceFenceID(authorityManifest)
	return err
}

// validateHashiCorpSourceCapture binds the operator-published source capture
// to the exact Authority/native bundle before the first durable rollout state.
// The capture is an observation only; the durable fence remains the source of
// authorization and is checked by ValidateMigrationSourceCaptureAtSource.
func (r *MigrationRollout) validateHashiCorpSourceCapture(authorityManifest clusterauthority.AuthorityMigrationManifest, nativeMigrationID string) (string, *clusterauthority.MigrationSourceCapture, error) {
	path := strings.TrimSpace(r.cfg.HashiCorpSourceCapturePath)
	if path == "" {
		return "", nil, nil
	}
	if r.cfg.Destination.Engine != clusterauthority.EngineHashiCorpRaft || authorityManifest.Source.Engine != clusterauthority.EngineWeightedRaft {
		return "", nil, fmt.Errorf("%w: source capture requires a weighted-to-HashiCorp bundle", ErrMigrationRollout)
	}
	capture, err := clusterauthority.LoadMigrationSourceCapture(path)
	if err != nil {
		return "", nil, fmt.Errorf("%w: load HashiCorp source capture: %v", ErrMigrationRollout, err)
	}
	if err := clusterauthority.ValidateMigrationSourceCaptureAtSource(r.cfg.AuthoritySourceDirectory, capture, authorityManifest, nativeMigrationID); err != nil {
		return "", nil, fmt.Errorf("%w: validate HashiCorp source capture at source: %v", ErrMigrationRollout, err)
	}
	fenceID, err := r.hashiCorpSourceFenceID(authorityManifest)
	if err != nil {
		return "", nil, err
	}
	if r.hashiCorpConversionReceiptConfigured() {
		return capture.SHA256, &capture, nil
	}
	if fenceID == "" || capture.SourceFenceID != fenceID {
		return "", nil, fmt.Errorf("%w: source capture fence differs from weighted membership evidence", ErrMigrationRollout)
	}
	return capture.SHA256, &capture, nil
}

// validateHashiCorpSourceCaptureReceiptBinding links the two independent
// source artifacts without treating the capture as a conversion receipt. The
// receipt still owns native manifest/domain proof; the capture contributes only
// its authenticated source image and fence identity.
func (r *MigrationRollout) validateHashiCorpSourceCaptureReceiptBinding(authorityManifest clusterauthority.AuthorityMigrationManifest, nativeMigrationID string, loadedCapture *clusterauthority.MigrationSourceCapture) error {
	if strings.TrimSpace(r.cfg.HashiCorpSourceCapturePath) == "" || !r.hashiCorpConversionReceiptConfigured() {
		return nil
	}
	capture := loadedCapture
	if capture == nil {
		loaded, err := clusterauthority.LoadMigrationSourceCapture(r.cfg.HashiCorpSourceCapturePath)
		if err != nil {
			return fmt.Errorf("%w: load source capture for receipt binding: %v", ErrMigrationRollout, err)
		}
		capture = &loaded
		if err := clusterauthority.ValidateMigrationSourceCaptureAtSource(r.cfg.AuthoritySourceDirectory, *capture, authorityManifest, nativeMigrationID); err != nil {
			return fmt.Errorf("%w: validate source capture for receipt binding: %v", ErrMigrationRollout, err)
		}
	}
	receipt, err := clusterauthority.LoadAuthorityConversionReceipt(r.cfg.HashiCorpConversionReceiptPath)
	if err != nil {
		return fmt.Errorf("%w: load conversion receipt for source capture binding: %v", ErrMigrationRollout, err)
	}
	if receipt.SourceFenceID != capture.SourceFenceID || receipt.SourceCutDigest != capture.Authority.SourceDigest ||
		receipt.AuthorityMigrationID != capture.Authority.MigrationID || receipt.NativeMigrationID != nativeMigrationID ||
		receipt.ImageSHA256 != capture.SourceImageSHA256 || receipt.ImageBytes != int64(len(capture.SourceImage)) {
		return fmt.Errorf("%w: conversion receipt source capture identity or image differs", ErrMigrationRollout)
	}
	return nil
}

// validateHashiCorpSourceCaptureForState revalidates the immutable capture and
// its source-side durable fence whenever a rollout state is inspected or
// resumed. Replacing the artifact, manifest or native plan therefore fails
// before Status, Rollback or an external lifecycle command can proceed.
func (r *MigrationRollout) validateHashiCorpSourceCaptureForState(state migrationRolloutState) error {
	path := strings.TrimSpace(r.cfg.HashiCorpSourceCapturePath)
	if path == "" {
		if state.HashiCorpSourceCaptureSHA256 != "" {
			return fmt.Errorf("%w: durable source capture is not configured", ErrMigrationRolloutState)
		}
		return nil
	}
	if !migrationRolloutHasSourceCapture(state.FormatVersion) || state.HashiCorpSourceCaptureSHA256 == "" {
		return fmt.Errorf("%w: source capture configuration requires a v9, v10, v11 or v12 rollout state", ErrMigrationRolloutState)
	}
	authorityManifest, err := clusterauthority.ValidateAuthorityMigrationSource(r.cfg.AuthoritySourceDirectory, state.Destination.Engine)
	if err != nil {
		return fmt.Errorf("%w: validate source manifest for source capture: %v", ErrMigrationRolloutState, err)
	}
	if authorityManifest.MigrationID != state.AuthorityMigrationID {
		return fmt.Errorf("%w: source capture Authority migration identity differs", ErrMigrationRolloutState)
	}
	nativeManifest, err := readNativeMigrationManifest(r.cfg.NativeManifestPath)
	if err != nil {
		return fmt.Errorf("%w: load native manifest for source capture: %v", ErrMigrationRolloutState, err)
	}
	if nativeManifest.MigrationID != state.NativeMigrationID {
		return fmt.Errorf("%w: source capture native migration identity differs", ErrMigrationRolloutState)
	}
	capture, err := clusterauthority.LoadMigrationSourceCapture(path)
	if err != nil {
		return fmt.Errorf("%w: load HashiCorp source capture: %v", ErrMigrationRolloutState, err)
	}
	if capture.SHA256 != state.HashiCorpSourceCaptureSHA256 {
		return fmt.Errorf("%w: HashiCorp source capture changed after rollout state", ErrMigrationRolloutState)
	}
	if err := clusterauthority.ValidateMigrationSourceCaptureAtSource(r.cfg.AuthoritySourceDirectory, capture, authorityManifest, nativeManifest.MigrationID); err != nil {
		return fmt.Errorf("%w: validate HashiCorp source capture at source: %v", ErrMigrationRolloutState, err)
	}
	if state.FormatVersion == migrationRolloutSourceCaptureVersion && capture.SourceFenceID != state.MigrationID {
		return fmt.Errorf("%w: source capture fence differs from rollout identity", ErrMigrationRolloutState)
	}
	if migrationRolloutHasSourceCaptureReceipt(state.FormatVersion) {
		if err := r.validateHashiCorpSourceCaptureReceiptBinding(authorityManifest, nativeManifest.MigrationID, &capture); err != nil {
			return fmt.Errorf("%w: %v", ErrMigrationRolloutState, err)
		}
	}
	return nil
}

func (r *MigrationRollout) hashiCorpSourceFenceID(authorityManifest clusterauthority.AuthorityMigrationManifest) (string, error) {
	if r.cfg.Destination.Engine != clusterauthority.EngineHashiCorpRaft || authorityManifest.Source.Engine != clusterauthority.EngineWeightedRaft {
		return "", nil
	}
	path := strings.TrimSpace(r.cfg.HashiCorpSourceMembershipEvidencePath)
	if path == "" {
		return "", fmt.Errorf("%w: weighted-to-HashiCorp rollout requires source membership evidence", ErrMigrationRollout)
	}
	evidence, err := clusterauthority.LoadWeightedSourceMembershipEvidence(path, authorityManifest)
	if err != nil {
		return "", fmt.Errorf("%w: load source membership evidence: %w", ErrMigrationRollout, err)
	}
	if err := clusterauthority.ValidateWeightedSourceMembershipEvidenceAtSource(r.cfg.AuthoritySourceDirectory, authorityManifest, evidence); err != nil {
		return "", fmt.Errorf("%w: validate source membership evidence: %w", ErrMigrationRollout, err)
	}
	if r.hashiCorpConversionReceiptConfigured() {
		return "", nil
	}
	return evidence.SourceFenceID, nil
}

func (r *MigrationRollout) transferHashiCorpTargetState() error {
	if !r.hashiCorpTargetTransferConfigured() {
		return nil
	}
	_, err := clusterauthority.ExecuteHashiCorpTargetStateMigration(r.cfg.HashiCorpTargetManifestPath,
		r.cfg.HashiCorpTargetSourceInventoryPath, r.cfg.HashiCorpTargetSourceStateDirectories,
		r.cfg.HashiCorpTargetStateDirectories, r.cfg.HashiCorpTargetInventoryPath)
	return err
}

// inspectHashiCorpTargetReadback captures the state that the target processes
// actually opened after Start. Node.Start persists election metadata in
// raft.db, so this observation is intentionally separate from the immutable
// pre-start transfer inventory. The digest excludes the observation timestamp
// and is stable while every member remains at the same opened state.
func (r *MigrationRollout) inspectHashiCorpTargetReadback(state migrationRolloutState) (clusterauthority.HashiCorpTargetStateInventory, string, error) {
	target, err := clusterauthority.LoadHashiCorpTargetManifest(r.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		return clusterauthority.HashiCorpTargetStateInventory{}, "", err
	}
	if target.MigrationID != state.HashiCorpTargetID || target.TargetDigest != state.HashiCorpTargetDigest {
		return clusterauthority.HashiCorpTargetStateInventory{}, "", fmt.Errorf("%w: HashiCorp target readback identity differs", ErrMigrationRolloutState)
	}
	inventory, err := clusterauthority.InspectHashiCorpTargetState(target, r.cfg.HashiCorpTargetStateDirectories, time.Now().UTC())
	if err != nil {
		return clusterauthority.HashiCorpTargetStateInventory{}, "", fmt.Errorf("%w: inspect HashiCorp target after start: %v", ErrMigrationRolloutProof, err)
	}
	digest, err := clusterauthority.HashiCorpTargetStateInventorySHA256(target, inventory)
	if err != nil {
		return clusterauthority.HashiCorpTargetStateInventory{}, "", fmt.Errorf("%w: hash HashiCorp target readback: %v", ErrMigrationRolloutProof, err)
	}
	return inventory, digest, nil
}

func (r *MigrationRollout) validateHashiCorpTargetReadback(state migrationRolloutState, expectedDigest string) error {
	target, err := clusterauthority.LoadHashiCorpTargetManifest(r.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		return err
	}
	current, digest, err := r.inspectHashiCorpTargetReadback(state)
	if err != nil {
		return err
	}
	if digest != expectedDigest {
		return fmt.Errorf("%w: HashiCorp target readback changed after confirm", ErrMigrationRolloutProof)
	}
	baseline, err := clusterauthority.LoadHashiCorpTargetStateInventory(r.cfg.HashiCorpTargetInventoryPath, target)
	if err != nil {
		return fmt.Errorf("%w: load HashiCorp pre-start inventory: %v", ErrMigrationRolloutProof, err)
	}
	want := make(map[string]clusterauthority.HashiCorpTargetStateRecord, len(baseline.Members))
	for _, record := range baseline.Members {
		want[record.NodeID] = record
	}
	for _, record := range current.Members {
		before, ok := want[record.NodeID]
		if !ok || before.IdentitySHA256 != record.IdentitySHA256 || before.BootstrapSHA256 != record.BootstrapSHA256 ||
			before.SnapshotsSHA256 != record.SnapshotsSHA256 || before.SnapshotFiles != record.SnapshotFiles || before.SnapshotBytes != record.SnapshotBytes {
			return fmt.Errorf("%w: HashiCorp target member %q changed outside its opened Raft store", ErrMigrationRolloutProof, record.NodeID)
		}
	}
	return nil
}

// finalizeHashiCorpFirstStart requires every fresh member to have completed
// the real Node.Start restore before promoting conversion evidence. The seed
// inventory is never overwritten; target inventory is published only after
// all members are complete, and receipt promotion remains no-replace and
// idempotent per Authority runtime root. The post-release readback is checked
// again before the caller can persist serving state.
func (r *MigrationRollout) finalizeHashiCorpFirstStart(ctx context.Context, state migrationRolloutState, authorityManifest clusterauthority.AuthorityMigrationManifest, expectedDigest string) error {
	target, err := r.validateHashiCorpFirstStartEvidence(authorityManifest)
	if err != nil {
		return err
	}
	destinations, err := r.hashiCorpAuthorityDestinationDirectories(target)
	if err != nil {
		return err
	}
	if r.hashiCorpFreshAuthorityRootSetConfigured() {
		if err := clusterauthority.ValidateHashiCorpAuthorityRuntimeRootSet(target, authorityManifest, destinations, r.cfg.HashiCorpTargetStateDirectories); err != nil {
			return fmt.Errorf("%w: validate opened HashiCorp Authority roots: %v", ErrMigrationRolloutProof, err)
		}
	}
	completed, err := clusterauthority.InspectHashiCorpTargetState(target, r.cfg.HashiCorpTargetStateDirectories, time.Now().UTC())
	if err != nil {
		return fmt.Errorf("%w: first-start members are not all completed: %v", ErrMigrationRolloutProof, err)
	}
	digest, err := clusterauthority.HashiCorpTargetStateInventorySHA256(target, completed)
	if err != nil {
		return err
	}
	if expectedDigest != "" && digest != expectedDigest {
		return fmt.Errorf("%w: first-start completed inventory differs from target proof", ErrMigrationRolloutProof)
	}
	if err := clusterauthority.PublishHashiCorpTargetStateInventory(r.cfg.HashiCorpTargetInventoryPath, target, completed); err != nil {
		return fmt.Errorf("%w: publish completed HashiCorp target inventory: %v", ErrMigrationRollout, err)
	}
	nodes := make([]string, 0, len(destinations))
	for nodeID := range destinations {
		nodes = append(nodes, nodeID)
	}
	sort.Strings(nodes)
	for _, nodeID := range nodes {
		if err := clusterauthority.PublishHashiCorpConversionEvidence(destinations[nodeID], authorityManifest, target,
			r.cfg.HashiCorpConversionReceiptPath, r.cfg.HashiCorpTargetInventoryPath); err != nil {
			return fmt.Errorf("%w: promote HashiCorp conversion evidence for member %q: %v", ErrMigrationRollout, nodeID, err)
		}
	}
	// Release the hold that was actually published for this rollout. Rebuilding
	// it from the mutable rollout state would mint a different CreatedAt as soon
	// as any later state write advances UpdatedAt, and every member would reject
	// the release as a mismatch.
	hold, found, err := r.loadHashiCorpFirstStartHoldSet(destinations, state, authorityManifest, target)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: first-start activation hold is missing before release", ErrMigrationRolloutState)
	}
	activationTime, err := time.Parse(time.RFC3339, hold.CreatedAt)
	if err != nil {
		return fmt.Errorf("%w: first-start activation hold has an invalid timestamp: %v", clusterauthority.ErrMigrationMismatch, err)
	}
	completedDigest, err := clusterauthority.HashiCorpTargetStateInventorySHA256(target, completed)
	if err != nil {
		return err
	}
	for _, nodeID := range nodes {
		if err := clusterauthority.PublishHashiCorpFirstStartActivationRelease(destinations[nodeID], hold, completedDigest, activationTime); err != nil {
			return fmt.Errorf("%w: release first-start activation for member %q: %v", ErrMigrationRollout, nodeID, err)
		}
	}
	if err := r.waitHashiCorpFirstStartActivation(ctx, destinations); err != nil {
		return err
	}
	if err := r.validateHashiCorpTargetReadback(state, expectedDigest); err != nil {
		return err
	}
	return nil
}

// loadHashiCorpFirstStartHoldSet reads any already published activation holds
// and requires every present member to carry byte-identical evidence bound to
// this rollout, Authority manifest, target and first-start bundle. It returns
// the common hold and whether at least one member had already published it so
// a crash-interrupted publication can be completed without minting a new
// timestamp.
func (r *MigrationRollout) loadHashiCorpFirstStartHoldSet(destinations map[string]string, state migrationRolloutState, authorityManifest clusterauthority.AuthorityMigrationManifest, target clusterauthority.HashiCorpTargetManifest) (clusterauthority.HashiCorpFirstStartActivationHold, bool, error) {
	nodes := make([]string, 0, len(destinations))
	for nodeID := range destinations {
		nodes = append(nodes, nodeID)
	}
	sort.Strings(nodes)
	var common clusterauthority.HashiCorpFirstStartActivationHold
	var commonRaw []byte
	found := false
	for _, nodeID := range nodes {
		holdPath := clusterauthority.HashiCorpFirstStartActivationHoldPath(destinations[nodeID])
		info, statErr := os.Lstat(holdPath)
		if errors.Is(statErr, os.ErrNotExist) {
			continue
		}
		if statErr != nil {
			return clusterauthority.HashiCorpFirstStartActivationHold{}, false, fmt.Errorf("%w: inspect first-start activation hold for member %q: %v", ErrMigrationRollout, nodeID, statErr)
		}
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return clusterauthority.HashiCorpFirstStartActivationHold{}, false, fmt.Errorf("%w: first-start activation hold for member %q is not a regular file", clusterauthority.ErrMigrationMismatch, nodeID)
		}
		hold, err := clusterauthority.LoadHashiCorpFirstStartActivationHold(destinations[nodeID])
		if err != nil {
			return clusterauthority.HashiCorpFirstStartActivationHold{}, false, fmt.Errorf("%w: load first-start activation hold for member %q: %v", ErrMigrationRollout, nodeID, err)
		}
		if err := validateHashiCorpFirstStartHoldState(hold, state, authorityManifest, target); err != nil {
			return clusterauthority.HashiCorpFirstStartActivationHold{}, false, fmt.Errorf("member %q: %w", nodeID, err)
		}
		raw, err := clusterauthority.MarshalHashiCorpFirstStartActivationHold(hold)
		if err != nil {
			return clusterauthority.HashiCorpFirstStartActivationHold{}, false, err
		}
		if !found {
			common, commonRaw, found = hold, raw, true
			continue
		}
		if !bytes.Equal(commonRaw, raw) {
			return clusterauthority.HashiCorpFirstStartActivationHold{}, false, fmt.Errorf("%w: first-start activation holds differ across members", ErrMigrationRolloutState)
		}
	}
	return common, found, nil
}

// validateHashiCorpFirstStartHoldState binds an existing durable hold to the
// durable rollout fields without reconstructing its CreatedAt. CreatedAt is
// the publication timestamp of the hold and must stay stable across retries.
func validateHashiCorpFirstStartHoldState(hold clusterauthority.HashiCorpFirstStartActivationHold, state migrationRolloutState, authorityManifest clusterauthority.AuthorityMigrationManifest, target clusterauthority.HashiCorpTargetManifest) error {
	if state.HashiCorpFirstStartServingHold {
		protocol := uint32(1)
		if state.HashiCorpFirstStartServingHistory {
			protocol = clusterauthority.HashiCorpFirstStartServingHistoryProtocolVersion
		}
		if hold.FormatVersion != 2 || hold.AuthorityService != state.AuthorityService || hold.ServingProtocolVersion != protocol {
			return fmt.Errorf("%w: first-start serving hold policy differs from rollout state", ErrMigrationRolloutState)
		}
	} else if hold.FormatVersion != 1 {
		return fmt.Errorf("%w: legacy rollout cannot adopt a serving-required activation hold", ErrMigrationRolloutState)
	}
	if hold.RolloutMigrationID != state.MigrationID ||
		hold.AuthorityMigrationID != authorityManifest.MigrationID ||
		hold.TargetMigrationID != target.MigrationID ||
		hold.TargetDigest != target.TargetDigest ||
		hold.BundleSHA256 != state.HashiCorpFirstStartBundleSHA256 ||
		hold.SeedInventorySHA256 != state.HashiCorpFirstStartSeedSHA256 {
		return fmt.Errorf("%w: first-start activation hold does not match rollout state", ErrMigrationRolloutState)
	}
	if _, err := time.Parse(time.RFC3339, hold.CreatedAt); err != nil {
		return fmt.Errorf("%w: first-start activation hold has an invalid timestamp: %v", clusterauthority.ErrMigrationMismatch, err)
	}
	return nil
}

// waitHashiCorpFirstStartActivation keeps the rollout in target_confirming
// until at least one fresh member has durably completed its local activation
// callback and final ReadBarrier. The callback is leader-only; followers may
// remain held without publishing a completion marker. Publishing a release
// only opens the gate; it is not serving evidence. Every marker that exists is
// still checked on each pass; drifted evidence fails immediately. If no valid
// completion exists, missing evidence keeps the rollout held until the operation
// context expires and then fails closed.
func (r *MigrationRollout) waitHashiCorpFirstStartActivation(ctx context.Context, destinations map[string]string) error {
	waitCtx := ctx
	stop := func() {}
	if r.cfg.OperationTimeout > 0 {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, r.cfg.OperationTimeout)
		stop = cancel
	}
	defer stop()
	if len(destinations) == 0 {
		return fmt.Errorf("%w: first-start activation has no member destinations", ErrMigrationRolloutProof)
	}
	nodes := make([]string, 0, len(destinations))
	for nodeID := range destinations {
		nodes = append(nodes, nodeID)
	}
	sort.Strings(nodes)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		completedCount := 0
		for _, nodeID := range nodes {
			completed, err := clusterauthority.HashiCorpFirstStartActivationCompleted(destinations[nodeID])
			if err != nil {
				return fmt.Errorf("%w: first-start activation completion for member %q: %v", ErrMigrationRolloutProof, nodeID, err)
			}
			if completed {
				completedCount++
			}
		}
		if completedCount != 0 {
			return nil
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("%w: first-start activation completion did not arrive before timeout: %v", ErrMigrationRolloutProof, waitCtx.Err())
		case <-ticker.C:
		}
	}
}

// materializeHashiCorpTargetManifest publishes the operator-validated target
// identity into the prepared Authority directory. AuthorityConfigChecked
// reads only this reserved destination path when selecting the local
// per-member PeerNodeID; keeping the external manifest as the source of truth
// without publishing it would silently fall back to the legacy shared
// identity at process start. PublishHashiCorpTargetManifest is canonical and
// no-replace, so retries are idempotent while a different target is rejected.
func (r *MigrationRollout) materializeHashiCorpTargetManifest(state migrationRolloutState) error {
	if r.cfg.Destination.Engine != clusterauthority.EngineHashiCorpRaft {
		return nil
	}
	var authorityManifest clusterauthority.AuthorityMigrationManifest
	var err error
	if r.hashiCorpFreshAuthorityRootSetConfigured() {
		authorityManifest, err = clusterauthority.ValidateAuthorityMigrationSource(r.cfg.AuthoritySourceDirectory, r.cfg.Destination.Engine)
	} else {
		authorityManifest, err = clusterauthority.LoadAuthorityMigrationManifest(r.cfg.AuthorityDestinationDirectory)
	}
	if err != nil {
		return err
	}
	if authorityManifest.MigrationID != state.AuthorityMigrationID || authorityManifest.Destination != state.Destination {
		return fmt.Errorf("%w: prepared Authority identity differs before HashiCorp target publication", ErrMigrationRolloutState)
	}
	target, err := r.loadHashiCorpTargetManifest(authorityManifest)
	if err != nil {
		return err
	}
	if target.MigrationID != state.HashiCorpTargetID || target.TargetDigest != state.HashiCorpTargetDigest {
		return fmt.Errorf("%w: HashiCorp target identity differs before publication", ErrMigrationRolloutState)
	}
	if r.hashiCorpFirstStartConfigured() {
		destinations, err := r.hashiCorpAuthorityDestinationDirectories(target)
		if err != nil {
			return err
		}
		if err := r.validateHashiCorpAuthorityDestinationManifests(authorityManifest, target); err != nil {
			return err
		}
		nodes := make([]string, 0, len(destinations))
		for nodeID := range destinations {
			nodes = append(nodes, nodeID)
		}
		sort.Strings(nodes)
		for _, nodeID := range nodes {
			path := clusterauthority.HashiCorpTargetManifestPath(destinations[nodeID])
			if err := clusterauthority.PublishHashiCorpTargetManifest(path, target); err != nil {
				return fmt.Errorf("%w: publish first-start target manifest for member %q: %v", ErrMigrationRollout, nodeID, err)
			}
		}
		// Prefer a hold that a previous attempt already published. Its CreatedAt
		// is part of the canonical bytes that the runtime compares with the
		// release, so a retry must reuse it instead of hashing a fresh timestamp.
		hold, found, err := r.loadHashiCorpFirstStartHoldSet(destinations, state, authorityManifest, target)
		if err != nil {
			return err
		}
		if !found {
			if state.HashiCorpFirstStartServingHistory {
				hold, err = clusterauthority.BuildHashiCorpFirstStartActivationHoldWithServingHistory(state.MigrationID, authorityManifest, target,
					state.HashiCorpFirstStartBundleSHA256, state.HashiCorpFirstStartSeedSHA256, time.Now().UTC(), state.AuthorityService)
			} else if state.HashiCorpFirstStartServingHold {
				hold, err = clusterauthority.BuildHashiCorpFirstStartActivationHoldWithServing(state.MigrationID, authorityManifest, target,
					state.HashiCorpFirstStartBundleSHA256, state.HashiCorpFirstStartSeedSHA256, time.Now().UTC(), state.AuthorityService)
			} else {
				hold, err = clusterauthority.BuildHashiCorpFirstStartActivationHold(state.MigrationID, authorityManifest, target,
					state.HashiCorpFirstStartBundleSHA256, state.HashiCorpFirstStartSeedSHA256, time.Now().UTC())
			}
			if err != nil {
				return err
			}
		}
		for _, nodeID := range nodes {
			if err := clusterauthority.PublishHashiCorpFirstStartActivationHold(destinations[nodeID], hold); err != nil {
				return fmt.Errorf("%w: publish first-start activation hold for member %q: %v", ErrMigrationRollout, nodeID, err)
			}
		}
		if state.HashiCorpFirstStartServingHold {
			for _, nodeID := range nodes {
				if err := clusterauthority.PublishHashiCorpFirstStartServingHold(destinations[nodeID], nodeID, state.AuthorityService); err != nil {
					return fmt.Errorf("%w: publish first-start serving hold for member %q: %v", ErrMigrationRollout, nodeID, err)
				}
			}
			// Complete every member binding before the caller persists StartAttempted.
			for _, nodeID := range nodes {
				if _, err := clusterauthority.NewHashiCorpFirstStartServingGate(destinations[nodeID], nodeID, state.AuthorityService); err != nil {
					return fmt.Errorf("%w: verify first-start serving hold for member %q: %v", ErrMigrationRollout, nodeID, err)
				}
			}
		}
		return nil
	}
	if r.hashiCorpConversionReceiptConfigured() {
		destinations, err := r.hashiCorpAuthorityDestinationDirectories(target)
		if err != nil {
			return err
		}
		if err := r.validateHashiCorpAuthorityDestinationManifests(authorityManifest, target); err != nil {
			return err
		}
		nodes := make([]string, 0, len(destinations))
		for nodeID := range destinations {
			nodes = append(nodes, nodeID)
		}
		sort.Strings(nodes)
		for _, nodeID := range nodes {
			if err := clusterauthority.PublishHashiCorpConversionEvidence(destinations[nodeID], authorityManifest, target,
				r.cfg.HashiCorpConversionReceiptPath, r.cfg.HashiCorpTargetInventoryPath); err != nil {
				return fmt.Errorf("%w: publish HashiCorp conversion evidence for member %q: %w", ErrMigrationRollout, nodeID, err)
			}
		}
		return nil
	}
	destinationPath := clusterauthority.HashiCorpTargetManifestPath(r.cfg.AuthorityDestinationDirectory)
	if err := clusterauthority.PublishHashiCorpTargetManifest(destinationPath, target); err != nil {
		return fmt.Errorf("%w: publish HashiCorp target manifest: %w", ErrMigrationRollout, err)
	}
	return nil
}

func (r *MigrationRollout) validateHashiCorpAuthorityDestinationManifests(authority clusterauthority.AuthorityMigrationManifest, target clusterauthority.HashiCorpTargetManifest) error {
	destinations, err := r.hashiCorpAuthorityDestinationDirectories(target)
	if err != nil {
		return err
	}
	if _, err := r.hashiCorpAuthorityQuarantineDirectories(target, destinations); err != nil {
		return err
	}
	nodes := make([]string, 0, len(destinations))
	for nodeID := range destinations {
		nodes = append(nodes, nodeID)
	}
	sort.Strings(nodes)
	for _, nodeID := range nodes {
		manifest, loadErr := clusterauthority.LoadAuthorityMigrationManifest(destinations[nodeID])
		if loadErr != nil {
			return fmt.Errorf("%w: preflight Authority runtime %q: %v", ErrMigrationRollout, nodeID, loadErr)
		}
		if manifest != authority {
			return fmt.Errorf("%w: Authority runtime %q migration differs", ErrMigrationRollout, nodeID)
		}
	}
	return nil
}

// hashiCorpAuthorityDestinationDirectories resolves the explicit runtime
// roots used by receipt promotion. The legacy single-directory form remains
// valid only for a one-member target; multi-member targets must name every
// runtime root so a partial or guessed publication cannot pass startup.
func (r *MigrationRollout) hashiCorpAuthorityDestinationDirectories(target clusterauthority.HashiCorpTargetManifest) (map[string]string, error) {
	configured := r.cfg.HashiCorpAuthorityDestinationDirectories
	if len(configured) == 0 {
		if len(target.Members) != 1 {
			return nil, fmt.Errorf("%w: multi-member HashiCorp receipt promotion requires per-member Authority destination directories", ErrMigrationRollout)
		}
		return map[string]string{target.Members[0].NodeID: r.cfg.AuthorityDestinationDirectory}, nil
	}
	want := make(map[string]struct{}, len(target.Members))
	for _, member := range target.Members {
		want[member.NodeID] = struct{}{}
	}
	if len(configured) != len(want) {
		return nil, fmt.Errorf("%w: Authority destination directory map has %d entries, target has %d members", ErrMigrationRollout, len(configured), len(want))
	}
	seen := make(map[string]string, len(configured))
	resolved := make(map[string]string, len(configured))
	for nodeID := range want {
		directory, ok := configured[nodeID]
		if !ok || strings.TrimSpace(directory) == "" {
			return nil, fmt.Errorf("%w: Authority destination directory missing member %q", ErrMigrationRollout, nodeID)
		}
		absolute, err := filepath.Abs(filepath.Clean(directory))
		if err != nil || absolute == "." || absolute == string(filepath.Separator) {
			return nil, fmt.Errorf("%w: invalid Authority destination directory for member %q", ErrMigrationRollout, nodeID)
		}
		if previous, exists := seen[absolute]; exists {
			return nil, fmt.Errorf("%w: Authority destination directories for %q and %q alias %s", ErrMigrationRollout, previous, nodeID, absolute)
		}
		seen[absolute] = nodeID
		resolved[nodeID] = absolute
	}
	for nodeID := range configured {
		if _, ok := want[nodeID]; !ok {
			return nil, fmt.Errorf("%w: Authority destination directory has unknown member %q", ErrMigrationRollout, nodeID)
		}
	}
	if err := rejectHashiCorpAuthorityPathOverlaps("destination", resolved); err != nil {
		return nil, err
	}
	return resolved, nil
}

func (r *MigrationRollout) hashiCorpAuthorityQuarantineDirectories(target clusterauthority.HashiCorpTargetManifest, destinations map[string]string) (map[string]string, error) {
	configured := r.cfg.HashiCorpAuthorityQuarantineDirectories
	if len(r.cfg.HashiCorpAuthorityDestinationDirectories) == 0 {
		return nil, nil
	}
	if len(configured) != len(destinations) {
		return nil, fmt.Errorf("%w: Authority quarantine map has %d entries, destination map has %d", ErrMigrationRollout, len(configured), len(destinations))
	}
	want := make(map[string]struct{}, len(target.Members))
	for _, member := range target.Members {
		want[member.NodeID] = struct{}{}
	}
	seen := make(map[string]string, len(configured))
	resolved := make(map[string]string, len(configured))
	for nodeID := range want {
		if _, ok := destinations[nodeID]; !ok {
			continue
		}
		path, ok := configured[nodeID]
		if !ok || strings.TrimSpace(path) == "" {
			return nil, fmt.Errorf("%w: Authority quarantine directory missing member %q", ErrMigrationRollout, nodeID)
		}
		absolute, err := filepath.Abs(filepath.Clean(path))
		if err != nil || absolute == "." || absolute == string(filepath.Separator) {
			return nil, fmt.Errorf("%w: invalid Authority quarantine directory for member %q", ErrMigrationRollout, nodeID)
		}
		if previous, exists := seen[absolute]; exists {
			return nil, fmt.Errorf("%w: Authority quarantine directories for %q and %q alias %s", ErrMigrationRollout, previous, nodeID, absolute)
		}
		seen[absolute] = nodeID
		resolved[nodeID] = absolute
		if destination, ok := destinations[nodeID]; ok && filepath.Clean(destination) == absolute {
			return nil, fmt.Errorf("%w: Authority destination and quarantine for %q alias %s", ErrMigrationRollout, nodeID, absolute)
		}
	}
	for nodeID := range configured {
		if _, ok := want[nodeID]; !ok {
			return nil, fmt.Errorf("%w: Authority quarantine directory has unknown member %q", ErrMigrationRollout, nodeID)
		}
	}
	if err := rejectHashiCorpAuthorityPathOverlaps("quarantine", resolved); err != nil {
		return nil, err
	}
	for quarantineNode, quarantinePath := range resolved {
		for destinationNode, destinationPath := range destinations {
			if pathsOverlapEither(quarantinePath, destinationPath) {
				return nil, fmt.Errorf("%w: HashiCorp Authority quarantine path for %q overlaps destination path for %q", ErrMigrationRollout, quarantineNode, destinationNode)
			}
		}
	}
	if r.hashiCorpFreshAuthorityRootSetConfigured() {
		return resolved, nil
	}
	if _, ok := destinations[target.Members[0].NodeID]; ok {
		primary := filepath.Clean(r.cfg.AuthorityDestinationDirectory)
		primaryNode := ""
		for nodeID, destination := range destinations {
			if filepath.Clean(destination) == primary {
				primaryNode = nodeID
				break
			}
		}
		if primaryNode == "" {
			return nil, fmt.Errorf("%w: Authority destination map must include authority destination root", ErrMigrationRollout)
		}
		if filepath.Clean(resolved[primaryNode]) != filepath.Clean(r.cfg.AuthorityQuarantineDirectory) {
			return nil, fmt.Errorf("%w: primary Authority quarantine must equal authority quarantine directory", ErrMigrationRollout)
		}
	}
	return resolved, nil
}

func (r *MigrationRollout) rollbackHashiCorpTargetState(proof MigrationRollbackProof) error {
	return r.rollbackHashiCorpTargetStateForState(migrationRolloutState{}, proof)
}

func (r *MigrationRollout) rollbackHashiCorpTargetStateForState(state migrationRolloutState, proof MigrationRollbackProof) error {
	if r.cfg.Destination.Engine != clusterauthority.EngineHashiCorpRaft {
		return nil
	}
	// A stop or fence failure can leave rollback before the starting phase. In
	// that case no destination inventory or member directory exists yet, so
	// there is no HashiCorp state to quarantine. This no-op is valid only for a
	// durable pre-transfer source configuration; an all-missing target after a
	// transfer attempt (or for a pre-materialized target) is fail-closed.
	if _, err := os.Lstat(r.cfg.HashiCorpTargetInventoryPath); errors.Is(err, os.ErrNotExist) {
		if _, rollbackErr := os.Lstat(r.cfg.HashiCorpTargetRollbackInventoryPath); rollbackErr == nil {
			return clusterauthority.RollbackHashiCorpTargetStateMigration(r.cfg.HashiCorpTargetManifestPath,
				r.cfg.HashiCorpTargetRollbackInventoryPath, r.cfg.HashiCorpTargetStateDirectories, r.cfg.HashiCorpTargetQuarantineDirectory)
		} else if !errors.Is(rollbackErr, os.ErrNotExist) {
			return rollbackErr
		}
		// A fresh first-start seed has only its initializing inventory until
		// Node.Start publishes the completed target inventory. Route that
		// pre-activation state through the seed rollback validator; the target
		// state rollback API deliberately rejects an initializing inventory.
		if r.hashiCorpFirstStartConfigured() {
			if _, seedErr := os.Lstat(r.cfg.HashiCorpFirstStartSeedInventoryPath); seedErr == nil {
				return clusterauthority.RollbackHashiCorpAuthoritySeedState(
					r.cfg.HashiCorpTargetManifestPath, r.cfg.HashiCorpFirstStartSeedInventoryPath,
					r.cfg.HashiCorpTargetStateDirectories, r.cfg.HashiCorpTargetQuarantineDirectory)
			} else if !errors.Is(seedErr, os.ErrNotExist) {
				return seedErr
			}
		}
		for _, directory := range r.cfg.HashiCorpTargetStateDirectories {
			if _, memberErr := os.Lstat(directory); memberErr == nil {
				return clusterauthority.RollbackHashiCorpTargetStateMigration(r.cfg.HashiCorpTargetManifestPath,
					r.cfg.HashiCorpTargetInventoryPath, r.cfg.HashiCorpTargetStateDirectories, r.cfg.HashiCorpTargetQuarantineDirectory)
			} else if !errors.Is(memberErr, os.ErrNotExist) {
				return memberErr
			}
		}
		if state.MigrationID == "" || !r.hashiCorpTargetTransferConfigured() ||
			state.HashiCorpTargetTransferStarted || !hashiCorpEmptyRollbackOriginAllowed(state.RollbackOriginPhase) {
			return fmt.Errorf("%w: empty HashiCorp target is not proven pre-transfer", ErrMigrationRolloutState)
		}
		return nil
	} else if err != nil {
		return err
	}
	target, err := clusterauthority.LoadHashiCorpTargetManifest(r.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		return err
	}
	anyMember, allMembers := false, true
	for _, directory := range r.cfg.HashiCorpTargetStateDirectories {
		if _, memberErr := os.Lstat(directory); memberErr == nil {
			anyMember = true
		} else if !errors.Is(memberErr, os.ErrNotExist) {
			return memberErr
		} else {
			allMembers = false
		}
	}
	if !anyMember {
		inventoryPath := r.cfg.HashiCorpTargetInventoryPath
		if _, rollbackErr := os.Lstat(r.cfg.HashiCorpTargetRollbackInventoryPath); rollbackErr == nil {
			inventoryPath = r.cfg.HashiCorpTargetRollbackInventoryPath
		} else if !errors.Is(rollbackErr, os.ErrNotExist) {
			return rollbackErr
		}
		return clusterauthority.RollbackHashiCorpTargetStateMigration(r.cfg.HashiCorpTargetManifestPath,
			inventoryPath, r.cfg.HashiCorpTargetStateDirectories, r.cfg.HashiCorpTargetQuarantineDirectory)
	}
	if !allMembers {
		if _, rollbackErr := os.Lstat(r.cfg.HashiCorpTargetRollbackInventoryPath); rollbackErr == nil {
			return clusterauthority.RollbackHashiCorpTargetStateMigration(r.cfg.HashiCorpTargetManifestPath,
				r.cfg.HashiCorpTargetRollbackInventoryPath, r.cfg.HashiCorpTargetStateDirectories, r.cfg.HashiCorpTargetQuarantineDirectory)
		} else if !errors.Is(rollbackErr, os.ErrNotExist) {
			return rollbackErr
		}
		if proof.FormatVersion == migrationRollbackProofVersionV2 {
			return clusterauthority.RollbackHashiCorpTargetStateMigration(r.cfg.HashiCorpTargetManifestPath,
				r.cfg.HashiCorpTargetInventoryPath, r.cfg.HashiCorpTargetStateDirectories, r.cfg.HashiCorpTargetQuarantineDirectory)
		}
		return fmt.Errorf("%w: HashiCorp target member set is partially quarantined without rollback inventory", ErrMigrationRolloutProof)
	}
	original, err := clusterauthority.LoadHashiCorpTargetStateInventory(r.cfg.HashiCorpTargetInventoryPath, target)
	if err != nil {
		return err
	}
	created, err := time.Parse(time.RFC3339, original.CreatedAt)
	if err != nil {
		return err
	}
	current, err := clusterauthority.InspectHashiCorpTargetState(target, r.cfg.HashiCorpTargetStateDirectories, created)
	if err != nil {
		return err
	}
	currentDigest, err := clusterauthority.HashiCorpTargetStateInventorySHA256(target, current)
	if err != nil {
		return err
	}
	originalMembers, _ := json.Marshal(original.Members)
	currentMembers, _ := json.Marshal(current.Members)
	membersEqual := bytes.Equal(originalMembers, currentMembers)
	switch proof.FormatVersion {
	case migrationRollbackProofVersionV2:
		if !membersEqual {
			return fmt.Errorf("%w: rollback proof v2 cannot bind changed HashiCorp target inventory", ErrMigrationRolloutProof)
		}
		return clusterauthority.RollbackHashiCorpTargetStateMigration(r.cfg.HashiCorpTargetManifestPath,
			r.cfg.HashiCorpTargetInventoryPath, r.cfg.HashiCorpTargetStateDirectories, r.cfg.HashiCorpTargetQuarantineDirectory)
	case migrationRollbackProofVersion, migrationScopedProofVersion:
		if proof.TargetStateInventorySHA256 != currentDigest {
			return fmt.Errorf("%w: post-run HashiCorp target inventory digest does not match rollback proof", ErrMigrationRolloutProof)
		}
		if err := clusterauthority.PublishHashiCorpTargetStateInventory(r.cfg.HashiCorpTargetRollbackInventoryPath, target, current); err != nil {
			return err
		}
		return clusterauthority.RollbackHashiCorpTargetStateMigration(r.cfg.HashiCorpTargetManifestPath,
			r.cfg.HashiCorpTargetRollbackInventoryPath, r.cfg.HashiCorpTargetStateDirectories, r.cfg.HashiCorpTargetQuarantineDirectory)
	default:
		return fmt.Errorf("%w: unsupported rollback proof version %d", ErrMigrationRolloutProof, proof.FormatVersion)
	}
}

func hashiCorpEmptyRollbackOriginAllowed(phase string) bool {
	switch phase {
	case migrationRolloutPhaseReady, migrationRolloutPhaseStop, migrationRolloutPhaseFence:
		return true
	default:
		return false
	}
}

func (r *MigrationRollout) validateStateConfig(state migrationRolloutState) error {
	if err := r.validateInitializationTransitionConfigBinding(state); err != nil {
		return err
	}
	if err := validateMigrationRolloutAuthorityService(state); err != nil {
		return err
	}
	if state.HashiCorpFirstStartServingHistory != r.cfg.HashiCorpFirstStartServingHistory {
		return fmt.Errorf("%w: first-start serving history policy differs from durable state", ErrMigrationRolloutState)
	}
	if state.HashiCorpFirstStartServingHold != r.cfg.HashiCorpFirstStartServingHold {
		return fmt.Errorf("%w: first-start serving policy differs from durable state", ErrMigrationRolloutState)
	}
	if state.AuthorityService != r.cfg.AuthorityService {
		return fmt.Errorf("%w: Authority service differs from durable state", ErrMigrationRolloutState)
	}
	if state.Format != migrationRolloutFormat || !validMigrationRolloutVersion(state.FormatVersion) || state.MigrationID == "" ||
		state.AuthorityMigrationID == "" || state.NativeMigrationID == "" || state.Destination != r.cfg.Destination {
		return fmt.Errorf("%w: state does not match rollout configuration", ErrMigrationRolloutState)
	}
	if state.HashiCorpTargetRuntimeConfigSHA256 != "" {
		paths := r.cfg.HashiCorpTargetRuntimeConfigPaths
		if len(paths) == 0 {
			return fmt.Errorf("%w: bound target runtime configs are missing", ErrMigrationRolloutState)
		}
		digest, err := hashicorpTargetRuntimeConfigPathsDigest(paths)
		if err != nil {
			return err
		}
		if digest != state.HashiCorpTargetRuntimeConfigSHA256 ||
			r.cfg.HashiCorpTargetRuntimeConfigsRequired != state.HashiCorpTargetRuntimeConfigsRequired ||
			r.cfg.HashiCorpTargetProductionPreflight != state.HashiCorpTargetProductionPreflight {
			return fmt.Errorf("%w: target runtime config binding changed", ErrMigrationRolloutState)
		}
	} else if r.cfg.HashiCorpTargetProductionPreflight || state.HashiCorpTargetProductionPreflight {
		return fmt.Errorf("%w: target production preflight lacks a bound runtime-config set", ErrMigrationRolloutState)
	}
	if (state.HashiCorpPreStartPlanPath == "") != (state.HashiCorpPreStartCheckpointPath == "") {
		return fmt.Errorf("%w: HashiCorp pre-start state paths are incomplete", ErrMigrationRolloutState)
	}
	if (state.HashiCorpMaterializationCheckpointPath == "") != (state.HashiCorpMaterializationCheckpointSHA256 == "") {
		return fmt.Errorf("%w: HashiCorp materialization checkpoint state is incomplete", ErrMigrationRolloutState)
	}
	if state.HashiCorpMaterializationCheckpointPath != "" && state.HashiCorpPreStartPlanPath == "" {
		return fmt.Errorf("%w: HashiCorp materialization checkpoint requires pre-start state", ErrMigrationRolloutState)
	}
	if state.HashiCorpMaterializationCheckpointPath != "" {
		if state.Destination.Engine != clusterauthority.EngineHashiCorpRaft || !migrationRolloutUsesInitializationTransition(state) {
			return fmt.Errorf("%w: HashiCorp materialization checkpoint requires scoped initialization transition", ErrMigrationRolloutState)
		}
		if len(state.HashiCorpMaterializationCheckpointSHA256) != sha256.Size*2 || strings.ToLower(state.HashiCorpMaterializationCheckpointSHA256) != state.HashiCorpMaterializationCheckpointSHA256 {
			return fmt.Errorf("%w: invalid HashiCorp materialization checkpoint digest", ErrMigrationRolloutState)
		}
		if _, err := hex.DecodeString(state.HashiCorpMaterializationCheckpointSHA256); err != nil {
			return fmt.Errorf("%w: invalid HashiCorp materialization checkpoint digest", ErrMigrationRolloutState)
		}
	}
	if state.HashiCorpPreStartPlanPath != "" {
		if state.Destination.Engine != clusterauthority.EngineHashiCorpRaft || !migrationRolloutUsesInitializationTransition(state) || state.HashiCorpPreStartPlanSHA256 == "" {
			return fmt.Errorf("%w: HashiCorp pre-start state requires scoped initialization transition", ErrMigrationRolloutState)
		}
		if len(state.HashiCorpPreStartPlanSHA256) != sha256.Size*2 || strings.ToLower(state.HashiCorpPreStartPlanSHA256) != state.HashiCorpPreStartPlanSHA256 {
			return fmt.Errorf("%w: invalid HashiCorp pre-start plan digest", ErrMigrationRolloutState)
		}
		if _, err := hex.DecodeString(state.HashiCorpPreStartPlanSHA256); err != nil {
			return fmt.Errorf("%w: invalid HashiCorp pre-start plan digest", ErrMigrationRolloutState)
		}
	} else if state.HashiCorpPreStartPlanSHA256 != "" {
		return fmt.Errorf("%w: HashiCorp pre-start digest exists without paths", ErrMigrationRolloutState)
	}
	if err := r.validateHashiCorpPreStartState(state); err != nil {
		return err
	}
	if r.cfg.Destination.Engine == clusterauthority.EngineHashiCorpRaft &&
		(state.HashiCorpTargetID == "" || state.HashiCorpTargetDigest == "") {
		return fmt.Errorf("%w: state lacks HashiCorp target identity", ErrMigrationRolloutState)
	}
	if state.HashiCorpSourceCaptureSHA256 != "" {
		if len(state.HashiCorpSourceCaptureSHA256) != sha256.Size*2 || strings.ToLower(state.HashiCorpSourceCaptureSHA256) != state.HashiCorpSourceCaptureSHA256 {
			return fmt.Errorf("%w: invalid HashiCorp source capture digest", ErrMigrationRolloutState)
		}
		if _, err := hex.DecodeString(state.HashiCorpSourceCaptureSHA256); err != nil {
			return fmt.Errorf("%w: invalid HashiCorp source capture digest", ErrMigrationRolloutState)
		}
	}
	if err := r.validateHashiCorpSourceCaptureForState(state); err != nil {
		return err
	}
	if err := r.validateHashiCorpTargetIdentityForState(state); err != nil {
		return err
	}
	transferConfigured := r.hashiCorpTargetTransferConfigured()
	if transferConfigured && state.HashiCorpSourceDigest == "" {
		return fmt.Errorf("%w: state lacks HashiCorp source inventory digest", ErrMigrationRolloutState)
	}
	if !transferConfigured && state.HashiCorpSourceDigest != "" {
		return fmt.Errorf("%w: rollout config omits HashiCorp source transfer bound by state", ErrMigrationRolloutState)
	}
	if state.HashiCorpTargetTransferStarted && !transferConfigured {
		return fmt.Errorf("%w: state records HashiCorp transfer without source configuration", ErrMigrationRolloutState)
	}
	receiptConfigured := r.hashiCorpConversionReceiptConfigured()
	if state.HashiCorpConversionReceiptRequired != (state.HashiCorpConversionReceiptSHA256 != "") {
		return fmt.Errorf("%w: HashiCorp conversion receipt state is incomplete", ErrMigrationRolloutState)
	}
	if !state.HashiCorpConversionReceiptRequired && state.HashiCorpAuthorityDestinationSHA256 != "" {
		return fmt.Errorf("%w: HashiCorp Authority destination digest exists without conversion receipt", ErrMigrationRolloutState)
	}
	if !state.HashiCorpConversionReceiptRequired && state.HashiCorpAuthorityQuarantineSHA256 != "" {
		return fmt.Errorf("%w: HashiCorp Authority quarantine digest exists without conversion receipt", ErrMigrationRolloutState)
	}
	firstStartConfigured := r.hashiCorpFirstStartConfigured()
	if (state.HashiCorpFirstStartBundleSHA256 == "") != (state.HashiCorpFirstStartSeedSHA256 == "") {
		return fmt.Errorf("%w: HashiCorp first-start evidence state is incomplete", ErrMigrationRolloutState)
	}
	if firstStartConfigured != (state.HashiCorpFirstStartBundleSHA256 != "") {
		return fmt.Errorf("%w: HashiCorp first-start evidence configuration differs from durable state", ErrMigrationRolloutState)
	}
	if !firstStartConfigured && (state.HashiCorpFirstStartBundleSHA256 != "" || state.HashiCorpFirstStartSeedSHA256 != "") {
		return fmt.Errorf("%w: HashiCorp first-start evidence exists without configuration", ErrMigrationRolloutState)
	}
	if firstStartConfigured {
		if len(state.HashiCorpFirstStartBundleSHA256) != sha256.Size*2 || strings.ToLower(state.HashiCorpFirstStartBundleSHA256) != state.HashiCorpFirstStartBundleSHA256 {
			return fmt.Errorf("%w: invalid HashiCorp first-start bundle digest", ErrMigrationRolloutState)
		}
		if len(state.HashiCorpFirstStartSeedSHA256) != sha256.Size*2 || strings.ToLower(state.HashiCorpFirstStartSeedSHA256) != state.HashiCorpFirstStartSeedSHA256 {
			return fmt.Errorf("%w: invalid HashiCorp first-start seed digest", ErrMigrationRolloutState)
		}
		bundle, err := clusterauthority.LoadHashiCorpFirstStartRestoreBundle(r.cfg.HashiCorpFirstStartRestoreBundlePath)
		if err != nil {
			return fmt.Errorf("%w: load HashiCorp first-start bundle: %v", ErrMigrationRolloutState, err)
		}
		raw, err := clusterauthority.MarshalHashiCorpFirstStartRestoreBundle(bundle)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(raw)
		if state.HashiCorpFirstStartBundleSHA256 != hex.EncodeToString(sum[:]) {
			return fmt.Errorf("%w: HashiCorp first-start bundle changed after rollout state", ErrMigrationRolloutState)
		}
		target, err := clusterauthority.LoadHashiCorpTargetManifest(r.cfg.HashiCorpTargetManifestPath)
		if err != nil {
			return fmt.Errorf("%w: load HashiCorp first-start target: %v", ErrMigrationRolloutState, err)
		}
		seed, err := clusterauthority.LoadHashiCorpAuthoritySeedInventory(r.cfg.HashiCorpFirstStartSeedInventoryPath, target)
		if err != nil {
			return fmt.Errorf("%w: load HashiCorp first-start seed: %v", ErrMigrationRolloutState, err)
		}
		seedDigest, err := clusterauthority.HashiCorpAuthoritySeedInventorySHA256(target, seed)
		if err != nil {
			return err
		}
		if state.HashiCorpFirstStartSeedSHA256 != seedDigest {
			return fmt.Errorf("%w: HashiCorp first-start seed inventory changed after rollout state", ErrMigrationRolloutState)
		}
	}
	if state.HashiCorpAuthorityDestinationSHA256 != "" {
		if len(state.HashiCorpAuthorityDestinationSHA256) != sha256.Size*2 || strings.ToLower(state.HashiCorpAuthorityDestinationSHA256) != state.HashiCorpAuthorityDestinationSHA256 {
			return fmt.Errorf("%w: invalid HashiCorp Authority destination digest", ErrMigrationRolloutState)
		}
		if _, err := hex.DecodeString(state.HashiCorpAuthorityDestinationSHA256); err != nil {
			return fmt.Errorf("%w: invalid HashiCorp Authority destination digest", ErrMigrationRolloutState)
		}
	}
	if state.HashiCorpAuthorityQuarantineSHA256 != "" {
		if len(state.HashiCorpAuthorityQuarantineSHA256) != sha256.Size*2 || strings.ToLower(state.HashiCorpAuthorityQuarantineSHA256) != state.HashiCorpAuthorityQuarantineSHA256 {
			return fmt.Errorf("%w: invalid HashiCorp Authority quarantine digest", ErrMigrationRolloutState)
		}
		if _, err := hex.DecodeString(state.HashiCorpAuthorityQuarantineSHA256); err != nil {
			return fmt.Errorf("%w: invalid HashiCorp Authority quarantine digest", ErrMigrationRolloutState)
		}
	}
	if !state.HashiCorpConversionReceiptRequired && state.HashiCorpAuthorityDestinationSHA256 != "" {
		return fmt.Errorf("%w: HashiCorp Authority destination digest exists without conversion receipt", ErrMigrationRolloutState)
	}
	if receiptConfigured != state.HashiCorpConversionReceiptRequired {
		return fmt.Errorf("%w: HashiCorp conversion receipt configuration differs from durable state", ErrMigrationRolloutState)
	}
	if state.HashiCorpConversionReceiptRequired {
		if err := validateHashiCorpAuthorityDestinationPaths(r.cfg.HashiCorpAuthorityDestinationDirectories); err != nil {
			return fmt.Errorf("%w: HashiCorp Authority destination map: %v", ErrMigrationRolloutState, err)
		}
		if len(state.HashiCorpAuthorityDestinationSHA256) != sha256.Size*2 || strings.ToLower(state.HashiCorpAuthorityDestinationSHA256) != state.HashiCorpAuthorityDestinationSHA256 {
			return fmt.Errorf("%w: invalid HashiCorp Authority destination map digest", ErrMigrationRolloutState)
		}
		if _, err := hex.DecodeString(state.HashiCorpAuthorityDestinationSHA256); err != nil {
			return fmt.Errorf("%w: invalid HashiCorp Authority destination map digest", ErrMigrationRolloutState)
		}
		currentDestinationDigest, err := hashicorpAuthorityDestinationDirectoriesDigest(r.cfg.HashiCorpAuthorityDestinationDirectories)
		if err != nil {
			return fmt.Errorf("%w: hash HashiCorp Authority destination map: %v", ErrMigrationRolloutState, err)
		}
		if currentDestinationDigest != state.HashiCorpAuthorityDestinationSHA256 {
			return fmt.Errorf("%w: HashiCorp Authority destination map changed after rollout state", ErrMigrationRolloutState)
		}
		if len(state.HashiCorpAuthorityQuarantineSHA256) != sha256.Size*2 || strings.ToLower(state.HashiCorpAuthorityQuarantineSHA256) != state.HashiCorpAuthorityQuarantineSHA256 {
			return fmt.Errorf("%w: invalid HashiCorp Authority quarantine map digest", ErrMigrationRolloutState)
		}
		if _, err := hex.DecodeString(state.HashiCorpAuthorityQuarantineSHA256); err != nil {
			return fmt.Errorf("%w: invalid HashiCorp Authority quarantine map digest", ErrMigrationRolloutState)
		}
		currentQuarantineDigest, err := hashicorpAuthorityDestinationDirectoriesDigest(r.cfg.HashiCorpAuthorityQuarantineDirectories)
		if err != nil {
			return fmt.Errorf("%w: hash HashiCorp Authority quarantine map: %v", ErrMigrationRolloutState, err)
		}
		if currentQuarantineDigest != state.HashiCorpAuthorityQuarantineSHA256 {
			return fmt.Errorf("%w: HashiCorp Authority quarantine map changed after rollout state", ErrMigrationRolloutState)
		}
		if len(state.HashiCorpConversionReceiptSHA256) != sha256.Size*2 || strings.ToLower(state.HashiCorpConversionReceiptSHA256) != state.HashiCorpConversionReceiptSHA256 {
			return fmt.Errorf("%w: invalid HashiCorp conversion receipt digest", ErrMigrationRolloutState)
		}
		if _, err := hex.DecodeString(state.HashiCorpConversionReceiptSHA256); err != nil {
			return fmt.Errorf("%w: invalid HashiCorp conversion receipt digest", ErrMigrationRolloutState)
		}
		current, err := r.hashiCorpConversionReceiptDigestOnly()
		if err != nil {
			return err
		}
		if current != state.HashiCorpConversionReceiptSHA256 {
			return fmt.Errorf("%w: HashiCorp conversion receipt changed after rollout state", ErrMigrationRolloutState)
		}
	}
	return nil
}

// validateHashiCorpTargetIdentityForState binds the durable rollout state to
// the operator manifest currently named by the configuration. Rollback and
// status must fail before using a replacement manifest to inspect or
// quarantine state; a non-empty state field alone is not an identity check.
func (r *MigrationRollout) validateHashiCorpTargetIdentityForState(state migrationRolloutState) error {
	if r.cfg.Destination.Engine != clusterauthority.EngineHashiCorpRaft {
		return nil
	}
	target, err := clusterauthority.LoadHashiCorpTargetManifest(r.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		return fmt.Errorf("%w: load HashiCorp target manifest for rollout state: %v", ErrMigrationRolloutState, err)
	}
	if target.MigrationID != state.HashiCorpTargetID || target.TargetDigest != state.HashiCorpTargetDigest {
		return fmt.Errorf("%w: HashiCorp target manifest differs from rollout state", ErrMigrationRolloutState)
	}
	return nil
}

func hashicorpAuthorityDestinationDirectoriesDigest(directories map[string]string) (string, error) {
	raw, err := json.Marshal(directories)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func validateHashiCorpAuthorityDestinationPaths(configured map[string]string) error {
	seen := make(map[string]string, len(configured))
	resolved := make(map[string]string, len(configured))
	for nodeID, directory := range configured {
		if strings.TrimSpace(nodeID) == "" || strings.TrimSpace(directory) == "" {
			return fmt.Errorf("%w: Authority destination map contains an empty member or path", ErrMigrationRollout)
		}
		absolute, err := filepath.Abs(filepath.Clean(directory))
		if err != nil || absolute == "." || absolute == string(filepath.Separator) {
			return fmt.Errorf("%w: invalid Authority destination directory for member %q", ErrMigrationRollout, nodeID)
		}
		if previous, exists := seen[absolute]; exists {
			return fmt.Errorf("%w: Authority destination directories for %q and %q alias %s", ErrMigrationRollout, previous, nodeID, absolute)
		}
		seen[absolute] = nodeID
		resolved[nodeID] = absolute
		if err := validateMigrationRolloutPath("HashiCorp Authority destination "+nodeID, absolute); err != nil {
			return err
		}
	}
	if err := rejectHashiCorpAuthorityPathOverlaps("destination", resolved); err != nil {
		return err
	}
	return nil
}

// rejectHashiCorpAuthorityPathOverlaps keeps independently configured member
// roots disjoint. Exact aliases are checked above, but a parent/child pair is
// equally unsafe: publishing or quarantining one member would then mutate the
// other member's root. The low-level Authority root APIs enforce the same
// boundary; keep the rollout preflight fail-closed before any external command
// or per-member publication runs.
func rejectHashiCorpAuthorityPathOverlaps(kind string, paths map[string]string) error {
	nodes := make([]string, 0, len(paths))
	for nodeID := range paths {
		nodes = append(nodes, nodeID)
	}
	sort.Strings(nodes)
	for i, left := range nodes {
		for _, right := range nodes[i+1:] {
			if pathsOverlapEither(paths[left], paths[right]) {
				return fmt.Errorf("%w: HashiCorp Authority %s paths for %q and %q overlap", ErrMigrationRollout, kind, left, right)
			}
		}
	}
	return nil
}

func pathsOverlapEither(left, right string) bool {
	left, right = filepath.Clean(left), filepath.Clean(right)
	leftToRight, leftErr := filepath.Rel(left, right)
	rightToLeft, rightErr := filepath.Rel(right, left)
	return (leftErr == nil && (leftToRight == "." || (leftToRight != ".." && !strings.HasPrefix(leftToRight, ".."+string(filepath.Separator))))) ||
		(rightErr == nil && (rightToLeft == "." || (rightToLeft != ".." && !strings.HasPrefix(rightToLeft, ".."+string(filepath.Separator)))))
}

func (r *MigrationRollout) validateManagedPaths() error {
	return validateMigrationRolloutManagedPaths(r.cfg)
}

func validateMigrationRolloutManagedPaths(cfg MigrationRolloutConfig) error {
	if err := validateMigrationInitializationTransitionPaths(cfg); err != nil {
		return err
	}
	paths := []struct {
		name string
		path string
	}{
		{name: "rollout state", path: cfg.StatePath},
		{name: "meta quiesce evidence", path: cfg.MetaQuiesceEvidencePath},
		{name: "Auth quiesce evidence", path: cfg.AuthQuiesceEvidencePath},
		{name: "native drain evidence", path: cfg.NativeDrainEvidencePath},
		{name: "HashiCorp started rollback plan", path: cfg.HashiCorpStartedRollbackPlanPath},
		{name: "HashiCorp live membership plan", path: cfg.HashiCorpMembershipPlanPath},
	}
	if cfg.Destination.Engine == clusterauthority.EngineHashiCorpRaft {
		paths = append(paths, struct {
			name string
			path string
		}{name: "HashiCorp rollback inventory", path: cfg.HashiCorpTargetRollbackInventoryPath})
		if cfg.HashiCorpSourceMembershipEvidencePath != "" {
			paths = append(paths, struct {
				name string
				path string
			}{name: "HashiCorp source membership evidence", path: cfg.HashiCorpSourceMembershipEvidencePath})
		}
		if cfg.HashiCorpSourceCapturePath != "" {
			paths = append(paths, struct {
				name string
				path string
			}{name: "HashiCorp source capture", path: cfg.HashiCorpSourceCapturePath})
		}
		if cfg.HashiCorpConversionReceiptPath != "" {
			paths = append(paths, struct {
				name string
				path string
			}{name: "HashiCorp conversion receipt", path: cfg.HashiCorpConversionReceiptPath})
		}
		if cfg.HashiCorpFirstStartRestoreBundlePath != "" {
			paths = append(paths, struct {
				name string
				path string
			}{name: "HashiCorp first-start restore bundle", path: cfg.HashiCorpFirstStartRestoreBundlePath})
		}
		if cfg.HashiCorpFirstStartSeedInventoryPath != "" {
			paths = append(paths, struct {
				name string
				path string
			}{name: "HashiCorp first-start seed inventory", path: cfg.HashiCorpFirstStartSeedInventoryPath})
		}
		if cfg.HashiCorpPreStartPlanPath != "" {
			paths = append(paths,
				struct {
					name string
					path string
				}{name: "HashiCorp pre-start plan", path: cfg.HashiCorpPreStartPlanPath},
				struct {
					name string
					path string
				}{name: "HashiCorp pre-start checkpoint", path: cfg.HashiCorpPreStartCheckpointPath})
			if cfg.HashiCorpMaterializationCheckpointPath != "" {
				paths = append(paths, struct {
					name string
					path string
				}{name: "HashiCorp materialization checkpoint", path: cfg.HashiCorpMaterializationCheckpointPath})
			}
		}
		for nodeID, directory := range cfg.HashiCorpAuthorityDestinationDirectories {
			paths = append(paths, struct {
				name string
				path string
			}{name: "HashiCorp Authority destination " + nodeID, path: directory})
		}
		for nodeID, directory := range cfg.HashiCorpAuthorityQuarantineDirectories {
			paths = append(paths, struct {
				name string
				path string
			}{name: "HashiCorp Authority quarantine " + nodeID, path: directory})
		}
		for nodeID, path := range cfg.HashiCorpTargetRuntimeConfigPaths {
			paths = append(paths, struct {
				name string
				path string
			}{name: "HashiCorp target runtime config " + nodeID, path: path})
		}
	}
	for _, item := range paths {
		if item.path == "" {
			continue
		}
		if err := validateMigrationRolloutPath(item.name, item.path); err != nil {
			return err
		}
	}
	return nil
}

func (r *MigrationRollout) runIntentCommand(ctx context.Context, state *migrationRolloutState, phase string, argv []string) error {
	state.Phase = phase
	if err := writeMigrationRolloutState(r.cfg.StatePath, *state); err != nil {
		return err
	}
	return r.runCommand(ctx, *state, argv)
}

func (r *MigrationRollout) runCommand(ctx context.Context, state migrationRolloutState, argv []string) error {
	if err := validateMigrationRolloutCommand("external", argv); err != nil {
		return err
	}
	operation, cancel := context.WithTimeout(ctx, r.cfg.OperationTimeout)
	defer cancel()
	command := exec.CommandContext(operation, argv[0], argv[1:]...)
	prepareMigrationRolloutCommand(command)
	command.Env = r.migrationRolloutCommandEnvironment(state)
	output := &migrationBoundedOutput{limit: 64 << 10}
	command.Stdout, command.Stderr = output, output
	if err := command.Run(); err != nil {
		return fmt.Errorf("%w: command %q: %v: %s", ErrMigrationRollout, argv[0], err, output.String())
	}
	return nil
}

func (r *MigrationRollout) runProofCommand(ctx context.Context, state migrationRolloutState) ([]byte, string, error) {
	if err := validateMigrationRolloutCommand("confirm", r.cfg.ConfirmCommand); err != nil {
		return nil, "", err
	}
	operation, cancel := context.WithTimeout(ctx, r.cfg.OperationTimeout)
	defer cancel()
	command := exec.CommandContext(operation, r.cfg.ConfirmCommand[0], r.cfg.ConfirmCommand[1:]...)
	prepareMigrationRolloutCommand(command)
	command.Env = r.migrationRolloutCommandEnvironment(state)
	stdout := &migrationBoundedOutput{limit: 64 << 10}
	stderr := &migrationBoundedOutput{limit: 64 << 10}
	command.Stdout, command.Stderr = stdout, stderr
	if err := command.Run(); err != nil {
		return nil, "", fmt.Errorf("%w: confirm command %q: %v: %s", ErrMigrationRolloutProof, r.cfg.ConfirmCommand[0], err, boundedCommandOutput(stdout, stderr))
	}
	if stderr.Len() != 0 {
		return nil, "", fmt.Errorf("%w: confirm command wrote stderr: %s", ErrMigrationRolloutProof, stderr.String())
	}
	readbackDigest := ""
	if state.Destination.Engine == clusterauthority.EngineHashiCorpRaft {
		var err error
		_, readbackDigest, err = r.inspectHashiCorpTargetReadback(state)
		if err != nil {
			return nil, "", err
		}
	}
	return append([]byte(nil), stdout.Bytes()...), readbackDigest, nil
}

func (r *MigrationRollout) runRollbackProofCommand(ctx context.Context, state migrationRolloutState) (MigrationRollbackProof, error) {
	if err := validateMigrationRolloutCommand("rollback", r.cfg.RollbackCommand); err != nil {
		return MigrationRollbackProof{}, err
	}
	operation, cancel := context.WithTimeout(ctx, r.cfg.OperationTimeout)
	defer cancel()
	command := exec.CommandContext(operation, r.cfg.RollbackCommand[0], r.cfg.RollbackCommand[1:]...)
	prepareMigrationRolloutCommand(command)
	command.Env = r.migrationRolloutCommandEnvironment(state)
	stdout := &migrationBoundedOutput{limit: 64 << 10}
	stderr := &migrationBoundedOutput{limit: 64 << 10}
	command.Stdout, command.Stderr = stdout, stderr
	if err := command.Run(); err != nil {
		return MigrationRollbackProof{}, fmt.Errorf("%w: rollback command %q: %v: %s", ErrMigrationRollout, r.cfg.RollbackCommand[0], err, boundedCommandOutput(stdout, stderr))
	}
	if stderr.Len() != 0 {
		return MigrationRollbackProof{}, fmt.Errorf("%w: rollback command wrote stderr: %s", ErrMigrationRollout, stderr.String())
	}
	return decodeMigrationRollbackProof(stdout.Bytes())
}

func boundedCommandOutput(stdout, stderr *migrationBoundedOutput) string {
	var output bytes.Buffer
	output.Write(stdout.Bytes())
	output.Write(stderr.Bytes())
	return output.String()
}

func (r *MigrationRollout) quarantineAuthorityDestination(state migrationRolloutState) error {
	if r.hashiCorpConversionReceiptConfigured() && len(r.cfg.HashiCorpAuthorityDestinationDirectories) != 0 {
		return r.quarantineHashiCorpAuthorityDestinations(state)
	}
	if _, err := os.Lstat(r.cfg.AuthorityDestinationDirectory); errors.Is(err, os.ErrNotExist) {
		// The destination is already gone. Only a completed quarantine of the
		// same migration may account for its absence; otherwise a deleted or
		// never-materialized destination would be reported as rolled back.
		if _, err := r.validateQuarantinedAuthority(state); err != nil {
			return fmt.Errorf("%w: Authority destination is absent without a valid quarantine: %v", ErrMigrationRolloutState, err)
		}
		return nil
	} else if err != nil {
		return err
	}
	if _, err := os.Lstat(r.cfg.AuthorityQuarantineDirectory); err == nil {
		return fmt.Errorf("%w: Authority quarantine already exists", ErrMigrationRollout)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	manifest, err := clusterauthority.LoadAuthorityMigrationManifest(r.cfg.AuthorityDestinationDirectory)
	if err != nil {
		return err
	}
	if manifest.MigrationID != state.AuthorityMigrationID {
		return fmt.Errorf("%w: Authority destination migration id differs", ErrMigrationRollout)
	}
	if err := r.validateHashiCorpTargetManifestAt(r.cfg.AuthorityDestinationDirectory, manifest, state); err != nil {
		return err
	}
	manifest, err = clusterauthority.RollbackAuthorityMigration(r.cfg.AuthorityDestinationDirectory, r.cfg.AuthorityQuarantineDirectory)
	if err != nil {
		return err
	}
	if manifest.MigrationID != state.AuthorityMigrationID {
		return fmt.Errorf("%w: Authority rollback migration id differs", ErrMigrationRollout)
	}
	return nil
}

func (r *MigrationRollout) quarantineHashiCorpAuthorityDestinations(state migrationRolloutState) error {
	if r.hashiCorpFreshAuthorityRootSetConfigured() {
		authority, err := r.rollbackFreshAuthorityManifest(state)
		if err != nil {
			return err
		}
		target, err := r.loadHashiCorpTargetManifest(authority)
		if err != nil {
			return err
		}
		destinations, err := r.hashiCorpAuthorityDestinationDirectories(target)
		if err != nil {
			return err
		}
		quarantines, err := r.hashiCorpAuthorityQuarantineDirectories(target, destinations)
		if err != nil {
			return err
		}
		if err := clusterauthority.RollbackHashiCorpAuthorityRootSetToQuarantines(r.cfg.AuthoritySourceDirectory, target, authority, destinations, quarantines); err != nil {
			return fmt.Errorf("%w: rollback fresh HashiCorp Authority roots: %v", ErrMigrationRollout, err)
		}
		return nil
	}
	authority, err := clusterauthority.LoadAuthorityMigrationManifest(r.cfg.AuthorityDestinationDirectory)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, clusterauthority.ErrMigrationRequired) {
		authority, err = r.validateQuarantinedAuthority(state)
	}
	if err != nil {
		return err
	}
	target, err := r.loadHashiCorpTargetManifest(authority)
	if err != nil {
		return err
	}
	destinations, err := r.hashiCorpAuthorityDestinationDirectories(target)
	if err != nil {
		return err
	}
	quarantines, err := r.hashiCorpAuthorityQuarantineDirectories(target, destinations)
	if err != nil {
		return err
	}
	nodes := make([]string, 0, len(destinations))
	for nodeID := range destinations {
		nodes = append(nodes, nodeID)
	}
	sort.Strings(nodes)
	for _, nodeID := range nodes {
		destination, quarantine := destinations[nodeID], quarantines[nodeID]
		if _, statErr := os.Lstat(destination); errors.Is(statErr, os.ErrNotExist) {
			manifest, validateErr := clusterauthority.ValidateQuarantinedAuthorityMigration(quarantine)
			if validateErr != nil {
				return fmt.Errorf("%w: runtime %q absent without valid quarantine: %v", ErrMigrationRolloutState, nodeID, validateErr)
			}
			if manifest.MigrationID != state.AuthorityMigrationID || manifest.Destination != state.Destination {
				return fmt.Errorf("%w: runtime %q quarantine identity differs", ErrMigrationRolloutState, nodeID)
			}
			continue
		} else if statErr != nil {
			return statErr
		}
		if _, statErr := os.Lstat(quarantine); statErr == nil {
			return fmt.Errorf("%w: Authority quarantine for runtime %q already exists", ErrMigrationRollout, nodeID)
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return statErr
		}
		manifest, loadErr := clusterauthority.LoadAuthorityMigrationManifest(destination)
		if loadErr != nil {
			return loadErr
		}
		if manifest.MigrationID != state.AuthorityMigrationID || manifest.Destination != state.Destination {
			return fmt.Errorf("%w: runtime %q migration identity differs", ErrMigrationRollout, nodeID)
		}
		if err := r.validateHashiCorpTargetManifestAt(destination, manifest, state); err != nil {
			return err
		}
		moved, moveErr := clusterauthority.RollbackAuthorityMigration(destination, quarantine)
		if moveErr != nil {
			return moveErr
		}
		if moved.MigrationID != state.AuthorityMigrationID {
			return fmt.Errorf("%w: runtime %q rollback migration id differs", ErrMigrationRollout, nodeID)
		}
	}
	return nil
}

func (r *MigrationRollout) quarantineNativeDestination(state migrationRolloutState) error {
	if _, err := os.Lstat(r.cfg.NativeDestinationDirectory); errors.Is(err, os.ErrNotExist) {
		// As with Authority, an absent destination is only complete when the
		// matching native manifest is already quarantined for this rollout.
		manifestPath := filepath.Join(r.cfg.NativeQuarantineDirectory, nativeMigrationFile)
		manifest, quarantineErr := readNativeMigrationManifest(manifestPath)
		if quarantineErr != nil {
			return fmt.Errorf("%w: native destination is absent without a valid quarantine: %v", ErrMigrationRolloutState, quarantineErr)
		}
		if manifest.MigrationID != state.NativeMigrationID {
			return fmt.Errorf("%w: quarantined native identity differs", ErrMigrationRolloutState)
		}
		if manifest.Phase == nativeMigrationPhaseDone {
			// RollbackNativeMigration renames the verified destination before
			// rewriting its phase. A crash in that window leaves the complete
			// destination at the quarantine path with its committed manifest;
			// verify the bytes and finish the interrupted phase transition.
			if err := verifyNativeDestination(r.cfg.NativeQuarantineDirectory, manifest); err != nil {
				return fmt.Errorf("%w: quarantined native destination differs: %v", ErrMigrationRolloutState, err)
			}
			if err := replaceNativeManifest(manifestPath, manifestWithPhase(manifest, nativeMigrationPhaseRoll)); err != nil {
				return err
			}
			return nil
		}
		if manifest.Phase != nativeMigrationPhaseRoll {
			return fmt.Errorf("%w: quarantined native phase %q is not rollback evidence", ErrMigrationRolloutState, manifest.Phase)
		}
		if err := verifyNativeDestination(r.cfg.NativeQuarantineDirectory, manifest); err != nil {
			return fmt.Errorf("%w: quarantined native destination differs: %v", ErrMigrationRolloutState, err)
		}
		return nil
	} else if err != nil {
		return err
	}
	if _, err := os.Lstat(r.cfg.NativeQuarantineDirectory); err == nil {
		return fmt.Errorf("%w: native quarantine already exists", ErrMigrationRollout)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	manifest, err := readNativeMigrationManifest(filepath.Join(r.cfg.NativeDestinationDirectory, nativeMigrationFile))
	if err != nil {
		return err
	}
	if manifest.MigrationID != state.NativeMigrationID {
		return fmt.Errorf("%w: native destination migration id differs", ErrMigrationRollout)
	}
	manifest, err = RollbackNativeMigration(r.cfg.NativeDestinationDirectory, r.cfg.NativeQuarantineDirectory)
	if err != nil {
		return err
	}
	if manifest.MigrationID != state.NativeMigrationID {
		return fmt.Errorf("%w: native rollback migration id differs", ErrMigrationRollout)
	}
	return nil
}

func (r *MigrationRollout) migrationRolloutEnvironment(state migrationRolloutState) []string {
	override := []string{
		"CPFS_MIGRATION_ID=" + state.MigrationID,
		"CPFS_MIGRATION_AUTHORITY_SERVICE=" + state.AuthorityService,
		"CPFS_MIGRATION_PHASE=" + state.Phase,
		"CPFS_MIGRATION_AUTHORITY_ID=" + state.AuthorityMigrationID,
		"CPFS_MIGRATION_NATIVE_ID=" + state.NativeMigrationID,
		"CPFS_MIGRATION_DESTINATION_ENGINE=" + string(state.Destination.Engine),
		fmt.Sprintf("CPFS_MIGRATION_DESTINATION_VERSION=%d", state.Destination.Version),
		"CPFS_MIGRATION_META_QUIESCE_EVIDENCE_PATH=" + r.cfg.MetaQuiesceEvidencePath,
		"CPFS_MIGRATION_AUTH_QUIESCE_EVIDENCE_PATH=" + r.cfg.AuthQuiesceEvidencePath,
		"CPFS_MIGRATION_NATIVE_DRAIN_EVIDENCE_PATH=" + r.cfg.NativeDrainEvidencePath,
		"CPFS_MIGRATION_HASHICORP_ROLLBACK_INVENTORY_PATH=" + r.cfg.HashiCorpTargetRollbackInventoryPath,
	}
	if state.Destination.Engine == clusterauthority.EngineHashiCorpRaft {
		directories, err := json.Marshal(r.cfg.HashiCorpTargetStateDirectories)
		if err == nil {
			override = append(override,
				"CPFS_MIGRATION_HASHICORP_TARGET_MANIFEST_PATH="+r.cfg.HashiCorpTargetManifestPath,
				"CPFS_MIGRATION_HASHICORP_TARGET_STATE_DIRECTORIES_JSON="+string(directories),
				"CPFS_MIGRATION_HASHICORP_CONVERSION_RECEIPT_PATH="+r.cfg.HashiCorpConversionReceiptPath)
		}
		if destinations, marshalErr := json.Marshal(r.cfg.HashiCorpAuthorityDestinationDirectories); marshalErr == nil {
			override = append(override, "CPFS_MIGRATION_HASHICORP_AUTHORITY_DESTINATION_DIRECTORIES_JSON="+string(destinations))
		}
		if quarantines, marshalErr := json.Marshal(r.cfg.HashiCorpAuthorityQuarantineDirectories); marshalErr == nil {
			override = append(override, "CPFS_MIGRATION_HASHICORP_AUTHORITY_QUARANTINE_DIRECTORIES_JSON="+string(quarantines))
		}
	}
	return override
}

func (r *MigrationRollout) migrationRolloutCommandEnvironment(state migrationRolloutState) []string {
	override := r.migrationRolloutEnvironment(state)
	managed := make(map[string]struct{}, len(override))
	for _, entry := range override {
		key, _, _ := strings.Cut(entry, "=")
		managed[key] = struct{}{}
	}
	environment := make([]string, 0, len(os.Environ())+len(override))
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if _, ok := managed[key]; ok {
			continue
		}
		environment = append(environment, entry)
	}
	return append(environment, override...)
}

func (r *MigrationRollout) validateEvidenceFiles(state migrationRolloutState, nativePhase string, expectedSource clusterauthority.MigrationCut, evidence MigrationEvidenceDigests) error {
	if err := validateMigrationRolloutAuthorityService(state); err != nil {
		return fmt.Errorf("%w: %v", ErrMigrationRolloutProof, err)
	}
	if err := validateMigrationEvidenceDigestsForService(evidence, state.AuthorityService); err != nil {
		return err
	}
	paths := map[string]string{
		"meta_quiesce_sha256": r.cfg.MetaQuiesceEvidencePath,
		"auth_quiesce_sha256": r.cfg.AuthQuiesceEvidencePath,
		"native_drain_sha256": r.cfg.NativeDrainEvidencePath,
	}
	digests := map[string]string{
		"meta_quiesce_sha256": evidence.MetaQuiesce,
		"auth_quiesce_sha256": evidence.AuthQuiesce,
		"native_drain_sha256": evidence.NativeDrain,
	}
	if state.AuthorityService == "auth" {
		delete(paths, "meta_quiesce_sha256")
	}
	if state.AuthorityService == "meta" {
		delete(paths, "auth_quiesce_sha256")
	}
	for name, path := range paths {
		if err := validateMigrationRolloutPath(name, path); err != nil {
			return fmt.Errorf("%w: %s", ErrMigrationRolloutProof, err)
		}
		raw, err := readMigrationEvidenceFile(path)
		if err != nil {
			return fmt.Errorf("%w: read %s evidence file: %v", ErrMigrationRolloutProof, name, err)
		}
		switch name {
		case "meta_quiesce_sha256", "auth_quiesce_sha256":
			kind := migrationEvidenceKindMeta
			if name == "auth_quiesce_sha256" {
				kind = migrationEvidenceKindAuth
			}
			if err := validateMigrationAdminEvidence(raw, state, expectedSource, kind); err != nil {
				return fmt.Errorf("%w: %s evidence record: %v", ErrMigrationRolloutProof, name, err)
			}
		case "native_drain_sha256":
			if err := validateMigrationDrainEvidence(raw, state, nativePhase); err != nil {
				return fmt.Errorf("%w: %s evidence record: %v", ErrMigrationRolloutProof, name, err)
			}
		}
		sum := sha256.Sum256(raw)
		if got := hex.EncodeToString(sum[:]); got != digests[name] {
			return fmt.Errorf("%w: %s evidence digest does not match proof", ErrMigrationRolloutProof, name)
		}
	}
	return nil
}

// validateFenceEvidence is the pre-start gate. A successful external Fence
// command is only an invocation result; Meta and Auth must each publish a
// canonical, source-cut-bound fence response before the target start intent is
// durable. Native drain remains a target-confirming proof and is deliberately
// not accepted here.
func (r *MigrationRollout) validateFenceEvidence(state migrationRolloutState, expectedSource clusterauthority.MigrationCut) error {
	if err := validateMigrationRolloutAuthorityService(state); err != nil {
		return fmt.Errorf("%w: %v", ErrMigrationRolloutProof, err)
	}
	for name, kindPath := range map[string]struct {
		path string
		kind string
	}{
		"meta": {path: r.cfg.MetaQuiesceEvidencePath, kind: migrationEvidenceKindMeta},
		"auth": {path: r.cfg.AuthQuiesceEvidencePath, kind: migrationEvidenceKindAuth},
	} {
		if state.AuthorityService != "" && name != state.AuthorityService {
			continue
		}
		if err := validateMigrationRolloutPath(name+" quiesce evidence", kindPath.path); err != nil {
			return fmt.Errorf("%w: %s", ErrMigrationRolloutProof, err)
		}
		raw, err := readMigrationEvidenceFile(kindPath.path)
		if err != nil {
			return fmt.Errorf("%w: read %s fence evidence: %v", ErrMigrationRolloutProof, name, err)
		}
		if err := validateMigrationAdminEvidence(raw, state, expectedSource, kindPath.kind); err != nil {
			return fmt.Errorf("%w: %s fence evidence: %v", ErrMigrationRolloutProof, name, err)
		}
	}
	return nil
}

func validateMigrationAdminEvidence(raw []byte, state migrationRolloutState, expectedSource clusterauthority.MigrationCut, kind string) error {
	if bytes.HasSuffix(raw, []byte("\n")) {
		raw = bytes.TrimSuffix(raw, []byte("\n"))
	}
	if len(raw) == 0 {
		return errors.New("must be one canonical JSON object")
	}
	if err := rejectDuplicateNativeJSONKeys(raw); err != nil {
		return fmt.Errorf("duplicate or malformed JSON: %v", err)
	}
	var evidence MigrationFenceEvidence
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&evidence); err != nil {
		return fmt.Errorf("decode response envelope: %v", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("response envelope has trailing data")
	}
	canonical, err := json.Marshal(evidence)
	if err != nil || !bytes.Equal(raw, canonical) {
		return errors.New("response envelope is not canonical JSON")
	}
	if evidence.Format != migrationFenceEvidenceFormat || evidence.FormatVersion != migrationFenceEvidenceVersion ||
		evidence.Kind != kind || evidence.Phase != migrationRolloutPhaseFence || evidence.MigrationID != state.MigrationID ||
		evidence.AuthorityMigrationID != state.AuthorityMigrationID || evidence.NativeMigrationID != state.NativeMigrationID ||
		evidence.Destination != state.Destination {
		return errors.New("response envelope identity, kind, phase or destination is invalid")
	}
	return validateMigrationAdminResponse(evidence.Response, state, expectedSource, kind)
}

func validateMigrationAdminResponse(result clusterauthority.MigrationAdminResult, state migrationRolloutState, expectedSource clusterauthority.MigrationCut, kind string) error {
	if result.Fence == nil {
		return errors.New("response has no durable fence")
	}
	fence := result.Fence
	if fence.Format != "compactfs-authority-migration-fence" || fence.FormatVersion != 1 ||
		fence.MigrationID != state.MigrationID || fence.AuthorityMigrationID != state.AuthorityMigrationID ||
		fence.NativeMigrationID != state.NativeMigrationID || fence.Destination != state.Destination ||
		fence.Source != expectedSource || fence.Source != result.StableCut ||
		result.ProofVersion != clusterauthority.MigrationProofVersion || !result.Quiesced {
		return errors.New("response fence, stable cut or quiesce proof is not bound to rollout")
	}
	quiesce := bytes.TrimSpace(result.QuiesceEvidence)
	if len(quiesce) == 0 || bytes.Equal(quiesce, []byte("null")) || !json.Valid(quiesce) {
		return errors.New("response has no valid quiesce evidence")
	}
	if err := validateMigrationQuiesceEvidence(quiesce, expectedSource, kind); err != nil {
		return err
	}
	if kind == migrationEvidenceKindAuth {
		var proof clusterauth.QuiesceProof
		if err := json.Unmarshal(quiesce, &proof); err != nil {
			// validateMigrationQuiesceEvidence already decoded the canonical
			// payload; retain a bound error if the representation changes.
			return fmt.Errorf("decode Auth quiesce proof sequence: %v", err)
		}
		sequence, ok := result.DomainApplied["auth"]
		if !ok || proof.Sequence != sequence {
			return errors.New("Auth quiesce proof sequence is not bound to the Authority watermark")
		}
	}
	return nil
}

// validateMigrationQuiesceEvidence validates the concrete proof emitted by
// the Meta Files or Auth service. A valid JSON object alone is insufficient:
// accepting an opaque payload would let a stale/manual evidence file satisfy
// the rollout fence while the local mutation barrier was never held.
func validateMigrationQuiesceEvidence(raw []byte, expectedSource clusterauthority.MigrationCut, kind string) error {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return errors.New("quiesce evidence must be one canonical JSON object")
	}
	if err := rejectDuplicateNativeJSONKeys(raw); err != nil {
		return fmt.Errorf("quiesce evidence has duplicate or malformed JSON: %v", err)
	}
	decodeCanonical := func(dst any) error {
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(dst); err != nil {
			return fmt.Errorf("decode quiesce evidence: %v", err)
		}
		if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
			return errors.New("quiesce evidence has trailing data")
		}
		canonical, err := json.Marshal(dst)
		if err != nil || !bytes.Equal(raw, canonical) {
			return errors.New("quiesce evidence is not canonical JSON")
		}
		return nil
	}
	switch kind {
	case migrationEvidenceKindMeta:
		var proof clusterfiles.QuiesceProof
		if err := decodeCanonical(&proof); err != nil {
			return err
		}
		// Authority's source NodeID is the physical replica identity (for
		// example, meta-a), while Files.QuiesceProof carries the stable Meta
		// service identity (for example, meta). The rollout cut does not carry
		// that separate service ID, so bind the cluster and require a non-empty
		// service identity rather than comparing the two different namespaces.
		if proof.Version != clusterfiles.QuiesceProofVersion || proof.ClusterID != expectedSource.ClusterID || proof.NodeID == "" || len(proof.Namespaces) == 0 {
			return errors.New("Meta quiesce proof is not bound to the source service")
		}
		seen := make(map[string]struct{}, len(proof.Namespaces))
		for _, namespace := range proof.Namespaces {
			if namespace.NamespaceID == "" || namespace.MetadataInstance == "" || namespace.MutationOps != 0 {
				return errors.New("Meta quiesce proof is not drained")
			}
			if _, ok := seen[namespace.NamespaceID]; ok {
				return errors.New("Meta quiesce proof contains duplicate namespaces")
			}
			seen[namespace.NamespaceID] = struct{}{}
		}
		return nil
	case migrationEvidenceKindAuth:
		var proof clusterauth.QuiesceProof
		if err := decodeCanonical(&proof); err != nil {
			return err
		}
		if proof.Version != clusterauth.QuiesceProofVersion || proof.ClusterID != expectedSource.ClusterID || proof.NodeID != clusterauth.NodeID || proof.Epoch != expectedSource.Epoch || proof.Incarnation == "" || proof.Incarnation != expectedSource.Incarnation {
			return errors.New("Auth quiesce proof is not bound to the source service")
		}
		return nil
	default:
		return errors.New("unknown quiesce evidence kind")
	}
}

func validateMigrationDrainEvidence(raw []byte, state migrationRolloutState, phase string) error {
	if phase != migrationRolloutPhaseTarget && phase != migrationRolloutPhaseRoll {
		return errors.New("native evidence phase is invalid")
	}
	if err := rejectDuplicateNativeJSONKeys(raw); err != nil {
		return fmt.Errorf("duplicate or malformed JSON: %v", err)
	}
	var evidence MigrationDrainEvidence
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&evidence); err != nil {
		return fmt.Errorf("decode record: %v", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("record has trailing data")
	}
	canonical, err := json.Marshal(evidence)
	if err != nil || !bytes.Equal(raw, canonical) {
		return errors.New("record is not canonical JSON")
	}
	payload := bytes.TrimSpace(evidence.Payload)
	if evidence.Format != migrationDrainEvidenceFormat || evidence.FormatVersion != migrationDrainEvidenceVersion ||
		evidence.Kind != migrationEvidenceKindNative || evidence.Phase != phase ||
		evidence.MigrationID != state.MigrationID || evidence.AuthorityMigrationID != state.AuthorityMigrationID ||
		evidence.NativeMigrationID != state.NativeMigrationID || evidence.Destination != state.Destination || !evidence.Drained ||
		len(payload) == 0 || bytes.Equal(payload, []byte("null")) || !json.Valid(payload) {
		return errors.New("record identity, phase, destination or drained state is invalid")
	}
	return nil
}

func validateMigrationRolloutCommand(name string, argv []string) error {
	if len(argv) == 0 || argv[0] == "" {
		return fmt.Errorf("%w: %s command is required", ErrMigrationRollout, name)
	}
	switch filepath.Base(argv[0]) {
	case "sh", "bash", "dash", "zsh", "fish", "cmd", "powershell", "true", "false", "echo":
		return fmt.Errorf("%w: %s command cannot be a shell or proof stub", ErrMigrationRollout, name)
	}
	if err := validateProcessExecutable(argv[0]); err != nil {
		return fmt.Errorf("%w: %s command executable is invalid: %v", ErrMigrationRollout, name, err)
	}
	return nil
}

func validateMigrationTargetProof(proof MigrationTargetProof, state migrationRolloutState) error {
	if migrationRolloutUsesInitializationTransition(state) {
		return validateMigrationInitializationTransitionProof(proof, state)
	}
	if proof.HashiCorpActivationIntentSHA256 != "" || proof.HashiCorpInitializationTransitionSHA256 != "" || proof.HashiCorpServingReleasePlanSHA256 != "" {
		return fmt.Errorf("%w: legacy proof cannot carry initialization transition fields", ErrMigrationRolloutProof)
	}
	if err := validateMigrationProofAuthorityService(proof.FormatVersion, proof.AuthorityService, state); err != nil {
		return err
	}
	if proof.Format != migrationProofFormat ||
		proof.MigrationID != state.MigrationID ||
		proof.AuthorityMigrationID != state.AuthorityMigrationID || proof.NativeMigrationID != state.NativeMigrationID ||
		proof.Destination != state.Destination || proof.AcceptedWrites != 0 || strings.TrimSpace(proof.TargetIdentity) == "" {
		return fmt.Errorf("%w: proof identity, destination or accepted_writes is invalid", ErrMigrationRolloutProof)
	}
	if state.Destination.Engine == clusterauthority.EngineHashiCorpRaft {
		if proof.FormatVersion != migrationProofVersion && proof.FormatVersion != migrationScopedProofVersion {
			return fmt.Errorf("%w: HashiCorp target proof requires legacy v3 or scoped v4", ErrMigrationRolloutProof)
		}
		if err := validateSHA256Digest("target_state_inventory_sha256", proof.TargetStateInventorySHA256); err != nil {
			return err
		}
	} else if proof.TargetStateInventorySHA256 != "" {
		if err := validateSHA256Digest("target_state_inventory_sha256", proof.TargetStateInventorySHA256); err != nil {
			return err
		}
	}
	if err := validateMigrationEvidenceDigestsForService(proof.Evidence, state.AuthorityService); err != nil {
		return err
	}
	return nil
}

func validateSHA256Digest(name, value string) error {
	if len(value) != sha256.Size*2 || strings.ToLower(value) != value {
		return fmt.Errorf("%w: %s must be lowercase SHA-256", ErrMigrationRolloutProof, name)
	}
	if _, err := hex.DecodeString(value); err != nil {
		return fmt.Errorf("%w: %s is not hexadecimal SHA-256", ErrMigrationRolloutProof, name)
	}
	return nil
}

func validateMigrationRollbackProof(proof MigrationRollbackProof, state migrationRolloutState) error {
	if err := validateMigrationProofAuthorityService(proof.FormatVersion, proof.AuthorityService, state); err != nil {
		return err
	}
	if proof.Format != migrationRollbackProofFormat ||
		proof.MigrationID != state.MigrationID || proof.AuthorityMigrationID != state.AuthorityMigrationID ||
		proof.NativeMigrationID != state.NativeMigrationID || proof.Destination != state.Destination ||
		proof.AcceptedWrites != 0 || proof.TargetServing || strings.TrimSpace(proof.TargetIdentity) == "" {
		return fmt.Errorf("%w: rollback proof identity, serving state or accepted_writes is invalid", ErrMigrationRolloutProof)
	}
	if err := validateMigrationEvidenceDigestsForService(proof.Evidence, state.AuthorityService); err != nil {
		return err
	}
	if proof.FormatVersion == migrationRollbackProofVersionV2 && proof.TargetStateInventorySHA256 != "" {
		return fmt.Errorf("%w: rollback proof v2 cannot carry post-run target inventory digest", ErrMigrationRolloutProof)
	}
	if proof.TargetStateInventorySHA256 != "" {
		if len(proof.TargetStateInventorySHA256) != sha256.Size*2 || strings.ToLower(proof.TargetStateInventorySHA256) != proof.TargetStateInventorySHA256 {
			return fmt.Errorf("%w: invalid post-run target inventory digest", ErrMigrationRolloutProof)
		}
		if _, err := hex.DecodeString(proof.TargetStateInventorySHA256); err != nil {
			return fmt.Errorf("%w: invalid post-run target inventory digest", ErrMigrationRolloutProof)
		}
	}
	return nil
}

// validateMigrationAuthorityEvidencePaths keeps a single-bundle service scope
// explicit. An unused service file is forbidden rather than silently ignored.
func validateMigrationAuthorityEvidencePaths(cfg MigrationRolloutConfig) error {
	switch cfg.AuthorityService {
	case "":
		if cfg.MetaQuiesceEvidencePath == "" || cfg.AuthQuiesceEvidencePath == "" {
			return fmt.Errorf("%w: legacy rollout requires Meta and Auth evidence paths", ErrMigrationRollout)
		}
	case "meta":
		if cfg.MetaQuiesceEvidencePath == "" || cfg.AuthQuiesceEvidencePath != "" {
			return fmt.Errorf("%w: Meta-scoped rollout requires only Meta quiesce evidence", ErrMigrationRollout)
		}
	case "auth":
		if cfg.AuthQuiesceEvidencePath == "" || cfg.MetaQuiesceEvidencePath != "" {
			return fmt.Errorf("%w: Auth-scoped rollout requires only Auth quiesce evidence", ErrMigrationRollout)
		}
	default:
		return fmt.Errorf("%w: Authority service must be empty, meta or auth", ErrMigrationRollout)
	}
	return nil
}

func validateMigrationRolloutAuthorityService(state migrationRolloutState) error {
	if state.FormatVersion == migrationRolloutScopedVersion || state.FormatVersion == migrationRolloutServingHoldVersion || state.FormatVersion == migrationRolloutServingHistoryVersion || migrationRolloutHasInitializationTransition(state.FormatVersion) {
		if state.AuthorityService != "meta" && state.AuthorityService != "auth" {
			return fmt.Errorf("%w: scoped state requires meta or auth Authority service", ErrMigrationRolloutState)
		}
	} else if state.AuthorityService != "" {
		return fmt.Errorf("%w: legacy state cannot carry an Authority service", ErrMigrationRolloutState)
	}
	return nil
}

func validateMigrationProofAuthorityService(version uint32, service string, state migrationRolloutState) error {
	if err := validateMigrationRolloutAuthorityService(state); err != nil {
		return fmt.Errorf("%w: %v", ErrMigrationRolloutProof, err)
	}
	if state.AuthorityService == "" {
		if service != "" || (version != migrationProofVersionV2 && version != migrationProofVersion) {
			return fmt.Errorf("%w: legacy state requires unscoped proof v2 or v3", ErrMigrationRolloutProof)
		}
	} else if version != migrationScopedProofVersion || service != state.AuthorityService {
		return fmt.Errorf("%w: scoped proof v4 Authority service differs from durable state", ErrMigrationRolloutProof)
	}
	return nil
}

func validateMigrationEvidenceDigestsForService(evidence MigrationEvidenceDigests, service string) error {
	if service == "" {
		return validateMigrationEvidenceDigests(evidence)
	}
	selected, unused := evidence.MetaQuiesce, evidence.AuthQuiesce
	if service == "auth" {
		selected, unused = evidence.AuthQuiesce, evidence.MetaQuiesce
	} else if service != "meta" {
		return fmt.Errorf("%w: unknown Authority service", ErrMigrationRolloutProof)
	}
	if unused != "" {
		return fmt.Errorf("%w: unused service evidence digest must be empty", ErrMigrationRolloutProof)
	}
	if err := validateSHA256Digest(service+"_quiesce_sha256", selected); err != nil {
		return err
	}
	return validateSHA256Digest("native_drain_sha256", evidence.NativeDrain)
}

func validateMigrationEvidenceDigests(evidence MigrationEvidenceDigests) error {
	for name, value := range map[string]string{
		"meta_quiesce_sha256": evidence.MetaQuiesce,
		"auth_quiesce_sha256": evidence.AuthQuiesce,
		"native_drain_sha256": evidence.NativeDrain,
	} {
		if len(value) != migrationEvidenceDigestBytes*2 || strings.ToLower(value) != value {
			return fmt.Errorf("%w: %s must be lowercase SHA-256", ErrMigrationRolloutProof, name)
		}
		if _, err := hex.DecodeString(value); err != nil {
			return fmt.Errorf("%w: %s is not hexadecimal SHA-256", ErrMigrationRolloutProof, name)
		}
	}
	return nil
}

func decodeMigrationTargetProof(raw []byte) (MigrationTargetProof, error) {
	var proof MigrationTargetProof
	if len(raw) == 0 || int64(len(raw)) > migrationRolloutMaxBytes {
		return proof, fmt.Errorf("%w: proof size is outside 1..%d", ErrMigrationRolloutProof, migrationRolloutMaxBytes)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&proof); err != nil {
		return proof, fmt.Errorf("%w: decode proof: %v", ErrMigrationRolloutProof, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return proof, fmt.Errorf("%w: proof has trailing data", ErrMigrationRolloutProof)
	}
	canonical, err := json.Marshal(proof)
	if err != nil || !bytes.Equal(raw, canonical) {
		return proof, fmt.Errorf("%w: proof is not canonical JSON", ErrMigrationRolloutProof)
	}
	return proof, nil
}

func decodeMigrationRollbackProof(raw []byte) (MigrationRollbackProof, error) {
	var proof MigrationRollbackProof
	if len(raw) == 0 || int64(len(raw)) > migrationRolloutMaxBytes {
		return proof, fmt.Errorf("%w: rollback proof size is outside 1..%d", ErrMigrationRolloutProof, migrationRolloutMaxBytes)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&proof); err != nil {
		return proof, fmt.Errorf("%w: decode rollback proof: %v", ErrMigrationRolloutProof, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return proof, fmt.Errorf("%w: rollback proof has trailing data", ErrMigrationRolloutProof)
	}
	canonical, err := json.Marshal(proof)
	if err != nil || !bytes.Equal(raw, canonical) {
		return proof, fmt.Errorf("%w: rollback proof is not canonical JSON", ErrMigrationRolloutProof)
	}
	return proof, nil
}

func readMigrationRolloutState(path string) (migrationRolloutState, bool, error) {
	var state migrationRolloutState
	if err := validateMigrationRolloutPath("rollout state", path); err != nil {
		return state, false, fmt.Errorf("%w: %v", ErrMigrationRolloutState, err)
	}
	raw, err := readMigrationEvidenceFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return state, false, nil
	}
	if err != nil {
		return state, false, fmt.Errorf("%w: read state file: %v", ErrMigrationRolloutState, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&state); err != nil {
		return state, false, fmt.Errorf("%w: decode state: %v", ErrMigrationRolloutState, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return state, false, fmt.Errorf("%w: state has trailing data", ErrMigrationRolloutState)
	}
	// State versions before v3 had no start_attempted field.  A legacy state
	// that already reached target confirmation or serving necessarily passed
	// the external StartCommand, so restore that fact before validating the v3
	// phase/marker invariant.  Keep canonical validation against the decoded
	// legacy object below so adding the inferred field does not reject an old
	// canonical state file.
	legacyState := state
	normalizeMigrationRolloutStartAttempt(&state)
	if err := validateMigrationRolloutState(state); err != nil {
		return state, false, err
	}
	canonical, err := json.Marshal(legacyState)
	if err != nil || !bytes.Equal(raw, canonical) {
		return state, false, fmt.Errorf("%w: state is not canonical JSON", ErrMigrationRolloutState)
	}
	return state, true, nil
}

// normalizeMigrationRolloutStartAttempt restores the v3 marker's historical
// meaning when reading a v1/v2 state.  Those versions had no marker, but their
// target_confirming and serving phases were only written after StartCommand.
// A pre-start or starting state remains unmarked because its old durable
// intent cannot prove whether the command ran; the existing v1/v2 resume
// behavior is preserved and v3 never infers an attempt for those phases.
func normalizeMigrationRolloutStartAttempt(state *migrationRolloutState) {
	if state.FormatVersion < migrationRolloutVersion &&
		(state.Phase == migrationRolloutPhaseTarget || state.Phase == migrationRolloutPhaseServe) {
		state.StartAttempted = true
	}
}

func validateMigrationRolloutState(state migrationRolloutState) error {
	if err := validateMigrationInitializationTransitionState(state); err != nil {
		return err
	}
	usesTransition := migrationRolloutUsesInitializationTransition(state)
	runtimeOnlyPolicy := (state.FormatVersion == migrationRolloutTargetRuntimeConfigVersion || state.FormatVersion == migrationRolloutTargetProductionVersion) &&
		state.HashiCorpInitializationTransition == nil
	if runtimeOnlyPolicy {
		// v12/v13 can bind target runtime identity independently of the v7/v11
		// first-start policies. If one policy is present, both must describe
		// the same legacy held rollout; an independent runtime binding carries
		// neither. A transition-bearing v12/v13 remains strict below.
		if state.HashiCorpFirstStartServingHold != state.HashiCorpFirstStartServingHistory {
			return fmt.Errorf("%w: v12/v13 legacy serving policy is incomplete", ErrMigrationRolloutState)
		}
	} else if state.HashiCorpFirstStartServingHold != (state.FormatVersion == migrationRolloutServingHoldVersion || state.FormatVersion == migrationRolloutServingHistoryVersion || usesTransition) {
		return fmt.Errorf("%w: serving hold requires explicit state version 6, 7, 8, 11 or transition-bearing 12/13", ErrMigrationRolloutState)
	} else if state.HashiCorpFirstStartServingHistory != (state.FormatVersion == migrationRolloutServingHistoryVersion || usesTransition) {
		return fmt.Errorf("%w: serving history requires explicit state version 7, 8, 11 or transition-bearing 12/13", ErrMigrationRolloutState)
	}
	if state.HashiCorpFirstStartServingHold && (state.Destination.Engine != clusterauthority.EngineHashiCorpRaft || !state.HashiCorpConversionReceiptRequired || state.HashiCorpFirstStartBundleSHA256 == "" || state.HashiCorpFirstStartSeedSHA256 == "") {
		return fmt.Errorf("%w: serving-held state requires complete first-start receipt evidence", ErrMigrationRolloutState)
	}
	if state.HashiCorpFirstStartServingHold && state.Phase == migrationRolloutPhaseServe && !usesTransition {
		return fmt.Errorf("%w: serving-held state cannot use a legacy target proof to authorize service", ErrMigrationRolloutState)
	}
	if err := validateMigrationRolloutAuthorityService(state); err != nil {
		return err
	}
	if state.Format != migrationRolloutFormat || !validMigrationRolloutVersion(state.FormatVersion) || state.MigrationID == "" ||
		state.AuthorityMigrationID == "" || state.NativeMigrationID == "" || state.Destination.Engine == "" || state.Destination.Version == 0 {
		return fmt.Errorf("%w: incomplete state identity", ErrMigrationRolloutState)
	}
	if state.Destination.Engine == clusterauthority.EngineHashiCorpRaft &&
		(state.HashiCorpTargetID == "" || state.HashiCorpTargetDigest == "") {
		return fmt.Errorf("%w: HashiCorp state lacks target identity", ErrMigrationRolloutState)
	}
	if state.FormatVersion == migrationRolloutSourceCaptureVersion {
		if state.Destination.Engine != clusterauthority.EngineHashiCorpRaft || state.HashiCorpSourceCaptureSHA256 == "" {
			return fmt.Errorf("%w: source capture state requires a HashiCorp target and capture digest", ErrMigrationRolloutState)
		}
	} else if state.HashiCorpSourceCaptureSHA256 != "" && migrationRolloutHasSourceCaptureReceipt(state.FormatVersion) {
		if state.Destination.Engine != clusterauthority.EngineHashiCorpRaft || state.HashiCorpSourceCaptureSHA256 == "" || !state.HashiCorpConversionReceiptRequired {
			return fmt.Errorf("%w: source capture receipt state requires a HashiCorp target, capture digest and conversion receipt", ErrMigrationRolloutState)
		}
	} else if state.HashiCorpSourceCaptureSHA256 != "" ||
		(state.FormatVersion != migrationRolloutTargetRuntimeConfigVersion && state.FormatVersion != migrationRolloutTargetProductionVersion && migrationRolloutHasSourceCaptureReceipt(state.FormatVersion)) {
		return fmt.Errorf("%w: source capture digest requires rollout state version 9, 10, 11, 12 or 13", ErrMigrationRolloutState)
	}
	if state.Destination.Engine != clusterauthority.EngineHashiCorpRaft && (state.HashiCorpConversionReceiptRequired || state.HashiCorpFirstStartBundleSHA256 != "" || state.HashiCorpFirstStartSeedSHA256 != "") {
		return fmt.Errorf("%w: non-HashiCorp state carries a conversion receipt", ErrMigrationRolloutState)
	}
	if (state.HashiCorpFirstStartBundleSHA256 == "") != (state.HashiCorpFirstStartSeedSHA256 == "") {
		return fmt.Errorf("%w: HashiCorp first-start evidence state is incomplete", ErrMigrationRolloutState)
	}
	if state.HashiCorpSourceDigest != "" {
		if len(state.HashiCorpSourceDigest) != sha256.Size*2 || strings.ToLower(state.HashiCorpSourceDigest) != state.HashiCorpSourceDigest {
			return fmt.Errorf("%w: invalid HashiCorp source inventory digest", ErrMigrationRolloutState)
		}
		if _, err := hex.DecodeString(state.HashiCorpSourceDigest); err != nil {
			return fmt.Errorf("%w: invalid HashiCorp source inventory digest", ErrMigrationRolloutState)
		}
	}
	if state.HashiCorpConversionReceiptRequired != (state.HashiCorpConversionReceiptSHA256 != "") {
		return fmt.Errorf("%w: HashiCorp conversion receipt state is incomplete", ErrMigrationRolloutState)
	}
	if !state.HashiCorpConversionReceiptRequired && (state.HashiCorpAuthorityDestinationSHA256 != "" || state.HashiCorpAuthorityQuarantineSHA256 != "") {
		return fmt.Errorf("%w: HashiCorp runtime map digests exist without conversion receipt", ErrMigrationRolloutState)
	}
	for name, digest := range map[string]string{
		"Authority destination": state.HashiCorpAuthorityDestinationSHA256,
		"Authority quarantine":  state.HashiCorpAuthorityQuarantineSHA256,
		"first-start bundle":    state.HashiCorpFirstStartBundleSHA256,
		"first-start seed":      state.HashiCorpFirstStartSeedSHA256,
		"target runtime config": state.HashiCorpTargetRuntimeConfigSHA256,
	} {
		if digest == "" {
			continue
		}
		if len(digest) != sha256.Size*2 || strings.ToLower(digest) != digest {
			return fmt.Errorf("%w: invalid HashiCorp %s map digest", ErrMigrationRolloutState, name)
		}
		if _, err := hex.DecodeString(digest); err != nil {
			return fmt.Errorf("%w: invalid HashiCorp %s map digest", ErrMigrationRolloutState, name)
		}
	}
	if state.HashiCorpTargetRuntimeConfigsRequired && state.HashiCorpTargetRuntimeConfigSHA256 == "" {
		return fmt.Errorf("%w: required target runtime configs lack a durable digest", ErrMigrationRolloutState)
	}
	if state.HashiCorpTargetProductionPreflight && (state.FormatVersion != migrationRolloutTargetProductionVersion || state.HashiCorpTargetRuntimeConfigSHA256 == "") {
		return fmt.Errorf("%w: target production preflight requires state version 13 and a runtime-config digest", ErrMigrationRolloutState)
	}
	if state.HashiCorpTargetRuntimeConfigSHA256 != "" && state.Destination.Engine != clusterauthority.EngineHashiCorpRaft {
		return fmt.Errorf("%w: non-HashiCorp state carries target runtime configs", ErrMigrationRolloutState)
	}
	if (state.HashiCorpTargetRuntimeConfigSHA256 != "" || state.HashiCorpTargetRuntimeConfigsRequired || state.HashiCorpTargetProductionPreflight) &&
		state.FormatVersion != migrationRolloutTargetRuntimeConfigVersion && state.FormatVersion != migrationRolloutTargetProductionVersion {
		return fmt.Errorf("%w: target runtime config binding requires state version 12 or 13", ErrMigrationRolloutState)
	}
	if state.HashiCorpConversionReceiptSHA256 != "" {
		if len(state.HashiCorpConversionReceiptSHA256) != sha256.Size*2 || strings.ToLower(state.HashiCorpConversionReceiptSHA256) != state.HashiCorpConversionReceiptSHA256 {
			return fmt.Errorf("%w: invalid HashiCorp conversion receipt digest", ErrMigrationRolloutState)
		}
		if _, err := hex.DecodeString(state.HashiCorpConversionReceiptSHA256); err != nil {
			return fmt.Errorf("%w: invalid HashiCorp conversion receipt digest", ErrMigrationRolloutState)
		}
	}
	updatedAt, err := time.Parse(time.RFC3339, state.UpdatedAt)
	if err != nil || updatedAt.UTC().Format(time.RFC3339) != state.UpdatedAt {
		return fmt.Errorf("%w: invalid state timestamp", ErrMigrationRolloutState)
	}
	switch state.Phase {
	case migrationRolloutPhaseReady, migrationRolloutPhaseStop, migrationRolloutPhaseFence,
		migrationRolloutPhaseStart, migrationRolloutPhaseTarget, migrationRolloutPhaseServe, migrationRolloutPhaseReleasePending,
		migrationRolloutPhaseRoll, migrationRolloutPhaseClosed:
	default:
		return fmt.Errorf("%w: unknown phase %q", ErrMigrationRolloutState, state.Phase)
	}
	switch state.Phase {
	case migrationRolloutPhaseReady, migrationRolloutPhaseStop, migrationRolloutPhaseFence:
		if state.StartAttempted {
			return fmt.Errorf("%w: pre-start phase %q carries start_attempted", ErrMigrationRolloutState, state.Phase)
		}
	case migrationRolloutPhaseTarget, migrationRolloutPhaseServe, migrationRolloutPhaseReleasePending:
		if !state.StartAttempted {
			return fmt.Errorf("%w: phase %q lacks start_attempted", ErrMigrationRolloutState, state.Phase)
		}
	}
	if state.Phase == migrationRolloutPhaseRoll {
		validOrigin := hashiCorpRollbackOriginPhaseValid(state.RollbackOriginPhase)
		if state.StartedRollbackIntent != nil {
			validOrigin = startedRollbackOriginPhaseValid(state.RollbackOriginPhase)
		}
		if !validOrigin {
			return fmt.Errorf("%w: rollback state lacks durable origin phase", ErrMigrationRolloutState)
		}
	} else if state.RollbackOriginPhase != "" {
		validOrigin := hashiCorpRollbackOriginPhaseValid(state.RollbackOriginPhase)
		if state.StartedRollbackIntent != nil {
			validOrigin = startedRollbackOriginPhaseValid(state.RollbackOriginPhase)
		}
		if state.Phase != migrationRolloutPhaseClosed || !validOrigin {
			return fmt.Errorf("%w: rollback origin phase is misplaced", ErrMigrationRolloutState)
		}
	}
	if state.StartedRollbackIntent != nil {
		if err := state.StartedRollbackIntent.validate(state); err != nil {
			return err
		}
	}
	if state.Phase == migrationRolloutPhaseServe {
		if err := validateMigrationTargetProof(state.Proof, state); err != nil {
			return fmt.Errorf("%w: serving state has no valid target proof: %v", ErrMigrationRolloutState, err)
		}
		canonical, err := json.Marshal(state.Proof)
		if err != nil {
			return fmt.Errorf("%w: serving proof cannot be encoded", ErrMigrationRolloutState)
		}
		sum := sha256.Sum256(canonical)
		if state.ProofSHA256 != hex.EncodeToString(sum[:]) {
			return fmt.Errorf("%w: serving proof digest does not match", ErrMigrationRolloutState)
		}
	} else if state.ProofSHA256 != "" || state.Proof != (MigrationTargetProof{}) {
		return fmt.Errorf("%w: non-serving state phase %q contains a target proof", ErrMigrationRolloutState, state.Phase)
	}
	return nil
}

func hashiCorpRollbackOriginPhaseValid(phase string) bool {
	switch phase {
	case migrationRolloutPhaseReady, migrationRolloutPhaseStop, migrationRolloutPhaseFence,
		migrationRolloutPhaseStart, migrationRolloutPhaseTarget:
		return true
	default:
		return false
	}
}

func startedRollbackOriginPhaseValid(phase string) bool {
	switch phase {
	case migrationRolloutPhaseTarget, migrationRolloutPhaseReleasePending, migrationRolloutPhaseServe:
		return true
	default:
		return false
	}
}

func validMigrationRolloutVersion(version uint32) bool {
	return version == migrationRolloutLegacyVersion || version == migrationRolloutVersionV2 || version == migrationRolloutVersionV3 || version == migrationRolloutVersion || version == migrationRolloutScopedVersion || version == migrationRolloutServingHoldVersion || version == migrationRolloutServingHistoryVersion || migrationRolloutHasInitializationTransition(version) || version == migrationRolloutSourceCaptureVersion || version == migrationRolloutSourceCaptureReceiptVersion || version == migrationRolloutTargetRuntimeConfigVersion || version == migrationRolloutTargetProductionVersion
}

func migrationRolloutHasInitializationTransition(version uint32) bool {
	return version == migrationRolloutInitializationTransitionVersion || version == migrationRolloutSourceCaptureFirstStartVersion || version == migrationRolloutTargetRuntimeConfigVersion || version == migrationRolloutTargetProductionVersion
}

func migrationRolloutUsesInitializationTransition(state migrationRolloutState) bool {
	if !migrationRolloutHasInitializationTransition(state.FormatVersion) {
		return false
	}
	return (state.FormatVersion != migrationRolloutTargetRuntimeConfigVersion && state.FormatVersion != migrationRolloutTargetProductionVersion) || state.HashiCorpInitializationTransition != nil
}

func migrationRolloutHasSourceCapture(version uint32) bool {
	return version == migrationRolloutSourceCaptureVersion || migrationRolloutHasSourceCaptureReceipt(version)
}

func migrationRolloutHasSourceCaptureReceipt(version uint32) bool {
	return version == migrationRolloutSourceCaptureReceiptVersion || version == migrationRolloutSourceCaptureFirstStartVersion || version == migrationRolloutTargetRuntimeConfigVersion || version == migrationRolloutTargetProductionVersion
}

func writeMigrationRolloutState(path string, state migrationRolloutState) error {
	if err := validateMigrationRolloutPath("rollout state", path); err != nil {
		return err
	}
	normalizeMigrationRolloutStartAttempt(&state)
	if state.FormatVersion < migrationRolloutVersion {
		state.FormatVersion = migrationRolloutVersion
	}
	state.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	if err := validateMigrationRolloutState(state); err != nil {
		return err
	}
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".compactfs-migration-rollout-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return err
	}
	_, writeErr := tmp.Write(raw)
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

type migrationBoundedOutput struct {
	bytes.Buffer
	limit int
}

func (b *migrationBoundedOutput) Write(p []byte) (int, error) {
	n := len(p)
	if b.Len() < b.limit {
		keep := b.limit - b.Len()
		if keep > len(p) {
			keep = len(p)
		}
		_, _ = b.Buffer.Write(p[:keep])
	}
	return n, nil
}

func validateMigrationRolloutPath(name, path string) error {
	clean := filepath.Clean(path)
	if clean == "." || clean == string(filepath.Separator) {
		return fmt.Errorf("%w: %s path is invalid", ErrMigrationRollout, name)
	}
	if err := rejectNativeMigrationPathSymlinks(clean); err != nil {
		return fmt.Errorf("%w: %s path: %v", ErrMigrationRollout, name, err)
	}
	return nil
}
