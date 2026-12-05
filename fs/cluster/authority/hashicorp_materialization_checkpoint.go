package authority

// This file records the immutable offline boundary after a complete
// HashiCorp pre-start package has been materialized.  It binds the existing
// seed, sidecar bundle, plan and checkpoint without opening Raft or granting
// serving permission.

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

const (
	hashicorpMaterializationCheckpointFormat   = "compactfs-hashicorp-materialization-checkpoint"
	hashicorpMaterializationCheckpointVersion  = uint32(1)
	hashicorpMaterializationCheckpointPhase    = "prepared"
	maxHashicorpMaterializationCheckpointBytes = int64(32 << 10)
)

// HashiCorpMaterializationCheckpoint binds a complete offline pre-start
// package to its exact plan/checkpoint and seed/bundle digests. It is an
// immutable readiness marker; it does not convert weighted WAL, open a node,
// install a fence, or authorize serving.
type HashiCorpMaterializationCheckpoint struct {
	Format                   string `json:"format"`
	FormatVersion            uint32 `json:"format_version"`
	Phase                    string `json:"phase"`
	AuthorityMigrationID     string `json:"authority_migration_id"`
	TargetMigrationID        string `json:"target_migration_id"`
	TargetDigest             string `json:"target_digest"`
	PlanSHA256               string `json:"plan_sha256"`
	PreStartCheckpointSHA256 string `json:"pre_start_checkpoint_sha256"`
	SeedInventorySHA256      string `json:"seed_inventory_sha256"`
	RestoreBundleSHA256      string `json:"restore_bundle_sha256"`
	CreatedAt                string `json:"created_at"`
}

// HashiCorpMaterializationSpec identifies one immutable offline package and
// the separate marker path that records its validated readiness.
type HashiCorpMaterializationSpec struct {
	PreStart       HashiCorpPreStartExecutorSpec
	CheckpointPath string
	Now            time.Time
}

// PrepareHashiCorpMaterialization validates the complete pre-start package,
// publishes a no-replace materialization checkpoint, and returns it. Existing
// package artifacts are accepted only when their exact bindings still match;
// changed bytes fail closed as a migration fork.
func PrepareHashiCorpMaterialization(spec HashiCorpMaterializationSpec) (HashiCorpMaterializationCheckpoint, error) {
	var zero HashiCorpMaterializationCheckpoint
	checkpointPath, err := validateHashiCorpMaterializationSpec(spec)
	if err != nil {
		return zero, err
	}
	preStartCheckpoint, err := CheckpointHashiCorpPreStartPlan(spec.PreStart)
	if err != nil {
		return zero, err
	}
	plan, err := LoadHashiCorpPreStartPlan(spec.PreStart.PlanPath)
	if err != nil {
		return zero, err
	}
	if err := ValidateHashiCorpPreStartCheckpoint(plan, preStartCheckpoint); err != nil {
		return zero, err
	}
	if existing, loadErr := LoadHashiCorpMaterializationCheckpoint(checkpointPath); loadErr == nil {
		if err := validateHashiCorpMaterializationCheckpointAgainst(existing, plan, preStartCheckpoint); err != nil {
			return zero, err
		}
		return existing, nil
	} else if !errors.Is(loadErr, os.ErrNotExist) {
		return zero, loadErr
	}
	created := spec.Now
	if created.IsZero() {
		created = time.Now().UTC()
	}
	planSHA, err := HashiCorpPreStartPlanSHA256(plan)
	if err != nil {
		return zero, err
	}
	preStartSHA, err := HashiCorpPreStartCheckpointSHA256(preStartCheckpoint)
	if err != nil {
		return zero, err
	}
	marker := HashiCorpMaterializationCheckpoint{
		Format: hashicorpMaterializationCheckpointFormat, FormatVersion: hashicorpMaterializationCheckpointVersion,
		Phase: hashicorpMaterializationCheckpointPhase, AuthorityMigrationID: plan.AuthorityMigrationID,
		TargetMigrationID: plan.TargetMigrationID, TargetDigest: plan.TargetDigest, PlanSHA256: planSHA,
		PreStartCheckpointSHA256: preStartSHA, SeedInventorySHA256: plan.SeedInventorySHA256,
		RestoreBundleSHA256: plan.RestoreBundleSHA256, CreatedAt: created.UTC().Format(time.RFC3339),
	}
	if err := validateHashiCorpMaterializationCheckpoint(marker); err != nil {
		return zero, err
	}
	if err := PublishHashiCorpMaterializationCheckpoint(checkpointPath, marker); err != nil {
		return zero, err
	}
	return LoadHashiCorpMaterializationCheckpoint(checkpointPath)
}

// InspectHashiCorpMaterialization revalidates all package bytes and the
// immutable materialization checkpoint without writing or opening Raft.
func InspectHashiCorpMaterialization(spec HashiCorpMaterializationSpec) (HashiCorpMaterializationCheckpoint, error) {
	checkpointPath, err := validateHashiCorpMaterializationSpec(spec)
	if err != nil {
		return HashiCorpMaterializationCheckpoint{}, err
	}
	if _, err := InspectHashiCorpPreStartPlan(spec.PreStart); err != nil {
		return HashiCorpMaterializationCheckpoint{}, err
	}
	plan, err := LoadHashiCorpPreStartPlan(spec.PreStart.PlanPath)
	if err != nil {
		return HashiCorpMaterializationCheckpoint{}, err
	}
	preStartCheckpoint, err := LoadHashiCorpPreStartCheckpoint(spec.PreStart.CheckpointPath)
	if err != nil {
		return HashiCorpMaterializationCheckpoint{}, err
	}
	if err := ValidateHashiCorpPreStartCheckpoint(plan, preStartCheckpoint); err != nil {
		return HashiCorpMaterializationCheckpoint{}, err
	}
	marker, err := LoadHashiCorpMaterializationCheckpoint(checkpointPath)
	if err != nil {
		return HashiCorpMaterializationCheckpoint{}, err
	}
	if err := validateHashiCorpMaterializationCheckpointAgainst(marker, plan, preStartCheckpoint); err != nil {
		return HashiCorpMaterializationCheckpoint{}, err
	}
	return marker, nil
}

// HashiCorpPreStartCheckpointSHA256 returns the canonical digest of a
// validated pre-start checkpoint.
func HashiCorpPreStartCheckpointSHA256(checkpoint HashiCorpPreStartCheckpoint) (string, error) {
	if checkpoint.Format != hashicorpPreStartCheckpointFormat || checkpoint.FormatVersion != hashicorpPreStartCheckpointVersion || checkpoint.Phase != hashicorpPreStartCheckpointPhase || !isLowerHex(checkpoint.PlanSHA256, 64) {
		return "", fmt.Errorf("%w: invalid HashiCorp pre-start checkpoint", ErrMigrationMismatch)
	}
	if created, err := time.Parse(time.RFC3339, checkpoint.CreatedAt); err != nil || created.UTC().Format(time.RFC3339) != checkpoint.CreatedAt {
		return "", fmt.Errorf("%w: invalid HashiCorp pre-start checkpoint timestamp", ErrMigrationMismatch)
	}
	raw, err := json.Marshal(checkpoint)
	if err != nil {
		return "", err
	}
	return hashicorpPreStartSHA256(raw), nil
}

func hashicorpPreStartSHA256(raw []byte) string {
	sum := sha256.Sum256(raw)
	return fmt.Sprintf("%x", sum[:])
}

// LoadHashiCorpMaterializationCheckpoint reads one strict canonical marker.
func LoadHashiCorpMaterializationCheckpoint(path string) (HashiCorpMaterializationCheckpoint, error) {
	var marker HashiCorpMaterializationCheckpoint
	normalized, err := normalizeHashiCorpInventoryPath(path)
	if err != nil {
		return marker, err
	}
	raw, err := readHashiCorpRegularFile(normalized, maxHashicorpMaterializationCheckpointBytes)
	if err != nil {
		return marker, err
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return marker, fmt.Errorf("%w: materialization checkpoint: %v", ErrMigrationMismatch, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&marker); err != nil {
		return marker, fmt.Errorf("%w: decode materialization checkpoint: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return marker, fmt.Errorf("%w: materialization checkpoint has trailing data", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(marker)
	if err != nil || !bytes.Equal(raw, canonical) {
		return marker, fmt.Errorf("%w: materialization checkpoint is not canonical JSON", ErrMigrationMismatch)
	}
	if err := validateHashiCorpMaterializationCheckpoint(marker); err != nil {
		return marker, err
	}
	return marker, nil
}

// HashiCorpMaterializationCheckpointSHA256 returns the canonical digest of a
// validated materialization checkpoint. The digest binds the exact immutable
// marker bytes consumed by a rollout; it does not confer serving permission.
func HashiCorpMaterializationCheckpointSHA256(marker HashiCorpMaterializationCheckpoint) (string, error) {
	if err := validateHashiCorpMaterializationCheckpoint(marker); err != nil {
		return "", err
	}
	raw, err := json.Marshal(marker)
	if err != nil {
		return "", err
	}
	return hashicorpPreStartSHA256(raw), nil
}

// PublishHashiCorpMaterializationCheckpoint writes one marker with no-replace
// semantics. Exact retries are idempotent and changed bytes fork.
func PublishHashiCorpMaterializationCheckpoint(path string, marker HashiCorpMaterializationCheckpoint) error {
	if err := validateHashiCorpMaterializationCheckpoint(marker); err != nil {
		return err
	}
	raw, err := json.Marshal(marker)
	if err != nil {
		return err
	}
	normalized, err := normalizeHashiCorpInventoryPath(path)
	if err != nil {
		return err
	}
	return publishHashiCorpPreStartFile(normalized, raw, maxHashicorpMaterializationCheckpointBytes, func(got []byte) error {
		if bytes.Equal(got, raw) {
			return nil
		}
		return ErrMigrationFork
	})
}

func validateHashiCorpMaterializationSpec(spec HashiCorpMaterializationSpec) (string, error) {
	path, err := normalizeHashiCorpInventoryPath(spec.CheckpointPath)
	if err != nil {
		return "", err
	}
	for label, other := range map[string]string{
		"source": spec.PreStart.SourceDirectory,
		"plan":   spec.PreStart.PlanPath, "pre-start checkpoint": spec.PreStart.CheckpointPath,
		"seed inventory": spec.PreStart.SeedInventoryPath, "restore bundle": spec.PreStart.RestoreBundlePath,
		"receipt": spec.PreStart.ReceiptPath, "source capture": spec.PreStart.SourceCapturePath,
		"source membership": spec.PreStart.SourceMembershipPath,
	} {
		if other != "" {
			otherAbs, absErr := filepath.Abs(other)
			if absErr != nil || pathsOverlapEither(path, otherAbs) {
				return "", fmt.Errorf("%w: materialization checkpoint overlaps %s", ErrMigrationMismatch, label)
			}
		}
	}
	for nodeID, other := range spec.PreStart.AuthorityDirectories {
		otherAbs, absErr := filepath.Abs(other)
		if absErr != nil || pathsOverlapEither(path, otherAbs) {
			return "", fmt.Errorf("%w: materialization checkpoint overlaps Authority root %q", ErrMigrationMismatch, nodeID)
		}
	}
	for nodeID, other := range spec.PreStart.StateDirectories {
		otherAbs, absErr := filepath.Abs(other)
		if absErr != nil || pathsOverlapEither(path, otherAbs) {
			return "", fmt.Errorf("%w: materialization checkpoint overlaps state directory %q", ErrMigrationMismatch, nodeID)
		}
	}
	for nodeID, other := range spec.PreStart.AuthorityQuarantines {
		otherAbs, absErr := filepath.Abs(other)
		if absErr != nil || pathsOverlapEither(path, otherAbs) {
			return "", fmt.Errorf("%w: materialization checkpoint overlaps Authority quarantine %q", ErrMigrationMismatch, nodeID)
		}
	}
	if spec.PreStart.SeedQuarantineRoot != "" {
		seedQuarantine, absErr := filepath.Abs(spec.PreStart.SeedQuarantineRoot)
		if absErr != nil || pathsOverlapEither(path, seedQuarantine) {
			return "", fmt.Errorf("%w: materialization checkpoint overlaps seed quarantine root", ErrMigrationMismatch)
		}
	}
	return path, nil
}

func validateHashiCorpMaterializationCheckpoint(marker HashiCorpMaterializationCheckpoint) error {
	if marker.Format != hashicorpMaterializationCheckpointFormat || marker.FormatVersion != hashicorpMaterializationCheckpointVersion || marker.Phase != hashicorpMaterializationCheckpointPhase || !migrationIDPattern.MatchString(marker.AuthorityMigrationID) || !migrationIDPattern.MatchString(marker.TargetMigrationID) {
		return fmt.Errorf("%w: invalid HashiCorp materialization checkpoint identity", ErrMigrationMismatch)
	}
	for label, digest := range map[string]string{"target": marker.TargetDigest, "plan": marker.PlanSHA256, "pre-start": marker.PreStartCheckpointSHA256, "seed": marker.SeedInventorySHA256, "bundle": marker.RestoreBundleSHA256} {
		if !isLowerHex(digest, 64) {
			return fmt.Errorf("%w: invalid HashiCorp materialization checkpoint %s digest", ErrMigrationMismatch, label)
		}
	}
	created, err := time.Parse(time.RFC3339, marker.CreatedAt)
	if err != nil || created.UTC().Format(time.RFC3339) != marker.CreatedAt {
		return fmt.Errorf("%w: invalid HashiCorp materialization checkpoint timestamp", ErrMigrationMismatch)
	}
	return nil
}

func validateHashiCorpMaterializationCheckpointAgainst(marker HashiCorpMaterializationCheckpoint, plan HashiCorpPreStartPlan, preStart HashiCorpPreStartCheckpoint) error {
	if err := validateHashiCorpMaterializationCheckpoint(marker); err != nil {
		return err
	}
	planSHA, err := HashiCorpPreStartPlanSHA256(plan)
	if err != nil {
		return err
	}
	preStartSHA, err := HashiCorpPreStartCheckpointSHA256(preStart)
	if err != nil {
		return err
	}
	if marker.AuthorityMigrationID != plan.AuthorityMigrationID || marker.TargetMigrationID != plan.TargetMigrationID || marker.TargetDigest != plan.TargetDigest || marker.PlanSHA256 != planSHA || marker.PreStartCheckpointSHA256 != preStartSHA || marker.SeedInventorySHA256 != plan.SeedInventorySHA256 || marker.RestoreBundleSHA256 != plan.RestoreBundleSHA256 {
		return fmt.Errorf("%w: materialization checkpoint differs from pre-start package", ErrMigrationMismatch)
	}
	return nil
}
