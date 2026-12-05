package authority

// This file owns the durable, offline boundary immediately before a fresh
// HashiCorp Authority member is opened.  It deliberately composes the
// existing root, seed and restore-bundle validators; it does not start Raft,
// convert a weighted WAL, install a fence, or publish serving authorization.

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/lfhy/compactfs/utils"
)

const (
	hashicorpPreStartPlanFormat        = "compactfs-hashicorp-pre-start-plan"
	hashicorpPreStartPlanVersion       = uint32(1)
	hashicorpPreStartPlanVersionV2     = uint32(2)
	hashicorpPreStartCheckpointFormat  = "compactfs-hashicorp-pre-start-checkpoint"
	hashicorpPreStartCheckpointVersion = uint32(1)
	hashicorpPreStartCheckpointPhase   = "prepared"
	maxHashicorpPreStartPlanBytes      = int64(256 << 10)
)

// HashiCorpPreStartExecutorSpec identifies one exact offline first-start
// package. All paths are bound into the plan so a retry cannot silently use a
// different source, target or member tree.
type HashiCorpPreStartExecutorSpec struct {
	SourceDirectory      string
	Authority            AuthorityMigrationManifest
	Target               HashiCorpTargetManifest
	ReceiptPath          string
	SourceCapturePath    string
	SourceMembershipPath string
	SeedInventoryPath    string
	RestoreBundlePath    string
	AuthorityDirectories map[string]string
	StateDirectories     map[string]string
	AuthorityQuarantines map[string]string
	SeedQuarantineRoot   string
	PlanPath             string
	CheckpointPath       string
	Now                  time.Time
	allowRollbackPaths   bool
}

// HashiCorpPreStartPlanMember binds one root, initializing state directory,
// and restore sidecar. Paths are operator configuration, while the sidecar
// digest is immutable evidence selected by the plan.
type HashiCorpPreStartPlanMember struct {
	NodeID               string `json:"node_id"`
	AuthorityDirectory   string `json:"authority_directory"`
	StateDirectory       string `json:"state_directory"`
	AuthorityQuarantine  string `json:"authority_quarantine"`
	RestoreSidecarSHA256 string `json:"restore_sidecar_sha256"`
}

// HashiCorpPreStartPlan is an immutable, versioned record. It is only a
// pre-start checkpoint and never authorizes a target process or serving.
type HashiCorpPreStartPlan struct {
	Format                  string                        `json:"format"`
	FormatVersion           uint32                        `json:"format_version"`
	Authority               AuthorityMigrationManifest    `json:"authority"`
	AuthorityMigrationID    string                        `json:"authority_migration_id"`
	AuthorityManifestSHA256 string                        `json:"authority_manifest_sha256"`
	SourceDirectory         string                        `json:"source_directory"`
	SourceFenceID           string                        `json:"source_fence_id"`
	SourceFenceSHA256       string                        `json:"source_fence_sha256"`
	SourceMembershipPath    string                        `json:"source_membership_path,omitempty"`
	SourceMembershipSHA256  string                        `json:"source_membership_sha256,omitempty"`
	SourceCutDigest         string                        `json:"source_cut_digest"`
	TargetMigrationID       string                        `json:"target_migration_id"`
	TargetManifestSHA256    string                        `json:"target_manifest_sha256"`
	TargetDigest            string                        `json:"target_digest"`
	ReceiptPath             string                        `json:"receipt_path"`
	ReceiptSHA256           string                        `json:"receipt_sha256"`
	SourceCapturePath       string                        `json:"source_capture_path,omitempty"`
	SourceCaptureSHA256     string                        `json:"source_capture_sha256,omitempty"`
	SeedInventoryPath       string                        `json:"seed_inventory_path"`
	SeedInventorySHA256     string                        `json:"seed_inventory_sha256"`
	RestoreBundlePath       string                        `json:"restore_bundle_path"`
	RestoreBundleSHA256     string                        `json:"restore_bundle_sha256"`
	SeedQuarantineRoot      string                        `json:"seed_quarantine_root"`
	Members                 []HashiCorpPreStartPlanMember `json:"members"`
	CreatedAt               string                        `json:"created_at"`
}

// HashiCorpPreStartCheckpoint records that a complete plan was revalidated
// against disk. It is immutable; a changed retry is a fork.
type HashiCorpPreStartCheckpoint struct {
	Format        string `json:"format"`
	FormatVersion uint32 `json:"format_version"`
	PlanSHA256    string `json:"plan_sha256"`
	Phase         string `json:"phase"`
	CreatedAt     string `json:"created_at"`
}

type hashicorpPreStartObserved struct {
	sourceManifest    AuthorityMigrationManifest
	receipt           AuthorityConversionReceipt
	seed              HashiCorpAuthoritySeedInventory
	bundle            HashiCorpFirstStartRestoreBundle
	roots             map[string]string
	states            map[string]string
	quarantines       map[string]string
	seedQuarantine    string
	sidecars          map[string]HashiCorpFirstStartRestore
	receiptSHA        string
	sourceCapturePath string
	sourceCaptureSHA  string
	seedSHA           string
	bundleSHA         string
	authoritySHA      string
	targetSHA         string
	fenceSHA          string
	membershipSHA     string
}

// PrepareHashiCorpPreStartPlan validates all pre-start artifacts and
// publishes one no-replace plan. An existing plan is accepted only after the
// same complete validation, making retries idempotent while drift fails shut.
func PrepareHashiCorpPreStartPlan(spec HashiCorpPreStartExecutorSpec) (HashiCorpPreStartPlan, error) {
	observed, err := observeHashiCorpPreStart(spec)
	if err != nil {
		return HashiCorpPreStartPlan{}, err
	}
	if existing, err := LoadHashiCorpPreStartPlan(spec.PlanPath); err == nil {
		if err := validateHashiCorpPreStartPlanAgainstObserved(existing, spec, observed); err != nil {
			return HashiCorpPreStartPlan{}, err
		}
		return existing, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return HashiCorpPreStartPlan{}, err
	}

	created := spec.Now
	if created.IsZero() {
		created = time.Now().UTC()
	}
	plan, err := buildHashiCorpPreStartPlan(spec, observed, created)
	if err != nil {
		return HashiCorpPreStartPlan{}, err
	}
	if err := PublishHashiCorpPreStartPlan(spec.PlanPath, plan); err != nil {
		return HashiCorpPreStartPlan{}, err
	}
	return LoadHashiCorpPreStartPlan(spec.PlanPath)
}

// InspectHashiCorpPreStartPlan reloads an immutable plan and rechecks every
// source, root, seed, sidecar and bundle byte identity. It never writes.
func InspectHashiCorpPreStartPlan(spec HashiCorpPreStartExecutorSpec) (HashiCorpPreStartPlan, error) {
	plan, err := LoadHashiCorpPreStartPlan(spec.PlanPath)
	if err != nil {
		return HashiCorpPreStartPlan{}, err
	}
	observed, err := observeHashiCorpPreStart(spec)
	if err != nil {
		return HashiCorpPreStartPlan{}, err
	}
	if err := validateHashiCorpPreStartPlanAgainstObserved(plan, spec, observed); err != nil {
		return HashiCorpPreStartPlan{}, err
	}
	return plan, nil
}

// CheckpointHashiCorpPreStartPlan performs a final disk observation and
// publishes an immutable prepared checkpoint. It conveys no Start or serving
// permission.
func CheckpointHashiCorpPreStartPlan(spec HashiCorpPreStartExecutorSpec) (HashiCorpPreStartCheckpoint, error) {
	plan, err := PrepareHashiCorpPreStartPlan(spec)
	if err != nil {
		return HashiCorpPreStartCheckpoint{}, err
	}
	observed, err := observeHashiCorpPreStart(spec)
	if err != nil {
		return HashiCorpPreStartCheckpoint{}, err
	}
	if err := validateHashiCorpPreStartPlanAgainstObserved(plan, spec, observed); err != nil {
		return HashiCorpPreStartCheckpoint{}, err
	}
	planSHA, err := hashicorpPreStartJSON(plan)
	if err != nil {
		return HashiCorpPreStartCheckpoint{}, err
	}
	checkpoint := HashiCorpPreStartCheckpoint{
		Format: hashicorpPreStartCheckpointFormat, FormatVersion: hashicorpPreStartCheckpointVersion,
		PlanSHA256: planSHA, Phase: hashicorpPreStartCheckpointPhase,
		CreatedAt: time.Now().UTC().Format(time.RFC3339),
	}
	if existing, loadErr := LoadHashiCorpPreStartCheckpoint(spec.CheckpointPath); loadErr == nil {
		if existing.PlanSHA256 != checkpoint.PlanSHA256 || existing.Phase != checkpoint.Phase {
			return HashiCorpPreStartCheckpoint{}, ErrMigrationFork
		}
		return existing, nil
	} else if !errors.Is(loadErr, os.ErrNotExist) {
		return HashiCorpPreStartCheckpoint{}, loadErr
	}
	if err := PublishHashiCorpPreStartCheckpoint(spec.CheckpointPath, checkpoint); err != nil {
		return HashiCorpPreStartCheckpoint{}, err
	}
	return LoadHashiCorpPreStartCheckpoint(spec.CheckpointPath)
}

// RollbackHashiCorpPreStartPlan quarantines only a complete, still-unopened
// package. Any Authority database/engine marker, completed bootstrap, or
// activation/release artifact causes ErrMigrationMismatch before movement.
// Renames remain per-directory; no cross-directory atomicity is claimed.
func RollbackHashiCorpPreStartPlan(spec HashiCorpPreStartExecutorSpec) error {
	plan, err := LoadHashiCorpPreStartPlan(spec.PlanPath)
	if err != nil {
		return err
	}
	checkpoint, err := LoadHashiCorpPreStartCheckpoint(spec.CheckpointPath)
	if err != nil {
		return fmt.Errorf("%w: pre-start checkpoint is required: %v", ErrMigrationMismatch, err)
	}
	planSHA, err := hashicorpPreStartJSON(plan)
	if err != nil {
		return err
	}
	if checkpoint.PlanSHA256 != planSHA {
		return fmt.Errorf("%w: pre-start checkpoint is bound to a different plan", ErrMigrationMismatch)
	}
	if err := inspectHashiCorpPreStartRollback(spec, plan); err != nil {
		return err
	}
	if err := rejectStartedHashiCorpPreStart(plan); err != nil {
		return err
	}
	// The seed directory is nested below each Authority root. Quarantine it
	// first, otherwise moving the whole root would make the seed destination
	// disappear and the seed validator would (correctly) reject the operation.
	seed, err := LoadHashiCorpAuthoritySeedInventory(plan.SeedInventoryPath, spec.Target)
	if err != nil {
		return err
	}
	if err := QuarantineHashiCorpAuthoritySeedState(spec.Target, seed, planStateDirectories(plan), plan.SeedQuarantineRoot); err != nil {
		return err
	}
	return RollbackHashiCorpAuthorityRootSetToQuarantines(plan.SourceDirectory, spec.Target, planAuthorityManifest(plan), planAuthorityDirectories(plan), planAuthorityQuarantines(plan))
}

// inspectHashiCorpPreStartRollback validates the same immutable evidence as
// the normal pre-start inspection while allowing each root and nested seed to
// already be in either its destination or quarantine. The two existing
// quarantine helpers then perform the per-directory retryable moves.
func inspectHashiCorpPreStartRollback(spec HashiCorpPreStartExecutorSpec, plan HashiCorpPreStartPlan) error {
	if err := validateHashiCorpPreStartPlan(plan); err != nil {
		return err
	}
	roots := make(map[string]string, len(spec.Target.Members))
	states := make(map[string]string, len(spec.Target.Members))
	fakeQuarantines := make(map[string]string, len(spec.Target.Members))
	for _, member := range plan.Members {
		root, err := selectHashiCorpPreStartRollbackPath(member.AuthorityDirectory, member.AuthorityQuarantine)
		if err != nil {
			return fmt.Errorf("%w: Authority root %q: %v", ErrMigrationMismatch, member.NodeID, err)
		}
		stateDestination := member.StateDirectory
		if _, statErr := os.Lstat(stateDestination); errors.Is(statErr, os.ErrNotExist) {
			stateDestination = filepath.Join(spec.SeedQuarantineRoot, hashicorpStateNodeSuffix(member.NodeID))
		} else if statErr != nil {
			return fmt.Errorf("%w: inspect seed state %q: %v", ErrMigrationMismatch, member.NodeID, statErr)
		}
		if _, err := os.Lstat(stateDestination); err != nil {
			return fmt.Errorf("%w: seed state %q is missing: %v", ErrMigrationMismatch, member.NodeID, err)
		}
		roots[member.NodeID], states[member.NodeID] = root, stateDestination
		// The generic observer validates quarantine paths as support paths. If a
		// root was already moved, its selected path is itself the configured
		// quarantine; use the old destination as a validation-only counterpart.
		fakeQuarantines[member.NodeID] = member.AuthorityQuarantine
		if filepath.Clean(root) == filepath.Clean(fakeQuarantines[member.NodeID]) {
			fakeQuarantines[member.NodeID] = member.AuthorityDirectory
		}
	}
	rollbackSpec := spec
	rollbackSpec.AuthorityDirectories = roots
	rollbackSpec.StateDirectories = states
	rollbackSpec.AuthorityQuarantines = fakeQuarantines
	rollbackSpec.allowRollbackPaths = true
	observed, err := observeHashiCorpPreStart(rollbackSpec)
	if err != nil {
		return err
	}
	if err := validateHashiCorpPreStartPlanCore(plan, spec, observed); err != nil {
		return err
	}
	for _, member := range plan.Members {
		if observed.sidecars[member.NodeID] == (HashiCorpFirstStartRestore{}) {
			return fmt.Errorf("%w: restore sidecar for %q is missing", ErrMigrationMismatch, member.NodeID)
		}
	}
	return nil
}

func selectHashiCorpPreStartRollbackPath(destination, quarantine string) (string, error) {
	destinationInfo, destinationErr := os.Lstat(destination)
	quarantineInfo, quarantineErr := os.Lstat(quarantine)
	if destinationErr != nil && !errors.Is(destinationErr, os.ErrNotExist) {
		return "", destinationErr
	}
	if quarantineErr != nil && !errors.Is(quarantineErr, os.ErrNotExist) {
		return "", quarantineErr
	}
	destinationPresent, quarantinePresent := destinationErr == nil, quarantineErr == nil
	if destinationPresent == quarantinePresent {
		return "", errors.New("must exist in exactly one destination or quarantine")
	}
	selected, info := destination, destinationInfo
	if !destinationPresent {
		selected, info = quarantine, quarantineInfo
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("selected path is not a regular directory")
	}
	return selected, nil
}

func observeHashiCorpPreStart(spec HashiCorpPreStartExecutorSpec) (hashicorpPreStartObserved, error) {
	var out hashicorpPreStartObserved
	if err := ValidateHashiCorpTargetManifestForAuthority(spec.Target, spec.Authority); err != nil {
		return out, err
	}
	if strings.TrimSpace(spec.SourceDirectory) == "" {
		return out, fmt.Errorf("%w: source directory is required", ErrMigrationMismatch)
	}
	source, err := filepath.Abs(spec.SourceDirectory)
	if err != nil {
		return out, err
	}
	if err := rejectAuthorityMigrationPathSymlinks(source); err != nil {
		return out, err
	}
	loadedAuthority, err := ValidateAuthorityMigrationSource(source, EngineHashiCorpRaft)
	if err != nil {
		return out, err
	}
	if loadedAuthority != spec.Authority || !sameMigrationIdentity(loadedAuthority, spec.Authority) || loadedAuthority.Source != spec.Authority.Source {
		return out, fmt.Errorf("%w: source Authority manifest differs", ErrMigrationMismatch)
	}
	receiptPath, err := normalizeHashiCorpInventoryPath(spec.ReceiptPath)
	if err != nil {
		return out, err
	}
	seedPath, err := normalizeHashiCorpInventoryPath(spec.SeedInventoryPath)
	if err != nil {
		return out, err
	}
	bundlePath, err := normalizeHashiCorpInventoryPath(spec.RestoreBundlePath)
	if err != nil {
		return out, err
	}
	planPath, err := normalizeHashiCorpInventoryPath(spec.PlanPath)
	if err != nil {
		return out, err
	}
	checkpointPath, err := normalizeHashiCorpInventoryPath(spec.CheckpointPath)
	if err != nil {
		return out, err
	}
	_ = planPath
	_ = checkpointPath
	sourceCapturePath := ""
	if strings.TrimSpace(spec.SourceCapturePath) != "" {
		sourceCapturePath, err = normalizeHashiCorpInventoryPath(spec.SourceCapturePath)
		if err != nil {
			return out, err
		}
		for label, path := range map[string]string{"receipt": receiptPath, "seed": seedPath, "bundle": bundlePath, "plan": planPath, "checkpoint": checkpointPath} {
			if sourceCapturePath == path {
				return out, fmt.Errorf("%w: source capture path aliases %s", ErrMigrationMismatch, label)
			}
		}
	}
	receipt, err := LoadAuthorityConversionReceipt(receiptPath)
	if err != nil {
		return out, err
	}
	if err := ValidateAuthorityConversionReceiptForTarget(receipt, loadedAuthority, spec.Target); err != nil {
		return out, err
	}
	membershipSHA := ""
	if loadedAuthority.Source.Engine == EngineWeightedRaft && strings.TrimSpace(spec.SourceMembershipPath) == "" {
		return out, fmt.Errorf("%w: weighted source membership path is required", ErrMigrationMismatch)
	}
	if strings.TrimSpace(spec.SourceMembershipPath) != "" {
		membershipPath, pathErr := normalizeHashiCorpInventoryPath(spec.SourceMembershipPath)
		if pathErr != nil {
			return out, pathErr
		}
		membership, loadErr := LoadWeightedSourceMembershipEvidence(membershipPath, loadedAuthority)
		if loadErr != nil {
			return out, loadErr
		}
		if err := ValidateWeightedSourceMembershipEvidenceAtSource(source, loadedAuthority, membership); err != nil {
			return out, err
		}
		membershipSHA = authorityConversionDigest(membership)
		if receipt.SourceMembershipDigest != membershipSHA {
			return out, fmt.Errorf("%w: source membership digest differs from receipt", ErrMigrationMismatch)
		}
	}
	sourceCaptureSHA := ""
	if sourceCapturePath != "" {
		capture, loadErr := LoadMigrationSourceCapture(sourceCapturePath)
		if loadErr != nil {
			return out, loadErr
		}
		if err := ValidateMigrationSourceCaptureAtSource(source, capture, loadedAuthority, receipt.NativeMigrationID); err != nil {
			return out, err
		}
		if capture.SourceFenceID != receipt.SourceFenceID || capture.SourceImageSHA256 != receipt.ImageSHA256 || int64(len(capture.SourceImage)) != receipt.ImageBytes {
			return out, fmt.Errorf("%w: source capture differs from conversion receipt", ErrMigrationMismatch)
		}
		sourceCaptureSHA = capture.SHA256
	}
	seed, err := LoadHashiCorpAuthoritySeedInventory(seedPath, spec.Target)
	if err != nil {
		return out, err
	}
	bundle, err := LoadAndValidateHashiCorpFirstStartRestoreBundle(bundlePath, loadedAuthority, spec.Target, receipt, seed, spec.AuthorityDirectories)
	if err != nil {
		return out, err
	}
	roots, err := validateHashiCorpAuthorityRootSetDestinations(spec.Target, spec.AuthorityDirectories)
	if err != nil {
		return out, err
	}
	states, err := normalizeHashiCorpStateDirectories(spec.Target, spec.StateDirectories, true)
	if err != nil {
		return out, err
	}
	_, quarantines, err := validateHashiCorpAuthorityRootQuarantinePaths(spec.Target, roots, spec.AuthorityQuarantines)
	if err != nil {
		return out, err
	}
	seedQuarantine, err := filepath.Abs(spec.SeedQuarantineRoot)
	if err != nil || seedQuarantine == "." || seedQuarantine == string(filepath.Separator) {
		return out, fmt.Errorf("%w: invalid seed quarantine root", ErrMigrationMismatch)
	}
	if err := rejectHashiCorpStatePathSymlinks(seedQuarantine); err != nil {
		return out, err
	}
	for _, member := range spec.Target.Members {
		if !spec.allowRollbackPaths && states[member.NodeID] != filepath.Join(roots[member.NodeID], hashicorpStateDirName) {
			return out, fmt.Errorf("%w: state directory for %q must equal Authority root/hashicorp", ErrMigrationMismatch, member.NodeID)
		}
	}
	if err := ValidateHashiCorpAuthorityRootSet(spec.Target, loadedAuthority, roots); err != nil {
		return out, err
	}
	sidecars := make(map[string]HashiCorpFirstStartRestore, len(spec.Target.Members))
	for _, member := range spec.Target.Members {
		sidecar, loadErr := LoadHashiCorpFirstStartRestore(HashiCorpFirstStartRestorePath(roots[member.NodeID]))
		if loadErr != nil {
			return out, loadErr
		}
		if err := ValidateHashiCorpFirstStartRestore(sidecar, loadedAuthority, spec.Target, receipt, seed, member.NodeID); err != nil {
			return out, err
		}
		got, inspectErr := inspectHashiCorpAuthoritySeedMember(spec.Target, member, states[member.NodeID])
		if inspectErr != nil {
			return out, inspectErr
		}
		want, ok := hashicorpSeedMember(seed, member.NodeID)
		if !ok || got != want {
			return out, fmt.Errorf("%w: initializing seed state for %q differs from inventory", ErrMigrationMismatch, member.NodeID)
		}
		sidecars[member.NodeID] = sidecar
		rootAuthority, loadErr := LoadAuthorityMigrationManifest(roots[member.NodeID])
		if loadErr != nil || rootAuthority != loadedAuthority || !sameMigrationIdentity(rootAuthority, loadedAuthority) {
			return out, fmt.Errorf("%w: Authority root manifest for %q differs", ErrMigrationMismatch, member.NodeID)
		}
		rootTarget, loadErr := LoadHashiCorpTargetManifest(HashiCorpTargetManifestPath(roots[member.NodeID]))
		rootTargetSHA, targetHashErr := hashicorpPreStartJSON(rootTarget)
		wantTargetSHA, wantHashErr := hashicorpPreStartJSON(spec.Target)
		if loadErr != nil || targetHashErr != nil || wantHashErr != nil || rootTargetSHA != wantTargetSHA || rootTarget.TargetDigest != spec.Target.TargetDigest {
			return out, fmt.Errorf("%w: target root manifest for %q differs", ErrMigrationMismatch, member.NodeID)
		}
	}
	if err := ValidateHashiCorpFirstStartRestoreBundle(bundle, loadedAuthority, spec.Target, receipt, seed, sidecars); err != nil {
		return out, err
	}
	fence, err := ReadMigrationFence(source, receipt.SourceFenceID)
	if err != nil {
		return out, err
	}
	if err := ValidateHashiCorpAuthoritySeedSourceFence(fence, loadedAuthority); err != nil {
		return out, err
	}
	fenceSHA := authorityConversionDigest(fence)
	if receipt.SourceFenceDigest != fenceSHA {
		normalizedFence := fence
		normalizedFence.Destination = loadedAuthority.Destination
		fenceSHA = authorityConversionDigest(normalizedFence)
	}
	if receipt.SourceFenceDigest != fenceSHA {
		return out, fmt.Errorf("%w: source fence digest differs from receipt", ErrMigrationMismatch)
	}
	receiptSHA, err := AuthorityConversionReceiptSHA256(receipt)
	if err != nil {
		return out, err
	}
	seedSHA, err := HashiCorpAuthoritySeedInventorySHA256(spec.Target, seed)
	if err != nil {
		return out, err
	}
	bundleSHA, err := hashicorpPreStartJSON(bundle)
	if err != nil {
		return out, err
	}
	authoritySHA, err := hashicorpPreStartJSON(loadedAuthority)
	if err != nil {
		return out, err
	}
	targetSHA, err := hashicorpPreStartJSON(spec.Target)
	if err != nil {
		return out, err
	}
	out = hashicorpPreStartObserved{sourceManifest: loadedAuthority, receipt: receipt, seed: seed, bundle: bundle, roots: roots, states: states, quarantines: quarantines, seedQuarantine: seedQuarantine, sidecars: sidecars, receiptSHA: receiptSHA, sourceCapturePath: sourceCapturePath, sourceCaptureSHA: sourceCaptureSHA, seedSHA: seedSHA, bundleSHA: bundleSHA, authoritySHA: authoritySHA, targetSHA: targetSHA, fenceSHA: fenceSHA, membershipSHA: membershipSHA}
	return out, nil
}

func buildHashiCorpPreStartPlan(spec HashiCorpPreStartExecutorSpec, observed hashicorpPreStartObserved, created time.Time) (HashiCorpPreStartPlan, error) {
	planVersion := hashicorpPreStartPlanVersion
	if observed.sourceCapturePath != "" {
		planVersion = hashicorpPreStartPlanVersionV2
	}
	plan := HashiCorpPreStartPlan{Format: hashicorpPreStartPlanFormat, FormatVersion: planVersion,
		Authority:            observed.sourceManifest,
		AuthorityMigrationID: observed.sourceManifest.MigrationID, AuthorityManifestSHA256: observed.authoritySHA,
		SourceDirectory: mustAbs(spec.SourceDirectory), SourceFenceID: observed.receipt.SourceFenceID, SourceFenceSHA256: observed.fenceSHA, SourceMembershipPath: absOptional(spec.SourceMembershipPath), SourceMembershipSHA256: observed.membershipSHA, SourceCutDigest: observed.sourceManifest.SourceDigest,
		TargetMigrationID: spec.Target.MigrationID, TargetManifestSHA256: observed.targetSHA, TargetDigest: spec.Target.TargetDigest,
		ReceiptPath: mustAbs(spec.ReceiptPath), ReceiptSHA256: observed.receiptSHA, SeedInventoryPath: mustAbs(spec.SeedInventoryPath), SeedInventorySHA256: observed.seedSHA,
		RestoreBundlePath: mustAbs(spec.RestoreBundlePath), RestoreBundleSHA256: observed.bundleSHA, SourceCapturePath: observed.sourceCapturePath, SourceCaptureSHA256: observed.sourceCaptureSHA, SeedQuarantineRoot: observed.seedQuarantine, CreatedAt: created.UTC().Format(time.RFC3339)}
	for _, member := range spec.Target.Members {
		sidecarSHA, err := HashiCorpFirstStartRestoreSHA256(observed.sidecars[member.NodeID])
		if err != nil {
			return HashiCorpPreStartPlan{}, err
		}
		plan.Members = append(plan.Members, HashiCorpPreStartPlanMember{NodeID: member.NodeID, AuthorityDirectory: observed.roots[member.NodeID], StateDirectory: observed.states[member.NodeID], AuthorityQuarantine: observed.quarantines[member.NodeID], RestoreSidecarSHA256: sidecarSHA})
	}
	sort.Slice(plan.Members, func(i, j int) bool { return plan.Members[i].NodeID < plan.Members[j].NodeID })
	if err := validateHashiCorpPreStartPlan(plan); err != nil {
		return HashiCorpPreStartPlan{}, err
	}
	return plan, nil
}

func validateHashiCorpPreStartPlanAgainstObserved(plan HashiCorpPreStartPlan, spec HashiCorpPreStartExecutorSpec, observed hashicorpPreStartObserved) error {
	if err := validateHashiCorpPreStartPlanCore(plan, spec, observed); err != nil {
		return err
	}
	for _, member := range plan.Members {
		if observed.roots[member.NodeID] != member.AuthorityDirectory || observed.states[member.NodeID] != member.StateDirectory || observed.quarantines[member.NodeID] != member.AuthorityQuarantine {
			return fmt.Errorf("%w: pre-start plan path for %q differs", ErrMigrationMismatch, member.NodeID)
		}
		sidecarSHA, err := HashiCorpFirstStartRestoreSHA256(observed.sidecars[member.NodeID])
		if err != nil || sidecarSHA != member.RestoreSidecarSHA256 {
			return fmt.Errorf("%w: restore sidecar for %q differs", ErrMigrationMismatch, member.NodeID)
		}
	}
	return nil
}

func validateHashiCorpPreStartPlanCore(plan HashiCorpPreStartPlan, spec HashiCorpPreStartExecutorSpec, observed hashicorpPreStartObserved) error {
	if err := validateHashiCorpPreStartPlan(plan); err != nil {
		return err
	}
	if !sameMigrationIdentity(plan.Authority, observed.sourceManifest) || plan.Authority.Source != observed.sourceManifest.Source || plan.AuthorityMigrationID != observed.sourceManifest.MigrationID || plan.AuthorityManifestSHA256 != observed.authoritySHA || plan.SourceDirectory != mustAbs(spec.SourceDirectory) || plan.SourceFenceID != observed.receipt.SourceFenceID || plan.SourceFenceSHA256 != observed.fenceSHA || plan.SourceMembershipPath != absOptional(spec.SourceMembershipPath) || plan.SourceMembershipSHA256 != observed.membershipSHA || plan.SourceCutDigest != observed.sourceManifest.SourceDigest || plan.TargetMigrationID != spec.Target.MigrationID || plan.TargetManifestSHA256 != observed.targetSHA || plan.TargetDigest != spec.Target.TargetDigest || plan.ReceiptPath != mustAbs(spec.ReceiptPath) || plan.ReceiptSHA256 != observed.receiptSHA || plan.SourceCapturePath != observed.sourceCapturePath || plan.SourceCaptureSHA256 != observed.sourceCaptureSHA || plan.SeedInventoryPath != mustAbs(spec.SeedInventoryPath) || plan.SeedInventorySHA256 != observed.seedSHA || plan.RestoreBundlePath != mustAbs(spec.RestoreBundlePath) || plan.RestoreBundleSHA256 != observed.bundleSHA || plan.SeedQuarantineRoot != observed.seedQuarantine {
		return fmt.Errorf("%w: pre-start plan evidence or path differs", ErrMigrationMismatch)
	}
	if len(plan.Members) != len(spec.Target.Members) {
		return fmt.Errorf("%w: pre-start plan member count differs", ErrMigrationMismatch)
	}
	return nil
}

func rejectStartedHashiCorpPreStart(plan HashiCorpPreStartPlan) error {
	for _, member := range plan.Members {
		for _, root := range []string{member.AuthorityDirectory, member.AuthorityQuarantine} {
			for _, name := range []string{
				authorityDatabaseFileName, authorityEngineFile, authorityConversionInventoryFile,
				HashiCorpFirstStartActivationHoldPath("."), HashiCorpFirstStartActivationReleasePath("."),
				HashiCorpFirstStartActivationAttemptPath("."), HashiCorpFirstStartActivationCompletePath("."),
				HashiCorpFirstStartServingHoldPath("."), HashiCorpFirstStartServingAuthorizationPath("."),
				HashiCorpFirstStartServingHistoryIntentPath("."), HashiCorpFirstStartServingHistoryOriginPath("."),
			} {
				base := filepath.Base(name)
				if _, err := os.Lstat(filepath.Join(root, base)); err == nil {
					return fmt.Errorf("%w: pre-start rollback refuses opened or authorized member %q (%s)", ErrMigrationMismatch, member.NodeID, base)
				} else if !errors.Is(err, os.ErrNotExist) {
					return err
				}
			}
		}
		stateDirectories := []string{member.StateDirectory, filepath.Join(plan.SeedQuarantineRoot, hashicorpStateNodeSuffix(member.NodeID))}
		for _, stateDirectory := range stateDirectories {
			for _, name := range []string{authorityDatabaseFileName, authorityEngineFile} {
				if _, err := os.Lstat(filepath.Join(stateDirectory, name)); err == nil {
					return fmt.Errorf("%w: pre-start rollback refuses state marker %q", ErrMigrationMismatch, name)
				} else if !errors.Is(err, os.ErrNotExist) {
					return err
				}
			}
		}
	}
	return nil
}

func planAuthorityManifest(plan HashiCorpPreStartPlan) AuthorityMigrationManifest {
	return plan.Authority
}
func planAuthorityDirectories(plan HashiCorpPreStartPlan) map[string]string {
	out := make(map[string]string, len(plan.Members))
	for _, m := range plan.Members {
		out[m.NodeID] = m.AuthorityDirectory
	}
	return out
}
func planAuthorityQuarantines(plan HashiCorpPreStartPlan) map[string]string {
	out := make(map[string]string, len(plan.Members))
	for _, m := range plan.Members {
		out[m.NodeID] = m.AuthorityQuarantine
	}
	return out
}
func planStateDirectories(plan HashiCorpPreStartPlan) map[string]string {
	out := make(map[string]string, len(plan.Members))
	for _, m := range plan.Members {
		out[m.NodeID] = m.StateDirectory
	}
	return out
}
func planAuthorityQuarantine(plan HashiCorpPreStartPlan, node string) string {
	for _, m := range plan.Members {
		if m.NodeID == node {
			return m.AuthorityQuarantine
		}
	}
	return ""
}
func mustAbs(path string) string { out, _ := filepath.Abs(path); return out }

func absOptional(path string) string {
	if strings.TrimSpace(path) == "" {
		return ""
	}
	return mustAbs(path)
}

func validateHashiCorpPreStartPlan(plan HashiCorpPreStartPlan) error {
	if plan.Format != hashicorpPreStartPlanFormat || (plan.FormatVersion != hashicorpPreStartPlanVersion && plan.FormatVersion != hashicorpPreStartPlanVersionV2) || !migrationIDPattern.MatchString(plan.AuthorityMigrationID) || !migrationIDPattern.MatchString(plan.TargetMigrationID) || !isLowerHex(plan.AuthorityManifestSHA256, 64) || !isLowerHex(plan.SourceFenceSHA256, 64) || !isLowerHex(plan.TargetManifestSHA256, 64) || !isLowerHex(plan.TargetDigest, 64) || !isLowerHex(plan.ReceiptSHA256, 64) || !isLowerHex(plan.SeedInventorySHA256, 64) || !isLowerHex(plan.RestoreBundleSHA256, 64) || len(plan.Members) == 0 {
		return fmt.Errorf("%w: invalid HashiCorp pre-start plan identity", ErrMigrationMismatch)
	}
	if plan.SourceDirectory == "" || plan.ReceiptPath == "" || plan.SeedInventoryPath == "" || plan.RestoreBundlePath == "" || plan.SeedQuarantineRoot == "" {
		return fmt.Errorf("%w: invalid HashiCorp pre-start plan paths", ErrMigrationMismatch)
	}
	if plan.SourceMembershipPath != "" && !isLowerHex(plan.SourceMembershipSHA256, 64) {
		return fmt.Errorf("%w: invalid source membership digest", ErrMigrationMismatch)
	}
	if plan.FormatVersion == hashicorpPreStartPlanVersion {
		if plan.SourceCapturePath != "" || plan.SourceCaptureSHA256 != "" {
			return fmt.Errorf("%w: v1 pre-start plan cannot carry source capture", ErrMigrationMismatch)
		}
	} else if plan.SourceCapturePath == "" || !isLowerHex(plan.SourceCaptureSHA256, 64) {
		return fmt.Errorf("%w: v2 pre-start plan requires source capture path and digest", ErrMigrationMismatch)
	}
	if _, err := time.Parse(time.RFC3339, plan.CreatedAt); err != nil {
		return fmt.Errorf("%w: invalid HashiCorp pre-start plan timestamp", ErrMigrationMismatch)
	}
	previous := ""
	seen := make(map[string]struct{}, len(plan.Members))
	for _, member := range plan.Members {
		if member.NodeID == "" || (previous != "" && member.NodeID <= previous) || member.AuthorityDirectory == "" || member.StateDirectory == "" || member.AuthorityQuarantine == "" || !isLowerHex(member.RestoreSidecarSHA256, 64) {
			return fmt.Errorf("%w: invalid HashiCorp pre-start member %q", ErrMigrationMismatch, member.NodeID)
		}
		if _, ok := seen[member.NodeID]; ok {
			return fmt.Errorf("%w: duplicate HashiCorp pre-start member %q", ErrMigrationMismatch, member.NodeID)
		}
		seen[member.NodeID] = struct{}{}
		previous = member.NodeID
	}
	return nil
}

func hashicorpPreStartJSON(value any) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// HashiCorpPreStartPlanSHA256 returns the canonical digest bound by a
// pre-start checkpoint. Callers that persist rollout state should use this
// helper instead of re-encoding the plan themselves, so the checkpoint and
// coordinator bind the exact validated JSON representation.
func HashiCorpPreStartPlanSHA256(plan HashiCorpPreStartPlan) (string, error) {
	if err := validateHashiCorpPreStartPlan(plan); err != nil {
		return "", err
	}
	return hashicorpPreStartJSON(plan)
}

// ValidateHashiCorpPreStartCheckpoint binds a loaded checkpoint to one
// validated immutable plan. It is intentionally side-effect free and is used
// by the rollout coordinator before an external target start.
func ValidateHashiCorpPreStartCheckpoint(plan HashiCorpPreStartPlan, checkpoint HashiCorpPreStartCheckpoint) error {
	if err := validateHashiCorpPreStartPlan(plan); err != nil {
		return err
	}
	if checkpoint.Format != hashicorpPreStartCheckpointFormat || checkpoint.FormatVersion != hashicorpPreStartCheckpointVersion || checkpoint.Phase != hashicorpPreStartCheckpointPhase || !isLowerHex(checkpoint.PlanSHA256, 64) {
		return fmt.Errorf("%w: invalid HashiCorp pre-start checkpoint", ErrMigrationMismatch)
	}
	created, err := time.Parse(time.RFC3339, checkpoint.CreatedAt)
	if err != nil || created.UTC().Format(time.RFC3339) != checkpoint.CreatedAt {
		return fmt.Errorf("%w: invalid HashiCorp pre-start checkpoint timestamp", ErrMigrationMismatch)
	}
	planSHA, err := hashicorpPreStartJSON(plan)
	if err != nil {
		return err
	}
	if checkpoint.PlanSHA256 != planSHA {
		return fmt.Errorf("%w: pre-start checkpoint is bound to a different plan", ErrMigrationMismatch)
	}
	return nil
}

func LoadHashiCorpPreStartPlan(path string) (HashiCorpPreStartPlan, error) {
	var plan HashiCorpPreStartPlan
	raw, err := readHashiCorpPreStartFile(path, maxHashicorpPreStartPlanBytes)
	if err != nil {
		return plan, err
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return plan, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&plan); err != nil {
		return plan, fmt.Errorf("%w: decode HashiCorp pre-start plan: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return plan, fmt.Errorf("%w: trailing HashiCorp pre-start plan data", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(plan)
	if err != nil || !bytes.Equal(raw, canonical) {
		return plan, fmt.Errorf("%w: non-canonical HashiCorp pre-start plan", ErrMigrationMismatch)
	}
	if err := validateHashiCorpPreStartPlan(plan); err != nil {
		return plan, err
	}
	return plan, nil
}

func PublishHashiCorpPreStartPlan(path string, plan HashiCorpPreStartPlan) error {
	if err := validateHashiCorpPreStartPlan(plan); err != nil {
		return err
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	return publishHashiCorpPreStartFile(path, raw, maxHashicorpPreStartPlanBytes, func(got []byte) error {
		if bytes.Equal(got, raw) {
			return nil
		}
		return ErrMigrationFork
	})
}

func LoadHashiCorpPreStartCheckpoint(path string) (HashiCorpPreStartCheckpoint, error) {
	var checkpoint HashiCorpPreStartCheckpoint
	raw, err := readHashiCorpPreStartFile(path, 32<<10)
	if err != nil {
		return checkpoint, err
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return checkpoint, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&checkpoint); err != nil {
		return checkpoint, fmt.Errorf("%w: decode HashiCorp pre-start checkpoint: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return checkpoint, fmt.Errorf("%w: trailing HashiCorp pre-start checkpoint data", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(checkpoint)
	if err != nil || !bytes.Equal(raw, canonical) {
		return checkpoint, fmt.Errorf("%w: non-canonical HashiCorp pre-start checkpoint", ErrMigrationMismatch)
	}
	if checkpoint.Format != hashicorpPreStartCheckpointFormat || checkpoint.FormatVersion != hashicorpPreStartCheckpointVersion || checkpoint.Phase != hashicorpPreStartCheckpointPhase || !isLowerHex(checkpoint.PlanSHA256, 64) {
		return checkpoint, fmt.Errorf("%w: invalid HashiCorp pre-start checkpoint", ErrMigrationMismatch)
	}
	if _, err := time.Parse(time.RFC3339, checkpoint.CreatedAt); err != nil {
		return checkpoint, fmt.Errorf("%w: invalid HashiCorp pre-start checkpoint timestamp", ErrMigrationMismatch)
	}
	return checkpoint, nil
}

func PublishHashiCorpPreStartCheckpoint(path string, checkpoint HashiCorpPreStartCheckpoint) error {
	raw, err := json.Marshal(checkpoint)
	if err != nil {
		return err
	}
	return publishHashiCorpPreStartFile(path, raw, 32<<10, func(got []byte) error {
		if bytes.Equal(got, raw) {
			return nil
		}
		return ErrMigrationFork
	})
}

func readHashiCorpPreStartFile(path string, max int64) ([]byte, error) {
	normalized, err := normalizeHashiCorpInventoryPath(path)
	if err != nil {
		return nil, err
	}
	info, err := os.Lstat(normalized)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() > max {
		return nil, fmt.Errorf("%w: HashiCorp pre-start file is not a bounded regular file", ErrMigrationMismatch)
	}
	return os.ReadFile(normalized)
}

func publishHashiCorpPreStartFile(path string, raw []byte, max int64, existing func([]byte) error) error {
	if int64(len(raw)) > max {
		return fmt.Errorf("%w: HashiCorp pre-start file exceeds size limit", ErrMigrationMismatch)
	}
	normalized, err := normalizeHashiCorpInventoryPath(path)
	if err != nil {
		return err
	}
	if got, readErr := readHashiCorpRegularFile(normalized, max); readErr == nil {
		if err := existing(got); err != nil {
			return err
		}
		// An exact retry may observe a file linked by another publisher before
		// that publisher syncs the containing directory. Sync here as well so
		// every successful retry preserves the no-replace durability boundary.
		return syncPreStartDirectory(filepath.Dir(normalized))
	} else if !errors.Is(readErr, os.ErrNotExist) {
		return readErr
	}
	if err := os.MkdirAll(filepath.Dir(normalized), 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(normalized), ".compactfs-hashicorp-pre-start-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Link(name, normalized); err != nil {
		if errors.Is(err, os.ErrExist) {
			got, readErr := readHashiCorpRegularFile(normalized, max)
			if readErr != nil {
				return readErr
			}
			if err := existing(got); err != nil {
				return err
			}
			// The winner may not have reached its directory fsync yet. A loser
			// must not report success before it has synced the same directory.
			return syncPreStartDirectory(filepath.Dir(normalized))
		}
		return err
	}
	return syncPreStartDirectory(filepath.Dir(normalized))
}

func syncPreStartDirectory(path string) error { return utils.SyncDir(path) }
