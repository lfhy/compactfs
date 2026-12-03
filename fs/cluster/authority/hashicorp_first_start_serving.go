package authority

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

const (
	hashicorpFirstStartServingVersion             = uint32(1)
	hashicorpFirstStartServingHoldFormat          = "compactfs-hashicorp-first-start-serving-hold"
	hashicorpFirstStartServingAuthorizationFormat = "compactfs-hashicorp-first-start-serving-authorization"
	hashicorpFirstStartServingHoldFile            = "hashicorp-first-start-serving-hold.json"
	hashicorpFirstStartServingAuthorizationFile   = "hashicorp-first-start-serving-authorization.json"
)

// ErrFirstStartServingHeld means the explicitly opted-in target has not yet
// received its trusted operator's permanent migration admission authorization.
// It says nothing about the current leader, quorum, term, writer lease or data.
var ErrFirstStartServingHeld = errors.New("HashiCorp first-start product serving is held")

// HashiCorpFirstStartServingHold is a per-member leaf of the immutable v2
// activation anchor. It is distinct from activation: a leader must initialize
// its native services while external product requests remain held.
type HashiCorpFirstStartServingHold struct {
	Format               string `json:"format"`
	FormatVersion        uint32 `json:"format_version"`
	ActivationHoldSHA256 string `json:"activation_hold_sha256"`
	RestoreSidecarSHA256 string `json:"restore_sidecar_sha256"`
	NodeID               string `json:"node_id"`
	AuthorityService     string `json:"authority_service"`
}

// HashiCorpFirstStartServingAuthorization is a trusted operator declaration
// that it independently verified TransitionProofSetSHA256 for the entire fixed
// target. This package validates only its identity/evidence bindings; it does
// NOT load or validate that proof set's contents. Completion may be produced
// by any member of the exact target; followers need not first become leaders.
// The authorization is permanent for this migration, not term-bound. Every
// request still needs the product's original fresh quorum/generation gates.
type HashiCorpFirstStartServingAuthorization struct {
	Format                   string                                `json:"format"`
	FormatVersion            uint32                                `json:"format_version"`
	ActivationHoldSHA256     string                                `json:"activation_hold_sha256"`
	ServingHoldSHA256        string                                `json:"serving_hold_sha256"`
	NodeID                   string                                `json:"node_id"`
	AuthorityService         string                                `json:"authority_service"`
	ActivationReleaseSHA256  string                                `json:"activation_release_sha256"`
	CompletedInventorySHA256 string                                `json:"completed_inventory_sha256"`
	TransitionProofSetSHA256 string                                `json:"transition_proof_set_sha256"`
	CompletionNodeID         string                                `json:"completion_node_id"`
	Completion               HashiCorpFirstStartActivationComplete `json:"completion"`
	AuthorizedAt             string                                `json:"authorized_at"`
}

func HashiCorpFirstStartServingHoldPath(directory string) string {
	return filepath.Join(directory, hashicorpFirstStartServingHoldFile)
}
func HashiCorpFirstStartServingAuthorizationPath(directory string) string {
	return filepath.Join(directory, hashicorpFirstStartServingAuthorizationFile)
}

func validFirstStartAuthorityService(service string) bool {
	return service == "meta" || service == "auth"
}

// PublishHashiCorpFirstStartServingHold creates the deterministic per-member
// leaf only after binding the real v2 anchor, restore sidecar and target member.
// Publication is no-replace, fsynced and exact-retry idempotent.
func PublishHashiCorpFirstStartServingHold(directory, nodeID, service string) error {
	path, err := normalizeHashiCorpEvidenceDirectory(directory)
	if err != nil {
		return err
	}
	hold, _, sidecarSHA, err := loadFirstStartServingAnchor(path, nodeID, service)
	if err != nil {
		return err
	}
	leaf, err := buildFirstStartServingHold(hold, nodeID, service, sidecarSHA)
	if err != nil {
		return err
	}
	raw, err := MarshalHashiCorpFirstStartServingHold(leaf)
	if err != nil {
		return err
	}
	if err := publishHashicorpFirstStartActivationFile(HashiCorpFirstStartServingHoldPath(path), raw); err != nil {
		return err
	}
	if hold.ServingProtocolVersion == HashiCorpFirstStartServingHistoryProtocolVersion {
		binding, err := loadFirstStartServingBindingBase(path, nodeID, service)
		if err != nil {
			return err
		}
		return publishFirstStartServingHistoryOrigin(context.Background(), binding, defaultFirstStartServingReleaseIO())
	}
	return nil
}

func MarshalHashiCorpFirstStartServingHold(hold HashiCorpFirstStartServingHold) ([]byte, error) {
	if err := validateFirstStartServingHold(hold); err != nil {
		return nil, err
	}
	return json.Marshal(hold)
}
func LoadHashiCorpFirstStartServingHold(path string) (HashiCorpFirstStartServingHold, error) {
	var out HashiCorpFirstStartServingHold
	if err := loadFirstStartServingRecord(path, &out); err != nil {
		return HashiCorpFirstStartServingHold{}, err
	}
	return out, nil
}
func HashiCorpFirstStartServingHoldSHA256(hold HashiCorpFirstStartServingHold) (string, error) {
	raw, err := MarshalHashiCorpFirstStartServingHold(hold)
	if err != nil {
		return "", err
	}
	return firstStartServingSHA(raw), nil
}

func MarshalHashiCorpFirstStartServingAuthorization(value HashiCorpFirstStartServingAuthorization) ([]byte, error) {
	if err := validateFirstStartServingAuthorization(value); err != nil {
		return nil, err
	}
	return json.Marshal(value)
}
func LoadHashiCorpFirstStartServingAuthorization(path string) (HashiCorpFirstStartServingAuthorization, error) {
	var out HashiCorpFirstStartServingAuthorization
	if err := loadFirstStartServingRecord(path, &out); err != nil {
		return HashiCorpFirstStartServingAuthorization{}, err
	}
	return out, nil
}

// PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition must be
// called only by the trusted operator AFTER it has verified the external whole
// target proof set. Supplying a well-shaped digest is not proof verification.
// Nothing in activation, Node.Start, a timer or this package calls it
// automatically. completionDirectory must contain a real matching completion
// chain; it may be another member's root because completion is leader-only.
func PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(directory, nodeID, service, completionDirectory, transitionProofSetSHA256 string, authorizedAt time.Time) error {
	return publishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(context.Background(), directory, nodeID, service, completionDirectory, transitionProofSetSHA256, authorizedAt, defaultFirstStartServingReleaseIO())
}

// Dependencies are local to this invocation, as for release-plan resume. An
// intent visible after failed Sync must be re-synchronized before any grant.
func publishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(ctx context.Context, directory, nodeID, service, completionDirectory, transitionProofSetSHA256 string, authorizedAt time.Time, ops firstStartServingReleaseIO) error {
	if err := servingReleaseContext(ctx); err != nil {
		return err
	}
	auth, path, err := buildHashiCorpFirstStartServingAuthorizationForVerifiedTransition(directory, nodeID, service, completionDirectory, transitionProofSetSHA256, authorizedAt)
	if err != nil {
		return err
	}
	raw, err := MarshalHashiCorpFirstStartServingAuthorization(auth)
	if err != nil {
		return err
	}
	binding, err := loadFirstStartServingBinding(path, nodeID, service)
	if err != nil {
		return err
	}
	if err := ensureFirstStartServingHistoryIntent(ctx, binding, raw, ops); err != nil {
		return err
	}
	if err := servingReleaseContext(ctx); err != nil {
		return err
	}
	grantPath := HashiCorpFirstStartServingAuthorizationPath(path)
	if err := ops.PublishGrant(grantPath, raw); err != nil {
		return err
	}
	if binding.hold.ServingProtocolVersion == HashiCorpFirstStartServingHistoryProtocolVersion {
		if err := ensureFirstStartServingReleaseDurable(ctx, grantPath, raw, maxHashicorpFirstStartActivationBytes, ops); err != nil {
			return err
		}
	}
	return servingReleaseContext(ctx)
}

// buildHashiCorpFirstStartServingAuthorizationForVerifiedTransition validates
// the unchanged original chain and constructs canonical authorization data only.
// It does not publish a record or verify external transition-proof contents.
func buildHashiCorpFirstStartServingAuthorizationForVerifiedTransition(directory, nodeID, service, completionDirectory, transitionProofSetSHA256 string, authorizedAt time.Time) (HashiCorpFirstStartServingAuthorization, string, error) {
	gate, err := NewHashiCorpFirstStartServingGate(directory, nodeID, service)
	if err != nil {
		return HashiCorpFirstStartServingAuthorization{}, "", err
	}
	if !gate.required {
		return HashiCorpFirstStartServingAuthorization{}, "", fmt.Errorf("%w: serving authorization requires v2 activation anchor", ErrMigrationMismatch)
	}
	binding, err := loadFirstStartServingBinding(gate.directory, nodeID, service)
	if err != nil {
		return HashiCorpFirstStartServingAuthorization{}, "", err
	}
	if binding.holdSHA != gate.holdSHA || binding.leafSHA != gate.leafSHA {
		return HashiCorpFirstStartServingAuthorization{}, "", fmt.Errorf("%w: serving anchor changed before authorization publication", ErrMigrationMismatch)
	}
	completionPath, err := normalizeHashiCorpEvidenceDirectory(completionDirectory)
	if err != nil {
		return HashiCorpFirstStartServingAuthorization{}, "", err
	}
	sidecar, err := LoadHashiCorpFirstStartRestore(HashiCorpFirstStartRestorePath(completionPath))
	if err != nil {
		return HashiCorpFirstStartServingAuthorization{}, "", err
	}
	other, err := loadFirstStartServingBinding(completionPath, sidecar.NodeID, service)
	if err != nil {
		return HashiCorpFirstStartServingAuthorization{}, "", err
	}
	if other.holdSHA != binding.holdSHA {
		return HashiCorpFirstStartServingAuthorization{}, "", fmt.Errorf("%w: completion belongs to a different target anchor", ErrMigrationMismatch)
	}
	complete, err := HashiCorpFirstStartActivationCompleted(completionPath)
	if err != nil {
		return HashiCorpFirstStartServingAuthorization{}, "", err
	}
	if !complete {
		return HashiCorpFirstStartServingAuthorization{}, "", fmt.Errorf("%w: completion member has not completed activation", ErrMigrationMismatch)
	}
	marker, err := LoadHashiCorpFirstStartActivationComplete(HashiCorpFirstStartActivationCompletePath(completionPath))
	if err != nil {
		return HashiCorpFirstStartServingAuthorization{}, "", err
	}
	release, releaseSHA, err := firstStartServingActivationRelease(binding)
	if err != nil {
		return HashiCorpFirstStartServingAuthorization{}, "", err
	}
	otherRelease, otherReleaseSHA, err := firstStartServingActivationRelease(other)
	if err != nil {
		return HashiCorpFirstStartServingAuthorization{}, "", err
	}
	if releaseSHA != otherReleaseSHA || release.CompletedInventorySHA256 != otherRelease.CompletedInventorySHA256 {
		return HashiCorpFirstStartServingAuthorization{}, "", fmt.Errorf("%w: completion member activation release differs", ErrMigrationMismatch)
	}
	auth := HashiCorpFirstStartServingAuthorization{Format: hashicorpFirstStartServingAuthorizationFormat, FormatVersion: hashicorpFirstStartServingVersion,
		ActivationHoldSHA256: binding.holdSHA, ServingHoldSHA256: binding.leafSHA, NodeID: nodeID, AuthorityService: service,
		ActivationReleaseSHA256: releaseSHA, CompletedInventorySHA256: release.CompletedInventorySHA256,
		TransitionProofSetSHA256: transitionProofSetSHA256, CompletionNodeID: sidecar.NodeID, Completion: marker, AuthorizedAt: authorizedAt.UTC().Format(time.RFC3339)}
	if err := validateFirstStartServingAuthorizationBinding(auth, binding, release, releaseSHA); err != nil {
		return HashiCorpFirstStartServingAuthorization{}, "", err
	}
	return auth, gate.directory, nil
}

// HashiCorpFirstStartServingGate is immutable except for a local tamper-detect
// latch after its first valid authorization. That latch is not a lease, cache
// of quorum evidence or a distributed lock. Legacy gates cache compatibility
// at construction and perform no request-time filesystem I/O.
type HashiCorpFirstStartServingGate struct {
	directory, nodeID, service string
	required                   bool
	holdSHA, leafSHA           string
	authorizationSHA           atomic.Pointer[string]
}

func NewHashiCorpFirstStartServingGate(directory, nodeID, service string) (*HashiCorpFirstStartServingGate, error) {
	if strings.TrimSpace(nodeID) == "" || !validFirstStartAuthorityService(service) {
		return nil, fmt.Errorf("%w: invalid serving member/service", ErrMigrationMismatch)
	}
	path, err := normalizeHashiCorpEvidenceDirectory(directory)
	if err != nil {
		return nil, err
	}
	required, err := firstStartServingRequired(path)
	if err != nil {
		return nil, err
	}
	gate := &HashiCorpFirstStartServingGate{directory: path, nodeID: nodeID, service: service, required: required}
	if !required {
		return gate, nil
	}
	binding, err := loadFirstStartServingBinding(path, nodeID, service)
	if err != nil {
		return nil, err
	}
	gate.holdSHA, gate.leafSHA = binding.holdSHA, binding.leafSHA
	return gate, nil
}

// Check authorizes only permanent migration admission. It never bypasses the
// caller's ordinary leader/quorum/lease/fencing checks. A required gate reads
// its fixed anchor/leaf and authorization every time and fails closed on
// deletion or drift, including after activation completion and cold restart.
func (g *HashiCorpFirstStartServingGate) Check(ctx context.Context) error {
	if ctx == nil {
		return errors.New("nil first-start serving context")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if g == nil {
		return fmt.Errorf("%w: nil first-start serving gate", ErrMigrationMismatch)
	}
	if !g.required {
		return nil
	}
	binding, err := loadFirstStartServingBinding(g.directory, g.nodeID, g.service)
	if err != nil {
		return err
	}
	if binding.holdSHA != g.holdSHA || binding.leafSHA != g.leafSHA {
		return fmt.Errorf("%w: serving anchor/leaf drifted", ErrMigrationMismatch)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := os.Lstat(HashiCorpFirstStartServingAuthorizationPath(g.directory)); errors.Is(err, os.ErrNotExist) {
		return ErrFirstStartServingHeld
	} else if err != nil {
		return err
	}
	auth, err := LoadHashiCorpFirstStartServingAuthorization(HashiCorpFirstStartServingAuthorizationPath(g.directory))
	if err != nil {
		return err
	}
	release, releaseSHA, err := firstStartServingActivationRelease(binding)
	if err != nil {
		return err
	}
	if err := validateFirstStartServingAuthorizationBinding(auth, binding, release, releaseSHA); err != nil {
		return err
	}
	raw, err := MarshalHashiCorpFirstStartServingAuthorization(auth)
	if err != nil {
		return err
	}
	digest := firstStartServingSHA(raw)
	if err := ctx.Err(); err != nil {
		return err
	}
	if old := g.authorizationSHA.Load(); old != nil {
		if *old != digest {
			return fmt.Errorf("%w: serving authorization drifted", ErrMigrationMismatch)
		}
	} else if !g.authorizationSHA.CompareAndSwap(nil, &digest) {
		if *g.authorizationSHA.Load() != digest {
			return fmt.Errorf("%w: serving authorization changed during validation", ErrMigrationMismatch)
		}
	}
	return ctx.Err()
}

type firstStartServingBinding struct {
	directory        string
	hold             HashiCorpFirstStartActivationHold
	target           HashiCorpTargetManifest
	leaf             HashiCorpFirstStartServingHold
	holdSHA, leafSHA string
	// Capture's charged static reader already owns and validated this release.
	// Reuse it during history validation rather than perform uncharged I/O.
	release    *HashiCorpFirstStartActivationRelease
	releaseSHA string
}

func firstStartServingRequired(directory string) (bool, error) {
	_, err := os.Lstat(HashiCorpFirstStartActivationHoldPath(directory))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	hasHold := err == nil
	if !hasHold {
		for _, path := range []string{HashiCorpFirstStartServingHoldPath(directory), HashiCorpFirstStartServingAuthorizationPath(directory), HashiCorpFirstStartRestorePath(directory), HashiCorpFirstStartActivationReleasePath(directory), HashiCorpFirstStartActivationAttemptPath(directory), HashiCorpFirstStartActivationCompletePath(directory), HashiCorpFirstStartServingHistoryOriginPath(directory), HashiCorpFirstStartServingHistoryIntentPath(directory)} {
			if _, err := os.Lstat(path); err == nil {
				return false, fmt.Errorf("%w: first-start serving evidence exists without activation anchor", ErrMigrationMismatch)
			} else if !errors.Is(err, os.ErrNotExist) {
				return false, err
			}
		}
		return false, nil
	}
	hold, err := LoadHashiCorpFirstStartActivationHold(directory)
	if err != nil {
		return false, err
	}
	if hold.RequireServing {
		return true, nil
	}
	for _, path := range []string{HashiCorpFirstStartServingHoldPath(directory), HashiCorpFirstStartServingAuthorizationPath(directory), HashiCorpFirstStartServingHistoryOriginPath(directory), HashiCorpFirstStartServingHistoryIntentPath(directory)} {
		if _, err := os.Lstat(path); err == nil {
			return false, fmt.Errorf("%w: serving evidence mixed with legacy activation anchor", ErrMigrationMismatch)
		} else if !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
	}
	return false, nil
}

func validateHashiCorpFirstStartServingRuntime(directory, nodeID string) error {
	path, err := normalizeHashiCorpEvidenceDirectory(directory)
	if err != nil {
		return err
	}
	required, err := firstStartServingRequired(path)
	if err != nil {
		return err
	}
	if !required {
		return nil
	}
	hold, err := LoadHashiCorpFirstStartActivationHold(path)
	if err != nil {
		return err
	}
	_, err = loadFirstStartServingBinding(path, nodeID, hold.AuthorityService)
	return err
}

func loadFirstStartServingAnchor(directory, nodeID, service string) (HashiCorpFirstStartActivationHold, HashiCorpTargetManifest, string, error) {
	var zero HashiCorpFirstStartActivationHold
	var noTarget HashiCorpTargetManifest
	hold, err := LoadHashiCorpFirstStartActivationHold(directory)
	if err != nil {
		return zero, noTarget, "", err
	}
	if !hold.RequireServing || hold.FormatVersion != hashicorpFirstStartServingActivationVersion || hold.AuthorityService != service || !validFirstStartAuthorityService(service) {
		return zero, noTarget, "", fmt.Errorf("%w: serving anchor scope/protocol differs", ErrMigrationMismatch)
	}
	if hold.ServingProtocolVersion != HashiCorpFirstStartServingHistoryProtocolVersion {
		if err := rejectFirstStartServingHistoryFiles(directory); err != nil {
			return zero, noTarget, "", err
		}
	}
	if err := validateHashiCorpFirstStartActivationHoldRuntime(directory); err != nil {
		return zero, noTarget, "", err
	}
	target, err := LoadHashiCorpTargetManifest(HashiCorpTargetManifestPath(directory))
	if err != nil {
		return zero, noTarget, "", err
	}
	manifest, exists, err := readAuthorityMigration(directory)
	if err != nil {
		return zero, noTarget, "", err
	}
	if !exists {
		return zero, noTarget, "", fmt.Errorf("%w: serving anchor has no migration manifest", ErrMigrationMismatch)
	}
	if err := ValidateHashiCorpTargetManifestForAuthority(target, manifest); err != nil {
		return zero, noTarget, "", err
	}
	sidecar, err := LoadHashiCorpFirstStartRestore(HashiCorpFirstStartRestorePath(directory))
	if err != nil {
		return zero, noTarget, "", err
	}
	if !targetHasFirstStartMember(target, nodeID) || sidecar.NodeID != nodeID || sidecar.AuthorityMigrationID != hold.AuthorityMigrationID || sidecar.TargetMigrationID != hold.TargetMigrationID || sidecar.TargetDigest != hold.TargetDigest || sidecar.SeedInventorySHA256 != hold.SeedInventorySHA256 {
		return zero, noTarget, "", fmt.Errorf("%w: serving sidecar/member differs from anchor", ErrMigrationMismatch)
	}
	raw, err := MarshalHashiCorpFirstStartRestore(sidecar)
	if err != nil {
		return zero, noTarget, "", err
	}
	return hold, target, firstStartServingSHA(raw), nil
}

func loadFirstStartServingBinding(directory, nodeID, service string) (firstStartServingBinding, error) {
	var zero firstStartServingBinding
	binding, err := loadFirstStartServingBindingBase(directory, nodeID, service)
	if err != nil {
		return zero, err
	}
	if binding.hold.ServingProtocolVersion == HashiCorpFirstStartServingHistoryProtocolVersion {
		if _, err := readFirstStartServingHistory(context.Background(), binding, nil); err != nil {
			return zero, err
		}
	}
	return binding, nil
}

func loadFirstStartServingBindingBase(directory, nodeID, service string) (firstStartServingBinding, error) {
	var zero firstStartServingBinding
	path, err := normalizeHashiCorpEvidenceDirectory(directory)
	if err != nil {
		return zero, err
	}
	hold, target, sidecarSHA, err := loadFirstStartServingAnchor(path, nodeID, service)
	if err != nil {
		return zero, err
	}
	want, err := buildFirstStartServingHold(hold, nodeID, service, sidecarSHA)
	if err != nil {
		return zero, err
	}
	leaf, err := LoadHashiCorpFirstStartServingHold(HashiCorpFirstStartServingHoldPath(path))
	if err != nil {
		return zero, err
	}
	if leaf != want {
		return zero, fmt.Errorf("%w: serving leaf differs from anchor/member", ErrMigrationMismatch)
	}
	holdSHA, err := HashiCorpFirstStartActivationHoldSHA256(hold)
	if err != nil {
		return zero, err
	}
	leafSHA, err := HashiCorpFirstStartServingHoldSHA256(leaf)
	if err != nil {
		return zero, err
	}
	return firstStartServingBinding{directory: path, hold: hold, target: target, leaf: leaf, holdSHA: holdSHA, leafSHA: leafSHA}, nil
}

func buildFirstStartServingHold(hold HashiCorpFirstStartActivationHold, nodeID, service, sidecarSHA string) (HashiCorpFirstStartServingHold, error) {
	if err := validateHashiCorpFirstStartActivationHold(hold); err != nil {
		return HashiCorpFirstStartServingHold{}, err
	}
	if !hold.RequireServing || hold.AuthorityService != service {
		return HashiCorpFirstStartServingHold{}, fmt.Errorf("%w: serving leaf requires matching v2 scope", ErrMigrationMismatch)
	}
	digest, err := HashiCorpFirstStartActivationHoldSHA256(hold)
	if err != nil {
		return HashiCorpFirstStartServingHold{}, err
	}
	leaf := HashiCorpFirstStartServingHold{Format: hashicorpFirstStartServingHoldFormat, FormatVersion: hashicorpFirstStartServingVersion, ActivationHoldSHA256: digest, RestoreSidecarSHA256: sidecarSHA, NodeID: nodeID, AuthorityService: service}
	return leaf, validateFirstStartServingHold(leaf)
}

func firstStartServingActivationRelease(binding firstStartServingBinding) (HashiCorpFirstStartActivationRelease, string, error) {
	release, err := loadHashiCorpFirstStartActivationRelease(binding.directory)
	if err != nil {
		return release, "", err
	}
	if release.HoldSHA256 != binding.holdSHA || release.RolloutMigrationID != binding.hold.RolloutMigrationID {
		return release, "", fmt.Errorf("%w: serving activation release differs from anchor", ErrMigrationMismatch)
	}
	raw, err := MarshalHashiCorpFirstStartActivationRelease(release)
	if err != nil {
		return release, "", err
	}
	return release, firstStartServingSHA(raw), nil
}

func validateFirstStartServingAuthorizationBinding(auth HashiCorpFirstStartServingAuthorization, binding firstStartServingBinding, release HashiCorpFirstStartActivationRelease, releaseSHA string) error {
	if err := validateFirstStartServingAuthorization(auth); err != nil {
		return err
	}
	if auth.ActivationHoldSHA256 != binding.holdSHA || auth.ServingHoldSHA256 != binding.leafSHA || auth.NodeID != binding.leaf.NodeID || auth.AuthorityService != binding.leaf.AuthorityService || auth.ActivationReleaseSHA256 != releaseSHA || auth.CompletedInventorySHA256 != release.CompletedInventorySHA256 || !targetHasFirstStartMember(binding.target, auth.CompletionNodeID) {
		return fmt.Errorf("%w: serving authorization differs from target/activation evidence", ErrMigrationMismatch)
	}
	complete := auth.Completion
	if complete.RolloutMigrationID != binding.hold.RolloutMigrationID || complete.HoldSHA256 != binding.holdSHA || complete.ReleaseSHA256 != releaseSHA || complete.CompletedInventorySHA256 != release.CompletedInventorySHA256 {
		return fmt.Errorf("%w: embedded activation completion differs from serving chain", ErrMigrationMismatch)
	}
	return nil
}

func validateFirstStartServingHold(hold HashiCorpFirstStartServingHold) error {
	if hold.Format != hashicorpFirstStartServingHoldFormat || hold.FormatVersion != hashicorpFirstStartServingVersion || !isLowerHex(hold.ActivationHoldSHA256, sha256.Size*2) || !isLowerHex(hold.RestoreSidecarSHA256, sha256.Size*2) || strings.TrimSpace(hold.NodeID) == "" || !validFirstStartAuthorityService(hold.AuthorityService) {
		return fmt.Errorf("%w: invalid first-start serving hold", ErrMigrationMismatch)
	}
	return nil
}
func validateFirstStartServingAuthorization(auth HashiCorpFirstStartServingAuthorization) error {
	if auth.Format != hashicorpFirstStartServingAuthorizationFormat || auth.FormatVersion != hashicorpFirstStartServingVersion || !validFirstStartAuthorityService(auth.AuthorityService) || strings.TrimSpace(auth.NodeID) == "" || strings.TrimSpace(auth.CompletionNodeID) == "" {
		return fmt.Errorf("%w: invalid first-start serving authorization", ErrMigrationMismatch)
	}
	for _, digest := range []string{auth.ActivationHoldSHA256, auth.ServingHoldSHA256, auth.ActivationReleaseSHA256, auth.CompletedInventorySHA256, auth.TransitionProofSetSHA256} {
		if !isLowerHex(digest, sha256.Size*2) {
			return fmt.Errorf("%w: invalid first-start serving authorization digest", ErrMigrationMismatch)
		}
	}
	stamp, err := time.Parse(time.RFC3339, auth.AuthorizedAt)
	if err != nil || stamp.UTC().Format(time.RFC3339) != auth.AuthorizedAt {
		return fmt.Errorf("%w: invalid serving authorization timestamp", ErrMigrationMismatch)
	}
	return validateHashiCorpFirstStartActivationComplete(auth.Completion)
}
func targetHasFirstStartMember(target HashiCorpTargetManifest, nodeID string) bool {
	for _, member := range target.Members {
		if member.NodeID == nodeID {
			return true
		}
	}
	return false
}
func firstStartServingSHA(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
func loadFirstStartServingRecord(path string, out any) error {
	if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
		return err
	}
	raw, err := readHashiCorpRegularFile(path, maxHashicorpFirstStartActivationBytes)
	if err != nil {
		return fmt.Errorf("%w: read first-start serving record: %v", ErrMigrationMismatch, err)
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return fmt.Errorf("%w: %v", ErrMigrationMismatch, err)
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil {
		return fmt.Errorf("%w: %v", ErrMigrationMismatch, err)
	}
	if err := d.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: trailing serving JSON", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(out)
	if err != nil || !bytes.Equal(raw, canonical) {
		return fmt.Errorf("%w: noncanonical serving JSON", ErrMigrationMismatch)
	}
	switch value := out.(type) {
	case *HashiCorpFirstStartServingHold:
		return validateFirstStartServingHold(*value)
	case *HashiCorpFirstStartServingAuthorization:
		return validateFirstStartServingAuthorization(*value)
	default:
		return fmt.Errorf("%w: unknown serving record", ErrMigrationMismatch)
	}
}
