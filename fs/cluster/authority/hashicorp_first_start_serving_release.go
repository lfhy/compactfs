package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
	"unicode/utf8"

	"github.com/lfhy/compactfs/utils/raftstore"
)

const (
	hashicorpServingReleasePlanFormat              = "compactfs-hashicorp-first-start-serving-release-plan"
	hashicorpServingReleaseCompleteFormat          = "compactfs-hashicorp-first-start-serving-release-complete"
	hashicorpServingReleaseVersion                 = uint32(1)
	MaxHashiCorpFirstStartServingReleaseProofBytes = 32 << 20
	MaxHashiCorpFirstStartServingReleasePlanBytes  = 64 << 20
)

// HashiCorpFirstStartServingReleasePlan is an immutable trusted-operator intent.
// ProofBytes are opaque: no API in this file verifies their transition meaning.
// This plan is not a Raft decision, lease, or automatic rollout authorization.
type HashiCorpFirstStartServingReleasePlan struct {
	Format                   string                                    `json:"format"`
	FormatVersion            uint32                                    `json:"format_version"`
	Phase                    string                                    `json:"phase"`
	AuthorityService         string                                    `json:"authority_service"`
	TargetMigrationID        string                                    `json:"target_migration_id"`
	TargetDigest             string                                    `json:"target_digest"`
	ActivationHoldSHA256     string                                    `json:"activation_hold_sha256"`
	ActivationReleaseSHA256  string                                    `json:"activation_release_sha256"`
	CompletedInventorySHA256 string                                    `json:"completed_inventory_sha256"`
	CompletionNodeID         string                                    `json:"completion_node_id"`
	CompletionDirectory      string                                    `json:"completion_directory"`
	Completion               HashiCorpFirstStartActivationComplete     `json:"completion"`
	ProofBytes               []byte                                    `json:"proof_bytes"`
	ProofSHA256              string                                    `json:"proof_sha256"`
	AuthorizedAt             string                                    `json:"authorized_at"`
	Members                  []HashiCorpFirstStartServingReleaseMember `json:"members"`
	SHA256                   string                                    `json:"sha256,omitempty"`
}

type HashiCorpFirstStartServingReleaseMember struct {
	NodeID              string `json:"node_id"`
	Directory           string `json:"directory"`
	AuthorizationBytes  []byte `json:"authorization_bytes"`
	AuthorizationSHA256 string `json:"authorization_sha256"`
}

type HashiCorpFirstStartServingReleaseResult struct {
	Version    uint32 `json:"version"`
	PlanSHA256 string `json:"plan_sha256"`
	Members    int    `json:"members"`
	Complete   bool   `json:"complete"`
}

// HashiCorpFirstStartServingReleaseMemberCheck runs immediately before the
// history intent and authorization for one member. It lets a coordinator
// re-read a consensus-owned source fence between grants. This is a
// fail-closed observation hook; it does not make the source fence and the
// filesystem publication one atomic distributed transaction.
type HashiCorpFirstStartServingReleaseMemberCheck func(context.Context, HashiCorpFirstStartServingReleasePlan, HashiCorpFirstStartServingReleaseMember) error

type hashicorpFirstStartServingReleaseComplete struct {
	Format        string `json:"format"`
	FormatVersion uint32 `json:"format_version"`
	PlanSHA256    string `json:"plan_sha256"`
}

func HashiCorpFirstStartServingReleaseCompletePath(planPath string) string {
	return planPath + ".complete"
}

// PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition durably records
// the complete exact plan before any grant. The caller is the trusted operator
// and must have independently verified the external whole-target proof.
// Existing plans are reused only for the exact original arguments; they are
// never rebuilt from a newer leader, capture, proof or timestamp.
func PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition(ctx context.Context, planPath string, directories map[string]string, service, completionDirectory string, proofBytes []byte, authorizedAt time.Time) (HashiCorpFirstStartServingReleasePlan, error) {
	return prepareHashiCorpFirstStartServingRelease(ctx, planPath, directories, service, completionDirectory, proofBytes, authorizedAt, defaultFirstStartServingReleaseIO())
}

// ResumeHashiCorpFirstStartServingRelease publishes only the persisted exact
// grants. It never recaptures proof or infers zero writes from a pending phase.
// Every request still passes the original product quorum/generation gates.
// Errors return zero, even when a durable plan or grant subset remains.
func ResumeHashiCorpFirstStartServingRelease(ctx context.Context, planPath string, directories map[string]string) (HashiCorpFirstStartServingReleaseResult, error) {
	return resumeHashiCorpFirstStartServingRelease(ctx, planPath, directories, defaultFirstStartServingReleaseIO())
}

// ResumeHashiCorpFirstStartServingReleaseWithMemberCheck revalidates the
// caller's source fence immediately before each member grant. A failed check
// may leave an earlier grant durable; recovery therefore remains the caller's
// explicit fenced rollback responsibility.
func ResumeHashiCorpFirstStartServingReleaseWithMemberCheck(ctx context.Context, planPath string, directories map[string]string, check HashiCorpFirstStartServingReleaseMemberCheck) (HashiCorpFirstStartServingReleaseResult, error) {
	return resumeHashiCorpFirstStartServingReleaseWithMemberCheck(ctx, planPath, directories, defaultFirstStartServingReleaseIO(), check)
}

func prepareHashiCorpFirstStartServingRelease(ctx context.Context, planPath string, directories map[string]string, service, completionDirectory string, proofBytes []byte, authorizedAt time.Time, io firstStartServingReleaseIO) (HashiCorpFirstStartServingReleasePlan, error) {
	var zero HashiCorpFirstStartServingReleasePlan
	if err := servingReleaseContext(ctx); err != nil {
		return zero, err
	}
	if !validFirstStartAuthorityService(service) || authorizedAt.IsZero() {
		return zero, ErrMigrationMismatch
	}
	if len(proofBytes) == 0 || len(proofBytes) > MaxHashiCorpFirstStartServingReleaseProofBytes {
		return zero, raftstore.ErrObservationLimit
	}
	proof := append([]byte(nil), proofBytes...)
	roots, err := ownFirstStartServingReleaseDirectories(ctx, directories)
	if err != nil {
		return zero, err
	}
	path, err := firstStartServingReleasePlanPath(planPath, roots)
	if err != nil {
		return zero, err
	}
	completion, err := normalizeHashiCorpEvidenceDirectory(completionDirectory)
	if err != nil {
		return zero, err
	}
	stamp := authorizedAt.UTC().Format(time.RFC3339)
	if _, err := os.Lstat(path); err == nil {
		plan, err := LoadHashiCorpFirstStartServingReleasePlan(path)
		if err != nil {
			return zero, err
		}
		if plan.AuthorityService != service || plan.CompletionDirectory != completion || plan.AuthorizedAt != stamp || !bytes.Equal(plan.ProofBytes, proof) {
			return zero, ErrMigrationFork
		}
		if err := validateFirstStartServingReleaseCurrent(ctx, plan, roots); err != nil {
			return zero, err
		}
		if _, err := firstStartServingReleaseGrants(ctx, plan, false, false); err != nil {
			return zero, err
		}
		completed, err := json.Marshal(hashicorpFirstStartServingReleaseComplete{hashicorpServingReleaseCompleteFormat, hashicorpServingReleaseVersion, plan.SHA256})
		if err != nil {
			return zero, err
		}
		if err := firstStartServingReleaseExisting(HashiCorpFirstStartServingReleaseCompletePath(path), completed, maxHashicorpFirstStartActivationBytes); err != nil {
			return zero, err
		}
		raw, err := MarshalHashiCorpFirstStartServingReleasePlan(plan)
		if err != nil {
			return zero, err
		}
		if err := ensureFirstStartServingReleaseDurable(ctx, path, raw, MaxHashiCorpFirstStartServingReleasePlanBytes, io); err != nil {
			return zero, err
		}
		if err := servingReleaseContext(ctx); err != nil {
			return zero, err
		}
		return plan, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return zero, err
	}
	if _, err := os.Lstat(HashiCorpFirstStartServingReleaseCompletePath(path)); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return zero, err
		}
		return zero, ErrMigrationFork
	}
	ids := firstStartServingReleaseIDs(roots)
	plan := HashiCorpFirstStartServingReleasePlan{Format: hashicorpServingReleasePlanFormat, FormatVersion: hashicorpServingReleaseVersion, Phase: "release_pending", AuthorityService: service, CompletionDirectory: completion, ProofBytes: proof, ProofSHA256: firstStartServingSHA(proof), AuthorizedAt: stamp}
	completionFound := false
	for _, id := range ids {
		if err := servingReleaseContext(ctx); err != nil {
			return zero, err
		}
		auth, _, err := buildHashiCorpFirstStartServingAuthorizationForVerifiedTransition(roots[id], id, service, completion, plan.ProofSHA256, authorizedAt)
		if err != nil {
			return zero, err
		}
		binding, err := loadFirstStartServingBinding(roots[id], id, service)
		if err != nil {
			return zero, err
		}
		if len(plan.Members) == 0 {
			plan.TargetMigrationID, plan.TargetDigest = binding.target.MigrationID, binding.target.TargetDigest
			plan.ActivationHoldSHA256, plan.ActivationReleaseSHA256, plan.CompletedInventorySHA256 = auth.ActivationHoldSHA256, auth.ActivationReleaseSHA256, auth.CompletedInventorySHA256
			plan.CompletionNodeID, plan.Completion = auth.CompletionNodeID, auth.Completion
		}
		if roots[id] == completion && id == auth.CompletionNodeID {
			completionFound = true
		}
		raw, err := MarshalHashiCorpFirstStartServingAuthorization(auth)
		if err != nil {
			return zero, err
		}
		plan.Members = append(plan.Members, HashiCorpFirstStartServingReleaseMember{NodeID: id, Directory: roots[id], AuthorizationBytes: raw, AuthorizationSHA256: firstStartServingSHA(raw)})
	}
	if !completionFound {
		return zero, fmt.Errorf("%w: completion directory is not its exact target member", ErrMigrationMismatch)
	}
	if err := validateFirstStartServingReleasePlan(plan, false); err != nil {
		return zero, err
	}
	if err := validateFirstStartServingReleaseCurrent(ctx, plan, roots); err != nil {
		return zero, err
	}
	// Before the first durable plan, no member may already be authorized.
	if _, err := firstStartServingReleaseGrants(ctx, plan, true, false); err != nil {
		return zero, err
	}
	unsigned, err := json.Marshal(plan)
	if err != nil {
		return zero, err
	}
	if len(unsigned) > MaxHashiCorpFirstStartServingReleasePlanBytes {
		return zero, raftstore.ErrObservationLimit
	}
	plan.SHA256 = firstStartServingSHA(unsigned)
	raw, err := MarshalHashiCorpFirstStartServingReleasePlan(plan)
	if err != nil {
		return zero, err
	}
	if err := servingReleaseContext(ctx); err != nil {
		return zero, err
	}
	if err := publishFirstStartServingReleaseFile(path, raw, MaxHashiCorpFirstStartServingReleasePlanBytes, io); err != nil {
		return zero, err
	}
	if err := ensureFirstStartServingReleaseDurable(ctx, path, raw, MaxHashiCorpFirstStartServingReleasePlanBytes, io); err != nil {
		return zero, err
	}
	if err := servingReleaseContext(ctx); err != nil {
		return zero, err
	}
	return plan, nil
}

func resumeHashiCorpFirstStartServingRelease(ctx context.Context, planPath string, directories map[string]string, io firstStartServingReleaseIO) (HashiCorpFirstStartServingReleaseResult, error) {
	return resumeHashiCorpFirstStartServingReleaseWithMemberCheck(ctx, planPath, directories, io, nil)
}

func resumeHashiCorpFirstStartServingReleaseWithMemberCheck(ctx context.Context, planPath string, directories map[string]string, io firstStartServingReleaseIO, check HashiCorpFirstStartServingReleaseMemberCheck) (HashiCorpFirstStartServingReleaseResult, error) {
	var zero HashiCorpFirstStartServingReleaseResult
	if err := servingReleaseContext(ctx); err != nil {
		return zero, err
	}
	roots, err := ownFirstStartServingReleaseDirectories(ctx, directories)
	if err != nil {
		return zero, err
	}
	path, err := firstStartServingReleasePlanPath(planPath, roots)
	if err != nil {
		return zero, err
	}
	plan, err := LoadHashiCorpFirstStartServingReleasePlan(path)
	if err != nil {
		return zero, err
	}
	if err := validateFirstStartServingReleaseCurrent(ctx, plan, roots); err != nil {
		return zero, err
	}
	completeRaw, err := json.Marshal(hashicorpFirstStartServingReleaseComplete{hashicorpServingReleaseCompleteFormat, hashicorpServingReleaseVersion, plan.SHA256})
	if err != nil {
		return zero, err
	}
	if err := firstStartServingReleaseExisting(HashiCorpFirstStartServingReleaseCompletePath(path), completeRaw, maxHashicorpFirstStartActivationBytes); err != nil {
		return zero, err
	}
	present, err := firstStartServingReleaseGrants(ctx, plan, false, false)
	if err != nil {
		return zero, err
	}
	raw, err := MarshalHashiCorpFirstStartServingReleasePlan(plan)
	if err != nil {
		return zero, err
	}
	// A prior Link/Rename may have become visible even when directory Sync
	// failed. Re-establish both durability edges before any grant on every retry.
	if err := ensureFirstStartServingReleaseDurable(ctx, path, raw, MaxHashiCorpFirstStartServingReleasePlanBytes, io); err != nil {
		return zero, err
	}
	for _, member := range plan.Members {
		if err := servingReleaseContext(ctx); err != nil {
			return zero, err
		}
		if err := validateFirstStartServingReleaseMember(plan, member); err != nil {
			return zero, err
		}
		if check != nil {
			if err := check(ctx, plan, member); err != nil {
				return zero, err
			}
		}
		binding, err := loadFirstStartServingBinding(member.Directory, member.NodeID, plan.AuthorityService)
		if err != nil {
			return zero, err
		}
		if err := ensureFirstStartServingHistoryIntent(ctx, binding, member.AuthorizationBytes, io); err != nil {
			return zero, err
		}
		grantPath := HashiCorpFirstStartServingAuthorizationPath(member.Directory)
		if !present[member.NodeID] {
			if err := io.PublishGrant(grantPath, append([]byte(nil), member.AuthorizationBytes...)); err != nil {
				return zero, err
			}
		}
		if err := ensureFirstStartServingReleaseDurable(ctx, grantPath, member.AuthorizationBytes, maxHashicorpFirstStartActivationBytes, io); err != nil {
			return zero, err
		}
	}
	if err := validateFirstStartServingReleaseCurrent(ctx, plan, roots); err != nil {
		return zero, err
	}
	if _, err := firstStartServingReleaseGrants(ctx, plan, false, true); err != nil {
		return zero, err
	}
	if err := ensureFirstStartServingReleaseDurable(ctx, path, raw, MaxHashiCorpFirstStartServingReleasePlanBytes, io); err != nil {
		return zero, err
	}
	if err := servingReleaseContext(ctx); err != nil {
		return zero, err
	}
	completePath := HashiCorpFirstStartServingReleaseCompletePath(path)
	if err := publishFirstStartServingReleaseFile(completePath, completeRaw, maxHashicorpFirstStartActivationBytes, io); err != nil {
		return zero, err
	}
	if err := ensureFirstStartServingReleaseDurable(ctx, completePath, completeRaw, maxHashicorpFirstStartActivationBytes, io); err != nil {
		return zero, err
	}
	if err := servingReleaseContext(ctx); err != nil {
		return zero, err
	}
	return HashiCorpFirstStartServingReleaseResult{Version: 1, PlanSHA256: plan.SHA256, Members: len(plan.Members), Complete: true}, nil
}

func MarshalHashiCorpFirstStartServingReleasePlan(plan HashiCorpFirstStartServingReleasePlan) ([]byte, error) {
	if err := validateFirstStartServingReleasePlan(plan, true); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxHashiCorpFirstStartServingReleasePlanBytes {
		return nil, raftstore.ErrObservationLimit
	}
	return raw, nil
}

func LoadHashiCorpFirstStartServingReleasePlan(planPath string) (HashiCorpFirstStartServingReleasePlan, error) {
	var zero HashiCorpFirstStartServingReleasePlan
	if err := rejectHashiCorpStatePathSymlinks(planPath); err != nil {
		return zero, err
	}
	raw, err := readHashiCorpRegularFile(planPath, MaxHashiCorpFirstStartServingReleasePlanBytes)
	if err != nil {
		return zero, err
	}
	var plan HashiCorpFirstStartServingReleasePlan
	if err := decodeHashiCorpObservedJSON(raw, &plan); err != nil {
		return zero, err
	}
	if err := validateFirstStartServingReleasePlan(plan, true); err != nil {
		return zero, err
	}
	return plan, nil
}

func validateFirstStartServingReleasePlan(plan HashiCorpFirstStartServingReleasePlan, digest bool) error {
	if plan.Format != hashicorpServingReleasePlanFormat || plan.FormatVersion != 1 || plan.Phase != "release_pending" || !validFirstStartAuthorityService(plan.AuthorityService) || plan.TargetMigrationID == "" || !isLowerHex(plan.TargetDigest, 64) || len(plan.Members) == 0 || len(plan.Members) > raftstore.MaxObservationRecords {
		return ErrMigrationMismatch
	}
	if len(plan.ProofBytes) == 0 || len(plan.ProofBytes) > MaxHashiCorpFirstStartServingReleaseProofBytes {
		return raftstore.ErrObservationLimit
	}
	if firstStartServingSHA(plan.ProofBytes) != plan.ProofSHA256 || !isLowerHex(plan.ActivationHoldSHA256, 64) || !isLowerHex(plan.ActivationReleaseSHA256, 64) || !isLowerHex(plan.CompletedInventorySHA256, 64) {
		return ErrMigrationMismatch
	}
	stamp, err := time.Parse(time.RFC3339, plan.AuthorizedAt)
	if err != nil || stamp.IsZero() || stamp.UTC().Format(time.RFC3339) != plan.AuthorizedAt {
		return ErrMigrationMismatch
	}
	if err := validateHashiCorpFirstStartActivationComplete(plan.Completion); err != nil {
		return err
	}
	if plan.Completion.HoldSHA256 != plan.ActivationHoldSHA256 || plan.Completion.ReleaseSHA256 != plan.ActivationReleaseSHA256 || plan.Completion.CompletedInventorySHA256 != plan.CompletedInventorySHA256 {
		return ErrMigrationMismatch
	}
	// A cheap raw lower bound prevents oversized caller-constructed DTOs
	// from reaching an unbounded JSON/base64 allocation before the final cap.
	used := len(plan.ProofBytes) + len(plan.TargetMigrationID) + len(plan.CompletionDirectory) + len(plan.CompletionNodeID)
	if used > MaxHashiCorpFirstStartServingReleasePlanBytes {
		return raftstore.ErrObservationLimit
	}
	previous := ""
	completionFound := false
	paths := make([]string, 0, len(plan.Members))
	for _, member := range plan.Members {
		if len(member.NodeID) > MaxHashiCorpFirstStartServingReleasePlanBytes-used {
			return raftstore.ErrObservationLimit
		}
		used += len(member.NodeID)
		if len(member.Directory) > MaxHashiCorpFirstStartServingReleasePlanBytes-used {
			return raftstore.ErrObservationLimit
		}
		used += len(member.Directory)
		if len(member.AuthorizationBytes) > MaxHashiCorpFirstStartServingReleasePlanBytes-used {
			return raftstore.ErrObservationLimit
		}
		used += len(member.AuthorizationBytes)
		if member.NodeID == "" || !utf8.ValidString(member.NodeID) || member.NodeID <= previous || !filepath.IsAbs(member.Directory) || filepath.Clean(member.Directory) != member.Directory || !utf8.ValidString(member.Directory) {
			return ErrMigrationMismatch
		}
		previous = member.NodeID
		paths = append(paths, member.Directory)
		if member.NodeID == plan.CompletionNodeID && member.Directory == plan.CompletionDirectory {
			completionFound = true
		}
		if len(member.AuthorizationBytes) == 0 || int64(len(member.AuthorizationBytes)) > maxHashicorpFirstStartActivationBytes {
			return raftstore.ErrObservationLimit
		}
		if firstStartServingSHA(member.AuthorizationBytes) != member.AuthorizationSHA256 {
			return ErrMigrationMismatch
		}
		var auth HashiCorpFirstStartServingAuthorization
		if err := decodeHashiCorpObservedJSON(member.AuthorizationBytes, &auth); err != nil {
			return err
		}
		if err := validateFirstStartServingAuthorization(auth); err != nil {
			return err
		}
		if auth.NodeID != member.NodeID || auth.AuthorityService != plan.AuthorityService || auth.ActivationHoldSHA256 != plan.ActivationHoldSHA256 || auth.ActivationReleaseSHA256 != plan.ActivationReleaseSHA256 || auth.CompletedInventorySHA256 != plan.CompletedInventorySHA256 || auth.TransitionProofSetSHA256 != plan.ProofSHA256 || auth.AuthorizedAt != plan.AuthorizedAt || auth.CompletionNodeID != plan.CompletionNodeID || auth.Completion != plan.Completion {
			return ErrMigrationMismatch
		}
	}
	if !completionFound {
		return ErrMigrationMismatch
	}
	if firstStartServingReleasePathsOverlap(paths) {
		return ErrMigrationMismatch
	}
	if digest {
		want := plan.SHA256
		plan.SHA256 = ""
		raw, err := json.Marshal(plan)
		if err != nil {
			return err
		}
		if !isLowerHex(want, 64) || firstStartServingSHA(raw) != want {
			return ErrMigrationMismatch
		}
	}
	return nil
}

func validateFirstStartServingReleaseCurrent(ctx context.Context, plan HashiCorpFirstStartServingReleasePlan, roots map[string]string) error {
	if len(roots) != len(plan.Members) {
		return ErrMigrationMismatch
	}
	for _, member := range plan.Members {
		if err := servingReleaseContext(ctx); err != nil {
			return err
		}
		if roots[member.NodeID] != member.Directory {
			return ErrMigrationMismatch
		}
		if err := validateFirstStartServingReleaseMember(plan, member); err != nil {
			return err
		}
	}
	complete, err := HashiCorpFirstStartActivationCompleted(plan.CompletionDirectory)
	if err != nil {
		return err
	}
	if !complete {
		return ErrMigrationMismatch
	}
	marker, err := LoadHashiCorpFirstStartActivationComplete(HashiCorpFirstStartActivationCompletePath(plan.CompletionDirectory))
	if err != nil {
		return err
	}
	if marker != plan.Completion {
		return ErrMigrationMismatch
	}
	return servingReleaseContext(ctx)
}

func validateFirstStartServingReleaseMember(plan HashiCorpFirstStartServingReleasePlan, member HashiCorpFirstStartServingReleaseMember) error {
	binding, err := loadFirstStartServingBinding(member.Directory, member.NodeID, plan.AuthorityService)
	if err != nil {
		return err
	}
	if binding.target.MigrationID != plan.TargetMigrationID || binding.target.TargetDigest != plan.TargetDigest || binding.holdSHA != plan.ActivationHoldSHA256 || len(binding.target.Members) != len(plan.Members) {
		return ErrMigrationMismatch
	}
	known := make(map[string]bool, len(binding.target.Members))
	for _, target := range binding.target.Members {
		known[target.NodeID] = true
	}
	for _, planned := range plan.Members {
		if !known[planned.NodeID] {
			return ErrMigrationMismatch
		}
	}
	release, sha, err := firstStartServingActivationRelease(binding)
	if err != nil {
		return err
	}
	if sha != plan.ActivationReleaseSHA256 || release.CompletedInventorySHA256 != plan.CompletedInventorySHA256 {
		return ErrMigrationMismatch
	}
	var auth HashiCorpFirstStartServingAuthorization
	if err := decodeHashiCorpObservedJSON(member.AuthorizationBytes, &auth); err != nil {
		return err
	}
	return validateFirstStartServingAuthorizationBinding(auth, binding, release, sha)
}

func firstStartServingReleaseGrants(ctx context.Context, plan HashiCorpFirstStartServingReleasePlan, absent, all bool) (map[string]bool, error) {
	present := make(map[string]bool, len(plan.Members))
	for _, member := range plan.Members {
		if err := servingReleaseContext(ctx); err != nil {
			return nil, err
		}
		binding, err := loadFirstStartServingBinding(member.Directory, member.NodeID, plan.AuthorityService)
		if err != nil {
			return nil, err
		}
		if err := validateFirstStartServingHistoryAuthorization(ctx, binding, member.AuthorizationBytes); err != nil {
			return nil, err
		}
		path := HashiCorpFirstStartServingAuthorizationPath(member.Directory)
		_, err = os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			if all {
				return nil, ErrMigrationMismatch
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		if absent {
			return nil, fmt.Errorf("%w: authorization exists before release plan", ErrMigrationFork)
		}
		if err := firstStartServingReleaseExisting(path, member.AuthorizationBytes, maxHashicorpFirstStartActivationBytes); err != nil {
			return nil, err
		}
		present[member.NodeID] = true
	}
	return present, nil
}

func firstStartServingReleaseExisting(path string, raw []byte, limit int64) error {
	if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
		return err
	}
	got, err := readHashiCorpRegularFile(path, limit)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !bytes.Equal(got, raw) {
		return ErrMigrationFork
	}
	return nil
}

func ownFirstStartServingReleaseDirectories(ctx context.Context, directories map[string]string) (map[string]string, error) {
	if len(directories) == 0 || len(directories) > raftstore.MaxObservationRecords {
		return nil, ErrMigrationMismatch
	}
	roots := make(map[string]string, len(directories))
	paths := make([]string, 0, len(directories))
	for id, directory := range directories {
		if err := servingReleaseContext(ctx); err != nil {
			return nil, err
		}
		if id == "" || !utf8.ValidString(id) || !utf8.ValidString(directory) {
			return nil, ErrMigrationMismatch
		}
		path, err := normalizeHashiCorpEvidenceDirectory(directory)
		if err != nil {
			return nil, err
		}
		roots[id] = path
		paths = append(paths, path)
	}
	if firstStartServingReleasePathsOverlap(paths) {
		return nil, ErrMigrationMismatch
	}
	return roots, nil
}

// Check every ancestor, rather than only adjacent lexical paths: a sibling
// such as /x/a- can sort between the overlapping /x/a and /x/a/b.
func firstStartServingReleasePathsOverlap(paths []string) bool {
	known := make(map[string]struct{}, len(paths))
	for _, path := range paths {
		if _, exists := known[path]; exists {
			return true
		}
		known[path] = struct{}{}
	}
	for _, path := range paths {
		for ancestor := filepath.Dir(path); ancestor != path; {
			if _, exists := known[ancestor]; exists {
				return true
			}
			parent := filepath.Dir(ancestor)
			if parent == ancestor {
				break
			}
			ancestor = parent
		}
	}
	return false
}

func firstStartServingReleaseIDs(roots map[string]string) []string {
	ids := make([]string, 0, len(roots))
	for id := range roots {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func firstStartServingReleasePlanPath(path string, roots map[string]string) (string, error) {
	if path == "" || !utf8.ValidString(path) {
		return "", ErrMigrationMismatch
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	absolute = filepath.Clean(absolute)
	for _, root := range roots {
		if pathsOverlap(root, absolute) || pathsOverlap(root, HashiCorpFirstStartServingReleaseCompletePath(absolute)) {
			return "", ErrMigrationMismatch
		}
	}
	if err := rejectHashiCorpStatePathSymlinks(absolute); err != nil {
		return "", err
	}
	if err := rejectHashiCorpStatePathSymlinks(HashiCorpFirstStartServingReleaseCompletePath(absolute)); err != nil {
		return "", err
	}
	info, err := os.Stat(filepath.Dir(absolute))
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", ErrMigrationMismatch
	}
	return absolute, nil
}

func servingReleaseContext(ctx context.Context) error {
	if ctx == nil {
		return errors.New("nil first-start serving release context")
	}
	return ctx.Err()
}
