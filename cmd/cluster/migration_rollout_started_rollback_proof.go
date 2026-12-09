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
	"sort"
	"strings"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
)

const (
	startedRollbackProofFormat  = "compactfs-migration-started-rollback-proof"
	startedRollbackProofVersion = uint32(1)
	startedRollbackProofOwner   = "owner_drain"
	startedRollbackProofTarget  = "target_stop"
)

// MigrationStartedRollbackProof is a caller-owned, strict evidence envelope.
// It records observations made after the started rollback intent was bound; it
// does not stop a service, release an Authority hold, or quarantine a path.
// Owner and target evidence are separate typed payloads so zero values cannot
// accidentally stand in for a missing stopped/drained observation.
type MigrationStartedRollbackProof struct {
	Format               string                          `json:"format"`
	FormatVersion        uint32                          `json:"format_version"`
	Kind                 string                          `json:"kind"`
	MigrationID          string                          `json:"migration_id"`
	AuthorityMigrationID string                          `json:"authority_migration_id"`
	NativeMigrationID    string                          `json:"native_migration_id"`
	Destination          cm.MigrationEngine              `json:"destination"`
	OperationToken       string                          `json:"operation_token"`
	SourceFenceSHA256    string                          `json:"source_fence_sha256"`
	OperationFenceSHA256 string                          `json:"operation_fence_sha256"`
	Owner                *MigrationStartedRollbackOwner  `json:"owner,omitempty"`
	Target               *MigrationStartedRollbackTarget `json:"target,omitempty"`
}

// MigrationStartedRollbackOwner is the proof emitted by the owner service
// after its durable drain/quiesce boundary. The evidence digest points to the
// independently retained service proof; an exit status or callback return is
// not accepted as a substitute.
type MigrationStartedRollbackOwner struct {
	AuthorityService      string `json:"authority_service"`
	OwnerIdentity         string `json:"owner_identity"`
	OwnerIncarnation      string `json:"owner_incarnation"`
	Drained               bool   `json:"drained"`
	AcceptedWrites        uint64 `json:"accepted_writes"`
	Serving               bool   `json:"serving"`
	QuiesceEvidenceSHA256 string `json:"quiesce_evidence_sha256"`
}

// MigrationStartedRollbackTarget is the proof emitted after every target
// member has been stopped and its post-stop inventory has been reread. Members
// are sorted by MemberID and must be complete and unique. Map/inventory
// digests are checked against the immutable started intent by the rollout
// validator; this codec never trusts command stdout.
type MigrationStartedRollbackTarget struct {
	TargetIdentity          string                                `json:"target_identity"`
	MemberSetSHA256         string                                `json:"member_set_sha256"`
	Stopped                 bool                                  `json:"stopped"`
	AcceptedWrites          uint64                                `json:"accepted_writes"`
	Serving                 bool                                  `json:"serving"`
	PreStopFrontierSHA256   string                                `json:"pre_stop_frontier_sha256"`
	PostStopInventorySHA256 string                                `json:"post_stop_inventory_sha256"`
	DestinationMapSHA256    string                                `json:"destination_map_sha256"`
	QuarantineMapSHA256     string                                `json:"quarantine_map_sha256"`
	Members                 []MigrationStartedRollbackMemberProof `json:"members"`
}

// MigrationStartedRollbackMemberProof binds one target member identity to
// its stopped/readback observation. A missing member, duplicate ID, serving
// member, or accepted write is rejected before any later executor step.
type MigrationStartedRollbackMemberProof struct {
	MemberID           string `json:"member_id"`
	Identity           string `json:"identity"`
	Stopped            bool   `json:"stopped"`
	AcceptedWrites     uint64 `json:"accepted_writes"`
	Serving            bool   `json:"serving"`
	ExitEvidenceSHA256 string `json:"exit_evidence_sha256"`
}

// MigrationStartedRollbackTargetCompletion is one caller-owned supervisor
// result for a target member. StopIntentSHA256 must be the digest of the
// member-specific durable stop intent; Completion must be the canonical marker
// published after the accepted RPC and process wait.
type MigrationStartedRollbackTargetCompletion struct {
	MemberID         string
	Identity         string
	StopIntentSHA256 string
	Completion       cm.HashiCorpTargetStopCompletion
}

// MigrationStartedRollbackTargetCompletionFile identifies one persisted
// supervisor marker and the immutable member/intent binding expected by the
// caller. Directory is where the completion marker is retained; IntentPath is
// the separately persisted accepted stop intent and may live elsewhere. The
// loader uses Authority's bounded canonical readers; it never follows a
// symlink or treats file presence as live target state.
type MigrationStartedRollbackTargetCompletionFile struct {
	Directory        string
	MemberID         string
	Identity         string
	StopIntentSHA256 string
	// IntentPath is the exact canonical stop-intent path accepted by the
	// target member. CompletionDirectory is intentionally independent: a
	// supervisor may retain its completion marker outside the target root, so
	// the path must be supplied and checked explicitly instead of inferred
	// from the marker directory.
	IntentPath string
}

// LoadMigrationStartedRollbackTargetCompletionsForManifest derives the
// immutable per-member bindings from one validated HashiCorp target manifest.
// Completion and intent directories are separate because a supervisor may
// retain its output outside the target root. Both maps must contain exactly
// the manifest member set; no caller-supplied identity, digest or path can
// silently select a different target member.
func LoadMigrationStartedRollbackTargetCompletionsForManifest(manifest cm.HashiCorpTargetManifest, completionDirectories, intentDirectories map[string]string) ([]MigrationStartedRollbackTargetCompletion, error) {
	if err := cm.ValidateHashiCorpTargetManifest(manifest); err != nil {
		return nil, fmt.Errorf("%w: validate target manifest for completion set: %v", ErrMigrationRolloutProof, err)
	}
	if len(completionDirectories) != len(manifest.Members) || len(intentDirectories) != len(manifest.Members) {
		return nil, fmt.Errorf("%w: target completion and intent directory sets must match manifest members", ErrMigrationRolloutProof)
	}
	files := make([]MigrationStartedRollbackTargetCompletionFile, 0, len(manifest.Members))
	for _, member := range manifest.Members {
		completionDirectory, completionOK := completionDirectories[member.NodeID]
		intentDirectory, intentOK := intentDirectories[member.NodeID]
		if !completionOK || !intentOK || strings.TrimSpace(completionDirectory) == "" || strings.TrimSpace(intentDirectory) == "" {
			return nil, fmt.Errorf("%w: missing completion or intent directory for target member %q", ErrMigrationRolloutProof, member.NodeID)
		}
		intentPath := cm.HashiCorpTargetStopIntentPath(intentDirectory)
		intent, err := cm.LoadHashiCorpTargetStopIntent(intentPath)
		if err != nil {
			return nil, fmt.Errorf("%w: load target stop intent for member %q: %v", ErrMigrationRolloutProof, member.NodeID, err)
		}
		if intent.NodeID != member.NodeID || intent.PeerNodeID != member.PeerNodeID || intent.Incarnation != member.Incarnation || intent.TargetMigrationID != manifest.MigrationID || intent.TargetDigest != manifest.TargetDigest || intent.ClusterID != manifest.ClusterID || intent.GroupID != manifest.GroupID || intent.Generation != manifest.Generation || intent.Epoch != manifest.Epoch {
			return nil, fmt.Errorf("%w: target stop intent differs from manifest member %q", ErrMigrationRolloutProof, member.NodeID)
		}
		intentSHA, err := cm.HashiCorpTargetStopIntentSHA256(intent)
		if err != nil {
			return nil, fmt.Errorf("%w: hash target stop intent for member %q: %v", ErrMigrationRolloutProof, member.NodeID, err)
		}
		files = append(files, MigrationStartedRollbackTargetCompletionFile{
			Directory: completionDirectory, MemberID: member.NodeID, Identity: member.Incarnation,
			StopIntentSHA256: intentSHA, IntentPath: intentPath,
		})
	}
	for memberID := range completionDirectories {
		if _, ok := manifestMemberByID(manifest, memberID); !ok {
			return nil, fmt.Errorf("%w: completion directory has unknown target member %q", ErrMigrationRolloutProof, memberID)
		}
	}
	for memberID := range intentDirectories {
		if _, ok := manifestMemberByID(manifest, memberID); !ok {
			return nil, fmt.Errorf("%w: intent directory has unknown target member %q", ErrMigrationRolloutProof, memberID)
		}
	}
	return LoadMigrationStartedRollbackTargetCompletions(files)
}

func manifestMemberByID(manifest cm.HashiCorpTargetManifest, memberID string) (cm.HashiCorpTargetMember, bool) {
	for _, member := range manifest.Members {
		if member.NodeID == memberID {
			return member, true
		}
	}
	return cm.HashiCorpTargetMember{}, false
}

// LoadMigrationStartedRollbackTargetCompletions loads every persisted
// completion marker in the caller-supplied set. The referenced stop intent is
// loaded and hashed first, and both its member ID and digest must match the
// descriptor; the completion's intent_path must match the same descriptor.
// Each path is validated by the Authority codecs before the set is returned to
// the proof adapter. Member, identity and stop-intent fields remain caller
// bindings and are checked again by BuildMigrationStartedRollbackTargetProofFromCompletions.
func LoadMigrationStartedRollbackTargetCompletions(files []MigrationStartedRollbackTargetCompletionFile) ([]MigrationStartedRollbackTargetCompletion, error) {
	if len(files) == 0 {
		return nil, fmt.Errorf("%w: target completion file set is empty", ErrMigrationRolloutProof)
	}
	completions := make([]MigrationStartedRollbackTargetCompletion, 0, len(files))
	for _, file := range files {
		if strings.TrimSpace(file.Directory) == "" {
			return nil, fmt.Errorf("%w: target completion directory is empty", ErrMigrationRolloutProof)
		}
		if strings.TrimSpace(file.MemberID) == "" || strings.TrimSpace(file.Identity) == "" || strings.TrimSpace(file.IntentPath) == "" {
			return nil, fmt.Errorf("%w: target completion file identity is empty", ErrMigrationRolloutProof)
		}
		if err := validateSHA256Digest("target stop intent", file.StopIntentSHA256); err != nil {
			return nil, err
		}
		if err := validateMigrationRolloutPath("target completion directory", file.Directory); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrMigrationRolloutProof, err)
		}
		intent, err := cm.LoadHashiCorpTargetStopIntent(file.IntentPath)
		if err != nil {
			return nil, fmt.Errorf("%w: load target stop intent %q: %v", ErrMigrationRolloutProof, file.IntentPath, err)
		}
		intentSHA, err := cm.HashiCorpTargetStopIntentSHA256(intent)
		if err != nil {
			return nil, fmt.Errorf("%w: hash target stop intent %q: %v", ErrMigrationRolloutProof, file.IntentPath, err)
		}
		if intentSHA != file.StopIntentSHA256 || intent.NodeID != file.MemberID || intent.Incarnation != file.Identity {
			return nil, fmt.Errorf("%w: target stop intent binding differs for member %q", ErrMigrationRolloutProof, file.MemberID)
		}
		path := cm.HashiCorpTargetStopCompletionPath(file.Directory)
		completion, err := cm.LoadHashiCorpTargetStopCompletion(path)
		if err != nil {
			return nil, fmt.Errorf("%w: load target completion %q: %v", ErrMigrationRolloutProof, path, err)
		}
		if completion.IntentPath != file.IntentPath {
			return nil, fmt.Errorf("%w: target completion intent path differs for member %q", ErrMigrationRolloutProof, file.MemberID)
		}
		completions = append(completions, MigrationStartedRollbackTargetCompletion{
			MemberID: file.MemberID, Identity: file.Identity, StopIntentSHA256: file.StopIntentSHA256, Completion: completion,
		})
	}
	return completions, nil
}

// BuildMigrationStartedRollbackTargetProofFromCompletionFiles loads strict
// persisted markers and then applies the same order-independent proof adapter
// as the in-memory completion path. It is a read-only evidence boundary.
func BuildMigrationStartedRollbackTargetProofFromCompletionFiles(intent MigrationStartedRollbackIntent, targetIdentity, preStopFrontierSHA256 string, files []MigrationStartedRollbackTargetCompletionFile) (MigrationStartedRollbackProof, error) {
	completions, err := LoadMigrationStartedRollbackTargetCompletions(files)
	if err != nil {
		return MigrationStartedRollbackProof{}, err
	}
	return BuildMigrationStartedRollbackTargetProofFromCompletions(intent, targetIdentity, preStopFrontierSHA256, completions)
}

// BuildMigrationStartedRollbackTargetProofFromCompletions converts complete
// per-member supervisor markers into the strict target proof consumed by the
// started rollback executor. Each completion must carry the same observed
// post-stop inventory digest, which becomes the proof's aggregate inventory,
// and the same stable target-state projection, which must equal the immutable
// intent's stable digest. The full intent TargetStateDigest remains the
// rollback restore baseline and is not used to predict stopped Raft bytes,
// because a graceful stop rewrites term/vote/log bytes. The stable projection
// excludes those volatile bytes, so it binds the observed members to the
// prepare-time target group without pretending byte identity. It never infers
// inventory, serving state, accepted writes, or Authority lifecycle from an
// exit status.
func BuildMigrationStartedRollbackTargetProofFromCompletions(intent MigrationStartedRollbackIntent, targetIdentity, preStopFrontierSHA256 string, completions []MigrationStartedRollbackTargetCompletion) (MigrationStartedRollbackProof, error) {
	if len(completions) == 0 {
		return MigrationStartedRollbackProof{}, fmt.Errorf("%w: target completion set is empty", ErrMigrationRolloutProof)
	}
	if strings.TrimSpace(targetIdentity) == "" {
		return MigrationStartedRollbackProof{}, fmt.Errorf("%w: target identity is empty", ErrMigrationRolloutProof)
	}
	if err := validateSHA256Digest("target pre-stop frontier", preStopFrontierSHA256); err != nil {
		return MigrationStartedRollbackProof{}, err
	}
	if intent.ProtocolVersion != startedRollbackIntentVersion || intent.TargetStableStateDigest == "" {
		return MigrationStartedRollbackProof{}, fmt.Errorf("%w: target proof requires a version 2 intent with a stable target-state projection", ErrMigrationRolloutProof)
	}
	if err := validateSHA256Digest("target stable state", intent.TargetStableStateDigest); err != nil {
		return MigrationStartedRollbackProof{}, err
	}
	ordered := append([]MigrationStartedRollbackTargetCompletion(nil), completions...)
	for i := range ordered {
		if strings.TrimSpace(ordered[i].MemberID) == "" || strings.TrimSpace(ordered[i].Identity) == "" {
			return MigrationStartedRollbackProof{}, fmt.Errorf("%w: target completion identity is empty", ErrMigrationRolloutProof)
		}
		if err := validateSHA256Digest("target stop intent", ordered[i].StopIntentSHA256); err != nil {
			return MigrationStartedRollbackProof{}, err
		}
		if ordered[i].Completion.MemberID != ordered[i].MemberID || ordered[i].Completion.StopIntentSHA256 != ordered[i].StopIntentSHA256 {
			return MigrationStartedRollbackProof{}, fmt.Errorf("%w: target completion binding differs for member %q", ErrMigrationRolloutProof, ordered[i].MemberID)
		}
		if ordered[i].Completion.IntentPath == "" || ordered[i].Completion.AcceptedAt == "" || ordered[i].Completion.TargetStateInventorySHA256 == "" || ordered[i].Completion.TargetStateStableSHA256 == "" {
			return MigrationStartedRollbackProof{}, fmt.Errorf("%w: target completion lacks accepted path, inventory, or stable projection for member %q", ErrMigrationRolloutProof, ordered[i].MemberID)
		}
		if _, err := cm.MarshalHashiCorpTargetStopCompletion(ordered[i].Completion); err != nil {
			return MigrationStartedRollbackProof{}, fmt.Errorf("%w: validate target completion for member %q: %v", ErrMigrationRolloutProof, ordered[i].MemberID, err)
		}
	}
	sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].MemberID < ordered[j].MemberID })
	memberProofs := make([]MigrationStartedRollbackMemberProof, 0, len(ordered))
	inventoryDigest := ""
	stableDigest := ""
	for i, item := range ordered {
		if i > 0 && item.MemberID == ordered[i-1].MemberID {
			return MigrationStartedRollbackProof{}, fmt.Errorf("%w: duplicate target completion member %q", ErrMigrationRolloutProof, item.MemberID)
		}
		// Every completion must carry the same aggregate post-stop inventory
		// digest and the same stable projection. The full digest describes the
		// stopped bytes that control-copy and quarantine reproduce; the stable
		// projection excludes volatile Raft bytes and must match the
		// prepare-time intent exactly.
		if inventoryDigest == "" {
			inventoryDigest = item.Completion.TargetStateInventorySHA256
		} else if item.Completion.TargetStateInventorySHA256 != inventoryDigest {
			return MigrationStartedRollbackProof{}, fmt.Errorf("%w: target completion inventory differs between members", ErrMigrationRolloutProof)
		}
		if stableDigest == "" {
			stableDigest = item.Completion.TargetStateStableSHA256
		} else if item.Completion.TargetStateStableSHA256 != stableDigest {
			return MigrationStartedRollbackProof{}, fmt.Errorf("%w: target stable projection differs between members", ErrMigrationRolloutProof)
		}
		completionDigest, err := cm.HashiCorpTargetStopCompletionSHA256(item.Completion)
		if err != nil {
			return MigrationStartedRollbackProof{}, fmt.Errorf("%w: hash target completion for member %q: %v", ErrMigrationRolloutProof, item.MemberID, err)
		}
		memberProofs = append(memberProofs, MigrationStartedRollbackMemberProof{MemberID: item.MemberID, Identity: item.Identity, Stopped: true, ExitEvidenceSHA256: completionDigest})
	}
	if stableDigest != intent.TargetStableStateDigest {
		return MigrationStartedRollbackProof{}, fmt.Errorf("%w: target stable projection differs from the prepare-time intent", ErrMigrationRolloutProof)
	}
	memberIDs := make([]string, 0, len(memberProofs))
	for _, member := range memberProofs {
		memberIDs = append(memberIDs, member.MemberID)
	}
	memberSetSHA, err := MigrationStartedRollbackMemberSetSHA256(memberIDs)
	if err != nil {
		return MigrationStartedRollbackProof{}, err
	}
	proof := MigrationStartedRollbackProof{
		Format: startedRollbackProofFormat, FormatVersion: startedRollbackProofVersion, Kind: startedRollbackProofTarget,
		MigrationID: intent.MigrationID, AuthorityMigrationID: intent.AuthorityMigrationID, NativeMigrationID: intent.NativeMigrationID,
		Destination: intent.Destination, OperationToken: intent.OperationToken,
		SourceFenceSHA256: intent.SourceFenceSHA256, OperationFenceSHA256: intent.OperationFenceSHA256,
		Target: &MigrationStartedRollbackTarget{TargetIdentity: targetIdentity, MemberSetSHA256: memberSetSHA,
			Stopped: true, PreStopFrontierSHA256: preStopFrontierSHA256, PostStopInventorySHA256: inventoryDigest,
			DestinationMapSHA256: intent.AuthorityDestinationSHA256, QuarantineMapSHA256: intent.AuthorityQuarantineSHA256, Members: memberProofs},
	}
	if _, err := EncodeMigrationStartedRollbackProof(proof); err != nil {
		return MigrationStartedRollbackProof{}, err
	}
	return proof, nil
}

// EncodeMigrationStartedRollbackProof returns the only durable representation
// accepted by the started rollback boundary. The output is canonical JSON.
func EncodeMigrationStartedRollbackProof(proof MigrationStartedRollbackProof) ([]byte, error) {
	if err := validateMigrationStartedRollbackProofShape(proof); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(proof)
	if err != nil {
		return nil, fmt.Errorf("%w: encode started rollback proof: %v", ErrMigrationRolloutProof, err)
	}
	return raw, nil
}

// DecodeMigrationStartedRollbackProof accepts one bounded canonical JSON
// object and rejects duplicate keys, unknown fields, trailing bytes, and
// non-canonical whitespace/order/escaping.
func DecodeMigrationStartedRollbackProof(raw []byte) (MigrationStartedRollbackProof, error) {
	var proof MigrationStartedRollbackProof
	if len(raw) == 0 || int64(len(raw)) > migrationRolloutMaxBytes {
		return proof, fmt.Errorf("%w: started rollback proof size is outside 1..%d", ErrMigrationRolloutProof, migrationRolloutMaxBytes)
	}
	if err := rejectDuplicateNativeJSONKeys(raw); err != nil {
		return proof, fmt.Errorf("%w: started rollback proof has duplicate or malformed JSON: %v", ErrMigrationRolloutProof, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&proof); err != nil {
		return proof, fmt.Errorf("%w: decode started rollback proof: %v", ErrMigrationRolloutProof, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return proof, fmt.Errorf("%w: started rollback proof has trailing data", ErrMigrationRolloutProof)
	}
	canonical, err := json.Marshal(proof)
	if err != nil || !bytes.Equal(raw, canonical) {
		return proof, fmt.Errorf("%w: started rollback proof is not canonical JSON", ErrMigrationRolloutProof)
	}
	if err := validateMigrationStartedRollbackProofShape(proof); err != nil {
		return proof, err
	}
	return proof, nil
}

// LoadMigrationStartedRollbackProof reads one bounded regular proof file and
// applies the same canonical codec as the byte API. The final path and every
// ancestor are checked for symlink escape before the descriptor is opened.
func LoadMigrationStartedRollbackProof(path string) (MigrationStartedRollbackProof, error) {
	var proof MigrationStartedRollbackProof
	if err := validateMigrationRolloutPath("started rollback proof", path); err != nil {
		return proof, fmt.Errorf("%w: %v", ErrMigrationRolloutProof, err)
	}
	raw, err := readMigrationEvidenceFile(path)
	if err != nil {
		return proof, fmt.Errorf("%w: read started rollback proof: %v", ErrMigrationRolloutProof, err)
	}
	return DecodeMigrationStartedRollbackProof(raw)
}

// MigrationStartedRollbackProofSHA256 hashes the canonical proof bytes. The
// digest excludes no fields and is therefore stable across retries.
func MigrationStartedRollbackProofSHA256(proof MigrationStartedRollbackProof) (string, error) {
	raw, err := EncodeMigrationStartedRollbackProof(proof)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// MigrationStartedRollbackMemberSetSHA256 hashes the canonical sorted member
// ID array used by a target proof. It does not inspect a target manifest; the
// executor must compare the resulting digest with its authenticated manifest.
func MigrationStartedRollbackMemberSetSHA256(memberIDs []string) (string, error) {
	if len(memberIDs) == 0 {
		return "", fmt.Errorf("%w: target member set is empty", ErrMigrationRolloutProof)
	}
	previous := ""
	for _, memberID := range memberIDs {
		if strings.TrimSpace(memberID) == "" || memberID <= previous {
			return "", fmt.Errorf("%w: target member IDs must be sorted and unique", ErrMigrationRolloutProof)
		}
		previous = memberID
	}
	raw, err := json.Marshal(memberIDs)
	if err != nil {
		return "", fmt.Errorf("%w: encode target member set: %v", ErrMigrationRolloutProof, err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func validateMigrationStartedRollbackProofShape(proof MigrationStartedRollbackProof) error {
	if proof.Format != startedRollbackProofFormat || proof.FormatVersion != startedRollbackProofVersion {
		return fmt.Errorf("%w: unsupported started rollback proof format", ErrMigrationRolloutProof)
	}
	if proof.Kind != startedRollbackProofOwner && proof.Kind != startedRollbackProofTarget {
		return fmt.Errorf("%w: unknown started rollback proof kind", ErrMigrationRolloutProof)
	}
	if proof.MigrationID == "" || proof.AuthorityMigrationID == "" || proof.NativeMigrationID == "" || proof.Destination.Engine == "" || proof.Destination.Version == 0 {
		return fmt.Errorf("%w: incomplete started rollback proof identity", ErrMigrationRolloutProof)
	}
	if err := validateStartedRollbackToken(proof.OperationToken); err != nil {
		return fmt.Errorf("%w: invalid started rollback proof operation token", ErrMigrationRolloutProof)
	}
	for name, digest := range map[string]string{
		"source fence": proof.SourceFenceSHA256, "operation fence": proof.OperationFenceSHA256,
	} {
		if err := validateSHA256Digest("started rollback "+name, digest); err != nil {
			return err
		}
	}
	if proof.SourceFenceSHA256 != proof.OperationFenceSHA256 {
		return fmt.Errorf("%w: source and operation fence digests differ", ErrMigrationRolloutProof)
	}
	if (proof.Kind == startedRollbackProofOwner) != (proof.Owner != nil) {
		return fmt.Errorf("%w: started rollback owner payload does not match proof kind", ErrMigrationRolloutProof)
	}
	if (proof.Kind == startedRollbackProofTarget) != (proof.Target != nil) {
		return fmt.Errorf("%w: started rollback target payload does not match proof kind", ErrMigrationRolloutProof)
	}
	if proof.Owner != nil {
		if err := validateMigrationStartedRollbackOwner(*proof.Owner); err != nil {
			return err
		}
	}
	if proof.Target != nil {
		if err := validateMigrationStartedRollbackTarget(*proof.Target); err != nil {
			return err
		}
	}
	return nil
}

func validateMigrationStartedRollbackOwner(owner MigrationStartedRollbackOwner) error {
	if owner.AuthorityService != "meta" && owner.AuthorityService != "auth" {
		return fmt.Errorf("%w: owner proof requires meta or auth service", ErrMigrationRolloutProof)
	}
	if strings.TrimSpace(owner.OwnerIdentity) == "" || strings.TrimSpace(owner.OwnerIncarnation) == "" || !owner.Drained || owner.AcceptedWrites != 0 || owner.Serving {
		return fmt.Errorf("%w: owner proof is not drained", ErrMigrationRolloutProof)
	}
	return validateSHA256Digest("owner quiesce evidence", owner.QuiesceEvidenceSHA256)
}

func validateMigrationStartedRollbackTarget(target MigrationStartedRollbackTarget) error {
	if strings.TrimSpace(target.TargetIdentity) == "" || !target.Stopped || target.AcceptedWrites != 0 || target.Serving {
		return fmt.Errorf("%w: target proof is still serving or accepted writes", ErrMigrationRolloutProof)
	}
	for name, digest := range map[string]string{
		"target member set": target.MemberSetSHA256, "pre-stop frontier": target.PreStopFrontierSHA256,
		"post-stop inventory": target.PostStopInventorySHA256, "destination map": target.DestinationMapSHA256,
		"quarantine map": target.QuarantineMapSHA256,
	} {
		if err := validateSHA256Digest("target "+name, digest); err != nil {
			return err
		}
	}
	if len(target.Members) == 0 {
		return fmt.Errorf("%w: target proof has no members", ErrMigrationRolloutProof)
	}
	previous := ""
	memberIDs := make([]string, 0, len(target.Members))
	for _, member := range target.Members {
		if strings.TrimSpace(member.MemberID) == "" || strings.TrimSpace(member.Identity) == "" || member.MemberID <= previous || !member.Stopped || member.AcceptedWrites != 0 || member.Serving {
			return fmt.Errorf("%w: target member proof is missing, unsorted, serving, or accepting writes", ErrMigrationRolloutProof)
		}
		if err := validateSHA256Digest("target member exit evidence", member.ExitEvidenceSHA256); err != nil {
			return err
		}
		previous = member.MemberID
		memberIDs = append(memberIDs, member.MemberID)
	}
	memberSetDigest, err := MigrationStartedRollbackMemberSetSHA256(memberIDs)
	if err != nil || target.MemberSetSHA256 != memberSetDigest {
		return fmt.Errorf("%w: target member set digest does not match member proofs", ErrMigrationRolloutProof)
	}
	return nil
}

// ValidateStartedRollbackProof checks a proof against the currently durable
// started rollback intent. It is read-only: callers must perform owner drain,
// target stop/readback, quarantine, and Authority End as separate durable
// steps. The returned digest is the canonical proof identity for a checkpoint.
func (r *MigrationRollout) ValidateStartedRollbackProof(ctx context.Context, proof MigrationStartedRollbackProof) (string, error) {
	_ = ctx
	if err := r.validateManagedPaths(); err != nil {
		return "", err
	}
	release, err := utils.LockState(r.cfg.StatePath)
	if err != nil {
		return "", err
	}
	defer release()
	state, exists, err := readMigrationRolloutState(r.cfg.StatePath)
	if err != nil || !exists {
		if err == nil {
			err = ErrMigrationRolloutState
		}
		return "", err
	}
	if err := r.validateStateConfig(state); err != nil {
		return "", err
	}
	intent := state.StartedRollbackIntent
	if intent == nil || !intent.HoldStarted || intent.HoldEnded {
		return "", fmt.Errorf("%w: started rollback operation is not actively held", ErrMigrationRolloutState)
	}
	if err := validateMigrationStartedRollbackProofShape(proof); err != nil {
		return "", err
	}
	fence, err := cm.ReadMigrationFence(r.cfg.AuthoritySourceDirectory, state.MigrationID)
	if err != nil {
		return "", fmt.Errorf("%w: read source fence for started rollback proof: %v", ErrMigrationRolloutProof, err)
	}
	return validateStartedRollbackProofAgainstFence(state, *intent, proof, fence)
}

// ValidateStartedRollbackProofResult consumes an authenticated live Begin
// response together with an owner/target proof. Unlike
// ValidateStartedRollbackProof it never reopens the source bbolt database, so
// an Authority writer may remain live while proof evidence is checked. The
// Begin response must carry the exact held token and immutable base-fence
// digest for the durable intent.
func (r *MigrationRollout) ValidateStartedRollbackProofResult(ctx context.Context, proof MigrationStartedRollbackProof, result cm.MigrationAdminResult) (string, error) {
	_ = ctx
	if err := r.validateManagedPaths(); err != nil {
		return "", err
	}
	release, err := utils.LockState(r.cfg.StatePath)
	if err != nil {
		return "", err
	}
	defer release()
	state, exists, err := readMigrationRolloutState(r.cfg.StatePath)
	if err != nil || !exists {
		if err == nil {
			err = ErrMigrationRolloutState
		}
		return "", err
	}
	if err := r.validateStateConfig(state); err != nil {
		return "", err
	}
	intent := state.StartedRollbackIntent
	if intent == nil || !intent.HoldStarted || intent.HoldEnded {
		return "", fmt.Errorf("%w: started rollback operation is not actively held", ErrMigrationRolloutState)
	}
	operation := cm.MigrationOperation{MigrationID: intent.MigrationID, Token: intent.OperationToken, FenceSHA256: intent.OperationFenceSHA256}
	if err := cm.ValidateMigrationOperationBeginResult(result, operation); err != nil {
		return "", fmt.Errorf("%w: validate live operation begin response for proof: %v", ErrMigrationRolloutProof, err)
	}
	return validateStartedRollbackProofAgainstFence(state, *intent, proof, *result.Fence)
}

// ValidateStartedRollbackProofFromFence validates a proof against an exact
// fence loaded by the caller from stopped target Authority roots. The caller
// owns the provenance requirement: a started-rollback recovery must read that
// same fence from every stopped target and require them to agree. This method
// performs no bbolt open or RPC and therefore can recover after the target
// stop removed the live Authority writer.
func (r *MigrationRollout) ValidateStartedRollbackProofFromFence(ctx context.Context, proof MigrationStartedRollbackProof, fence cm.MigrationFence) (string, error) {
	_ = ctx
	if err := r.validateManagedPaths(); err != nil {
		return "", err
	}
	release, err := utils.LockState(r.cfg.StatePath)
	if err != nil {
		return "", err
	}
	defer release()
	state, exists, err := readMigrationRolloutState(r.cfg.StatePath)
	if err != nil || !exists {
		if err == nil {
			err = ErrMigrationRolloutState
		}
		return "", err
	}
	if err := r.validateStateConfig(state); err != nil {
		return "", err
	}
	intent := state.StartedRollbackIntent
	if intent == nil || !intent.HoldStarted || intent.HoldEnded {
		return "", fmt.Errorf("%w: started rollback operation is not actively held", ErrMigrationRolloutState)
	}
	return validateStartedRollbackProofAgainstFence(state, *intent, proof, fence)
}

func validateStartedRollbackProofAgainstFence(state migrationRolloutState, intent MigrationStartedRollbackIntent, proof MigrationStartedRollbackProof, fence cm.MigrationFence) (string, error) {
	if err := validateStartedRollbackProofIntentBinding(state, intent, proof); err != nil {
		return "", err
	}
	if fence.AuthorityMigrationID != state.AuthorityMigrationID || fence.NativeMigrationID != state.NativeMigrationID || fence.Destination != state.Destination || fence.OperationToken != intent.OperationToken {
		return "", fmt.Errorf("%w: source fence does not match started rollback proof", ErrMigrationRolloutProof)
	}
	fenceDigest, err := cm.MigrationFenceSHA256(fence)
	if err != nil || fenceDigest != intent.SourceFenceSHA256 {
		return "", fmt.Errorf("%w: source fence digest does not match started rollback proof", ErrMigrationRolloutProof)
	}
	digest, err := MigrationStartedRollbackProofSHA256(proof)
	if err != nil {
		return "", err
	}
	return digest, nil
}

// validateStartedRollbackProofIntentBinding checks the proof's canonical shape
// and immutable identity against durable intent without reopening the source
// Authority database or requiring a live Begin response. Callers that advance a
// checkpoint still validate the relevant live operation boundary separately.
func validateStartedRollbackProofIntentBinding(state migrationRolloutState, intent MigrationStartedRollbackIntent, proof MigrationStartedRollbackProof) error {
	if err := validateMigrationStartedRollbackProofShape(proof); err != nil {
		return err
	}
	if proof.MigrationID != intent.MigrationID || proof.AuthorityMigrationID != intent.AuthorityMigrationID || proof.NativeMigrationID != intent.NativeMigrationID || proof.Destination != intent.Destination || proof.OperationToken != intent.OperationToken || proof.SourceFenceSHA256 != intent.SourceFenceSHA256 || proof.OperationFenceSHA256 != intent.OperationFenceSHA256 {
		return fmt.Errorf("%w: started rollback proof differs from durable intent", ErrMigrationRolloutProof)
	}
	switch proof.Kind {
	case startedRollbackProofOwner:
		if state.AuthorityService != "" && proof.Owner.AuthorityService != state.AuthorityService {
			return fmt.Errorf("%w: owner proof Authority service differs from durable state", ErrMigrationRolloutProof)
		}
	case startedRollbackProofTarget:
		if proof.Target.DestinationMapSHA256 != intent.AuthorityDestinationSHA256 || proof.Target.QuarantineMapSHA256 != intent.AuthorityQuarantineSHA256 {
			return fmt.Errorf("%w: target map proof differs from durable intent", ErrMigrationRolloutProof)
		}
	}
	return nil
}

// ValidateStartedRollbackProofFile loads an operator/supervisor proof from a
// bounded regular file and then performs the read-only durable intent/fence
// binding. It never executes the file contents or treats an exit status as
// evidence.
func (r *MigrationRollout) ValidateStartedRollbackProofFile(ctx context.Context, path string) (string, error) {
	proof, err := LoadMigrationStartedRollbackProof(path)
	if err != nil {
		return "", err
	}
	return r.ValidateStartedRollbackProof(ctx, proof)
}
