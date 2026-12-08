package authority

// This file consumes the already validated post-activation whole-member proof
// as an authorized logical application cut. The pre-activation completed
// inventory remains the immutable identity/bootstrap/snapshot baseline; a
// post-activation raw inventory is bound separately so Raft progress is not
// confused with identity or snapshot replacement.

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"sort"
	"unicode/utf8"
)

const (
	hashicorpActivationReadbackFormat  = "compactfs-hashicorp-first-start-activation-readback"
	hashicorpActivationReadbackVersion = uint32(1)
)

// HashiCorpActivationReadbackMember binds one logical application cut to the
// exact post-activation proof member and the raw inventory components. The
// raw Raft-store digest is allowed to differ from the pre-activation baseline,
// but every identity/bootstrap/snapshot digest must still match it.
type HashiCorpActivationReadbackMember struct {
	NodeID             string                  `json:"node_id"`
	ProofMemberSHA256  string                  `json:"proof_member_sha256"`
	Role               Role                    `json:"role"`
	Term               uint64                  `json:"term"`
	LeaderID           string                  `json:"leader_id"`
	Activation         uint64                  `json:"activation"`
	Application        HashiCorpApplicationCut `json:"application"`
	ProofStoreSHA256   string                  `json:"proof_store_sha256"`
	ProofDurableSHA256 string                  `json:"proof_durable_sha256"`
	IdentitySHA256     string                  `json:"identity_sha256"`
	BootstrapSHA256    string                  `json:"bootstrap_sha256"`
	SnapshotsSHA256    string                  `json:"snapshots_sha256"`
	SnapshotFiles      uint64                  `json:"snapshot_files"`
	SnapshotBytes      uint64                  `json:"snapshot_bytes"`
	RaftStoreSHA256    string                  `json:"raft_store_sha256"`
	StateSHA256        string                  `json:"state_sha256"`
}

// HashiCorpActivationReadbackEvidence is a canonical, bounded local consumer
// record. It is not a signature, quorum proof or serving grant. Recomputation
// immediately before release detects later logical, inventory or proof drift.
type HashiCorpActivationReadbackEvidence struct {
	Format                   string                              `json:"format"`
	FormatVersion            uint32                              `json:"format_version"`
	AuthorityService         string                              `json:"authority_service"`
	RolloutMigrationID       string                              `json:"rollout_migration_id"`
	TargetDigest             string                              `json:"target_digest"`
	ProofFileSHA256          string                              `json:"proof_file_sha256"`
	CompletedInventorySHA256 string                              `json:"completed_inventory_sha256"`
	ReadbackInventorySHA256  string                              `json:"readback_inventory_sha256"`
	Members                  []HashiCorpActivationReadbackMember `json:"members"`
	SHA256                   string                              `json:"sha256,omitempty"`
}

// BuildHashiCorpActivationReadbackEvidence consumes the exact post-activation
// proof, the original completed inventory and one coherent current status set.
// The caller obtains proofFileSHA256 from the exact persisted proof bytes.
func BuildHashiCorpActivationReadbackEvidence(proof HashiCorpInitializationTransitionProofSet, proofFileSHA256 string, target HashiCorpTargetManifest, completed, current HashiCorpTargetStateInventory, statuses map[string]Status) (HashiCorpActivationReadbackEvidence, error) {
	var zero HashiCorpActivationReadbackEvidence
	if !isLowerHex(proofFileSHA256, sha256.Size*2) || proof.AuthorityService == "" || proof.RolloutMigrationID == "" || proof.TargetDigest != target.TargetDigest || proof.LeaderNodeID == "" || proof.LeaderTerm == 0 {
		return zero, fmt.Errorf("%w: activation readback proof identity differs", ErrMigrationMismatch)
	}
	if err := ValidateHashiCorpTargetStateInventory(target, completed); err != nil {
		return zero, fmt.Errorf("completed inventory: %w", err)
	}
	if err := ValidateHashiCorpTargetStateInventory(target, current); err != nil {
		return zero, fmt.Errorf("current inventory: %w", err)
	}
	if len(proof.Members) != len(target.Members) || len(current.Members) != len(target.Members) || len(completed.Members) != len(target.Members) {
		return zero, fmt.Errorf("%w: activation readback member cardinality differs", ErrMigrationMismatch)
	}
	completedSHA, err := HashiCorpTargetStateInventorySHA256(target, completed)
	if err != nil {
		return zero, err
	}
	currentSHA, err := HashiCorpTargetStateInventorySHA256(target, current)
	if err != nil {
		return zero, err
	}
	readbacks, err := ValidateHashiCorpMemberStatusSetWithOptions(target, statuses, false, false)
	if err != nil {
		return zero, fmt.Errorf("status set: %w", err)
	}
	if len(readbacks) != len(target.Members) {
		return zero, fmt.Errorf("%w: activation status set is incomplete", ErrMigrationMismatch)
	}
	baseline := make(map[string]HashiCorpTargetStateRecord, len(completed.Members))
	for _, record := range completed.Members {
		baseline[record.NodeID] = record
	}
	observed := make(map[string]HashiCorpTargetStateRecord, len(current.Members))
	for _, record := range current.Members {
		observed[record.NodeID] = record
	}
	proofMembers := make(map[string]HashiCorpInitializationTransitionProofMember, len(proof.Members))
	for _, member := range proof.Members {
		proofMembers[member.NodeID] = member
	}
	proofMemberSeen := false
	out := HashiCorpActivationReadbackEvidence{Format: hashicorpActivationReadbackFormat, FormatVersion: hashicorpActivationReadbackVersion,
		AuthorityService: proof.AuthorityService, RolloutMigrationID: proof.RolloutMigrationID, TargetDigest: target.TargetDigest,
		ProofFileSHA256: proofFileSHA256, CompletedInventorySHA256: completedSHA, ReadbackInventorySHA256: currentSHA,
		Members: make([]HashiCorpActivationReadbackMember, 0, len(readbacks))}
	for _, readback := range readbacks {
		member, status := readback.Member, readback.Status
		before, ok := baseline[member.NodeID]
		if !ok {
			return zero, fmt.Errorf("%w: activation readback missing pre-activation member %q", ErrMigrationMismatch, member.NodeID)
		}
		after, ok := observed[member.NodeID]
		if !ok {
			return zero, fmt.Errorf("%w: activation readback missing current member %q", ErrMigrationMismatch, member.NodeID)
		}
		if before.IdentitySHA256 != after.IdentitySHA256 || before.BootstrapSHA256 != after.BootstrapSHA256 || before.SnapshotsSHA256 != after.SnapshotsSHA256 || before.SnapshotFiles != after.SnapshotFiles || before.SnapshotBytes != after.SnapshotBytes {
			return zero, fmt.Errorf("%w: activation readback changed immutable member %q", ErrMigrationMismatch, member.NodeID)
		}
		proofMember, ok := proofMembers[member.NodeID]
		if !ok {
			return zero, fmt.Errorf("%w: activation proof missing member %q", ErrMigrationMismatch, member.NodeID)
		}
		if proofMember.NodeID != member.NodeID || !isLowerHex(proofMember.SHA256, sha256.Size*2) || nativeVerificationSHA(proofMember.Raw) != proofMember.SHA256 {
			return zero, fmt.Errorf("%w: activation proof member binding differs for %q", ErrMigrationMismatch, member.NodeID)
		}
		capture, err := DecodeHashiCorpMemberInitializationTransitionCapture(proofMember.Raw)
		if err != nil {
			return zero, err
		}
		m := capture.Member
		identity, err := wholeExpectedIdentity(target, member.NodeID)
		if err != nil {
			return zero, err
		}
		if !m.LocalOnly || m.ExpectedNodeID != member.NodeID || m.AuthorityService != proof.AuthorityService || m.Binding.RolloutMigrationID != proof.RolloutMigrationID || m.Binding.TargetDigest != target.TargetDigest || m.Binding.CompletedInventorySHA256 != completedSHA || m.Identity != identity {
			return zero, fmt.Errorf("%w: activation proof member identity differs for %q", ErrMigrationMismatch, member.NodeID)
		}
		if status.NodeID != member.NodeID || status.Term != proof.LeaderTerm || status.LeaderID != proof.LeaderNodeID || status.Epoch != member.Epoch || status.Incarnation != member.Incarnation || status.PeerNodeID != member.PeerNodeID {
			return zero, fmt.Errorf("%w: activation status identity differs for %q", ErrMigrationMismatch, member.NodeID)
		}
		if m.RaftBefore.Term != status.Term || m.RaftBefore.LeaderID != status.LeaderID || m.RaftBefore.NodeID != status.NodeID || !equalStatusRole(m.RaftBefore.State, status.Role) || m.RaftAfter.Term != status.Term || m.RaftAfter.LeaderID != status.LeaderID {
			return zero, fmt.Errorf("%w: activation proof Raft cut differs for %q", ErrMigrationMismatch, member.NodeID)
		}
		cut := hashicorpApplicationCut(status)
		if !equalHashiCorpApplicationCuts(m.Application, cut) {
			before, _ := json.Marshal(m.Application)
			after, _ := json.Marshal(cut)
			return zero, fmt.Errorf("%w: activation proof application cut differs for %q: proof=%s current=%s", ErrMigrationMismatch, member.NodeID, before, after)
		}
		if m.FSM.Sequence != status.Applied || m.FSM.HeadHash != status.HeadHash {
			return zero, fmt.Errorf("%w: activation proof FSM cut differs for %q: sequence=%d applied=%d proof_head=%s current_head=%s", ErrMigrationMismatch, member.NodeID, m.FSM.Sequence, status.Applied, m.FSM.HeadHash, status.HeadHash)
		}
		if status.Role == Leader && status.NodeID != proof.LeaderNodeID {
			return zero, fmt.Errorf("%w: activation leader differs from proof", ErrMigrationMismatch)
		}
		if status.NodeID == proof.LeaderNodeID && status.Role != Leader {
			return zero, fmt.Errorf("%w: activation proof leader is not current leader", ErrMigrationMismatch)
		}
		proofMemberSeen = true
		out.Members = append(out.Members, HashiCorpActivationReadbackMember{NodeID: member.NodeID, ProofMemberSHA256: proofMember.SHA256,
			Role: status.Role, Term: status.Term, LeaderID: status.LeaderID, Activation: status.Activation,
			Application: cloneActivationApplication(cut), ProofStoreSHA256: m.StoreSHA256, ProofDurableSHA256: m.DurableSHA256,
			IdentitySHA256: after.IdentitySHA256, BootstrapSHA256: after.BootstrapSHA256, SnapshotsSHA256: after.SnapshotsSHA256,
			SnapshotFiles: after.SnapshotFiles, SnapshotBytes: after.SnapshotBytes, RaftStoreSHA256: after.RaftStoreSHA256, StateSHA256: after.StateSHA256})
	}
	if !proofMemberSeen || len(out.Members) != len(target.Members) {
		return zero, ErrMigrationMismatch
	}
	for member := range proofMembers {
		found := false
		for _, current := range out.Members {
			if current.NodeID == member {
				found = true
				break
			}
		}
		if !found {
			return zero, ErrMigrationMismatch
		}
	}
	out, err = sealHashiCorpActivationReadback(out)
	if err != nil {
		return zero, fmt.Errorf("seal activation readback: %w", err)
	}
	if err := ValidateHashiCorpActivationReadbackEvidence(out, proof, target, completed); err != nil {
		return zero, fmt.Errorf("validate activation readback: %w", err)
	}
	return out, nil
}

func equalStatusRole(state string, role Role) bool {
	if role == Leader {
		return state == "Leader"
	}
	return role == Follower && state == "Follower"
}

func cloneActivationApplication(in HashiCorpApplicationCut) HashiCorpApplicationCut {
	in.DomainApplied = maps.Clone(in.DomainApplied)
	return in
}

func sealHashiCorpActivationReadback(in HashiCorpActivationReadbackEvidence) (HashiCorpActivationReadbackEvidence, error) {
	var zero HashiCorpActivationReadbackEvidence
	in.SHA256 = ""
	if err := validateHashiCorpActivationReadback(in, false); err != nil {
		return zero, err
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return zero, err
	}
	in.SHA256 = nativeVerificationSHA(raw)
	if err := validateHashiCorpActivationReadback(in, true); err != nil {
		return zero, err
	}
	return in, nil
}

func MarshalHashiCorpActivationReadbackEvidence(in HashiCorpActivationReadbackEvidence) ([]byte, error) {
	if err := validateHashiCorpActivationReadback(in, true); err != nil {
		return nil, err
	}
	want := in.SHA256
	in.SHA256 = ""
	canonical, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	if nativeVerificationSHA(canonical) != want {
		return nil, ErrSnapshotImageDigestMismatch
	}
	in.SHA256 = want
	raw, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	return raw, nil
}

func DecodeHashiCorpActivationReadbackEvidence(raw []byte) (HashiCorpActivationReadbackEvidence, error) {
	var zero HashiCorpActivationReadbackEvidence
	if len(raw) == 0 || len(raw) > 1<<20 {
		return zero, ErrMigrationMismatch
	}
	var in HashiCorpActivationReadbackEvidence
	if err := decodeHashiCorpObservedJSON(raw, &in); err != nil {
		return zero, err
	}
	if err := validateHashiCorpActivationReadback(in, true); err != nil {
		return zero, err
	}
	return in, nil
}

func ValidateHashiCorpActivationReadbackEvidence(in HashiCorpActivationReadbackEvidence, proof HashiCorpInitializationTransitionProofSet, target HashiCorpTargetManifest, completed HashiCorpTargetStateInventory) error {
	if err := validateHashiCorpActivationReadback(in, true); err != nil {
		return err
	}
	if in.AuthorityService != proof.AuthorityService || in.RolloutMigrationID != proof.RolloutMigrationID || in.TargetDigest != proof.TargetDigest || proof.TargetDigest != target.TargetDigest || in.ProofFileSHA256 == "" || len(proof.Members) != len(in.Members) || len(target.Members) != len(in.Members) {
		return ErrMigrationMismatch
	}
	completedSHA, err := HashiCorpTargetStateInventorySHA256(target, completed)
	if err != nil || completedSHA != in.CompletedInventorySHA256 {
		return ErrMigrationMismatch
	}
	baseline := make(map[string]HashiCorpTargetStateRecord, len(completed.Members))
	for _, record := range completed.Members {
		baseline[record.NodeID] = record
	}
	proofMembers := make(map[string]HashiCorpInitializationTransitionProofMember, len(proof.Members))
	for _, member := range proof.Members {
		proofMembers[member.NodeID] = member
	}
	for _, member := range in.Members {
		proofMember, ok := proofMembers[member.NodeID]
		if !ok || proofMember.SHA256 != member.ProofMemberSHA256 {
			return ErrMigrationMismatch
		}
		before, ok := baseline[member.NodeID]
		if !ok || before.IdentitySHA256 != member.IdentitySHA256 || before.BootstrapSHA256 != member.BootstrapSHA256 || before.SnapshotsSHA256 != member.SnapshotsSHA256 || before.SnapshotFiles != member.SnapshotFiles || before.SnapshotBytes != member.SnapshotBytes {
			return ErrMigrationMismatch
		}
		capture, err := DecodeHashiCorpMemberInitializationTransitionCapture(proofMember.Raw)
		if err != nil {
			return err
		}
		if !equalHashiCorpApplicationCuts(capture.Member.Application, member.Application) || capture.Member.StoreSHA256 != member.ProofStoreSHA256 || capture.Member.DurableSHA256 != member.ProofDurableSHA256 {
			return ErrMigrationMismatch
		}
	}
	return nil
}

// ValidateHashiCorpActivationReadbackContinuation accepts a status set that is
// a coherent monotonic extension of the exact activation cut stored in one
// already validated readback. It is only for a target where an exact planned
// serving authorization has already been published: business writes and
// Raft/snapshot progress after that grant must not force the historical
// activation evidence to be rewritten. Identity, incarnation, epoch and every
// recorded application watermark remain bound; a pending or regressed cut
// fails closed. It does not authenticate the later journal payload or grant
// serving by itself.
func ValidateHashiCorpActivationReadbackContinuation(stored HashiCorpActivationReadbackEvidence, proof HashiCorpInitializationTransitionProofSet, target HashiCorpTargetManifest, completed HashiCorpTargetStateInventory, current HashiCorpTargetStateInventory, statuses map[string]Status) error {
	if err := ValidateHashiCorpActivationReadbackEvidence(stored, proof, target, completed); err != nil {
		return err
	}
	if err := ValidateHashiCorpTargetStateInventory(target, current); err != nil {
		return err
	}
	readbacks, err := ValidateHashiCorpMemberStatusSetWithOptions(target, statuses, false, false)
	if err != nil {
		return err
	}
	if len(readbacks) != len(stored.Members) || len(current.Members) != len(stored.Members) {
		return ErrMigrationMismatch
	}
	baseline := make(map[string]HashiCorpActivationReadbackMember, len(stored.Members))
	for _, member := range stored.Members {
		baseline[member.NodeID] = member
	}
	return validateHashiCorpActivationReadbackContinuationMembers(baseline, readbacks, current)
}

func validateHashiCorpActivationReadbackContinuationMembers(baseline map[string]HashiCorpActivationReadbackMember, readbacks []HashiCorpMemberStatusReadback, current HashiCorpTargetStateInventory) error {
	if len(readbacks) == 0 || len(current.Members) != len(baseline) || len(readbacks) != len(baseline) {
		return ErrMigrationMismatch
	}
	observed := make(map[string]HashiCorpTargetStateRecord, len(current.Members))
	for _, record := range current.Members {
		observed[record.NodeID] = record
	}
	leaders := 0
	for _, readback := range readbacks {
		before, ok := baseline[readback.Member.NodeID]
		if !ok {
			return ErrMigrationMismatch
		}
		status := readback.Status
		app := before.Application
		if status.Version != app.Version || status.ClusterID != app.ClusterID || status.NodeID != app.NodeID || status.PeerNodeID != app.PeerNodeID || status.Incarnation != app.Incarnation || status.Epoch != app.Epoch {
			return ErrMigrationMismatch
		}
		if status.Pending || status.Last != status.Committed || status.Applied != status.Committed || status.Last < app.Last || status.Committed < app.Committed || status.Applied < app.Applied {
			return ErrMigrationMismatch
		}
		for domain, applied := range app.DomainApplied {
			if status.DomainApplied[domain] < applied {
				return ErrMigrationMismatch
			}
		}
		if status.Applied == app.Applied && status.HeadHash != app.HeadHash {
			return ErrMigrationMismatch
		}
		if !isLowerHex(status.HeadHash, 32) || status.Term < before.Term || status.LeaderID == "" || !utf8.ValidString(status.LeaderID) {
			return ErrMigrationMismatch
		}
		if status.Role == Leader {
			leaders++
			if status.LeaderID != status.NodeID {
				return ErrMigrationMismatch
			}
		} else if status.Role != Follower || status.LeaderID == status.NodeID {
			return ErrMigrationMismatch
		}
		after, ok := observed[status.NodeID]
		if !ok || after.IdentitySHA256 != before.IdentitySHA256 || after.BootstrapSHA256 != before.BootstrapSHA256 {
			return ErrMigrationMismatch
		}
		if status.Applied == app.Applied && after.StateSHA256 != before.StateSHA256 {
			return ErrMigrationMismatch
		}
	}
	if leaders != 1 {
		return ErrMigrationMismatch
	}
	return nil
}

func validateHashiCorpActivationReadback(in HashiCorpActivationReadbackEvidence, digest bool) error {
	if in.Format != hashicorpActivationReadbackFormat || in.FormatVersion != hashicorpActivationReadbackVersion || !validFirstStartAuthorityService(in.AuthorityService) || !migrationIDPattern.MatchString(in.RolloutMigrationID) || !isLowerHex(in.TargetDigest, 64) || !isLowerHex(in.ProofFileSHA256, 64) || !isLowerHex(in.CompletedInventorySHA256, 64) || !isLowerHex(in.ReadbackInventorySHA256, 64) || len(in.Members) == 0 {
		return ErrMigrationMismatch
	}
	if digest && !isLowerHex(in.SHA256, 64) {
		return ErrMigrationMismatch
	}
	previous := ""
	seen := make(map[string]struct{}, len(in.Members))
	for _, member := range in.Members {
		if member.NodeID == "" || member.NodeID <= previous {
			return ErrMigrationMismatch
		}
		if _, ok := seen[member.NodeID]; ok {
			return ErrMigrationMismatch
		}
		seen[member.NodeID] = struct{}{}
		previous = member.NodeID
		if !isLowerHex(member.ProofMemberSHA256, 64) || member.LeaderID == "" || !utf8.ValidString(member.LeaderID) || member.Term == 0 || (member.Role != Leader && member.Role != Follower) || member.Application.NodeID != member.NodeID || member.Application.Version != Version || member.Application.ClusterID == "" || member.Application.Last != member.Application.Committed || member.Application.Committed != member.Application.Applied {
			return ErrMigrationMismatch
		}
		for _, value := range []string{member.ProofStoreSHA256, member.ProofDurableSHA256, member.IdentitySHA256, member.BootstrapSHA256, member.SnapshotsSHA256, member.RaftStoreSHA256, member.StateSHA256} {
			if !isLowerHex(value, 64) {
				return ErrMigrationMismatch
			}
		}
		if member.StateSHA256 != combinedStateDigest(member.IdentitySHA256, member.RaftStoreSHA256, member.BootstrapSHA256, member.SnapshotsSHA256) {
			return ErrMigrationMismatch
		}
	}
	return nil
}

// SortedActivationReadbackMembers returns a detached deterministic copy.
func SortedActivationReadbackMembers(in []HashiCorpActivationReadbackMember) []HashiCorpActivationReadbackMember {
	out := append([]HashiCorpActivationReadbackMember(nil), in...)
	for i := range out {
		out[i].Application = cloneActivationApplication(out[i].Application)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NodeID < out[j].NodeID })
	return out
}
