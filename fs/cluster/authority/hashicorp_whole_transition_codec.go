package authority

import (
	"encoding/json"
	"reflect"

	"github.com/lfhy/compactfs/utils/raftstore"
)

// MarshalHashiCorpInitializationTransitionProofSet emits the bounded canonical
// proof envelope, including its artifact chain and member bindings. It is not
// an authentication primitive and cannot create a grant.
func MarshalHashiCorpInitializationTransitionProofSet(proof HashiCorpInitializationTransitionProofSet) ([]byte, error) {
	if err := validateWholeProofEnvelope(proof); err != nil {
		return nil, err
	}
	want := proof.SHA256
	proof.SHA256 = ""
	canonical, err := json.Marshal(proof)
	if err != nil {
		return nil, err
	}
	if nativeVerificationSHA(canonical) != want {
		return nil, ErrSnapshotImageDigestMismatch
	}
	proof.SHA256 = want
	raw, err := json.Marshal(proof)
	if err != nil {
		return nil, err
	}
	if err := boundWholeProofJSON(proof, raw); err != nil {
		return nil, err
	}
	return raw, nil
}

func DecodeHashiCorpInitializationTransitionProofSet(raw []byte) (HashiCorpInitializationTransitionProofSet, error) {
	var zero HashiCorpInitializationTransitionProofSet
	if len(raw) == 0 || len(raw) > MaxHashiCorpInitializationTransitionProofBytes {
		return zero, raftstore.ErrObservationLimit
	}
	var proof HashiCorpInitializationTransitionProofSet
	if err := decodeHashiCorpObservedJSON(raw, &proof); err != nil {
		return zero, err
	}
	want := proof.SHA256
	proof.SHA256 = ""
	canonical, err := json.Marshal(proof)
	if err != nil {
		return zero, err
	}
	if !isLowerHex(want, 64) || nativeVerificationSHA(canonical) != want {
		return zero, ErrSnapshotImageDigestMismatch
	}
	proof.SHA256 = want
	expectedRaw, err := json.Marshal(proof)
	if err != nil || !reflect.DeepEqual(expectedRaw, raw) {
		return zero, ErrMigrationMismatch
	}
	if err := boundWholeProofJSON(proof, raw); err != nil {
		return zero, err
	}
	if err := validateWholeProofEnvelope(proof); err != nil {
		return zero, err
	}
	return proof, nil
}

// ValidateHashiCorpInitializationTransitionProofSet validates the canonical
// records and the relationships among every raw response. It does not perform
// RPC, authenticate external bytes, or re-open native databases. Only Collect
// obtains new responses through the configured authenticated product transport.
func ValidateHashiCorpInitializationTransitionProofSet(proof HashiCorpInitializationTransitionProofSet, sourceImage []byte) error {
	if _, err := wholeProofRawBudget(proof); err != nil {
		return err
	}
	if len(sourceImage) == 0 || len(sourceImage) > MaxProductInitializationSourceImageBytes {
		return raftstore.ErrObservationLimit
	}
	if AuthoritySnapshotImageSHA256(sourceImage) != proof.SourceImageSHA256 {
		return ErrSnapshotImageDigestMismatch
	}
	image, err := DecodeAuthoritySnapshotImage(sourceImage)
	if err != nil {
		return err
	}
	var manifest AuthorityMigrationManifest
	var receipt AuthorityConversionReceipt
	if err := decodeWholeCanonical(proof.Artifacts.AuthorityMigration, &manifest); err != nil {
		return err
	}
	if err := decodeWholeCanonical(proof.Artifacts.Receipt, &receipt); err != nil {
		return err
	}
	if err := ValidateAuthoritySnapshotImageAtMigrationCut(image, manifest); err != nil {
		return err
	}
	if receipt.ImageBytes != int64(len(sourceImage)) || receipt.JournalEntries != image.Last || receipt.JournalHeadHash != image.HeadHash {
		return ErrMigrationMismatch
	}
	if _, err := MarshalHashiCorpInitializationTransitionProofSet(proof); err != nil {
		return err
	}
	for _, raw := range []json.RawMessage{proof.InitialLeaderRaw, proof.FinalLeaderRaw} {
		p, err := DecodeProductInitializationTransitionCapture(raw)
		if err != nil {
			return err
		}
		if p.Product.Capture.Durable.Native.SourceLast != image.Last {
			return ErrDiverged
		}
		if err := validateWholeDomainSource(p.Product.Capture.Durable.Native.Domains, image); err != nil {
			return err
		}
	}
	for _, m := range proof.Members {
		p, err := DecodeHashiCorpMemberInitializationTransitionCapture(m.Raw)
		if err != nil {
			return err
		}
		if p.Member.SourceLast != image.Last {
			return ErrDiverged
		}
		if err := validateWholeDomainSource(p.Member.Domains, image); err != nil {
			return err
		}
	}
	return nil
}

func validateWholeDomainSource(domains []NativeDomainVerification, image AuthoritySnapshotImage) error {
	if len(domains) != len(image.Domains) {
		return ErrDiverged
	}
	for _, p := range domains {
		found := false
		for _, d := range image.Domains {
			if d.Domain == p.Domain {
				if d.Applied != p.SourceApplied || nativeVerificationSHA(d.Payload) != p.SourcePayloadSHA256 {
					return ErrDiverged
				}
				found = true
				break
			}
		}
		if !found {
			return ErrDiverged
		}
	}
	return nil
}

func validateWholeProofEnvelope(proof HashiCorpInitializationTransitionProofSet) error {
	if proof.Version != HashiCorpInitializationTransitionProtocolVersion || !validFirstStartAuthorityService(proof.AuthorityService) || !migrationIDPattern.MatchString(proof.RolloutMigrationID) || !isLowerHex(proof.TargetDigest, 64) || !isLowerHex(proof.SourceImageSHA256, 64) || proof.LeaderNodeID == "" || len(proof.InitialLeaderRaw) == 0 || len(proof.FinalLeaderRaw) == 0 || len(proof.Members) == 0 || proof.LeaderTerm == 0 {
		return ErrMigrationMismatch
	}
	if _, err := wholeProofRawBudget(proof); err != nil {
		return err
	}
	var target HashiCorpTargetManifest
	var receipt AuthorityConversionReceipt
	var seed HashiCorpAuthoritySeedInventory
	var authority AuthorityMigrationManifest
	var hold HashiCorpFirstStartActivationHold
	var completed HashiCorpTargetStateInventory
	var bundle HashiCorpFirstStartRestoreBundle
	var release HashiCorpFirstStartActivationRelease
	for _, record := range []struct {
		raw []byte
		out any
	}{{proof.Artifacts.AuthorityMigration, &authority}, {proof.Artifacts.TargetManifest, &target}, {proof.Artifacts.Receipt, &receipt}, {proof.Artifacts.SeedInventory, &seed}, {proof.Artifacts.CompletedInventory, &completed}, {proof.Artifacts.RestoreBundle, &bundle}, {proof.Artifacts.ActivationHold, &hold}, {proof.Artifacts.ActivationRelease, &release}} {
		if err := decodeWholeCanonical(record.raw, record.out); err != nil {
			return err
		}
	}
	if err := authority.validate(); err != nil {
		return err
	}
	if err := ValidateHashiCorpTargetManifestForAuthority(target, authority); err != nil {
		return err
	}
	if err := ValidateAuthorityConversionReceiptForTarget(receipt, authority, target); err != nil {
		return err
	}
	if err := ValidateHashiCorpAuthoritySeedInventory(target, seed); err != nil {
		return err
	}
	if err := ValidateHashiCorpTargetStateInventory(target, completed); err != nil {
		return err
	}
	if err := validateHashiCorpFirstStartActivationHold(hold); err != nil {
		return err
	}
	if err := validateHashiCorpFirstStartActivationRelease(release); err != nil {
		return err
	}
	if target.TargetDigest != proof.TargetDigest || receipt.ImageSHA256 != proof.SourceImageSHA256 || hold.AuthorityService != proof.AuthorityService || hold.RolloutMigrationID != proof.RolloutMigrationID || hold.AuthorityMigrationID != authority.MigrationID || hold.TargetMigrationID != target.MigrationID || hold.TargetDigest != target.TargetDigest || hold.ServingProtocolVersion != HashiCorpFirstStartServingHistoryProtocolVersion || !hold.RequireServing {
		return ErrMigrationMismatch
	}
	seedSHA, err := HashiCorpAuthoritySeedInventorySHA256(target, seed)
	if err != nil {
		return err
	}
	completedSHA, err := HashiCorpTargetStateInventorySHA256(target, completed)
	if err != nil {
		return err
	}
	if hold.SeedInventorySHA256 != seedSHA || hold.BundleSHA256 != nativeVerificationSHA(proof.Artifacts.RestoreBundle) || release.HoldSHA256 != nativeVerificationSHA(proof.Artifacts.ActivationHold) || release.CompletedInventorySHA256 != completedSHA || release.RolloutMigrationID != hold.RolloutMigrationID {
		return ErrMigrationMismatch
	}
	if len(proof.Artifacts.Members) != len(target.Members) || len(proof.Members) != len(target.Members) {
		return ErrMigrationMismatch
	}
	sidecars := make(map[string]HashiCorpFirstStartRestore, len(target.Members))
	for _, m := range target.Members {
		a, ok := proof.Artifacts.Members[m.NodeID]
		if !ok {
			return ErrMigrationMismatch
		}
		var side HashiCorpFirstStartRestore
		if err := decodeWholeCanonical(a.Sidecar, &side); err != nil {
			return err
		}
		if err := ValidateHashiCorpFirstStartRestore(side, authority, target, receipt, seed, m.NodeID); err != nil {
			return err
		}
		sidecars[m.NodeID] = side
		var leaf HashiCorpFirstStartServingHold
		if err := decodeWholeCanonical(a.ServingHold, &leaf); err != nil {
			return err
		}
		wantLeaf, err := buildFirstStartServingHold(hold, m.NodeID, proof.AuthorityService, nativeVerificationSHA(a.Sidecar))
		if err != nil || leaf != wantLeaf {
			return ErrMigrationMismatch
		}
		var origin firstStartServingHistoryOrigin
		if err := decodeWholeCanonical(a.ServingHistoryOrigin, &origin); err != nil {
			return err
		}
		if err := validateFirstStartServingHistoryOrigin(origin, firstStartServingBinding{hold: hold, leaf: leaf, holdSHA: nativeVerificationSHA(proof.Artifacts.ActivationHold), leafSHA: nativeVerificationSHA(a.ServingHold)}); err != nil {
			return err
		}
		if len(a.Complete) > 0 {
			var complete HashiCorpFirstStartActivationComplete
			if err := decodeWholeCanonical(a.Complete, &complete); err != nil {
				return err
			}
			if err := validateHashiCorpFirstStartActivationComplete(complete); err != nil {
				return err
			}
			if complete.RolloutMigrationID != hold.RolloutMigrationID || complete.HoldSHA256 != release.HoldSHA256 || complete.ReleaseSHA256 != nativeVerificationSHA(proof.Artifacts.ActivationRelease) || complete.CompletedInventorySHA256 != completedSHA || complete.ActivatedTerm > proof.LeaderTerm {
				return ErrMigrationMismatch
			}
		}
	}
	if err := ValidateHashiCorpFirstStartRestoreBundle(bundle, authority, target, receipt, seed, sidecars); err != nil {
		return err
	}
	leader, err := DecodeProductInitializationTransitionCapture(proof.InitialLeaderRaw)
	if err != nil {
		return err
	}
	final, err := DecodeProductInitializationTransitionCapture(proof.FinalLeaderRaw)
	if err != nil {
		return err
	}
	spec := HashiCorpInitializationTransitionSpec{AuthorityService: proof.AuthorityService, RolloutMigrationID: proof.RolloutMigrationID, LeaderNodeID: proof.LeaderNodeID}
	if err := validateWholeLeader(leader, spec, target, proof.SourceImageSHA256, proof.Artifacts, true); err != nil {
		return err
	}
	if err := validateWholeLeader(final, spec, target, proof.SourceImageSHA256, proof.Artifacts, true); err != nil {
		return err
	}
	if leader.Product.Capture.Owner.Term != proof.LeaderTerm || final.Product.Capture.Owner.Term != proof.LeaderTerm {
		return ErrMigrationMismatch
	}
	if err := compareWholeLeaderWindow(leader, final); err != nil {
		return err
	}
	previous := ""
	leaderSHA := nativeVerificationSHA(proof.InitialLeaderRaw)
	for i, member := range proof.Members {
		if member.Attempts == 0 || member.Attempts > HashiCorpInitializationTransitionMaxMemberAttempts || member.NodeID == "" || member.NodeID <= previous || member.NodeID != target.Members[i].NodeID || !isLowerHex(member.SHA256, 64) || len(member.Raw) == 0 || nativeVerificationSHA(member.Raw) != member.SHA256 {
			return ErrMigrationMismatch
		}
		previous = member.NodeID
		p, err := DecodeHashiCorpMemberInitializationTransitionCapture(member.Raw)
		if err != nil {
			return err
		}
		if err := validateWholeMember(p, spec, target, proof.SourceImageSHA256, member.NodeID, leader, leaderSHA, proof.Artifacts); err != nil {
			return err
		}
	}
	return nil
}

// Bound both the retained raw inputs and the canonical envelope together.
// Caller-constructed DTOs are charged before any nested JSON decode/copy.
func wholeProofRawBudget(p HashiCorpInitializationTransitionProofSet) (wholeTransitionBudget, error) {
	b := wholeTransitionBudget{limit: MaxHashiCorpInitializationTransitionProofBytes}
	if len(p.Members) > raftstore.MaxObservationRecords {
		return b, raftstore.ErrObservationLimit
	}
	for _, v := range []string{p.AuthorityService, p.RolloutMigrationID, p.TargetDigest, p.SourceImageSHA256, p.LeaderNodeID, p.SHA256} {
		if err := b.charge([]byte(v)); err != nil {
			return b, err
		}
	}
	if err := chargeWholeArtifacts(&b, p.Artifacts); err != nil {
		return b, err
	}
	if err := b.charge(p.InitialLeaderRaw); err != nil {
		return b, err
	}
	if err := b.charge(p.FinalLeaderRaw); err != nil {
		return b, err
	}
	for _, m := range p.Members {
		for _, v := range []string{m.NodeID, m.SHA256} {
			if err := b.charge([]byte(v)); err != nil {
				return b, err
			}
		}
		if err := b.charge(m.Raw); err != nil {
			return b, err
		}
	}
	return b, nil
}
func boundWholeProofJSON(p HashiCorpInitializationTransitionProofSet, raw []byte) error {
	b, err := wholeProofRawBudget(p)
	if err != nil {
		return err
	}
	return b.charge(raw)
}
