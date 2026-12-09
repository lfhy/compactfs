package authority

import (
	"fmt"
	"sort"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// NewHashiCorpRollbackTargetManifest derives the effective rollback member
// set from the immutable migrated target and the live membership plan. The
// original version-1 target file is never rewritten: its digest, static
// member list and identity configuration digest remain the provenance for
// every target-origin member. The derived version-2 object adds plan-added
// members with complete producer identities and binds the exact plan revision
// and digest. It is an offline rollback artifact, not a serving or startup
// authorization.
func NewHashiCorpRollbackTargetManifest(source HashiCorpTargetManifest, plan hashicorpraft.MembershipPlan, now time.Time) (HashiCorpTargetManifest, error) {
	if err := ValidateHashiCorpTargetManifest(source); err != nil {
		return HashiCorpTargetManifest{}, err
	}
	if source.FormatVersion != hashicorpTargetManifestVersion {
		return HashiCorpTargetManifest{}, fmt.Errorf("%w: rollback target source must be the immutable version 1 target", ErrMigrationMismatch)
	}
	if plan.ClusterID != source.ClusterID || plan.GroupID != source.GroupID || plan.Revision == 0 || !isLowerHex(plan.Digest, 64) {
		return HashiCorpTargetManifest{}, fmt.Errorf("%w: membership plan does not bind the source target identity", ErrMigrationMismatch)
	}
	staticByID := make(map[string]HashiCorpTargetMember, len(source.Members))
	for _, member := range source.Members {
		staticByID[member.NodeID] = member
	}
	planned := append([]hashicorpraft.MembershipMember(nil), plan.Members...)
	if len(planned) == 0 {
		return HashiCorpTargetManifest{}, fmt.Errorf("%w: membership plan has no effective members", ErrMigrationMismatch)
	}
	members := make([]HashiCorpTargetMember, 0, len(planned))
	seen := make(map[string]struct{}, len(planned))
	for _, member := range planned {
		if member.ID == "" || member.Address == "" || member.PeerNodeID == "" || member.Incarnation == "" || member.Epoch != source.Epoch {
			return HashiCorpTargetManifest{}, fmt.Errorf("%w: effective plan member %q has an incomplete identity", ErrMigrationMismatch, member.ID)
		}
		if _, duplicate := seen[member.ID]; duplicate {
			return HashiCorpTargetManifest{}, fmt.Errorf("%w: duplicate effective plan member %q", ErrMigrationMismatch, member.ID)
		}
		seen[member.ID] = struct{}{}
		if original, present := staticByID[member.ID]; present {
			if member.Address != original.Address || member.PeerNodeID != original.PeerNodeID || member.Incarnation != original.Incarnation || member.Epoch != original.Epoch {
				return HashiCorpTargetManifest{}, fmt.Errorf("%w: plan member %q differs from the immutable target identity", ErrMigrationMismatch, member.ID)
			}
			if pin := plan.PeerCertificates[member.ID]; pin != "" && !equalLowerHex(pin, original.CertificateFingerprint) {
				return HashiCorpTargetManifest{}, fmt.Errorf("%w: plan certificate pin for %q differs from the immutable target", ErrMigrationMismatch, member.ID)
			}
			members = append(members, original)
			continue
		}
		pin := plan.PeerCertificates[member.ID]
		if !isLowerHex(pin, 64) {
			return HashiCorpTargetManifest{}, fmt.Errorf("%w: plan-added member %q lacks a certificate pin", ErrMigrationMismatch, member.ID)
		}
		members = append(members, HashiCorpTargetMember{NodeID: member.ID, Address: member.Address,
			PeerNodeID: member.PeerNodeID, Incarnation: member.Incarnation, Epoch: member.Epoch, CertificateFingerprint: pin})
	}
	for _, sourceMember := range source.Members {
		if _, present := seen[sourceMember.NodeID]; !present {
			// A RemoveServer/plan-deletion operation may remove an original
			// voter. The static identity configuration is still the original
			// set, but the effective rollback set is the live plan only.
			continue
		}
	}
	sort.Slice(members, func(i, j int) bool { return members[i].NodeID < members[j].NodeID })
	rollback := HashiCorpTargetManifest{
		Format: hashicorpTargetManifestFormat, FormatVersion: hashicorpRollbackTargetManifestVersion,
		MigrationID: source.MigrationID, ClusterID: source.ClusterID, GroupID: source.GroupID,
		Generation: source.Generation, Epoch: source.Epoch, Members: members,
		StaticMembers: append([]HashiCorpTargetMember(nil), source.Members...), SourceTargetDigest: source.TargetDigest,
		MembershipPlanRevision: plan.Revision, MembershipPlanDigest: plan.Digest,
		CreatedAt: now.UTC().Format(time.RFC3339),
	}
	digest, err := hashicorpTargetDigest(rollback)
	if err != nil {
		return HashiCorpTargetManifest{}, err
	}
	rollback.TargetDigest = digest
	if err := ValidateHashiCorpTargetManifest(rollback); err != nil {
		return HashiCorpTargetManifest{}, err
	}
	return rollback, nil
}

// ValidateHashiCorpRollbackTargetManifest checks that a derived rollback
// target is exactly the one produced from the immutable source and the live
// plan. It re-derives the canonical object at the recorded timestamp and
// compares its digest, so member, pin or plan drift fails closed.
func ValidateHashiCorpRollbackTargetManifest(target, source HashiCorpTargetManifest, plan hashicorpraft.MembershipPlan) error {
	if err := ValidateHashiCorpTargetManifest(target); err != nil {
		return err
	}
	if target.FormatVersion != hashicorpRollbackTargetManifestVersion {
		return fmt.Errorf("%w: rollback target is not a derived version 2 manifest", ErrMigrationMismatch)
	}
	created, err := time.Parse(time.RFC3339, target.CreatedAt)
	if err != nil {
		return fmt.Errorf("%w: rollback target timestamp: %v", ErrMigrationMismatch, err)
	}
	want, err := NewHashiCorpRollbackTargetManifest(source, plan, created)
	if err != nil {
		return err
	}
	if want.TargetDigest != target.TargetDigest {
		return fmt.Errorf("%w: rollback target digest differs from source target plus live plan", ErrMigrationMismatch)
	}
	return nil
}

func equalLowerHex(a, b string) bool {
	return len(a) == len(b) && isLowerHex(a, len(a)) && a == b
}
