package authority

import (
	"fmt"
	"sort"
)

// HashiCorpMemberStatusReadback is the typed, read-only result for one target
// member. It carries the static target identity alongside the live Authority
// status so callers cannot accidentally associate a status with another
// endpoint. The status does not authorize activation or serving.
type HashiCorpMemberStatusReadback struct {
	Member HashiCorpTargetMember `json:"member"`
	Status Status                `json:"status"`
}

// ValidateHashiCorpMemberStatus verifies one live status against the exact
// member identity in a target manifest. It intentionally accepts an inactive
// leader or follower: first-start activation may still be held. requireReady
// only controls the local open/readback boundary and never grants serving.
func ValidateHashiCorpMemberStatus(target HashiCorpTargetManifest, member HashiCorpTargetMember, status Status, requireReady bool) error {
	return ValidateHashiCorpMemberStatusWithOptions(target, member, status, requireReady, false)
}

// ValidateHashiCorpMemberStatusWithOptions is the strict form used by an
// operator readback. requireActive is deliberately separate from requireReady
// because first-start activation can hold a healthy opened member inactive.
func ValidateHashiCorpMemberStatusWithOptions(target HashiCorpTargetManifest, member HashiCorpTargetMember, status Status, requireReady, requireActive bool) error {
	if err := ValidateHashiCorpTargetManifest(target); err != nil {
		return err
	}
	found := false
	for _, candidate := range target.Members {
		if candidate.NodeID != member.NodeID {
			continue
		}
		if candidate != member {
			return fmt.Errorf("%w: target member identity differs for %q", ErrEngineIdentity, member.NodeID)
		}
		found = true
		break
	}
	if !found {
		return fmt.Errorf("%w: target member %q is not in the manifest", ErrEngineIdentity, member.NodeID)
	}
	if status.Version != Version || status.ClusterID != target.ClusterID || status.NodeID != member.NodeID || status.PeerNodeID != member.PeerNodeID || status.Incarnation != member.Incarnation || status.Epoch != member.Epoch {
		return fmt.Errorf("%w: HashiCorp member status identity differs for %q", ErrEngineIdentity, member.NodeID)
	}
	if status.Consensus != string(EngineHashiCorpRaft) || (status.Role != Leader && status.Role != Follower) || status.Term == 0 || status.LeaderID == "" {
		return fmt.Errorf("%w: HashiCorp member %q is not an opened Raft voter", ErrEngineIdentity, member.NodeID)
	}
	leaderKnown := false
	for _, candidate := range target.Members {
		if candidate.NodeID == status.LeaderID {
			leaderKnown = true
			break
		}
	}
	if !leaderKnown {
		return fmt.Errorf("%w: HashiCorp member %q reports unknown leader %q", ErrEngineIdentity, member.NodeID, status.LeaderID)
	}
	if status.Last != status.Committed || status.Committed != status.Applied || status.Pending {
		return fmt.Errorf("%w: HashiCorp member %q has an unstable applied frontier", ErrMigrationMismatch, member.NodeID)
	}
	for domain, applied := range status.DomainApplied {
		if domain == "" || applied > status.Applied {
			return fmt.Errorf("%w: HashiCorp member %q has invalid domain frontier", ErrMigrationMismatch, member.NodeID)
		}
	}
	if requireReady && (!status.Ready || !status.VotingReady) {
		return fmt.Errorf("%w: HashiCorp member %q is not ready for readback", ErrMigrationMismatch, member.NodeID)
	}
	if requireActive && status.Role == Leader && !status.Active {
		return fmt.Errorf("%w: HashiCorp member %q is not active", ErrMigrationMismatch, member.NodeID)
	}
	return nil
}

// ValidateHashiCorpMemberStatusSet validates the complete fixed target set
// and returns deterministic typed readbacks. The map is caller-owned and is
// never used as an implicit quorum or activation decision.
func ValidateHashiCorpMemberStatusSet(target HashiCorpTargetManifest, statuses map[string]Status, requireReady bool) ([]HashiCorpMemberStatusReadback, error) {
	return ValidateHashiCorpMemberStatusSetWithOptions(target, statuses, requireReady, false)
}

// ValidateHashiCorpMemberStatusSetWithOptions is the strict set form used by
// status runners that also need the elected leader to be active. Followers
// normally report Active=false because Active denotes local write admission;
// requiring it from every member would reject a healthy Raft group.
func ValidateHashiCorpMemberStatusSetWithOptions(target HashiCorpTargetManifest, statuses map[string]Status, requireReady, requireActive bool) ([]HashiCorpMemberStatusReadback, error) {
	if err := ValidateHashiCorpTargetManifest(target); err != nil {
		return nil, err
	}
	if len(statuses) != len(target.Members) {
		return nil, fmt.Errorf("%w: HashiCorp member status set is incomplete", ErrMigrationMismatch)
	}
	readbacks := make([]HashiCorpMemberStatusReadback, 0, len(target.Members))
	leaders := 0
	var observedTerm uint64
	var leaderID string
	for _, member := range target.Members {
		status, ok := statuses[member.NodeID]
		if !ok {
			return nil, fmt.Errorf("%w: HashiCorp member status is missing for %q", ErrMigrationMismatch, member.NodeID)
		}
		if err := ValidateHashiCorpMemberStatusWithOptions(target, member, status, requireReady, requireActive); err != nil {
			return nil, err
		}
		if observedTerm == 0 {
			observedTerm = status.Term
			leaderID = status.LeaderID
		} else if status.Term != observedTerm || status.LeaderID != leaderID {
			return nil, fmt.Errorf("%w: HashiCorp member statuses do not share one leader term", ErrMigrationMismatch)
		}
		if status.Role == Leader {
			leaders++
		}
		readbacks = append(readbacks, HashiCorpMemberStatusReadback{Member: member, Status: status})
	}
	if leaders != 1 {
		return nil, fmt.Errorf("%w: HashiCorp member status set has %d leaders", ErrMigrationMismatch, leaders)
	}
	for _, readback := range readbacks {
		if readback.Status.Role == Leader && readback.Status.NodeID != leaderID {
			return nil, fmt.Errorf("%w: HashiCorp leader status disagrees with shared leader %q", ErrMigrationMismatch, leaderID)
		}
	}
	known := make(map[string]struct{}, len(target.Members))
	for _, member := range target.Members {
		known[member.NodeID] = struct{}{}
	}
	for nodeID := range statuses {
		if _, ok := known[nodeID]; !ok {
			return nil, fmt.Errorf("%w: HashiCorp member status has unknown member %q", ErrMigrationMismatch, nodeID)
		}
	}
	sort.Slice(readbacks, func(i, j int) bool { return readbacks[i].Member.NodeID < readbacks[j].Member.NodeID })
	return readbacks, nil
}
