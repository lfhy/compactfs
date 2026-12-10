package authority

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

const hashicorpStateDirName = "hashicorp"

// HashiCorpStateDirectoryName is the fixed per-member state subdirectory under
// an opened Authority runtime root. Started-rollback plan validation reuses it
// so operator-supplied state maps cannot point at a different tree.
const HashiCorpStateDirectoryName = hashicorpStateDirName

// validate rejects an Authority config that can publish a hashicorp-raft
// marker but cannot construct a local member. The adapter repeats these checks
// immediately before listening and adds store/bootstrap validation, so a
// failed runtime start never mutates the application journal.
func (h *HashicorpConfig) validate(authority Config) error {
	if h == nil {
		return fmt.Errorf("%w: missing HashiCorp runtime configuration", ErrEngineIdentity)
	}
	effectiveMembers := h.Members
	if h.Membership != nil {
		effectiveMembers = make([]hashicorpraft.Member, len(h.Membership.Members))
		for i, member := range h.Membership.Members {
			effectiveMembers[i] = hashicorpraft.Member{ID: member.ID, Address: member.Address}
		}
	}
	if strings.TrimSpace(h.GroupID) == "" || h.Generation == 0 {
		return fmt.Errorf("%w: HashiCorp group id and nonzero generation are required", ErrEngineIdentity)
	}
	if strings.TrimSpace(h.Bind) == "" || strings.TrimSpace(h.Advertise) == "" {
		return fmt.Errorf("%w: HashiCorp bind and advertise addresses are required", ErrEngineIdentity)
	}
	if len(effectiveMembers) == 0 {
		return fmt.Errorf("%w: HashiCorp planned or static members are required", ErrEngineIdentity)
	}
	if h.Transport == nil {
		return fmt.Errorf("%w: HashiCorp mutual-TLS transport is required", ErrEngineIdentity)
	}
	ids := make(map[string]struct{}, len(effectiveMembers))
	addresses := make(map[string]struct{}, len(effectiveMembers))
	local := false
	for _, member := range effectiveMembers {
		if member.ID == "" || member.Address == "" {
			return fmt.Errorf("%w: HashiCorp member id and address are required", ErrEngineIdentity)
		}
		if _, ok := ids[member.ID]; ok {
			return fmt.Errorf("%w: duplicate HashiCorp member id %q", ErrEngineIdentity, member.ID)
		}
		if _, ok := addresses[member.Address]; ok {
			return fmt.Errorf("%w: duplicate HashiCorp member address %q", ErrEngineIdentity, member.Address)
		}
		ids[member.ID] = struct{}{}
		addresses[member.Address] = struct{}{}
		local = local || member.ID == authority.NodeID && member.Address == h.Advertise
	}
	if !local {
		return fmt.Errorf("%w: HashiCorp local node %q at %q is not a static member", ErrEngineIdentity, authority.NodeID, h.Advertise)
	}
	if err := h.Transport.Validate(authority.NodeID, effectiveMembers); err != nil {
		return fmt.Errorf("%w: invalid HashiCorp mutual-TLS transport: %v", ErrEngineIdentity, err)
	}
	if h.Timeout < 0 || h.Heartbeat < 0 || h.Election < 0 || h.Commit < 0 || h.LeaderLease < 0 || h.SnapshotInterval < 0 {
		return fmt.Errorf("%w: HashiCorp durations cannot be negative", ErrEngineIdentity)
	}
	if h.MaxAppendEntries < 0 || h.RetainSnapshots < 0 || h.MaxSnapshotBytes < 0 {
		return fmt.Errorf("%w: HashiCorp limits cannot be negative", ErrEngineIdentity)
	}
	if err := hashicorpraft.ValidateOptions(h.options(authority, filepath.Join(authority.Directory, hashicorpStateDirName))); err != nil {
		return fmt.Errorf("%w: invalid HashiCorp adapter options: %v", ErrEngineIdentity, err)
	}
	return nil
}

func (h *HashicorpConfig) options(authority Config, directory string) hashicorpraft.Options {
	return hashicorpraft.Options{
		Dir: directory, ClusterID: authority.ClusterID, NodeID: authority.NodeID,
		PeerNodeID: authority.PeerNodeID, Incarnation: authority.Incarnation, Epoch: authority.Epoch,
		GroupID: h.GroupID, Generation: h.Generation, Bind: h.Bind, Advertise: h.Advertise,
		Members: append([]hashicorpraft.Member(nil), h.Members...), SecureTransport: h.Transport,
		Membership: h.Membership, JoinExisting: h.JoinExisting,
		Capabilities: append(append(append([]hashicorpraft.Capability(nil), hashicorpCrossEngineFenceCapabilities...),
			hashicorpraft.Capability{Name: "compactfs.authority.migration-operation-hold", Version: 1}),
			hashicorpServingDrainV2Capability),
		Timeout: h.Timeout, HeartbeatTimeout: h.Heartbeat, ElectionTimeout: h.Election,
		CommitTimeout: h.Commit, LeaderLease: h.LeaderLease, MaxAppendEntries: h.MaxAppendEntries,
		SnapshotThreshold: h.SnapshotThreshold, SnapshotInterval: h.SnapshotInterval,
		TrailingLogs: h.TrailingLogs, RetainSnapshots: h.RetainSnapshots,
		MaxSnapshotBytes: h.MaxSnapshotBytes, Logger: h.Logger,
	}
}
