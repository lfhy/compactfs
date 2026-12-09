package authority

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// PendingHashiCorpSnapshot validates and returns the newest durable adapter
// snapshot that upstream Raft will restore on the next Node.Start. It only
// reads files below the Authority-owned HashiCorp state directory; it never
// opens the Raft store, starts consensus or invokes the FSM Restore callback.
func (a *Authority) PendingHashiCorpSnapshot(ctx context.Context) (*hashicorpraft.PendingSnapshot, error) {
	if a == nil {
		return nil, errors.New("pending HashiCorp snapshot requires authority")
	}
	a.mu.RLock()
	cfg, closed := a.cfg, a.closed
	a.mu.RUnlock()
	if closed {
		return nil, ErrClosed
	}
	if cfg.Hashicorp == nil || cfg.Engine != EngineHashiCorpRaft {
		return nil, errors.New("pending HashiCorp snapshot requires a HashiCorp authority")
	}
	return hashicorpraft.InspectPendingSnapshot(ctx, cfg.Hashicorp.options(cfg, filepath.Join(cfg.Directory, hashicorpStateDirName)))
}

// InspectHashiCorpSnapshotForConfig independently validates a pending adapter
// snapshot as a startup native base. It checks the adapter envelope identity,
// upstream Raft index/term binding, CPFSAIM1 checksum/journal/domain framing,
// cluster/incarnation/epoch identity and the exact application cut before any
// native path is allowed to change. Domain payload semantics are still checked
// by the native installers.
func InspectHashiCorpSnapshotForConfig(ctx context.Context, cfg Config, pending hashicorpraft.PendingSnapshot) (LocalSnapshotInfo, error) {
	var zero LocalSnapshotInfo
	if ctx == nil {
		return zero, errors.New("HashiCorp snapshot inspection requires context")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if cfg.Hashicorp == nil || cfg.Engine != EngineHashiCorpRaft {
		return zero, errors.New("HashiCorp snapshot inspection requires a HashiCorp authority config")
	}
	if pending.Meta.Index == 0 || pending.Meta.Term == 0 || pending.Envelope.AppliedIndex == 0 || pending.Envelope.AppliedTerm == 0 {
		return zero, errors.New("HashiCorp pending snapshot has no upstream index/term")
	}
	if pending.Envelope.AppliedIndex != pending.Meta.Index || pending.Envelope.AppliedTerm != pending.Meta.Term {
		return zero, errors.New("HashiCorp pending snapshot upstream and adapter index/term differ")
	}
	if err := hashicorpraft.ValidateSnapshotMeta(cfg.Hashicorp.options(cfg, filepath.Join(cfg.Directory, hashicorpStateDirName)), pending.Envelope); err != nil {
		return zero, fmt.Errorf("validate HashiCorp snapshot envelope identity: %w", err)
	}
	if pending.Envelope.ClusterID != cfg.ClusterID || pending.Envelope.Incarnation != cfg.Incarnation ||
		pending.Envelope.Epoch != cfg.Epoch || pending.Envelope.GroupID != cfg.Hashicorp.GroupID ||
		pending.Envelope.Generation != cfg.Hashicorp.Generation {
		return zero, errors.New("HashiCorp pending snapshot static identity differs from this Authority")
	}
	image, err := DecodeAuthoritySnapshotImage(pending.Payload)
	if err != nil {
		return zero, fmt.Errorf("decode HashiCorp pending snapshot image: %w", err)
	}
	if err := ValidateAuthoritySnapshotImage(image); err != nil {
		return zero, fmt.Errorf("validate HashiCorp pending snapshot image: %w", err)
	}
	if image.ClusterID != cfg.ClusterID || image.SourceIncarnation != cfg.Incarnation || image.SourceEpoch != cfg.Epoch {
		return zero, errors.New("HashiCorp pending snapshot application identity differs from this Authority")
	}
	// The application source and the snapshot publisher need not be the same
	// process: the imported migration base retains the original source identity
	// while the local bootstrap publisher signs the adapter envelope.
	if image.SourceNodeID == "" || pending.Envelope.NodeID == "" {
		return zero, errors.New("HashiCorp pending snapshot lacks an application or envelope source")
	}
	// An imported bootstrap snapshot is published at Raft index 1 while its
	// captured application prefix may already be several Authority commands
	// long. Both indexes are validated independently; neither is projected onto
	// the other.
	status := Status{
		Version: Version, ClusterID: image.ClusterID, NodeID: image.SourceNodeID,
		PeerNodeID: pending.Envelope.PeerNodeID, Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch,
		Role: Follower, Last: image.Last, Committed: image.Committed, Applied: image.Applied,
		HeadHash: image.HeadHash, Consensus: string(EngineHashiCorpRaft),
		DomainApplied: cloneDomainApplied(image.DomainApplied),
	}
	return LocalSnapshotInfo{
		Generation: pending.Envelope.Generation, LastIncludedIndex: pending.Meta.Index,
		LastIncludedTerm: pending.Meta.Term, Commit: pending.Meta.Index, Applied: image.Applied,
		Authority: status, Journal: cloneSnapshotEntries(image.Journal), Domains: cloneSnapshotDomains(image.Domains),
		Fence: cloneMigrationFence(image.Fence),
	}, nil
}
