package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

const HashiCorpSeedHistoryVerificationVersion = uint32(1)

var (
	ErrSeedHistoryUnavailable = errors.New("authority: complete retained seed history is unavailable")
	ErrSeedHistoryControl     = errors.New("authority: seed history contains migration control")
)

// HashiCorpSeedHistory describes the actual retained fresh target seed and
// every persisted Raft log from its index+1 through the completed endpoint.
// Counts exclude the seed's index-one configuration. LogsSHA256 hashes the
// canonical JSON object {history,logs}, with this summary's logs_sha256 omitted
// and each full raft.Log in order, including Data, Extensions and AppendedAt.
// This is a local byte digest, not a cross-member consensus digest/signature.
// The retained seed may have been produced by any configured target member
// whose producer identity matches the owned adapter observation;
// no claim is made that this member's original staged files were never replaced.
type HashiCorpSeedHistory struct {
	Version                uint32 `json:"version"`
	SeedID                 string `json:"seed_id"`
	SeedIndex              uint64 `json:"seed_index"`
	SeedTerm               uint64 `json:"seed_term"`
	SeedProducerNodeID     string `json:"seed_producer_node_id"`
	SeedProducerPeerNodeID string `json:"seed_producer_peer_node_id"`
	SourceImageSHA256      string `json:"source_image_sha256"`
	SeedMetadataSHA256     string `json:"seed_metadata_sha256"`
	SeedStateSHA256        string `json:"seed_state_sha256"`
	Through                uint64 `json:"through"`
	ThroughTerm            uint64 `json:"through_term"`
	LogCount               uint64 `json:"log_count"`
	Commands               uint64 `json:"commands"`
	Configurations         uint64 `json:"configurations"`
	Noops                  uint64 `json:"noops"`
	Barriers               uint64 `json:"barriers"`
	LogsSHA256             string `json:"logs_sha256,omitempty"`
}

// HashiCorpSeedHistoryVerification adds complete retained post-seed history to
// the original durable/native verification, in the same fresh-barrier/Apply
// window. All post-seed migration controls and any source fence/control are
// rejected. This does not classify application effects, prove source history
// before the seed, actor provenance, initialization intent, never-served state,
// all-member agreement or authorize migration/serving. Existing verifiers keep
// their original recovery-only contracts and may succeed after compaction.
type HashiCorpSeedHistoryVerification struct {
	Version uint32                            `json:"version"`
	Durable HashiCorpDurableStateVerification `json:"durable"`
	History HashiCorpSeedHistory              `json:"history"`
	SHA256  string                            `json:"sha256,omitempty"`
}

type seedHistoryVerification struct {
	out HashiCorpSeedHistory
}

// VerifyHashiCorpSeedHistory requires the actual index-one/term-one seed
// snapshot matching the original owned source image and every index two
// through the fully committed/applied endpoint. A later snapshot cannot cover
// missing historical logs. All original native/snapshot reconstruction, fresh
// quorum, identity, cancellation, poison, fence and stable-frontier checks run;
// raw reads share the existing mandatory budget and are never reread here.
// The fresh ReadBarrier may persist Raft state. No active native state, marker,
// retention setting, file format or authorization is changed. Every error
// returns the wholly zero result.
func (a *Authority) VerifyHashiCorpSeedHistory(ctx context.Context, sourceImage []byte, limits raftstore.ObservationLimits) (HashiCorpSeedHistoryVerification, error) {
	var zero HashiCorpSeedHistoryVerification
	history := &seedHistoryVerification{}
	durable := &nativeDurableVerification{seedHistory: history}
	native, err := a.verifyHashiCorpNativeState(ctx, sourceImage, limits, durable)
	if err != nil {
		return zero, err
	}
	verified, err := durable.result(ctx, native)
	if err != nil {
		return zero, err
	}
	out := HashiCorpSeedHistoryVerification{Version: HashiCorpSeedHistoryVerificationVersion, Durable: verified, History: history.out}
	raw, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	out.SHA256 = nativeVerificationSHA(raw)
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return out, nil
}

func (v *seedHistoryVerification) capture(ctx context.Context, a *Authority, observed hashicorpraft.DurableStateObservation, native HashiCorpNativeStateVerification, journal []Entry, cut startupReplayCut) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if cut.control != nil || cut.fence != nil {
		return fmt.Errorf("%w: current terminal control/fence is present", ErrSeedHistoryControl)
	}
	var seed *hashicorpraft.DurableSnapshotObservation
	for i := range observed.Snapshots {
		candidate := &observed.Snapshots[i]
		if candidate.Meta.Index == hashicorpraft.FreshSnapshotIndex && candidate.Meta.Term == hashicorpraft.FreshSnapshotTerm && candidate.PayloadSHA256 == native.SourceImageSHA256 {
			seed = candidate
			break
		}
	}
	if seed == nil || seed.Meta.ConfigurationIndex != hashicorpraft.FreshSnapshotIndex {
		return fmt.Errorf("%w: matching original index-one/term-one snapshot is missing", ErrSeedHistoryUnavailable)
	}
	image, err := DecodeAuthoritySnapshotImage(seed.Payload)
	if err != nil {
		return err
	}
	if image.Fence != nil || image.FenceControl != nil {
		return fmt.Errorf("%w: source seed contains a migration fence/control", ErrSeedHistoryControl)
	}
	logs := observed.Store.Store.Logs
	if log := durableLogAt(logs, hashicorpraft.FreshSnapshotIndex); log != nil && (log.Term != hashicorpraft.FreshSnapshotTerm || log.Type != raft.LogConfiguration) {
		return fmt.Errorf("%w: retained index-one configuration contradicts the seed", ErrSeedHistoryUnavailable)
	}
	tail, err := a.verifyDurableRecoveryTail(ctx, image, hashicorpraft.FreshSnapshotIndex, hashicorpraft.FreshSnapshotTerm, logs, journal, cut, native.RaftBefore)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrSeedHistoryUnavailable, err)
	}
	out := HashiCorpSeedHistory{
		Version: HashiCorpSeedHistoryVerificationVersion,
		SeedID:  seed.ID, SeedIndex: seed.Meta.Index, SeedTerm: seed.Meta.Term,
		SeedProducerNodeID: seed.Envelope.NodeID, SeedProducerPeerNodeID: seed.Envelope.PeerNodeID,
		SourceImageSHA256:  native.SourceImageSHA256,
		SeedMetadataSHA256: seed.MetadataSHA256, SeedStateSHA256: seed.StateSHA256,
		Through: native.RaftBefore.Applied, ThroughTerm: seed.Meta.Term,
		LogCount: uint64(len(tail)),
	}
	for _, log := range tail {
		if err := ctx.Err(); err != nil {
			return err
		}
		out.ThroughTerm = log.Term
		switch log.Type {
		case raft.LogCommand:
			if _, recognized, _ := decodeMigrationFenceCommand(log.Data); recognized {
				return fmt.Errorf("%w: post-seed command at Raft index %d", ErrSeedHistoryControl, log.Index)
			}
			out.Commands++
		case raft.LogConfiguration:
			// The owned Node observation already verified every static set.
			out.Configurations++
		case raft.LogNoop:
			if len(log.Data) != 0 {
				return ErrRaftFSMLogType
			}
			out.Noops++
		case raft.LogBarrier:
			if len(log.Data) != 0 {
				return ErrRaftFSMLogType
			}
			out.Barriers++
		default:
			return ErrRaftFSMLogType
		}
	}
	raw, err := json.Marshal(struct {
		History HashiCorpSeedHistory `json:"history"`
		Logs    []raft.Log           `json:"logs"`
	}{out, tail})
	if err != nil {
		return err
	}
	out.LogsSHA256 = nativeVerificationSHA(raw)
	if err := ctx.Err(); err != nil {
		return err
	}
	v.out = out
	return nil
}
