package authority

import (
	"encoding/json"
	"unicode/utf8"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// DecodeProductInitializationTransitionCapture validates the bounded canonical
// envelope, every existing nested digest/profile, the unattempted protocol-two
// binding, and the seed/tree/endpoint bookkeeping. Without raw files/logs it
// cannot independently reconstruct their digests or authenticate an RPC caller.
func DecodeProductInitializationTransitionCapture(raw []byte) (ProductInitializationTransitionCapture, error) {
	var zero ProductInitializationTransitionCapture
	if len(raw) == 0 || len(raw) > MaxProductInitializationCaptureJSONBytes {
		return zero, raftstore.ErrObservationLimit
	}
	var out ProductInitializationTransitionCapture
	if err := decodeHashiCorpObservedJSON(raw, &out); err != nil {
		return zero, err
	}
	want := out.SHA256
	out.SHA256 = ""
	canonical, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	if out.Version != ProductInitializationTransitionCaptureVersion || !isLowerHex(want, 64) || nativeVerificationSHA(canonical) != want {
		return zero, ErrSnapshotImageDigestMismatch
	}
	out.SHA256 = want
	nested, err := json.Marshal(out.Product)
	if err != nil {
		return zero, err
	}
	product, err := DecodeProductInitializationEffectsCapture(nested)
	if err != nil {
		return zero, err
	}
	capture := product.Capture
	if capture.Version != ProductInitializationCaptureHistoryVersion {
		return zero, ErrInitializationTransitionNotHeld
	}
	if err := requireUnattemptedInitializationHistory(capture.Binding.ServingHistory); err != nil {
		return zero, err
	}
	native, durable := capture.Durable.Native, capture.Durable
	if durable.Control != nil || durable.ControlLogMatched {
		return zero, ErrSeedHistoryControl
	}
	if native.RaftBefore.State != "Leader" || native.RaftBefore.LeaderID != capture.Live.NodeID || native.RaftBefore.Term != capture.Live.Term || out.SeedHistory.ThroughTerm != native.RaftBefore.Term {
		return zero, ErrDiverged
	}
	if err := validateInitializationTransitionSeed(out.SeedHistory, out.SeedTree, native.SourceImageSHA256, native.Identity, native.Application, native.FSM, native.RaftBefore, native.RaftAfter, durable.CoveredThrough, durable.Snapshots); err != nil {
		return zero, err
	}
	return out, nil
}

// DecodeHashiCorpMemberInitializationTransitionCapture retains the member's
// local-only scope and validates its independently classified complete native
// state. No Active/Complete/owner is manufactured for a follower. The supplied
// leader evidence hash remains caller-verified external provenance.
func DecodeHashiCorpMemberInitializationTransitionCapture(raw []byte) (HashiCorpMemberInitializationTransitionCapture, error) {
	var zero HashiCorpMemberInitializationTransitionCapture
	if len(raw) == 0 || len(raw) > MaxProductInitializationCaptureJSONBytes {
		return zero, raftstore.ErrObservationLimit
	}
	var out HashiCorpMemberInitializationTransitionCapture
	if err := decodeHashiCorpObservedJSON(raw, &out); err != nil {
		return zero, err
	}
	want := out.SHA256
	out.SHA256 = ""
	canonical, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	if out.Version != HashiCorpMemberInitializationTransitionCaptureVersion || !isLowerHex(want, 64) || nativeVerificationSHA(canonical) != want {
		return zero, ErrSnapshotImageDigestMismatch
	}
	out.SHA256 = want
	nested, err := json.Marshal(out.Member)
	if err != nil {
		return zero, err
	}
	member, err := DecodeHashiCorpMemberStateCapture(nested)
	if err != nil {
		return zero, err
	}
	if member.Version != HashiCorpMemberStateCaptureHistoryVersion {
		return zero, ErrInitializationTransitionNotHeld
	}
	if err := requireUnattemptedInitializationHistory(member.Binding.ServingHistory); err != nil {
		return zero, err
	}
	if member.Control != nil || member.ControlLogMatched {
		return zero, ErrSeedHistoryControl
	}
	if err := validateInitializationEffects(member.AuthorityService, member.Application, member.SourceLast, member.Domains, out.TailEntries, out.TailSHA256, out.Domains); err != nil {
		return zero, err
	}
	if err := validateInitializationTransitionSeed(out.SeedHistory, out.SeedTree, member.SourceImageSHA256, member.Identity, member.Application, member.FSM, member.RaftBefore, member.RaftAfter, member.CoveredThrough, member.Snapshots); err != nil {
		return zero, err
	}
	return out, nil
}

func validateInitializationTransitionSeed(history HashiCorpSeedHistory, tree hashicorpraft.DurableSnapshotTree, sourceSHA string, identity hashicorpraft.Identity, application HashiCorpApplicationCut, fsm HashiCorpFSMCut, before, after hashicorpraft.Status, through uint64, snapshots []HashiCorpSnapshotVerification) error {
	if err := validateMemberApplication(application); err != nil {
		return err
	}
	if identity.Engine != hashicorpraft.EngineName || identity.FormatVersion != hashicorpraft.FormatVersion || identity.ClusterID != application.ClusterID || identity.NodeID != application.NodeID || identity.PeerNodeID != application.PeerNodeID || identity.Incarnation != application.Incarnation || identity.Epoch != application.Epoch || identity.GroupID == "" || identity.Generation == 0 || !isLowerHex(identity.ConfigurationSHA256, 64) {
		return ErrEngineIdentity
	}
	if !sameMemberRaftWindow(before, after) || (before.State != "Leader" && before.State != "Follower") || before.ClusterID != application.ClusterID || before.NodeID != application.NodeID || !before.Started || history.Version != HashiCorpSeedHistoryVerificationVersion || history.SeedIndex != hashicorpraft.FreshSnapshotIndex || history.SeedTerm != hashicorpraft.FreshSnapshotTerm || history.SourceImageSHA256 != sourceSHA || history.SeedID == "" || !utf8.ValidString(history.SeedID) || history.SeedProducerNodeID == "" || history.SeedProducerPeerNodeID == "" || history.SeedProducerNodeID == history.SeedProducerPeerNodeID || !utf8.ValidString(history.SeedProducerNodeID) || !utf8.ValidString(history.SeedProducerPeerNodeID) {
		return ErrDiverged
	}
	if through != before.Applied || history.Through != through || through < history.SeedIndex || history.LogCount != through-history.SeedIndex || history.ThroughTerm < history.SeedTerm || history.ThroughTerm > before.Term || fsm.Term > history.ThroughTerm {
		return ErrDiverged
	}
	if fsm.Index == 0 || fsm.Index > through || fsm.Term == 0 || fsm.Sequence != application.Applied || fsm.HeadHash != application.HeadHash || !isLowerHex(fsm.PayloadSHA256, 64) || (fsm.Kind != "command" && fsm.Kind != "configuration" && fsm.Kind != "snapshot") {
		return ErrRaftFSMWatermark
	}
	if uint64(len(snapshots)) > raftstore.MaxObservationRecords {
		return raftstore.ErrObservationLimit
	}
	remaining := history.LogCount
	for _, count := range []uint64{history.Commands, history.Configurations, history.Noops, history.Barriers} {
		if count > remaining {
			return ErrDiverged
		}
		remaining -= count
	}
	if remaining != 0 {
		return ErrDiverged
	}
	for _, digest := range []string{history.SourceImageSHA256, history.SeedMetadataSHA256, history.SeedStateSHA256, history.LogsSHA256} {
		if !isLowerHex(digest, 64) {
			return ErrDiverged
		}
	}
	if tree.Version != 1 || tree.ID != history.SeedID || tree.Files != 2 || tree.Bytes == 0 || tree.Bytes > raftstore.MaxObservationBytes || !isLowerHex(tree.SHA256, 64) {
		return ErrDiverged
	}
	matched := false
	for _, snapshot := range snapshots {
		if snapshot.Term > history.ThroughTerm {
			return ErrDiverged
		}
		if snapshot.ID == history.SeedID {
			if matched || snapshot.Index != history.SeedIndex || snapshot.Term != history.SeedTerm || snapshot.ImageSHA256 != sourceSHA {
				return ErrDiverged
			}
			matched = true
		}
	}
	if !matched {
		return ErrSeedHistoryUnavailable
	}
	return nil
}
