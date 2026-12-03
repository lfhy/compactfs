package authority

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

const HashiCorpMemberStateCaptureVersion = uint32(1)

// HashiCorpMemberStateCaptureHistoryVersion is only the history-bearing response
// version; the independently bounded request retains its original v1 schema.
const HashiCorpMemberStateCaptureHistoryVersion = uint32(2)

// HashiCorpMemberStateCaptureRequest binds one local member to a separately
// obtained leader application anchor and the original v2 migration chain.
// LeaderEvidenceSHA256 names caller-verified bytes; this API neither obtains a
// quorum nor authenticates that external evidence's origin or freshness.
type HashiCorpMemberStateCaptureRequest struct {
	Version              uint32                              `json:"version"`
	Base                 ProductInitializationCaptureRequest `json:"base"`
	ExpectedNodeID       string                              `json:"expected_node_id"`
	ExpectedApplication  HashiCorpApplicationCut             `json:"expected_application"`
	LeaderNodeID         string                              `json:"leader_node_id"`
	LeaderTerm           uint64                              `json:"leader_term"`
	LeaderEvidenceSHA256 string                              `json:"leader_evidence_sha256"`
}

// HashiCorpMemberStateWindow is a completed local application/Raft window.
// It has no fresh quorum, product ownership, readiness or serving meaning.
type HashiCorpMemberStateWindow struct {
	Application HashiCorpApplicationCut
	Raft        hashicorpraft.Status
}

// HashiCorpMemberStateObserver is mandatory and called twice with separately
// owned maps in the same gate/apply window. It may only read immutable native
// authentication/lifetime state. It must not call Authority, Gate, Quiesce,
// network I/O, or acquire product/native mutation locks.
type HashiCorpMemberStateObserver func(context.Context, HashiCorpMemberStateWindow) error

// HashiCorpMemberStateCaptureBinding binds eight original canonical records.
// Local activation Complete is intentionally neither required nor certified.
type HashiCorpMemberStateCaptureBinding struct {
	RolloutMigrationID       string                             `json:"rollout_migration_id"`
	AuthorityMigrationID     string                             `json:"authority_migration_id"`
	TargetMigrationID        string                             `json:"target_migration_id"`
	TargetDigest             string                             `json:"target_digest"`
	AuthorityMigrationSHA256 string                             `json:"authority_migration_sha256"`
	TargetManifestSHA256     string                             `json:"target_manifest_sha256"`
	ReceiptSHA256            string                             `json:"receipt_sha256"`
	RestoreSidecarSHA256     string                             `json:"restore_sidecar_sha256"`
	ActivationHoldSHA256     string                             `json:"activation_hold_sha256"`
	ServingHoldSHA256        string                             `json:"serving_hold_sha256"`
	ActivationReleaseSHA256  string                             `json:"activation_release_sha256"`
	BundleSHA256             string                             `json:"bundle_sha256"`
	SeedInventorySHA256      string                             `json:"seed_inventory_sha256"`
	SeedStateSHA256          string                             `json:"seed_state_sha256"`
	CompletedInventorySHA256 string                             `json:"completed_inventory_sha256"`
	CanonicalRecordsSHA256   string                             `json:"canonical_records_sha256"`
	ServingHistory           *HashiCorpFirstStartServingHistory `json:"serving_history,omitempty"`
}

// HashiCorpMemberStateCapture is local-only read-only recovery/native evidence.
// Unlike the existing leader verifiers, it performs no ReadBarrier and makes
// no quorum/freshness, Active/owner/Complete, initialization-only, control-
// history, whole-member agreement, startup or serving authorization claim.
// A stable owned local frontier and exact independently supplied application
// cut are mandatory. This may conservatively fail under replication/retention.
// SHA256 binds returned bookkeeping, not an authenticated signature.
type HashiCorpMemberStateCapture struct {
	Version              uint32                             `json:"version"`
	LocalOnly            bool                               `json:"local_only"`
	AuthorityService     string                             `json:"authority_service"`
	ExpectedNodeID       string                             `json:"expected_node_id"`
	ExpectedApplication  HashiCorpApplicationCut            `json:"expected_application"`
	LeaderNodeID         string                             `json:"leader_node_id"`
	LeaderTerm           uint64                             `json:"leader_term"`
	LeaderEvidenceSHA256 string                             `json:"leader_evidence_sha256"`
	Binding              HashiCorpMemberStateCaptureBinding `json:"binding"`
	SourceImageSHA256    string                             `json:"source_image_sha256"`
	SourceLast           uint64                             `json:"source_last"`
	Identity             hashicorpraft.Identity             `json:"identity"`
	Application          HashiCorpApplicationCut            `json:"application"`
	FSM                  HashiCorpFSMCut                    `json:"fsm"`
	Domains              []NativeDomainVerification         `json:"domains"`
	RaftBefore           hashicorpraft.Status               `json:"raft_before"`
	RaftAfter            hashicorpraft.Status               `json:"raft_after"`
	StoreSHA256          string                             `json:"store_sha256"`
	DurableSHA256        string                             `json:"durable_sha256"`
	Control              *SnapshotFenceControl              `json:"control,omitempty"`
	ControlLogMatched    bool                               `json:"control_log_matched"`
	Snapshots            []HashiCorpSnapshotVerification    `json:"snapshots"`
	BaseID               string                             `json:"base_id,omitempty"`
	CoveredThrough       uint64                             `json:"covered_through"`
	Records              uint64                             `json:"records"`
	Bytes                uint64                             `json:"bytes"`
	SHA256               string                             `json:"sha256,omitempty"`
}

type memberStateVerification struct {
	request        HashiCorpMemberStateCaptureRequest
	observer       HashiCorpMemberStateObserver
	effects        *productInitializationEffectsVerification
	requireHeld    bool
	binding        HashiCorpMemberStateCaptureBinding
	records, bytes uint64
}

// CaptureHashiCorpMemberState never issues a leader barrier or invokes Restore.
// It uses the existing lifetime gate and Apply lock only for local ownership,
// then the same complete persisted journal/native/recovery-chain checks. All
// raw source/journal/store/snapshot/static-chain bytes share the mandatory
// limits. Scratch storage retains original callback bounds. Every error is
// zero-result; mutex/bbolt/Sync and ignoring callbacks are not interruptible.
func (a *Authority) CaptureHashiCorpMemberState(ctx context.Context, request HashiCorpMemberStateCaptureRequest, observer HashiCorpMemberStateObserver) (HashiCorpMemberStateCapture, error) {
	return a.captureHashiCorpMemberStateProfile(ctx, request, observer, nil, nil, nil, false)
}

func (a *Authority) captureHashiCorpMemberStateProfile(ctx context.Context, request HashiCorpMemberStateCaptureRequest, observer HashiCorpMemberStateObserver, effects *productInitializationEffectsVerification, history *seedHistoryVerification, tree *seedTreeVerification, requireHeld bool) (HashiCorpMemberStateCapture, error) {
	var zero HashiCorpMemberStateCapture
	if ctx == nil {
		return zero, errors.New("authority: nil member capture context")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := validateHashiCorpMemberStateCaptureRequest(request); err != nil {
		return zero, err
	}
	if a == nil {
		return zero, ErrClosed
	}
	if observer == nil {
		return zero, fmt.Errorf("%w: member state observer required", ErrNotReady)
	}
	if request.ExpectedNodeID != a.cfg.NodeID {
		return zero, ErrEngineIdentity
	}
	request.Base.SourceImage = append([]byte(nil), request.Base.SourceImage...)
	request.ExpectedApplication = cloneMemberApplication(request.ExpectedApplication)
	if nativeVerificationSHA(request.Base.SourceImage) != request.Base.SourceImageSHA256 {
		return zero, ErrSnapshotImageDigestMismatch
	}
	member := &memberStateVerification{request: request, observer: observer, effects: effects, requireHeld: requireHeld}
	durable := &nativeDurableVerification{member: member, seedHistory: history, seedTree: tree}
	native, err := a.verifyHashiCorpNativeState(ctx, request.Base.SourceImage, request.Base.Limits, durable)
	if err != nil {
		return zero, err
	}
	out := HashiCorpMemberStateCapture{Version: HashiCorpMemberStateCaptureVersion, LocalOnly: true, AuthorityService: request.Base.AuthorityService,
		ExpectedNodeID: request.ExpectedNodeID, ExpectedApplication: cloneMemberApplication(request.ExpectedApplication), LeaderNodeID: request.LeaderNodeID, LeaderTerm: request.LeaderTerm, LeaderEvidenceSHA256: request.LeaderEvidenceSHA256,
		Binding: member.binding, SourceImageSHA256: native.SourceImageSHA256, SourceLast: native.SourceLast, Identity: native.Identity, Application: native.Application, FSM: native.FSM, Domains: native.Domains, RaftBefore: native.RaftBefore, RaftAfter: native.RaftAfter,
		StoreSHA256: durable.out.StoreSHA256, DurableSHA256: durable.out.DurableSHA256, Control: durable.out.Control, ControlLogMatched: durable.out.ControlLogMatched, Snapshots: durable.out.Snapshots, BaseID: durable.out.BaseID, CoveredThrough: durable.out.CoveredThrough,
		Records: native.Records + durable.out.Records + member.records, Bytes: native.Bytes + durable.out.Bytes + member.bytes}
	if out.Binding.ServingHistory != nil {
		out.Version = HashiCorpMemberStateCaptureHistoryVersion
	}
	raw, err := marshalHashiCorpMemberCapture(out, false)
	if err != nil {
		return zero, err
	}
	out.SHA256 = nativeVerificationSHA(raw)
	if _, err := MarshalHashiCorpMemberStateCapture(out); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return out, nil
}

func (a *Authority) nativeVerificationAdmission(ctx context.Context, r *authorityHashiCorpRaft, status hashicorpraft.Status, term uint64, durable *nativeDurableVerification) error {
	if durable == nil || durable.member == nil {
		return a.hashicorpObservationAdmission(ctx, r, status, term)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.migrationFenced() || a.migrationFencePending.Load() {
		return ErrMigrationFenced
	}
	if r.suspended.Load() || r.replaying.Load() || r.poisoned() != nil {
		return ErrNotReady
	}
	request := durable.member.request
	if !status.Started || (status.State != "Leader" && status.State != "Follower") || status.Term == 0 || status.ClusterID != a.cfg.ClusterID || status.NodeID != a.cfg.NodeID || status.Term != request.LeaderTerm || status.LeaderID != request.LeaderNodeID || (term != 0 && status.Term != term) {
		return ErrNotReady
	}
	return nil
}

func (v *memberStateVerification) validateApplication(local HashiCorpApplicationCut) error {
	if !sameMemberSharedApplication(local, v.request.ExpectedApplication) {
		return fmt.Errorf("%w: member application differs from leader anchor", ErrDiverged)
	}
	if local.NodeID != v.request.ExpectedNodeID {
		return ErrEngineIdentity
	}
	return nil
}

func (v *memberStateVerification) validateTarget(target HashiCorpTargetManifest) error {
	leader, local := false, false
	for _, m := range target.Members {
		if m.NodeID == v.request.LeaderNodeID {
			leader = m.PeerNodeID == v.request.ExpectedApplication.PeerNodeID && m.Incarnation == v.request.ExpectedApplication.Incarnation && m.Epoch == v.request.ExpectedApplication.Epoch
		}
		if m.NodeID == v.request.ExpectedNodeID {
			local = true
		}
	}
	if !leader || !local {
		return fmt.Errorf("%w: member/leader anchor is outside exact target", ErrMigrationMismatch)
	}
	return nil
}

func (v *memberStateVerification) capture(ctx context.Context, a *Authority, r *authorityHashiCorpRaft, image AuthoritySnapshotImage, cut Status, native HashiCorpNativeStateVerification, durable HashiCorpDurableStateVerification, journal []Entry, participants map[string]SnapshotParticipant) error {
	if err := v.validateApplication(hashicorpApplicationCut(cut)); err != nil {
		return err
	}
	usedRecords, usedBytes := native.Records+durable.Records, native.Bytes+durable.Bytes
	if usedRecords > v.request.Base.Limits.Records || usedBytes > v.request.Base.Limits.Bytes {
		return raftstore.ErrObservationLimit
	}
	charge := func(key, raw []byte) error {
		if usedRecords+v.records == v.request.Base.Limits.Records || uint64(len(key)) > v.request.Base.Limits.Bytes-usedBytes-v.bytes || uint64(len(raw)) > v.request.Base.Limits.Bytes-usedBytes-v.bytes-uint64(len(key)) {
			return raftstore.ErrObservationLimit
		}
		v.records++
		v.bytes += uint64(len(key)) + uint64(len(raw))
		return ctx.Err()
	}
	load := func() (HashiCorpMemberStateCaptureBinding, error) {
		binding, err := a.loadProductInitializationBindingProfile(ctx, v.request.Base, image, native.RaftBefore.Term, charge, func() raftstore.ObservationLimits {
			return raftstore.ObservationLimits{Records: v.request.Base.Limits.Records - usedRecords - v.records, Bytes: v.request.Base.Limits.Bytes - usedBytes - v.bytes}
		}, false, v.validateTarget)
		if err != nil {
			return HashiCorpMemberStateCaptureBinding{}, err
		}
		if v.requireHeld {
			if err := requireUnattemptedInitializationHistory(binding.ServingHistory); err != nil {
				return HashiCorpMemberStateCaptureBinding{}, err
			}
		}
		return memberCaptureBinding(binding), nil
	}
	before, err := load()
	if err != nil {
		return err
	}
	window := HashiCorpMemberStateWindow{Application: cloneMemberApplication(native.Application), Raft: native.RaftBefore}
	if err := v.observer(ctx, window); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if v.effects != nil {
		if err := v.effects.capture(ctx, v.request.Base.AuthorityService, image, journal, participants, native); err != nil {
			return err
		}
	}
	after, err := load()
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(before, after) {
		return fmt.Errorf("%w: member canonical evidence changed during capture", ErrMigrationMismatch)
	}
	window = HashiCorpMemberStateWindow{Application: cloneMemberApplication(native.Application), Raft: r.node.Status()}
	if err := v.observer(ctx, window); err != nil {
		return err
	}
	v.binding = after
	return ctx.Err()
}

func (v *memberStateVerification) finalCheck(ctx context.Context, a *Authority, r *authorityHashiCorpRaft, before, after hashicorpraft.Status) error {
	if !sameMemberRaftWindow(before, after) {
		return fmt.Errorf("%w: member Raft frontier or role changed", ErrNotReady)
	}
	a.mu.RLock()
	same := !a.closed && a.hashicorp == r
	a.mu.RUnlock()
	if !same {
		return ErrClosed
	}
	return ctx.Err()
}

// A follower's persisted last entry can have an older term than CurrentTerm.
// Obtain the endpoint term from actual owned log/snapshot data, never from its
// diagnostic runtime term or the caller's leader anchor.
func memberDurableEndpointAnchor(observed hashicorpraft.DurableStateObservation, status hashicorpraft.Status) (durableRaftAnchor, error) {
	if status.Applied == 0 {
		return durableRaftAnchor{}, ErrNotReady
	}
	if log := durableLogAt(observed.Store.Store.Logs, status.Applied); log != nil {
		if log.Term == 0 || log.Term > status.Term {
			return durableRaftAnchor{}, ErrRaftFSMWatermark
		}
		return durableRaftAnchor{log.Index, log.Term}, nil
	}
	for _, snapshot := range observed.Snapshots {
		if snapshot.Meta.Index == status.Applied {
			if snapshot.Meta.Term == 0 || snapshot.Meta.Term > status.Term {
				return durableRaftAnchor{}, ErrRaftFSMWatermark
			}
			return durableRaftAnchor{snapshot.Meta.Index, snapshot.Meta.Term}, nil
		}
	}
	return durableRaftAnchor{}, fmt.Errorf("%w: member endpoint lacks an owned persisted log/checkpoint", ErrRaftFSMWatermark)
}

func sameMemberRaftWindow(a, b hashicorpraft.Status) bool {
	return sameDurableRaftFrontier(a, b) && a.State == b.State && a.LeaderID == b.LeaderID && a.NodeID == b.NodeID && a.ClusterID == b.ClusterID && a.Started && b.Started
}
func sameMemberSharedApplication(a, b HashiCorpApplicationCut) bool {
	a.NodeID, b.NodeID = "", ""
	a.PeerNodeID, b.PeerNodeID = "", ""
	return equalHashiCorpApplicationCuts(a, b)
}
func cloneMemberApplication(c HashiCorpApplicationCut) HashiCorpApplicationCut {
	c.DomainApplied = maps.Clone(c.DomainApplied)
	return c
}
func memberCaptureBinding(b ProductInitializationCaptureBinding) HashiCorpMemberStateCaptureBinding {
	return HashiCorpMemberStateCaptureBinding{RolloutMigrationID: b.RolloutMigrationID, AuthorityMigrationID: b.AuthorityMigrationID, TargetMigrationID: b.TargetMigrationID, TargetDigest: b.TargetDigest, AuthorityMigrationSHA256: b.AuthorityMigrationSHA256, TargetManifestSHA256: b.TargetManifestSHA256, ReceiptSHA256: b.ReceiptSHA256, RestoreSidecarSHA256: b.RestoreSidecarSHA256, ActivationHoldSHA256: b.ActivationHoldSHA256, ServingHoldSHA256: b.ServingHoldSHA256, ActivationReleaseSHA256: b.ActivationReleaseSHA256, BundleSHA256: b.BundleSHA256, SeedInventorySHA256: b.SeedInventorySHA256, SeedStateSHA256: b.SeedStateSHA256, CompletedInventorySHA256: b.CompletedInventorySHA256, CanonicalRecordsSHA256: b.CanonicalRecordsSHA256, ServingHistory: cloneFirstStartServingHistory(b.ServingHistory)}
}
