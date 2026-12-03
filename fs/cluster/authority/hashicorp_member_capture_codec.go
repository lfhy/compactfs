package authority

import (
	"encoding/json"
	"fmt"
	"reflect"
	"unicode/utf8"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

func validateMemberApplication(c HashiCorpApplicationCut) error {
	if c.Version != Version || c.ClusterID == "" || c.NodeID == "" || c.PeerNodeID == "" || c.Incarnation == "" || c.Epoch == 0 || c.Last != c.Committed || c.Last != c.Applied || len(c.DomainApplied) > snapshotImageMaxDomains {
		return ErrDiverged
	}
	for _, field := range []string{c.ClusterID, c.NodeID, c.PeerNodeID, c.Incarnation} {
		if !utf8.ValidString(field) {
			return ErrDiverged
		}
	}
	if c.Last == 0 {
		if c.HeadHash != "" {
			return ErrDiverged
		}
	} else if !isMigrationHeadHash(c.HeadHash) {
		return ErrDiverged
	}
	for domain, applied := range c.DomainApplied {
		if domain == "" || !utf8.ValidString(domain) || applied > c.Last {
			return ErrDiverged
		}
	}
	return nil
}

func validateHashiCorpMemberStateCaptureRequest(request HashiCorpMemberStateCaptureRequest) error {
	if request.Version != HashiCorpMemberStateCaptureVersion || request.ExpectedNodeID == "" || request.LeaderNodeID == "" || !utf8.ValidString(request.ExpectedNodeID) || !utf8.ValidString(request.LeaderNodeID) || request.LeaderTerm == 0 || !isLowerHex(request.LeaderEvidenceSHA256, 64) {
		return ErrMigrationMismatch
	}
	if err := validateProductInitializationRequest(request.Base); err != nil {
		return err
	}
	if err := validateMemberApplication(request.ExpectedApplication); err != nil {
		return err
	}
	if request.ExpectedApplication.NodeID != request.LeaderNodeID {
		return ErrEngineIdentity
	}
	// Charge a cheap raw lower bound before marshaling caller-constructed maps.
	used := uint64(len(request.Base.SourceImage))
	for _, field := range []string{request.ExpectedNodeID, request.LeaderNodeID, request.ExpectedApplication.ClusterID, request.ExpectedApplication.NodeID, request.ExpectedApplication.PeerNodeID, request.ExpectedApplication.Incarnation} {
		if uint64(len(field)) > MaxProductInitializationCaptureJSONBytes-used {
			return raftstore.ErrObservationLimit
		}
		used += uint64(len(field))
	}
	for domain := range request.ExpectedApplication.DomainApplied {
		if uint64(len(domain)) > MaxProductInitializationCaptureJSONBytes-used {
			return raftstore.ErrObservationLimit
		}
		used += uint64(len(domain))
	}
	return nil
}

func MarshalHashiCorpMemberStateCaptureRequest(request HashiCorpMemberStateCaptureRequest) ([]byte, error) {
	if err := validateHashiCorpMemberStateCaptureRequest(request); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxProductInitializationCaptureJSONBytes {
		return nil, raftstore.ErrObservationLimit
	}
	return raw, nil
}
func DecodeHashiCorpMemberStateCaptureRequest(raw []byte) (HashiCorpMemberStateCaptureRequest, error) {
	var zero HashiCorpMemberStateCaptureRequest
	if len(raw) == 0 || len(raw) > MaxProductInitializationCaptureJSONBytes {
		return zero, raftstore.ErrObservationLimit
	}
	var request HashiCorpMemberStateCaptureRequest
	if err := decodeHashiCorpObservedJSON(raw, &request); err != nil {
		return zero, err
	}
	if err := validateHashiCorpMemberStateCaptureRequest(request); err != nil {
		return zero, err
	}
	return request, nil
}

// Marshal/Decode validate bookkeeping and canonical digests. Neither helper
// authenticates the caller-supplied leader anchor or grants any permission.
func MarshalHashiCorpMemberStateCapture(out HashiCorpMemberStateCapture) ([]byte, error) {
	return marshalHashiCorpMemberCapture(out, true)
}
func marshalHashiCorpMemberCapture(out HashiCorpMemberStateCapture, checkDigest bool) ([]byte, error) {
	if err := validateHashiCorpMemberStateCapture(out); err != nil {
		return nil, err
	}
	if checkDigest {
		want := out.SHA256
		out.SHA256 = ""
		raw, err := json.Marshal(out)
		if err != nil {
			return nil, err
		}
		if !isLowerHex(want, 64) || nativeVerificationSHA(raw) != want {
			return nil, ErrSnapshotImageDigestMismatch
		}
		out.SHA256 = want
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxProductInitializationCaptureJSONBytes {
		return nil, raftstore.ErrObservationLimit
	}
	return raw, nil
}
func DecodeHashiCorpMemberStateCapture(raw []byte) (HashiCorpMemberStateCapture, error) {
	var zero HashiCorpMemberStateCapture
	if len(raw) == 0 || len(raw) > MaxProductInitializationCaptureJSONBytes {
		return zero, raftstore.ErrObservationLimit
	}
	var out HashiCorpMemberStateCapture
	if err := decodeHashiCorpObservedJSON(raw, &out); err != nil {
		return zero, err
	}
	if _, err := MarshalHashiCorpMemberStateCapture(out); err != nil {
		return zero, err
	}
	return out, nil
}

func validateHashiCorpMemberStateCapture(out HashiCorpMemberStateCapture) error {
	if err := memberCaptureRawBound(out); err != nil {
		return err
	}
	if (out.Version != HashiCorpMemberStateCaptureVersion && out.Version != HashiCorpMemberStateCaptureHistoryVersion) ||
		(out.Version == HashiCorpMemberStateCaptureHistoryVersion) != (out.Binding.ServingHistory != nil) || !out.LocalOnly || !validFirstStartAuthorityService(out.AuthorityService) || out.ExpectedNodeID == "" || out.LeaderNodeID == "" || out.LeaderTerm == 0 || out.Records <= 2*(8+firstStartServingHistoryObservationRecords(out.Binding.ServingHistory)) || out.Records > raftstore.MaxObservationRecords || out.Bytes == 0 || out.Bytes > raftstore.MaxObservationBytes {
		return ErrDiverged
	}
	for _, digest := range []string{out.SourceImageSHA256, out.LeaderEvidenceSHA256, out.StoreSHA256, out.DurableSHA256} {
		if !isLowerHex(digest, 64) {
			return ErrDiverged
		}
	}
	if err := validateMemberApplication(out.Application); err != nil {
		return err
	}
	if err := validateMemberApplication(out.ExpectedApplication); err != nil {
		return err
	}
	if out.ExpectedApplication.NodeID != out.LeaderNodeID || out.Application.NodeID != out.ExpectedNodeID || !sameMemberSharedApplication(out.Application, out.ExpectedApplication) || out.SourceLast > out.Application.Last {
		return ErrDiverged
	}
	id := out.Identity
	if id.Engine != hashicorpraft.EngineName || id.FormatVersion != hashicorpraft.FormatVersion || id.ClusterID != out.Application.ClusterID || id.NodeID != out.Application.NodeID || id.PeerNodeID != out.Application.PeerNodeID || id.Incarnation != out.Application.Incarnation || id.Epoch != out.Application.Epoch || id.GroupID == "" || id.Generation == 0 || !isLowerHex(id.ConfigurationSHA256, 64) {
		return ErrEngineIdentity
	}
	if !sameMemberRaftWindow(out.RaftBefore, out.RaftAfter) || (out.RaftBefore.State != "Leader" && out.RaftBefore.State != "Follower") || out.RaftBefore.Term != out.LeaderTerm || out.RaftBefore.LeaderID != out.LeaderNodeID || out.RaftBefore.ClusterID != out.Application.ClusterID || out.RaftBefore.NodeID != out.Application.NodeID || out.CoveredThrough != out.RaftBefore.Applied {
		return ErrDiverged
	}
	f := out.FSM
	if f.Index == 0 || f.Index > out.RaftBefore.Applied || f.Term == 0 || f.Term > out.LeaderTerm || f.Sequence != out.Application.Applied || f.HeadHash != out.Application.HeadHash || (f.Kind != "command" && f.Kind != "configuration" && f.Kind != "snapshot") || !isLowerHex(f.PayloadSHA256, 64) {
		return ErrRaftFSMWatermark
	}
	if err := validateMemberDomainProofs(out.Domains, out.Application, out.SourceLast); err != nil {
		return err
	}
	if err := validateMemberCaptureBinding(out.Binding); err != nil {
		return err
	}
	if err := validateFirstStartServingHistoryObservation(out.Binding.ServingHistory, out.ExpectedNodeID, out.AuthorityService, out.Binding.ActivationHoldSHA256, out.Binding.ServingHoldSHA256, out.Binding.SeedInventorySHA256); err != nil {
		return err
	}
	if out.Control != nil {
		c := out.Control
		if c.Format != migrationControlFormat || c.Version != migrationControlVersion || c.Engine != EngineHashiCorpRaft || c.EngineVersion != EngineVersionV1 || c.Operation != migrationFenceCommandClear || c.Index == 0 || c.Index > f.Index || c.Term == 0 || c.Term > f.Term || !migrationIDPattern.MatchString(c.MigrationID) || c.FenceSHA256 != "" {
			return ErrMigrationMismatch
		}
		command, err := encodeMigrationFenceCommand(migrationFenceCommand{Format: migrationFenceCommandFormat, Version: migrationFenceCommandVersion, Operation: migrationFenceCommandClear, MigrationID: c.MigrationID})
		if err != nil || nativeVerificationSHA(command) != c.PayloadSHA256 {
			return ErrMigrationMismatch
		}
	} else if out.ControlLogMatched {
		return ErrMigrationMismatch
	}
	if len(out.Snapshots) > raftstore.MaxObservationRecords {
		return raftstore.ErrObservationLimit
	}
	seen := make(map[string]bool, len(out.Snapshots))
	bases := 0
	var topTerm, topIndex uint64
	topID := ""
	for _, s := range out.Snapshots {
		if s.ID == "" || !utf8.ValidString(s.ID) || seen[s.ID] || s.Index == 0 || s.Index > out.CoveredThrough || s.Term == 0 || s.Term > out.LeaderTerm || s.Last > out.Application.Last || !isLowerHex(s.ImageSHA256, 64) {
			return ErrDiverged
		}
		seen[s.ID] = true
		if err := validateMemberDomainProofs(s.Domains, out.Application, s.Last); err != nil {
			return err
		}
		if s.RecoveryBase {
			bases++
			if out.BaseID != s.ID {
				return ErrDiverged
			}
		}
		if s.Term > topTerm || s.Term == topTerm && s.Index > topIndex {
			topID, topTerm, topIndex = s.ID, s.Term, s.Index
		}
	}
	if len(out.Snapshots) == 0 {
		if out.BaseID != "" || bases != 0 {
			return ErrDiverged
		}
	} else if bases != 1 || out.BaseID != topID {
		return ErrDiverged
	}
	return nil
}

func validateMemberDomainProofs(proofs []NativeDomainVerification, application HashiCorpApplicationCut, sourceLast uint64) error {
	if len(proofs) == 0 || len(proofs) > snapshotImageMaxDomains || sourceLast > application.Last {
		return ErrDiverged
	}
	seen := make(map[string]bool, len(proofs))
	for _, p := range proofs {
		if p.Domain == "" || !utf8.ValidString(p.Domain) || seen[p.Domain] || p.SourceApplied > sourceLast || p.Applied != application.DomainApplied[p.Domain] || p.Applied < p.SourceApplied || p.Entries > application.Last-sourceLast || (p.Entries == 0) != (p.Applied == p.SourceApplied) || !isLowerHex(p.SourcePayloadSHA256, 64) || !isLowerHex(p.TailSHA256, 64) {
			return fmt.Errorf("%w: member domain bookkeeping differs", ErrDiverged)
		}
		seen[p.Domain] = true
	}
	for domain := range application.DomainApplied {
		if !seen[domain] {
			return ErrDiverged
		}
	}
	return nil
}
func validateMemberCaptureBinding(b HashiCorpMemberStateCaptureBinding) error {
	if err := validateFirstStartServingHistoryObservation(b.ServingHistory, "", "", b.ActivationHoldSHA256, b.ServingHoldSHA256, b.SeedInventorySHA256); err != nil {
		return err
	}
	if !migrationIDPattern.MatchString(b.RolloutMigrationID) || !migrationIDPattern.MatchString(b.AuthorityMigrationID) || !migrationIDPattern.MatchString(b.TargetMigrationID) {
		return ErrMigrationMismatch
	}
	for _, digest := range []string{b.TargetDigest, b.AuthorityMigrationSHA256, b.TargetManifestSHA256, b.ReceiptSHA256, b.RestoreSidecarSHA256, b.ActivationHoldSHA256, b.ServingHoldSHA256, b.ActivationReleaseSHA256, b.BundleSHA256, b.SeedInventorySHA256, b.SeedStateSHA256, b.CompletedInventorySHA256, b.CanonicalRecordsSHA256} {
		if !isLowerHex(digest, 64) {
			return ErrMigrationMismatch
		}
	}
	return nil
}

// Bound public caller-constructed DTOs before JSON can allocate escaped copies.
// This is only a raw lower bound; the exact final JSON bound is checked too.
func memberCaptureRawBound(out HashiCorpMemberStateCapture) error {
	if len(out.Domains) > snapshotImageMaxDomains || len(out.Snapshots) > raftstore.MaxObservationRecords || len(out.Application.DomainApplied) > snapshotImageMaxDomains || len(out.ExpectedApplication.DomainApplied) > snapshotImageMaxDomains {
		return raftstore.ErrObservationLimit
	}
	used := uint64(0)
	records := uint64(len(out.Domains)) + uint64(len(out.Snapshots))
	if records > raftstore.MaxObservationRecords {
		return raftstore.ErrObservationLimit
	}
	charge := func(raw string) error {
		if !utf8.ValidString(raw) {
			return ErrDiverged
		}
		if uint64(len(raw)) > MaxProductInitializationCaptureJSONBytes-used {
			return raftstore.ErrObservationLimit
		}
		used += uint64(len(raw))
		return nil
	}
	fields := func(value any) error {
		v := reflect.ValueOf(value)
		for i := 0; i < v.NumField(); i++ {
			if v.Field(i).Kind() == reflect.String {
				if err := charge(v.Field(i).String()); err != nil {
					return err
				}
			}
		}
		return nil
	}
	for _, value := range []any{out, out.Binding, out.Identity, out.Application, out.ExpectedApplication, out.FSM, out.RaftBefore, out.RaftAfter} {
		if err := fields(value); err != nil {
			return err
		}
	}
	if out.Binding.ServingHistory != nil {
		if err := fields(*out.Binding.ServingHistory); err != nil {
			return err
		}
	}
	for domain := range out.Application.DomainApplied {
		if err := charge(domain); err != nil {
			return err
		}
	}
	for domain := range out.ExpectedApplication.DomainApplied {
		if err := charge(domain); err != nil {
			return err
		}
	}
	for _, domain := range out.Domains {
		if err := fields(domain); err != nil {
			return err
		}
	}
	if out.Control != nil {
		if err := fields(*out.Control); err != nil {
			return err
		}
	}
	for _, snapshot := range out.Snapshots {
		if len(snapshot.Domains) > snapshotImageMaxDomains || uint64(len(snapshot.Domains)) > raftstore.MaxObservationRecords-records {
			return raftstore.ErrObservationLimit
		}
		records += uint64(len(snapshot.Domains))
		if err := fields(snapshot); err != nil {
			return err
		}
		for _, domain := range snapshot.Domains {
			if err := fields(domain); err != nil {
				return err
			}
		}
	}
	return nil
}
