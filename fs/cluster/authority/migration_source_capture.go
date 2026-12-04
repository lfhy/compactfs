package authority

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
)

const (
	MigrationSourceCaptureVersion = uint32(1)
	SourceCaptureMaxImageBytes    = int64(32 << 20)
	SourceCaptureMaxJSONBytes     = 48 << 20
	SourceCaptureMaxRequestBytes  = 64 << 10
	SourceCaptureMaxQuiesceBytes  = 1 << 20
	// SourceCaptureMaxLiveJSONBytes bounds the portable Status subrecord.
	// It is an output/codec bound, not a native capture allocation budget.
	SourceCaptureMaxLiveJSONBytes = 64 << 10
)

// MigrationSourceCaptureRequest selects an explicit weighted-to-HashiCorp
// source observation. CreatedAt is operator-owned, canonical UTC and never
// refreshed by the producer. No server filesystem path or claimed source cut
// is accepted. MaxImageBytes limits the returned CPFSAIM1 bytes, not internal
// participant allocations: the unchanged participants retain their existing
// MaxSnapshotBytes (1 GiB) ceiling while capture runs.
type MigrationSourceCaptureRequest struct {
	Version          uint32          `json:"version"`
	AuthorityService string          `json:"authority_service"`
	SourceFenceID    string          `json:"source_fence_id"`
	Destination      MigrationEngine `json:"destination"`
	CreatedAt        string          `json:"created_at"`
	MaxImageBytes    int64           `json:"max_image_bytes"`
}

// MigrationSourceCapture records one authenticated product quiesce and one
// fresh weighted read window. It installs no fence, stops no owner and grants
// no migration or serving permission. A later fence must revalidate exactly
// Authority.Source; writes between capture and that fence invalidate the cut.
// Membership is an observation, not proof that the same configuration remains
// current later. Offline source/fence/configuration validation is still needed.
type MigrationSourceCapture struct {
	Version           uint32                           `json:"version"`
	AuthorityService  string                           `json:"authority_service"`
	SourceFenceID     string                           `json:"source_fence_id"`
	MaxImageBytes     int64                            `json:"max_image_bytes"`
	Live              Status                           `json:"live"`
	Authority         AuthorityMigrationManifest       `json:"authority"`
	Membership        WeightedSourceMembershipEvidence `json:"membership"`
	SourceImage       []byte                           `json:"source_image"`
	SourceImageSHA256 string                           `json:"source_image_sha256"`
	QuiesceEvidence   json.RawMessage                  `json:"quiesce_evidence"`
	SHA256            string                           `json:"sha256"`
}

// CaptureMigrationSource must be called with the actual product's synchronous
// quiesce adapter. The adapter must invoke the callback exactly once and keep
// its mutation barrier until that callback returns. Local quiesce is not a
// distributed fence. The callback owns one weightedView and must not reenter
// Authority through the public image/membership capture APIs.
func (a *Authority) CaptureMigrationSource(ctx context.Context, request MigrationSourceCaptureRequest, quiesce MigrationQuiesceFunc) (MigrationSourceCapture, error) {
	var zero MigrationSourceCapture
	if err := validateMigrationSourceCaptureRequest(request); err != nil {
		return zero, err
	}
	if ctx == nil {
		return zero, fmt.Errorf("%w: source capture context required", ErrMigrationMismatch)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if a == nil || quiesce == nil {
		return zero, fmt.Errorf("%w: source capture owner/quiesce unavailable", ErrNotReady)
	}
	if !a.cfg.Weighted || a.cfg.Hashicorp != nil {
		return zero, fmt.Errorf("%w: source capture requires weighted Authority", ErrMigrationMismatch)
	}
	createdAt, _ := time.Parse(time.RFC3339, request.CreatedAt)
	var result MigrationSourceCapture
	var invoked atomic.Uint32
	var completed atomic.Bool
	evidence, err := quiesce(ctx, func() error {
		if invoked.Add(1) != 1 {
			return fmt.Errorf("%w: source capture callback repeated", ErrMigrationMismatch)
		}
		err := a.weightedViewWithNativeQuiesce(ctx, func(first Status) error {
			if err := validateMigrationSourceLive(first); err != nil {
				return err
			}
			if a.migrationFencePending.Load() || a.migrationFenced() {
				return ErrMigrationFenced
			}
			manifest, err := newAuthorityMigrationManifest(migrationCutFromStatus(first, consensusEngine{ID: EngineWeightedRaft, Version: EngineVersionV1}), request.Destination, createdAt)
			if err != nil {
				return err
			}
			if err := validateMigrationSourceCaptureRecords(first, manifest); err != nil {
				return err
			}
			runtime, err := a.weightedRuntime()
			if err != nil {
				return err
			}
			raftFirst := runtime.engine.Status()
			members := append([]raft.Member(nil), runtime.engine.Members()...)
			membership := WeightedSourceMembershipEvidence{
				Format: weightedSourceMembershipEvidenceFormat, FormatVersion: weightedSourceMembershipEvidenceGroupVersion,
				MigrationID: manifest.MigrationID, SourceDigest: manifest.SourceDigest, SourceFenceID: request.SourceFenceID,
				ClusterID: first.ClusterID, RaftGroupID: runtime.groupID, NodeID: first.NodeID, ConfigHash: raftFirst.ConfigHash,
				Members: members, CreatedAt: request.CreatedAt,
			}
			if err := ValidateWeightedSourceMembershipEvidence(manifest, membership); err != nil {
				return err
			}
			// Preserve the participant API and its existing 1 GiB internal
			// ceiling. MaxImageBytes is deliberately only an output bound.
			if err := a.validateMigrationSourceWatermarks(ctx); err != nil {
				return err
			}
			sections, err := a.captureAppliedImage(ctx, first)
			if err != nil {
				return err
			}
			if sections.Image.Fence != nil || sections.Image.FenceControl != nil {
				return ErrMigrationFenced
			}
			payload, err := EncodeAuthoritySnapshotImage(sections.Image)
			if err != nil {
				return err
			}
			if int64(len(payload)) > request.MaxImageBytes {
				return fmt.Errorf("%w: captured source image exceeds requested output limit", ErrMigrationMismatch)
			}
			if err := ValidateAuthoritySnapshotImageAtMigrationCut(sections.Image, manifest); err != nil {
				return err
			}
			if err := a.validateMigrationSourceWatermarks(ctx); err != nil {
				return err
			}
			last := a.Status()
			raftLast := runtime.engine.Status()
			if !reflect.DeepEqual(first, last) || raftFirst.Term != raftLast.Term || raftFirst.ConfigHash != raftLast.ConfigHash ||
				!reflect.DeepEqual(members, runtime.engine.Members()) || runtime.groupID != membership.RaftGroupID || a.migrationFencePending.Load() || a.migrationFenced() {
				return fmt.Errorf("%w: source generation/cut/membership changed during capture", ErrNotReady)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			result = MigrationSourceCapture{Version: MigrationSourceCaptureVersion,
				AuthorityService: request.AuthorityService, SourceFenceID: request.SourceFenceID, MaxImageBytes: request.MaxImageBytes,
				Live: first, Authority: manifest, Membership: membership,
				SourceImage: payload, SourceImageSHA256: AuthoritySnapshotImageSHA256(payload),
			}
			return nil
		}, true)
		completed.Store(true)
		return err
	})
	if err != nil {
		return zero, err
	}
	if invoked.Load() != 1 || !completed.Load() || result.Version == 0 {
		return zero, fmt.Errorf("%w: source capture quiesce did not complete its callback", ErrMigrationMismatch)
	}
	if err := validateMigrationSourceQuiesceEvidence(evidence); err != nil {
		return zero, err
	}
	canonicalEvidence, err := json.Marshal(json.RawMessage(evidence))
	if err != nil {
		return zero, err
	}
	result.QuiesceEvidence = canonicalEvidence
	if err := validateMigrationSourceCapture(result, false); err != nil {
		return zero, err
	}
	result.SHA256, err = migrationSourceCaptureDigest(result)
	if err != nil {
		return zero, err
	}
	if _, err := MarshalMigrationSourceCapture(result); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return result, nil
}

// ValidateMigrationSourceCaptureAtSource binds an authenticated weighted
// source capture to the exact offline Authority manifest, durable source
// membership/fence and native migration plan that will consume it. It is a
// read-only validation boundary: it does not install or clear a fence, stop a
// writer, execute a native migration, or authorize a target. The native
// migration ID is passed separately because v1 source captures deliberately
// do not accept a client-claimed native cut.
func ValidateMigrationSourceCaptureAtSource(sourceDirectory string, capture MigrationSourceCapture, authority AuthorityMigrationManifest, nativeMigrationID string) error {
	if err := validateMigrationSourceCapture(capture, true); err != nil {
		return err
	}
	if err := authority.validate(); err != nil {
		return err
	}
	if capture.Authority != authority {
		return fmt.Errorf("%w: source capture Authority manifest differs from the expected offline manifest", ErrMigrationMismatch)
	}
	if !migrationIDPattern.MatchString(nativeMigrationID) {
		return fmt.Errorf("%w: native migration plan id is invalid", ErrMigrationMismatch)
	}
	if err := ValidateWeightedSourceMembershipEvidenceAtSource(sourceDirectory, authority, capture.Membership); err != nil {
		return fmt.Errorf("%w: validate source capture membership: %v", ErrMigrationMismatch, err)
	}
	fence, err := ReadMigrationFence(sourceDirectory, capture.SourceFenceID)
	if err != nil {
		return fmt.Errorf("%w: read source capture fence: %v", ErrMigrationMismatch, err)
	}
	if fence.AuthorityMigrationID != authority.MigrationID || fence.NativeMigrationID != nativeMigrationID ||
		fence.Destination != authority.Destination || fence.Source != authority.Source {
		return fmt.Errorf("%w: source capture fence is not bound to the expected Authority/native cut", ErrMigrationMismatch)
	}
	return nil
}

func validateMigrationSourceLive(status Status) error {
	if status.Version != Version || status.Consensus != string(EngineWeightedRaft) || status.Role != Leader || !status.Ready || !status.Active ||
		status.Pending || status.Last == 0 || status.Last != status.Committed || status.Committed != status.Applied ||
		status.Term == 0 || status.Activation == 0 || status.LeaderID != status.NodeID || status.PeerNodeID == "" || status.FenceID != "" ||
		len(status.DomainApplied) == 0 || len(status.DomainApplied) > snapshotImageMaxDomains {
		return fmt.Errorf("%w: source capture requires a nonempty active stable weighted leader", ErrNotReady)
	}
	return nil
}

// The caller already owns weightedView's Apply lock. Do not call the public
// migration watermark wrapper, which would try to acquire it recursively.
func (a *Authority) validateMigrationSourceWatermarks(ctx context.Context) error {
	a.mu.RLock()
	complete := len(a.watermarks) == len(a.domains)
	for domain := range a.domains {
		complete = complete && a.watermarks[domain] != nil
	}
	a.mu.RUnlock()
	if !complete {
		return fmt.Errorf("%w: source capture requires every native watermark reader", ErrNotReady)
	}
	return a.validateWatermarks(ctx)
}
