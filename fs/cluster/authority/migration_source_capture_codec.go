package authority

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"time"
)

func validateMigrationSourceCaptureRequest(request MigrationSourceCaptureRequest) error {
	if request.Version != MigrationSourceCaptureVersion || !validFirstStartAuthorityService(request.AuthorityService) ||
		!migrationIDPattern.MatchString(request.SourceFenceID) || request.Destination != (MigrationEngine{Engine: EngineHashiCorpRaft, Version: EngineVersionV1}) ||
		request.MaxImageBytes < 1 || request.MaxImageBytes > SourceCaptureMaxImageBytes {
		return fmt.Errorf("%w: invalid source capture request identity/version/output limit", ErrMigrationMismatch)
	}
	created, err := time.Parse(time.RFC3339, request.CreatedAt)
	if err != nil || created.UTC().Format(time.RFC3339) != request.CreatedAt {
		return fmt.Errorf("%w: source capture requires fixed canonical UTC created_at", ErrMigrationMismatch)
	}
	return nil
}

// MarshalMigrationSourceCaptureRequest emits the exact bounded v1 request.
func MarshalMigrationSourceCaptureRequest(request MigrationSourceCaptureRequest) ([]byte, error) {
	if err := validateMigrationSourceCaptureRequest(request); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	if len(raw) > SourceCaptureMaxRequestBytes {
		return nil, fmt.Errorf("%w: source capture request exceeds limit", ErrMigrationMismatch)
	}
	return raw, nil
}

// DecodeMigrationSourceCaptureRequest rejects noncanonical, duplicate, unknown
// and trailing JSON before invoking a product owner or Authority barrier.
func DecodeMigrationSourceCaptureRequest(raw []byte) (MigrationSourceCaptureRequest, error) {
	var zero MigrationSourceCaptureRequest
	if len(raw) == 0 || len(raw) > SourceCaptureMaxRequestBytes {
		return zero, fmt.Errorf("%w: source capture request exceeds limit", ErrMigrationMismatch)
	}
	var request MigrationSourceCaptureRequest
	if err := decodeHashiCorpObservedJSON(raw, &request); err != nil {
		return zero, err
	}
	if err := validateMigrationSourceCaptureRequest(request); err != nil {
		return zero, err
	}
	return request, nil
}

func validateMigrationSourceQuiesceEvidence(raw json.RawMessage) error {
	if len(raw) == 0 || len(raw) > SourceCaptureMaxQuiesceBytes || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) || !json.Valid(raw) {
		return fmt.Errorf("%w: source quiesce evidence must be nonempty bounded valid JSON", ErrMigrationMismatch)
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return fmt.Errorf("%w: malformed source quiesce evidence: %v", ErrMigrationMismatch, err)
	}
	return nil
}

// validateMigrationSourceCaptureRecords keeps portable subrecords consumable
// by their smaller bounded offline readers. Capture calls it before native
// participant allocation; the codec applies the same output limits.
func validateMigrationSourceCaptureRecords(live Status, manifest AuthorityMigrationManifest) error {
	manifestRaw, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	if int64(len(manifestRaw)) > maxMigrationManifestBytes {
		return fmt.Errorf("%w: source authority manifest exceeds limit", ErrMigrationMismatch)
	}
	liveRaw, err := json.Marshal(live)
	if err != nil {
		return err
	}
	if len(liveRaw) > SourceCaptureMaxLiveJSONBytes {
		return fmt.Errorf("%w: source live status exceeds limit", ErrMigrationMismatch)
	}
	return nil
}

func validateMigrationSourceCapture(capture MigrationSourceCapture, digest bool) error {
	if err := validateMigrationSourceCaptureRecords(capture.Live, capture.Authority); err != nil {
		return err
	}
	request := MigrationSourceCaptureRequest{Version: capture.Version, AuthorityService: capture.AuthorityService,
		SourceFenceID: capture.SourceFenceID, Destination: capture.Authority.Destination,
		CreatedAt: capture.Authority.CreatedAt, MaxImageBytes: capture.MaxImageBytes}
	if err := validateMigrationSourceCaptureRequest(request); err != nil {
		return err
	}
	if err := validateMigrationSourceLive(capture.Live); err != nil {
		return err
	}
	if err := capture.Authority.validate(); err != nil {
		return err
	}
	if capture.Authority.Source.Engine != EngineWeightedRaft || capture.Authority.Source.EngineVersion != EngineVersionV1 ||
		capture.Authority.Source != migrationCutFromStatus(capture.Live, consensusEngine{ID: EngineWeightedRaft, Version: EngineVersionV1}) {
		return fmt.Errorf("%w: source capture live/manifest cut differs", ErrMigrationMismatch)
	}
	if err := ValidateWeightedSourceMembershipEvidence(capture.Authority, capture.Membership); err != nil {
		return err
	}
	if capture.Membership.FormatVersion != weightedSourceMembershipEvidenceGroupVersion || capture.Membership.SourceFenceID != capture.SourceFenceID || capture.Membership.CreatedAt != request.CreatedAt {
		return fmt.Errorf("%w: source capture membership fence/time differs", ErrMigrationMismatch)
	}
	membershipRaw, err := json.Marshal(capture.Membership)
	if err != nil {
		return err
	}
	if int64(len(membershipRaw)) > maxWeightedSourceMembershipEvidenceBytes {
		return fmt.Errorf("%w: source membership exceeds limit", ErrMigrationMismatch)
	}
	if len(capture.SourceImage) == 0 || int64(len(capture.SourceImage)) > capture.MaxImageBytes ||
		!isLowerHex(capture.SourceImageSHA256, 64) || AuthoritySnapshotImageSHA256(capture.SourceImage) != capture.SourceImageSHA256 {
		return fmt.Errorf("%w: source capture image exceeds limit or digest differs", ErrMigrationMismatch)
	}
	image, err := DecodeAuthoritySnapshotImage(capture.SourceImage)
	if err != nil {
		return err
	}
	if image.Fence != nil || image.FenceControl != nil {
		return fmt.Errorf("%w: source capture image already contains migration control", ErrMigrationMismatch)
	}
	if err := ValidateAuthoritySnapshotImageAtMigrationCut(image, capture.Authority); err != nil {
		return err
	}
	if image.AuthorityVersion != capture.Live.Version || !maps.Equal(image.DomainApplied, capture.Live.DomainApplied) {
		return fmt.Errorf("%w: source capture native/live domain watermarks differ", ErrMigrationMismatch)
	}
	if err := validateMigrationSourceQuiesceEvidence(capture.QuiesceEvidence); err != nil {
		return err
	}
	if digest {
		if !isLowerHex(capture.SHA256, 64) {
			return fmt.Errorf("%w: source capture digest is invalid", ErrMigrationMismatch)
		}
		want, err := migrationSourceCaptureDigest(capture)
		if err != nil {
			return err
		}
		if want != capture.SHA256 {
			return fmt.Errorf("%w: source capture digest differs", ErrMigrationMismatch)
		}
	}
	return nil
}

func migrationSourceCaptureDigest(capture MigrationSourceCapture) (string, error) {
	capture.SHA256 = ""
	raw, err := json.Marshal(capture)
	if err != nil {
		return "", err
	}
	if len(raw) > SourceCaptureMaxJSONBytes {
		return "", fmt.Errorf("%w: source capture JSON exceeds limit", ErrMigrationMismatch)
	}
	return AuthoritySnapshotImageSHA256(raw), nil
}

// MarshalMigrationSourceCapture validates the complete portable record. This
// is offline integrity checking; it cannot authenticate externally supplied
// evidence, install the later fence, stop owners or authorize target serving.
func MarshalMigrationSourceCapture(capture MigrationSourceCapture) ([]byte, error) {
	if err := validateMigrationSourceCapture(capture, true); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(capture)
	if err != nil {
		return nil, err
	}
	if len(raw) > SourceCaptureMaxJSONBytes {
		return nil, fmt.Errorf("%w: source capture JSON exceeds limit", ErrMigrationMismatch)
	}
	return raw, nil
}

// LoadMigrationSourceCapture reads one operator-published capture artifact
// through the bounded, descriptor-bound regular-file reader. It rejects
// symlinked paths, duplicate keys, trailing data and noncanonical JSON before
// validating the linked image, manifest, membership and digest fields.
func LoadMigrationSourceCapture(path string) (MigrationSourceCapture, error) {
	var zero MigrationSourceCapture
	normalized, err := normalizeHashiCorpInventoryPath(path)
	if err != nil {
		return zero, err
	}
	raw, err := readHashiCorpRegularFile(normalized, SourceCaptureMaxJSONBytes)
	if err != nil {
		return zero, fmt.Errorf("%w: read migration source capture: %v", ErrMigrationMismatch, err)
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return zero, fmt.Errorf("%w: migration source capture: %v", ErrMigrationMismatch, err)
	}
	return DecodeMigrationSourceCapture(raw)
}

// DecodeMigrationSourceCapture applies the total JSON bound before decoding,
// then validates all linked image/manifest/membership/status fields and SHA.
func DecodeMigrationSourceCapture(raw []byte) (MigrationSourceCapture, error) {
	var zero MigrationSourceCapture
	if len(raw) == 0 || len(raw) > SourceCaptureMaxJSONBytes {
		return zero, fmt.Errorf("%w: source capture JSON exceeds limit", ErrMigrationMismatch)
	}
	var capture MigrationSourceCapture
	if err := decodeHashiCorpObservedJSON(raw, &capture); err != nil {
		return zero, err
	}
	if err := validateMigrationSourceCapture(capture, true); err != nil {
		return zero, err
	}
	return capture, nil
}
