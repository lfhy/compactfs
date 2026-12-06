package authority

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
)

const (
	hashicorpTargetStopAcceptedMarkerFormat   = "compactfs-hashicorp-target-stop-accepted-marker"
	hashicorpTargetStopAcceptedMarkerVersion  = uint32(1)
	hashicorpTargetStopAcceptedMarkerPhase    = "accepted"
	hashicorpTargetStopAcceptedMarkerFile     = "hashicorp-target-stop-accepted.json"
	maxHashicorpTargetStopAcceptedMarkerBytes = int64(16 << 10)
)

// HashiCorpTargetStopAcceptedMarker is the target-owned durable identity for
// one accepted stop request. It records only acceptance: it does not prove
// that the target stopped, drained, produced inventory, or reached End.
type HashiCorpTargetStopAcceptedMarker struct {
	Format        string `json:"format"`
	FormatVersion uint32 `json:"format_version"`
	Phase         string `json:"phase"`
	IntentPath    string `json:"intent_path"`
	IntentSHA256  string `json:"intent_sha256"`
	MemberID      string `json:"member_id"`
	CallerID      string `json:"caller_id"`
	AcceptedAt    string `json:"accepted_at"`
}

// HashiCorpTargetStopAcceptedMarkerPath returns the reserved marker under a
// materialized target member root.
func HashiCorpTargetStopAcceptedMarkerPath(directory string) string {
	return filepath.Join(directory, hashicorpTargetStopAcceptedMarkerFile)
}

// BuildHashiCorpTargetStopAcceptedMarker converts a validated wire acceptance
// into the target-owned durable marker shape.
func BuildHashiCorpTargetStopAcceptedMarker(accepted HashiCorpTargetStopAccepted) (HashiCorpTargetStopAcceptedMarker, error) {
	request := HashiCorpTargetStopRequest{
		IntentPath: accepted.IntentPath, IntentSHA256: accepted.IntentSHA256,
		MemberID: accepted.MemberID, CallerID: accepted.CallerID,
	}
	if err := ValidateHashiCorpTargetStopAccepted(accepted, request); err != nil {
		return HashiCorpTargetStopAcceptedMarker{}, err
	}
	marker := HashiCorpTargetStopAcceptedMarker{
		Format: hashicorpTargetStopAcceptedMarkerFormat, FormatVersion: hashicorpTargetStopAcceptedMarkerVersion,
		Phase: hashicorpTargetStopAcceptedMarkerPhase, IntentPath: accepted.IntentPath,
		IntentSHA256: accepted.IntentSHA256, MemberID: accepted.MemberID,
		CallerID: accepted.CallerID, AcceptedAt: accepted.AcceptedAt,
	}
	if err := validateHashiCorpTargetStopAcceptedMarker(marker); err != nil {
		return HashiCorpTargetStopAcceptedMarker{}, err
	}
	return marker, nil
}

// NewHashiCorpTargetStopAcceptedMarker is an alias for
// BuildHashiCorpTargetStopAcceptedMarker.
func NewHashiCorpTargetStopAcceptedMarker(accepted HashiCorpTargetStopAccepted) (HashiCorpTargetStopAcceptedMarker, error) {
	return BuildHashiCorpTargetStopAcceptedMarker(accepted)
}

// Accepted converts a durable marker back to the legacy wire acknowledgement.
func (marker HashiCorpTargetStopAcceptedMarker) Accepted() HashiCorpTargetStopAccepted {
	return HashiCorpTargetStopAccepted{
		Format: hashicorpTargetStopAcceptedFormat, FormatVersion: hashicorpTargetStopAcceptedVersion,
		Phase: hashicorpTargetStopAcceptedPhase, IntentPath: marker.IntentPath,
		IntentSHA256: marker.IntentSHA256, MemberID: marker.MemberID,
		CallerID: marker.CallerID, AcceptedAt: marker.AcceptedAt,
	}
}

// MarshalHashiCorpTargetStopAcceptedMarker returns canonical JSON bytes.
func MarshalHashiCorpTargetStopAcceptedMarker(marker HashiCorpTargetStopAcceptedMarker) ([]byte, error) {
	if err := validateHashiCorpTargetStopAcceptedMarker(marker); err != nil {
		return nil, err
	}
	return json.Marshal(marker)
}

// HashiCorpTargetStopAcceptedMarkerSHA256 returns the digest of canonical
// marker bytes. The digest identifies the accepted identity, not target exit.
func HashiCorpTargetStopAcceptedMarkerSHA256(marker HashiCorpTargetStopAcceptedMarker) (string, error) {
	raw, err := MarshalHashiCorpTargetStopAcceptedMarker(marker)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// PublishHashiCorpTargetStopAcceptedMarker publishes an immutable marker with
// no-replace semantics. Exact retries succeed after syncing the parent;
// different canonical bytes return ErrMigrationFork.
func PublishHashiCorpTargetStopAcceptedMarker(directory string, marker HashiCorpTargetStopAcceptedMarker) error {
	raw, err := MarshalHashiCorpTargetStopAcceptedMarker(marker)
	if err != nil {
		return err
	}
	normalizedDirectory, err := normalizeHashiCorpInventoryPath(directory)
	if err != nil {
		return err
	}
	expectedIntentPath, err := normalizeHashiCorpInventoryPath(HashiCorpTargetStopIntentPath(normalizedDirectory))
	if err != nil {
		return err
	}
	if marker.IntentPath != expectedIntentPath {
		return fmt.Errorf("%w: accepted marker intent path is not bound to target directory", ErrMigrationMismatch)
	}
	path, err := normalizeHashiCorpInventoryPath(HashiCorpTargetStopAcceptedMarkerPath(normalizedDirectory))
	if err != nil {
		return err
	}
	return publishHashiCorpPreStartFile(path, raw, maxHashicorpTargetStopAcceptedMarkerBytes, func(got []byte) error {
		if bytes.Equal(got, raw) {
			return nil
		}
		return ErrMigrationFork
	})
}

// LoadHashiCorpTargetStopAcceptedMarker strictly loads one canonical marker.
// Unknown/duplicate fields, trailing data, noncanonical JSON and symlinked
// paths are rejected.
func LoadHashiCorpTargetStopAcceptedMarker(path string) (HashiCorpTargetStopAcceptedMarker, error) {
	var marker HashiCorpTargetStopAcceptedMarker
	normalized, err := normalizeHashiCorpInventoryPath(path)
	if err != nil {
		return marker, err
	}
	raw, err := readHashiCorpRegularFile(normalized, maxHashicorpTargetStopAcceptedMarkerBytes)
	if err != nil {
		return marker, err
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return marker, fmt.Errorf("%w: target stop accepted marker: %v", ErrMigrationMismatch, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&marker); err != nil {
		return marker, fmt.Errorf("%w: decode target stop accepted marker: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return marker, fmt.Errorf("%w: target stop accepted marker has trailing data", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(marker)
	if err != nil || !bytes.Equal(raw, canonical) {
		return marker, fmt.Errorf("%w: target stop accepted marker is not canonical JSON", ErrMigrationMismatch)
	}
	if err := validateHashiCorpTargetStopAcceptedMarker(marker); err != nil {
		return marker, err
	}
	return marker, nil
}

func validateHashiCorpTargetStopAcceptedMarker(marker HashiCorpTargetStopAcceptedMarker) error {
	if marker.Format != hashicorpTargetStopAcceptedMarkerFormat || marker.FormatVersion != hashicorpTargetStopAcceptedMarkerVersion || marker.Phase != hashicorpTargetStopAcceptedMarkerPhase {
		return fmt.Errorf("%w: unsupported HashiCorp target stop accepted marker", ErrMigrationMismatch)
	}
	request := HashiCorpTargetStopRequest{
		IntentPath: marker.IntentPath, IntentSHA256: marker.IntentSHA256,
		MemberID: marker.MemberID, CallerID: marker.CallerID,
	}
	accepted := marker.Accepted()
	if err := ValidateHashiCorpTargetStopAccepted(accepted, request); err != nil {
		return err
	}
	return nil
}
