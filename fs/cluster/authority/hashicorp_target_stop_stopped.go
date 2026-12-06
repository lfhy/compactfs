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
	"time"
)

const (
	hashicorpTargetStopStoppedMarkerFormat   = "compactfs-hashicorp-target-stop-stopped-marker"
	hashicorpTargetStopStoppedMarkerVersion  = uint32(1)
	hashicorpTargetStopStoppedMarkerPhase    = "stopped"
	hashicorpTargetStopStoppedMarkerFile     = "hashicorp-target-stop-stopped.json"
	maxHashicorpTargetStopStoppedMarkerBytes = int64(16 << 10)
)

// HashiCorpTargetStopStoppedMarker is published by the target process after
// its Run callback has returned. It proves only that this target-owned runner
// returned after the exact accepted request; it does not prove inventory,
// Authority End, serving state, cross-host behavior, or power-loss durability.
type HashiCorpTargetStopStoppedMarker struct {
	Format               string `json:"format"`
	FormatVersion        uint32 `json:"format_version"`
	Phase                string `json:"phase"`
	AcceptedMarkerSHA256 string `json:"accepted_marker_sha256"`
	IntentPath           string `json:"intent_path"`
	IntentSHA256         string `json:"intent_sha256"`
	MemberID             string `json:"member_id"`
	CallerID             string `json:"caller_id"`
	AcceptedAt           string `json:"accepted_at"`
	StoppedAt            string `json:"stopped_at"`
	RunStatus            string `json:"run_status"`
	ExitStatus           int    `json:"exit_status"`
	RunError             string `json:"run_error,omitempty"`
}

// HashiCorpTargetStopStoppedMarkerPath returns the reserved marker path under
// a materialized target member root.
func HashiCorpTargetStopStoppedMarkerPath(directory string) string {
	return filepath.Join(directory, hashicorpTargetStopStoppedMarkerFile)
}

// BuildHashiCorpTargetStopStoppedMarker binds a stopped observation to one
// accepted marker. stoppedAt must be the target owner's post-Run observation.
func BuildHashiCorpTargetStopStoppedMarker(accepted HashiCorpTargetStopAcceptedMarker, stoppedAt time.Time, runErr error) (HashiCorpTargetStopStoppedMarker, error) {
	if err := validateHashiCorpTargetStopAcceptedMarker(accepted); err != nil {
		return HashiCorpTargetStopStoppedMarker{}, err
	}
	acceptedSHA, err := HashiCorpTargetStopAcceptedMarkerSHA256(accepted)
	if err != nil {
		return HashiCorpTargetStopStoppedMarker{}, err
	}
	if stoppedAt.IsZero() {
		return HashiCorpTargetStopStoppedMarker{}, fmt.Errorf("%w: stopped marker time is zero", ErrMigrationMismatch)
	}
	if runErr != nil {
		return HashiCorpTargetStopStoppedMarker{}, fmt.Errorf("%w: stopped marker requires a clean target Run return: %v", ErrMigrationMismatch, runErr)
	}
	marker := HashiCorpTargetStopStoppedMarker{
		Format: hashicorpTargetStopStoppedMarkerFormat, FormatVersion: hashicorpTargetStopStoppedMarkerVersion,
		Phase: hashicorpTargetStopStoppedMarkerPhase, AcceptedMarkerSHA256: acceptedSHA,
		IntentPath: accepted.IntentPath, IntentSHA256: accepted.IntentSHA256,
		MemberID: accepted.MemberID, CallerID: accepted.CallerID, AcceptedAt: accepted.AcceptedAt,
		StoppedAt: stoppedAt.UTC().Format(time.RFC3339Nano), RunStatus: "returned", ExitStatus: 0,
	}
	if err := validateHashiCorpTargetStopStoppedMarker(marker); err != nil {
		return HashiCorpTargetStopStoppedMarker{}, err
	}
	return marker, nil
}

// BuildHashiCorpTargetStopStoppedMarkerForRequest loads the target-owned
// accepted marker and binds it to the authenticated request before building a
// stopped marker. It is the target lifecycle boundary used by the process
// wrapper.
func BuildHashiCorpTargetStopStoppedMarkerForRequest(directory string, request HashiCorpTargetStopRequest, stoppedAt time.Time, runErr error) (HashiCorpTargetStopStoppedMarker, error) {
	if err := ValidateHashiCorpTargetStopRequest(request); err != nil {
		return HashiCorpTargetStopStoppedMarker{}, err
	}
	normalizedDirectory, err := normalizeHashiCorpInventoryPath(directory)
	if err != nil {
		return HashiCorpTargetStopStoppedMarker{}, err
	}
	intentPath, err := normalizeHashiCorpInventoryPath(HashiCorpTargetStopIntentPath(normalizedDirectory))
	if err != nil {
		return HashiCorpTargetStopStoppedMarker{}, err
	}
	if request.IntentPath != intentPath {
		return HashiCorpTargetStopStoppedMarker{}, fmt.Errorf("%w: stopped request intent path is not bound to target directory", ErrMigrationMismatch)
	}
	accepted, err := LoadHashiCorpTargetStopAcceptedMarker(HashiCorpTargetStopAcceptedMarkerPath(normalizedDirectory))
	if err != nil {
		return HashiCorpTargetStopStoppedMarker{}, err
	}
	if err := ValidateHashiCorpTargetStopAccepted(accepted.Accepted(), request); err != nil {
		return HashiCorpTargetStopStoppedMarker{}, err
	}
	return BuildHashiCorpTargetStopStoppedMarker(accepted, stoppedAt, runErr)
}

// PublishHashiCorpTargetStopStoppedMarker publishes the immutable stopped
// observation after the target owner returns from Run. It verifies the
// existing accepted marker and uses no-replace plus parent fsync semantics.
func PublishHashiCorpTargetStopStoppedMarker(directory string, request HashiCorpTargetStopRequest, stoppedAt time.Time, runErr error) error {
	marker, err := BuildHashiCorpTargetStopStoppedMarkerForRequest(directory, request, stoppedAt, runErr)
	if err != nil {
		return err
	}
	raw, err := MarshalHashiCorpTargetStopStoppedMarker(marker)
	if err != nil {
		return err
	}
	normalizedDirectory, err := normalizeHashiCorpInventoryPath(directory)
	if err != nil {
		return err
	}
	path, err := normalizeHashiCorpInventoryPath(HashiCorpTargetStopStoppedMarkerPath(normalizedDirectory))
	if err != nil {
		return err
	}
	return publishHashiCorpPreStartFile(path, raw, maxHashicorpTargetStopStoppedMarkerBytes, func(got []byte) error {
		if bytes.Equal(got, raw) {
			return nil
		}
		return ErrMigrationFork
	})
}

// HashiCorpTargetStopStoppedMarkerSHA256 returns the digest of canonical
// stopped-marker bytes.
func HashiCorpTargetStopStoppedMarkerSHA256(marker HashiCorpTargetStopStoppedMarker) (string, error) {
	raw, err := MarshalHashiCorpTargetStopStoppedMarker(marker)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// MarshalHashiCorpTargetStopStoppedMarker returns canonical JSON bytes.
func MarshalHashiCorpTargetStopStoppedMarker(marker HashiCorpTargetStopStoppedMarker) ([]byte, error) {
	if err := validateHashiCorpTargetStopStoppedMarker(marker); err != nil {
		return nil, err
	}
	return json.Marshal(marker)
}

// LoadHashiCorpTargetStopStoppedMarker strictly loads one canonical marker.
func LoadHashiCorpTargetStopStoppedMarker(path string) (HashiCorpTargetStopStoppedMarker, error) {
	var marker HashiCorpTargetStopStoppedMarker
	normalized, err := normalizeHashiCorpInventoryPath(path)
	if err != nil {
		return marker, err
	}
	raw, err := readHashiCorpRegularFile(normalized, maxHashicorpTargetStopStoppedMarkerBytes)
	if err != nil {
		return marker, err
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return marker, fmt.Errorf("%w: target stop stopped marker: %v", ErrMigrationMismatch, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&marker); err != nil {
		return marker, fmt.Errorf("%w: decode target stop stopped marker: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return marker, fmt.Errorf("%w: target stop stopped marker has trailing data", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(marker)
	if err != nil || !bytes.Equal(raw, canonical) {
		return marker, fmt.Errorf("%w: target stop stopped marker is not canonical JSON", ErrMigrationMismatch)
	}
	if err := validateHashiCorpTargetStopStoppedMarker(marker); err != nil {
		return marker, err
	}
	return marker, nil
}

func validateHashiCorpTargetStopStoppedMarker(marker HashiCorpTargetStopStoppedMarker) error {
	if marker.Format != hashicorpTargetStopStoppedMarkerFormat || marker.FormatVersion != hashicorpTargetStopStoppedMarkerVersion || marker.Phase != hashicorpTargetStopStoppedMarkerPhase {
		return fmt.Errorf("%w: unsupported HashiCorp target stop stopped marker", ErrMigrationMismatch)
	}
	if len(marker.AcceptedMarkerSHA256) != sha256.Size*2 || !isLowerHex(marker.AcceptedMarkerSHA256, sha256.Size*2) {
		return fmt.Errorf("%w: invalid accepted marker digest", ErrMigrationMismatch)
	}
	if marker.RunStatus != "returned" {
		return fmt.Errorf("%w: invalid stopped marker run status", ErrMigrationMismatch)
	}
	if marker.ExitStatus != 0 {
		return fmt.Errorf("%w: stopped marker has nonzero exit status", ErrMigrationMismatch)
	}
	if marker.RunError != "" {
		return fmt.Errorf("%w: successful stopped marker has run error", ErrMigrationMismatch)
	}
	if _, err := time.Parse(time.RFC3339, marker.AcceptedAt); err != nil {
		return fmt.Errorf("%w: invalid accepted marker time", ErrMigrationMismatch)
	}
	if _, err := time.Parse(time.RFC3339Nano, marker.StoppedAt); err != nil {
		return fmt.Errorf("%w: invalid stopped marker time", ErrMigrationMismatch)
	}
	accepted := HashiCorpTargetStopAccepted{
		Format: hashicorpTargetStopAcceptedFormat, FormatVersion: hashicorpTargetStopAcceptedVersion,
		Phase: hashicorpTargetStopAcceptedPhase, IntentPath: marker.IntentPath,
		IntentSHA256: marker.IntentSHA256, MemberID: marker.MemberID,
		CallerID: marker.CallerID, AcceptedAt: marker.AcceptedAt,
	}
	request := HashiCorpTargetStopRequest{IntentPath: marker.IntentPath, IntentSHA256: marker.IntentSHA256, MemberID: marker.MemberID, CallerID: marker.CallerID}
	return ValidateHashiCorpTargetStopAccepted(accepted, request)
}
