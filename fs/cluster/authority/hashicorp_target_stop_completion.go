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
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	hashicorpTargetStopCompletionFormat  = "compactfs-hashicorp-target-stop-completion"
	hashicorpTargetStopCompletionVersion = uint32(2)
	// Version 1 is the legacy completion shape without a stable-state
	// projection. It remains loadable for already published stop-only markers,
	// but the started-rollback proof adapter rejects it because version 1
	// cannot bind a prepare-time target to the observed stopped state.
	hashicorpTargetStopCompletionVersionV1 = uint32(1)
	hashicorpTargetStopCompletionPhase     = "completed"
	hashicorpTargetStopCompletionFile      = "hashicorp-target-stop-completion.json"
	maxHashicorpTargetStopCompletionBytes  = int64(16 << 10)
)

// HashiCorpTargetStopCompletion is immutable, offline evidence produced by a
// supervisor after a target process has exited. It binds the exact stop
// intent, member and supervisor identities, and records the observed process
// exit status and completion time. An optional target inventory digest binds a
// separately collected post-stop readback. Version 2 additionally binds the
// stable target-state projection that excludes volatile Raft bytes. This
// artifact never stops a process, grants serving, or establishes distributed
// agreement.
type HashiCorpTargetStopCompletion struct {
	Format                     string `json:"format"`
	FormatVersion              uint32 `json:"format_version"`
	Phase                      string `json:"phase"`
	StopIntentSHA256           string `json:"stop_intent_sha256"`
	IntentPath                 string `json:"intent_path,omitempty"`
	MemberID                   string `json:"member_id"`
	ExitStatus                 int    `json:"exit_status"`
	AcceptedAt                 string `json:"accepted_at,omitempty"`
	FinishedAt                 string `json:"finished_at"`
	TargetStateInventorySHA256 string `json:"target_state_inventory_sha256,omitempty"`
	TargetStateStableSHA256    string `json:"target_state_stable_sha256,omitempty"`
	SupervisorID               string `json:"supervisor_id"`
}

// HashiCorpTargetStopCompletionPath returns the reserved marker path under a
// materialized target member root.
func HashiCorpTargetStopCompletionPath(directory string) string {
	return filepath.Join(directory, hashicorpTargetStopCompletionFile)
}

// BuildHashiCorpTargetStopCompletion constructs one validated completion
// marker. finishedAt defaults to the current UTC time when zero. The optional
// inventory digest must be empty or a lower-case SHA-256 digest.
func BuildHashiCorpTargetStopCompletion(stopIntentSHA256, memberID string, exitStatus int, finishedAt time.Time, targetStateInventorySHA256, supervisorID string) (HashiCorpTargetStopCompletion, error) {
	if finishedAt.IsZero() {
		finishedAt = time.Now().UTC()
	}
	marker := HashiCorpTargetStopCompletion{
		Format: hashicorpTargetStopCompletionFormat, FormatVersion: hashicorpTargetStopCompletionVersionV1,
		Phase: hashicorpTargetStopCompletionPhase, StopIntentSHA256: stopIntentSHA256,
		MemberID: memberID, ExitStatus: exitStatus, FinishedAt: finishedAt.UTC().Format(time.RFC3339),
		TargetStateInventorySHA256: targetStateInventorySHA256, SupervisorID: supervisorID,
	}
	if err := validateHashiCorpTargetStopCompletion(marker); err != nil {
		return HashiCorpTargetStopCompletion{}, err
	}
	return marker, nil
}

// NewHashiCorpTargetStopCompletion is an alias for BuildHashiCorpTargetStopCompletion.
func NewHashiCorpTargetStopCompletion(stopIntentSHA256, memberID string, exitStatus int, finishedAt time.Time, targetStateInventorySHA256, supervisorID string) (HashiCorpTargetStopCompletion, error) {
	return BuildHashiCorpTargetStopCompletion(stopIntentSHA256, memberID, exitStatus, finishedAt, targetStateInventorySHA256, supervisorID)
}

// BuildHashiCorpTargetStopCompletionWithStableProjection constructs a version 2
// completion that binds both the observed full inventory digest and the stable
// target-state projection. Both digests must be canonical lower-case SHA-256
// values; the full digest remains the byte-reproduction baseline and the
// stable digest is the prepare-time binding.
func BuildHashiCorpTargetStopCompletionWithStableProjection(stopIntentSHA256, memberID string, exitStatus int, finishedAt time.Time, targetStateInventorySHA256, targetStateStableSHA256, supervisorID string) (HashiCorpTargetStopCompletion, error) {
	if finishedAt.IsZero() {
		finishedAt = time.Now().UTC()
	}
	marker := HashiCorpTargetStopCompletion{
		Format: hashicorpTargetStopCompletionFormat, FormatVersion: hashicorpTargetStopCompletionVersion,
		Phase: hashicorpTargetStopCompletionPhase, StopIntentSHA256: stopIntentSHA256,
		MemberID: memberID, ExitStatus: exitStatus, FinishedAt: finishedAt.UTC().Format(time.RFC3339),
		TargetStateInventorySHA256: targetStateInventorySHA256, TargetStateStableSHA256: targetStateStableSHA256,
		SupervisorID: supervisorID,
	}
	if err := validateHashiCorpTargetStopCompletion(marker); err != nil {
		return HashiCorpTargetStopCompletion{}, err
	}
	return marker, nil
}

// BuildHashiCorpTargetStopCompletionFromAccepted extends the legacy
// completion shape with the exact accepted request path and timestamp while
// retaining the observed process exit status and existing digest fields.
func BuildHashiCorpTargetStopCompletionFromAccepted(request HashiCorpTargetStopRequest, accepted HashiCorpTargetStopAccepted, exitStatus int, finishedAt time.Time, targetStateInventorySHA256 string) (HashiCorpTargetStopCompletion, error) {
	if err := ValidateHashiCorpTargetStopAccepted(accepted, request); err != nil {
		return HashiCorpTargetStopCompletion{}, err
	}
	marker, err := BuildHashiCorpTargetStopCompletion(request.IntentSHA256, request.MemberID, exitStatus, finishedAt, targetStateInventorySHA256, request.CallerID)
	if err != nil {
		return HashiCorpTargetStopCompletion{}, err
	}
	marker.IntentPath = request.IntentPath
	marker.AcceptedAt = accepted.AcceptedAt
	if err := validateHashiCorpTargetStopCompletion(marker); err != nil {
		return HashiCorpTargetStopCompletion{}, err
	}
	return marker, nil
}

// BuildHashiCorpTargetStopCompletionFromAcceptedWithDigests is the version 2
// form used by the started-rollback supervisor. It carries both the observed
// full inventory digest and the stable target-state projection.
func BuildHashiCorpTargetStopCompletionFromAcceptedWithDigests(request HashiCorpTargetStopRequest, accepted HashiCorpTargetStopAccepted, exitStatus int, finishedAt time.Time, digests HashiCorpTargetStateDigests) (HashiCorpTargetStopCompletion, error) {
	if err := ValidateHashiCorpTargetStopAccepted(accepted, request); err != nil {
		return HashiCorpTargetStopCompletion{}, err
	}
	marker, err := BuildHashiCorpTargetStopCompletionWithStableProjection(request.IntentSHA256, request.MemberID, exitStatus, finishedAt, digests.InventorySHA256, digests.StableSHA256, request.CallerID)
	if err != nil {
		return HashiCorpTargetStopCompletion{}, err
	}
	marker.IntentPath = request.IntentPath
	marker.AcceptedAt = accepted.AcceptedAt
	if err := validateHashiCorpTargetStopCompletion(marker); err != nil {
		return HashiCorpTargetStopCompletion{}, err
	}
	return marker, nil
}

// MarshalHashiCorpTargetStopCompletion returns canonical JSON bytes.
func MarshalHashiCorpTargetStopCompletion(marker HashiCorpTargetStopCompletion) ([]byte, error) {
	if err := validateHashiCorpTargetStopCompletion(marker); err != nil {
		return nil, err
	}
	return json.Marshal(marker)
}

// HashiCorpTargetStopCompletionSHA256 returns the digest of canonical marker bytes.
func HashiCorpTargetStopCompletionSHA256(marker HashiCorpTargetStopCompletion) (string, error) {
	raw, err := MarshalHashiCorpTargetStopCompletion(marker)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// PublishHashiCorpTargetStopCompletion publishes an immutable marker with
// no-replace semantics. Exact retries succeed after syncing the containing
// directory; different bytes return ErrMigrationFork.
func PublishHashiCorpTargetStopCompletion(directory string, marker HashiCorpTargetStopCompletion) error {
	raw, err := MarshalHashiCorpTargetStopCompletion(marker)
	if err != nil {
		return err
	}
	path, err := normalizeHashiCorpInventoryPath(HashiCorpTargetStopCompletionPath(directory))
	if err != nil {
		return err
	}
	return publishHashiCorpPreStartFile(path, raw, maxHashicorpTargetStopCompletionBytes, func(got []byte) error {
		if bytes.Equal(got, raw) {
			return nil
		}
		return ErrMigrationFork
	})
}

// LoadHashiCorpTargetStopCompletion strictly loads one canonical marker. It
// rejects unknown/duplicate fields, trailing data, noncanonical JSON and
// symlinked paths.
func LoadHashiCorpTargetStopCompletion(path string) (HashiCorpTargetStopCompletion, error) {
	var marker HashiCorpTargetStopCompletion
	normalized, err := normalizeHashiCorpInventoryPath(path)
	if err != nil {
		return marker, err
	}
	raw, err := readHashiCorpRegularFile(normalized, maxHashicorpTargetStopCompletionBytes)
	if err != nil {
		return marker, err
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return marker, fmt.Errorf("%w: target stop completion: %v", ErrMigrationMismatch, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&marker); err != nil {
		return marker, fmt.Errorf("%w: decode target stop completion: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return marker, fmt.Errorf("%w: target stop completion has trailing data", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(marker)
	if err != nil || !bytes.Equal(raw, canonical) {
		return marker, fmt.Errorf("%w: target stop completion is not canonical JSON", ErrMigrationMismatch)
	}
	if err := validateHashiCorpTargetStopCompletion(marker); err != nil {
		return marker, err
	}
	return marker, nil
}

// InspectHashiCorpTargetStopCompletion revalidates a completion marker against
// the exact stop intent, member, supervisor and optional inventory digest. No
// process or target state is inspected; callers collect that evidence
// separately.
func InspectHashiCorpTargetStopCompletion(path, stopIntentSHA256, memberID, supervisorID, inventorySHA256 string) (HashiCorpTargetStopCompletion, error) {
	marker, err := LoadHashiCorpTargetStopCompletion(path)
	if err != nil {
		return HashiCorpTargetStopCompletion{}, err
	}
	if !isLowerHex(stopIntentSHA256, sha256.Size*2) || marker.StopIntentSHA256 != stopIntentSHA256 || marker.MemberID != memberID {
		return HashiCorpTargetStopCompletion{}, fmt.Errorf("%w: target stop completion binding differs", ErrMigrationMismatch)
	}
	if marker.SupervisorID != supervisorID {
		return HashiCorpTargetStopCompletion{}, fmt.Errorf("%w: target stop completion supervisor differs", ErrMigrationMismatch)
	}
	if marker.TargetStateInventorySHA256 != inventorySHA256 {
		return HashiCorpTargetStopCompletion{}, fmt.Errorf("%w: target stop completion inventory differs", ErrMigrationMismatch)
	}
	return marker, nil
}

func validateHashiCorpTargetStopCompletion(marker HashiCorpTargetStopCompletion) error {
	if marker.Format != hashicorpTargetStopCompletionFormat ||
		(marker.FormatVersion != hashicorpTargetStopCompletionVersionV1 && marker.FormatVersion != hashicorpTargetStopCompletionVersion) ||
		marker.Phase != hashicorpTargetStopCompletionPhase {
		return fmt.Errorf("%w: unsupported HashiCorp target stop completion", ErrMigrationMismatch)
	}
	if marker.FormatVersion == hashicorpTargetStopCompletionVersion {
		if !isLowerHex(marker.TargetStateStableSHA256, sha256.Size*2) {
			return fmt.Errorf("%w: missing or invalid target state stable digest in completion v2", ErrMigrationMismatch)
		}
	} else if marker.TargetStateStableSHA256 != "" {
		return fmt.Errorf("%w: legacy target stop completion v1 cannot carry a stable digest", ErrMigrationMismatch)
	}
	if !isLowerHex(marker.StopIntentSHA256, sha256.Size*2) {
		return fmt.Errorf("%w: invalid target stop intent digest in completion", ErrMigrationMismatch)
	}
	if marker.MemberID == "" || marker.SupervisorID == "" {
		return fmt.Errorf("%w: incomplete target stop completion identity", ErrMigrationMismatch)
	}
	for label, value := range map[string]string{"member": marker.MemberID, "supervisor": marker.SupervisorID} {
		if strings.TrimSpace(value) != value {
			return fmt.Errorf("%w: target stop completion %s identity is padded", ErrMigrationMismatch, label)
		}
		if !isValidHashiCorpStopCompletionIdentity(value) {
			return fmt.Errorf("%w: invalid target stop completion %s identity", ErrMigrationMismatch, label)
		}
	}
	// os.ProcessState.ExitCode returns -1 when the process terminated by a
	// signal; retain that observation as a valid completion status.
	if marker.ExitStatus < -1 || marker.ExitStatus > 255 {
		return fmt.Errorf("%w: invalid target stop completion exit status", ErrMigrationMismatch)
	}
	finished, err := time.Parse(time.RFC3339, marker.FinishedAt)
	if err != nil || finished.UTC().Format(time.RFC3339) != marker.FinishedAt {
		return fmt.Errorf("%w: invalid target stop completion timestamp", ErrMigrationMismatch)
	}
	if marker.TargetStateInventorySHA256 != "" && !isLowerHex(marker.TargetStateInventorySHA256, sha256.Size*2) {
		return fmt.Errorf("%w: invalid target state inventory digest in completion", ErrMigrationMismatch)
	}
	if marker.IntentPath != "" {
		if normalized, err := normalizeHashiCorpTargetStopPath(marker.IntentPath); err != nil || normalized != marker.IntentPath {
			return fmt.Errorf("%w: invalid target stop completion intent path", ErrMigrationMismatch)
		}
	}
	if marker.AcceptedAt != "" {
		accepted, err := time.Parse(time.RFC3339, marker.AcceptedAt)
		if err != nil || accepted.UTC().Format(time.RFC3339) != marker.AcceptedAt {
			return fmt.Errorf("%w: invalid target stop completion accepted timestamp", ErrMigrationMismatch)
		}
	}
	return nil
}

func isValidHashiCorpStopCompletionIdentity(value string) bool {
	if !utf8.ValidString(value) {
		return false
	}
	for _, r := range value {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}
