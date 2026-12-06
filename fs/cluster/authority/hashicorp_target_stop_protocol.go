package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode"

	"github.com/lfhy/compactfs/fs/cluster"
)

const MethodHashiCorpTargetStop = "authority.hashicorp.target.stop"

const (
	hashicorpTargetStopAcceptedFormat  = "compactfs-hashicorp-target-stop-accepted"
	hashicorpTargetStopAcceptedVersion = uint32(1)
	hashicorpTargetStopAcceptedPhase   = "accepted"
)

// HashiCorpTargetStopRequest asks a target member to accept a previously
// persisted stop intent. The path and digest identify the exact immutable
// marker the target must inspect; CallerID is checked against the
// authenticated RPC principal. Acceptance does not mean the process stopped.
type HashiCorpTargetStopRequest struct {
	IntentPath   string `json:"intent_path"`
	IntentSHA256 string `json:"intent_sha256"`
	MemberID     string `json:"member_id"`
	CallerID     string `json:"caller_id"`
}

// HashiCorpTargetStopAccepted is the target's authenticated acknowledgement
// that it found and validated the exact durable intent. It intentionally has
// no stopped, drained, exit or inventory fields; the supervisor must perform
// those observations out of band after this response.
type HashiCorpTargetStopAccepted struct {
	Format        string `json:"format"`
	FormatVersion uint32 `json:"format_version"`
	Phase         string `json:"phase"`
	IntentPath    string `json:"intent_path"`
	IntentSHA256  string `json:"intent_sha256"`
	MemberID      string `json:"member_id"`
	CallerID      string `json:"caller_id"`
	AcceptedAt    string `json:"accepted_at"`
}

// NewHashiCorpTargetStopRequest builds a canonical request from one marker.
func NewHashiCorpTargetStopRequest(intentPath, intentSHA256, memberID, callerID string) (HashiCorpTargetStopRequest, error) {
	request := HashiCorpTargetStopRequest{IntentPath: intentPath, IntentSHA256: intentSHA256, MemberID: memberID, CallerID: callerID}
	if err := ValidateHashiCorpTargetStopRequest(request); err != nil {
		return HashiCorpTargetStopRequest{}, err
	}
	return request, nil
}

func ValidateHashiCorpTargetStopRequest(request HashiCorpTargetStopRequest) error {
	path, err := normalizeHashiCorpTargetStopPath(request.IntentPath)
	if err != nil {
		return err
	}
	if path != request.IntentPath {
		return fmt.Errorf("%w: target stop intent path is not canonical", ErrMigrationMismatch)
	}
	if !isLowerHex(request.IntentSHA256, 64) {
		return fmt.Errorf("%w: invalid target stop intent digest", ErrMigrationMismatch)
	}
	if err := validateHashiCorpStopIdentity(request.MemberID, "member"); err != nil {
		return err
	}
	if err := validateHashiCorpStopIdentity(request.CallerID, "caller"); err != nil {
		return err
	}
	return nil
}

func ValidateHashiCorpTargetStopAccepted(accepted HashiCorpTargetStopAccepted, request HashiCorpTargetStopRequest) error {
	if err := ValidateHashiCorpTargetStopRequest(request); err != nil {
		return err
	}
	if accepted.Format != hashicorpTargetStopAcceptedFormat || accepted.FormatVersion != hashicorpTargetStopAcceptedVersion || accepted.Phase != hashicorpTargetStopAcceptedPhase {
		return fmt.Errorf("%w: unsupported target stop acceptance", ErrMigrationMismatch)
	}
	if accepted.IntentPath != request.IntentPath || accepted.IntentSHA256 != request.IntentSHA256 || accepted.MemberID != request.MemberID || accepted.CallerID != request.CallerID {
		return fmt.Errorf("%w: target stop acceptance differs from request", ErrMigrationMismatch)
	}
	at, err := time.Parse(time.RFC3339, accepted.AcceptedAt)
	if err != nil || at.UTC().Format(time.RFC3339) != accepted.AcceptedAt {
		return fmt.Errorf("%w: invalid target stop acceptance timestamp", ErrMigrationMismatch)
	}
	return nil
}

// HashiCorpTargetStopHandler validates an authenticated request against the
// exact local marker and returns Accepted. It deliberately does not cancel a
// service, wait for Run, or publish stopped/readback evidence. The process
// supervisor owns those lifecycle operations after receiving this response.
func HashiCorpTargetStopHandler(intentPath, memberID string) cluster.RPCHandler {
	return HashiCorpTargetStopHandlerWithCallback(intentPath, memberID, nil)
}

// NewHashiCorpTargetStopHandler constructs a target-stop route after eagerly
// validating its immutable marker path and member binding. The callback is
// caller-owned and must only enqueue a bounded lifecycle signal; it must not
// cancel or wait for the serving process from inside the RPC handler.
func NewHashiCorpTargetStopHandler(intentPath, memberID string, onAccepted func(HashiCorpTargetStopRequest) error) (cluster.RPCHandler, error) {
	expectedPath, err := normalizeHashiCorpTargetStopPath(intentPath)
	if err != nil {
		return nil, err
	}
	if expectedPath != intentPath {
		return nil, fmt.Errorf("%w: target stop intent path is not canonical", ErrMigrationMismatch)
	}
	if err := validateHashiCorpStopIdentity(memberID, "member"); err != nil {
		return nil, err
	}
	return HashiCorpTargetStopHandlerWithCallback(expectedPath, memberID, onAccepted), nil
}

// NewHashiCorpTargetStopHandlerWithContext is the response-aware variant for
// product lifecycle assembly. The callback receives the RPC call context so a
// caller can observe cluster.RPCResponseQueued before cancelling its serving
// process. It still must enqueue and return without waiting for Run or exit.
func NewHashiCorpTargetStopHandlerWithContext(intentPath, memberID string, onAccepted func(context.Context, HashiCorpTargetStopRequest) error) (cluster.RPCHandler, error) {
	expectedPath, err := normalizeHashiCorpTargetStopPath(intentPath)
	if err != nil {
		return nil, err
	}
	if expectedPath != intentPath {
		return nil, fmt.Errorf("%w: target stop intent path is not canonical", ErrMigrationMismatch)
	}
	if err := validateHashiCorpStopIdentity(memberID, "member"); err != nil {
		return nil, err
	}
	return hashiCorpTargetStopHandlerWithCallbacks(expectedPath, memberID, nil, nil, onAccepted), nil
}

// HashiCorpTargetStopHandlerWithCallback is the runtime composition hook for
// a caller-owned supervisor. The callback runs only after the marker and
// authenticated request have been accepted; it must enqueue a bounded stop
// signal and return without waiting for Run or process exit. A callback error
// rejects the request, so a full queue cannot be reported as Accepted.
func HashiCorpTargetStopHandlerWithCallback(intentPath, memberID string, onAccepted func(HashiCorpTargetStopRequest) error) cluster.RPCHandler {
	expectedPath, pathErr := normalizeHashiCorpTargetStopPath(intentPath)
	return hashiCorpTargetStopHandlerWithCallbacks(expectedPath, memberID, pathErr, onAccepted, nil)
}

func hashiCorpTargetStopHandlerWithCallbacks(expectedPath, memberID string, pathErr error, onAccepted func(HashiCorpTargetStopRequest) error, onAcceptedWithContext func(context.Context, HashiCorpTargetStopRequest) error) cluster.RPCHandler {
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if method != MethodHashiCorpTargetStop {
			return nil, cluster.Error(cluster.CodeNotFound, "unknown HashiCorp target stop method")
		}
		if !hasPrincipalRole(principal, "admin") {
			return nil, cluster.Error(cluster.CodePermissionDenied, "target stop requires admin role")
		}
		if pathErr != nil {
			return nil, cluster.Error(cluster.CodeUnavailable, pathErr.Error())
		}
		var request HashiCorpTargetStopRequest
		if err := decodeMigrationObject(raw, &request); err != nil {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid HashiCorp target stop request")
		}
		if err := ValidateHashiCorpTargetStopRequest(request); err != nil {
			return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
		}
		if request.CallerID != principal.ID {
			return nil, cluster.Error(cluster.CodePermissionDenied, "target stop caller identity differs from authenticated principal")
		}
		if request.IntentPath != expectedPath || request.MemberID != memberID {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "target stop request is not bound to this member")
		}
		intent, _, intentSHA, err := loadHashiCorpTargetStopIntentWithDigest(expectedPath)
		if err != nil {
			return nil, migrationRPCError(err)
		}
		if intentSHA != request.IntentSHA256 || intent.NodeID != request.MemberID {
			return nil, cluster.Error(cluster.CodeConflict, "target stop intent digest or member differs")
		}
		acceptedPath := HashiCorpTargetStopAcceptedMarkerPath(filepath.Dir(expectedPath))
		marker, markerErr := LoadHashiCorpTargetStopAcceptedMarker(acceptedPath)
		markerExists := markerErr == nil
		if markerErr != nil && !errors.Is(markerErr, os.ErrNotExist) {
			return nil, migrationRPCError(markerErr)
		}
		var accepted HashiCorpTargetStopAccepted
		if markerExists {
			accepted = marker.Accepted()
			if err := ValidateHashiCorpTargetStopAccepted(accepted, request); err != nil {
				return nil, migrationRPCError(err)
			}
		} else {
			accepted = HashiCorpTargetStopAccepted{
				Format: hashicorpTargetStopAcceptedFormat, FormatVersion: hashicorpTargetStopAcceptedVersion,
				Phase: hashicorpTargetStopAcceptedPhase, IntentPath: request.IntentPath,
				IntentSHA256: request.IntentSHA256, MemberID: request.MemberID,
				CallerID: request.CallerID, AcceptedAt: time.Now().UTC().Format(time.RFC3339),
			}
		}
		if !markerExists {
			marker, err := BuildHashiCorpTargetStopAcceptedMarker(accepted)
			if err != nil {
				return nil, migrationRPCError(err)
			}
			if err := PublishHashiCorpTargetStopAcceptedMarker(filepath.Dir(expectedPath), marker); err != nil {
				if !errors.Is(err, ErrMigrationFork) {
					return nil, migrationRPCError(err)
				}
				// A concurrent exact request may have published the durable
				// identity after our initial load. Reuse that winner only when
				// its binding is exactly this request; every other fork fails.
				winner, loadErr := LoadHashiCorpTargetStopAcceptedMarker(acceptedPath)
				if loadErr != nil {
					return nil, migrationRPCError(loadErr)
				}
				accepted = winner.Accepted()
				if bindErr := ValidateHashiCorpTargetStopAccepted(accepted, request); bindErr != nil {
					return nil, cluster.Error(cluster.CodeConflict, bindErr.Error())
				}
			}
		}
		if onAcceptedWithContext != nil {
			if err := onAcceptedWithContext(ctx, request); err != nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "target stop supervisor is not accepting requests")
			}
		} else if onAccepted != nil {
			if err := onAccepted(request); err != nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "target stop supervisor is not accepting requests")
			}
		}
		return accepted, nil
	}
}

func normalizeHashiCorpTargetStopPath(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", fmt.Errorf("%w: target stop intent path is empty", ErrMigrationMismatch)
	}
	abs, err := filepath.Abs(path)
	if err != nil || abs == "." || abs == string(filepath.Separator) || filepath.Clean(abs) != abs {
		return "", fmt.Errorf("%w: target stop intent path must be canonical absolute path", ErrMigrationMismatch)
	}
	return abs, nil
}

func validateHashiCorpStopIdentity(value, label string) error {
	if value == "" || strings.TrimSpace(value) != value {
		return fmt.Errorf("%w: target stop %s identity is empty or padded", ErrMigrationMismatch, label)
	}
	for _, r := range value {
		if unicode.IsControl(r) {
			return fmt.Errorf("%w: target stop %s identity contains control character", ErrMigrationMismatch, label)
		}
	}
	return nil
}
