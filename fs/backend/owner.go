package backend

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
)

// ErrOwnerLost means an owner marker no longer names the caller's exact
// acquisition. The replacement marker, if any, was deliberately left intact.
var ErrOwnerLost = errors.New("backend immutable object ownership was lost")

// ErrOwnerChanged means an owner marker changed after it was inspected. A
// conditional cleanup never deletes the replacement marker.
var ErrOwnerChanged = errors.New("backend owner marker changed since inspection")

// ErrNotOwnerMarker means a key contains an object without an owner
// acquisition receipt. Diagnostic cleanup refuses to treat it as a lock.
var ErrNotOwnerMarker = errors.New("backend object is not an owner marker")

// ErrOwnerConditionUnsupported means an explicit capability probe observed a
// provider that does not enforce owner marker preconditions. It is not
// returned by ordinary release or cleanup operations, which fail closed on an
// unexplained result instead of guessing provider behavior.
var ErrOwnerConditionUnsupported = errors.New("backend owner marker preconditions are not enforced")

// OwnerLease is an opaque receipt for one successful AcquireOwner call. Its
// zero value is invalid. It is not a general object version and must only be
// returned to the same store and key that issued it.
type OwnerLease struct {
	value string
}

// Valid reports whether the lease was returned by AcquireOwner.
func (l OwnerLease) Valid() bool { return l.value != "" }

// OwnerMarker is a read-only description of an existing owner marker. The
// fingerprint is a SHA-256 digest of the complete marker bytes, not a lease or
// a general object version. It cannot be passed to ReleaseOwner.
type OwnerMarker struct {
	key         string
	fingerprint string
	size        int64
	condition   string
}

// Fingerprint returns the lowercase hexadecimal SHA-256 marker identity.
func (m OwnerMarker) Fingerprint() string { return m.fingerprint }

// Size reports the exact marker length in bytes.
func (m OwnerMarker) Size() int64 { return m.size }

// Valid reports whether InspectOwner returned this marker.
func (m OwnerMarker) Valid() bool {
	return m.key != "" && m.size == markerBytes && validateOwnerFingerprint(m.fingerprint) == nil
}

// ImmutableOwnerStore is an optional capability for short-lived exclusive
// owner markers. AcquireOwner atomically publishes a provider-unique immutable
// marker, returning ErrExists when the key is occupied. ReleaseOwner deletes
// only the exact marker named by lease: an absent marker returns ErrNotFound,
// and a present but different marker returns ErrOwnerLost without deletion.
//
// Implementations must make those checks linearizable against every
// AcquireOwner on the same namespace, including another process. A plain
// read-before-Delete is insufficient. The interface is intended for
// coordination objects such as Array mutation locks, not ordinary payloads.
type ImmutableOwnerStore interface {
	AcquireOwner(ctx context.Context, key string) (OwnerLease, error)
	ReleaseOwner(ctx context.Context, key string, lease OwnerLease) error
}

// ImmutableOwnerMaintenance is a separate optional diagnostic capability. It
// never creates an OwnerLease and is not a liveness check. InspectOwner
// returns ErrNotFound when the marker is absent. RemoveOwnerIfUnchanged checks
// the complete marker under the same serialization required by AcquireOwner
// and deletes it only when the opaque marker returned by InspectOwner still
// matches the same key, body fingerprint and provider generation. A missing
// marker returns ErrNotFound and a different marker returns ErrOwnerChanged
// without deletion. Callers must stop every writer before cleanup: a marker
// has no TTL and cannot prove that its owner has crashed.
type ImmutableOwnerMaintenance interface {
	InspectOwner(ctx context.Context, key string) (OwnerMarker, error)
	RemoveOwnerIfUnchanged(ctx context.Context, key string, observed OwnerMarker) error
}

// OwnerCleanupProber is an optional explicit deployment preflight for owner
// marker preconditions. It creates only uniquely named temporary markers below
// namespace and verifies conditional create, stale conditional delete and
// conditional cleanup. It may modify the backend and must not be called by an
// ordinary read path. Implementations must reject a provider which silently
// ignores any required precondition. A missing capability is ErrNotSupported.
type OwnerCleanupProber interface {
	ProbeOwnerCleanup(ctx context.Context, namespace string) error
}

const markerBytes int64 = 32

func inspectOwnerMarker(ctx context.Context, key, condition string, r io.Reader) (OwnerMarker, error) {
	data, err := io.ReadAll(io.LimitReader(contextReader{ctx: ctx, reader: r}, markerBytes+1))
	if err != nil {
		return OwnerMarker{}, err
	}
	if int64(len(data)) != markerBytes {
		return OwnerMarker{}, fmt.Errorf("%w: expected %d bytes, got %d", ErrNotOwnerMarker, markerBytes, len(data))
	}
	if err := ctx.Err(); err != nil {
		return OwnerMarker{}, err
	}
	sum := sha256.Sum256(data)
	return OwnerMarker{key: key, fingerprint: hex.EncodeToString(sum[:]), size: int64(len(data)), condition: condition}, nil
}

func validateOwnerFingerprint(fingerprint string) error {
	raw, err := hex.DecodeString(fingerprint)
	if err != nil || len(raw) != sha256.Size || hex.EncodeToString(raw) != fingerprint {
		return ErrOwnerChanged
	}
	return nil
}

func newOwnerToken() (string, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw), nil
}

func ownerBytes(value string) ([]byte, error) {
	raw, err := hex.DecodeString(value)
	if err != nil || len(raw) != 32 {
		return nil, ErrOwnerLost
	}
	return raw, nil
}

func sameOwnerToken(got []byte, want string) bool {
	raw, err := ownerBytes(want)
	if err != nil || len(got) != len(raw) {
		return false
	}
	return subtle.ConstantTimeCompare(got, raw) == 1
}
