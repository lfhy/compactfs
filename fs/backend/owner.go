package backend

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
)

// ErrOwnerLost means an owner marker no longer names the caller's exact
// acquisition. The replacement marker, if any, was deliberately left intact.
var ErrOwnerLost = errors.New("backend immutable object ownership was lost")

// OwnerLease is an opaque receipt for one successful AcquireOwner call. Its
// zero value is invalid. It is not a general object version and must only be
// returned to the same store and key that issued it.
type OwnerLease struct {
	value string
}

// Valid reports whether the lease was returned by AcquireOwner.
func (l OwnerLease) Valid() bool { return l.value != "" }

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
