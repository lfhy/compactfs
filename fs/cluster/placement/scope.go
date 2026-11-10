package placement

import (
	"encoding/base64"
	"errors"
	"strings"

	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

// NUL cannot occur in a logical backend key. This prefix therefore cannot be
// forged by a default-namespace key which resembles a scoped filesystem path.
const namespaceKeyPrefix = "\x00compactfs-namespace/v2/"

// ScopedKey is the physical placement key used by all-namespace maintenance
// walks and backup reference lookup. Ordinary backend calls take logical keys.
func ScopedKey(namespaceID, key string) (string, error) {
	if err := clusterdata.ValidateNamespaceID(namespaceID); err != nil {
		return "", err
	}
	clean, err := cleanKey(key)
	if err != nil {
		return "", err
	}
	if namespaceID == "" {
		return clean, nil
	}
	full := namespaceKeyPrefix + base64.RawURLEncoding.EncodeToString([]byte(namespaceID)) + "/" + clean
	if len(full) > 32768 {
		return "", errors.New("scoped backend key exceeds limit")
	}
	return full, nil
}

func splitScopedKey(key string) (namespaceID, logical string, err error) {
	if !strings.HasPrefix(key, namespaceKeyPrefix) {
		logical, err = cleanKey(key)
		if err == nil && logical != key {
			err = errors.New("noncanonical placement key")
		}
		return
	}
	encoded, logical, ok := strings.Cut(strings.TrimPrefix(key, namespaceKeyPrefix), "/")
	if !ok {
		return "", "", errors.New("invalid scoped placement key")
	}
	decoded, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return "", "", err
	}
	namespaceID = string(decoded)
	if namespaceID == "" {
		return "", "", errors.New("scoped key requires namespace")
	}
	canonical, err := ScopedKey(namespaceID, logical)
	if err != nil || canonical != key {
		return "", "", errors.New("invalid scoped placement key")
	}
	return namespaceID, logical, nil
}

// UnscopeKey decodes a physical maintenance key and validates canonical form.
// Default-namespace keys return an empty namespace identity.
func UnscopeKey(key string) (namespaceID, logical string, err error) {
	return splitScopedKey(key)
}

// Scope borrows this root's database, authority-domain committer, object slots
// and key locks. Closing a view never closes the owning root Store.
func (s *Store) Scope(namespaceID string) (*Store, error) {
	if err := clusterdata.ValidateNamespaceID(namespaceID); err != nil {
		return nil, err
	}
	return &Store{storeState: s.storeState, namespaceID: namespaceID, borrowed: true}, nil
}

func (s *Store) NamespaceID() string                  { return s.namespaceID }
func (s *Store) scopedKey(key string) (string, error) { return ScopedKey(s.namespaceID, key) }
