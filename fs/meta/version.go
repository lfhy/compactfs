package meta

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

// ErrVersionConflict reports that a conditional namespace mutation did not
// observe the caller's expected destination version. It is distinct from a
// missing source or an I/O failure so callers can refetch and decide whether
// to retry.
var ErrVersionConflict = errors.New("metadata entry version conflict")

// EntryVersion is an opaque equality token for one accepted inode image. It
// covers the canonical inode metadata, all chunk references and all xattrs, and
// is stable across a persisted snapshot restore and metadata-engine reopen. It
// deliberately does not include core pending writes, open-handle state or an
// fsync barrier; a successful comparison does not make asynchronous engine
// admission durable. The zero value is the special expectation "the destination
// name is absent".
type EntryVersion struct {
	Inode  uint64 `json:"inode"`
	Digest string `json:"digest"`
}

// DentryVersion binds an observed version to the actual parent/name used to
// reach it. A guarded path operation checks these entries in the same namespace
// transaction as its final source/destination comparison, preventing a moved
// ancestor from redirecting the path after an adapter resolved it.
type DentryVersion struct {
	Parent  uint64       `json:"parent"`
	Name    string       `json:"name"`
	Version EntryVersion `json:"version"`
}

// IsZero reports the absent-name expectation. A present inode never has a zero
// version because the canonical entry always contains a nonzero inode.
func (v EntryVersion) IsZero() bool { return v.Inode == 0 && v.Digest == "" }

// Validate rejects a partial or malformed nonzero token. The zero token is
// valid only for rename's absent-destination expectation.
func (v EntryVersion) Validate() error {
	if v.IsZero() {
		return nil
	}
	if v.Inode == 0 || len(v.Digest) != sha256.Size*2 {
		return fmt.Errorf("%w: malformed entry version", ErrVersionConflict)
	}
	decoded, err := hex.DecodeString(v.Digest)
	if err != nil || len(decoded) != sha256.Size {
		return fmt.Errorf("%w: malformed entry version digest", ErrVersionConflict)
	}
	return nil
}

// EntryVersion returns the current accepted namespace version of one actual
// dentry. Lookup, version capture and conditional mutations all use the same
// canonical encoding; no metadata schema or on-disk field is added.
func (n *Namespace) EntryVersion(parent uint64, name string) (EntryVersion, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	entry, err := n.lookupLocked(parent, name, true)
	if err != nil {
		return EntryVersion{}, err
	}
	return entryVersion(entry)
}

func entryVersion(entry Entry) (EntryVersion, error) {
	if entry.Inode == 0 {
		return EntryVersion{}, ErrNotFound
	}
	canonical, err := encodeEntry(entry)
	if err != nil {
		return EntryVersion{}, err
	}
	// Nlink is derived from dentries and is not part of the inode record. Bind
	// it into the token so link/unlink topology changes also invalidate a cached
	// expected version.
	canonical = appendUvarint(canonical, uint64(entry.Nlink))
	hash := sha256.New()
	_, _ = hash.Write([]byte("compactfs-entry-version-v1\x00"))
	_, _ = hash.Write(canonical)
	return EntryVersion{Inode: entry.Inode, Digest: hex.EncodeToString(hash.Sum(nil))}, nil
}

// entryVersionAtLocked binds a token to the actual dentry traversed, not to the
// inode's current canonical hard-link name. The caller holds n.mu.
func (n *Namespace) entryVersionAtLocked(parent uint64, name string, inode uint64) (EntryVersion, error) {
	entry, ok := n.snapshot.Entries[inode]
	if inode == 0 || !ok {
		return EntryVersion{}, ErrNotFound
	}
	entry.Parent, entry.Name = parent, name
	return entryVersion(entry)
}

// checkAncestryLocked verifies every observed path component while the caller
// holds the namespace mutation lock. The list must be exactly the union of the
// root-to-final-parent chains: every final directory must be reachable through
// the supplied dentries, and unrelated components are rejected. Empty ancestry
// preserves the unguarded numeric-parent API.
func (n *Namespace) checkAncestryLocked(ancestry []DentryVersion, finalParents ...uint64) error {
	if len(ancestry) == 0 {
		return nil
	}
	if len(ancestry) > 256 {
		return fmt.Errorf("%w: path ancestry is too deep", ErrVersionConflict)
	}
	type dentryKey struct {
		parent uint64
		name   string
	}
	seen := make(map[DentryVersion]struct{}, len(ancestry))
	expected := make(map[dentryKey]DentryVersion, len(ancestry))
	for _, expectation := range ancestry {
		if expectation.Version.IsZero() {
			return ErrVersionConflict
		}
		if err := expectation.Version.Validate(); err != nil {
			return err
		}
		full := DentryVersion{Parent: expectation.Parent, Name: expectation.Name}
		if _, exists := seen[full]; exists {
			return fmt.Errorf("%w: duplicate path component", ErrVersionConflict)
		}
		seen[full] = struct{}{}
		key := dentryKey{parent: expectation.Parent, name: expectation.Name}
		expected[key] = expectation
		target, ok := n.children[expectation.Parent][expectation.Name]
		if !ok || target != expectation.Version.Inode {
			return ErrVersionConflict
		}
		entry, ok := n.snapshot.Entries[target]
		if !ok || entry.Kind != KindDirectory || n.snapshot.Orphans[target] != "" {
			return ErrVersionConflict
		}
		if err := n.checkExpectedLocked(expectation.Parent, expectation.Name, target, &expectation.Version); err != nil {
			return err
		}
	}
	consumed := make(map[dentryKey]struct{}, len(expected))
	for _, finalParent := range finalParents {
		visited := make(map[uint64]struct{})
		for parent := finalParent; parent != 1; {
			if parent == 0 {
				return fmt.Errorf("%w: incomplete path ancestry", ErrVersionConflict)
			}
			if _, exists := visited[parent]; exists {
				return fmt.Errorf("%w: cyclic path ancestry", ErrVersionConflict)
			}
			visited[parent] = struct{}{}
			dir, ok := n.snapshot.Entries[parent]
			if !ok || dir.Kind != KindDirectory || n.snapshot.Orphans[parent] != "" {
				return fmt.Errorf("%w: incomplete path ancestry", ErrVersionConflict)
			}
			key := dentryKey{parent: dir.Parent, name: dir.Name}
			if _, ok := expected[key]; !ok {
				return fmt.Errorf("%w: incomplete path ancestry", ErrVersionConflict)
			}
			consumed[key] = struct{}{}
			parent = dir.Parent
		}
	}
	if len(consumed) != len(expected) {
		return fmt.Errorf("%w: unrelated path ancestry", ErrVersionConflict)
	}
	return nil
}

// checkExpectedLocked verifies the expected destination under the same
// namespace mutation lock that commits the rename or unlink. A zero expectation
// requires an absent destination; a nonzero expectation requires the exact
// current inode image at the traversed dentry and rejects a replaced inode even
// when attributes match.
func (n *Namespace) checkExpectedLocked(parent uint64, name string, target uint64, expected *EntryVersion) error {
	if expected == nil {
		return nil
	}
	if err := expected.Validate(); err != nil {
		return err
	}
	if expected.IsZero() {
		if target != 0 {
			return ErrVersionConflict
		}
		return nil
	}
	if target == 0 {
		return ErrVersionConflict
	}
	current, err := n.entryVersionAtLocked(parent, name, target)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return ErrVersionConflict
		}
		return err
	}
	if current != *expected {
		return ErrVersionConflict
	}
	return nil
}

// checkSourceExpectedLocked requires a present source matching the caller's
// exact observation. It runs in the same namespace mutation transaction as the
// commit, closing the path-replacement window between an application's lookup
// and its conditional publish.
func (n *Namespace) checkSourceExpectedLocked(parent uint64, name string, inode uint64, expected *EntryVersion) error {
	if expected == nil {
		return nil
	}
	if err := expected.Validate(); err != nil {
		return err
	}
	if expected.IsZero() {
		return ErrVersionConflict
	}
	current, err := n.entryVersionAtLocked(parent, name, inode)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return ErrVersionConflict
		}
		return err
	}
	if current != *expected {
		return ErrVersionConflict
	}
	return nil
}
