// Package hashicorpraft provides a versioned, fail-closed adapter around the
// upstream HashiCorp Raft engine.
//
// It is intentionally separate from CompactFS's existing weighted-Raft engine
// in utils/raft. This package does not read, convert, or replace weighted
// journals, and it does not implement the Authority application FSM.
package hashicorpraft

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/lfhy/compactfs/utils"
)

const (
	// EngineName is the persisted engine identifier for this adapter.
	EngineName = "hashicorp-raft-v1"

	// FormatVersion is the on-disk adapter format understood by this build.
	FormatVersion uint32 = 1

	identityFile = "engine-identity.json"
	identityTemp = ".engine-identity.tmp-"
)

// Identity binds one engine directory to one cluster, one node, and one
// adapter format. It is not a consensus membership or authentication record.
type Identity struct {
	Engine        string `json:"engine"`
	FormatVersion uint32 `json:"format_version"`
	ClusterID     string `json:"cluster_id"`
	NodeID        string `json:"node_id"`
}

var (
	// ErrIdentity means a directory already has an identity that cannot be
	// accepted by this call.
	ErrIdentity = errors.New("hashicorpraft: engine identity mismatch")

	// ErrIdentityUnknown means the marker is absent, corrupt, incomplete, or
	// uses an engine or format version unknown to this build.
	ErrIdentityUnknown = errors.New("hashicorpraft: unknown engine identity")
)

// LoadIdentity reads and validates an existing identity marker. It never
// creates or repairs the marker.
func LoadIdentity(dir string) (Identity, error) {
	var zero Identity
	path, err := identityPath(dir)
	if err != nil {
		return zero, err
	}
	raw, err := readIdentityFile(path)
	if err != nil {
		return zero, fmt.Errorf("%w: read %s: %v", ErrIdentityUnknown, path, err)
	}
	return decodeIdentity(raw)
}

const maxIdentityBytes = 64 << 10

func readIdentityFile(path string) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is %s, want regular file", path, info.Mode().Type())
	}
	if info.Size() > maxIdentityBytes {
		return nil, fmt.Errorf("%s is %d bytes, limit %d", path, info.Size(), maxIdentityBytes)
	}
	return os.ReadFile(path)
}

// EnsureIdentity returns the identity in dir when it exactly matches the
// request. If the marker does not exist, EnsureIdentity atomically publishes a
// new one while holding an exclusive directory claim. A concurrent creator may
// win; the losing caller verifies and accepts the winner only when it matches.
func EnsureIdentity(dir, clusterID, nodeID string) (Identity, error) {
	want := Identity{
		Engine:        EngineName,
		FormatVersion: FormatVersion,
		ClusterID:     clusterID,
		NodeID:        nodeID,
	}
	if err := want.validate(); err != nil {
		return Identity{}, err
	}
	path, err := identityPath(dir)
	if err != nil {
		return Identity{}, err
	}

	release, err := claimIdentityDirectory(dir)
	if err != nil {
		return Identity{}, err
	}
	defer release()

	raw, err := readIdentityFile(path)
	switch {
	case err == nil:
		got, decodeErr := decodeIdentity(raw)
		if decodeErr != nil {
			return Identity{}, decodeErr
		}
		if got != want {
			return Identity{}, mismatchError(got, want)
		}
		return got, nil
	case errors.Is(err, os.ErrNotExist):
		if err := rejectStateWithoutIdentity(dir); err != nil {
			return Identity{}, err
		}
		return createIdentity(path, want)
	default:
		return Identity{}, fmt.Errorf("%w: read %s: %v", ErrIdentityUnknown, path, err)
	}
}

func rejectStateWithoutIdentity(dir string) error {
	for _, name := range []string{storeFileName, snapshotsDirName, bootstrapStateFile} {
		if _, err := os.Lstat(filepath.Join(dir, name)); err == nil {
			return fmt.Errorf("%w: %s exists without %s", ErrIdentityUnknown, name, identityFile)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: inspect %s: %v", ErrIdentityUnknown, name, err)
		}
	}
	return nil
}

func (identity Identity) validate() error {
	if identity.Engine != EngineName {
		return fmt.Errorf("%w: unsupported engine %q", ErrIdentityUnknown, identity.Engine)
	}
	if identity.FormatVersion != FormatVersion {
		return fmt.Errorf("%w: unsupported format version %d", ErrIdentityUnknown, identity.FormatVersion)
	}
	if identity.ClusterID == "" || identity.NodeID == "" {
		return fmt.Errorf("%w: empty cluster or node id", ErrIdentity)
	}
	return nil
}

func identityPath(dir string) (string, error) {
	if dir == "" {
		return "", fmt.Errorf("%w: empty engine directory", ErrIdentity)
	}
	info, err := os.Stat(dir)
	if err != nil {
		return "", fmt.Errorf("%w: stat engine directory: %v", ErrIdentityUnknown, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: engine path is not a directory", ErrIdentityUnknown)
	}
	return filepath.Join(dir, identityFile), nil
}

func decodeIdentity(raw []byte) (Identity, error) {
	var identity Identity
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&identity); err != nil {
		return Identity{}, fmt.Errorf("%w: decode: %v", ErrIdentityUnknown, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("multiple JSON values")
		}
		return Identity{}, fmt.Errorf("%w: trailing identity data: %v", ErrIdentityUnknown, err)
	}
	if err := identity.validate(); err != nil {
		return Identity{}, err
	}
	return identity, nil
}

// createIdentity publishes a complete marker without replacing an existing
// inode. os.Link is atomic and fails with EEXIST, so a crash can leave only a
// harmless temp file; it cannot expose a half-written identity.
func createIdentity(path string, identity Identity) (Identity, error) {
	raw, err := json.Marshal(identity)
	if err != nil {
		return Identity{}, fmt.Errorf("%w: encode: %v", ErrIdentity, err)
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, identityTemp)
	if err != nil {
		return Identity{}, fmt.Errorf("%w: create temp: %v", ErrIdentity, err)
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return Identity{}, fmt.Errorf("%w: chmod temp: %v", ErrIdentity, err)
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return Identity{}, fmt.Errorf("%w: write temp: %v", ErrIdentity, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return Identity{}, fmt.Errorf("%w: sync temp: %v", ErrIdentity, err)
	}
	if err := tmp.Close(); err != nil {
		return Identity{}, fmt.Errorf("%w: close temp: %v", ErrIdentity, err)
	}
	if err := os.Link(tmpName, path); err != nil {
		if errors.Is(err, os.ErrExist) {
			got, readErr := LoadIdentity(dir)
			if readErr != nil {
				return Identity{}, readErr
			}
			if got != identity {
				return Identity{}, mismatchError(got, identity)
			}
			return got, nil
		}
		return Identity{}, fmt.Errorf("%w: publish: %v", ErrIdentity, err)
	}
	if err := utils.SyncDir(dir); err != nil {
		return Identity{}, fmt.Errorf("%w: sync directory: %v", ErrIdentity, err)
	}
	return identity, nil
}

func mismatchError(got, want Identity) error {
	return fmt.Errorf("%w: got engine=%q format=%d cluster=%q node=%q, want engine=%q format=%d cluster=%q node=%q",
		ErrIdentity, got.Engine, got.FormatVersion, got.ClusterID, got.NodeID,
		want.Engine, want.FormatVersion, want.ClusterID, want.NodeID)
}
