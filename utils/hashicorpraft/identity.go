// Package hashicorpraft provides a versioned, fail-closed adapter around the
// upstream HashiCorp Raft engine.
//
// It is intentionally separate from CompactFS's existing weighted-Raft engine
// in utils/raft. This package does not read, convert, or replace weighted
// journals, and it does not implement the Authority application FSM.
package hashicorpraft

import (
	"bytes"
	"encoding/hex"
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

	// FormatVersion is the static-group-bound identity and snapshot format.
	FormatVersion uint32 = 2

	// legacyFormatVersion identifies the original cluster/node-only marker. It
	// may be decoded for diagnostics, but is never accepted for a new Open.
	legacyFormatVersion uint32 = 1

	identityFile = "engine-identity.json"
	identityTemp = ".engine-identity.tmp-"

	// These are Authority-owned root entries. Authority and HashiCorp Raft have
	// no in-place conversion path, so neither engine may claim a directory that
	// contains the other's state.
	authorityEngineFile = "authority-engine.json"
	authorityStoreFile  = "authority.db"
)

// Identity binds one engine directory to its Authority identity, migration
// group generation, and exact static voter configuration. It is not a
// membership authentication record; transport authentication remains separate.
type Identity struct {
	Engine              string `json:"engine"`
	FormatVersion       uint32 `json:"format_version"`
	ClusterID           string `json:"cluster_id"`
	NodeID              string `json:"node_id"`
	PeerNodeID          string `json:"peer_node_id,omitempty"`
	Incarnation         string `json:"incarnation,omitempty"`
	Epoch               uint64 `json:"epoch,omitempty"`
	GroupID             string `json:"group_id,omitempty"`
	Generation          uint64 `json:"generation,omitempty"`
	ConfigurationSHA256 string `json:"configuration_sha256,omitempty"`
}

// IdentitySpec is the complete static identity requested by Open. The member
// digest is computed here; callers cannot substitute their own digest.
type IdentitySpec struct {
	ClusterID   string
	NodeID      string
	PeerNodeID  string
	Incarnation string
	Epoch       uint64
	GroupID     string
	Generation  uint64
	Members     []Member
}

var (
	// ErrIdentity means a directory already has an identity that cannot be
	// accepted by this call.
	ErrIdentity = errors.New("hashicorpraft: engine identity mismatch")

	// ErrIdentityLegacy means an unbound legacy v1 marker was found. Migration
	// to a new GroupID/Generation and static configuration is explicit; this
	// adapter never upgrades the marker in place.
	ErrIdentityLegacy = errors.New("hashicorpraft: legacy v1 engine identity requires migration")

	// ErrIdentityUnknown means the marker is absent, corrupt, incomplete, or
	// uses an engine or format version unknown to this build.
	ErrIdentityUnknown = errors.New("hashicorpraft: unknown engine identity")

	// ErrDirectoryConflict means the directory already contains CompactFS
	// Authority state. The adapters reject both directions; no conversion is
	// implicit.
	ErrDirectoryConflict = errors.New("hashicorpraft: directory belongs to CompactFS Authority")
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
	file, info, err := openIdentityFile(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, maxIdentityBytes+1))
	if err != nil {
		return nil, err
	}
	after, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) != info.Size() || after.Size() != info.Size() {
		return nil, fmt.Errorf("%s changed while reading", path)
	}
	return raw, nil
}

// EnsureIdentity returns the identity in dir when it exactly matches the
// request. If the marker does not exist, EnsureIdentity atomically publishes a
// new static-group identity while holding an exclusive directory claim. A
// concurrent creator may win; the losing caller verifies and accepts the winner
// only when it matches. A legacy v1 marker is rejected rather than upgraded.
func EnsureIdentity(dir string, spec IdentitySpec) (Identity, error) {
	want, err := identityFromSpec(spec)
	if err != nil {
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

	if err := rejectAuthorityState(dir); err != nil {
		return Identity{}, err
	}

	raw, err := readIdentityFile(path)
	switch {
	case err == nil:
		got, decodeErr := decodeIdentity(raw)
		if decodeErr != nil {
			return Identity{}, decodeErr
		}
		if got.FormatVersion == legacyFormatVersion && want.FormatVersion == FormatVersion {
			return Identity{}, fmt.Errorf("%w: %w: cluster=%q node=%q",
				ErrIdentity, ErrIdentityLegacy, got.ClusterID, got.NodeID)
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

func identityFromSpec(spec IdentitySpec) (Identity, error) {
	digest, err := configurationDigest(raftConfiguration(spec.Members))
	if err != nil {
		return Identity{}, fmt.Errorf("%w: %v", ErrIdentity, err)
	}
	identity := Identity{
		Engine:              EngineName,
		FormatVersion:       FormatVersion,
		ClusterID:           spec.ClusterID,
		NodeID:              spec.NodeID,
		PeerNodeID:          spec.PeerNodeID,
		Incarnation:         spec.Incarnation,
		Epoch:               spec.Epoch,
		GroupID:             spec.GroupID,
		Generation:          spec.Generation,
		ConfigurationSHA256: digest,
	}
	if err := identity.validate(); err != nil {
		return Identity{}, err
	}
	return identity, nil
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

func rejectAuthorityState(dir string) error {
	for _, name := range []string{authorityEngineFile, authorityStoreFile} {
		if _, err := os.Lstat(filepath.Join(dir, name)); err == nil {
			return fmt.Errorf("%w: %s is present", ErrDirectoryConflict, name)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: inspect %s: %v", ErrDirectoryConflict, name, err)
		}
	}
	return nil
}

func (identity Identity) validate() error {
	if identity.Engine != EngineName {
		return fmt.Errorf("%w: unsupported engine %q", ErrIdentityUnknown, identity.Engine)
	}
	switch identity.FormatVersion {
	case legacyFormatVersion:
		if identity.ClusterID == "" || identity.NodeID == "" {
			return fmt.Errorf("%w: empty cluster or node id", ErrIdentity)
		}
		if identity.PeerNodeID != "" || identity.Incarnation != "" || identity.Epoch != 0 ||
			identity.GroupID != "" || identity.Generation != 0 ||
			identity.ConfigurationSHA256 != "" {
			return fmt.Errorf("%w: legacy format contains v2 static-binding fields", ErrIdentityUnknown)
		}
		return nil
	case FormatVersion:
	default:
		return fmt.Errorf("%w: unsupported format version %d", ErrIdentityUnknown, identity.FormatVersion)
	}
	if identity.ClusterID == "" || identity.NodeID == "" || identity.PeerNodeID == "" ||
		identity.Incarnation == "" || identity.GroupID == "" {
		return fmt.Errorf("%w: incomplete cluster/node/peer/incarnation/group identity", ErrIdentity)
	}
	if identity.NodeID == identity.PeerNodeID {
		return fmt.Errorf("%w: node and peer identities must differ", ErrIdentity)
	}
	if identity.Epoch == 0 || identity.Generation == 0 {
		return fmt.Errorf("%w: epoch and generation must be nonzero", ErrIdentity)
	}
	if len(identity.ConfigurationSHA256) != 64 {
		return fmt.Errorf("%w: invalid configuration digest length", ErrIdentity)
	}
	raw, err := hex.DecodeString(identity.ConfigurationSHA256)
	if err != nil || hex.EncodeToString(raw) != identity.ConfigurationSHA256 {
		return fmt.Errorf("%w: configuration digest must be lowercase hex", ErrIdentity)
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
	if len(raw) > maxIdentityBytes {
		return Identity{}, fmt.Errorf("%w: encoded identity is %d bytes, limit %d",
			ErrIdentity, len(raw), maxIdentityBytes)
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
	return fmt.Errorf("%w: got engine=%q format=%d cluster=%q node=%q peer=%q incarnation=%q epoch=%d group=%q generation=%d config=%q, want engine=%q format=%d cluster=%q node=%q peer=%q incarnation=%q epoch=%d group=%q generation=%d config=%q",
		ErrIdentity,
		got.Engine, got.FormatVersion, got.ClusterID, got.NodeID, got.PeerNodeID,
		got.Incarnation, got.Epoch, got.GroupID, got.Generation, got.ConfigurationSHA256,
		want.Engine, want.FormatVersion, want.ClusterID, want.NodeID, want.PeerNodeID,
		want.Incarnation, want.Epoch, want.GroupID, want.Generation, want.ConfigurationSHA256)
}
