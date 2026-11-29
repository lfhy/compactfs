package raft

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"

	bolt "go.etcd.io/bbolt"
)

const maxDurableHardStateBytes = int64(64 << 10)

// DurableConfigIdentity is the immutable weighted-Raft configuration identity
// retained in a durable hard state. It is read without opening a Node, so the
// inspection cannot create buckets, elect a leader, or remove staging files.
type DurableConfigIdentity struct {
	Version     int
	ClusterID   string
	NodeID      string
	ConfigHash  string
	Term        uint64
	Commit      uint64
	VotingReady bool
}

// ConfigHashForMembers returns the weighted configuration hash used by the
// wire protocol and durable hard state. Members are copied and sorted exactly
// as Open sorts its input; callers that need the weighted configuration rules
// should use ValidateConfigHash, which also checks the member set.
func ConfigHashForMembers(clusterID string, members []Member) string {
	copyMembers := append([]Member(nil), members...)
	sort.Slice(copyMembers, func(i, j int) bool { return copyMembers[i].ID < copyMembers[j].ID })
	return weightedConfigHash(clusterID, copyMembers)
}

// ValidateConfigHash checks the supplied static weighted membership against a
// persisted configuration hash. It does not prove quorum or liveness.
func ValidateConfigHash(clusterID string, members []Member, want string) error {
	if clusterID == "" || !isLowerHexConfigHash(want) {
		return errors.New("invalid weighted configuration identity")
	}
	got := ConfigHashForMembers(clusterID, members)
	if got != want {
		return fmt.Errorf("weighted configuration hash mismatch: got %s want %s", got, want)
	}
	return nil
}

// InspectDurableConfig reads one weighted-raft.db hard state through a
// read-only bbolt transaction. The complete JSON object, canonical encoding,
// identity and XXH3 checksum are checked before any fields are returned.
func InspectDurableConfig(directory string) (DurableConfigIdentity, error) {
	var result DurableConfigIdentity
	directory, err := durableConfigDirectory(directory)
	if err != nil {
		return result, err
	}
	path := filepath.Join(directory, "weighted-raft.db")
	if err := rejectDurableConfigSymlinks(path); err != nil {
		return result, err
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return result, fmt.Errorf("open weighted raft database: %w", err)
	}
	var raw []byte
	viewErr := db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(weightedStateBucket)
		if bucket == nil {
			return errors.New("weighted raft hard-state bucket is missing")
		}
		value := bucket.Get([]byte("hard"))
		if len(value) == 0 {
			return errors.New("weighted raft hard state is missing")
		}
		if int64(len(value)) > maxDurableHardStateBytes {
			return errors.New("weighted raft hard state exceeds size limit")
		}
		raw = append([]byte(nil), value...)
		return nil
	})
	closeErr := db.Close()
	if err := errors.Join(viewErr, closeErr); err != nil {
		return result, err
	}
	var state weightedHardState
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&state); err != nil {
		return result, fmt.Errorf("decode weighted raft hard state: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return result, errors.New("weighted raft hard state has trailing data")
	}
	canonical, err := json.Marshal(state)
	if err != nil || !bytes.Equal(raw, canonical) {
		return result, errors.New("weighted raft hard state is not canonical JSON")
	}
	if state.Version != 1 || state.ClusterID == "" || state.NodeID == "" || !isLowerHexConfigHash(state.ConfigHash) ||
		state.Checksum != weightedHardChecksum(state) {
		return result, errors.New("weighted raft hard state identity or checksum mismatch")
	}
	if state.Term == 0 && (state.Commit != 0 || state.VotedFor != "") {
		return result, errors.New("weighted raft hard state has an invalid zero-term vote or commit")
	}
	return DurableConfigIdentity{
		Version: state.Version, ClusterID: state.ClusterID, NodeID: state.NodeID,
		ConfigHash: state.ConfigHash, Term: state.Term, Commit: state.Commit, VotingReady: state.VotingReady,
	}, nil
}

func isLowerHexConfigHash(value string) bool {
	if len(value) != 32 {
		return false
	}
	decoded, err := hex.DecodeString(value)
	return err == nil && hex.EncodeToString(decoded) == value
}

func durableConfigDirectory(directory string) (string, error) {
	if directory == "" {
		return "", errors.New("weighted raft directory is empty")
	}
	abs, err := filepath.Abs(directory)
	if err != nil || abs == "." || abs == string(filepath.Separator) {
		return "", errors.New("invalid weighted raft directory")
	}
	info, err := os.Lstat(abs)
	if err != nil {
		return "", err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("weighted raft directory is not a regular directory")
	}
	return abs, nil
}

func rejectDurableConfigSymlinks(path string) error {
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	for current := filepath.Clean(abs); ; current = filepath.Dir(current) {
		info, statErr := os.Lstat(current)
		if statErr == nil && info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("weighted raft path component %s is a symlink", current)
		}
		if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
			return statErr
		}
		parent := filepath.Dir(current)
		if parent == current {
			return nil
		}
	}
}
