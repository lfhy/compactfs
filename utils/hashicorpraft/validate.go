package hashicorpraft

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc64"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

const maxSnapshotMetaBytes = 1 << 20

// FreshSnapshotValidationSpec identifies an offline fresh staging directory.
// PayloadSHA256 is optional when the caller only has the on-disk artifact; when
// present it must be the independently recorded lowercase SHA-256 digest.
type FreshSnapshotValidationSpec struct {
	Dir              string
	Identity         IdentitySpec
	PayloadSHA256    string
	MaxSnapshotBytes int64
}

// FreshSnapshotValidation is the evidence captured by one validation of a fresh
// staging directory. It does not pin the directory or mean it is serving, fenced,
// or equivalent to a source weighted-Raft quorum.
type FreshSnapshotValidation struct {
	Identity      Identity
	SnapshotID    string
	SnapshotIndex uint64
	SnapshotTerm  uint64
	PayloadSHA256 string
	PayloadSize   int64
}

// ValidateFreshStaticSnapshot checks a prepared staging directory without
// creating files, opening a writable database, changing its marker, or
// starting a Raft node. It verifies the static identity, initializing marker,
// exact bootstrap configuration log, and the single identity-bound, checksummed
// snapshot. The caller must keep the staging directory offline while validating.
func ValidateFreshStaticSnapshot(spec FreshSnapshotValidationSpec) (FreshSnapshotValidation, error) {
	var result FreshSnapshotValidation
	if spec.Dir == "" {
		return result, fmt.Errorf("%w: directory is required", ErrSnapshotImport)
	}
	if spec.MaxSnapshotBytes == 0 {
		spec.MaxSnapshotBytes = defaultSnapshotBytes
	}
	if spec.MaxSnapshotBytes < 1 || spec.MaxSnapshotBytes > maxSnapshotBytesLimit {
		return result, fmt.Errorf("%w: invalid snapshot limit %d", ErrSnapshotImport, spec.MaxSnapshotBytes)
	}
	if spec.PayloadSHA256 != "" {
		if err := validatePayloadDigest(spec.PayloadSHA256); err != nil {
			return result, fmt.Errorf("%w: %v", ErrSnapshotImport, err)
		}
	}
	directory, err := filepath.Abs(spec.Dir)
	if err != nil || directory == "." || directory == string(filepath.Separator) {
		return result, fmt.Errorf("%w: invalid staging directory", ErrSnapshotImport)
	}
	if err := rejectHashiCorpPathSymlinks(directory); err != nil {
		return result, fmt.Errorf("%w: staging path: %v", ErrSnapshotImport, err)
	}
	info, err := os.Lstat(directory)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return result, fmt.Errorf("%w: staging directory is not a regular directory: %v", ErrSnapshotImport, err)
	}
	if err := rejectAuthorityState(directory); err != nil {
		return result, fmt.Errorf("%w: %v", ErrSnapshotImport, err)
	}
	identity, err := LoadIdentity(directory)
	if err != nil {
		return result, fmt.Errorf("%w: load target identity: %v", ErrSnapshotImport, err)
	}
	want, err := identityFromSpec(spec.Identity)
	if err != nil {
		return result, fmt.Errorf("%w: expected target identity: %v", ErrSnapshotImport, err)
	}
	if identity != want {
		return result, fmt.Errorf("%w: target identity does not match request: %v", ErrSnapshotImport, mismatchError(identity, want))
	}
	marker, present, err := loadBootstrapMarker(directory, identity)
	if err != nil {
		return result, fmt.Errorf("%w: bootstrap marker: %v", ErrSnapshotImport, err)
	}
	if !present || marker.State != bootstrapStateInitial {
		return result, fmt.Errorf("%w: staging marker must remain initializing", ErrSnapshotImport)
	}
	if err := validateFreshRaftStore(directory, identity); err != nil {
		return result, fmt.Errorf("%w: durable bootstrap state: %v", ErrSnapshotImport, err)
	}
	snapshot, err := validateFreshSnapshot(directory, identity, spec.MaxSnapshotBytes, spec.PayloadSHA256)
	if err != nil {
		return result, fmt.Errorf("%w: durable snapshot: %v", ErrSnapshotImport, err)
	}
	return FreshSnapshotValidation{
		Identity:      identity,
		SnapshotID:    snapshot.id,
		SnapshotIndex: snapshot.meta.Index,
		SnapshotTerm:  snapshot.meta.Term,
		PayloadSHA256: snapshot.payloadSHA256,
		PayloadSize:   int64(len(snapshot.payload)),
	}, nil
}

func validatePayloadDigest(digest string) error {
	if len(digest) != 64 || strings.ToLower(digest) != digest {
		return errors.New("payload SHA-256 must be 64 lowercase hex characters")
	}
	for _, char := range digest {
		if !((char >= '0' && char <= '9') || (char >= 'a' && char <= 'f')) {
			return errors.New("payload SHA-256 must be 64 lowercase hex characters")
		}
	}
	return nil
}

func validateFreshRaftStore(directory string, identity Identity) error {
	store, err := raftstore.OpenReadOnly(filepath.Join(directory, storeFileName))
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	term, err := store.GetUint64(currentTermKey)
	if err != nil {
		return fmt.Errorf("read CurrentTerm: %v", err)
	}
	first, err := store.FirstIndex()
	if err != nil {
		return fmt.Errorf("read first log index: %v", err)
	}
	last, err := store.LastIndex()
	if err != nil {
		return fmt.Errorf("read last log index: %v", err)
	}
	if term != FreshSnapshotTerm || first != FreshSnapshotIndex || last != FreshSnapshotIndex {
		return fmt.Errorf("expected term/log 1/1/1, got term=%d first=%d last=%d", term, first, last)
	}
	var log raft.Log
	if err := store.GetLog(FreshSnapshotIndex, &log); err != nil {
		return fmt.Errorf("read bootstrap log: %v", err)
	}
	if log.Index != FreshSnapshotIndex || log.Term != FreshSnapshotTerm || log.Type != raft.LogConfiguration {
		return fmt.Errorf("bootstrap log is index=%d term=%d type=%d", log.Index, log.Term, log.Type)
	}
	configuration, err := decodeStaticConfiguration(log.Data)
	if err != nil {
		return fmt.Errorf("decode bootstrap configuration: %v", err)
	}
	if err := validateConfigurationIdentity(configuration, identity); err != nil {
		return err
	}
	return nil
}

type freshSnapshotFile struct {
	id            string
	meta          raft.SnapshotMeta
	payload       []byte
	payloadSHA256 string
}

type persistedFreshSnapshotMeta struct {
	raft.SnapshotMeta
	CRC []byte
}

func validateFreshSnapshot(directory string, identity Identity, maxPayload int64, expectedDigest string) (freshSnapshotFile, error) {
	var result freshSnapshotFile
	// The upstream FileSnapshotStore receives <dir>/snapshots as its base and
	// keeps its published entries in a nested snapshots directory.
	snapshotDir := filepath.Join(directory, snapshotsDirName, snapshotsDirName)
	if err := rejectHashiCorpPathSymlinks(snapshotDir); err != nil {
		return result, err
	}
	entries, err := os.ReadDir(snapshotDir)
	if err != nil {
		return result, fmt.Errorf("read snapshot directory: %v", err)
	}
	if len(entries) != 1 || !entries[0].IsDir() || strings.HasSuffix(entries[0].Name(), ".tmp") {
		return result, fmt.Errorf("expected exactly one published snapshot")
	}
	id := entries[0].Name()
	path := filepath.Join(snapshotDir, id)
	if err := rejectHashiCorpPathSymlinks(path); err != nil {
		return result, err
	}
	children, err := os.ReadDir(path)
	if err != nil {
		return result, fmt.Errorf("read snapshot %q: %v", id, err)
	}
	if len(children) != 2 {
		return result, fmt.Errorf("snapshot %q has %d files, want meta.json and state.bin", id, len(children))
	}
	for _, child := range children {
		if child.IsDir() || (child.Name() != "meta.json" && child.Name() != "state.bin") {
			return result, fmt.Errorf("snapshot %q contains unexpected entry %q", id, child.Name())
		}
	}
	metaRaw, err := readHashiCorpRegularFile(filepath.Join(path, "meta.json"), maxSnapshotMetaBytes)
	if err != nil {
		return result, fmt.Errorf("read metadata: %v", err)
	}
	var persisted persistedFreshSnapshotMeta
	decoder := json.NewDecoder(bytes.NewReader(metaRaw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&persisted); err != nil {
		return result, fmt.Errorf("decode metadata: %v", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return result, fmt.Errorf("metadata has trailing data")
	}
	if persisted.ID != id || persisted.Version != raft.SnapshotVersion(1) || persisted.Index != FreshSnapshotIndex || persisted.Term != FreshSnapshotTerm || persisted.ConfigurationIndex != FreshSnapshotIndex {
		return result, fmt.Errorf("metadata baseline id=%q version=%d index=%d term=%d config_index=%d", persisted.ID, persisted.Version, persisted.Index, persisted.Term, persisted.ConfigurationIndex)
	}
	if err := validateConfigurationIdentity(persisted.Configuration, identity); err != nil {
		return result, fmt.Errorf("snapshot configuration: %v", err)
	}
	stateLimit := maxPayload + int64(maxSnapshotHeaderBytes) + snapshotWriteSlack
	stateRaw, err := readHashiCorpRegularFile(filepath.Join(path, "state.bin"), stateLimit)
	if err != nil {
		return result, fmt.Errorf("read state: %v", err)
	}
	if persisted.Size != int64(len(stateRaw)) {
		return result, fmt.Errorf("metadata size %d, state bytes %d", persisted.Size, len(stateRaw))
	}
	crc := crc64.New(crc64.MakeTable(crc64.ECMA))
	_, _ = crc.Write(stateRaw)
	if !bytes.Equal(persisted.CRC, crc.Sum(nil)) {
		return result, fmt.Errorf("snapshot CRC mismatch")
	}
	meta, payload, err := decodeSnapshot(bytes.NewReader(stateRaw), maxPayload)
	if err != nil {
		return result, err
	}
	fsm := newCallbackFSM(identity, Hooks{}, nil, maxPayload)
	if err := fsm.validateSnapshot(meta); err != nil {
		return result, err
	}
	if meta.NodeID != identity.NodeID {
		return result, fmt.Errorf("fresh snapshot producer node %q does not match target node %q", meta.NodeID, identity.NodeID)
	}
	if meta.AppliedIndex != persisted.Index || meta.AppliedTerm != persisted.Term {
		return result, fmt.Errorf("envelope index/term %d/%d differs from metadata %d/%d", meta.AppliedIndex, meta.AppliedTerm, persisted.Index, persisted.Term)
	}
	sum := sha256Hex(payload)
	if expectedDigest != "" && sum != expectedDigest {
		return result, fmt.Errorf("payload SHA-256 %s differs from expected %s", sum, expectedDigest)
	}
	return freshSnapshotFile{id: id, meta: persisted.SnapshotMeta, payload: payload, payloadSHA256: sum}, nil
}

func sha256Hex(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}
