package hashicorpraft

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	hclog "github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils"
	"github.com/lfhy/compactfs/utils/raftstore"
)

const (
	// FreshSnapshotIndex and FreshSnapshotTerm are the only consensus metadata
	// accepted by PrepareFreshStaticSnapshot. They describe the target's newly
	// bootstrapped configuration log, never a source engine's term or index.
	FreshSnapshotIndex = uint64(1)
	FreshSnapshotTerm  = uint64(1)
)

var ErrSnapshotImport = errors.New("hashicorpraft: fresh snapshot import rejected")

// FreshSnapshotSpec describes one new static-group member directory. Payload
// is an already validated engine-neutral application image such as CPFSAIM1;
// this adapter treats it as opaque and never reads a weighted WAL. Dir must
// be an empty staging directory (apart from an optional matching identity
// marker). Partial native state is rejected rather than resumed; the caller
// owns quarantine and rollback of failed staging directories.
type FreshSnapshotSpec struct {
	Dir      string
	Identity IdentitySpec
	Payload  []byte
	// PayloadSHA256 optionally binds the opaque payload to an independently
	// persisted artifact digest. When present it must be lowercase SHA-256;
	// validation happens before any staging directory mutation.
	PayloadSHA256    string
	MaxSnapshotBytes int64
}

// FreshSnapshotResult identifies the target-generated consensus baseline.
// SnapshotIndex and SnapshotTerm are always one; callers must not substitute
// source consensus metadata when binding an offline migration manifest.
type FreshSnapshotResult struct {
	Identity      Identity
	SnapshotIndex uint64
	SnapshotTerm  uint64
}

// PrepareFreshStaticSnapshot creates one identity-bound, fresh HashiCorp
// static-group state directory in place. It writes the upstream configuration
// log through BootstrapCluster and publishes an authenticated application
// snapshot through the same validating sink used by Node.Start. The marker is
// intentionally left in initializing state: a real Node.Start must restore
// the image and validate the durable configuration before publishing complete.
//
// This primitive is not an Authority migration executor. It does not bind a
// source cut, prove weighted quorum equivalence, fence writers, or publish a
// destination. A caller must keep the directory private until all members,
// manifests, image digests, and rollback evidence are durably bound.
func PrepareFreshStaticSnapshot(spec FreshSnapshotSpec) (FreshSnapshotResult, error) {
	var result FreshSnapshotResult
	if spec.Dir == "" || len(spec.Payload) == 0 {
		return result, fmt.Errorf("%w: directory and non-empty payload are required", ErrSnapshotImport)
	}
	if spec.MaxSnapshotBytes == 0 {
		spec.MaxSnapshotBytes = defaultSnapshotBytes
	}
	if spec.MaxSnapshotBytes < 1 || spec.MaxSnapshotBytes > maxSnapshotBytesLimit {
		return result, fmt.Errorf("%w: invalid snapshot limit %d", ErrSnapshotImport, spec.MaxSnapshotBytes)
	}
	if int64(len(spec.Payload)) > spec.MaxSnapshotBytes {
		return result, fmt.Errorf("%w: payload %d exceeds limit %d", ErrSnapshotImport, len(spec.Payload), spec.MaxSnapshotBytes)
	}
	if spec.PayloadSHA256 != "" {
		if len(spec.PayloadSHA256) != sha256.Size*2 {
			return result, fmt.Errorf("%w: payload SHA-256 must be 64 lowercase hex characters", ErrSnapshotImport)
		}
		decoded, err := hex.DecodeString(spec.PayloadSHA256)
		if err != nil || hex.EncodeToString(decoded) != spec.PayloadSHA256 {
			return result, fmt.Errorf("%w: payload SHA-256 must be 64 lowercase hex characters", ErrSnapshotImport)
		}
		actual := sha256.Sum256(spec.Payload)
		if spec.PayloadSHA256 != hex.EncodeToString(actual[:]) {
			return result, fmt.Errorf("%w: payload SHA-256 does not match payload", ErrSnapshotImport)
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
	for _, name := range []string{storeFileName, snapshotsDirName, bootstrapStateFile} {
		path := filepath.Join(directory, name)
		if info, statErr := os.Lstat(path); statErr == nil {
			return result, fmt.Errorf("%w: staging path already contains %s (%s)", ErrSnapshotImport, name, info.Mode())
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return result, fmt.Errorf("%w: inspect %s: %v", ErrSnapshotImport, path, statErr)
		}
	}
	identity, err := EnsureIdentity(directory, spec.Identity)
	if err != nil {
		return result, fmt.Errorf("%w: ensure target identity: %v", ErrSnapshotImport, err)
	}
	logger := hclog.New(&hclog.LoggerOptions{Name: "hashicorpraft-import", Level: hclog.Error, Output: io.Discard})
	config := raft.DefaultConfig()
	config.LocalID = raft.ServerID(identity.NodeID)
	config.Logger = logger
	configuration := raftConfiguration(spec.Identity.Members)
	markerErr := writeBootstrapMarker(directory, identity, bootstrapStateInitial)
	if markerErr != nil {
		return result, fmt.Errorf("%w: publish initializing marker: %v", ErrSnapshotImport, markerErr)
	}
	store, err := raftstore.Open(filepath.Join(directory, storeFileName))
	if err != nil {
		return result, fmt.Errorf("%w: open target store: %v", ErrSnapshotImport, err)
	}
	closeStore := func(importErr error) (FreshSnapshotResult, error) {
		if closeErr := store.Close(); closeErr != nil {
			if importErr == nil {
				importErr = closeErr
			} else {
				importErr = errors.Join(importErr, closeErr)
			}
		}
		if importErr != nil {
			return result, fmt.Errorf("%w: %v", ErrSnapshotImport, importErr)
		}
		return FreshSnapshotResult{Identity: identity, SnapshotIndex: FreshSnapshotIndex, SnapshotTerm: FreshSnapshotTerm}, nil
	}
	if err := os.Mkdir(filepath.Join(directory, snapshotsDirName), 0o700); err != nil {
		return closeStore(fmt.Errorf("create snapshot directory: %v", err))
	}
	snapshotFile, err := raft.NewFileSnapshotStoreWithLogger(filepath.Join(directory, snapshotsDirName), 1, logger)
	if err != nil {
		return closeStore(fmt.Errorf("open snapshot store: %v", err))
	}
	if err := raft.BootstrapCluster(config, store, store, snapshotFile, nil, configuration); err != nil {
		return closeStore(fmt.Errorf("bootstrap target configuration: %v", err))
	}
	fsm := newCallbackFSM(identity, Hooks{}, context.Background(), spec.MaxSnapshotBytes)
	snapshotStore := newCallbackSnapshotStore(snapshotFile, fsm)
	_, snapshotTransport := raft.NewInmemTransport(raft.ServerAddress(identity.NodeID))
	defer func() { _ = snapshotTransport.Close() }()
	sink, err := snapshotStore.Create(raft.SnapshotVersion(1), FreshSnapshotIndex, FreshSnapshotTerm, configuration, FreshSnapshotIndex, snapshotTransport)
	if err != nil {
		return closeStore(fmt.Errorf("create imported snapshot: %v", err))
	}
	capture, ok := sink.(*validatingSink)
	if !ok {
		_ = sink.Cancel()
		return closeStore(errors.New("snapshot store returned an unsupported sink"))
	}
	if _, err := capture.writeCapturedPayload(spec.Payload); err != nil {
		_ = sink.Cancel()
		return closeStore(fmt.Errorf("write imported snapshot: %v", err))
	}
	if err := sink.Close(); err != nil {
		return closeStore(fmt.Errorf("publish imported snapshot: %v", err))
	}
	if err := utils.SyncDir(directory); err != nil {
		return closeStore(fmt.Errorf("sync imported state directory: %v", err))
	}
	return closeStore(nil)
}
