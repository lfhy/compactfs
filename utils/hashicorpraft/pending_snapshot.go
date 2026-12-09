package hashicorpraft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	hclog "github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
)

// PendingSnapshot is one fully validated, durably published adapter snapshot.
// It is owned by the caller and binds the exact upstream metadata, adapter
// envelope and application payload. It is not a restore claim: callers must
// still install and verify their own native state before Node.Start invokes the
// authoritative FSM Restore callback.
type PendingSnapshot struct {
	Meta     raft.SnapshotMeta
	Envelope SnapshotMeta
	Payload  []byte
}

// InspectPendingSnapshot reads the newest usable published snapshot below
// Options.Dir without opening the Raft store or listening on a transport. A
// missing snapshot directory means no snapshot has ever been published. Every
// candidate is read through the same validating store used by Node.Start, so
// envelope identity, static configuration, exact size, payload checksum and
// producer peer binding all fail closed before any payload is returned.
func InspectPendingSnapshot(ctx context.Context, opts Options) (*PendingSnapshot, error) {
	if ctx == nil {
		return nil, errors.New("hashicorpraft: nil pending snapshot context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	normalized, identity, err := normalizeSnapshotOptions(opts)
	if err != nil {
		return nil, err
	}
	snapshotDir := filepath.Join(normalized.Dir, snapshotsDirName)
	info, err := os.Lstat(snapshotDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("hashicorpraft: inspect snapshot directory: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("hashicorpraft: snapshot path %s is not a real directory", snapshotDir)
	}
	logger := hclog.New(&hclog.LoggerOptions{Name: "hashicorpraft-pending", Level: hclog.Error, Output: io.Discard})
	fileStore, err := raft.NewFileSnapshotStoreWithLogger(snapshotDir, normalized.RetainSnapshots, logger)
	if err != nil {
		return nil, fmt.Errorf("hashicorpraft: open snapshot store: %w", err)
	}
	fsm := newCallbackFSM(identity, Hooks{}, ctx, normalized.MaxSnapshotBytes)
	fsm.snapshotPeerNodeIDs = normalized.SnapshotPeerNodeIDs
	store := newCallbackSnapshotStore(fileStore, fsm)
	list, err := store.List()
	if err != nil {
		return nil, fmt.Errorf("hashicorpraft: list durable snapshots: %w", err)
	}
	var lastErr error
	for _, listed := range list {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		meta, reader, err := store.Open(listed.ID)
		if err != nil {
			lastErr = err
			continue
		}
		raw, readErr := io.ReadAll(reader)
		closeErr := reader.Close()
		if err := errors.Join(readErr, closeErr); err != nil {
			lastErr = err
			continue
		}
		envelope, payload, err := decodeSnapshot(bytes.NewReader(raw), normalized.MaxSnapshotBytes)
		if err != nil {
			lastErr = err
			continue
		}
		return &PendingSnapshot{Meta: *meta, Envelope: envelope, Payload: payload}, nil
	}
	if len(list) != 0 {
		return nil, fmt.Errorf("hashicorpraft: no valid durable snapshot: %w", lastErr)
	}
	return nil, nil
}

// ValidateSnapshotMeta applies the same identity and producer-binding rules as
// the live FSM to an already decoded adapter envelope.
func ValidateSnapshotMeta(opts Options, meta SnapshotMeta) error {
	normalized, identity, err := normalizeSnapshotOptions(opts)
	if err != nil {
		return err
	}
	fsm := newCallbackFSM(identity, Hooks{}, context.Background(), normalized.MaxSnapshotBytes)
	fsm.snapshotPeerNodeIDs = normalized.SnapshotPeerNodeIDs
	return fsm.validateSnapshot(meta)
}

func normalizeSnapshotOptions(opts Options) (Options, Identity, error) {
	opts = withDefaults(opts)
	opts.Members = append([]Member(nil), opts.Members...)
	if opts.Membership != nil {
		plan := opts.Membership.clone()
		opts.Membership = &plan
		if opts.SnapshotPeerNodeIDs == nil {
			opts.SnapshotPeerNodeIDs = plan.snapshotPeerNodeIDs()
		}
	}
	if opts.SnapshotPeerNodeIDs != nil {
		peers := make(map[string]string, len(opts.SnapshotPeerNodeIDs))
		for node, peer := range opts.SnapshotPeerNodeIDs {
			peers[node] = peer
		}
		opts.SnapshotPeerNodeIDs = peers
	}
	identity, err := identityFromSpec(opts.identitySpec())
	if err != nil {
		return Options{}, Identity{}, err
	}
	if _, err := os.Lstat(filepath.Join(opts.Dir, identityFile)); err == nil {
		stored, loadErr := LoadIdentity(opts.Dir)
		if loadErr != nil {
			return Options{}, Identity{}, loadErr
		}
		if stored != identity {
			return Options{}, Identity{}, mismatchError(stored, identity)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return Options{}, Identity{}, fmt.Errorf("hashicorpraft: inspect engine identity: %w", err)
	}
	return opts, identity, nil
}
