package raft

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/lfhy/compactfs/utils"
)

// InitializeFromCommands provisions a NEW fixed-member group from an offline,
// trusted sequence of opaque commands. All previous voters must be isolated;
// this is not an online membership change or snapshot installation protocol.
//
// visit calls yield serially, in application order. Each command is copied
// before yield returns. visit must return when ctx is canceled and must not
// retain yield after returning. Entry size, batch count and batch bytes are bounded by
// Config; a single entry may exceed MaxBatchBytes but not MaxEntryBytes. The
// core assigns contiguous indices starting at one, in term one, and persists
// the complete committed prefix before publishing weighted-raft.db without
// replacement. Errors and cancellation before publication leave no voter file.
// No Apply or Call callback is invoked. The resulting node has not applied the
// commands: Start replays them through the caller's idempotent Apply callback.
func InitializeFromCommands(ctx context.Context, cfg Config, visit func(yield func([]byte) error) error) (result error) {
	if cfg.Directory == "" || visit == nil {
		return errors.New("raft directory and command visitor required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := utils.MkdirAll(cfg.Directory, 0700); err != nil {
		return err
	}
	destination := filepath.Join(cfg.Directory, "weighted-raft.db")
	stage, err := os.MkdirTemp(cfg.Directory, ".weighted-genesis-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	cfg.Directory = stage
	if err = Initialize(cfg); err != nil {
		return err
	}
	cfg.Bootstrap = false
	cfg.Apply = func(context.Context, uint64, uint64, []byte) error { return nil }
	if cfg.Call == nil {
		cfg.Call = func(context.Context, string, Request) (Response, error) { return Response{}, ErrNotReady }
	}
	node, err := Open(cfg)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			result = errors.Join(result, node.Close())
		}
	}()
	node.state.Term = 1
	batch := make([]Entry, 0, node.cfg.MaxBatchEntries)
	batchBytes := 0
	var index uint64
	flush := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		if err := node.persistLocked(batch, 0); err != nil {
			return err
		}
		clear(batch)
		batch, batchBytes = batch[:0], 0
		return nil
	}
	var yieldErr error
	emit := func(data []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(data) > node.cfg.MaxEntryBytes {
			return errors.New("weighted raft entry exceeds limit")
		}
		if len(batch) > 0 && (len(batch) >= node.cfg.MaxBatchEntries || len(data) > node.cfg.MaxBatchBytes-batchBytes) {
			if err := flush(); err != nil {
				return err
			}
		}
		index++
		command := Entry{Index: index, Term: 1, Kind: "command", Data: append([]byte(nil), data...)}
		command.Checksum = weightedEntryChecksum(command)
		if err := node.validateEntry(command); err != nil {
			return err
		}
		batch = append(batch, command)
		batchBytes += len(data)
		return nil
	}
	err = visit(func(data []byte) error {
		if yieldErr == nil {
			yieldErr = emit(data)
		}
		return yieldErr
	})
	err = errors.Join(err, yieldErr)
	if err == nil {
		err = flush()
	}
	if err == nil {
		node.state.Commit = node.last
		err = node.persistLocked(nil, 0)
	}
	if err != nil {
		return err
	}
	err = node.Close()
	closed = true
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = os.Link(filepath.Join(stage, "weighted-raft.db"), destination); err != nil {
		return err
	}
	return utils.SyncDir(filepath.Dir(destination))
}
