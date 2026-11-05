package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

func (f *FileSystem) startMetadataBackup(config MetadataBackupConfig) error {
	if _, ok := f.namespace.Store().Engine.(meta.Snapshotter); !ok {
		return errors.New("metadata backup requires an engine with snapshot support")
	}
	service, err := meta.StartBackup(meta.BackupStore{Backend: f.chunks.Backend, VolumeID: f.namespace.VolumeID(),
		Prefix: config.Prefix, Retention: config.Retention, TempDir: config.TempDir}, f,
		meta.BackupOptions{Interval: config.Interval, Timeout: config.Timeout, OnResult: func(info meta.BackupInfo, err error) {
			entry := LogEntry{Kind: "metadata", Operation: "backup", Path: info.Key, Bytes: info.Size}
			if err != nil {
				f.diag.error(entry, err)
			} else {
				f.diag.addLog(entry)
			}
		}})
	if err == nil {
		f.backup = service
	}
	return err
}

// Snapshot implements meta.Snapshotter. The resulting bbolt image is a
// standalone recovery point: every staged raw reference is uploaded and
// rewritten in the copy only. Mutable RAM writes must first be fsynced to be
// included. New writes and live manifests continue independently.
func (f *FileSystem) Snapshot(ctx context.Context, output io.Writer) error {
	if f.history != nil && f.history.journal != nil {
		f.history.topology.Lock()
		defer f.history.topology.Unlock()
		if err := f.checkpointHistoryJournalLocked(ctx); err != nil {
			return err
		}
	}
	source, ok := f.namespace.Store().Engine.(meta.Snapshotter)
	if !ok {
		return errors.New("metadata engine does not support snapshots")
	}
	if f.staging == nil {
		return source.Snapshot(ctx, output)
	}
	file, err := os.CreateTemp("", ".compactfs-standalone-*.db")
	if err != nil {
		return err
	}
	defer file.Close()
	defer os.Remove(file.Name())
	var pinned []chunk.Ref
	defer func() {
		for _, ref := range pinned {
			f.staging.Unpin(ref.Hash)
		}
	}()
	// Every metadata retirement takes retireMu before unpinning. Hold it until
	// all snapshot dependencies have independent pins, then release it before
	// doing any compression or network I/O.
	err = func() error {
		f.retireMu.Lock()
		defer f.retireMu.Unlock()
		if err := source.Snapshot(ctx, file); err != nil {
			return err
		}
		if err := file.Close(); err != nil {
			return err
		}
		refs, err := meta.StagedBoltReferences(ctx, file.Name())
		if err != nil {
			return err
		}
		for _, ref := range refs {
			if err := f.staging.Pin(ref.Hash); err != nil {
				return err
			}
			pinned = append(pinned, ref)
		}
		return nil
	}()
	if err != nil {
		return err
	}
	resolved := make(map[string]chunk.Ref)
	err = meta.RewriteBoltReferences(ctx, file.Name(), func(ref chunk.Ref) (chunk.Ref, error) {
		if final, ok := resolved[ref.Hash]; ok {
			return final, nil
		}
		raw, found, err := f.staging.OpenChunk(ref.Hash)
		if err != nil {
			return chunk.Ref{}, err
		}
		if !found {
			return chunk.Ref{}, fmt.Errorf("snapshot raw chunk %s disappeared", ref.Hash)
		}
		defer raw.Close()
		info, err := raw.Stat()
		if err != nil {
			return chunk.Ref{}, err
		}
		if info.Size() != ref.RawSize {
			return chunk.Ref{}, errors.New("snapshot raw chunk size mismatch")
		}
		final, err := f.chunks.PutFileWithHash(ctx, raw, ref.Hash)
		if err != nil {
			return chunk.Ref{}, err
		}
		resolved[ref.Hash] = final
		return final, nil
	})
	if err != nil {
		return err
	}
	input, err := os.Open(file.Name())
	if err != nil {
		return err
	}
	defer input.Close()
	_, err = io.Copy(output, &snapshotReader{ctx: ctx, reader: input})
	return err
}

type snapshotReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r *snapshotReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}
