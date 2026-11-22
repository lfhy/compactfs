package meta

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/utils"
	bolt "go.etcd.io/bbolt"
)

// Images use a binary bbolt container as interchange, regardless of the live
// engine. All buckets (including extension records), format, ID and chunk refs
// are preserved. It is not a copy of a live Pebble directory or a JSON dump.
type ImageInfo struct {
	Path     string `json:"path"`
	VolumeID string `json:"volume_id"`
	Size     int64  `json:"size"`
	SHA256   string `json:"sha256"`
}

func (tx boltReadTx) Buckets(visit func([]byte) error) error {
	return tx.tx.ForEach(func(name []byte, _ *bolt.Bucket) error { return visit(name) })
}

// copyRecords holds one consistent source View and bounds temporary record
// copies to ~8 MiB. Destination must be a private, unpublished database.
func copyRecords(ctx context.Context, source, destination Engine) error {
	return source.View(ctx, func(view ReadTx) error {
		type record struct{ bucket, key, value []byte }
		var records []record
		var size int
		flush := func() error {
			if len(records) == 0 {
				return nil
			}
			err := destination.Update(ctx, func(tx Tx) error {
				for _, r := range records {
					if err := tx.Put(r.bucket, r.key, r.value); err != nil {
						return err
					}
				}
				return nil
			})
			clear(records)
			records, size = records[:0], 0
			return err
		}
		visit := func(bucket []byte) error {
			return view.ForEach(bucket, nil, func(k, v []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				records = append(records, record{bytes.Clone(bucket), bytes.Clone(k), bytes.Clone(v)})
				size += len(bucket) + len(k) + len(v) + 72
				if size >= 8<<20 {
					return flush()
				}
				return nil
			})
		}
		if buckets, ok := view.(BucketReadTx); ok {
			if err := buckets.Buckets(visit); err != nil {
				return err
			}
		} else {
			// Ephemeral engines need not expose bucket discovery. Production
			// bbolt/Pebble always do, preserving future extension records too.
			for _, name := range []string{stateBucket, entriesBucket, dentriesBucket, chunksBucket, orphansBucket, xattrsBucket, formatBucket} {
				if err := visit([]byte(name)); err != nil {
					return err
				}
			}
		}
		return flush()
	})
}

func snapshotImage(ctx context.Context, source Engine, output io.Writer) error {
	if output == nil {
		return errors.New("metadata snapshot writer is nil")
	}
	file, err := os.CreateTemp("", ".compactfs-image-*.db")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if err := file.Close(); err != nil {
		return err
	}
	dest, err := OpenBolt(file.Name(), BoltOptions{SyncPolicy: SyncNever})
	if err != nil {
		return err
	}
	err = copyRecords(ctx, source, dest)
	err = errors.Join(err, dest.Close())
	if err != nil {
		return err
	}
	check, err := bolt.Open(file.Name(), 0o600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return err
	}
	var size int64
	err = check.View(func(tx *bolt.Tx) error {
		size = tx.Size()
		return nil
	})
	err = errors.Join(err, check.Close())
	if err != nil {
		return err
	}
	if size < int64(2*boltPageSizeMin) {
		return errors.New("metadata snapshot image is truncated")
	}
	input, err := os.Open(file.Name())
	if err != nil {
		return err
	}
	defer input.Close()
	// Copy exactly the active bbolt high-water mark. Live bbolt files may be
	// preallocated beyond it, but a canonical interchange image has no trailing
	// pages that an installer could mistake for validated content.
	_, err = io.CopyN(output, contextReader{ctx, input}, size)
	return err
}

// Export writes and validates a standalone image, then publishes it without
// overwriting an existing path. A core.FileSystem source normalizes staged raw
// refs; a bare Engine with such refs is rejected. Data objects stay in backend.
func Export(ctx context.Context, source Snapshotter, destination string) (ImageInfo, error) {
	if source == nil || strings.TrimSpace(destination) == "" {
		return ImageInfo{}, errors.New("snapshot source and output path are required")
	}
	destination = filepath.Clean(destination)
	if err := utils.MkdirAll(filepath.Dir(destination), 0700); err != nil {
		return ImageInfo{}, err
	}
	file, err := os.CreateTemp(filepath.Dir(destination), ".compactfs-export-*.db")
	if err != nil {
		return ImageInfo{}, err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	hash := sha256.New()
	if err := source.Snapshot(ctx, io.MultiWriter(file, hash)); err != nil {
		return ImageInfo{}, err
	}
	if err := file.Sync(); err != nil {
		return ImageInfo{}, err
	}
	if err := file.Close(); err != nil {
		return ImageInfo{}, err
	}
	inspection, err := InspectBoltFile(ctx, file.Name())
	if err != nil {
		return ImageInfo{}, err
	}
	if inspection.StagedChunks != 0 {
		return ImageInfo{}, errors.New("metadata depends on raw cache; sync to backend or export through core.FileSystem first")
	}
	info, err := os.Stat(file.Name())
	if err != nil {
		return ImageInfo{}, err
	}
	if err := ctx.Err(); err != nil {
		return ImageInfo{}, err
	}
	if err := os.Link(file.Name(), destination); err != nil {
		return ImageInfo{}, err
	}
	result := ImageInfo{Path: destination, VolumeID: inspection.VolumeID, Size: info.Size(), SHA256: hex.EncodeToString(hash.Sum(nil))}
	return result, utils.SyncDir(filepath.Dir(destination))
}

// Import validates and builds a new native database beside destination, then
// publishes it atomically. Existing paths are never overwritten. The caller
// excludes active writers with the same ownership lock used for mounting.
func Import(ctx context.Context, image string, destination Options) error {
	_, err := importImage(ctx, image, destination, false)
	return err
}

func importImage(ctx context.Context, image string, destination Options, replace bool) (string, error) {
	if strings.TrimSpace(destination.Path) == "" {
		return "", errors.New("metadata destination path is required")
	}
	destination.Path = filepath.Clean(destination.Path)
	if _, err := os.Lstat(destination.Path); err == nil && !replace {
		return "", fmt.Errorf("metadata destination already exists: %s", destination.Path)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	inspection, err := InspectBoltFile(ctx, image)
	if err != nil {
		return "", err
	}
	if inspection.StagedChunks != 0 {
		return "", errors.New("cannot import metadata with local raw-cache dependencies")
	}
	kind, err := destination.Kind()
	if err != nil {
		return "", err
	}
	if err := utils.MkdirAll(filepath.Dir(destination.Path), 0700); err != nil {
		return "", err
	}
	stage, err := os.MkdirTemp(filepath.Dir(destination.Path), ".compactfs-import-*")
	if err != nil {
		return "", err
	}
	defer func() {
		if stage != "" {
			_ = os.RemoveAll(stage)
		}
	}()
	path := filepath.Join(stage, "database")
	source, err := bolt.Open(image, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return "", err
	}
	defer source.Close()
	target := destination
	target.Path, target.Engine, target.SyncPolicy = path, kind, SyncNever
	e, err := Open(target)
	if err != nil {
		return "", err
	}
	err = copyRecords(ctx, readOnlyBolt{source}, e)
	if err == nil {
		// Validate from the resulting engine, not only from the input image.
		var state Snapshot
		state, err = (&EngineStore{Engine: e}).Load(ctx)
		if err == nil {
			err = state.Validate()
		}
	}
	err = errors.Join(err, e.Close())
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	previous, published, err := installMetadata(path, destination.Path, replace)
	if published && previous == path {
		// An exchange succeeded but preserving the old DB under its final
		// name failed. Never delete the old DB in this error path.
		stage = ""
	}
	return previous, err
}

// ValidateTransferPaths rejects equal or nested source/destination paths,
// resolving existing symlink parents. Call before acquiring maintenance locks.
func ValidateTransferPaths(source, destination string) error {
	if strings.TrimSpace(source) == "" || strings.TrimSpace(destination) == "" {
		return errors.New("source and destination paths are required")
	}
	src, err := filepath.Abs(source)
	if err != nil {
		return err
	}
	dst, err := filepath.Abs(destination)
	if err != nil {
		return err
	}
	// Resolve existing parents too: a symlink must not hide a destination
	// nested inside the source Pebble directory.
	canonical := func(path string) string {
		parent := path
		var tail []string
		for {
			resolved, err := filepath.EvalSymlinks(parent)
			if err == nil {
				for i := len(tail) - 1; i >= 0; i-- {
					resolved = filepath.Join(resolved, tail[i])
				}
				return resolved
			}
			tail = append(tail, filepath.Base(parent))
			next := filepath.Dir(parent)
			if next == parent {
				return path
			}
			parent = next
		}
	}
	src, dst = canonical(src), canonical(dst)
	contains := func(parent, child string) bool {
		relative, err := filepath.Rel(parent, child)
		return err == nil && relative != ".." && !strings.HasPrefix(relative, ".."+string(os.PathSeparator))
	}
	if contains(src, dst) || contains(dst, src) {
		return errors.New("source and destination metadata paths must be distinct and must not contain one another")
	}
	return nil
}

// Migrate leaves the source untouched and creates a new target engine. Pending
// local-only chunks are rejected; callers must sync to backend before migrating.
// The returned Path names the new database; Size/SHA256 describe the interchange
// image used for conversion, rather than the engine's native files.
func Migrate(ctx context.Context, source, destination Options) (ImageInfo, error) {
	if err := ValidateTransferPaths(source.Path, destination.Path); err != nil {
		return ImageInfo{}, err
	}
	source.Path, destination.Path = filepath.Clean(source.Path), filepath.Clean(destination.Path)
	if _, err := os.Stat(source.Path); err != nil {
		return ImageInfo{}, err
	}
	if _, err := os.Lstat(destination.Path); err == nil {
		return ImageInfo{}, errors.New("migration destination already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return ImageInfo{}, err
	}
	e, err := Open(source)
	if err != nil {
		return ImageInfo{}, err
	}
	defer e.Close()
	snapshotter, ok := e.(Snapshotter)
	if !ok {
		return ImageInfo{}, errors.New("metadata engine cannot export")
	}
	temp, err := os.MkdirTemp("", "compactfs-migrate-*")
	if err != nil {
		return ImageInfo{}, err
	}
	defer os.RemoveAll(temp)
	info, err := Export(ctx, snapshotter, filepath.Join(temp, "image.db"))
	if err != nil {
		return ImageInfo{}, err
	}
	if err := Import(ctx, info.Path, destination); err != nil {
		return ImageInfo{}, err
	}
	info.Path = destination.Path
	return info, nil
}

// RestoreBackup verifies checksum, volume ID and backend dependencies before
// replacing a stopped native database. The previous database is retained.
func RestoreBackup(ctx context.Context, objects backend.Backend, info BackupInfo, destination Options) (string, error) {
	if objects == nil || !validVolumeID(info.VolumeID) || len(info.SHA256) != 64 {
		return "", errors.New("invalid metadata backup selection")
	}
	temp, err := os.CreateTemp("", ".compactfs-restore-*.db")
	if err != nil {
		return "", err
	}
	defer temp.Close()
	defer os.Remove(temp.Name())
	input, err := objects.Get(ctx, info.Key)
	if err != nil {
		return "", err
	}
	defer input.Close()
	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(temp, hash), contextReader{ctx, input})
	if err != nil {
		return "", err
	}
	if size != info.Size || hex.EncodeToString(hash.Sum(nil)) != info.SHA256 {
		return "", errors.New("metadata backup checksum or size mismatch")
	}
	if err := temp.Sync(); err != nil {
		return "", err
	}
	if err := temp.Close(); err != nil {
		return "", err
	}
	inspection, err := InspectBoltFile(ctx, temp.Name())
	if err != nil {
		return "", err
	}
	if inspection.VolumeID != info.VolumeID || inspection.StagedChunks != 0 {
		return "", errors.New("backup volume mismatch or local-cache dependency")
	}
	if err := verifyObjects(ctx, objects, inspection.References); err != nil {
		return "", err
	}
	return importImage(ctx, temp.Name(), destination, true)
}

func verifyObjects(ctx context.Context, objects backend.Backend, refs []chunk.Ref) error {
	for _, ref := range refs {
		key, err := chunk.Key(ref.Hash)
		if err != nil {
			return err
		}
		if _, err := objects.Stat(ctx, key); err != nil {
			return fmt.Errorf("backup chunk %s unavailable: %w", ref.Hash, err)
		}
	}
	return nil
}

// CompactMetadata uses each engine's native reclaim implementation.
func CompactMetadata(ctx context.Context, options Options) (string, error) {
	if _, err := os.Stat(options.Path); err != nil {
		return "", err
	}
	kind, err := options.Kind()
	if err != nil {
		return "", err
	}
	if kind == EngineBolt {
		return CompactBoltFile(ctx, options.Path)
	}
	e, err := Open(options)
	if err != nil {
		return "", err
	}
	compactor, ok := e.(interface{ Compact(context.Context) error })
	if !ok {
		return "", errors.Join(errors.New("metadata engine cannot compact"), e.Close())
	}
	return "", errors.Join(compactor.Compact(ctx), e.Close())
}
