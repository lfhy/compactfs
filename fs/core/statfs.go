package core

import (
	"context"
	"errors"
	"fmt"
	"math"
	"syscall"

	"github.com/lfhy/compactfs/fs/backend"
)

// FSStats describes the selected logical or physical capacity view. Logical
// used bytes are namespace file sizes; with no quota, total is logical used
// plus backend free bytes, not an estimated compression ratio. Physical space
// includes other users of the backing filesystems. BlockSize is the accounting
// unit: one byte for logical views, 4096 bytes for physical space.
type FSStats struct {
	TotalBytes, FreeBytes, AvailableBytes uint64
	Files, FreeFiles                      uint64
	BlockSize                             uint32
}

// StatFSProvider is optional. Access implementations without capacity discovery
// need not provide it; unknown capacity is distinct from a backend I/O failure.
type StatFSProvider interface {
	StatFS(context.Context) (FSStats, error)
}

// StatFS samples capacity without walking files or waiting for pending uploads.
// The default logical view reports admitted file sizes (including pending
// writes). Display mode does not change quota admission or durability.
func (f *FileSystem) StatFS(ctx context.Context) (FSStats, error) {
	if err := ctx.Err(); err != nil {
		return FSStats{}, err
	}
	if f.statFSMode == "physical" {
		return f.physicalSpace(ctx)
	}
	used := uint64(max(f.quota.UsageBytes(), 0))
	if limit := f.quota.LimitBytes(); limit > 0 {
		total := uint64(limit)
		free := total - min(total, used)
		return FSStats{TotalBytes: total, FreeBytes: free, AvailableBytes: free, BlockSize: 1}, nil
	}
	physical, err := f.physicalSpace(ctx)
	if err != nil && !errors.Is(err, backend.ErrNotSupported) {
		return FSStats{}, err
	}
	if err := ctx.Err(); err != nil {
		return FSStats{}, err
	}
	if used > math.MaxUint64-physical.FreeBytes {
		return FSStats{}, fmt.Errorf("logical filesystem space: %w", syscall.EOVERFLOW)
	}
	return FSStats{TotalBytes: used + physical.FreeBytes, FreeBytes: physical.FreeBytes,
		AvailableBytes: physical.AvailableBytes, BlockSize: 1}, nil
}

func (f *FileSystem) physicalSpace(ctx context.Context) (FSStats, error) {
	provider, ok := f.chunks.Backend.(backend.SpaceReporter)
	if !ok {
		return FSStats{}, backend.ErrNotSupported
	}
	pools, err := provider.StorageSpace(ctx)
	if err != nil {
		return FSStats{}, err
	}
	if err := ctx.Err(); err != nil {
		return FSStats{}, err
	}
	if len(pools) == 0 {
		return FSStats{}, backend.ErrNotSupported
	}
	unique := make(map[string]backend.Space, len(pools))
	for _, pool := range pools {
		if pool.ID == "" || pool.AvailableBytes > pool.FreeBytes || pool.FreeBytes > pool.TotalBytes || pool.FreeFiles > pool.Files {
			return FSStats{}, fmt.Errorf("invalid backend filesystem space: %w", syscall.EIO)
		}
		if old, exists := unique[pool.ID]; exists {
			pool.TotalBytes = min(pool.TotalBytes, old.TotalBytes)
			pool.FreeBytes = min(pool.FreeBytes, old.FreeBytes)
			pool.AvailableBytes = min(pool.AvailableBytes, old.AvailableBytes)
			pool.Files = min(pool.Files, old.Files)
			pool.FreeFiles = min(pool.FreeFiles, old.FreeFiles)
		}
		unique[pool.ID] = pool
	}
	result := FSStats{BlockSize: 4096}
	for _, pool := range unique {
		for _, pair := range []struct {
			dst   *uint64
			value uint64
		}{
			{&result.TotalBytes, pool.TotalBytes}, {&result.FreeBytes, pool.FreeBytes},
			{&result.AvailableBytes, pool.AvailableBytes}, {&result.Files, pool.Files}, {&result.FreeFiles, pool.FreeFiles},
		} {
			if pair.value > math.MaxUint64-*pair.dst {
				return FSStats{}, fmt.Errorf("backend filesystem space: %w", syscall.EOVERFLOW)
			}
			*pair.dst += pair.value
		}
	}
	return result, nil
}

var _ StatFSProvider = (*FileSystem)(nil)
