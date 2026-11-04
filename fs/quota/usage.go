// Package quota enforces logical capacity limits and reports compressed,
// backend and cache usage. Reporting does not modify the namespace or backend.
package quota

import (
	"context"
	"errors"
	"sort"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// Report is a point-in-time usage snapshot. LogicalBytes is the FUSE quota
// unit; stored and backend bytes describe the physical representations.
type Report struct {
	LogicalBytes       int64   `json:"logical_bytes"`
	UniqueRawBytes     int64   `json:"unique_raw_bytes"`
	UniqueStoredBytes  int64   `json:"unique_stored_bytes"`
	BackendBytes       int64   `json:"backend_bytes"`
	CacheBytes         int64   `json:"cache_bytes"`
	QuotaLimitBytes    int64   `json:"quota_limit_bytes"`
	Files              int64   `json:"files"`
	Directories        int64   `json:"directories"`
	ReferencedChunks   int64   `json:"referenced_chunks"`
	UniqueChunks       int64   `json:"unique_chunks"`
	BackendObjects     int64   `json:"backend_objects"`
	CacheFiles         int64   `json:"cache_files"`
	CompressionRatio   float64 `json:"compression_ratio"`
	PhysicalSavingsPct float64 `json:"physical_savings_percent"`
}

// Analyze reads the namespace, chunk objects and optional cache. A nil
// namespace or backend is allowed so callers can inspect only the sources
// they have available.
func Analyze(ctx context.Context, namespace *meta.Namespace, objects backend.Backend, localCacheRoot string, quotaLimit int64) (Report, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if quotaLimit < 0 {
		return Report{}, errors.New("quota limit must not be negative")
	}
	report := Report{QuotaLimitBytes: quotaLimit}
	refs := make(map[string]chunk.Ref)
	if namespace != nil {
		snapshot := namespace.Snapshot()
		for _, entry := range snapshot.Entries {
			if err := ctx.Err(); err != nil {
				return Report{}, err
			}
			if entry.Kind == meta.KindDirectory {
				report.Directories++
				continue
			}
			report.Files++
			report.LogicalBytes += entry.Size
			for _, ref := range entry.Chunks {
				if ref.Hash == "" {
					continue
				}
				leaves, err := chunk.LeafRefs(ref)
				if err != nil {
					return Report{}, err
				}
				for _, leaf := range leaves {
					report.ReferencedChunks++
					if _, exists := refs[leaf.Hash]; !exists {
						refs[leaf.Hash] = leaf
					}
				}
			}
		}
	}
	for _, ref := range refs {
		report.UniqueRawBytes += ref.RawSize
		report.UniqueStoredBytes += ref.StoredSize
	}
	report.UniqueChunks = int64(len(refs))
	if report.UniqueStoredBytes > 0 && report.UniqueRawBytes > 0 {
		report.CompressionRatio = float64(report.UniqueRawBytes) / float64(report.UniqueStoredBytes)
		report.PhysicalSavingsPct = (1 - float64(report.UniqueStoredBytes)/float64(report.UniqueRawBytes)) * 100
	}
	if objects != nil {
		items, err := objects.List(ctx, "chunks/")
		if err != nil {
			return Report{}, err
		}
		report.BackendObjects = int64(len(items))
		for _, item := range items {
			if item.Size > 0 {
				report.BackendBytes += item.Size
			}
		}
	}
	if localCacheRoot != "" {
		usage, err := cache.UsagePath(ctx, localCacheRoot)
		if err != nil {
			return Report{}, err
		}
		report.CacheBytes = usage.Bytes
		report.CacheFiles = usage.Files
	}
	return report, nil
}

// SortedRefs returns the unique chunk references in hash order. It is useful
// for maintenance commands that need stable output without exposing the
// namespace's internal maps.
func SortedRefs(namespace *meta.Namespace) []chunk.Ref {
	if namespace == nil {
		return nil
	}
	snapshot := namespace.Snapshot()
	refs := make(map[string]chunk.Ref)
	for _, entry := range snapshot.Entries {
		for _, ref := range entry.Chunks {
			if ref.Hash != "" {
				refs[ref.Hash] = ref
			}
		}
	}
	keys := make([]string, 0, len(refs))
	for key := range refs {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := make([]chunk.Ref, 0, len(keys))
	for _, key := range keys {
		result = append(result, refs[key])
	}
	return result
}
