package cmd

import (
	"context"
	"fmt"
	"math"
	"math/bits"
	"sort"

	"github.com/lfhy/compactfs/fs/clusterauth"
	"github.com/lfhy/compactfs/fs/clusterfs"
)

type namespaceBudget struct {
	disk, raw, read, quota    int64
	workers, weight, inflight int
}

func sameBudgets(a, b map[string]namespaceBudget) bool {
	if len(a) != len(b) {
		return false
	}
	for id, x := range a {
		if y, ok := b[id]; !ok || x != y {
			return false
		}
	}
	return true
}

// Explicit reservations are deducted first. Remaining capacity is divided by
// weight over the entire catalog, including disabled accounts and unopened cores.
func namespaceBudgets(opts *mountOptions, policies []clusterauth.NamespacePolicy) (map[string]namespaceBudget, error) {
	disk, err := ParseBytes(opts.cacheBytesText)
	if err != nil {
		return nil, err
	}
	read, err := ParseBytes(opts.readCacheText)
	if err != nil {
		return nil, err
	}
	quota, err := ParseBytes(opts.quotaText)
	if err != nil {
		return nil, err
	}
	if disk < 0 || read < 0 || quota < 0 {
		return nil, fmt.Errorf("global resource budgets exceed supported capacity")
	}
	raw, err := ParseBytes(opts.writebackBytesText)
	if err != nil || raw < 0 {
		return nil, fmt.Errorf("invalid global raw cache budget %q", opts.writebackBytesText)
	}
	if raw == 0 {
		raw = disk / 5 * 4
	}
	var chunkBytes int64
	if opts.cacheRoot != "" && opts.writebackEnabled {
		chunkBytes, err = ParseBytes(opts.chunkSizeText)
		if err != nil || chunkBytes <= 0 {
			return nil, fmt.Errorf("invalid chunk size for namespace raw budgets %q", opts.chunkSizeText)
		}
		if raw <= 0 || raw >= disk {
			return nil, fmt.Errorf("global raw cache budget must be positive and less than the disk cache budget")
		}
	}
	workers := opts.workers
	if workers <= 0 {
		workers = 8
	}
	if workers > 4096 {
		return nil, fmt.Errorf("global background worker budget must be 1..4096")
	}
	sort.Slice(policies, func(i, j int) bool { return policies[i].ID < policies[j].ID })
	result := map[string]namespaceBudget{}
	var diskReserved, readReserved int64
	var diskWeight, readWeight uint64
	for _, p := range policies {
		if p.CacheBytes < 0 || p.ReadCacheBytes < 0 || p.QuotaBytes < 0 || p.Weight < 0 || p.Weight > 1000000 || p.Workers < 0 || p.Workers > 4096 || p.MaxInflight < 0 || p.MaxInflight > 65536 {
			return nil, fmt.Errorf("namespace %q has an invalid resource policy", p.Name)
		}
		w := p.Weight
		if w == 0 {
			w = 1
		}
		if p.CacheBytes > 0 {
			if p.CacheBytes > math.MaxInt64-diskReserved {
				return nil, fmt.Errorf("namespace disk cache reservations overflow")
			}
			diskReserved += p.CacheBytes
		} else {
			if uint64(w) > math.MaxUint64-diskWeight {
				return nil, fmt.Errorf("namespace disk cache weights overflow")
			}
			diskWeight += uint64(w)
		}
		if p.ReadCacheBytes > 0 {
			if p.ReadCacheBytes > math.MaxInt64-readReserved {
				return nil, fmt.Errorf("namespace read cache reservations overflow")
			}
			readReserved += p.ReadCacheBytes
		} else {
			if uint64(w) > math.MaxUint64-readWeight {
				return nil, fmt.Errorf("namespace read cache weights overflow")
			}
			readWeight += uint64(w)
		}
	}
	if diskReserved > disk || readReserved > read {
		return nil, fmt.Errorf("namespace cache reservations exceed global disk/read budgets")
	}
	for _, p := range policies {
		w := p.Weight
		if w == 0 {
			w = 1
		}
		b := namespaceBudget{disk: p.CacheBytes, read: p.ReadCacheBytes, quota: p.QuotaBytes, workers: p.Workers, weight: w, inflight: p.MaxInflight}
		if b.quota == 0 {
			b.quota = quota
		}
		if b.disk == 0 && diskWeight > 0 {
			b.disk = weightedBudget(disk-diskReserved, uint64(w), diskWeight)
		}
		if b.read == 0 && readWeight > 0 {
			b.read = weightedBudget(read-readReserved, uint64(w), readWeight)
		}
		if disk > 0 {
			b.raw = weightedBudget(raw, uint64(b.disk), uint64(disk))
		}
		if b.workers == 0 {
			b.workers = workers
		}
		if b.workers > workers {
			b.workers = workers
		}
		if b.inflight == 0 || b.inflight > 64 {
			b.inflight = 64
		}
		if b.disk <= 0 && opts.cacheRoot != "" {
			return nil, fmt.Errorf("namespace %q has no remaining disk cache reservation", p.Name)
		}
		if opts.cacheRoot != "" && opts.writebackEnabled && (b.raw < chunkBytes || b.raw >= b.disk) {
			return nil, fmt.Errorf("namespace %q raw cache reservation must hold one chunk and be less than its disk cache reservation", p.Name)
		}
		result[p.ID] = b
	}
	return result, nil
}

// Each weight is part of total, so the quotient fits the original budget even
// when the intermediate budget*weight would overflow int64.
func weightedBudget(budget int64, weight, total uint64) int64 {
	hi, lo := bits.Mul64(uint64(budget), weight)
	value, _ := bits.Div64(hi, lo, total)
	return int64(value)
}

func (a *accountCache) Policies() []clusterauth.NamespacePolicy {
	a.mu.RLock()
	defer a.mu.RUnlock()
	out := make([]clusterauth.NamespacePolicy, 0, len(a.policies))
	for _, p := range a.policies {
		out = append(out, p)
	}
	return out
}

func (s *namespaceServices) applyBudgets(ctx context.Context, budgets map[string]namespaceBudget, control, background *clusterfs.Admission) error {
	return s.Files.Quiesce(ctx, func() error {
		for id, b := range budgets {
			if err := control.Configure(id, b.weight, b.inflight); err != nil {
				return err
			}
			if err := background.Configure(id, b.weight, b.workers); err != nil {
				return err
			}
		}
		for id, runtime := range s.byID {
			b, ok := budgets[id]
			if !ok {
				return fmt.Errorf("catalog omitted active namespace %q", id)
			}
			if err := runtime.FileSystem.SetResourceLimits(b.quota, b.disk, b.read, b.raw); err != nil {
				return err
			}
		}
		return nil
	})
}
