package files

import (
	"context"
	"math"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

const directReadBatchMaxPlans = 64

func (s *Server) directReadBatchEnabled() bool {
	return s != nil && s.cfg.Store != nil && s.cfg.FileSystem != nil && s.cfg.FileSystem.Format().Chunking == "fixed"
}

// directRead issues a read plan while only the caller's shared file mutex is
// pinned. Snapshotting the external file and resolving/signing every leaf can
// block on backend I/O; neither needs Server.mu after session and handle
// admission. Writers still use the state path because their lease map, plan
// table and write epoch must change under Server.mu.
func (s *Server) directRead(ctx context.Context, p cluster.Principal, q request, f *sharedFile) (reply, error) {
	if s.cfg.Store == nil {
		return failure(syscall.ENOSYS), nil
	}
	ef, ok := f.file.(externalFile)
	if !ok {
		return failure(syscall.ENOSYS), nil
	}
	cs := int64(s.cfg.FileSystem.ChunkSize())
	if cs < 1 || q.Size < 1 || q.Size > int64(s.cfg.MaxIO) {
		return failure(syscall.EINVAL), nil
	}
	if q.Offset < 0 || q.Offset > math.MaxInt64-q.Size || q.Offset/cs > math.MaxInt {
		return failure(syscall.EINVAL), nil
	}
	e, err := ef.ExternalSnapshot(ctx)
	if err != nil {
		return failure(err), nil
	}
	if q.Size > cs-q.Offset%cs {
		if !s.directReadBatchEnabled() || q.GrantFormat != directGrantFormat {
			return failure(syscall.EINVAL), nil
		}
		plans, err := s.makeDirectReadPlans(ctx, p, q, e)
		if err != nil {
			return failure(err), nil
		}
		return reply{DirectPlans: plans}, nil
	}
	dp, err := s.makeDirectPlan(ctx, p, q, f, e, false)
	if err != nil {
		return failure(err), nil
	}
	return reply{Direct: &dp}, nil
}

func (s *Server) makeDirectReadPlans(ctx context.Context, p cluster.Principal, q request, e meta.Entry) ([]directPlan, error) {
	cs := int64(s.cfg.FileSystem.ChunkSize())
	first := q.Offset / cs
	last := (q.Offset + q.Size - 1) / cs
	if last < first || last > math.MaxInt || last-first+1 > directReadBatchMaxPlans {
		return nil, syscall.E2BIG
	}
	version := core.ExternalVersion(e)
	expires := time.Now().Add(s.cfg.PlanTTL)
	plans := make([]directPlan, int(last-first+1))
	records := make([]clusterstore.Record, 0, len(plans))
	leafPlans := make([][]chunk.Ref, len(plans))
	for offset := first; offset <= last; offset++ {
		index := int(offset)
		plan := directPlan{GrantFormat: directGrantFormat, Version: version, Size: e.Size, Index: index, Leaves: make(map[string][]dataGrant), Expires: expires}
		if index < len(e.Chunks) && e.Chunks[index].Hash != "" {
			plan.Ref = toWire(e.Chunks[index])
			leaves, err := chunk.LeafRefs(e.Chunks[index])
			if err != nil {
				return nil, err
			}
			leafPlans[index-int(first)] = leaves
			for _, leaf := range leaves {
				record, err := s.cfg.Store.ResolveReference(ctx, leaf)
				if err != nil {
					return nil, err
				}
				records = append(records, record)
			}
		}
		plans[index-int(first)] = plan
	}
	if len(records) == 0 {
		return plans, nil
	}
	grants, err := s.readGrants(ctx, p, records, version, expires)
	if err != nil {
		return nil, err
	}
	for i, leaves := range leafPlans {
		for _, leaf := range leaves {
			plans[i].Leaves[leaf.Hash] = grants[leaf.Hash]
		}
	}
	return plans, nil
}
