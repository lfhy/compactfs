package files

import (
	"context"

	"github.com/lfhy/compactfs/fs/chunk"
)

func (s *Server) asyncCompactionEnabled() bool {
	return s != nil && s.cfg.Compactor != nil && s.cfg.Store != nil && s.cfg.FileSystem != nil && s.cfg.FileSystem.Format().Chunking == "fixed"
}

// enqueueCompaction is deliberately best effort. A dropped local hint is
// recovered by the worker's namespace scan; the direct mapping has already
// crossed its RF3 and metadata durability boundary before this call.
func (s *Server) enqueueCompaction(l *writeLease, refs []chunk.Ref) {
	if !s.asyncCompactionEnabled() || l == nil || l.file == nil || l.file.file == nil {
		return
	}
	inode := l.file.file.Inode()
	for index, ref := range refs {
		if ref.Codec != "raw" || ref.Hash == "" {
			continue
		}
		_ = s.cfg.Compactor.Enqueue(CompactTask{Inode: inode, Index: l.plan.Index + index, Ref: ref})
	}
}

func (s *Server) closeCompactor(ctx context.Context) error {
	if s == nil || s.cfg.Compactor == nil {
		return nil
	}
	return s.cfg.Compactor.Close(ctx)
}
