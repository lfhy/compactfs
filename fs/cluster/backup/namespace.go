package backup

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/lfhy/compactfs/fs/chunk"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
)

// NamespaceSource filters an already coordinated checkpoint before upload. The
// underlying Source must quiesce files, drain backend and cross the authority
// barrier exactly as for full backups. Full intermediate images stay private
// and are removed with the caller's checkpoint temporary directory.
func NamespaceSource(source Source, namespaceID string) Source {
	return namespaceSource(source, namespaceID, clusterstore.SnapshotLimits{})
}
func namespaceSource(source Source, namespaceID string, limits clusterstore.SnapshotLimits) Source {
	return SourceFunc(func(ctx context.Context, directory string) (Checkpoint, error) {
		if source == nil {
			return Checkpoint{}, errors.New("coordinated checkpoint source required")
		}
		c, err := source.Capture(ctx, directory)
		if err != nil {
			return c, err
		}
		if c.Header.Scope != nil {
			return c, errors.New("cannot select an already selected checkpoint")
		}
		var selected *Namespace
		for _, ns := range c.Header.Namespaces {
			if ns.ID == namespaceID {
				copy := ns
				selected = &copy
				break
			}
		}
		if len(c.Header.Namespaces) == 0 && namespaceID == "" {
			selected = &Namespace{VolumeID: c.Header.VolumeID, Format: c.Header.Format}
		}
		if selected == nil {
			return c, errors.New("namespace not present in coordinated checkpoint")
		}
		names := filepath.Join(directory, "namespace-selected.db")
		placement := filepath.Join(directory, "placement-selected.db")
		if _, err = meta.ExportNamespaceImage(ctx, c.NamespacePath, namespaceID, names); err != nil {
			return c, err
		}
		if err = clusterstore.ExportNamespaceSnapshot(ctx, c.PlacementPath, namespaceID, placement, limits); err != nil {
			return c, err
		}
		c.Header.Scope = selected
		c.Header.Namespaces = nil
		c.Header.VolumeID = selected.VolumeID
		c.Header.Format = selected.Format
		c.NamespacePath, c.PlacementPath, c.AuthorityPath = names, placement, ""
		return c, nil
	})
}

func (s Store) CreateNamespace(ctx context.Context, source Source, namespaceID string) (Info, error) {
	s, err := s.normalized()
	if err != nil {
		return Info{}, err
	}
	return s.Create(ctx, namespaceSource(source, namespaceID, clusterstore.SnapshotLimits{MaxBytes: s.MaxImageBytes, MaxRecords: s.MaxObjects}))
}

func (s Store) validateNamespaceLocal(ctx context.Context, c Checkpoint) ([]ObjectRoot, error) {
	if err := c.Header.Validate(); err != nil {
		return nil, err
	}
	scope := c.Header.Scope
	if scope == nil {
		return nil, errors.New("selected namespace checkpoint required")
	}
	inspection, err := meta.InspectBoltFile(ctx, c.NamespacePath)
	if err != nil {
		return nil, err
	}
	if inspection.VolumeID != scope.VolumeID || inspection.Format != scope.Format || inspection.StagedChunks != 0 {
		return nil, errors.New("selected namespace identity differs or contains local raw dependencies")
	}
	placement, err := clusterstore.CheckSnapshot(ctx, c.PlacementPath, clusterstore.SnapshotLimits{MaxBytes: s.MaxImageBytes, MaxRecords: s.MaxObjects})
	if err != nil {
		return nil, err
	}
	if placement.AppliedSequence != c.Header.DomainApplied["placement"] {
		return nil, errors.New("selected placement image differs from checkpoint watermark")
	}
	roots := make([]ObjectRoot, 0)
	keys := make(map[string]int)
	err = clusterstore.WalkSnapshotRecords(ctx, c.PlacementPath, clusterstore.SnapshotLimits{MaxBytes: s.MaxImageBytes, MaxRecords: s.MaxObjects}, func(key string, record clusterstore.Record) error {
		id, logical, err := clusterstore.UnscopeKey(key)
		expected, keyErr := chunk.Key(record.Descriptor.RawHash)
		if err != nil || keyErr != nil || id != scope.ID || record.Descriptor.NamespaceID != scope.ID || logical != expected {
			return errors.New("selected placement contains another namespace or invalid key")
		}
		keys[key] = len(roots)
		roots = append(roots, ObjectRoot{Key: key, Record: record})
		return nil
	})
	if err != nil {
		return nil, err
	}
	needed := make(map[string]bool)
	for _, ref := range inspection.References {
		logical, err := chunk.Key(ref.Hash)
		if err != nil {
			return nil, err
		}
		key, err := clusterstore.ScopedKey(scope.ID, logical)
		if err != nil {
			return nil, err
		}
		index, ok := keys[key]
		if !ok {
			return nil, fmt.Errorf("selected namespace reference is absent from placement: %s", ref.Hash)
		}
		needed[key] = true
		d := roots[index].Record.Descriptor
		if d.RawHash != ref.Hash || d.RawSize != ref.RawSize || d.EncodedSize != ref.StoredSize || d.Codec != ref.Codec {
			return nil, errors.New("selected namespace reference differs from placement")
		}
	}
	return referencedRoots(roots, needed), nil
}
