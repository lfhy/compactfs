package backend

import (
	"context"
	"errors"
	"fmt"
)

// Space describes one backing filesystem, not the logical size of its objects.
// ID identifies the same space across directory and Prefix views. Bytes include
// other users of that filesystem; AvailableBytes excludes reserved free space.
type Space struct {
	ID                                    string
	TotalBytes, FreeBytes, AvailableBytes uint64
	Files, FreeFiles                      uint64
}

// SpaceReporter optionally reports all backing filesystems as an owned snapshot.
// Unknown or incomplete capacity must return ErrNotSupported or an error rather
// than a successful partial list. Querying space does not scan or sync objects.
type SpaceReporter interface {
	StorageSpace(context.Context) ([]Space, error)
}

func (s Space) validate() error {
	if s.ID == "" || s.FreeBytes > s.TotalBytes || s.AvailableBytes > s.FreeBytes || s.FreeFiles > s.Files {
		return errors.New("invalid backing filesystem space")
	}
	return nil
}

func (p Prefix) StorageSpace(ctx context.Context) ([]Space, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	reporter, ok := p.Base.(SpaceReporter)
	if !ok {
		return nil, ErrNotSupported
	}
	spaces, err := reporter.StorageSpace(ctx)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return spaces, nil
}

// StorageSpace reports the distinct physical filesystems behind RAID0 members.
// It does not predict compression/deduplication gains, placement balance or
// metadata/spool limits. Mirror and parity layouts need different accounting.
func (a *Array) StorageSpace(ctx context.Context) ([]Space, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a.options.Level != "raid0" {
		return nil, fmt.Errorf("%w: space reporting for %s array", ErrNotSupported, a.options.Level)
	}
	var result []Space
	seen := make(map[string]int)
	for _, member := range a.options.Members {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		reporter, ok := member.Backend.(SpaceReporter)
		if !ok {
			return nil, fmt.Errorf("%w: member %s has unknown capacity", ErrNotSupported, member.ID)
		}
		spaces, err := reporter.StorageSpace(ctx)
		if err != nil {
			return nil, fmt.Errorf("member %s space: %w", member.ID, err)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(spaces) == 0 {
			return nil, fmt.Errorf("%w: member %s has unknown capacity", ErrNotSupported, member.ID)
		}
		for _, space := range spaces {
			if err := space.validate(); err != nil {
				return nil, fmt.Errorf("member %s space: %w", member.ID, err)
			}
			if index, ok := seen[space.ID]; ok {
				// Separate queries of one filesystem may straddle allocations or
				// a resize. Keep a conservative sample instead of counting it twice.
				old := &result[index]
				old.TotalBytes = min(old.TotalBytes, space.TotalBytes)
				old.FreeBytes = min(old.FreeBytes, space.FreeBytes)
				old.AvailableBytes = min(old.AvailableBytes, space.AvailableBytes)
				old.Files = min(old.Files, space.Files)
				old.FreeFiles = min(old.FreeFiles, space.FreeFiles)
				continue
			}
			seen[space.ID] = len(result)
			result = append(result, space)
		}
	}
	return result, nil
}

var _ SpaceReporter = (*Local)(nil)
var _ SpaceReporter = Prefix{}
var _ SpaceReporter = (*Array)(nil)
