package core

import (
	"context"
	"errors"
	"strings"
	"syscall"

	"github.com/lfhy/compactfs/fs/meta"
)

const MaxSymlinkTraversals = 40

// PathOptions controls only the final component; intermediate symlinks always
// resolve. Relative paths and absolute targets are rooted in this Access volume.
type PathOptions struct {
	FollowFinal bool
	// AllowMissingFinal returns the resolved parent/name for file creation.
	// A missing intermediate component remains ENOENT.
	AllowMissingFinal bool
}

type PathResult struct {
	Entry   meta.Entry
	Parent  uint64
	Name    string
	Missing bool
}

// ResolvePath walks components in order. Cleaning link/.. before looking up the
// link would resolve against the wrong parent, so lexical path.Clean is avoided.
// Each lookup observes the authoritative namespace; the whole walk is not an
// atomic transaction across concurrent renames.
func ResolvePath(ctx context.Context, storage Access, name string, options PathOptions) (PathResult, error) {
	if name == "" {
		return PathResult{}, syscall.ENOENT
	}
	if strings.IndexByte(name, 0) >= 0 {
		return PathResult{}, syscall.EINVAL
	}
	entry, err := storage.GetAttr(ctx, 1)
	if err != nil {
		return PathResult{}, err
	}
	components := pathComponents(name)
	directory := strings.HasSuffix(name, "/")
	traversals := 0
	lastParent, lastName := entry.Parent, entry.Name
	for len(components) > 0 {
		if err := ctx.Err(); err != nil {
			return PathResult{}, err
		}
		if entry.Kind != meta.KindDirectory {
			return PathResult{}, syscall.ENOTDIR
		}
		component := components[0]
		components = components[1:]
		parent := entry.Inode
		next, lookupErr := storage.Lookup(ctx, parent, component)
		if lookupErr != nil {
			if options.AllowMissingFinal && len(components) == 0 && !directory && errors.Is(lookupErr, meta.ErrNotFound) {
				return PathResult{Parent: parent, Name: component, Missing: true}, nil
			}
			return PathResult{}, lookupErr
		}
		if next.Kind == meta.KindSymlink && (len(components) > 0 || options.FollowFinal) {
			traversals++
			if traversals > MaxSymlinkTraversals {
				return PathResult{}, syscall.ELOOP
			}
			target, err := storage.Readlink(ctx, next.Inode)
			if err != nil {
				return PathResult{}, err
			}
			if target == "" {
				return PathResult{}, syscall.ENOENT
			}
			if len(components) == 0 && strings.HasSuffix(target, "/") {
				directory = true
			}
			if strings.HasPrefix(target, "/") {
				entry, err = storage.GetAttr(ctx, 1)
				lastParent, lastName = entry.Parent, entry.Name
				if err != nil {
					return PathResult{}, err
				}
			}
			components = append(pathComponents(target), components...)
			continue
		}
		entry = next
		lastParent, lastName = parent, component
	}
	if directory && entry.Kind != meta.KindDirectory {
		return PathResult{}, syscall.ENOTDIR
	}
	entry.Parent, entry.Name = lastParent, lastName
	return PathResult{Entry: entry, Parent: lastParent, Name: lastName}, nil
}

func pathComponents(name string) []string {
	var result []string
	for _, component := range strings.Split(name, "/") {
		if component != "" {
			result = append(result, component)
		}
	}
	return result
}
