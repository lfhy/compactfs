// Package disk provides local persistence primitives shared by metadata,
// backend objects, and the raw writeback cache.
package disk

import (
	"errors"
	"os"
	"path/filepath"
)

// MkdirAll creates a directory tree and syncs every new directory plus the
// first existing ancestor. Syncing a data file alone cannot persist the links
// of newly created parent directories.
func MkdirAll(name string, mode os.FileMode) error {
	absolute, err := filepath.Abs(name)
	if err != nil {
		return err
	}
	existing := absolute
	for {
		_, err := os.Stat(existing)
		if err == nil {
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		parent := filepath.Dir(existing)
		if parent == existing {
			return err
		}
		existing = parent
	}
	if err := os.MkdirAll(absolute, mode); err != nil {
		return err
	}
	for current := absolute; ; current = filepath.Dir(current) {
		if err := SyncDir(current); err != nil {
			return err
		}
		if current == existing {
			return nil
		}
	}
}

// SyncDir persists directory entries after creation or atomic rename.
func SyncDir(name string) error {
	dir, err := os.Open(name)
	if err != nil {
		return err
	}
	if err := dir.Sync(); err != nil {
		_ = dir.Close()
		return err
	}
	return dir.Close()
}
