package server

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// rejectServerPathSymlinks rejects an existing symlink in the final path
// component or any ancestor. Missing components remain valid because callers
// may be preparing a new operator-owned input file.
func rejectServerPathSymlinks(path string) error {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return fmt.Errorf("resolve path %s: %v", path, err)
	}
	for current := filepath.Clean(absolute); ; current = filepath.Dir(current) {
		info, statErr := os.Lstat(current)
		if statErr == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("path component %s is a symlink", current)
			}
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return fmt.Errorf("inspect path component %s: %v", current, statErr)
		}
		parent := filepath.Dir(current)
		if parent == current {
			return nil
		}
	}
}
