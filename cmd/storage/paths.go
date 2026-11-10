// Package storage binds shared CLI storage configuration and constructs owned runtimes.
package storage

import (
	"path/filepath"

	"github.com/lfhy/compactfs/conf"
)

// DefaultPaths returns local backend, metadata and cache defaults for the current user.
func DefaultPaths() (backendPath, metadataPath, cacheRoot string, err error) {
	configPath, err := conf.DefaultPath()
	if err != nil {
		return "", "", "", err
	}
	root := filepath.Dir(configPath)
	return filepath.Join(root, "backend"), filepath.Join(root, "metadata.db"), filepath.Join(root, "cache"), nil
}
