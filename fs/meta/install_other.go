//go:build !linux

package meta

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/lfhy/compactfs/utils"
)

func installMetadata(stage, destination string, replace bool) (string, bool, error) {
	info, err := os.Stat(stage)
	if err != nil {
		return "", false, err
	}
	if info.IsDir() {
		return "", false, errors.New("atomic directory database installation currently requires Linux")
	}
	if replace {
		previous, err := installBoltFile(context.Background(), stage, destination, "pre-rebuild")
		return previous, err == nil, err
	}
	if err := os.Link(stage, destination); err != nil {
		return "", false, err
	}
	return "", true, utils.SyncDir(filepath.Dir(destination))
}
