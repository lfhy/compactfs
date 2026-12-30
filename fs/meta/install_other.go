//go:build !linux

package meta

import (
	"context"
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
		// 目录数据库必须通过平台的原子目录操作发布，不回退到覆盖式重命名。
		return installMetadataDirectory(stage, destination, replace)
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
