//go:build darwin

package meta

import (
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/utils"
	"golang.org/x/sys/unix"
)

// 全新的目录必须排他发布。只有显式重建且目标为已有目录时才交换两者。
// 卷不支持所需操作时直接报告错误，不能用先移走旧库的流程模拟交换。
func installMetadataDirectory(stage, destination string, replace bool) (string, bool, error) {
	if replace {
		info, err := os.Lstat(destination)
		switch {
		case err == nil:
			if !info.IsDir() {
				return "", false, errors.New("metadata destination must be a directory")
			}
			next := destination + ".pre-rebuild-" + time.Now().UTC().Format("20060102T150405.000000000")
			return swapMetadataDirectory(stage, destination, next)
		case !errors.Is(err, os.ErrNotExist):
			return "", false, err
		}
	}
	if err := unix.RenamexNp(stage, destination, unix.RENAME_EXCL); err != nil {
		return "", false, err
	}
	return "", true, syncMetadataDirectories(stage, destination)
}

// 交换成功后不能再把 stage 当成临时库清除。旧库改名失败时保留其实际位置，
// 让上层在返回错误的同时分清已经发布的新库与仍可找回的旧库。
func swapMetadataDirectory(stage, destination, previous string) (string, bool, error) {
	if err := unix.RenamexNp(stage, destination, unix.RENAME_SWAP); err != nil {
		return "", false, err
	}
	if err := unix.RenamexNp(stage, previous, unix.RENAME_EXCL); err != nil {
		return stage, true, errors.Join(err, syncMetadataDirectories(stage, destination))
	}
	return previous, true, syncMetadataDirectories(stage, destination)
}

// 发布和交换会同时修改暂存父目录与最终父目录，两个同步结果都必须检查。
func syncMetadataDirectories(stage, destination string) error {
	return errors.Join(utils.SyncDir(filepath.Dir(stage)), utils.SyncDir(filepath.Dir(destination)))
}
