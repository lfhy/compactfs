//go:build !linux

package backend

import (
	"errors"
	"fmt"
	"os"
)

// 某些平台的硬链接操作会跟随源文件名上的符号链接。退回路径导入前先检查源目录项，
// 保留稍后对临时链接与已打开文件的 SameFile 校验。无法导入时上层仍可从原句柄流式复制。
func linkOpenFile(source *os.File, _ string) (bool, error) {
	info, err := os.Lstat(source.Name())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || unsupportedLink(err) {
			return true, fmt.Errorf("%w: %v", ErrNotSupported, err)
		}
		return true, err
	}
	if !info.Mode().IsRegular() {
		return true, fmt.Errorf("%w: import pathname must name a regular file", ErrNotSupported)
	}
	return false, nil
}
