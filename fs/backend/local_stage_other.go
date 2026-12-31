//go:build !linux

package backend

import "os"

// 其他平台保留同目录命名暂存与原子链接。
func openUnnamedStage(string) (*os.File, *os.File, error) { return nil, nil, nil }
