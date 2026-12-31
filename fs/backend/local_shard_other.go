//go:build !linux && !darwin

package backend

import "context"

// 没有验证基于父目录描述符的删除能力时，不回退到按路径递归删除。
func (*Local) PruneEmptyShardLeaves(context.Context, string) (int, error) { return 0, ErrNotSupported }
