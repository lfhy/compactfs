//go:build !linux && !darwin

package backend

import "context"

// 其余平台尚无可验证的物理容量池信息，保持显式不支持。
func (b *Local) StorageSpace(ctx context.Context) ([]Space, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, ErrNotSupported
}
