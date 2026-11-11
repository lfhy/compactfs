//go:build !linux

package backend

import "context"

func (b *Local) StorageSpace(ctx context.Context) ([]Space, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, ErrNotSupported
}
