package storage

import (
	"context"
	"os"
	"sync"
)

// blockDevice owns a kernel attachment for the lifetime of its export daemon.
type blockDevice struct {
	path, backing string
	done          chan struct{}
	err           error
	cancel        context.CancelFunc
	cleanup       func()
	once          sync.Once
}

func (d *blockDevice) Close() {
	d.once.Do(func() {
		d.cancel()
		<-d.done
		if d.cleanup != nil {
			d.cleanup()
		}
	})
}

// Only unlink the alias this daemon published, even if someone replaces it.
func removeBlockAlias(path string, owned os.FileInfo) {
	if st, err := os.Lstat(path); err == nil && os.SameFile(st, owned) {
		_ = os.Remove(path)
	}
}
