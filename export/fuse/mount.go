package fuse

import (
	"errors"
	"syscall"
	"time"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// Options contains FUSE-specific settings. Shared storage options (chunking,
// caches, quota and backups) are configured with fs/option in core.New.
type Options struct {
	AttrTTL time.Duration
	Mount   gofuse.MountOptions
}

// Mount exports an existing storage engine. Stop the returned server before
// closing storage; storage owns writeback and its diagnostics server.
func Mount(storage *core.FileSystem, mountpoint string, options Options) (*gofuse.Server, error) {
	if storage == nil || mountpoint == "" {
		return nil, errors.New("storage and mountpoint are required")
	}
	if options.AttrTTL <= 0 {
		options.AttrTTL = time.Second
	}
	entry, err := storage.Namespace().Get(1)
	if err != nil {
		return nil, err
	}
	if entry.Kind != meta.KindDirectory {
		return nil, errors.New("storage root is not a directory")
	}
	mountOptions := options.Mount
	mountOptions.ExtraCapabilities |= gofuse.CAP_ASYNC_DIO
	if mountOptions.MaxBackground == 0 {
		mountOptions.MaxBackground = 128
	}
	if mountOptions.MaxWrite == 0 {
		mountOptions.MaxWrite = 1 << 20
	}
	if mountOptions.MaxReadAhead == 0 {
		mountOptions.MaxReadAhead = mountOptions.MaxWrite
	}
	root := &Node{FS: storage, Entry: entry, attrTTL: options.AttrTTL}
	raw := fusefs.NewNodeFS(root, &fusefs.Options{
		MountOptions:   mountOptions,
		RootStableAttr: &fusefs.StableAttr{Ino: 1, Mode: syscall.S_IFDIR},
	})
	server, err := gofuse.NewServer(newDirectoryBridge(raw, storage), mountpoint, &mountOptions)
	if err != nil {
		return nil, err
	}
	go server.Serve()
	if err := server.WaitMount(); err != nil {
		return nil, err
	}
	if err := storage.StartDiagnostics(mountpoint); err != nil {
		_ = server.Unmount()
		return nil, err
	}
	return server, nil
}
