package fuse

import (
	"context"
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
	// ReadDirPlusAuto lets the kernel choose plain records for name-only scans.
	// The default keeps attributes with directory entries, benefiting callers
	// which enumerate names first and then stat them in a separate pass.
	ReadDirPlusAuto bool
	// DirectIO bypasses the kernel data cache for local files. The default is
	// kernel cached, write-through I/O: FUSE must own the data modification path.
	// Remote storage always uses direct I/O, regardless of this setting.
	// Direct I/O mounts do not support shared mmap.
	DirectIO bool
	// UID/GID, when set, fix the ownership exposed by this mount, including
	// newly created entries. Nil preserves stored ownership and the creator's IDs.
	UID, GID *uint32
	// Masks remove rwx bits from replies, creation and chmod. Specific masks
	// combine with Umask; existing metadata is not rewritten by mounting.
	Umask, Fmask, Dmask uint32
	// Kernel permission checks are enabled by default, including with AllowOther.
	DisablePermissions bool
}

// Mount exports an existing storage engine. Stop the returned server before
// closing storage. Diagnostics are an optional, separately owned service.
func Mount(storage core.Access, mountpoint string, options Options) (*gofuse.Server, error) {
	if storage == nil || mountpoint == "" {
		return nil, errors.New("storage and mountpoint are required")
	}
	permissions, err := newPermissions(options)
	if err != nil {
		return nil, err
	}
	if storage.IsRemote() {
		options.AttrTTL = 0
	} else if options.AttrTTL <= 0 {
		options.AttrTTL = time.Second
	}
	entry, err := storage.GetAttr(context.Background(), 1)
	if err != nil {
		return nil, err
	}
	if entry.Kind != meta.KindDirectory {
		return nil, errors.New("storage root is not a directory")
	}
	mountOptions := options.Mount
	mountOptions.Options = append([]string(nil), mountOptions.Options...)
	// Reads never generate metadata writes; explicit utimens remains supported.
	mountOptions.Options = append(mountOptions.Options, "noatime")
	if !options.DisablePermissions {
		mountOptions.Options = append(mountOptions.Options, "default_permissions")
	}
	directIO := options.DirectIO || storage.IsRemote()
	applyDataCachePolicy(&mountOptions, directIO)
	applyDirectoryCachePolicy(&mountOptions, options.ReadDirPlusAuto)
	if mountOptions.MaxBackground == 0 {
		mountOptions.MaxBackground = 128
	}
	if mountOptions.MaxWrite == 0 {
		mountOptions.MaxWrite = 1 << 20
	}
	if mountOptions.MaxReadAhead == 0 {
		mountOptions.MaxReadAhead = mountOptions.MaxWrite
	}
	root := &Node{FS: storage, Entry: entry, attrTTL: options.AttrTTL, permissions: permissions, directIO: directIO}
	raw := fusefs.NewNodeFS(root, &fusefs.Options{
		MountOptions:    mountOptions,
		RootStableAttr:  &fusefs.StableAttr{Ino: 1, Mode: syscall.S_IFDIR},
		NullPermissions: true,
	})
	server, err := gofuse.NewServer(newRawFileSystem(raw, storage), mountpoint, &mountOptions)
	if err != nil {
		return nil, err
	}
	go server.Serve()
	if err := server.WaitMount(); err != nil {
		return nil, err
	}
	return server, nil
}

func applyDirectoryCachePolicy(options *gofuse.MountOptions, automatic bool) {
	// Let the kernel request attributes when it needs them and use dense plain
	// directory records for name-only scans. Without AUTO every directory read
	// uses PLUS and registers an inode lookup reference for every returned name.
	if automatic && !options.DisableReadDirPlus && options.DisabledCapabilities&gofuse.CAP_READDIRPLUS == 0 {
		options.ExtraCapabilities |= gofuse.CAP_READDIRPLUS_AUTO
	}
}

func applyDataCachePolicy(options *gofuse.MountOptions, directIO bool) {
	// Cached writes must reach core before an ordinary write is acknowledged.
	// Direct I/O and mappings must not form independent mutable-data views.
	// These invariants also apply to SDK callers supplying ExtraCapabilities.
	const disabled = gofuse.CAP_WRITEBACK_CACHE | gofuse.CAP_DIRECT_IO_ALLOW_MMAP
	options.ExtraCapabilities &^= disabled
	options.DisabledCapabilities |= disabled
	if directIO {
		options.ExtraCapabilities |= gofuse.CAP_ASYNC_DIO
	}
}
