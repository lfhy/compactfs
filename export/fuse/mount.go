package fuse

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"syscall"
	"time"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

const defaultMaxWrite = 1 << 20

// negotiatedMaxWrite keeps an explicit caller limit authoritative. A zero
// limit means "use the adapter default"; for a remote Files client that
// default follows the immutable server MaxIO handshake. The kernel may still
// clamp the result to its FUSE page limit, and an unknown remote wrapper keeps
// the historical 1 MiB default.
func negotiatedMaxWrite(storage core.Access, requested int) int {
	if requested != 0 {
		return requested
	}
	if storage != nil && storage.IsRemote() {
		if provider, ok := storage.(interface{ RemoteMaxIO() int }); ok {
			maxIO := provider.RemoteMaxIO()
			if maxIO > 0 && maxIO <= 64<<20 {
				return maxIO
			}
		}
	}
	return defaultMaxWrite
}

// Options contains FUSE-specific settings. Shared storage options (chunking,
// caches, quota and backups) are configured with fs/option in core.New.
type Options struct {
	AttrTTL time.Duration
	Mount   gofuse.MountOptions
	// ReadDirPlusAuto lets the kernel choose plain records for name-only scans.
	// The default keeps attributes with directory entries, benefiting callers
	// which enumerate names first and then stat them in a separate pass.
	ReadDirPlusAuto bool
	// ExclusiveMetadataCache keeps local metadata in the kernel for an hour.
	// The caller guarantees that this mount is the only namespace/data writer,
	// with no external changes, history or staging. Mount enforces the latter
	// restrictions where they are exposed by Access. SDK callers opt in.
	ExclusiveMetadataCache bool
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
	if options.ExclusiveMetadataCache {
		if runtime.GOOS != "linux" {
			return nil, errors.New("exclusive metadata cache requires Linux attribute version fencing")
		}
		if storage.IsRemote() || options.DirectIO || storage.HasWriteback() {
			return nil, errors.New("exclusive metadata cache requires local cached I/O without staging")
		}
		if history, ok := storage.(interface{ HistoryEnabled() bool }); ok && history.HistoryEnabled() {
			return nil, errors.New("exclusive metadata cache does not support history")
		}
		options.AttrTTL = time.Hour
	}
	if storage.IsRemote() {
		// A remote Client may explicitly opt into bounded-stale metadata. Keep
		// the kernel's positive attribute/dentry leases aligned with that policy
		// while leaving strict clients at zero. An unknown wrapper is not proof
		// of a strict end-to-end client: its underlying client may still serve a
		// bounded-stale user-space cache with positive TTL. Reject it rather than
		// falsely labeling the mount strict. This does not enable FOPEN_CACHE_DIR
		// (directory page caching) and remote data remains DIRECT_IO.
		ttl, err := remoteMetadataTTL(storage)
		if err != nil {
			return nil, err
		}
		options.AttrTTL = ttl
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
	mountOptions.MaxWrite = negotiatedMaxWrite(storage, mountOptions.MaxWrite)
	if mountOptions.MaxReadAhead == 0 {
		mountOptions.MaxReadAhead = mountOptions.MaxWrite
	}
	var cache *exclusiveMetadataCache
	if options.ExclusiveMetadataCache {
		cache = newExclusiveMetadataCache(storage)
	}
	root := &Node{FS: storage, Entry: entry, attrTTL: options.AttrTTL, permissions: permissions, directIO: directIO, metadataCache: cache}
	nodeOptions := &fusefs.Options{
		MountOptions:    mountOptions,
		RootStableAttr:  &fusefs.StableAttr{Ino: 1, Mode: syscall.S_IFDIR},
		NullPermissions: true,
	}
	if options.ExclusiveMetadataCache {
		// A missing dentry is stable under the exclusive-writer contract. Keep
		// its negative result in the kernel for the same bounded lease as
		// positive attributes; ordinary mounts retain go-fuse's zero default.
		ttl := options.AttrTTL
		nodeOptions.NegativeTimeout = &ttl
	}
	raw := fusefs.NewNodeFS(root, nodeOptions)
	bridge := newRawFileSystem(raw, storage)
	bridge.metadataCache = cache
	if cache != nil {
		// This exact NewNodeFS assembly dispatches every rename to Node.Rename.
		// Do not infer this handoff from an optional interface on a raw wrapper.
		_, cache.renameAtNode = storage.(*core.FileSystem)
	}
	server, err := gofuse.NewServer(bridge, mountpoint, &mountOptions)
	if err != nil {
		return nil, err
	}
	go server.Serve()
	if err := server.WaitMount(); err != nil {
		return nil, err
	}
	return server, nil
}

// remoteMetadataTTL reads the explicit client-cache policy exposed by a remote
// Access. core.Access stays protocol-neutral: a wrapper that does not preserve
// this capability is rejected. Zero means no client metadata cache, not proof
// that an independently configured eventual server provides strict reads. The
// files client normalizes positive TTL to (0, 1m]; reject values outside that
// bound from custom implementations rather than creating an unbounded lease.
func remoteMetadataTTL(storage core.Access) (time.Duration, error) {
	if storage == nil || !storage.IsRemote() {
		return 0, nil
	}
	provider, ok := storage.(interface{ MetadataCacheTTL() time.Duration })
	if !ok {
		return 0, errors.New("remote storage must explicitly report MetadataCacheTTL (0 for uncached metadata queries)")
	}
	ttl := provider.MetadataCacheTTL()
	if ttl == 0 {
		return 0, nil
	}
	if ttl < 0 || ttl > time.Minute {
		return 0, fmt.Errorf("remote metadata cache TTL %s is outside (0, 1m]", ttl)
	}
	return ttl, nil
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
