//go:build ignore

// SPDX-License-Identifier: MIT
// Mount the production SDK with a unique source for isolated fstests runs.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"syscall"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/codec"
	cpfsfuse "github.com/lfhy/compactfs/export/fuse"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func save(path string, value any) error {
	p, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(p, '\n'), 0o600)
}

func run() (err error) {
	var root, source, engine string
	var allowDev bool
	flag.StringVar(&root, "root", "", "new nonexistent volume directory")
	flag.StringVar(&source, "source", "", "unique FUSE source tag")
	flag.StringVar(&engine, "engine", "bbolt", "bbolt|pebble")
	flag.BoolVar(&allowDev, "allow-dev", false, "explicitly permit host device access in this isolated mount")
	flag.Parse()
	if root == "" || source == "" || filepath.Base(source) != source || (engine != "bbolt" && engine != "pebble") {
		return errors.New("need root, simple unique source tag and bbolt|pebble engine")
	}
	root, err = filepath.Abs(root)
	if err != nil {
		return err
	}
	if err = os.Mkdir(root, 0o755); err != nil {
		return err
	}
	report := map[string]any{"completed": false, "pid": os.Getpid(), "source": source, "engine": engine, "root": root, "allow_dev": allowDev,
		"boundary": "production core and FUSE; raw4MiB, backend Sync, no staging/history/backup; pre-mounted /dev/fuse FD uses a unique source and plain fuse type for upstream fstests"}
	defer func() {
		if err != nil {
			report["error"] = err.Error()
			report["completed"] = false
		}
		err = errors.Join(err, save(filepath.Join(root, "helper-report.json"), report))
	}()
	if info, ok := debug.ReadBuildInfo(); ok {
		report["build_info"] = info.String()
	}
	if exe, e := os.Executable(); e == nil {
		f, e := os.Open(exe)
		if e != nil {
			return e
		}
		h := sha256.New()
		_, e = io.Copy(h, f)
		err = errors.Join(e, f.Close())
		if err != nil {
			return err
		}
		report["binary_sha256"] = hex.EncodeToString(h.Sum(nil))
	}
	objects, err := backend.NewLocal(filepath.Join(root, "backend"))
	if err != nil {
		return err
	}
	store, err := core.New(option.Config{Metadata: &meta.Options{Path: filepath.Join(root, "metadata"), Engine: engine}, Chunks: &chunk.Store{Backend: objects, Codec: codec.Raw{}}},
		option.WithChunkSize(4<<20), option.WithWorkers(4), option.WithWriteQueue(32), option.WithSyncBackend(true),
		option.WithRead(option.ReadConfig{CacheBytes: 32 << 20, Workers: 4, Ahead: 0}))
	if err != nil {
		return err
	}
	closeCore := true
	defer func() {
		if closeCore {
			err = errors.Join(err, store.Close())
		}
	}()
	mountpoint := filepath.Join(root, "mnt")
	if err = os.Mkdir(mountpoint, 0o755); err != nil {
		return err
	}
	// go-fuse supports a pre-mounted /dev/fd/N connection. Mounting that fd
	// ourselves lets fstests see plain FSTYP=fuse, instead of go-fuse's automatic
	// subtype, and gives this run a unique source without touching CLI mounts.
	fd, err := syscall.Open("/dev/fuse", syscall.O_RDWR|syscall.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	data := fmt.Sprintf("fd=%d,rootmode=40755,user_id=%d,group_id=%d,max_read=1048576,allow_other,default_permissions", fd, os.Getuid(), os.Getgid())
	mountFlags := uintptr(syscall.MS_NOSUID | syscall.MS_NODEV | syscall.MS_NOATIME)
	deviceOption := "nodev"
	if allowDev {
		mountFlags &^= syscall.MS_NODEV
		deviceOption = "dev"
	}
	report["mount_flags"] = mountFlags
	report["device_option"] = deviceOption
	if err = syscall.Mount(source, mountpoint, "fuse", mountFlags, data); err != nil {
		_ = syscall.Close(fd)
		return err
	}
	closeCore = false
	server, err := cpfsfuse.Mount(store, fmt.Sprintf("/dev/fd/%d", fd), cpfsfuse.Options{Mount: gofuse.MountOptions{AllowOther: true, FsName: source, Options: []string{deviceOption}}})
	if err != nil {
		// The pre-mounted fd has been handed to go-fuse, which closes it on
		// initialization failure. Never close the numeric fd again: it may
		// already have been reused. Process exit reclaims any pre-handoff fd
		// if validation failed before go-fuse accepted it.
		if e := syscall.Unmount(mountpoint, 0); e != nil {
			return errors.Join(err, e)
		}
		closeCore = true
		return err
	}
	report["mountpoint"] = mountpoint
	report["ready"] = true
	var mounted syscall.Statfs_t
	if err = syscall.Statfs(mountpoint, &mounted); err == nil {
		report["actual_mount_flags"] = mounted.Flags
		if (mounted.Flags&syscall.MS_NODEV != 0) == allowDev {
			err = errors.New("kernel device policy differs from --allow-dev")
		}
	}
	if err == nil {
		err = save(filepath.Join(root, "ready.json"), report)
	}
	if err != nil {
		if e := syscall.Unmount(mountpoint, 0); e != nil {
			return errors.Join(err, e)
		}
		server.Wait()
		closeCore = true
		return err
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	done := make(chan struct{})
	go func() { server.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		if err = syscall.Unmount(mountpoint, 0); err != nil {
			return err
		}
		<-done
	}
	closeCore = true
	// Close drains released handles and synchronizes this non-staging engine;
	// FileSystem.Sync is the distinct raw-cache/backend API, unused here.
	err = store.Close()
	closeCore = false
	if err != nil {
		return err
	}
	report["final_stats"] = store.StatsSnapshot()
	report["completed"] = true
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
