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
	"strconv"
	"strings"
	"syscall"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/codec"
	cpfsfuse "github.com/lfhy/compactfs/export/fuse"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

type volumeIdentity struct {
	Kind                   string `json:"kind"`
	Root                   string `json:"root"`
	Source                 string `json:"source"`
	Engine                 string `json:"engine"`
	Mountpoint             string `json:"mountpoint"`
	ExclusiveMetadataCache bool   `json:"exclusive_metadata_cache"`
}

const volumeKind = "compactfs-xfstests-volume-v1"

func save(path string, value any) error {
	p, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".report-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(append(p, '\n'))
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	// Link publishes a complete report atomically and refuses replacement.
	return os.Link(f.Name(), path)
}

func mountFlags(options string, allowDev bool) (uintptr, error) {
	flags := uintptr(syscall.MS_NOSUID | syscall.MS_NODEV | syscall.MS_NOATIME)
	if allowDev {
		flags &^= syscall.MS_NODEV
	}
	for _, option := range strings.Split(options, ",") {
		switch option {
		case "", "defaults", "noatime", "allow_other", "default_permissions":
		case "ro":
			flags |= syscall.MS_RDONLY
		case "rw":
			flags &^= syscall.MS_RDONLY
		case "nosuid":
			flags |= syscall.MS_NOSUID
		case "suid":
			flags &^= syscall.MS_NOSUID
		case "nodev":
			flags |= syscall.MS_NODEV
		case "dev":
			flags &^= syscall.MS_NODEV
		case "noexec":
			flags |= syscall.MS_NOEXEC
		case "exec":
			flags &^= syscall.MS_NOEXEC
		case "sync":
			flags |= syscall.MS_SYNCHRONOUS
		case "async":
			flags &^= syscall.MS_SYNCHRONOUS
		case "dirsync":
			flags |= syscall.MS_DIRSYNC
		case "nodiratime":
			flags |= syscall.MS_NODIRATIME
		default:
			return 0, fmt.Errorf("harness: unsupported mount option %q (atime policies other than noatime and in-place remount are unsupported)", option)
		}
	}
	return flags, nil
}

func volumePaths(root, source, engine, target string, reuse, exclusiveMetadataCache bool) (volumeIdentity, error) {
	identity := volumeIdentity{Kind: volumeKind, Source: source, Engine: engine, ExclusiveMetadataCache: exclusiveMetadataCache}
	var err error
	root, err = filepath.Abs(root)
	if err != nil {
		return identity, err
	}
	if !reuse {
		if err = os.Mkdir(root, 0o755); err != nil {
			return identity, err
		}
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return identity, err
	}
	identity.Root = root
	if target == "" {
		target = filepath.Join(root, "mnt")
	}
	target, err = filepath.Abs(target)
	if err != nil {
		return identity, err
	}
	if reuse {
		var old volumeIdentity
		data, err := os.ReadFile(filepath.Join(root, "volume.json"))
		if err != nil {
			return identity, fmt.Errorf("harness: reuse requires an owned volume marker: %w", err)
		}
		if err = json.Unmarshal(data, &old); err != nil {
			return identity, err
		}
		target, err = filepath.EvalSymlinks(target)
		if err != nil {
			return identity, err
		}
		identity.Mountpoint = target
		if old != identity {
			return identity, errors.New("harness: source, engine, root, mountpoint or metadata cache policy differs from owned volume marker")
		}
	} else {
		if target == filepath.Join(root, "mnt") {
			if err = os.Mkdir(target, 0o755); err != nil {
				return identity, err
			}
		}
		target, err = filepath.EvalSymlinks(target)
		if err != nil {
			return identity, err
		}
		info, err := os.Stat(target)
		if err != nil || !info.IsDir() {
			return identity, errors.New("harness: mountpoint must be an existing directory")
		}
		contents, err := os.ReadDir(target)
		if err != nil || len(contents) != 0 {
			return identity, errors.New("harness: new mountpoint must be an empty directory")
		}
		identity.Mountpoint = target
	}
	return identity, nil
}

// Each successful owner keeps this lock through unmount, server join and core
// Close. A following mount waits for that drain before opening the same DB.
func lockVolume(root string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(root, "mount.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) || time.Now().After(deadline) {
			_ = f.Close()
			return nil, fmt.Errorf("harness: previous volume owner has not drained: %w", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func processStartTicks() (uint64, error) {
	data, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return 0, err
	}
	fields := strings.Fields(string(data)[strings.LastIndex(string(data), ")")+1:])
	if len(fields) < 20 {
		return 0, errors.New("invalid /proc/self/stat")
	}
	return strconv.ParseUint(fields[19], 10, 64)
}

func rejectMountedTarget(target string, mountinfo []byte) error {
	decode := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	for _, line := range strings.Split(string(mountinfo), "\n") {
		fields := strings.Fields(line)
		if len(fields) > 4 && decode.Replace(fields[4]) == target {
			return errors.New("harness: mountpoint is already mounted")
		}
	}
	return nil
}

const mountStatfsMaxAttempts = 8

// mountStatfs retries only the read-only mount verification. Mount itself and
// writes are never replayed; a stream of interrupts still fails before ready.
func mountStatfs(path string, statfs func(string, *syscall.Statfs_t) error) (syscall.Statfs_t, int, error) {
	for attempt := 1; attempt <= mountStatfsMaxAttempts; attempt++ {
		var mounted syscall.Statfs_t
		err := statfs(path, &mounted)
		if !errors.Is(err, syscall.EINTR) {
			return mounted, attempt, err
		}
	}
	return syscall.Statfs_t{}, mountStatfsMaxAttempts, fmt.Errorf("harness: statfs interrupted after %d attempts: %w", mountStatfsMaxAttempts, syscall.EINTR)
}

func run() (err error) {
	var root, source, engine, target, options, reportDir string
	var allowDev, reuse, exclusiveMetadataCache bool
	flag.StringVar(&root, "root", "", "new nonexistent volume directory")
	flag.StringVar(&source, "source", "", "unique FUSE source tag")
	flag.StringVar(&engine, "engine", "bbolt", "bbolt|pebble|native")
	flag.BoolVar(&reuse, "reuse", false, "reopen only a matching owned test volume after its previous mount drains")
	flag.StringVar(&target, "mountpoint", "", "existing external mountpoint, default root/mnt")
	flag.StringVar(&options, "mount-options", "", "explicit supported mount options; unsupported options fail")
	flag.StringVar(&reportDir, "report-dir", "", "new per-mount evidence directory; reuse defaults to a unique root/mounts child")
	flag.BoolVar(&allowDev, "allow-dev", false, "explicitly permit host device access in this isolated mount")
	flag.BoolVar(&exclusiveMetadataCache, "exclusive-metadata-cache", false, "explicitly enable local exclusive kernel metadata caching; no staging/history")
	flag.Parse()
	if flag.NArg() != 0 {
		return errors.New("harness: unexpected positional helper arguments")
	}
	if root == "" || source == "" || filepath.Base(source) != source || source == "." || source == ".." || (engine != meta.EngineBolt && engine != meta.EnginePebble && engine != meta.EngineNative) {
		return errors.New("need root, simple unique source tag and bbolt|pebble|native engine")
	}
	flags, err := mountFlags(options, allowDev)
	if err != nil {
		return err
	}
	identity, err := volumePaths(root, source, engine, target, reuse, exclusiveMetadataCache)
	if err != nil {
		return err
	}
	root, target = identity.Root, identity.Mountpoint
	mountinfo, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return err
	}
	if err = rejectMountedTarget(target, mountinfo); err != nil {
		return err
	}
	if reportDir == "" {
		if reuse {
			if err = os.MkdirAll(filepath.Join(root, "mounts"), 0o755); err != nil {
				return err
			}
			reportDir, err = os.MkdirTemp(filepath.Join(root, "mounts"), "mount-")
			if err != nil {
				return err
			}
		} else {
			reportDir = root
		}
	} else {
		reportDir, err = filepath.Abs(reportDir)
		if err != nil {
			return err
		}
		if err = os.Mkdir(reportDir, 0o755); err != nil {
			return err
		}
	}
	ticks, err := processStartTicks()
	if err != nil {
		return err
	}
	pgid, err := syscall.Getpgid(0)
	if err != nil {
		return err
	}
	namespace, err := os.Readlink("/proc/self/ns/mnt")
	if err != nil {
		return err
	}
	report := map[string]any{"completed": false, "pid": os.Getpid(), "process_start_ticks": ticks, "process_group": pgid, "mount_namespace": namespace, "source": source, "engine": engine, "root": root, "reuse": reuse, "report_dir": reportDir,
		"mount_options_requested": options, "argv": os.Args, "allow_dev": flags&syscall.MS_NODEV == 0,
		"exclusive_metadata_cache": exclusiveMetadataCache,
		"boundary":                 "production core and FUSE; raw4MiB, backend Sync, no staging/history/backup; unique plain fuse source; reuse preserves the owned volume"}
	defer func() {
		if err != nil {
			report["error"] = err.Error()
			report["completed"] = false
		}
		err = errors.Join(err, save(filepath.Join(reportDir, "helper-report.json"), report))
	}()
	owner, err := lockVolume(root)
	if err != nil {
		return err
	}
	defer owner.Close()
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
	if !reuse {
		if err = save(filepath.Join(root, "volume.json"), identity); err != nil {
			return err
		}
	}
	mountpoint := target
	// go-fuse supports a pre-mounted /dev/fd/N connection. Mounting that fd
	// ourselves lets fstests see plain FSTYP=fuse, instead of go-fuse's automatic
	// subtype, and gives this run a unique source without touching CLI mounts.
	fd, err := syscall.Open("/dev/fuse", syscall.O_RDWR|syscall.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	data := fmt.Sprintf("fd=%d,rootmode=40755,user_id=%d,group_id=%d,max_read=1048576,allow_other,default_permissions", fd, os.Getuid(), os.Getgid())
	deviceOption := "nodev"
	if flags&syscall.MS_NODEV == 0 {
		deviceOption = "dev"
	}
	report["mount_flags"] = flags
	report["device_option"] = deviceOption
	if err = syscall.Mount(source, mountpoint, "fuse", flags, data); err != nil {
		_ = syscall.Close(fd)
		return err
	}
	closeCore = false
	server, err := cpfsfuse.Mount(store, fmt.Sprintf("/dev/fd/%d", fd), cpfsfuse.Options{ExclusiveMetadataCache: exclusiveMetadataCache, Mount: gofuse.MountOptions{AllowOther: true, FsName: source, Options: []string{deviceOption}}})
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
	mounted, statfsAttempts, statfsErr := mountStatfs(mountpoint, syscall.Statfs)
	report["mount_statfs_attempts"] = statfsAttempts
	err = statfsErr
	if err == nil {
		report["actual_mount_flags"] = mounted.Flags
		const checked = syscall.MS_RDONLY | syscall.MS_NOSUID | syscall.MS_NODEV | syscall.MS_NOEXEC | syscall.MS_SYNCHRONOUS | syscall.MS_DIRSYNC | syscall.MS_NOATIME | syscall.MS_NODIRATIME
		if uintptr(mounted.Flags)&checked != flags&checked {
			err = fmt.Errorf("harness: kernel mount flags %#x differ from requested %#x", mounted.Flags, flags)
		}
	}
	if err == nil {
		err = save(filepath.Join(reportDir, "ready.json"), report)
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
