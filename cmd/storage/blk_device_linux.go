//go:build linux

package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lfhy/compactfs/export/blk"
	"golang.org/x/sys/unix"
)

func nbdDeviceName(name string) bool {
	if !strings.HasPrefix(name, "nbd") {
		return false
	}
	n, err := strconv.ParseUint(strings.TrimPrefix(name, "nbd"), 10, 32)
	return err == nil && name == "nbd"+strconv.FormatUint(n, 10)
}

func idleBlockDevice(device string) bool {
	sys := filepath.Join("/sys/class/block", filepath.Base(device))
	size, err := os.ReadFile(filepath.Join(sys, "size"))
	if err != nil || strings.TrimSpace(string(size)) != "0" {
		return false
	}
	if pid, err := os.ReadFile(filepath.Join(sys, "pid")); err == nil && strings.TrimSpace(string(pid)) != "0" && strings.TrimSpace(string(pid)) != "" {
		return false
	}
	holders, err := os.ReadDir(filepath.Join(sys, "holders"))
	return err == nil && len(holders) == 0
}

func claimBlockDevice(device string) (*os.File, error) {
	if err := os.MkdirAll("/run/compactfs", 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join("/run/compactfs", filepath.Base(device)+".lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, err
	}
	if !idleBlockDevice(device) {
		_ = f.Close()
		return nil, errors.New("NBD device is not idle")
	}
	return f, nil
}

func startBlockDevice(ctx context.Context, cfg blk.AttachConfig, size int64) (_ *blockDevice, result error) {
	if os.Geteuid() != 0 {
		return nil, errors.New("--device requires root for /dev and kernel NBD; omit --device to export without kernel attachment")
	}
	if !filepath.IsAbs(cfg.Device) || filepath.Dir(filepath.Clean(cfg.Device)) != "/dev" {
		return nil, errors.New("device must be directly under /dev, for example /dev/cpblk01")
	}
	alias := filepath.Clean(cfg.Device)
	var target string
	if nbdDeviceName(filepath.Base(alias)) {
		target = alias
	} else if st, err := os.Lstat(alias); err == nil {
		if st.Mode()&os.ModeSymlink == 0 {
			return nil, errors.New("device alias already exists and is not an NBD symlink")
		}
		target, err = filepath.EvalSymlinks(alias)
		if err != nil || filepath.Dir(target) != "/dev" || !nbdDeviceName(filepath.Base(target)) {
			return nil, errors.New("device alias already exists and does not resolve to /dev/nbdN")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if _, err := os.Stat("/sys/module/nbd"); errors.Is(err, os.ErrNotExist) {
		output, err := exec.CommandContext(ctx, "modprobe", "nbd", "nbds_max=16", "max_part=8").CombinedOutput()
		if err != nil {
			return nil, fmt.Errorf("load nbd kernel module: %w: %s", err, output)
		}
	}
	var candidates []string
	if target != "" {
		candidates = []string{target}
	} else {
		entries, err := os.ReadDir("/sys/class/block")
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			if nbdDeviceName(e.Name()) {
				candidates = append(candidates, filepath.Join("/dev", e.Name()))
			}
		}
		sort.Slice(candidates, func(i, j int) bool {
			a, _ := strconv.Atoi(strings.TrimPrefix(filepath.Base(candidates[i]), "nbd"))
			b, _ := strconv.Atoi(strings.TrimPrefix(filepath.Base(candidates[j]), "nbd"))
			return a < b
		})
	}
	var lease *os.File
	for _, candidate := range candidates {
		var err error
		lease, err = claimBlockDevice(candidate)
		if err == nil {
			target = candidate
			break
		}
	}
	if lease == nil {
		return nil, errors.New("no idle NBD device available; existing active devices are never replaced")
	}
	attachCtx, cancel := context.WithCancel(ctx)
	d := &blockDevice{path: alias, backing: target, cancel: cancel, done: make(chan struct{})}
	d.cleanup = func() { _ = lease.Close() }
	defer func() {
		if result != nil {
			d.Close()
		}
	}()
	cfg.Device = target
	go func() {
		d.err = blk.Attach(attachCtx, cfg)
		close(d.done)
	}()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	timeout := time.NewTimer(30 * time.Second)
	defer timeout.Stop()
	for {
		select {
		case <-d.done:
			return nil, fmt.Errorf("kernel NBD attach stopped during startup: %w", errors.Join(d.err, errors.New("attachment did not remain active")))
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timeout.C:
			return nil, errors.New("timed out waiting for kernel NBD attachment")
		case <-ticker.C:
		}
		sys := filepath.Join("/sys/class/block", filepath.Base(target))
		pid, err := os.ReadFile(filepath.Join(sys, "pid"))
		if err != nil {
			continue
		}
		// Linux records the owning thread. Accept only our own attachment.
		if _, err := os.Stat(filepath.Join("/proc/self/task", strings.TrimSpace(string(pid)))); err != nil {
			continue
		}
		sectors, err := os.ReadFile(filepath.Join(sys, "size"))
		if err != nil || strings.TrimSpace(string(sectors)) != strconv.FormatInt(size/512, 10) {
			continue
		}
		break
	}
	if alias != target {
		if _, err := os.Lstat(alias); errors.Is(err, os.ErrNotExist) {
			if err := os.Symlink(target, alias); err != nil {
				return nil, err
			}
		}
		owned, err := os.Lstat(alias)
		if err != nil {
			return nil, err
		}
		link, err := filepath.EvalSymlinks(alias)
		if err != nil || link != target || owned.Mode()&os.ModeSymlink == 0 {
			return nil, errors.New("device alias changed during attachment")
		}
		d.cleanup = func() { removeBlockAlias(alias, owned); _ = lease.Close() }
	}
	select {
	case <-d.done:
		return nil, errors.New("kernel NBD attachment ended while publishing device alias")
	default:
	}
	return d, nil
}
