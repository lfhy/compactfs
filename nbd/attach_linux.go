//go:build linux

package nbd

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const (
	nbdSetSock       = 0xab00
	nbdSetBlockSize  = 0xab01
	nbdDoIt          = 0xab03
	nbdClearSock     = 0xab04
	nbdClearQueue    = 0xab05
	nbdSetSizeBlocks = 0xab07
	nbdDisconnect    = 0xab08
	nbdSetTimeout    = 0xab09
	nbdSetFlags      = 0xab0a
)

func ioctl(fd, request, arg uintptr) error {
	_, _, err := unix.Syscall(unix.SYS_IOCTL, fd, request, arg)
	if err != 0 {
		return err
	}
	return nil
}

func openDevice(path string, exclusive bool) (*os.File, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return nil, err
	}
	path = resolved
	name := filepath.Base(path)
	if !strings.HasPrefix(name, "nbd") {
		return nil, errors.New("device must be a Linux /dev/nbdN block device")
	}
	if _, err := strconv.ParseUint(strings.TrimPrefix(name, "nbd"), 10, 32); err != nil {
		return nil, errors.New("device must be /dev/nbdN")
	}
	flags := os.O_RDWR
	if exclusive {
		flags |= unix.O_EXCL
	}
	f, err := os.OpenFile(path, flags, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s (load the nbd kernel module first): %w", path, err)
	}
	st, err := f.Stat()
	if err != nil || st.Mode()&os.ModeDevice == 0 || st.Mode()&os.ModeCharDevice != 0 {
		_ = f.Close()
		return nil, errors.New("NBD path is not a block device")
	}
	return f, nil
}

// Attach negotiates in userspace and hands connected sockets to Linux NBD.
// It runs in the foreground until Detach or context cancellation. It neither
// formats nor mounts the block device and does not require cgo or nbd-client.
func Attach(ctx context.Context, cfg AttachConfig) error {
	// The legacy Linux ioctl API records current (task_struct), not the
	// process ID, at NBD_SET_SOCK. All setup ioctls and NBD_DO_IT must run on
	// that same OS thread even when Go migrates other goroutines.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if cfg.Connections == 0 {
		cfg.Connections = 4
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 120 * time.Second
	}
	if cfg.Connections < 1 || cfg.Connections > 16 || cfg.Timeout < time.Second {
		return errors.New("invalid NBD connection count or timeout")
	}
	resolved, err := filepath.EvalSymlinks(cfg.Device)
	if err != nil {
		return err
	}
	cfg.Device = resolved
	if pid, err := os.ReadFile(filepath.Join("/sys/class/block", filepath.Base(cfg.Device), "pid")); err == nil && strings.TrimSpace(string(pid)) != "" && strings.TrimSpace(string(pid)) != "0" {
		return errors.New("NBD device is already connected")
	}
	device, err := openDevice(cfg.Device, false)
	if err != nil {
		return err
	}
	defer device.Close()
	var clients []*Client
	var sockets []*os.File
	defer func() {
		for _, f := range sockets {
			_ = f.Close()
		}
		for _, c := range clients {
			_ = c.Close()
		}
	}()
	var info ExportInfo
	owned := false
	defer func() {
		if owned {
			_ = ioctl(device.Fd(), nbdClearQueue, 0)
			_ = ioctl(device.Fd(), nbdClearSock, 0)
		}
	}()
	for i := 0; i < cfg.Connections; i++ {
		client, err := Dial(ctx, cfg.Network, cfg.Address, cfg.Export)
		if err != nil {
			return err
		}
		clients = append(clients, client)
		if i == 0 {
			info = client.Info()
			if cfg.Connections > 1 && info.Flags&FlagMultiConn == 0 {
				return errors.New("server does not support multiple NBD connections")
			}
			if info.MinimumBlock > 512 {
				return errors.New("server minimum block size exceeds 512 bytes")
			}
		} else if client.Info() != info {
			return errors.New("NBD geometry changed between connections")
		}
		var socket *os.File
		switch c := client.conn.(type) {
		case *net.UnixConn:
			socket, err = c.File()
		case *net.TCPConn:
			socket, err = c.File()
		default:
			err = errors.New("NBD kernel attach needs TCP or Unix socket")
		}
		if err != nil {
			return err
		}
		sockets = append(sockets, socket)
		if err = ioctl(device.Fd(), nbdSetSock, socket.Fd()); err != nil {
			return fmt.Errorf("NBD_SET_SOCK: %w", err)
		}
		owned = true
	}
	for _, op := range []struct{ request, value uintptr }{{nbdSetBlockSize, 512}, {nbdSetSizeBlocks, uintptr(info.Size / 512)}, {nbdSetTimeout, uintptr(cfg.Timeout / time.Second)}, {nbdSetFlags, uintptr(info.Flags)}} {
		if err := ioctl(device.Fd(), op.request, op.value); err != nil {
			return fmt.Errorf("configure NBD ioctl %#x: %w", op.request, err)
		}
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { _ = ioctl(device.Fd(), nbdDisconnect, 0); close(done) })
	defer func() {
		if !stop() {
			<-done
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	err = ioctl(device.Fd(), nbdDoIt, 0)
	if ctx.Err() != nil || errors.Is(err, unix.EPIPE) || errors.Is(err, unix.ECONNRESET) {
		return nil
	}
	return err
}

// Detach refuses mounted/in-use devices through an exclusive block open. It
// flushes before asking the kernel to disconnect the existing connection.
func Detach(devicePath string) error {
	device, err := openDevice(devicePath, true)
	if err != nil {
		return err
	}
	defer device.Close()
	if err := device.Sync(); err != nil {
		return fmt.Errorf("flush block device: %w", err)
	}
	if err := ioctl(device.Fd(), nbdDisconnect, 0); err != nil {
		return err
	}
	// Drop our own config reference before waiting for the owner to finish
	// NBD_DO_IT and clear its sockets. Returning earlier races an immediate
	// subsequent attach against the old kernel configuration.
	if err := device.Close(); err != nil {
		return err
	}
	pidPath := filepath.Join("/sys/class/block", filepath.Base(device.Name()), "pid")
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(pidPath); errors.Is(err, os.ErrNotExist) {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return errors.New("NBD disconnect requested, but the owning client has not released the device")
}
