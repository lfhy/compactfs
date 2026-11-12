//go:build linux

package fuse

import (
	"context"
	"os"
	"strconv"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

func canListTrustedXattrs(ctx context.Context) bool {
	pid := uint32(os.Getpid())
	if caller, ok := gofuse.FromContext(ctx); ok {
		pid = caller.Pid
	}
	if pid == 0 || pid > uint32(^uint32(0)>>1) {
		return false
	}
	// Effective capabilities in a child user namespace do not authorize the
	// trusted namespace. The supported host mount uses PID 1's user namespace;
	// callers in a different namespace are conservatively excluded.
	host, err := os.Readlink("/proc/1/ns/user")
	if err != nil {
		return false
	}
	callerNS, err := os.Readlink("/proc/" + strconv.FormatUint(uint64(pid), 10) + "/ns/user")
	if err != nil || callerNS != host {
		return false
	}
	header := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3, Pid: int32(pid)}
	data := [2]unix.CapUserData{}
	if err := unix.Capget(&header, &data[0]); err != nil {
		return false
	}
	return data[unix.CAP_SYS_ADMIN/32].Effective&(uint32(1)<<(unix.CAP_SYS_ADMIN%32)) != 0
}
