package replica

import "golang.org/x/sys/unix"

func exchangeReplicaStore(candidate, active string) error {
	return unix.Renameat2(unix.AT_FDCWD, candidate, unix.AT_FDCWD, active, unix.RENAME_EXCHANGE)
}
