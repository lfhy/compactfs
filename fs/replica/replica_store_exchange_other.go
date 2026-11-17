//go:build !linux

package replica

import "errors"

func exchangeReplicaStore(string, string) error {
	return errors.New("atomic replica snapshot replacement requires Linux")
}
