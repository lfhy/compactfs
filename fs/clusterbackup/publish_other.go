//go:build !linux

package clusterbackup

import "errors"

func publishDirectory(string, string) error {
	return errors.New("atomic no-replace cluster restore publication requires Linux")
}
