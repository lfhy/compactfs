//go:build !linux

package backup

import "errors"

func publishDirectory(string, string) error {
	return errors.New("atomic no-replace cluster restore publication requires Linux")
}
