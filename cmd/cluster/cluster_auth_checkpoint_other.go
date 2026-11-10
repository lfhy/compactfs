//go:build !linux

package clustercli

import "errors"

func publishAuthReplacementDirectory(string, string) error {
	return errors.New("atomic no-replace Auth replacement publication requires Linux")
}
