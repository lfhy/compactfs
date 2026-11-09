//go:build !linux

package cmd

import "errors"

func publishAuthReplacementDirectory(string, string) error {
	return errors.New("atomic no-replace Auth replacement publication requires Linux")
}
