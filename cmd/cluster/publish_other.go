//go:build !linux

package clusterruntime

import "errors"

// PublishDirectory atomically publishes an owned directory without replacing a target.
func PublishDirectory(string, string) error {
	return errors.New("atomic no-replace Auth replacement publication requires Linux")
}
