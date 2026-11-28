//go:build !linux

package authority

import "errors"

// publishHashiCorpDirectoryNoReplace fails closed where the platform does not
// expose an atomic directory no-replace primitive.
func publishHashiCorpDirectoryNoReplace(string, string) error {
	return errors.New("atomic HashiCorp seed publication requires Linux renameat2")
}
