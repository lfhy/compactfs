//go:build !linux && !darwin

package meta

import "errors"

// 没有可验证的原子目录安装能力时仍然拒绝发布。
func installMetadataDirectory(string, string, bool) (string, bool, error) {
	return "", false, errors.New("atomic directory database installation requires Linux or macOS")
}
