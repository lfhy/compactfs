package core

import "errors"

// SetResourceLimits updates a quiesced namespace without replacing its core or
// open file identities. Quota zero means unlimited. Cache limits apply only to
// configured caches; this method does not create caches or discard dirty raw.
func (f *FileSystem) SetResourceLimits(quotaBytes, cacheBytes, readBytes int64) error {
	if quotaBytes < 0 || cacheBytes < 0 || readBytes < 0 {
		return errors.New("resource limits must not be negative")
	}
	if cacheBytes > 0 {
		encoded := cacheBytes
		if f.staging != nil {
			raw := cacheBytes / 5 * 4
			if err := f.staging.Resize(raw); err != nil {
				return err
			}
			encoded -= raw
		}
		if f.cache != nil {
			if err := f.cache.Resize(encoded); err != nil {
				return err
			}
		}
	}
	if f.decoded != nil {
		if err := f.decoded.Resize(readBytes); err != nil {
			return err
		}
	}
	return f.quota.SetLimit(quotaBytes)
}
