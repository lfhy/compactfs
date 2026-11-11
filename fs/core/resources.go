package core

import "errors"

// SetResourceLimits updates a quiesced namespace without replacing its core or
// open file identities. Quota zero means unlimited. Cache limits apply only to
// configured caches; this method does not create caches or discard dirty raw.
func (f *FileSystem) SetResourceLimits(quotaBytes, cacheBytes, readBytes int64, rawLimit ...int64) error {
	if quotaBytes < 0 || cacheBytes < 0 || readBytes < 0 {
		return errors.New("resource limits must not be negative")
	}
	if len(rawLimit) > 1 {
		return errors.New("at most one raw cache limit is accepted")
	}
	if len(rawLimit) == 1 && (rawLimit[0] < 0 || f.staging != nil && (rawLimit[0] == 0 || rawLimit[0] >= cacheBytes)) {
		return errors.New("raw cache limit must be positive and below total cache")
	}
	if cacheBytes > 0 {
		encoded := cacheBytes
		if f.staging != nil {
			raw := cacheBytes / 5 * 4
			if len(rawLimit) == 1 {
				raw = rawLimit[0]
			}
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
		f.borrowedReads.resize(readBytes)
	}
	return f.quota.SetLimit(quotaBytes)
}
