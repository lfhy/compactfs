package option

import (
	"errors"
	"time"
)

// MetadataCacheConfig enables a bounded remote-client metadata replica. Reads
// may observe another client's prior state until invalidation arrives or TTL
// expires. It does not change mutation or fsync acknowledgement boundaries.
// A nil RemoteConfig.MetadataCache bypasses this client cache; the separate
// RemoteConfig.Consistency setting determines whether an eventual server may
// be selected.
type MetadataCacheConfig struct {
	TTL        time.Duration
	MaxEntries int
	MaxBytes   int64
}

func (c MetadataCacheConfig) Normalize() (MetadataCacheConfig, error) {
	if c.TTL <= 0 || c.TTL > time.Minute {
		return c, errors.New("metadata cache TTL must be in (0, 1m]")
	}
	if c.MaxEntries == 0 {
		c.MaxEntries = 4096
	}
	if c.MaxBytes == 0 {
		c.MaxBytes = 8 << 20
	}
	if c.MaxEntries < 1 || c.MaxEntries > 65536 {
		return c, errors.New("metadata cache entries must be in 1..65536")
	}
	if c.MaxBytes < 1 || c.MaxBytes > 256<<20 {
		return c, errors.New("metadata cache bytes must be in 1..256MiB")
	}
	return c, nil
}
