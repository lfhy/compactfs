package storage

import (
	"fmt"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/option"
)

// MetadataClientCache parses the shared remote-client cache policy. Zero TTL
// selects strict reads and starts no cache or subscription worker.
func (p *Profile) MetadataClientCache() (*option.MetadataCacheConfig, error) {
	if p.remoteMetadataTTL == 0 {
		return nil, nil
	}
	bytes, err := conf.ParseBytes(p.remoteMetadataBytes)
	if err != nil {
		return nil, fmt.Errorf("client-metadata-cache-bytes: %w", err)
	}
	value, err := (option.MetadataCacheConfig{TTL: p.remoteMetadataTTL, MaxEntries: p.remoteMetadataEntries, MaxBytes: bytes}).Normalize()
	if err != nil {
		return nil, err
	}
	return &value, nil
}
