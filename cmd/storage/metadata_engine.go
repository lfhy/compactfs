package storage

import (
	"fmt"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/meta"
	lfhflag "github.com/lfhy/flag"
)

// MetadataSelection keeps every command on the same engine/cache configuration.
type MetadataSelection struct {
	metadataEngine    string
	metadataCacheText string
}

// Flags binds metadata engine and cache CLI/TOML options.
func (o *MetadataSelection) Flags(flags *lfhflag.FlagSet, group string) {
	flags.StringConfigVar(&o.metadataEngine, "metadata-engine", group, "metadata_engine", meta.EngineAuto, "元数据引擎：auto、bbolt、pebble、native；切换已有库请用 metadata migrate")
	flags.StringConfigVar(&o.metadataCacheText, "metadata-cache-bytes", group, "metadata_cache_bytes", "128MiB", "Pebble block cache 容量；不包含 Namespace、memtable 和进程其他内存")
}

// Options validates a native metadata engine configuration for the selected path.
func (o MetadataSelection) Options(path string) (meta.Options, error) {
	kind, err := meta.NormalizeEngine(o.metadataEngine)
	if err != nil {
		return meta.Options{}, err
	}
	cache, err := conf.ParseBytes(o.metadataCacheText)
	if err != nil {
		return meta.Options{}, fmt.Errorf("metadata-cache-bytes: %w", err)
	}
	return meta.Options{Path: path, Engine: kind, CacheBytes: cache}, nil
}
