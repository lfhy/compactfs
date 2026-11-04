package option

import (
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestReusableOptionsDoNotShareMutableConfigurations(t *testing.T) {
	read := WithRead(ReadConfig{CacheBytes: 4 << 20, Workers: 2})
	backup := WithMetadataBackup(MetadataBackupConfig{Retention: 3})
	metadata := WithMetadata(meta.Options{Path: "metadata", Engine: meta.EnginePebble})
	var first, second Config
	read(&first)
	backup(&first)
	read(&second)
	backup(&second)
	metadata(&first)
	metadata(&second)
	first.Read.Workers = 8
	first.MetadataBackup.Retention = 1
	first.Metadata.Path = "other"
	if second.Read.Workers != 2 || second.MetadataBackup.Retention != 3 || second.Metadata.Path != "metadata" {
		t.Fatal("reusing options shares mutable per-engine configuration")
	}
}

func TestMetadataSelectionOptionsReplaceOneAnother(t *testing.T) {
	namespace := new(meta.Namespace)
	var config Config
	WithNamespace(namespace)(&config)
	WithMetadata(meta.Options{Path: "metadata"})(&config)
	if config.Namespace != nil || config.Metadata == nil {
		t.Fatal("metadata selection did not replace namespace")
	}
	WithNamespace(namespace)(&config)
	if config.Namespace != namespace || config.Metadata != nil {
		t.Fatal("namespace selection did not replace metadata")
	}
}
