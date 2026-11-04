package option

import "testing"

func TestReusableOptionsDoNotShareMutableConfigurations(t *testing.T) {
	read := WithRead(ReadConfig{CacheBytes: 4 << 20, Workers: 2})
	backup := WithMetadataBackup(MetadataBackupConfig{Retention: 3})
	var first, second Config
	read(&first)
	backup(&first)
	read(&second)
	backup(&second)
	first.Read.Workers = 8
	first.MetadataBackup.Retention = 1
	if second.Read.Workers != 2 || second.MetadataBackup.Retention != 3 {
		t.Fatal("reusing options shares mutable per-engine configuration")
	}
}
