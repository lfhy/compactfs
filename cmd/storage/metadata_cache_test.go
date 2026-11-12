package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRemoteMetadataCacheConfiguration(t *testing.T) {
	credentials := filepath.Join(clientRoleDirectory(t), "client.json")
	for _, block := range []bool{false, true} {
		command, group := "compactfs mount", "storage"
		if block {
			command, group = "compactfs blk", "block.storage"
		}
		p, flags, err := Flags(command, block)
		if err != nil {
			t.Fatal(err)
		}
		config := filepath.Join(t.TempDir(), "cache.toml")
		if err := os.WriteFile(config, []byte("["+group+".remote]\nmetadata_cache_ttl='2s'\nmetadata_cache_entries=128\nmetadata_cache_bytes='1MiB'\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := flags.Parse([]string{"--config", config, "--cluster-credentials", credentials, "--client-metadata-cache-ttl", "500ms"}); err != nil {
			t.Fatal(err)
		}
		if err := p.Validate(); err != nil {
			t.Fatal(err)
		}
		policy, err := p.MetadataClientCache()
		if err != nil || policy == nil || policy.TTL != 500*time.Millisecond || policy.MaxEntries != 128 || policy.MaxBytes != 1<<20 {
			t.Fatalf("policy %+v %v", policy, err)
		}
	}
	for _, args := range [][]string{
		{"--client-metadata-cache-ttl=-1s"}, {"--client-metadata-cache-ttl=61s"},
		{"--client-metadata-cache-ttl=1s", "--client-metadata-cache-entries=-1"},
		{"--client-metadata-cache-ttl=1s", "--client-metadata-cache-bytes=257MiB"},
		{"--client-metadata-cache-ttl=1s", "--client-metadata-cache-bytes=bad"},
	} {
		p, flags, err := Flags("compactfs mount", false)
		if err != nil {
			t.Fatal(err)
		}
		if err := flags.Parse(append([]string{"--config=", "--cluster-credentials", credentials}, args...)); err != nil {
			t.Fatal(err)
		}
		if err := p.Validate(); err == nil {
			t.Fatalf("invalid cache accepted %v", args)
		}
	}
	p, flags, err := Flags("compactfs mount", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := flags.Parse([]string{"--config=", "--cluster-credentials", credentials}); err != nil {
		t.Fatal(err)
	}
	policy, err := p.MetadataClientCache()
	if err != nil || policy != nil {
		t.Fatalf("default not strict: %+v %v", policy, err)
	}
}
