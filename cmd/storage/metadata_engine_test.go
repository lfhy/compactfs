package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestNativeMetadataSelectionConfigScopesAndCLI(t *testing.T) {
	config := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(config, []byte("[storage]\nmetadata_engine='native'\n[block.storage]\nmetadata_engine='native'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, block := range []bool{false, true} {
		for _, override := range []string{"", "bbolt"} {
			p, flags, err := Flags("compactfs test", block)
			if err != nil {
				t.Fatal(err)
			}
			args := []string{"--config", config}
			want := meta.EngineNative
			if override != "" {
				args = append(args, "--metadata-engine", override)
				want = override
			}
			if err := flags.Parse(args); err != nil {
				t.Fatal(err)
			}
			selection, err := p.MetadataSelection.Options(filepath.Join(t.TempDir(), "metadata"))
			if err != nil || selection.Engine != want {
				t.Fatalf("block=%t override=%q: %+v %v", block, override, selection, err)
			}
		}
	}
}
