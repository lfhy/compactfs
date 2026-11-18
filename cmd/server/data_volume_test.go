package server

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDataVolumeSettingsFromTOMLAndCLI(t *testing.T) {
	root := t.TempDir()
	config := filepath.Join(root, "meta.toml")
	if err := os.WriteFile(config, []byte("[meta.data_volume]\nbytes = '16MiB'\nobjects = 12\nslots = 8\n"), 0600); err != nil {
		t.Fatal(err)
	}
	base := []string{"meta", "-c", config, "--cluster-config", filepath.Join(root, "meta.json"), "--listen", "127.0.0.1:0", "--metadata", filepath.Join(root, "metadata.db")}
	c := &Command{}
	if err := c.Init(base...); err != nil {
		t.Fatal(err)
	}
	if c.dataVolumeBytes != 16<<20 || c.dataVolumeObjects != 12 || c.dataVolumeSlots != 8 {
		t.Fatalf("TOML volume configuration lost: bytes=%d objects=%d slots=%d", c.dataVolumeBytes, c.dataVolumeObjects, c.dataVolumeSlots)
	}
	c = &Command{}
	args := append(append([]string(nil), base...), "--data-volume-bytes", "24MiB", "--data-volume-slots", "16")
	if err := c.Init(args...); err != nil {
		t.Fatal(err)
	}
	if c.dataVolumeBytes != 24<<20 || c.dataVolumeObjects != 12 || c.dataVolumeSlots != 16 {
		t.Fatal("CLI did not override the selected TOML fields")
	}
	for _, args := range [][]string{{"--data-volume-bytes", "0"}, {"--data-volume-bytes", "7MiB"}, {"--data-volume-bytes", "2TiB"}, {"--data-volume-objects", "0"}, {"--data-volume-slots", "4097"}} {
		c := &Command{}
		if err := c.Init(append(append([]string(nil), base...), args...)...); err == nil {
			t.Fatalf("invalid volume settings accepted: %v", args)
		}
	}
}
