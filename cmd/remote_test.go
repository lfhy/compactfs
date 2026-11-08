package cmd

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRemoteConfigurationNeverOpensLocalMaintenanceStorage(t *testing.T) {
	roles := initializedCluster(t)
	credentials := filepath.Join(roles, "client.json")
	for _, command := range []string{"compactfs history list", "compactfs array repair", "compactfs backup create", "compactfs metadata export"} {
		opts, flags, err := storageFlags(command, false)
		if err != nil {
			t.Fatal(err)
		}
		if err := flags.Parse([]string{"--server", "http://127.0.0.1:7410", "--cluster-credentials", credentials}); err != nil {
			t.Fatal(err)
		}
		opts.metadataPath = filepath.Join(t.TempDir(), "must-not-exist.db")
		if err := validateStorageOptions(opts); err == nil {
			t.Fatalf("%s accepted remote maintenance", command)
		}
		if _, err := openStorage(opts); err == nil {
			t.Fatalf("%s opened local fallback", command)
		}
		if _, err := os.Stat(opts.metadataPath); !os.IsNotExist(err) {
			t.Fatalf("local metadata touched: %v", err)
		}
	}
	for _, command := range []string{"compactfs mount", "compactfs blk"} {
		opts, flags, err := storageFlags(command, command == "compactfs blk")
		if err != nil {
			t.Fatal(err)
		}
		if err := flags.Parse([]string{"--cluster-credentials", credentials}); err != nil {
			t.Fatal(err)
		}
		if err := validateStorageOptions(opts); err != nil {
			t.Fatal(err)
		}
		if opts.remoteServer != "http://127.0.0.1:7410" {
			t.Fatal("credential bootstrap address lost")
		}
	}
}

func TestMetaRejectsChunkLargerThanDataProtocolLimit(t *testing.T) {
	roles := initializedCluster(t)
	c := &serverCommand{}
	if err := c.Init("meta", "--cluster-config", filepath.Join(roles, "meta.json"), "--chunk-size", "64MiB"); err == nil {
		t.Fatal("chunk larger than Data object limit accepted")
	}
}
