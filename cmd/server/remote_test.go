package server

import (
	"path/filepath"
	"testing"
)

func TestMetaRejectsChunkLargerThanDataProtocolLimit(t *testing.T) {
	roles := initializedCluster(t)
	c := &Command{}
	if err := c.Init("meta", "--cluster-config", filepath.Join(roles, "meta.json"), "--chunk-size", "64MiB"); err == nil {
		t.Fatal("chunk larger than Data object limit accepted")
	}
}
