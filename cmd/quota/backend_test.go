package quota

import (
	"os"
	"path/filepath"
	"testing"
)

func TestQuotaBackendSelection(t *testing.T) {
	config := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(config, []byte("[storage]\nbackend_type='s3'\n[storage.s3]\nbucket='files-bucket'\nregion='eu-west-1'\nendpoint='https://files.example.com'\nprefix='files'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	usage := &Command{}
	if err := usage.Init("show", "--config", config); err != nil {
		t.Fatal(err)
	}
	if usage.show.Kind != "s3" || usage.show.S3.Bucket != "files-bucket" || usage.show.S3.Prefix != "files" {
		t.Fatalf("quota selected a different backend: %+v", usage.show.BackendConfig)
	}
}
