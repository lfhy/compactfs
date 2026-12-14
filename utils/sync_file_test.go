package utils

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSyncFileDataPersistsWrittenBytes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte("durable raw")); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := SyncFileData(file); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "durable raw" {
		t.Fatalf("read back %q", got)
	}
}

func TestSyncFileDataRejectsNil(t *testing.T) {
	if err := SyncFileData(nil); err == nil {
		t.Fatal("nil file unexpectedly accepted")
	}
}
