package writer

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestWriteRawTempRoundTripsAlignedData(t *testing.T) {
	data := bytes.Repeat([]byte("raw"), (rawDirectAlignment*2)/3)
	data = data[:(len(data)/rawDirectAlignment)*rawDirectAlignment]
	if len(data) == 0 {
		t.Fatal("test data is empty")
	}
	tmp, err := writeRawTemp(t.TempDir(), data)
	if err != nil {
		t.Fatal(err)
	}
	path := tmp.Name()
	t.Cleanup(func() {
		_ = tmp.Close()
		_ = os.Remove(path)
	})
	if err := tmp.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := tmp.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("raw temp length=%d want=%d", len(got), len(data))
	}
}

func TestRawDirectAlignedRejectsPartialOrEmpty(t *testing.T) {
	if rawDirectAligned(nil) {
		t.Fatal("empty data reported as direct aligned")
	}
	if rawDirectAligned(make([]byte, rawDirectAlignment-1)) {
		t.Fatal("partial block reported as direct aligned")
	}
}

func TestWriteRawTempUsesPrivatePath(t *testing.T) {
	dir := t.TempDir()
	tmp, err := writeRawTemp(dir, []byte("short"))
	if err != nil {
		t.Fatal(err)
	}
	path := tmp.Name()
	if filepath.Dir(path) != dir {
		t.Fatalf("temp path %q escaped %q", path, dir)
	}
	_ = tmp.Close()
	_ = os.Remove(path)
}
