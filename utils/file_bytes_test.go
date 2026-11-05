package utils

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestFileBytesKeepsOffsetAndUnlinkedView(t *testing.T) {
	for _, loader := range []struct {
		name string
		load func(*os.File, int) ([]byte, func(), error)
	}{{"platform", FileBytes}, {"copy", copyFileBytes}} {
		t.Run(loader.name, func(t *testing.T) {
			file, err := os.Create(filepath.Join(t.TempDir(), "immutable"))
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			want := bytes.Repeat([]byte("immutable view"), 400)
			if _, err := file.Write(want); err != nil {
				t.Fatal(err)
			}
			if _, err := file.Seek(7, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			data, release, err := loader.load(file, len(want))
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			if offset, err := file.Seek(0, io.SeekCurrent); err != nil || offset != 7 {
				t.Fatal(offset, err)
			}
			if err := file.Close(); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(file.Name()); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(data, want) {
				t.Fatal("view changed after cache name and fd were released")
			}
		})
	}
}
