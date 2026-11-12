package afero_test

import (
	"errors"
	"os"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestHardLinkPathsAndOpenHandles(t *testing.T) {
	f := testFixture(t, false)
	file, err := f.fs.Create("source")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteString("linked content"); err != nil {
		t.Fatal(err)
	}
	if err := f.fs.Link("source", "alias"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"source", "alias"} {
		info, err := f.fs.Stat(name)
		if err != nil || info.Sys().(*meta.Entry).Nlink != 2 || info.Size() != int64(len("linked content")) {
			t.Fatalf("stat %s: %+v, %v", name, info, err)
		}
	}
	if err := f.fs.Remove("source"); err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte("SHARED"), 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := f.fs.Stat("source"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("source resurrected: %v", err)
	}
	if err := f.fs.Mkdir("dir", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := f.fs.Rename("alias", "dir/renamed"); err != nil {
		t.Fatal(err)
	}
	other, err := f.fs.Open("dir/renamed")
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len("SHARED content"))
	if _, err := other.ReadAt(got, 0); err != nil || string(got) != "SHARED content" {
		t.Fatalf("alias data: %q, %v", got, err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.fs.Remove("dir/renamed"); err != nil {
		t.Fatalf("last open link: %v", err)
	}
	if err := other.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.fs.RemoveAll("dir"); err != nil {
		t.Fatal(err)
	}
}

func TestRemoveAllPreservesOutsideHardLink(t *testing.T) {
	f := testFixture(t, false)
	if err := f.fs.Mkdir("dir", 0o700); err != nil {
		t.Fatal(err)
	}
	file, err := f.fs.Create("dir/source")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteString("outside"); err != nil {
		t.Fatal(err)
	}
	if err := f.fs.Link("dir/source", "keep"); err != nil {
		t.Fatal(err)
	}
	if err := f.fs.Link("dir/source", "dir/alias"); err != nil {
		t.Fatal(err)
	}
	if err := f.fs.RemoveAll("dir"); err != nil {
		t.Fatal(err)
	}
	info, err := f.fs.Stat("keep")
	if err != nil || info.Sys().(*meta.Entry).Nlink != 1 {
		t.Fatalf("outside link: %+v, %v", info, err)
	}
	if _, err := file.WriteAt([]byte("KEPT"), 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.fs.Remove("keep"); err != nil {
		t.Fatal(err)
	}
}

func TestRemovedOpenDirectoryRetainsAttributesUntilClose(t *testing.T) {
	f := testFixture(t, false)
	if err := f.fs.Mkdir("target", 0750); err != nil {
		t.Fatal(err)
	}
	if err := f.fs.Mkdir("source", 0700); err != nil {
		t.Fatal(err)
	}
	old, err := f.fs.Open("target")
	if err != nil {
		t.Fatal(err)
	}
	info, err := old.Stat()
	if err != nil {
		t.Fatal(err)
	}
	inode := info.Sys().(*meta.Entry).Inode
	if err := f.fs.Rename("source", "target"); err != nil {
		t.Fatal(err)
	}
	if info, err := old.Stat(); err != nil || info.Sys().(*meta.Entry).Nlink != 0 || info.Mode().Perm() != 0750 {
		t.Fatalf("replaced directory FD: %+v %v", info, err)
	}
	if items, err := old.Readdir(-1); err != nil || len(items) != 0 {
		t.Fatalf("removed directory contents: %+v %v", items, err)
	}
	if err := f.fs.RemoveAll("target"); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := f.storage.Namespace().Get(inode); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("closed directory inode remains: %v", err)
	}
}
