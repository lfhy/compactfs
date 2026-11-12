package afero_test

import (
	"errors"
	"fmt"
	"os"
	"syscall"
	"testing"

	aferofs "github.com/spf13/afero"
)

func TestSymlinkPathOperationsAndNoFollowMutations(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			f := testFixture(t, staged).fs
			var links aferofs.Symlinker = f
			if err := f.MkdirAll("a", 0755); err != nil {
				t.Fatal(err)
			}
			if err := f.MkdirAll("b/c", 0755); err != nil {
				t.Fatal(err)
			}
			if err := aferofs.WriteFile(f, "b/target", []byte("payload"), 0640); err != nil {
				t.Fatal(err)
			}
			if err := links.SymlinkIfPossible("../b/target", "a/file"); err != nil {
				t.Fatal(err)
			}
			if target, err := links.ReadlinkIfPossible("a/file"); err != nil || target != "../b/target" {
				t.Fatal(target, err)
			}
			info, used, err := links.LstatIfPossible("a/file")
			if err != nil || !used || info.Mode()&os.ModeSymlink == 0 || info.Size() != int64(len("../b/target")) {
				t.Fatal(info, used, err)
			}
			info, err = f.Stat("a/file")
			if err != nil || info.Mode()&os.ModeSymlink != 0 || info.Size() != 7 {
				t.Fatal(info, err)
			}
			if payload, err := aferofs.ReadFile(f, "a/file"); err != nil || string(payload) != "payload" {
				t.Fatal(string(payload), err)
			}
			if err := f.Chmod("a/file", 0600); err != nil {
				t.Fatal(err)
			}
			info, err = f.Stat("b/target")
			if err != nil || info.Mode().Perm() != 0600 {
				t.Fatal(info, err)
			}
			info, _, err = links.LstatIfPossible("a/file")
			if err != nil || info.Mode().Perm() != 0777 {
				t.Fatal(info, err)
			}
			if _, err := f.OpenFile("a/file", os.O_RDONLY|syscall.O_NOFOLLOW, 0); !errors.Is(err, syscall.ELOOP) {
				t.Fatal("O_NOFOLLOW", err)
			}
			if _, err := f.OpenFile("a/file", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600); !errors.Is(err, os.ErrExist) {
				t.Fatal("O_EXCL", err)
			}
			if err := links.SymlinkIfPossible("/b/c", "a/dir"); err != nil {
				t.Fatal(err)
			}
			if info, err := f.Stat("a/dir/.."); err != nil || !info.IsDir() {
				t.Fatal(info, err)
			}
			if err := aferofs.WriteFile(f, "a/dir/../through", []byte("right parent"), 0600); err != nil {
				t.Fatal(err)
			}
			if payload, err := aferofs.ReadFile(f, "b/through"); err != nil || string(payload) != "right parent" {
				t.Fatal(string(payload), err)
			}
			if _, err := f.Stat("a/through"); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("link/.. collapsed lexically", err)
			}
			if err := f.MkdirAll("a/dir/nested/leaf", 0755); err != nil {
				t.Fatal(err)
			}
			if info, err := f.Stat("b/c/nested/leaf"); err != nil || !info.IsDir() {
				t.Fatal(info, err)
			}
			if err := links.SymlinkIfPossible("/b/new", "dangling"); err != nil {
				t.Fatal(err)
			}
			if _, err := f.OpenFile("dangling", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600); !errors.Is(err, os.ErrExist) {
				t.Fatal("dangling O_EXCL", err)
			}
			if err := aferofs.WriteFile(f, "dangling", []byte("created"), 0600); err != nil {
				t.Fatal(err)
			}
			if payload, err := aferofs.ReadFile(f, "b/new"); err != nil || string(payload) != "created" {
				t.Fatal(string(payload), err)
			}
			if err := f.Rename("a/file", "moved-link"); err != nil {
				t.Fatal(err)
			}
			if _, err := f.Stat("b/target"); err != nil {
				t.Fatal("rename moved symlink target", err)
			}
			if target, err := links.ReadlinkIfPossible("moved-link"); err != nil || target != "../b/target" {
				t.Fatal(target, err)
			}
			if err := f.Link("moved-link", "hardlink"); err != nil {
				t.Fatal(err)
			}
			if info, _, err := links.LstatIfPossible("hardlink"); err != nil || info.Mode()&os.ModeSymlink == 0 {
				t.Fatal(info, err)
			}
			if err := f.Remove("moved-link"); err != nil {
				t.Fatal(err)
			}
			if err := f.RemoveAll("a/dir"); err != nil {
				t.Fatal(err)
			}
			if _, err := f.Stat("b/c/nested/leaf"); err != nil {
				t.Fatal("RemoveAll traversed final symlink", err)
			}
			if err := f.Remove("dangling"); err != nil {
				t.Fatal(err)
			}
			if _, err := f.Stat("b/new"); err != nil {
				t.Fatal("unlink removed target", err)
			}
			if err := links.SymlinkIfPossible("self", "self"); err != nil {
				t.Fatal(err)
			}
			if _, err := f.Stat("self"); !errors.Is(err, syscall.ELOOP) {
				t.Fatal(err)
			}
			if target, err := links.ReadlinkIfPossible("self"); err != nil || target != "self" {
				t.Fatal(target, err)
			}
		})
	}
}
