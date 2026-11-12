package afero_test

import (
	"context"
	"errors"
	"os"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestDeviceAttributesDoNotOpenHostDevice(t *testing.T) {
	f := testFixture(t, false)
	for _, tc := range []struct {
		name string
		kind meta.Kind
		mode os.FileMode
		rdev uint32
	}{
		{"char", meta.KindCharDevice, os.ModeDevice | os.ModeCharDevice, 0x103},
		{"block", meta.KindBlockDevice, os.ModeDevice, 0x77b},
	} {
		if _, err := f.storage.CreateDevice(context.Background(), 1, tc.name, tc.kind, 0600, 12, 34, tc.rdev); err != nil {
			t.Fatal(err)
		}
		info, err := f.fs.Stat(tc.name)
		if err != nil || info.Mode().Type() != tc.mode || info.Sys().(*meta.Entry).Rdev != tc.rdev {
			t.Fatal(info, err)
		}
		if _, err := f.fs.Open(tc.name); !errors.Is(err, syscall.EINVAL) {
			t.Fatal("device opened as payload", err)
		}
		if err := f.fs.Chmod(tc.name, 0640); err != nil {
			t.Fatal(err)
		}
		info, err = f.fs.Stat(tc.name)
		if err != nil || info.Mode().Perm() != 0640 || info.Sys().(*meta.Entry).Rdev != tc.rdev {
			t.Fatal(info, err)
		}
	}
}
