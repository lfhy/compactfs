package afero_test

import (
	"context"
	"errors"
	"os"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestSpecialNodesReportTypesAndRejectDataOpen(t *testing.T) {
	f := testFixture(t, false)
	cases := []struct {
		name string
		kind meta.Kind
		mode os.FileMode
	}{{"socket", meta.KindSocket, os.ModeSocket}, {"fifo", meta.KindFIFO, os.ModeNamedPipe}}
	for _, tc := range cases {
		if _, err := f.storage.Create(context.Background(), 1, tc.name, tc.kind, 0o640, 12, 34); err != nil {
			t.Fatal(err)
		}
		info, err := f.fs.Stat(tc.name)
		if err != nil || info.Mode() != tc.mode|0o640 || info.IsDir() || info.Size() != 0 {
			t.Fatalf("stat %s: %v, %v", tc.name, info, err)
		}
		for _, flags := range []int{os.O_RDONLY, os.O_WRONLY, os.O_RDWR, os.O_WRONLY | os.O_TRUNC, os.O_RDWR | os.O_CREATE | os.O_TRUNC} {
			handle, err := f.fs.OpenFile(tc.name, flags, 0o600)
			if handle != nil || !errors.Is(err, syscall.EINVAL) {
				t.Fatalf("open %s flags=%d: %v, %v", tc.name, flags, handle, err)
			}
		}
		if err := f.fs.Chmod(tc.name, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	dir, err := f.fs.Open("/")
	if err != nil {
		t.Fatal(err)
	}
	infos, err := dir.Readdir(-1)
	if closeErr := dir.Close(); err != nil || closeErr != nil || len(infos) != len(cases) {
		t.Fatalf("readdir: %v, %v, %v", infos, err, closeErr)
	}
	for _, info := range infos {
		want := os.ModeSocket
		if info.Name() == "fifo" {
			want = os.ModeNamedPipe
		}
		if info.Mode() != want|0o600 {
			t.Fatalf("directory type: %s %s", info.Name(), info.Mode())
		}
		if err := f.fs.Rename(info.Name(), info.Name()+"-renamed"); err != nil {
			t.Fatal(err)
		}
		if err := f.fs.Remove(info.Name() + "-renamed"); err != nil {
			t.Fatal(err)
		}
	}
}
