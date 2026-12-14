//go:build linux

package writer

import (
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

func TestWriteRawTempUsesODirectForMappedFullBlock(t *testing.T) {
	data, err := unix.Mmap(-1, 0, rawDirectAlignment, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANONYMOUS)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Munmap(data) }()
	for i := range data {
		data[i] = byte(i)
	}
	if !rawDirectAligned(data) {
		t.Fatal("mmap buffer is not direct-I/O aligned")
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
	flags, err := unix.FcntlInt(uintptr(tmp.Fd()), unix.F_GETFL, 0)
	if err != nil {
		t.Fatal(err)
	}
	if flags&unix.O_DIRECT == 0 {
		t.Skip("filesystem rejected O_DIRECT; buffered fallback remains covered")
	}
}
