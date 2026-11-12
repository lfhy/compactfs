package afero

import (
	"os"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
)

type fileInfo struct {
	entry meta.Entry
	name  string
}

func newInfo(entry meta.Entry, name string) os.FileInfo {
	entry.Chunks = nil
	if name == "/" {
		name = "."
	}
	return fileInfo{entry: entry, name: name}
}

func (i fileInfo) Name() string       { return i.name }
func (i fileInfo) Size() int64        { return i.entry.Size }
func (i fileInfo) ModTime() time.Time { return i.entry.ModTime }
func (i fileInfo) IsDir() bool        { return i.entry.Kind == meta.KindDirectory }
func (i fileInfo) Sys() any {
	entry := i.entry
	return &entry
}

func (i fileInfo) Mode() os.FileMode {
	mode := os.FileMode(i.entry.Mode & 0o777)
	switch i.entry.Kind {
	case meta.KindDirectory:
		mode |= os.ModeDir
	case meta.KindSocket:
		mode |= os.ModeSocket
	case meta.KindFIFO:
		mode |= os.ModeNamedPipe
	case meta.KindSymlink:
		mode |= os.ModeSymlink
	case meta.KindCharDevice:
		mode |= os.ModeDevice | os.ModeCharDevice
	case meta.KindBlockDevice:
		mode |= os.ModeDevice
	}
	for _, bit := range []struct {
		unix   uint32
		goMode os.FileMode
	}{{syscall.S_ISUID, os.ModeSetuid}, {syscall.S_ISGID, os.ModeSetgid}, {syscall.S_ISVTX, os.ModeSticky}} {
		if i.entry.Mode&bit.unix != 0 {
			mode |= bit.goMode
		}
	}
	return mode
}

func unixMode(mode os.FileMode) uint32 {
	value := uint32(mode.Perm())
	if mode&os.ModeSetuid != 0 {
		value |= syscall.S_ISUID
	}
	if mode&os.ModeSetgid != 0 {
		value |= syscall.S_ISGID
	}
	if mode&os.ModeSticky != 0 {
		value |= syscall.S_ISVTX
	}
	return value
}
