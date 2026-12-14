package fuse

import (
	"testing"

	"github.com/lfhy/compactfs/fs/core"
)

type maxWriteRemote struct {
	core.Access
	max int
}

func (maxWriteRemote) IsRemote() bool     { return true }
func (m maxWriteRemote) RemoteMaxIO() int { return m.max }

type maxWriteLocal struct{ core.Access }

func (maxWriteLocal) IsRemote() bool { return false }

func TestNegotiatedMaxWrite(t *testing.T) {
	root, _ := metadataFixture(t)
	for name, test := range map[string]struct {
		storage   core.Access
		requested int
		want      int
	}{
		"local default":                {storage: maxWriteLocal{Access: root.FS}, want: defaultMaxWrite},
		"remote follows volume":        {storage: maxWriteRemote{Access: root.FS, max: 4 << 20}, want: 4 << 20},
		"remote invalid falls back":    {storage: maxWriteRemote{Access: root.FS, max: 0}, want: defaultMaxWrite},
		"unknown remote keeps default": {storage: unknownRemoteTTLAccess{Access: root.FS}, want: defaultMaxWrite},
		"explicit caller limit wins":   {storage: maxWriteRemote{Access: root.FS, max: 4 << 20}, requested: 1 << 20, want: 1 << 20},
	} {
		t.Run(name, func(t *testing.T) {
			if got := negotiatedMaxWrite(test.storage, test.requested); got != test.want {
				t.Fatalf("negotiatedMaxWrite()=%d want %d", got, test.want)
			}
		})
	}
}
