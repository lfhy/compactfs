package fuse

import (
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
)

type metadataTTLAccess struct {
	core.Access
	ttl time.Duration
}

func (metadataTTLAccess) IsRemote() bool { return true }

func (a metadataTTLAccess) MetadataCacheTTL() time.Duration { return a.ttl }

type localMetadataTTLAccess struct {
	core.Access
	ttl time.Duration
}

func (localMetadataTTLAccess) IsRemote() bool { return false }

func (a localMetadataTTLAccess) MetadataCacheTTL() time.Duration { return a.ttl }

func TestRemoteMetadataTTLOnlyUsesExplicitBoundedPolicy(t *testing.T) {
	root, _ := metadataFixture(t)
	for name, test := range map[string]struct {
		storage core.Access
		want    time.Duration
	}{
		"local ignores provider": {
			storage: localMetadataTTLAccess{Access: root.FS, ttl: 5 * time.Second},
			want:    0,
		},
		"remote wrapper without provider stays strict": {
			storage: remoteAccess{Access: root.FS},
			want:    0,
		},
		"remote strict zero stays strict": {
			storage: metadataTTLAccess{Access: root.FS},
			want:    0,
		},
		"remote bounded ttl": {
			storage: metadataTTLAccess{Access: root.FS, ttl: 750 * time.Millisecond},
			want:    750 * time.Millisecond,
		},
		"remote negative is rejected": {
			storage: metadataTTLAccess{Access: root.FS, ttl: -time.Second},
			want:    0,
		},
		"remote over one minute is rejected": {
			storage: metadataTTLAccess{Access: root.FS, ttl: time.Minute + time.Nanosecond},
			want:    0,
		},
	} {
		t.Run(name, func(t *testing.T) {
			if got := remoteMetadataTTL(test.storage); got != test.want {
				t.Fatalf("remoteMetadataTTL() = %s, want %s", got, test.want)
			}
		})
	}
}
