package fuse

import (
	"strings"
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

type unknownRemoteTTLAccess struct{ core.Access }

func (unknownRemoteTTLAccess) IsRemote() bool { return true }

func TestRemoteMetadataTTLOnlyUsesExplicitBoundedPolicy(t *testing.T) {
	root, _ := metadataFixture(t)
	for name, test := range map[string]struct {
		storage core.Access
		want    time.Duration
		wantErr bool
	}{
		"local ignores provider": {
			storage: localMetadataTTLAccess{Access: root.FS, ttl: 5 * time.Second},
			want:    0,
		},
		"remote wrapper without provider is rejected": {
			storage: unknownRemoteTTLAccess{Access: root.FS},
			wantErr: true,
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
			wantErr: true,
		},
		"remote over one minute is rejected": {
			storage: metadataTTLAccess{Access: root.FS, ttl: time.Minute + time.Nanosecond},
			wantErr: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := remoteMetadataTTL(test.storage)
			if (err != nil) != test.wantErr {
				t.Fatalf("remoteMetadataTTL() error = %v, wantErr %v", err, test.wantErr)
			}
			if got != test.want {
				t.Fatalf("remoteMetadataTTL() = %s, want %s", got, test.want)
			}
		})
	}
}

func TestMountRejectsRemoteWithoutExplicitMetadataPolicy(t *testing.T) {
	root, _ := metadataFixture(t)
	_, err := Mount(unknownRemoteTTLAccess{Access: root.FS}, t.TempDir(), Options{})
	if err == nil || !strings.Contains(err.Error(), "MetadataCacheTTL") {
		t.Fatalf("unknown remote metadata policy accepted: %v", err)
	}
}
