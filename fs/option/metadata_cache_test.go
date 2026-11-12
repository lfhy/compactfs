package option

import (
	"testing"
	"time"
)

func TestMetadataCachePolicyBounds(t *testing.T) {
	value, err := (MetadataCacheConfig{TTL: time.Second}).Normalize()
	if err != nil || value.MaxEntries != 4096 || value.MaxBytes != 8<<20 {
		t.Fatalf("defaults: %+v %v", value, err)
	}
	for _, value := range []MetadataCacheConfig{
		{}, {TTL: -time.Second}, {TTL: time.Minute + 1},
		{TTL: time.Second, MaxEntries: -1}, {TTL: time.Second, MaxEntries: 65537},
		{TTL: time.Second, MaxBytes: -1}, {TTL: time.Second, MaxBytes: (256 << 20) + 1},
	} {
		if _, err := value.Normalize(); err == nil {
			t.Fatalf("invalid policy accepted: %+v", value)
		}
	}
}

func TestRemoteCacheOptionOwnsPolicyCopies(t *testing.T) {
	original := MetadataCacheConfig{TTL: time.Second}
	apply := WithRemote(RemoteConfig{MetadataCache: &original})
	original.TTL = time.Minute
	var a, b Config
	apply(&a)
	apply(&b)
	a.Remote.MetadataCache.TTL = 2 * time.Second
	if b.Remote.MetadataCache.TTL != time.Second || original.TTL != time.Minute {
		t.Fatal("remote policy aliases caller or another runtime")
	}
	WithRemote(RemoteConfig{})(&a)
	if a.Remote.MetadataCache != nil {
		t.Fatal("strict remote retained previous cache")
	}
}
