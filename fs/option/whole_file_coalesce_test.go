package option

import (
	"testing"
	"time"
)

func TestRemoteCoalesceOptionOwnsPolicyCopies(t *testing.T) {
	original := WholeFileCoalesceConfig{Window: 200 * time.Microsecond, MaxItems: 8}
	apply := WithRemote(RemoteConfig{WholeFileCoalesce: &original})
	original.MaxItems = 2
	var a, b Config
	apply(&a)
	apply(&b)
	a.Remote.WholeFileCoalesce.MaxItems = 4
	if b.Remote.WholeFileCoalesce.MaxItems != 8 || original.MaxItems != 2 {
		t.Fatal("remote coalescing policy aliases caller or another runtime")
	}
	WithRemote(RemoteConfig{})(&a)
	if a.Remote.WholeFileCoalesce != nil {
		t.Fatal("scalar remote retained a previous coalescing policy")
	}
}
