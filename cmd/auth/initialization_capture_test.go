package auth

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// Tests the owner consumer with a real native Auth snapshot. The explicit live
// window values are not a quorum proof; real Run/RPC coverage is opt-in below.
func TestAuthInitializationOwnerRequiresExactCurrentPublishedGeneration(t *testing.T) {
	cfg := cluster.Config{Version: cluster.ProtocolVersion, Role: "auth", NodeID: clusterauth.NodeID, ClusterID: "auth-init-owner",
		MetaNodeID: "meta", MetaServer: "http://127.0.0.1:1", AuthEpoch: 3, Incarnation: "init-generation",
		Identities: map[string]cluster.Identity{"admin": {Principal: "operator", Roles: []string{"admin"}, SecretAccessKey: strings.Repeat("a", 32)}},
		NodeKeys:   map[string]cluster.NodeKeys{"data": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}}}
	native, err := clusterauth.NewServer(clusterauth.Config{Identity: cfg, StatePath: filepath.Join(t.TempDir(), "auth.db"), Gate: func(context.Context) error { panic("observer entered native Gate") }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := native.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	life, stop := context.WithCancel(t.Context())
	defer stop()
	owner := &authInitializationOwner{server: native, life: life}
	incoming := cm.Status{ClusterID: cfg.ClusterID, NodeID: "auth-1", PeerNodeID: "raft:auth-1", Incarnation: cfg.Incarnation, Epoch: cfg.AuthEpoch, Term: 4, Activation: 2}
	live := incoming
	live.Active = true
	live.Ready = true
	live.Role = cm.Leader
	live.Activation = 3
	live.DomainApplied = map[string]uint64{"auth": 0}
	p := cluster.Principal{ID: "operator", AccessKeyID: "admin", Roles: []string{"admin"}, Revision: 1}
	if out, err := owner.observe(t.Context(), p, cm.ProductInitializationWindow{Live: live}, nil); err == nil || out != (cm.ProductInitializationOwner{}) {
		t.Fatalf("uninitialized owner accepted %+v %v", out, err)
	}
	if err := owner.publish(incoming); err != nil {
		t.Fatal(err)
	}
	record := owner.ready.Load()
	got, err := owner.observe(t.Context(), p, cm.ProductInitializationWindow{Live: live}, record)
	if err != nil || !got.AuthBootstrapped || got.Activation != live.Activation || got.Term != live.Term || got.MetaFenceAll || got.MetaAuthorityBound || got.MetaServicesOpened {
		t.Fatalf("valid owner %+v %v", got, err)
	}
	for _, change := range []func(*cm.Status){
		func(s *cm.Status) { s.Active = false }, func(s *cm.Status) { s.Term++ }, func(s *cm.Status) { s.Activation++ },
		func(s *cm.Status) { s.Epoch++ }, func(s *cm.Status) { s.Incarnation += "-wrong" }, func(s *cm.Status) { s.NodeID += "-wrong" },
		func(s *cm.Status) { s.Ready = false }, func(s *cm.Status) { s.Pending = true }, func(s *cm.Status) { s.FenceID = "held-fence" },
		func(s *cm.Status) { s.Role = cm.Follower }, func(s *cm.Status) { s.PeerNodeID += "-wrong" },
		func(s *cm.Status) { s.DomainApplied = nil },
		func(s *cm.Status) { s.DomainApplied = map[string]uint64{"auth": 1} },
	} {
		bad := live
		change(&bad)
		if out, err := owner.observe(t.Context(), p, cm.ProductInitializationWindow{Live: bad}, record); err == nil || out != (cm.ProductInitializationOwner{}) {
			t.Fatalf("accepted changed generation %+v: %+v %v", bad, out, err)
		}
	}
	// Same values in a replacement publication cannot satisfy the original
	// RPC's record, including the second callback in the verified window.
	owner.revoke()
	if err := owner.publish(incoming); err != nil {
		t.Fatal(err)
	}
	if out, err := owner.observe(t.Context(), p, cm.ProductInitializationWindow{Live: live}, record); err == nil || out != (cm.ProductInitializationOwner{}) {
		t.Fatalf("replaced owner accepted %+v %v", out, err)
	}
	stop()
	if out, err := owner.observe(t.Context(), p, cm.ProductInitializationWindow{Live: live}, owner.ready.Load()); !errors.Is(err, context.Canceled) || out != (cm.ProductInitializationOwner{}) {
		t.Fatalf("retired lifetime accepted %+v %v", out, err)
	}
}
