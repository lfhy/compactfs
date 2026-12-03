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
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// These are real native Auth owners with explicit local window inputs. They
// test native authentication/lifetime only, not consensus or leader history.
func TestAuthMemberObserverUsesCurrentNativeAdminWithoutLeaderOwner(t *testing.T) {
	cfg := cluster.Config{Version: cluster.ProtocolVersion, Role: "auth", NodeID: clusterauth.NodeID, ClusterID: "member-observer", MetaNodeID: "meta", MetaServer: "http://127.0.0.1:1", AuthEpoch: 3, Incarnation: "generation", Identities: map[string]cluster.Identity{"admin": {Principal: "operator", Roles: []string{"admin"}, SecretAccessKey: strings.Repeat("a", 32)}, "physical": {Principal: "replica", Roles: []string{"meta", "admin"}, SecretAccessKey: strings.Repeat("p", 32)}}, NodeKeys: map[string]cluster.NodeKeys{"data": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}}}
	native, err := clusterauth.NewServer(clusterauth.Config{Identity: cfg, StatePath: filepath.Join(t.TempDir(), "auth.db"), Gate: func(context.Context) error { panic("observer entered business Gate") }, ReplicaKeys: map[string]cluster.Identity{"physical": cfg.Identities["physical"]}})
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
	observe := authMemberStateObserver(native, life)
	window := cm.HashiCorpMemberStateWindow{Application: cm.HashiCorpApplicationCut{Version: 1, ClusterID: cfg.ClusterID, NodeID: "follower", PeerNodeID: "raft:follower", Incarnation: cfg.Incarnation, Epoch: cfg.AuthEpoch, DomainApplied: map[string]uint64{"auth": 0}}, Raft: hashicorpraft.Status{State: "Follower"}}
	admin := cluster.Principal{ID: "operator", AccessKeyID: "admin", Roles: []string{"admin"}, Revision: 1}
	if err := observe(t.Context(), admin, window); err != nil {
		t.Fatal(err)
	}
	for _, principal := range []cluster.Principal{{ID: "operator", AccessKeyID: "admin", Roles: []string{"admin"}, Revision: 2}, {ID: "other", AccessKeyID: "admin", Roles: []string{"admin"}, Revision: 1}, {ID: "replica", AccessKeyID: "physical", Roles: []string{"admin", "meta"}, Revision: 1}} {
		if err := observe(t.Context(), principal, window); err == nil {
			t.Fatalf("stale/wrong/physical principal accepted: %+v", principal)
		}
	}
	for _, change := range []func(*cm.HashiCorpMemberStateWindow){func(w *cm.HashiCorpMemberStateWindow) { w.Application.Epoch++ }, func(w *cm.HashiCorpMemberStateWindow) { w.Application.ClusterID += "-wrong" }, func(w *cm.HashiCorpMemberStateWindow) { w.Application.Incarnation += "-wrong" }, func(w *cm.HashiCorpMemberStateWindow) { w.Application.DomainApplied = map[string]uint64{"auth": 1} }, func(w *cm.HashiCorpMemberStateWindow) { w.Application.DomainApplied = nil }} {
		bad := window
		change(&bad)
		if err := observe(t.Context(), admin, bad); err == nil {
			t.Fatal("native/window drift accepted")
		}
	}
	stop()
	if err := observe(t.Context(), admin, window); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
