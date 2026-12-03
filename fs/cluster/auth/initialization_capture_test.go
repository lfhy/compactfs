package auth

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
)

func TestInitializationCaptureReauthenticatesCurrentNativeSnapshot(t *testing.T) {
	cfg := adminConfig(t)
	cfg.ReplicaKeys = map[string]cluster.Identity{"physical": {Principal: "physical", Roles: []string{"meta", "admin"}, SecretAccessKey: strings.Repeat("p", 32)}}
	s, _ := testServer(t, cfg)
	admin, err := s.authenticate("admin-ak", "")
	if err != nil {
		t.Fatal(err)
	}
	p := cluster.Principal{ID: admin.Principal, AccessKeyID: "admin-ak", Revision: admin.Revision, NamespaceID: admin.NamespaceID, Roles: admin.Roles}
	before := s.snapshot.Load()
	s.gate = func(context.Context) error { panic("initialization observer entered Gate") }
	got, err := s.ReadInitializationCaptureState(t.Context(), p)
	if err != nil || got.ClusterID != cfg.Identity.ClusterID || got.Epoch != cfg.Identity.AuthEpoch || got.Incarnation != cfg.Identity.Incarnation || got.Sequence != before.sequence || s.snapshot.Load() != before {
		t.Fatalf("native capture changed state or returned wrong generation: %+v %v", got, err)
	}
	for _, bad := range []cluster.Principal{
		{ID: "physical", AccessKeyID: "physical", Roles: []string{"admin"}},
		{ID: "meta-a", AccessKeyID: "meta-ak", Roles: []string{"admin"}, Revision: 1},
		{ID: "forged", AccessKeyID: p.AccessKeyID, Roles: p.Roles, Revision: p.Revision},
		{ID: p.ID, AccessKeyID: p.AccessKeyID, Roles: p.Roles, Revision: p.Revision + 1},
	} {
		if out, err := s.ReadInitializationCaptureState(t.Context(), bad); err == nil || out != (InitializationCaptureState{}) {
			t.Fatalf("accepted stale/forged caller %+v: %+v %v", bad, out, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if out, err := s.ReadInitializationCaptureState(ctx, p); !errors.Is(err, context.Canceled) || out != (InitializationCaptureState{}) {
		t.Fatalf("cancel result %+v %v", out, err)
	}
	// A session authenticated before the replicated revocation must no longer
	// capture. Mutation here uses the original gate and publishes a real snapshot.
	s.gate = nil
	if err := s.DisableKey(t.Context(), p.AccessKeyID); err != nil {
		t.Fatal(err)
	}
	s.gate = func(context.Context) error { panic("revoked observer entered Gate") }
	if out, err := s.ReadInitializationCaptureState(t.Context(), p); err == nil || out != (InitializationCaptureState{}) {
		t.Fatalf("revoked session captured %+v %v", out, err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if out, err := s.ReadInitializationCaptureState(t.Context(), p); err == nil || out != (InitializationCaptureState{}) {
		t.Fatalf("closed owner captured %+v %v", out, err)
	}
}
