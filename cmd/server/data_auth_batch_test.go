package server

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestAuthorityBatchIssuerUsesOneFreshViewForExactGrants(t *testing.T) {
	grants := make([]cluster.Grant, 3)
	for i := range grants {
		grants[i] = cluster.Grant{NamespaceID: "tenant", TargetNodeID: fmt.Sprintf("data-%d", i), StorageIncarnation: "disk-1", Operation: "write", VolumeID: "volume", PlanID: "plan", UploadID: "upload", AttemptID: "attempt", Objects: []cluster.ObjectScope{{ID: "object", Size: 123, Hash: "0123456789abcdef0123456789abcdef"}}, Expires: time.Now().Add(time.Minute)}
	}
	views, signatures := 0, 0
	inView := false
	view := func(ctx context.Context, fn func(cm.Status) error) error {
		views++
		if inView {
			t.Fatal("recursive Authority view")
		}
		inView = true
		defer func() { inView = false }()
		return fn(cm.Status{Active: true})
	}
	signer := func(ctx context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
		if !inView || principal != "origin-ak" || !reflect.DeepEqual(grant, grants[signatures]) {
			t.Fatalf("signature escaped its gated exact grant: gated=%t principal=%q grant=%+v", inView, principal, grant)
		}
		signatures++
		return cluster.Credentials{AccessKeyID: grant.TargetNodeID, Expiration: grant.Expires}, nil
	}
	issuer := authorityBatchIssuer(view, nil, signer)
	for call := 1; call <= 2; call++ {
		signatures = 0
		credentials, err := issuer(t.Context(), "origin-ak", grants)
		if err != nil || len(credentials) != len(grants) || views != call || signatures != len(grants) {
			t.Fatalf("call=%d views=%d signatures=%d credentials=%d err=%v", call, views, signatures, len(credentials), err)
		}
		for i, credential := range credentials {
			if credential.AccessKeyID != grants[i].TargetNodeID || !credential.Expiration.Equal(grants[i].Expires) {
				t.Fatalf("credential order or expiry changed: index=%d credential=%+v", i, credential)
			}
		}
	}
}

func TestAuthorityBatchIssuerDiscardsFailedOrCanceledBatch(t *testing.T) {
	for _, test := range []struct {
		name      string
		wantCalls int
		wantViews int
		wantError error
	}{
		{name: "gate rejected", wantViews: 1, wantError: cm.ErrNotLeader},
		{name: "gate failed after callback", wantViews: 1, wantCalls: 3, wantError: cm.ErrNotLeader},
		{name: "second signer rejected", wantViews: 1, wantCalls: 2, wantError: cm.ErrNotReady},
		{name: "canceled before gate", wantError: context.Canceled},
		{name: "canceled during signing", wantViews: 1, wantCalls: 1, wantError: context.Canceled},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			views, calls := 0, 0
			view := func(ctx context.Context, fn func(cm.Status) error) error {
				views++
				if test.name == "gate rejected" {
					return cm.ErrNotLeader
				}
				if err := fn(cm.Status{Active: true}); err != nil {
					return err
				}
				if test.name == "gate failed after callback" {
					return cm.ErrNotLeader
				}
				return nil
			}
			signer := func(context.Context, string, cluster.Grant) (cluster.Credentials, error) {
				calls++
				if test.name == "second signer rejected" && calls == 2 {
					return cluster.Credentials{}, cm.ErrNotReady
				}
				if test.name == "canceled during signing" {
					cancel()
				}
				return cluster.Credentials{AccessKeyID: "partial-must-not-escape"}, nil
			}
			if test.name == "canceled before gate" {
				cancel()
			}
			credentials, err := authorityBatchIssuer(view, nil, signer)(ctx, "origin-ak", make([]cluster.Grant, 3))
			if !errors.Is(err, test.wantError) || credentials != nil || calls != test.wantCalls || views != test.wantViews {
				t.Fatalf("credentials=%+v err=%v calls=%d views=%d", credentials, err, calls, views)
			}
		})
	}
}

func TestAuthorityBatchIssuerRejectsNonServingAuthority(t *testing.T) {
	authority, err := cm.Open(cm.Config{
		Directory: t.TempDir(), ClusterID: "batch-gate", NodeID: "meta-b", PeerNodeID: "meta-a",
		Incarnation: "incarnation", Epoch: 1, Role: cm.Follower,
		Engine: cm.EnginePairedAuthority, EngineVersion: cm.EngineVersionV1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := authority.Close(); err != nil {
			t.Error(err)
		}
	})
	signed := false
	signer := func(context.Context, string, cluster.Grant) (cluster.Credentials, error) {
		signed = true
		return cluster.Credentials{}, nil
	}
	credentials, err := authorityBatchIssuer(authority.ViewBarrier, nil, signer)(t.Context(), "origin-ak", make([]cluster.Grant, 3))
	if !errors.Is(err, cm.ErrNotLeader) || signed || credentials != nil {
		t.Fatalf("non-serving Authority signed: credentials=%+v err=%v called=%t", credentials, err, signed)
	}
}
