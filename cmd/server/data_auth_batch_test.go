package server

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestAuthorityBatchIssuerAtGenerationRejectsChangedGenerationBeforeSigning(t *testing.T) {
	a := &testMetaGenerationAuthority{status: testMetaServingStatus()}
	generation := metaServiceGeneration{authority: a, expected: a.status}
	grants := []cluster.Grant{{TargetNodeID: "data-1"}, {TargetNodeID: "data-2"}, {TargetNodeID: "data-3"}}
	signatures := 0
	signer := func(context.Context, string, cluster.Grant) (cluster.Credentials, error) {
		signatures++
		return cluster.Credentials{AccessKeyID: "must-not-escape-for-old-generation"}, nil
	}
	issuer := authorityBatchIssuerAtGeneration(a.ViewBarrier, generation.check, nil, signer, nil)
	a.status.Term++
	a.status.Activation++
	credentials, err := issuer(t.Context(), "origin-ak", grants)
	if !errors.Is(err, syscall.ESTALE) || !errors.Is(err, cm.ErrNotReady) || credentials != nil || signatures != 0 || a.views != 1 {
		t.Fatalf("stale generation signed: credentials=%+v err=%v signatures=%d views=%d", credentials, err, signatures, a.views)
	}
	a.status = generation.expected
	credentials, err = issuer(t.Context(), "origin-ak", grants)
	if err != nil || len(credentials) != len(grants) || signatures != len(grants) || a.views != 2 {
		t.Fatalf("current generation: credentials=%+v err=%v signatures=%d views=%d", credentials, err, signatures, a.views)
	}
}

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
	issuer := authorityBatchIssuer(view, nil, signer, nil)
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
			credentials, err := authorityBatchIssuer(view, nil, signer, nil)(ctx, "origin-ak", make([]cluster.Grant, 3))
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
	credentials, err := authorityBatchIssuer(authority.ViewBarrier, nil, signer, nil)(t.Context(), "origin-ak", make([]cluster.Grant, 3))
	if !errors.Is(err, cm.ErrNotLeader) || signed || credentials != nil {
		t.Fatalf("non-serving Authority signed: credentials=%+v err=%v called=%t", credentials, err, signed)
	}
}

func TestAuthorityBatchIssuerCallsRemoteBatchInsideFreshView(t *testing.T) {
	grants := []cluster.Grant{{TargetNodeID: "data-1"}, {TargetNodeID: "data-2"}, {TargetNodeID: "data-3"}}
	views, calls := 0, 0
	inside := false
	view := func(ctx context.Context, fn func(cm.Status) error) error {
		views++
		inside = true
		defer func() { inside = false }()
		return fn(cm.Status{Active: true})
	}
	scalar := func(context.Context, string, cluster.Grant) (cluster.Credentials, error) {
		t.Fatal("remote batch fell back to scalar signing")
		return cluster.Credentials{}, nil
	}
	remote := func(ctx context.Context, origin string, got []cluster.Grant) ([]cluster.Credentials, error) {
		calls++
		if !inside || origin != "origin-ak" || !reflect.DeepEqual(got, grants) {
			t.Fatalf("remote batch escaped view or changed scope: inside=%t origin=%q grants=%+v", inside, origin, got)
		}
		return []cluster.Credentials{{AccessKeyID: "data-1"}, {AccessKeyID: "data-2"}, {AccessKeyID: "data-3"}}, nil
	}
	issue := authorityBatchIssuer(view, nil, scalar, remote)
	for i := 1; i <= 2; i++ {
		got, err := issue(t.Context(), "origin-ak", grants)
		if err != nil || len(got) != 3 || views != i || calls != i {
			t.Fatalf("got=%+v err=%v views=%d remote_calls=%d", got, err, views, calls)
		}
		for j := range got {
			if got[j].AccessKeyID != grants[j].TargetNodeID {
				t.Fatalf("credential order changed: %+v", got)
			}
		}
	}
}

func TestAuthorityBatchIssuerChunksRemoteSigningInsideOneFreshView(t *testing.T) {
	grants := make([]cluster.Grant, clusterauth.MaxIssueBatchGrants+8)
	for index := range grants {
		grants[index] = cluster.Grant{TargetNodeID: fmt.Sprintf("data-%d", index)}
	}
	views := 0
	inside := false
	view := func(ctx context.Context, fn func(cm.Status) error) error {
		views++
		inside = true
		defer func() { inside = false }()
		return fn(cm.Status{Active: true})
	}
	scalar := func(context.Context, string, cluster.Grant) (cluster.Credentials, error) {
		t.Fatal("oversized generation batch fell back to scalar signing")
		return cluster.Credentials{}, nil
	}
	var chunkSizes []int
	remote := func(ctx context.Context, origin string, chunk []cluster.Grant) ([]cluster.Credentials, error) {
		if !inside || origin != "origin-ak" {
			t.Fatalf("remote chunk escaped fresh view: inside=%t origin=%q", inside, origin)
		}
		chunkSizes = append(chunkSizes, len(chunk))
		credentials := make([]cluster.Credentials, len(chunk))
		for index := range chunk {
			credentials[index].AccessKeyID = chunk[index].TargetNodeID
		}
		return credentials, nil
	}
	credentials, err := authorityBatchIssuer(view, nil, scalar, remote)(t.Context(), "origin-ak", grants)
	if err != nil || views != 1 || len(credentials) != len(grants) {
		t.Fatalf("views=%d credentials=%d err=%v", views, len(credentials), err)
	}
	if len(chunkSizes) != 2 || chunkSizes[0] != clusterauth.MaxIssueBatchGrants || chunkSizes[1] != 8 {
		t.Fatalf("remote chunk sizes=%v", chunkSizes)
	}
	for index := range grants {
		if credentials[index].AccessKeyID != grants[index].TargetNodeID {
			t.Fatalf("credential %d changed order: %+v", index, credentials[index])
		}
	}
}

func TestAuthorityBatchIssuerNeverRetriesRemoteFailure(t *testing.T) {
	for _, scenario := range []string{"unknown method", "unavailable", "partial error", "short", "extra", "cancel", "late gate failure", "gate rejection"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			view := func(ctx context.Context, fn func(cm.Status) error) error {
				if scenario == "gate rejection" {
					return cm.ErrNotLeader
				}
				if err := fn(cm.Status{Active: true}); err != nil {
					return err
				}
				if scenario == "late gate failure" {
					return cm.ErrNotLeader
				}
				return nil
			}
			scalar := func(context.Context, string, cluster.Grant) (cluster.Credentials, error) {
				t.Fatal("failed remote batch retried via scalar issuer")
				return cluster.Credentials{}, nil
			}
			remote := func(context.Context, string, []cluster.Grant) ([]cluster.Credentials, error) {
				calls++
				switch scenario {
				case "unknown method":
					return nil, cluster.Error(cluster.CodeNotFound, "unknown Auth method")
				case "unavailable":
					return nil, cluster.Error(cluster.CodeUnavailable, "lost response")
				case "partial error":
					return make([]cluster.Credentials, 1), errors.New("second signature failed")
				case "short":
					return make([]cluster.Credentials, 2), nil
				case "extra":
					return make([]cluster.Credentials, 4), nil
				case "cancel":
					cancel()
				}
				return make([]cluster.Credentials, 3), nil
			}
			got, err := authorityBatchIssuer(view, nil, scalar, remote)(ctx, "origin-ak", make([]cluster.Grant, 3))
			wantCalls := 1
			if scenario == "gate rejection" {
				wantCalls = 0
			}
			if err == nil || got != nil || calls != wantCalls {
				t.Fatalf("result escaped or retried: got=%+v err=%v calls=%d", got, err, calls)
			}
		})
	}
}

func TestMetaAuthenticationExternalBatchRoundTrip(t *testing.T) {
	dir, _, _, endpoint := authManageFixture(t)
	cfg, err := cluster.LoadConfig(filepath.Join(dir, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	user, err := cluster.LoadConfig(filepath.Join(dir, "client.json"))
	if err != nil {
		t.Fatal(err)
	}
	command := &Command{externalAuth: true, authServer: endpoint.URL}
	_, rawBatch, authenticate, _, closeAuth, err := command.metaAuthentication(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeAuth()
	if rawBatch == nil || authenticate == nil {
		t.Fatal("external Auth batch or identity lookup was not wired")
	}
	nodes := append([]string(nil), cfg.DataNodeIDs...)
	sort.Strings(nodes)
	if len(nodes) != 3 {
		t.Fatalf("fixture Data nodes=%v", nodes)
	}
	grants := make([]cluster.Grant, len(nodes))
	for i, node := range nodes {
		grants[i] = cluster.Grant{TargetNodeID: node, StorageIncarnation: "disk-generation", Operation: "write", PlanID: "plan", UploadID: "upload", AttemptID: "attempt", Objects: []cluster.ObjectScope{{ID: "object", Size: 256, Hash: strings.Repeat("0", 32)}}, Expires: time.Now().UTC().Add(time.Minute)}
	}
	view := func(ctx context.Context, fn func(cm.Status) error) error { return fn(cm.Status{Active: true}) }
	got, err := authorityBatchIssuer(view, nil, nil, rawBatch)(t.Context(), user.AccessKeyID, grants)
	if err != nil || len(got) != len(grants) {
		t.Fatalf("Auth batch round trip: got=%d err=%v", len(got), err)
	}
	validator, err := cfg.Authority()
	if err != nil {
		t.Fatal(err)
	}
	for i, credential := range got {
		claims, _, err := validator.VerifyCredentials(credential.AccessKeyID, credential.SecurityToken, nodes[i])
		if err != nil {
			t.Fatal(err)
		}
		want := grants[i]
		want.OriginAccessKeyID, want.CredentialRevision = claims.Grant.OriginAccessKeyID, claims.Grant.CredentialRevision
		if want.OriginAccessKeyID != user.AccessKeyID || want.CredentialRevision == 0 || !reflect.DeepEqual(claims.Grant, want) {
			t.Fatalf("Auth batch changed exact grant: got=%+v want=%+v", claims.Grant, want)
		}
	}
	local := &Command{}
	_, localBatch, localAuth, _, closeLocal, err := local.metaAuthentication(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeLocal()
	if localBatch != nil || localAuth != nil {
		t.Fatal("local signing unexpectedly requires remote batch or identity lookup")
	}
}
