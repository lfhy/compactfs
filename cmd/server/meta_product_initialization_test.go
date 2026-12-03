package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestMetaProductInitializationUsesPublishedOwnerAndWindow(t *testing.T) {
	life, stop := context.WithCancel(t.Context())
	defer stop()
	service, retire := context.WithCancel(life)
	defer retire()
	expected := testMetaServingStatus()
	a := &testMetaGenerationAuthority{status: expected}
	published := &metaPublishedFiles{files: &clusterfs.Server{}, initialization: &metaProductInitialization{generation: metaServiceGeneration{authority: a, expected: expected}, life: life, service: service}}
	var active atomic.Pointer[metaPublishedFiles]
	active.Store(published)
	window := cm.ProductInitializationWindow{Live: expected}
	owner, err := published.captureInitialization(t.Context(), &active, window)
	want := cm.ProductInitializationOwner{Version: cm.ProductInitializationCaptureVersion, AuthorityService: "meta", ClusterID: expected.ClusterID, NodeID: expected.NodeID, Incarnation: expected.Incarnation, Epoch: expected.Epoch, Term: expected.Term, Activation: expected.Activation, MetaFenceAll: true, MetaAuthorityBound: true, MetaServicesOpened: true}
	if err != nil || !reflect.DeepEqual(owner, want) {
		t.Fatalf("actual publication owner: %+v %v", owner, err)
	}
	if a.views != 0 || a.statusReads != 0 {
		t.Fatal("owner capture reentered Authority instead of using supplied window")
	}
	// Even a fresh pointer in the same term/activation cannot replace the owner
	// captured at this request's entry; the second verifier callback must refuse.
	replacement := *published
	active.Store(&replacement)
	if got, err := published.captureInitialization(t.Context(), &active, window); err == nil || got != (cm.ProductInitializationOwner{}) {
		t.Fatalf("replaced owner retained evidence: %+v %v", got, err)
	}
	active.Store(published)
	active.Store(nil)
	if got, err := published.captureInitialization(t.Context(), &active, window); err == nil || got != (cm.ProductInitializationOwner{}) {
		t.Fatalf("revoked owner retained evidence: %+v %v", got, err)
	}
}

func TestMetaProductInitializationRejectsIncompleteRetiredAndStaleOwners(t *testing.T) {
	for _, kind := range []string{"nil-owner", "no-files", "no-record", "stale-term", "stale-activation", "inactive", "service-retired", "life-canceled", "call-canceled"} {
		t.Run(kind, func(t *testing.T) {
			life, stop := context.WithCancel(t.Context())
			defer stop()
			service, retire := context.WithCancel(life)
			defer retire()
			expected := testMetaServingStatus()
			published := &metaPublishedFiles{files: &clusterfs.Server{}, initialization: &metaProductInitialization{generation: metaServiceGeneration{expected: expected}, life: life, service: service}}
			call := t.Context()
			var cancel context.CancelFunc
			window := cm.ProductInitializationWindow{Live: expected}
			switch kind {
			case "nil-owner":
				published = nil
			case "no-files":
				published.files = nil
			case "no-record":
				published.initialization = nil
			case "stale-term":
				window.Live.Term++
			case "stale-activation":
				window.Live.Activation++
			case "inactive":
				window.Live.Active = false
			case "service-retired":
				retire()
			case "life-canceled":
				stop()
			case "call-canceled":
				call, cancel = context.WithCancel(call)
				cancel()
			}
			var active atomic.Pointer[metaPublishedFiles]
			active.Store(published)
			if owner, err := published.captureInitialization(call, &active, window); err == nil || owner != (cm.ProductInitializationOwner{}) {
				t.Fatalf("%s produced evidence: %+v %v", kind, owner, err)
			}
		})
	}
}

func TestMetaCaptureAdminSessionRetainsOriginalCachedRevocation(t *testing.T) {
	for _, captureMethod := range []string{cm.MethodMigrationCaptureInit, cm.MethodMigrationCaptureInitEffects, cm.MethodMigrationCaptureMember} {
		t.Run(captureMethod, func(t *testing.T) {
			// Use the original Files principal callbacks with a legal pure-admin identity.
			// No Auth client/catalog is installed: an accidental user Refresh would fail.
			accounts := &accountCache{revisions: map[string]cluster.CredentialRevocation{}}
			var calls atomic.Uint64
			next := func(_ context.Context, _ cluster.Principal, method string, _ json.RawMessage) (any, error) {
				if method != captureMethod {
					t.Errorf("unexpected control method %s", method)
				}
				if !accounts.mu.TryLock() {
					return nil, cluster.Error(cluster.CodeUnavailable, "cache lock retained into Authority control")
				}
				accounts.mu.Unlock()
				calls.Add(1)
				return struct{}{}, nil
			}
			ns, err := meta.OpenNamespace(t.Context(), meta.NewMemoryEngine())
			if err != nil {
				t.Fatal(err)
			}
			fs, err := core.New(core.Config{Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, ChunkSize: 4096, Workers: 1, Read: &core.ReadConfig{Workers: 1}, SyncBackend: true})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = fs.Close() })
			tickets, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: "meta-capture-revocation", Incarnation: "generation", AuthEpoch: 1, Nodes: map[string]cluster.NodeKeys{"data-1": {TokenKey: "tttttttttttttttttttttttttttttttt", SecretKey: "ssssssssssssssssssssssssssssssss", ReceiptKey: "rrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrr"}}})
			if err != nil {
				t.Fatal(err)
			}
			service, err := clusterfs.NewServer(clusterfs.ServerConfig{FileSystem: fs, Authority: tickets, ClusterID: "meta-capture-revocation", NodeID: "meta", Keys: map[string]cluster.Identity{"admin-ak": {Principal: "operator", SecretAccessKey: maintenanceTestSecret, Roles: []string{"admin"}, Revision: 1}}, RequestAdmission: metaServingRequest(func(context.Context) error { return errors.New("held") }), BeginPrincipal: accounts.Begin, AuthorizePrincipal: accounts.Authorize, Other: next})
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(service)
			t.Cleanup(func() { _ = service.Close(context.Background()); server.Close() })
			client, err := cluster.DialRPC(t.Context(), server.URL+"/v1/control", cluster.RPCClientConfig{ClusterID: "meta-capture-revocation", NodeID: "meta", AccessKeyID: "admin-ak", SecretAccessKey: maintenanceTestSecret})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })
			var result any
			if err := client.Call(t.Context(), captureMethod, struct{}{}, &result); err != nil || calls.Load() != 1 {
				t.Fatalf("pure-admin entered business refresh or retained lock: calls=%d err=%v", calls.Load(), err)
			}
			// Publish the same cached feed state consumed by the original Authorize,
			// then use this exact authenticated connection again, without a redial.
			accounts.mu.Lock()
			accounts.revisions["admin-ak"] = cluster.CredentialRevocation{AK: "admin-ak", Sequence: 1, Revision: 2}
			accounts.mu.Unlock()
			var denied *cluster.RPCError
			err = client.Call(t.Context(), captureMethod, struct{}{}, &result)
			if !errors.As(err, &denied) || denied.Code != cluster.CodeUnauthenticated || calls.Load() != 1 {
				t.Fatalf("revoked existing admin session reached capture: calls=%d err=%v", calls.Load(), err)
			}
			accounts.mu.Lock()
			accounts.revisions["admin-ak"] = cluster.CredentialRevocation{AK: "admin-ak", Sequence: 2, Revision: 2, Disabled: true}
			accounts.mu.Unlock()
			err = client.Call(t.Context(), captureMethod, struct{}{}, &result)
			if !errors.As(err, &denied) || denied.Code != cluster.CodeUnauthenticated || calls.Load() != 1 {
				t.Fatalf("disabled existing admin session reached capture: calls=%d err=%v", calls.Load(), err)
			}
			if len(accounts.policies) != 0 {
				t.Fatal("capture initialized a business namespace catalog")
			}
		})
	}
}
