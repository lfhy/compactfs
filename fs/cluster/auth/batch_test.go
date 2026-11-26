package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

func batchGrants(count int) []cluster.Grant {
	grants := make([]cluster.Grant, count)
	for i := range grants {
		grant := testGrant()
		grant.PlanID = fmt.Sprintf("plan-%d", i)
		grant.UploadID = fmt.Sprintf("upload-%d", i)
		grant.AttemptID = fmt.Sprintf("attempt-%d", i)
		grant.VolumeID = fmt.Sprintf("volume-%d", i)
		grant.StorageIncarnation = fmt.Sprintf("disk-%d", i)
		grant.Objects[0].ID = fmt.Sprintf("object-%d", i)
		grant.Expires = grant.Expires.UTC()
		grants[i] = grant
	}
	return grants
}

func requireBatchError(t *testing.T, credentials []cluster.Credentials, err error, code string) {
	t.Helper()
	if credentials != nil || err == nil {
		t.Fatalf("batch failure leaked credentials or succeeded: count=%d error=%v", len(credentials), err)
	}
	if code != "" {
		var rpcErr *cluster.RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != code {
			t.Fatalf("batch error: got %v, want code %s", err, code)
		}
	}
}

func TestIssueBatchRPCPreservesOrderExactScopeAndExpiry(t *testing.T) {
	cfg := testConfig(t)
	expires := time.Now().Add(40 * time.Second).UTC()
	identity := cfg.Identity.Identities["client-ak"]
	identity.Expires = expires
	cfg.Identity.Identities["client-ak"] = identity
	for i := 2; i <= 3; i++ {
		cfg.Identity.NodeKeys[fmt.Sprintf("data-%d", i)] = cluster.NodeKeys{
			TokenKey: strings.Repeat(fmt.Sprint(i), 32), SecretKey: strings.Repeat(fmt.Sprint(i+3), 32), ReceiptKey: strings.Repeat(fmt.Sprint(i+6), 32),
		}
	}
	var gates atomic.Int32
	cfg.Gate = func(context.Context) error { gates.Add(1); return nil }
	s, h := testServer(t, cfg)
	c := testClient(t, cfg, h.URL, "meta-ak")
	grants := batchGrants(3)
	for i := range grants {
		grants[i].TargetNodeID = fmt.Sprintf("data-%d", i+1)
		// Auth owns origin/revision, even when a caller provides other values.
		grants[i].OriginAccessKeyID, grants[i].CredentialRevision = "forged-origin", 999
	}
	before, _ := json.Marshal(grants)
	credentials, err := c.IssueBatch(context.Background(), "client-ak", grants)
	if err != nil || len(credentials) != len(grants) {
		t.Fatalf("issue batch: count=%d error=%v", len(credentials), err)
	}
	if gates.Load() != 1 {
		t.Fatalf("batch ran %d quorum gates, want one", gates.Load())
	}
	validator, err := cfg.Identity.Authority()
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool)
	for i, credential := range credentials {
		claims, secret, err := validator.VerifyCredentials(credential.AccessKeyID, credential.SecurityToken, grants[i].TargetNodeID)
		if err != nil || secret != credential.SecretAccessKey || claims.Version != cluster.CredentialTokenVersion || claims.Principal != "writer" {
			t.Fatalf("credential %d verification: version=%d error=%v", i, claims.Version, err)
		}
		want := grants[i]
		want.OriginAccessKeyID, want.CredentialRevision, want.Expires = "client-ak", 1, expires
		if !reflect.DeepEqual(claims.Grant, want) || !credential.Expiration.Equal(expires) {
			t.Fatalf("credential %d scope/order/clamp changed: got %+v want %+v", i, claims.Grant, want)
		}
		if seen[credential.AccessKeyID] {
			t.Fatal("batch reused an independent credential")
		}
		seen[credential.AccessKeyID] = true
		wrongTarget := fmt.Sprintf("data-%d", (i+1)%3+1)
		if _, _, err := validator.VerifyCredentials(credential.AccessKeyID, credential.SecurityToken, wrongTarget); err == nil {
			t.Fatal("credential escaped exact replica scope")
		}
		request := httptest.NewRequest(http.MethodPut, "http://data/v1/data/object", nil)
		if err := cluster.SignRequest(request, credential, cluster.RequestScope{TargetNodeID: want.TargetNodeID, Operation: want.Operation, Object: want.Objects[0], RequestID: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
		if _, err := validator.VerifyRequest(request, want.TargetNodeID, want.Operation, want.Objects[0]); err != nil {
			t.Fatal("Data rejected exact batch credential", err)
		}
		wrongObject := want.Objects[0]
		wrongObject.ID += "-unapproved"
		if _, err := validator.VerifyRequest(request, want.TargetNodeID, want.Operation, wrongObject); err == nil {
			t.Fatal("credential escaped exact object scope")
		}
	}
	after, _ := json.Marshal(grants)
	if string(before) != string(after) {
		t.Fatal("batch changed caller-owned grants")
	}
	if _, err := s.IssueBatch(context.Background(), "client-ak", grants[:1]); err != nil || gates.Load() != 2 {
		t.Fatalf("public batch must gate once: gates=%d error=%v", gates.Load(), err)
	}
	if _, err := c.Issue(context.Background(), "client-ak", grants[0]); err != nil || gates.Load() != 4 {
		t.Fatalf("scalar RPC gate behavior changed: gates=%d error=%v", gates.Load(), err)
	}
	background, err := c.IssueBatch(context.Background(), "meta-ak", grants)
	if err != nil {
		t.Fatal(err)
	}
	for i, credential := range background {
		claims, _, err := validator.VerifyCredentials(credential.AccessKeyID, credential.SecurityToken, grants[i].TargetNodeID)
		if err != nil || claims.Version != cluster.ProtocolVersion || claims.Grant.OriginAccessKeyID != "" || claims.Grant.CredentialRevision != 0 {
			t.Fatalf("service grant incorrectly acquired user revocation scope: version=%d error=%v", claims.Version, err)
		}
	}
}

func TestIssueBatchRPCRejectsUnauthorizedCallersAndGeneration(t *testing.T) {
	for _, key := range []string{"client-ak", "reader-ak", "admin-ak", "peer-ak"} {
		t.Run(key, func(t *testing.T) {
			cfg := testConfig(t)
			cfg.Identity.Identities["reader-ak"] = cluster.Identity{Principal: "reader", SecretAccessKey: strings.Repeat("a", 32), Roles: []string{"reader"}}
			cfg.Identity.Identities["admin-ak"] = cluster.Identity{Principal: "admin", SecretAccessKey: strings.Repeat("b", 32), Roles: []string{"admin"}}
			peer := cluster.Identity{Principal: "auth-peer", SecretAccessKey: strings.Repeat("p", 32), Roles: []string{"meta"}}
			cfg.Identity.Identities["peer-ak"] = peer
			cfg.ReplicaKeys = map[string]cluster.Identity{"peer-ak": peer}
			_, h := testServer(t, cfg)
			c := testClient(t, cfg, h.URL, key)
			credentials, err := c.IssueBatch(context.Background(), "client-ak", batchGrants(1))
			requireBatchError(t, credentials, err, cluster.CodePermissionDenied)
		})
	}
	cfg := testConfig(t)
	_, h := testServer(t, cfg)
	for _, change := range []string{"epoch", "incarnation"} {
		t.Run(change, func(t *testing.T) {
			stale := cfg
			if change == "epoch" {
				stale.Identity.AuthEpoch++
			} else {
				stale.Identity.Incarnation += "-unknown"
			}
			c := testClient(t, stale, h.URL, "meta-ak")
			credentials, err := c.IssueBatch(context.Background(), "client-ak", batchGrants(1))
			requireBatchError(t, credentials, err, cluster.CodePermissionDenied)
		})
	}
}

func TestIssueBatchRPCUsesCallerAndOriginAfterGateCatchup(t *testing.T) {
	for _, revoked := range []string{"meta-ak", "client-ak"} {
		t.Run(revoked, func(t *testing.T) {
			cfg := testConfig(t)
			var s *Server
			var gates atomic.Int32
			cfg.Gate = func(ctx context.Context) error {
				if gates.Add(1) != 1 {
					return errors.New("unexpected repeated batch gate")
				}
				record := s.snapshot.Load().credentials[revoked]
				previous := record.Info.Revision
				record.Info.Disabled, record.Info.Revision = true, previous+1
				payload, err := encodeRecord(mutation{Version: storeVersion, Credentials: []credentialChange{{Expected: previous, Record: record}}})
				if err != nil {
					return err
				}
				return s.Apply(ctx, 1, payload)
			}
			var h *httptest.Server
			s, h = testServer(t, cfg)
			c := testClient(t, cfg, h.URL, "meta-ak")
			credentials, err := c.IssueBatch(context.Background(), "client-ak", batchGrants(3))
			requireBatchError(t, credentials, err, cluster.CodeUnauthenticated)
			if gates.Load() != 1 || !s.snapshot.Load().credentials[revoked].Info.Disabled {
				t.Fatalf("catchup was not applied exactly once: gates=%d", gates.Load())
			}
		})
	}
}

func TestIssueBatchRPCBoundsAndLastGrantFailure(t *testing.T) {
	cfg := testConfig(t)
	s, h := testServer(t, cfg)
	c := testClient(t, cfg, h.URL, "meta-ak")
	for _, count := range []int{1, MaxIssueBatchGrants} {
		credentials, err := c.IssueBatch(context.Background(), "client-ak", batchGrants(count))
		if err != nil || len(credentials) != count {
			t.Fatalf("valid bound %d rejected: count=%d error=%v", count, len(credentials), err)
		}
	}
	for _, count := range []int{0, MaxIssueBatchGrants + 1} {
		grants := batchGrants(count)
		credentials, err := c.IssueBatch(context.Background(), "client-ak", grants)
		requireBatchError(t, credentials, err, cluster.CodeInvalidArgument)
		credentials, err = s.IssueBatch(context.Background(), "client-ak", grants)
		requireBatchError(t, credentials, err, cluster.CodeInvalidArgument)
		// Bypass client validation to exercise the actual RPC boundary.
		var result []cluster.Credentials
		err = c.call(context.Background(), "token.issue.batch", IssueBatchRequest{Principal: "client-ak", Grants: grants, Epoch: cfg.Identity.AuthEpoch, Incarnation: cfg.Identity.Incarnation}, &result)
		requireBatchError(t, result, err, cluster.CodeInvalidArgument)
	}
	for _, invalid := range []string{"target", "object-count", "token-size", "expiry", "duplicate-object", "scope"} {
		t.Run(invalid, func(t *testing.T) {
			grants := batchGrants(3)
			last := &grants[len(grants)-1]
			switch invalid {
			case "target":
				last.TargetNodeID = "unknown-data"
			case "object-count":
				last.Objects = make([]cluster.ObjectScope, 257)
				for i := range last.Objects {
					last.Objects[i] = cluster.ObjectScope{ID: fmt.Sprint(i), Size: 1, Hash: strings.Repeat("0", 32)}
				}
			case "token-size":
				last.Objects = make([]cluster.ObjectScope, 30)
				for i := range last.Objects {
					last.Objects[i] = cluster.ObjectScope{ID: fmt.Sprint(i) + strings.Repeat("x", 4090), Size: 1, Hash: strings.Repeat("0", 32)}
				}
			case "expiry":
				last.Expires = time.Now().Add(6 * time.Minute)
			case "duplicate-object":
				last.Objects = append(last.Objects, last.Objects[0])
			case "scope":
				last.NamespaceID = "unregistered"
			}
			credentials, err := c.IssueBatch(context.Background(), "client-ak", grants)
			requireBatchError(t, credentials, err, "")
			credentials, err = s.IssueBatch(context.Background(), "client-ak", grants)
			requireBatchError(t, credentials, err, "")
		})
	}
}

func TestIssueBatchRPCOriginPolicyAndNamespace(t *testing.T) {
	cfg := testConfig(t)
	cfg.Identity.MultiUser = true
	cfg.Identity.Namespaces = map[string]string{"": "", "a": "opaque-a", "b": "opaque-b"}
	client := cfg.Identity.Identities["client-ak"]
	client.NamespaceID = "opaque-a"
	cfg.Identity.Identities["client-ak"] = client
	cfg.Identity.Identities["reader-ak"] = cluster.Identity{Principal: "reader", SecretAccessKey: strings.Repeat("a", 32), Roles: []string{"reader"}, NamespaceID: "opaque-a"}
	s, h := testServer(t, cfg)
	c := testClient(t, cfg, h.URL, "meta-ak")
	for _, origin := range []string{"missing-ak", "old-ak", "reader-ak", "writer"} {
		grants := batchGrants(3)
		for i := range grants {
			grants[i].NamespaceID = "opaque-a"
		}
		credentials, err := c.IssueBatch(context.Background(), origin, grants)
		requireBatchError(t, credentials, err, "")
	}
	grants := batchGrants(3)
	for i := range grants {
		grants[i].NamespaceID = "opaque-a"
		grants[i].Operation = "read"
	}
	if credentials, err := c.IssueBatch(context.Background(), "reader-ak", grants); err != nil || len(credentials) != 3 {
		t.Fatalf("reader exact read scope rejected: count=%d error=%v", len(credentials), err)
	}
	grants[2].NamespaceID = "opaque-b"
	credentials, err := c.IssueBatch(context.Background(), "client-ak", grants)
	requireBatchError(t, credentials, err, cluster.CodePermissionDenied)
	grants[2].NamespaceID = "opaque-a"
	if err := s.DisableNamespace(context.Background(), "opaque-a"); err != nil {
		t.Fatal(err)
	}
	credentials, err = c.IssueBatch(context.Background(), "meta-ak", grants)
	requireBatchError(t, credentials, err, cluster.CodePermissionDenied)
}

func TestIssueBatchCancellationAndCloseReturnNoCredentials(t *testing.T) {
	for _, operation := range []string{"cancel", "client-close", "server-close"} {
		t.Run(operation, func(t *testing.T) {
			cfg := testConfig(t)
			started := make(chan struct{}, 1)
			cfg.Gate = func(ctx context.Context) error {
				started <- struct{}{}
				<-ctx.Done()
				return ctx.Err()
			}
			s, h := testServer(t, cfg)
			c := testClient(t, cfg, h.URL, "meta-ak")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			type result struct {
				credentials []cluster.Credentials
				err         error
			}
			done := make(chan result, 1)
			go func() {
				credentials, err := c.IssueBatch(ctx, "client-ak", batchGrants(3))
				done <- result{credentials, err}
			}()
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("batch did not reach fresh gate")
			}
			switch operation {
			case "cancel":
				cancel()
			case "client-close":
				if err := c.Close(); err != nil {
					t.Fatal(err)
				}
			case "server-close":
				closeCtx, closeCancel := context.WithTimeout(context.Background(), time.Second)
				defer closeCancel()
				if err := s.Close(closeCtx); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case result := <-done:
				requireBatchError(t, result.credentials, result.err, "")
			case <-time.After(time.Second):
				t.Fatal("batch did not stop after cancel/close")
			}
		})
	}
	cfg := testConfig(t)
	s, h := testServer(t, cfg)
	c := testClient(t, cfg, h.URL, "meta-ak")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	credentials, err := c.IssueBatch(ctx, "client-ak", batchGrants(3))
	requireBatchError(t, credentials, err, "")
	credentials, err = s.IssueBatch(ctx, "client-ak", batchGrants(3))
	requireBatchError(t, credentials, err, "")
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	credentials, err = c.IssueBatch(context.Background(), "client-ak", batchGrants(3))
	requireBatchError(t, credentials, err, "")
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	credentials, err = s.IssueBatch(context.Background(), "client-ak", batchGrants(3))
	requireBatchError(t, credentials, err, cluster.CodeUnavailable)
}

func batchRPCClient(t *testing.T, handler cluster.RPCHandler) *Client {
	t.Helper()
	cfg := testConfig(t)
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: cfg.Identity.ClusterID, NodeID: NodeID, Keys: cfg.Identity.Identities, Handler: handler})
	if err != nil {
		t.Fatal(err)
	}
	h := httptest.NewServer(rpc)
	t.Cleanup(func() { _ = rpc.Close(context.Background()); h.Close() })
	return testClient(t, cfg, h.URL, "meta-ak")
}

func TestIssueBatchClientRejectsBadCountWithoutRetryOrFallback(t *testing.T) {
	for _, outcome := range []string{"old-auth", "unavailable", "too-few", "too-many"} {
		t.Run(outcome, func(t *testing.T) {
			var batches, scalars atomic.Int32
			c := batchRPCClient(t, func(_ context.Context, _ cluster.Principal, method string, raw json.RawMessage) (any, error) {
				if method != "token.issue.batch" {
					scalars.Add(1)
					return nil, errors.New("unexpected fallback method")
				}
				batches.Add(1)
				switch outcome {
				case "old-auth":
					return nil, cluster.Error(cluster.CodeNotFound, "unknown Auth method")
				case "unavailable":
					return nil, cluster.Error(cluster.CodeUnavailable, "Auth quorum unavailable")
				case "too-few":
					return make([]cluster.Credentials, 2), nil
				default:
					return make([]cluster.Credentials, 4), nil
				}
			})
			credentials, err := c.IssueBatch(context.Background(), "client-ak", batchGrants(3))
			requireBatchError(t, credentials, err, "")
			if batches.Load() != 1 || scalars.Load() != 0 {
				t.Fatalf("automatic retry/fallback: batches=%d scalar=%d", batches.Load(), scalars.Load())
			}
			if outcome == "old-auth" {
				var rpcErr *cluster.RPCError
				if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeNotFound {
					t.Fatalf("old Auth rejection hidden: %v", err)
				}
			}
		})
	}
}

func TestIssueBatchClientDoesNotReplayLostResponse(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{}, 1)
	c := batchRPCClient(t, func(ctx context.Context, _ cluster.Principal, method string, _ json.RawMessage) (any, error) {
		if method != "token.issue.batch" {
			return nil, errors.New("unexpected scalar fallback")
		}
		if calls.Add(1) == 1 {
			started <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return make([]cluster.Credentials, 3), nil
	})
	done := make(chan error, 1)
	go func() {
		credentials, err := c.IssueBatch(context.Background(), "client-ak", batchGrants(3))
		if credentials != nil {
			err = errors.New("lost response returned credentials")
		}
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("request did not reach Auth")
	}
	c.mu.Lock()
	rpc := c.rpc
	c.mu.Unlock()
	if err := rpc.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("lost response succeeded")
		}
	case <-time.After(time.Second):
		t.Fatal("lost response did not stop")
	}
	if calls.Load() != 1 {
		t.Fatalf("uncertain batch automatically replayed: %d", calls.Load())
	}
	if credentials, err := c.IssueBatch(context.Background(), "client-ak", batchGrants(3)); err != nil || len(credentials) != 3 || calls.Load() != 2 {
		t.Fatalf("explicit next call failed to reconnect: count=%d calls=%d error=%v", len(credentials), calls.Load(), err)
	}
}
