package cluster

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func testAuthority(t *testing.T) (*Authority, NodeKeys) {
	t.Helper()
	keys := NodeKeys{strings.Repeat("t", 32), strings.Repeat("s", 32), strings.Repeat("r", 32)}
	a, err := NewAuthority(AuthorityConfig{ClusterID: "cluster", Incarnation: "recovery-1", Nodes: map[string]NodeKeys{"data-a": keys, "data-b": {strings.Repeat("u", 32), strings.Repeat("v", 32), strings.Repeat("w", 32)}}})
	if err != nil {
		t.Fatal(err)
	}
	return a, keys
}
func testGrant() Grant {
	return Grant{TargetNodeID: "data-a", Operation: "read", VolumeID: "volume", PlanID: "plan", Objects: []ObjectScope{{ID: "object", Size: 4, Hash: strings.Repeat("a", 32)}}, Expires: time.Now().Add(time.Minute)}
}

func TestCredentialsNodeScopeAndRequestTampering(t *testing.T) {
	a, _ := testAuthority(t)
	grant := testGrant()
	credentials, err := a.Issue("alice", grant)
	if err != nil {
		t.Fatal(err)
	}
	scope := RequestScope{TargetNodeID: "data-a", Operation: "read", Object: grant.Objects[0], RequestID: "get-1"}
	req, _ := http.NewRequest(http.MethodGet, "http://gateway/nodes/data-a/v1/data/object", nil)
	if err := SignRequest(req, credentials, scope); err != nil {
		t.Fatal(err)
	}
	verified, err := a.VerifyRequest(req, "data-a", "read", scope.Object)
	if err != nil || verified.Claims.Principal != "alice" {
		t.Fatalf("verify: %#v %v", verified, err)
	}
	// Gateways can rewrite transport URLs, but cannot change the signed target.
	req.URL.Path = "/v1/data/object"
	if _, err := a.VerifyRequest(req, "data-a", "read", scope.Object); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*http.Request){
		func(r *http.Request) { r.Header.Set(HeaderRequestID, "different") },
		func(r *http.Request) { r.Header.Set(HeaderObjectHash, strings.Repeat("b", 32)) },
		func(r *http.Request) { r.Header.Set(HeaderTargetNode, "data-b") },
		func(r *http.Request) { r.Method = http.MethodPut },
		func(r *http.Request) { r.Header.Set(HeaderAccessKey, "other-key") },
	} {
		copy := req.Clone(context.Background())
		change(copy)
		if _, err := a.VerifyRequest(copy, "data-a", "read", scope.Object); err == nil {
			t.Fatal("tampered request accepted")
		}
	}
	if _, _, err := a.VerifyCredentials(credentials.AccessKeyID, credentials.SecurityToken, "data-b"); err == nil {
		t.Fatal("cross-node token accepted")
	}
	if _, err := a.VerifyRequest(req, "data-a", "write", scope.Object); err == nil {
		t.Fatal("cross-operation request accepted")
	}
	other := scope.Object
	other.ID = "other"
	if _, err := a.VerifyRequest(req, "data-a", "read", other); err == nil {
		t.Fatal("cross-object request accepted")
	}
}

func TestMacTextFieldsMatchesByteFields(t *testing.T) {
	fields := []string{"", "ascii", "含有 UTF-8", "末尾"}
	bytesFields := make([][]byte, len(fields))
	for i, field := range fields {
		bytesFields[i] = []byte(field)
	}
	got := macTextFields("secret", "label", fields...)
	want := macFields("secret", "label", bytesFields...)
	if string(got) != string(want) {
		t.Fatalf("text MAC encoding changed: got %x want %x", got, want)
	}
}

func TestCredentialsExpirationEpochAndTokenForgery(t *testing.T) {
	a, keys := testAuthority(t)
	grant := testGrant()
	grant.Expires = time.Now().Add(10 * time.Millisecond)
	credentials, err := a.Issue("alice", grant)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(15 * time.Millisecond)
	if _, _, err := a.VerifyCredentials(credentials.AccessKeyID, credentials.SecurityToken, "data-a"); err == nil {
		t.Fatal("expired token accepted")
	}
	grant = testGrant()
	credentials, err = a.Issue("alice", grant)
	if err != nil {
		t.Fatal(err)
	}
	for _, cfg := range []AuthorityConfig{
		{ClusterID: "other", Incarnation: "recovery-1", Nodes: map[string]NodeKeys{"data-a": keys}},
		{ClusterID: "cluster", Incarnation: "recovery-2", Nodes: map[string]NodeKeys{"data-a": keys}},
		{ClusterID: "cluster", Incarnation: "recovery-1", AuthEpoch: 2, Nodes: map[string]NodeKeys{"data-a": keys}},
	} {
		other, err := NewAuthority(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := other.VerifyCredentials(credentials.AccessKeyID, credentials.SecurityToken, "data-a"); err == nil {
			t.Fatal("old authority token accepted")
		}
	}
	parts := strings.Split(credentials.SecurityToken, ".")
	credentials.SecurityToken = parts[0] + "." + strings.Repeat("a", 43)
	if _, _, err := a.VerifyCredentials(credentials.AccessKeyID, credentials.SecurityToken, "data-a"); err == nil {
		t.Fatal("forged token accepted")
	}
}

func TestGrantLimitsAndReceiptPurpose(t *testing.T) {
	a, keys := testAuthority(t)
	for _, change := range []func(*Grant){
		func(g *Grant) { g.Expires = time.Now().Add(time.Hour) },
		func(g *Grant) { g.Objects = nil },
		func(g *Grant) { g.Objects = append(g.Objects, g.Objects[0]) },
		func(g *Grant) { g.Objects[0].Size = -1 },
		func(g *Grant) { g.Objects[0].Hash = "xxhash" },
	} {
		grant := testGrant()
		change(&grant)
		if _, err := a.Issue("alice", grant); err == nil {
			t.Fatal("invalid grant accepted")
		}
	}
	body := []byte(`{"object":"x","durable":true}`)
	signature := SignReceipt(keys.ReceiptKey, body)
	if err := VerifyReceipt(keys.ReceiptKey, body, signature); err != nil {
		t.Fatal(err)
	}
	if err := VerifyReceipt(keys.TokenKey, body, signature); err == nil {
		t.Fatal("cross-purpose receipt accepted")
	}
	if err := VerifyReceipt(keys.ReceiptKey, append(body, 'x'), signature); err == nil {
		t.Fatal("modified receipt accepted")
	}
}

func TestGrantDuplicateLargeObjectListRejected(t *testing.T) {
	a, _ := testAuthority(t)
	grant := testGrant()
	grant.Objects = make([]ObjectScope, 9)
	for i := range grant.Objects {
		grant.Objects[i] = ObjectScope{ID: "object-" + strconv.Itoa(i), Size: 4, Hash: strings.Repeat("a", 32)}
	}
	grant.Objects[8].ID = grant.Objects[0].ID
	if _, err := a.Issue("alice", grant); err == nil {
		t.Fatal("large duplicate object list accepted")
	}
}

func TestSTSCredentialsAuthenticateRealRPC(t *testing.T) {
	a, _ := testAuthority(t)
	grant := testGrant()
	credentials, err := a.Issue("alice", grant)
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewRPCServer(RPCServerConfig{ClusterID: "cluster", NodeID: "data-a", Authenticate: func(id, token string) (Identity, error) {
		claims, secret, err := a.VerifyCredentials(id, token, "data-a")
		return Identity{Principal: claims.Principal, SecretAccessKey: secret, Expires: claims.Grant.Expires}, err
	}, Handler: func(_ context.Context, p Principal, _ string, _ json.RawMessage) (any, error) { return p.ID, nil }})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	defer httpServer.Close()
	defer server.Close(context.Background())
	client, err := DialRPC(context.Background(), httpServer.URL, RPCClientConfig{ClusterID: "cluster", NodeID: "data-a", AccessKeyID: credentials.AccessKeyID, SecretAccessKey: credentials.SecretAccessKey, SecurityToken: credentials.SecurityToken})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var principal string
	if err := client.Call(context.Background(), "identity", nil, &principal); err != nil || principal != "alice" {
		t.Fatalf("temporary credential RPC: %q %v", principal, err)
	}
}
