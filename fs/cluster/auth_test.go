package cluster

import (
	"bytes"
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

func TestStaticIdentityRequestBindsWriteScope(t *testing.T) {
	secret := strings.Repeat("s", 32)
	identities := map[string]Identity{"writer": {Principal: "alice", SecretAccessKey: secret, Roles: []string{"client"}}}
	req, err := http.NewRequest(http.MethodPost, "http://node/v1/files/write", strings.NewReader("data"))
	if err != nil {
		t.Fatal(err)
	}
	scope := IdentityWriteScope{TargetNodeID: "meta", Operation: "file.write.fast", Session: "session", Handle: "handle", Offset: 7, Object: ObjectScope{ID: "handle", Size: 4, Hash: "0123456789abcdef0123456789abcdef"}, RequestID: "request"}
	if err := SignIdentityRequest(req, "writer", secret, scope); err != nil {
		t.Fatal(err)
	}
	identity, got, err := VerifyIdentityRequest(req, "meta", "file.write.fast", identities)
	if err != nil || identity.Principal != "alice" || got != scope {
		t.Fatalf("static identity verify: identity=%+v scope=%+v err=%v", identity, got, err)
	}
	for _, mutate := range []func(*http.Request){
		func(r *http.Request) { r.Header.Set(HeaderOffset, "8") },
		func(r *http.Request) { r.Header.Set(HeaderSession, "other") },
		func(r *http.Request) { r.Header.Set(HeaderObjectHash, strings.Repeat("a", 32)) },
	} {
		copyReq := req.Clone(req.Context())
		mutate(copyReq)
		if _, _, err := VerifyIdentityRequest(copyReq, "meta", "file.write.fast", identities); err == nil {
			t.Fatal("tampered static identity scope was accepted")
		}
	}
}

func TestVerifiedCredentialsReuseStillRequiresRequestScopeMAC(t *testing.T) {
	a, _ := testAuthority(t)
	grant := testGrant()
	credentials, err := a.Issue("alice", grant)
	if err != nil {
		t.Fatal(err)
	}
	scope := RequestScope{TargetNodeID: "data-a", Operation: "read", Object: grant.Objects[0], RequestID: "cached-1"}
	req, err := http.NewRequest(http.MethodGet, "http://gateway/nodes/data-a/v1/data/object", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := SignRequest(req, credentials, scope); err != nil {
		t.Fatal(err)
	}
	if _, err := a.VerifyCredentialsForRequest(req, "data-a"); err != nil {
		t.Fatal(err)
	}
	if verified, err := a.VerifyRequest(req, "data-a", "read", scope.Object); err != nil || verified.Claims.Principal != "alice" {
		t.Fatalf("cached verification: %#v %v", verified, err)
	}
	changed := req.Clone(context.Background())
	changed.Header.Set(HeaderRequestID, "cached-2")
	if _, err := a.VerifyRequest(changed, "data-a", "read", scope.Object); err == nil {
		t.Fatal("changed request unexpectedly reused cached credentials")
	}
	changed = req.Clone(context.Background())
	changed.Header.Set(HeaderObjectHash, strings.Repeat("b", 32))
	if _, err := a.VerifyRequest(changed, "data-a", "read", scope.Object); err == nil {
		t.Fatal("changed object unexpectedly reused cached credentials")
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

func TestRequestMACTextMatchesHeaderPath(t *testing.T) {
	req, err := http.NewRequest(http.MethodPut, "http://gateway/data/object", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(HeaderAccessKey, "access-key")
	req.Header.Set(HeaderSecurityToken, "security-token")
	scope := RequestScope{TargetNodeID: "data-a", Operation: "write", Object: ObjectScope{ID: "object-123", Size: 4096, Hash: strings.Repeat("a", 32)}, RequestID: "request-123"}
	want := requestMAC("01234567890123456789012345678901", req, scope)
	got := requestMACText("01234567890123456789012345678901", req.Method, req.Header.Get(HeaderAccessKey), req.Header.Get(HeaderSecurityToken), scope, "4096")
	if !bytes.Equal(got, want) {
		t.Fatalf("direct request MAC fields changed the authenticated bytes: got %x want %x", got, want)
	}
}

func TestFrameMACMatchesByteFields(t *testing.T) {
	largePayload := make([]byte, 64<<10+1)
	for i := range largePayload {
		largePayload[i] = byte(i)
	}
	frames := []rpcFrame{
		{Version: ProtocolVersion, Type: "request", ClusterID: "cluster", NodeID: "meta-1", ConnID: "conn", AccessKeyID: "ak", SecurityToken: "token", Sequence: 7, RequestID: "request", Method: "catalog.list", Deadline: 1234, Payload: []byte(`{"name":"value"}`)},
		{Version: -2, Type: "响应", ClusterID: "", NodeID: "节点", ConnID: "", AccessKeyID: "", SecurityToken: "令牌", Sequence: 0, RequestID: "", Method: "", Deadline: -9, Payload: []byte(`null`), Error: &RPCError{Code: "denied", Message: "拒绝"}},
		{Version: ProtocolVersion, Type: "request", Payload: largePayload},
	}
	for _, direction := range []string{"client", "server"} {
		for _, frame := range frames {
			code, message := "", ""
			if frame.Error != nil {
				code, message = frame.Error.Code, frame.Error.Message
			}
			want := macFields("secret", "cpfs-rpc-v1-"+direction,
				[]byte(strconv.Itoa(frame.Version)), []byte(frame.Type), []byte(frame.ClusterID), []byte(frame.NodeID), []byte(frame.ConnID),
				[]byte(frame.AccessKeyID), []byte(frame.SecurityToken), []byte(strconv.FormatUint(frame.Sequence, 10)),
				[]byte(frame.RequestID), []byte(frame.Method), []byte(strconv.FormatInt(frame.Deadline, 10)), frame.Payload, []byte(code), []byte(message))
			got := frameMAC("secret", direction, frame)
			if string(got) != string(want) {
				t.Fatalf("frame MAC encoding changed for %q/%+v: got %x want %x", direction, frame, got, want)
			}
		}
	}
}

func BenchmarkFrameMAC(b *testing.B) {
	frame := rpcFrame{Version: ProtocolVersion, Type: "request", ClusterID: "cluster", NodeID: "meta-1", ConnID: "connection", AccessKeyID: "access-key", SecurityToken: "security-token", Sequence: 12345, RequestID: "request-id", Method: "namespace.create", Deadline: time.Now().Add(time.Minute).UnixNano(), Payload: []byte(`{"name":"namespace"}`), Error: &RPCError{Code: "", Message: ""}}
	secret := "01234567890123456789012345678901"
	b.Run("legacy", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = legacyFrameMAC(secret, "server", frame)
		}
	})
	b.Run("assembled", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = frameMAC(secret, "server", frame)
		}
	})
}

func BenchmarkRequestMACFields(b *testing.B) {
	req, err := http.NewRequest(http.MethodPut, "http://gateway/data/object", nil)
	if err != nil {
		b.Fatal(err)
	}
	req.Header.Set(HeaderAccessKey, "access-key")
	req.Header.Set(HeaderSecurityToken, "security-token")
	scope := RequestScope{TargetNodeID: "data-a", Operation: "write", Object: ObjectScope{ID: "object-123", Size: 4096, Hash: strings.Repeat("a", 32)}, RequestID: "request-123"}
	const secret = "01234567890123456789012345678901"
	b.Run("header-lookups", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = requestMAC(secret, req, scope)
		}
	})
	b.Run("direct-fields", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = requestMACText(secret, req.Method, "access-key", "security-token", scope, "4096")
		}
	})
}

func legacyFrameMAC(secret, direction string, f rpcFrame) []byte {
	code, message := "", ""
	if f.Error != nil {
		code, message = f.Error.Code, f.Error.Message
	}
	return macFields(secret, "cpfs-rpc-v1-"+direction,
		[]byte(strconv.Itoa(f.Version)), []byte(f.Type), []byte(f.ClusterID), []byte(f.NodeID), []byte(f.ConnID),
		[]byte(f.AccessKeyID), []byte(f.SecurityToken), []byte(strconv.FormatUint(f.Sequence, 10)),
		[]byte(f.RequestID), []byte(f.Method), []byte(strconv.FormatInt(f.Deadline, 10)), f.Payload, []byte(code), []byte(message))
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
