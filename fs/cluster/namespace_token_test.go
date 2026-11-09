package cluster

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
)

func TestNamespaceTokenVersionAndDowngradeRejection(t *testing.T) {
	a, keys := testAuthority(t)
	for _, namespace := range []string{"", "opaque-a"} {
		g := testGrant()
		g.NamespaceID = namespace
		credentials, err := a.Issue("alice", g)
		if err != nil {
			t.Fatal(err)
		}
		claims, _, err := a.VerifyCredentials(credentials.AccessKeyID, credentials.SecurityToken, g.TargetNodeID)
		wantVersion := ProtocolVersion
		if namespace != "" {
			wantVersion = NamespaceTokenVersion
		}
		if err != nil || claims.Version != wantVersion || claims.Grant.NamespaceID != namespace {
			t.Fatalf("namespace token %q: %+v %v", namespace, claims, err)
		}
		// Old nodes check version==1 even though unknown JSON fields are ignored.
		if namespace != "" && claims.Version == ProtocolVersion {
			t.Fatal("old verifier would accept a scoped token")
		}
		for _, forgedVersion := range []int{3, 3 - wantVersion} {
			claims.Version = forgedVersion
			body, err := json.Marshal(claims)
			if err != nil {
				t.Fatal(err)
			}
			token := base64.RawURLEncoding.EncodeToString(body) + "." + base64.RawURLEncoding.EncodeToString(macFields(keys.TokenKey, "cpfs-token-v1", body))
			if _, _, err := a.VerifyCredentials(credentials.AccessKeyID, token, g.TargetNodeID); err == nil {
				t.Fatal("signed scope/version mismatch accepted")
			}
		}
		parts := strings.Split(credentials.SecurityToken, ".")
		body, _ := base64.RawURLEncoding.DecodeString(parts[0])
		body = []byte(strings.Replace(string(body), "opaque-a", "opaque-b", 1))
		if namespace != "" {
			parts[0] = base64.RawURLEncoding.EncodeToString(body)
			if _, _, err := a.VerifyCredentials(credentials.AccessKeyID, strings.Join(parts, "."), g.TargetNodeID); err == nil {
				t.Fatal("namespace changed without its signing key")
			}
		}
	}
}
