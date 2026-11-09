package cluster

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestCredentialRevocationPersistsAndBindsSignedOrigin(t *testing.T) {
	keys := NodeKeys{TokenKey: "token-key-012345678901234567890123", SecretKey: "secret-key-01234567890123456789012", ReceiptKey: "receipt-key-0123456789012345678901"}
	cfg := Config{Role: "data", ClusterID: "cluster", NodeID: "data", Incarnation: "incarnation", AuthEpoch: 1, OwnKeys: &keys}
	dir := t.TempDir()
	gate, err := OpenPersistentGate(filepath.Join(dir, "gate"), cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "revisions.db")
	rev, err := OpenRevocationGate(path, gate)
	if err != nil {
		t.Fatal(err)
	}
	authority := gate.Authority()
	grant := Grant{TargetNodeID: "data", Operation: "read", PlanID: "plan", Objects: []ObjectScope{{ID: "object", Size: 1, Hash: "00000000000000000000000000000000"}}, Expires: time.Now().Add(time.Minute), OriginAccessKeyID: "user-ak", CredentialRevision: 1}
	credential, err := authority.Issue("user", grant)
	if err != nil {
		t.Fatal(err)
	}
	claims, _, err := authority.VerifyCredentials(credential.AccessKeyID, credential.SecurityToken, "data")
	if err != nil {
		t.Fatal(err)
	}
	if claims.Version != CredentialTokenVersion {
		t.Fatal("credential origin did not require version 3")
	}
	if err = rev.Check(claims.Grant); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(rev)
	defer server.Close()
	entries := []CredentialRevocation{{Sequence: 1, AK: "user-ak", Revision: 2, Disabled: true}}
	if err = InstallRevocations(context.Background(), server.Client(), server.URL, keys, gate.State(), entries); err != nil {
		t.Fatal(err)
	}
	if rev.Check(claims.Grant) == nil {
		t.Fatal("previously issued token survived revocation")
	}
	reopened, err := OpenRevocationGate(path, gate)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.Check(claims.Grant) == nil {
		t.Fatal("revocation was lost after restart")
	}
	if err = rev.Update(RevocationUpdate{Authority: gate.State(), Since: 0, Entries: entries}); err == nil {
		t.Fatal("stale cursor accepted")
	}
	if err = rev.Update(RevocationUpdate{Authority: gate.State(), Since: 1, Entries: []CredentialRevocation{{Sequence: 2, AK: "user-ak", Revision: 1}}}); err == nil {
		t.Fatal("revision rollback accepted")
	}
	grant.OriginAccessKeyID = ""
	if _, err = authority.Issue("user", grant); err == nil {
		t.Fatal("unbound revision accepted")
	}
	grant.CredentialRevision = 0
	credential, err = authority.Issue("meta", grant)
	if err != nil {
		t.Fatal(err)
	}
	claims, _, err = authority.VerifyCredentials(credential.AccessKeyID, credential.SecurityToken, "data")
	if err != nil || claims.Version != ProtocolVersion {
		t.Fatalf("legacy service grant: %+v %v", claims, err)
	}
}
