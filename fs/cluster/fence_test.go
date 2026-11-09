package cluster

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestPersistentGateRevokesOldCredentialsAndRejectsRollback(t *testing.T) {
	a, keys := testAuthority(t)
	cfg := Config{Version: ProtocolVersion, Role: "data", ClusterID: "cluster", NodeID: "data-a", Incarnation: "recovery-1", AuthEpoch: 1, OwnKeys: &keys}
	path := filepath.Join(t.TempDir(), "authority-gate.json")
	g, err := OpenPersistentGate(path, cfg)
	if err != nil {
		t.Fatal(err)
	}
	old, err := a.Issue("writer", Grant{TargetNodeID: "data-a", Operation: "read", PlanID: "plan", Objects: []ObjectScope{{ID: "object", Hash: "0123456789abcdef0123456789abcdef", Size: 4}}, Expires: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := g.Authority().VerifyCredentials(old.AccessKeyID, old.SecurityToken, "data-a"); err != nil {
		t.Fatal(err)
	}
	next := g.State()
	next.Epoch, next.Incarnation = 2, "recovery-2"
	h := httptest.NewServer(g)
	defer h.Close()
	if err := InstallAuthorityGate(context.Background(), h.Client(), h.URL, keys, next); err != nil {
		t.Fatal(err)
	}
	if _, _, err := g.Authority().VerifyCredentials(old.AccessKeyID, old.SecurityToken, "data-a"); err == nil {
		t.Fatal("old credentials survived promotion")
	}
	reopened, err := OpenPersistentGate(path, cfg)
	if err != nil || reopened.State() != next {
		t.Fatalf("durable gate: %v %v", reopened, err)
	}
	rollback := next
	rollback.Epoch--
	if err := reopened.Update(rollback); err == nil {
		t.Fatal("gate rolled back")
	}
	rollback = next
	rollback.Incarnation = "other-incarnation"
	if err := reopened.Update(rollback); err == nil {
		t.Fatal("same-epoch incarnation changed")
	}
	if reopened.State() != next {
		t.Fatal("rejected update changed state")
	}
	newCredentials, err := reopened.Authority().Issue("writer", Grant{TargetNodeID: "data-a", Operation: "read", PlanID: "new-plan", Objects: []ObjectScope{{ID: "object", Hash: "0123456789abcdef0123456789abcdef", Size: 4}}, Expires: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := reopened.Authority().VerifyCredentials(newCredentials.AccessKeyID, newCredentials.SecurityToken, "data-a"); err != nil {
		t.Fatal(err)
	}
}

func TestGateInstallationRequiresSignedExactAcknowledgement(t *testing.T) {
	_, keys := testAuthority(t)
	next := AuthorityGateState{Version: ProtocolVersion, ClusterID: "cluster", NodeID: "data-a", Epoch: 2, Incarnation: "recovery-2"}
	for _, wrong := range []bool{false, true} {
		t.Run(map[bool]string{false: "unsigned", true: "different-gate"}[wrong], func(t *testing.T) {
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				v := next
				if wrong {
					v.Epoch++
				}
				b, _ := json.Marshal(v)
				if wrong {
					w.Header().Set(HeaderGateSignature, GateSignature(keys.TokenKey, b))
				}
				_, _ = w.Write(b)
			}))
			defer h.Close()
			if err := InstallAuthorityGate(context.Background(), h.Client(), h.URL, keys, next); err == nil {
				t.Fatal("unproved Data gate accepted")
			}
		})
	}
}
