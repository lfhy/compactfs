package server

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
)

func testMetaApprovalBinding(action string) metaApprovalBinding {
	binding := metaApprovalBinding{Action: action, PlanDigest: strings.Repeat("a", 64)}
	if action == metaApprovalActionCertificate {
		binding.EvidenceDigest = strings.Repeat("b", 64)
	}
	return binding
}

func TestMetaAuthorityApprovalRequiresTwoDistinctPrincipals(t *testing.T) {
	store := newMetaAuthorityApprovalStore()
	binding := testMetaApprovalBinding(metaApprovalActionPlan)
	token, complete, err := store.approve("admin-a", binding)
	if err != nil || complete || token != "" {
		t.Fatalf("first approval = %q/%v/%v, want pending", token, complete, err)
	}
	if _, _, err := store.approve("admin-a", binding); err == nil || !strings.Contains(err.Error(), "different second") {
		t.Fatalf("same principal err=%v, want distinct-principal refusal", err)
	}
	token, complete, err = store.approve("admin-b", binding)
	if err != nil || !complete || token == "" {
		t.Fatalf("second approval = %q/%v/%v, want token", token, complete, err)
	}
	if err := store.consume(token, testMetaApprovalBinding(metaApprovalActionRemove)); err == nil {
		t.Fatal("mismatched consume succeeded")
	}
	if err := store.consume(token, binding); err != nil {
		t.Fatalf("exact consume: %v", err)
	}
	if err := store.consume(token, binding); err == nil || !strings.Contains(err.Error(), "unknown or already used") {
		t.Fatalf("reused token err=%v, want already-used refusal", err)
	}
}

func TestMetaAuthorityApprovalTokenIsProcessLocal(t *testing.T) {
	oldStore := newMetaAuthorityApprovalStore()
	binding := testMetaApprovalBinding(metaApprovalActionPlan)
	if _, _, err := oldStore.approve("admin-a", binding); err != nil {
		t.Fatal(err)
	}
	token, complete, err := oldStore.approve("admin-b", binding)
	if err != nil || !complete || token == "" {
		t.Fatalf("complete approval = %q/%v/%v", token, complete, err)
	}
	// A leader change or restart constructs a new process-local store. The old
	// token must never be accepted by that new store, even though its bytes are
	// still well-formed.
	replacementStore := newMetaAuthorityApprovalStore()
	if err := replacementStore.consume(token, binding); err == nil || !strings.Contains(err.Error(), "unknown or already used") {
		t.Fatalf("replacement store consume err=%v, want unknown-token refusal", err)
	}
}

func TestMetaAuthorityApprovalHandlerRequiresAdminAndTwoPrincipals(t *testing.T) {
	store := newMetaAuthorityApprovalStore()
	handler := newMetaAuthorityMembershipHandler(nil, store, true)
	request, err := json.Marshal(metaAuthorityApprovalRequest{
		Action: metaApprovalActionPlan, PlanDigest: strings.Repeat("c", 64),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handler(context.Background(), cluster.Principal{ID: "client", Roles: []string{"client"}}, "authority.membership.approve", request); err == nil || !strings.Contains(err.Error(), "admin") {
		t.Fatalf("non-admin err=%v, want admin denial", err)
	}
	result, err := handler(context.Background(), cluster.Principal{ID: "admin-a", Roles: []string{"admin"}}, "authority.membership.approve", request)
	if err != nil {
		t.Fatal(err)
	}
	if first := result.(metaAuthorityApprovalResult); !first.Pending || first.Token != "" {
		t.Fatalf("first result = %+v, want pending", first)
	}
	if _, err := handler(context.Background(), cluster.Principal{ID: "admin-a", Roles: []string{"admin"}}, "authority.membership.approve", request); err == nil {
		t.Fatal("same principal received a token")
	}
	result, err = handler(context.Background(), cluster.Principal{ID: "admin-b", Roles: []string{"admin"}}, "authority.membership.approve", request)
	if err != nil {
		t.Fatal(err)
	}
	if second := result.(metaAuthorityApprovalResult); second.Pending || second.Token == "" {
		t.Fatalf("second result = %+v, want token", second)
	}
}

func TestMetaAuthorityMembershipHandlerRefusesMutationWithoutApprovalToken(t *testing.T) {
	handler := newMetaAuthorityMembershipHandler(nil, newMetaAuthorityApprovalStore(), true)
	add, err := json.Marshal(metaAuthorityMembershipRequest{ID: "meta-4", Address: "127.0.0.1:9444"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handler(context.Background(), cluster.Principal{ID: "admin", Roles: []string{"admin"}}, "authority.membership.add", add); err == nil || !strings.Contains(err.Error(), "approval_token is required") {
		t.Fatalf("add without token err=%v, want refusal before authority access", err)
	}
	remove, err := json.Marshal(metaAuthorityMembershipRequest{ID: "meta-4"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handler(context.Background(), cluster.Principal{ID: "admin", Roles: []string{"admin"}}, "authority.membership.remove", remove); err == nil || !strings.Contains(err.Error(), "approval_token is required") {
		t.Fatalf("remove without token err=%v, want refusal before authority access", err)
	}
}

func TestMetaAuthorityApprovalBindingValidation(t *testing.T) {
	valid := strings.Repeat("a", 64)
	cases := []struct {
		name                           string
		action, plan, target, evidence string
		wantError                      bool
	}{
		{"plan", metaApprovalActionPlan, valid, "", "", false},
		{"plan-uppercase", metaApprovalActionPlan, strings.ToUpper(valid), "", "", true},
		{"certificate-needs-evidence", metaApprovalActionCertificate, valid, "", "", true},
		{"certificate", metaApprovalActionCertificate, valid, "", strings.Repeat("b", 64), false},
		{"add", metaApprovalActionAdd, "", "meta-4@127.0.0.1:9444", "", false},
		{"add-bad-shape", metaApprovalActionAdd, "", "meta-4", "", true},
		{"remove", metaApprovalActionRemove, "", "meta-4", "", false},
		{"remove-address", metaApprovalActionRemove, "", "meta-4@127.0.0.1:9444", "", true},
		{"transfer", metaApprovalActionTransfer, "", "meta-4", "", false},
		{"transfer-address", metaApprovalActionTransfer, "", "meta-4@127.0.0.1:9444", "", true},
		{"unknown", "rotate", valid, "", "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := normalizeMetaApprovalBinding(tc.action, tc.plan, tc.target, tc.evidence)
			if (err != nil) != tc.wantError {
				t.Fatalf("err=%v, wantError=%v", err, tc.wantError)
			}
		})
	}
}

func TestMetaMembershipApprovalRequiredParsing(t *testing.T) {
	for value, want := range map[string]bool{"": false, "off": false, "OFF": false, "required": true, " Required ": true} {
		got, err := metaMembershipApprovalRequired(value)
		if err != nil || got != want {
			t.Fatalf("%q = %v/%v, want %v", value, got, err, want)
		}
	}
	if _, err := metaMembershipApprovalRequired("sometimes"); err == nil {
		t.Fatal("invalid approval mode accepted")
	}
}
