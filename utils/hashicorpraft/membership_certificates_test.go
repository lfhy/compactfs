//go:build linux

package hashicorpraft

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func certificateSetTestPlan(t *testing.T) (bootstrap []Member, v1, v2 MembershipPlan, oldPins, newPins map[string]string) {
	t.Helper()
	bootstrap = []Member{
		{ID: "node-1", Address: "127.0.0.1:23001"},
		{ID: "node-2", Address: "127.0.0.1:23002"},
		{ID: "node-3", Address: "127.0.0.1:23003"},
	}
	oldPins = map[string]string{
		"node-1": strings.Repeat("11", 32),
		"node-2": strings.Repeat("22", 32),
		"node-3": strings.Repeat("33", 32),
	}
	newPins = map[string]string{
		"node-1": strings.Repeat("44", 32),
		"node-2": strings.Repeat("55", 32),
		"node-3": strings.Repeat("66", 32),
	}
	var err error
	v1, err = BuildMembershipPlan("set-test-cluster", "set-test-group", 1, nil, bootstrap, bootstrap, oldPins)
	if err != nil {
		t.Fatal(err)
	}
	sets := map[string][]string{
		"node-1": {oldPins["node-1"], newPins["node-1"]},
		"node-2": {oldPins["node-2"], newPins["node-2"]},
		"node-3": {oldPins["node-3"], newPins["node-3"]},
	}
	v2, err = BuildMembershipPlanWithCertificateSets("set-test-cluster", "set-test-group", 2, &v1,
		bootstrap, certRotationMembershipMembers(bootstrap), sets)
	if err != nil {
		t.Fatal(err)
	}
	return bootstrap, v1, v2, oldPins, newPins
}

func TestMembershipPlanV2CertificateSetCompatibility(t *testing.T) {
	bootstrap, v1, v2, oldPins, newPins := certificateSetTestPlan(t)
	dir := t.TempDir()
	if err := PublishMembershipPlan(dir, v1); err != nil {
		t.Fatal(err)
	}
	loadedV1, err := LoadMembershipPlan(dir)
	if err != nil || loadedV1 == nil {
		t.Fatalf("load v1: %v", err)
	}
	if loadedV1.Version != membershipPlanVersionV1 || loadedV1.Digest != v1.Digest ||
		loadedV1.PeerCertificates["node-1"] != oldPins["node-1"] || loadedV1.PeerCertificateSets != nil {
		t.Fatalf("loaded v1 = %+v", loadedV1)
	}
	if err := validateMembershipPlanSuccessor(v1, v2); err != nil {
		t.Fatalf("v1->v2 successor: %v", err)
	}
	if err := PublishMembershipPlan(dir, v2); err != nil {
		t.Fatalf("publish v2: %v", err)
	}
	loadedV2, err := LoadMembershipPlan(dir)
	if err != nil || loadedV2 == nil {
		t.Fatalf("load v2: %v", err)
	}
	if loadedV2.Version != membershipPlanVersionV2 || loadedV2.Digest != v2.Digest || len(loadedV2.PeerCertificates) != 0 {
		t.Fatalf("loaded v2 = %+v", loadedV2)
	}
	if got := loadedV2.PeerCertificateSet("node-1"); len(got) != 2 || !containsFingerprint(got, oldPins["node-1"]) || !containsFingerprint(got, newPins["node-1"]) {
		t.Fatalf("node-1 set after reload = %v", got)
	}

	finalSets := map[string][]string{
		"node-1": {newPins["node-1"]},
		"node-2": {newPins["node-2"]},
		"node-3": {newPins["node-3"]},
	}
	final, err := BuildMembershipPlanWithCertificateSets("set-test-cluster", "set-test-group", 3, &v2,
		bootstrap, certRotationMembershipMembers(bootstrap), finalSets)
	if err != nil {
		t.Fatalf("build final set: %v", err)
	}
	if err := validateMembershipPlanSuccessor(v2, final); err != nil {
		t.Fatalf("v2->final successor: %v", err)
	}
	if err := PublishMembershipPlan(dir, final); err != nil {
		t.Fatalf("publish final: %v", err)
	}

	// A plan that drops both the running and replacement fingerprints must not
	// silently shorten the rotation window.
	replacementSets := map[string][]string{
		"node-1": {strings.Repeat("77", 32)},
		"node-2": {strings.Repeat("88", 32)},
		"node-3": {strings.Repeat("99", 32)},
	}
	bad, err := BuildMembershipPlanWithCertificateSets("set-test-cluster", "set-test-group", 4, &final,
		bootstrap, certRotationMembershipMembers(bootstrap), replacementSets)
	if !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("non-overlapping successor err=%v plan=%+v", err, bad)
	}

	// Changing only a v2 set must invalidate the canonical digest.
	tampered := v2
	tampered.PeerCertificateSets = make(map[string][]string, len(v2.PeerCertificateSets))
	for id, set := range v2.PeerCertificateSets {
		tampered.PeerCertificateSets[id] = append([]string(nil), set...)
	}
	tampered.PeerCertificateSets["node-1"] = []string{newPins["node-1"]}
	if err := tampered.validate(); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("tampered v2 set err=%v", err)
	}
}

func TestMembershipPlanV2RejectsMalformedCertificateSets(t *testing.T) {
	_, _, valid, _, _ := certificateSetTestPlan(t)
	clone := func() MembershipPlan {
		plan := valid.clone()
		plan.Digest, _ = plan.canonicalDigest()
		return plan
	}
	cases := []struct {
		name string
		edit func(*MembershipPlan)
	}{
		{"missing member", func(p *MembershipPlan) { delete(p.PeerCertificateSets, "node-2") }},
		{"empty set", func(p *MembershipPlan) { p.PeerCertificateSets["node-2"] = nil }},
		{"duplicate fingerprint in set", func(p *MembershipPlan) {
			p.PeerCertificateSets["node-2"] = []string{p.PeerCertificateSets["node-2"][0], p.PeerCertificateSets["node-2"][0]}
		}},
		{"invalid fingerprint", func(p *MembershipPlan) { p.PeerCertificateSets["node-2"] = []string{"not-hex"} }},
		{"unsorted set", func(p *MembershipPlan) {
			set := append([]string(nil), p.PeerCertificateSets["node-2"]...)
			if set[0] < set[1] {
				set[0], set[1] = set[1], set[0]
			}
			p.PeerCertificateSets["node-2"] = set
		}},
		{"duplicate across members", func(p *MembershipPlan) {
			p.PeerCertificateSets["node-2"] = []string{p.PeerCertificateSets["node-1"][0]}
		}},
		{"legacy pins in v2", func(p *MembershipPlan) {
			p.PeerCertificates = map[string]string{"node-1": p.PeerCertificateSets["node-1"][0]}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := clone()
			tc.edit(&plan)
			plan.Digest, _ = plan.canonicalDigest()
			if err := plan.validate(); !errors.Is(err, ErrMembershipPlan) {
				t.Fatalf("validate err=%v", err)
			}
		})
	}

	// Version 1 must not accept the v2 field even if the digest is coherent.
	legacy := valid.clone()
	legacy.Version = membershipPlanVersionV1
	legacy.Digest, _ = legacy.canonicalDigest()
	if err := legacy.validate(); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("v1 with sets err=%v", err)
	}
}

func TestMembershipPlanV2FileRejectsUnknownAndNonCanonicalJSON(t *testing.T) {
	_, _, plan, _, _ := certificateSetTestPlan(t)
	raw, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	unknown := append([]byte(nil), raw[:len(raw)-1]...)
	unknown = append(unknown, []byte(`,"unexpected":true}`)...)
	if _, err := LoadMembershipPlanFile(write("unknown.json", unknown)); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("unknown field err=%v", err)
	}

	nonCanonical := bytes.Replace(raw, []byte(`{`), []byte(`{ `), 1)
	if _, err := LoadMembershipPlanFile(write("space.json", nonCanonical)); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("non-canonical err=%v", err)
	}

	// A v1 file that smuggles in the v2 field is rejected by version semantics.
	smuggled := plan.clone()
	smuggled.Version = membershipPlanVersionV1
	smuggled.Digest, _ = smuggled.canonicalDigest()
	smuggledRaw, err := json.Marshal(smuggled)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LoadMembershipPlanFile(write("v1-sets.json", smuggledRaw)); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("v1 with sets file err=%v", err)
	}

	if _, err := LoadMembershipPlanFile(write("valid.json", raw)); err != nil {
		t.Fatalf("canonical v2 load: %v", err)
	}
}

func TestSecureTransportCertificateSets(t *testing.T) {
	ca := newTestAuthority(t)
	cert1old, fp1old := ca.issue(t, "node-1-old")
	cert1new, fp1new := ca.issue(t, "node-1-new")
	_, fp2 := ca.issue(t, "node-2")
	members := []Member{{ID: "node-1", Address: "127.0.0.1:1"}, {ID: "node-2", Address: "127.0.0.1:2"}}
	sets := map[string][]string{"node-1": {fp1old, fp1new}, "node-2": {fp2}}
	cfg := SecureTransport{Certificate: cert1old, RootCAs: ca.pool, ServerName: "127.0.0.1",
		PeerCertificateSets: sets, HandshakeTimeout: defaultHandshakeTimeout}
	if err := cfg.validate("node-1", members); err != nil {
		t.Fatalf("valid dual-pin transport: %v", err)
	}
	cfg.Certificate = cert1new
	if err := cfg.validate("node-1", members); err != nil {
		t.Fatalf("rotated local certificate: %v", err)
	}

	shared := map[string][]string{"node-1": {fp1old, fp1new}, "node-2": {fp2, fp1old}}
	bad := cfg
	bad.PeerCertificateSets = shared
	if err := bad.validate("node-1", members); !errors.Is(err, ErrTransportIdentity) {
		t.Fatalf("shared fingerprint err=%v", err)
	}
	both := cfg
	both.PeerCertificates = map[string]string{"node-1": fp1new}
	if err := both.validate("node-1", members); !errors.Is(err, ErrTransportIdentity) {
		t.Fatalf("both pin forms err=%v", err)
	}
	empty := cfg
	empty.PeerCertificateSets = map[string][]string{"node-1": {fp1new}, "node-2": {}}
	if err := empty.validate("node-1", members); !errors.Is(err, ErrTransportIdentity) {
		t.Fatalf("empty set err=%v", err)
	}
}
