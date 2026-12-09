package server

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
)

func TestMetaAuthorityCertificateHandlerRejectsNonAdminAndInvalidMaterial(t *testing.T) {
	handler := newMetaAuthorityMembershipHandler(nil, nil, false)
	request, err := json.Marshal(metaAuthorityMembershipCertificateRequest{
		CertificatePEM: []byte("not-a-certificate"),
		PrivateKeyPEM:  []byte("not-a-key"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handler(context.Background(), cluster.Principal{Roles: []string{"client"}}, "authority.membership.certificate", request); err == nil || !strings.Contains(err.Error(), "admin") {
		t.Fatalf("non-admin certificate request err=%v, want admin denial", err)
	}
	if _, err := handler(context.Background(), cluster.Principal{Roles: []string{"admin"}}, "authority.membership.certificate", request); err == nil || !strings.Contains(err.Error(), "parse certificate material") {
		t.Fatalf("malformed certificate request err=%v, want parse refusal before any runtime access", err)
	}
}

func TestReadMembershipCertificateMaterialRequiresPrivateKeyMode(t *testing.T) {
	directory := t.TempDir()
	certPath := filepath.Join(directory, "node.pem")
	keyPath := filepath.Join(directory, "node.key")
	if err := os.WriteFile(certPath, []byte("certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, []byte("private-key"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readMembershipCertificateMaterial(certPath, keyPath); err == nil || !strings.Contains(err.Error(), "group/world") {
		t.Fatalf("group/world-readable key err=%v, want permission refusal", err)
	}
	if err := os.Chmod(keyPath, 0o600); err != nil {
		t.Fatal(err)
	}
	cert, key, err := readMembershipCertificateMaterial(certPath, keyPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(cert) != "certificate" || string(key) != "private-key" {
		t.Fatalf("read material = %q/%q", cert, key)
	}
}
