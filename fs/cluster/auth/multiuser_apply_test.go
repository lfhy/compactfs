package auth

import (
	"bytes"
	"maps"
	"net/http/httptest"
	"testing"

	bolt "go.etcd.io/bbolt"
)

func TestFirstNamedNamespaceRequiresOriginAKImmediately(t *testing.T) {
	cfg := adminConfig(t)
	s, httpServer := testServer(t, cfg)
	admin := testClient(t, cfg, httpServer.URL, "admin-ak")
	meta := testClient(t, cfg, httpServer.URL, "meta-ak")
	ctx := t.Context()
	if _, err := meta.Issue(ctx, "writer", testGrant()); err != nil {
		t.Fatalf("legacy single-namespace alias: %v", err)
	}
	if _, err := admin.CreateNamespace(ctx, NamespacePolicy{Name: "first-team"}); err != nil {
		t.Fatal(err)
	}
	assertMultiuserOriginPolicy(t, meta)
	if err := s.db.View(func(tx *bolt.Tx) error {
		state, err := readSnapshot(tx)
		if err == nil && (!state.header.MultiUser || len(state.namespaces) != 2 || state.sequence != 1) {
			t.Errorf("first namespace was not atomically published with its policy: multi_user=%t namespaces=%d sequence=%d", state.header.MultiUser, len(state.namespaces), state.sequence)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	httpServer.Close()
	reopened, h := testServer(t, cfg) // Original bootstrap still says MultiUser=false.
	assertMultiuserOriginPolicy(t, testClient(t, cfg, h.URL, "meta-ak"))
	if !reopened.snapshot.Load().header.MultiUser {
		t.Fatal("reopen lost the persistent multi-user policy")
	}
}

func assertMultiuserOriginPolicy(t *testing.T, meta *Client) {
	t.Helper()
	if _, err := meta.Issue(t.Context(), "writer", testGrant()); err == nil {
		t.Fatal("first named namespace still accepts the default user's principal alias")
	}
	credentials, err := meta.Issue(t.Context(), "client-ak", testGrant())
	if err != nil || credentials.AccessKeyID == "" {
		t.Fatalf("exact originating AK rejected: %v", err)
	}
	// Metadata service aliases retain their original control-plane meaning.
	if _, err := meta.Issue(t.Context(), "meta-a", testGrant()); err != nil {
		t.Fatalf("metadata service alias rejected: %v", err)
	}
}

func TestOpenRepairsLegacyNamedNamespacePolicyWithoutChangingNativeMarker(t *testing.T) {
	cfg := adminConfig(t)
	s := openSeedTestServer(t, cfg)
	if _, err := s.CreateNamespace(t.Context(), NamespacePolicy{Name: "legacy-team"}); err != nil {
		t.Fatal(err)
	}
	var marker []byte
	var records map[string]string
	// Reproduce the historical header produced by Stats() on a write Tx.
	if err := s.db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		var header storeHeader
		if err := decodeRecord(meta.Get(headerKey), &header); err != nil {
			return err
		}
		header.MultiUser = false
		marker = bytes.Clone(meta.Get(appliedKey))
		records = authRecordsExceptHeader(t, tx)
		return putRecord(meta, headerKey, header)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	reopened := openSeedTestServer(t, cfg)
	h := httptest.NewServer(reopened)
	t.Cleanup(h.Close)
	assertMultiuserOriginPolicy(t, testClient(t, cfg, h.URL, "meta-ak"))
	if err := reopened.db.View(func(tx *bolt.Tx) error {
		var header storeHeader
		if err := decodeRecord(tx.Bucket(metaBucket).Get(headerKey), &header); err != nil {
			return err
		}
		if !header.MultiUser || !bytes.Equal(marker, tx.Bucket(metaBucket).Get(appliedKey)) {
			t.Error("legacy repair failed or rewrote the original native marker")
		}
		if !maps.Equal(records, authRecordsExceptHeader(t, tx)) {
			t.Error("legacy repair rewrote catalog, revocations or native marker records")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// The repair is also used by standalone callers, without an HTTP service.
	if _, err := reopened.Issue(t.Context(), "writer", testGrant()); err == nil {
		t.Fatal("direct issuer bypassed multi-user origin admission")
	}
}

func authRecordsExceptHeader(t *testing.T, tx *bolt.Tx) map[string]string {
	t.Helper()
	records := map[string]string{}
	if err := tx.ForEach(func(name []byte, bucket *bolt.Bucket) error {
		return bucket.ForEach(func(key, value []byte) error {
			if !bytes.Equal(name, metaBucket) || !bytes.Equal(key, headerKey) {
				records[string(name)+"\x00"+string(key)] = string(value)
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return records
}
