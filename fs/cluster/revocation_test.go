package cluster

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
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

func revocationFixture(t *testing.T) (*PersistentGate, string, Config) {
	t.Helper()
	_, keys := testAuthority(t)
	cfg := Config{Role: "data", ClusterID: "cluster", NodeID: "data-a", Incarnation: "generation-1", AuthEpoch: 1, OwnKeys: &keys}
	dir := t.TempDir()
	gate, err := OpenPersistentGate(filepath.Join(dir, "gate.json"), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return gate, filepath.Join(dir, "revisions.db"), cfg
}

func requireRevocationSequence(t *testing.T, rev *RevocationGate, expected uint64) {
	t.Helper()
	sequence, err := rev.Sequence()
	if err != nil || sequence != expected {
		t.Fatalf("revocation cursor=%d, want %d: %v", sequence, expected, err)
	}
}

func TestRevocationNewGenerationAcceptsRestoredLowSequenceAndKeepsFloors(t *testing.T) {
	for _, restartBeforeCursor := range []bool{false, true} {
		t.Run(map[bool]string{false: "live-generation-advance", true: "crash-after-epoch-persist"}[restartBeforeCursor], func(t *testing.T) {
			gate, path, cfg := revocationFixture(t)
			rev, err := OpenRevocationGate(path, gate)
			if err != nil {
				t.Fatal(err)
			}
			oldState := gate.State()
			if err = rev.Update(RevocationUpdate{Authority: oldState, Entries: []CredentialRevocation{
				{Sequence: 100, AK: "old-floor", Revision: 9},
				{Sequence: 101, AK: "old-retired", Revision: 7, Disabled: true},
			}}); err != nil {
				t.Fatal(err)
			}
			next := oldState
			next.Epoch, next.Incarnation = 2, "generation-2"
			if err = gate.Update(next); err != nil {
				t.Fatal(err)
			}
			if restartBeforeCursor {
				gate, err = OpenPersistentGate(gate.path, cfg)
				if err != nil {
					t.Fatal(err)
				}
				rev, err = OpenRevocationGate(path, gate)
				if err != nil {
					t.Fatal(err)
				}
			}
			requireRevocationSequence(t, rev, 0)
			// A crash after cursor alignment must not reconstruct 101 from entries.
			rev, err = OpenRevocationGate(path, gate)
			if err != nil {
				t.Fatal(err)
			}
			requireRevocationSequence(t, rev, 0)
			if rev.Check(Grant{OriginAccessKeyID: "old-floor", CredentialRevision: 8}) == nil || rev.Check(Grant{OriginAccessKeyID: "old-retired", CredentialRevision: 100}) == nil {
				t.Fatal("authority advance discarded historical floor/tombstone")
			}
			h := httptest.NewServer(rev)
			defer h.Close()
			entries := []CredentialRevocation{
				{Sequence: 1, AK: "old-floor", Revision: 1, Disabled: true},
				{Sequence: 2, AK: "old-retired", Revision: 1, Disabled: true},
				{Sequence: 3, AK: "new-ak", Revision: 1},
			}
			if err = InstallRevocations(context.Background(), h.Client(), h.URL, *cfg.OwnKeys, next, entries); err != nil {
				t.Fatal("restored Auth feed could not synchronize:", err)
			}
			requireRevocationSequence(t, rev, 3)
			if err = rev.Check(Grant{OriginAccessKeyID: "new-ak", CredentialRevision: 1}); err != nil {
				t.Fatal("fresh AK inherited historical floor:", err)
			}
			if err = InstallRevocations(context.Background(), h.Client(), h.URL, *cfg.OwnKeys, next, []CredentialRevocation{{Sequence: 4, AK: "new-ak", Revision: 2, Disabled: true}}); err != nil {
				t.Fatal(err)
			}
			if rev.Check(Grant{OriginAccessKeyID: "new-ak", CredentialRevision: 1}) == nil {
				t.Fatal("new revocation below historical cursor was skipped")
			}
			rev, err = OpenRevocationGate(path, gate)
			if err != nil {
				t.Fatal(err)
			}
			requireRevocationSequence(t, rev, 4)
			if r := rev.entries["old-floor"]; r.Revision != 9 || !r.Disabled {
				t.Fatalf("retirement lowered historical floor: %+v", r)
			}
			if err = rev.Update(RevocationUpdate{Authority: next, Since: 4, Entries: []CredentialRevocation{{Sequence: 5, AK: "old-floor", Revision: 1}}}); err == nil {
				t.Fatal("restored feed enabled AK below its historical floor")
			}
			requireRevocationSequence(t, rev, 4)
		})
	}
}

func TestRevocationLegacyCursorMigratesFromZero(t *testing.T) {
	gate, path, cfg := revocationFixture(t)
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket(revocationBucket)
		if err != nil {
			return err
		}
		body, _ := json.Marshal(CredentialRevocation{Sequence: 100, AK: "legacy-ak", Revision: 8, Disabled: true})
		return b.Put([]byte("legacy-ak"), body)
	})
	if closeErr := db.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatal(err)
	}
	rev, err := OpenRevocationGate(path, gate)
	if err != nil {
		t.Fatal(err)
	}
	requireRevocationSequence(t, rev, 0)
	if rev.Check(Grant{OriginAccessKeyID: "legacy-ak", CredentialRevision: 100}) == nil {
		t.Fatal("legacy tombstone lost during migration")
	}
	h := httptest.NewServer(rev)
	defer h.Close()
	if err = InstallRevocations(context.Background(), h.Client(), h.URL, *cfg.OwnKeys, gate.State(), []CredentialRevocation{{Sequence: 1, AK: "fresh-ak", Revision: 1}, {Sequence: 2, AK: "fresh-ak", Revision: 2, Disabled: true}}); err != nil {
		t.Fatal(err)
	}
	if rev.Check(Grant{OriginAccessKeyID: "fresh-ak", CredentialRevision: 1}) == nil {
		t.Fatal("legacy maximum cursor hid fresh revocation")
	}
	rev, err = OpenRevocationGate(path, gate)
	if err != nil {
		t.Fatal(err)
	}
	requireRevocationSequence(t, rev, 2)
}

func TestRevocationAlignmentFailureCannotAcknowledgeCursor(t *testing.T) {
	gate, path, _ := revocationFixture(t)
	rev, err := OpenRevocationGate(path, gate)
	if err != nil {
		t.Fatal(err)
	}
	if err = rev.Update(RevocationUpdate{Authority: gate.State(), Entries: []CredentialRevocation{{Sequence: 100, AK: "old-ak", Revision: 8, Disabled: true}}}); err != nil {
		t.Fatal(err)
	}
	next := gate.State()
	next.Epoch, next.Incarnation = 2, "generation-2"
	if err = gate.Update(next); err != nil {
		t.Fatal(err)
	}
	// Preserve the test-owned database while making its target unopenable.
	saved := path + ".saved"
	if err = os.Rename(path, saved); err != nil {
		t.Fatal(err)
	}
	if err = os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	response := httptest.NewRecorder()
	rev.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/v1/authority/revocations", nil))
	if response.Code != http.StatusServiceUnavailable || response.Header().Get(HeaderGateSignature) != "" {
		t.Fatalf("unpersisted generation received an ACK: %d", response.Code)
	}
	if _, err = rev.Sequence(); err == nil {
		t.Fatal("cursor persistence failure hidden")
	}
	if err = os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err = os.Rename(saved, path); err != nil {
		t.Fatal(err)
	}
	rev, err = OpenRevocationGate(path, gate)
	if err != nil {
		t.Fatal(err)
	}
	requireRevocationSequence(t, rev, 0)
	if rev.Check(Grant{OriginAccessKeyID: "old-ak", CredentialRevision: 100}) == nil {
		t.Fatal("failed alignment lost historical tombstone")
	}
}

func TestRevocationBatchCannotLowerEarlierRevision(t *testing.T) {
	gate, path, _ := revocationFixture(t)
	rev, err := OpenRevocationGate(path, gate)
	if err != nil {
		t.Fatal(err)
	}
	if err = rev.Update(RevocationUpdate{Authority: gate.State(), Entries: []CredentialRevocation{{Sequence: 1, AK: "ak", Revision: 10}, {Sequence: 2, AK: "ak", Revision: 1}}}); err == nil {
		t.Fatal("same-batch revision regression accepted")
	}
	requireRevocationSequence(t, rev, 0)
}

func TestRevocationSnapshotsBindCursorToConcurrentGeneration(t *testing.T) {
	gate, path, _ := revocationFixture(t)
	rev, err := OpenRevocationGate(path, gate)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			state, sequence, err := rev.snapshot(context.Background())
			if err != nil {
				t.Error(err)
				return
			}
			if sequence != 0 && sequence != state.Epoch*100 {
				t.Errorf("cursor crossed generations: epoch=%d cursor=%d", state.Epoch, sequence)
				return
			}
		}
	}()
	defer func() { close(done); wg.Wait() }()
	for epoch := uint64(2); epoch <= 20; epoch++ {
		next := gate.State()
		next.Epoch = epoch
		if err = gate.Update(next); err != nil {
			t.Fatal(err)
		}
		// Update must align even when no cursor request preceded installation.
		if err = rev.Update(RevocationUpdate{Authority: next, Since: 0, Entries: []CredentialRevocation{{Sequence: epoch * 100, AK: "ak", Revision: epoch, Disabled: true}}}); err != nil {
			t.Fatal(err)
		}
	}
}
