package clusterauth

import (
	"bytes"
	"context"
	"path/filepath"
	"reflect"
	"testing"
)

func TestDisasterRecoveryRetiresOldUsersAndSeedsIdenticalFreshReplicas(t *testing.T) {
	ctx := context.Background()
	cfg := adminConfig(t)
	server, _ := testServer(t, cfg)
	policy, err := server.CreateNamespace(ctx, NamespacePolicy{Name: "retained", QuotaBytes: 777, CacheBytes: 123, Workers: 3})
	if err != nil {
		t.Fatal(err)
	}
	key, err := server.CreateKey(ctx, KeyRequest{NamespaceID: policy.ID, Principal: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := server.CreateKey(ctx, KeyRequest{NamespaceID: policy.ID, Principal: "auditor", Roles: []string{"reader"}})
	if err != nil {
		t.Fatal(err)
	}
	sourceSequence, _ := server.AppliedSequence(ctx)
	var backup bytes.Buffer
	if err = server.Snapshot(ctx, &backup); err != nil {
		t.Fatal(err)
	}
	// These subsequent revocations are deliberately absent from the old backup.
	if err = server.DeleteKey(ctx, key.AccessKeyID); err != nil {
		t.Fatal(err)
	}
	if _, err = server.RotateKey(ctx, reader.AccessKeyID); err != nil {
		t.Fatal(err)
	}
	identity := cfg.Identity
	identity.AuthEpoch++
	identity.Incarnation = "recovered-fixed-generation"
	var replicas [2]*Server
	var digests [2]string
	for i := range replicas {
		path := filepath.Join(t.TempDir(), "restored.db")
		if err = Restore(ctx, bytes.NewReader(backup.Bytes()), path, identity); err != nil {
			t.Fatal(err)
		}
		audit, err := ReadRecoveryInfo(ctx, path)
		if err != nil || audit.SourceSequence != sourceSequence || audit.RetiredUsers != 4 {
			t.Fatalf("recovery audit %+v %v", audit, err)
		}
		replica, err := NewServer(Config{Identity: identity, StatePath: path})
		if err != nil {
			t.Fatal(err)
		}
		defer replica.Close(ctx)
		replicas[i] = replica
		if seq, err := replica.AppliedSequence(ctx); err != nil || seq != 0 {
			t.Fatalf("restored native marker %d %v", seq, err)
		}
		digests[i], err = replica.ReplicationDigest(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, ak := range []string{"client-ak", key.AccessKeyID, reader.AccessKeyID} {
			if _, err = replica.Lookup(ak, ""); err == nil {
				t.Fatalf("old user AK revived %s", ak)
			}
			if _, err = replica.Issue(ctx, ak, testGrant()); err == nil {
				t.Fatalf("retired user issued new ticket %s", ak)
			}
			if _, err = replica.RotateKey(ctx, ak); err == nil {
				t.Fatalf("retired user rotated into a usable key %s", ak)
			}
		}
		for _, ak := range []string{"meta-ak", "admin-ak"} {
			if _, err = replica.Lookup(ak, ""); err != nil {
				t.Fatalf("recovery control identity %s unavailable %v", ak, err)
			}
		}
		catalog, _ := replica.Catalog(ctx)
		if len(catalog) != 2 || catalog[1] != policy {
			t.Fatalf("namespace policy lost %+v", catalog)
		}
		records, err := replica.ListKeys(ctx, policy.ID)
		if err != nil || len(records) != 2 {
			t.Fatalf("key audit lost %+v %v", records, err)
		}
		for _, record := range records {
			if !record.Disabled || !record.Retired {
				t.Fatalf("unsafe user audit %+v", record)
			}
			if replica.snapshot.Load().credentials[record.AccessKeyID].Secret != "" {
				t.Fatal("retired user retained a signing secret")
			}
		}
	}
	if digests[0] != digests[1] {
		t.Fatalf("two restorations produced divergent seeds %s %s", digests[0], digests[1])
	}
	leftFeed, _ := replicas[0].Revocations(ctx, 0)
	rightFeed, _ := replicas[1].Revocations(ctx, 0)
	if !reflect.DeepEqual(leftFeed, rightFeed) {
		t.Fatal("recovery revocation order is nondeterministic")
	}
	// Restoring an exact, still-fenced standby is not disaster recovery and must
	// retain the exact active credentials and native position of its source.
	exactPath := filepath.Join(t.TempDir(), "exact.db")
	if err = ReplicaRestoreExactGeneration(ctx, bytes.NewReader(backup.Bytes()), exactPath, cfg.Identity); err != nil {
		t.Fatal(err)
	}
	exact, err := NewServer(Config{Identity: cfg.Identity, StatePath: exactPath})
	if err != nil {
		t.Fatal(err)
	}
	defer exact.Close(ctx)
	if _, err = exact.Lookup(key.AccessKeyID, ""); err != nil {
		t.Fatal("exact standby seed retired active user", err)
	}
	if seq, _ := exact.AppliedSequence(ctx); seq != sourceSequence {
		t.Fatal("exact standby seed lost native marker")
	}
	// Namespace disable/enable cannot revive or reset a retired credential.
	restored := replicas[0]
	policy.Disabled = true
	policy, err = restored.UpdateNamespace(ctx, policy)
	if err != nil {
		t.Fatal(err)
	}
	policy.Disabled = false
	if _, err = restored.UpdateNamespace(ctx, policy); err != nil {
		t.Fatal(err)
	}
	if _, err = restored.Lookup(key.AccessKeyID, ""); err == nil {
		t.Fatal("namespace toggle revived retired AK")
	}
	fresh, err := restored.CreateKey(ctx, KeyRequest{NamespaceID: policy.ID, Principal: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	if fresh.AccessKeyID == key.AccessKeyID {
		t.Fatal("reused retired AK")
	}
	if _, err = restored.Lookup(fresh.AccessKeyID, ""); err != nil {
		t.Fatal(err)
	}
	grant := testGrant()
	grant.NamespaceID = policy.ID
	grant.VolumeID = "restored-volume"
	if _, err = restored.Issue(ctx, fresh.AccessKeyID, grant); err != nil {
		t.Fatal("fresh user could not obtain ticket", err)
	}
	// Even an authenticated replica mutation cannot remove a retirement bit.
	old := restored.snapshot.Load().credentials[key.AccessKeyID]
	old.Info.Revision++
	old.Info.Disabled = false
	old.Info.Retired = false
	old.Secret = key.SecretAccessKey
	payload, _ := encodeRecord(mutation{Version: storeVersion, Credentials: []credentialChange{{Expected: old.Info.Revision - 1, Record: old}}})
	seq, _ := restored.AppliedSequence(ctx)
	if err = restored.Apply(ctx, seq+1, payload); err == nil {
		t.Fatal("replica replay re-enabled retired AK")
	}
	if _, err = restored.Lookup(key.AccessKeyID, ""); err == nil {
		t.Fatal("failed revival published")
	}
}
