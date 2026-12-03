package auth

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	bolt "go.etcd.io/bbolt"
)

func authStartupTransport(t *testing.T) *hashicorpraft.SecureTransport {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "auth-startup-replay-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "auth"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := tls.X509KeyPair(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}))
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	digest := sha256.Sum256(leafDER)
	return &hashicorpraft.SecureTransport{Certificate: certificate, RootCAs: pool, ServerName: "127.0.0.1", PeerCertificates: map[string]string{"auth": hex.EncodeToString(digest[:])}}
}

type authStartupNode struct {
	authority *authority.Authority
	native    *Server
	closed    bool
}

func (n *authStartupNode) close(t *testing.T) {
	t.Helper()
	if n.closed {
		return
	}
	n.closed = true
	// The consensus callbacks borrow native state. Stop and join them first.
	if err := n.authority.Close(); err != nil {
		t.Error(err)
	}
	if err := n.native.Close(context.Background()); err != nil {
		t.Error(err)
	}
}

func openAuthStartupNode(t *testing.T, consensus authority.Config, nativeConfig Config) *authStartupNode {
	t.Helper()
	a, err := authority.Open(consensus)
	if err != nil {
		t.Fatal(err)
	}
	nativeConfig.Gate = a.Check
	native, err := NewServer(nativeConfig)
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	node := &authStartupNode{authority: a, native: native}
	t.Cleanup(func() { node.close(t) })
	if err := a.Register("auth", native.Apply); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("auth", native.AppliedSequence); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterSnapshotParticipant("auth", native.SnapshotParticipant()); err != nil {
		t.Fatal(err)
	}
	native.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		_, err := a.Transact(ctx, "auth", prepare)
		return err
	})
	return node
}

func startAuthStartupNode(ctx context.Context, node *authStartupNode) error {
	return node.authority.StartHashiCorpRaft(ctx, func(ctx context.Context, status authority.Status) error {
		if status.Last != 0 {
			return nil
		}
		seed, err := node.native.ReplicationSeed(ctx)
		if err != nil {
			return err
		}
		return node.authority.Bootstrap(ctx, "auth", seed)
	})
}

func waitAuthStartupNode(t *testing.T, ctx context.Context, node *authStartupNode) {
	t.Helper()
	for !node.authority.Status().Active {
		select {
		case <-ctx.Done():
			t.Fatalf("Auth Authority did not activate: %+v: %v", node.authority.Status(), ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func authStartupSameCut(a, b authority.Status) bool {
	return a.Last == b.Last && a.Committed == b.Committed && a.Applied == b.Applied && a.HeadHash == b.HeadHash && reflect.DeepEqual(a.DomainApplied, b.DomainApplied)
}

// This is a real single-voter HashiCorp/Authority/native cold-open regression,
// not product serving, migration, cross-host or power-loss qualification.
func TestAuthAuthoritySnapshotStartupReplayHashiCorpColdOpen(t *testing.T) {
	for _, mode := range []string{"complete", "wrong-marker-hash", "same-watermark-credential"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			root := t.TempDir()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = listener.Close() })
			address := listener.Addr().String()
			nativeConfig := adminConfig(t)
			nativeConfig.StatePath = filepath.Join(root, "auth.db")
			transport := authStartupTransport(t)
			transport.Listen = func(network, bind string) (net.Listener, error) {
				if network != "tcp" || bind != address {
					return nil, fmt.Errorf("unexpected Auth transport listen %s %s", network, bind)
				}
				return listener, nil
			}
			consensus := authority.Config{
				Directory: filepath.Join(root, "authority"), ClusterID: nativeConfig.Identity.ClusterID, NodeID: "auth", PeerNodeID: "raft:auth-startup",
				Incarnation: nativeConfig.Identity.Incarnation, Epoch: nativeConfig.Identity.AuthEpoch, Role: authority.Follower,
				Engine: authority.EngineHashiCorpRaft, EngineVersion: authority.EngineVersionV1, ReplicationTimeout: 3 * time.Second,
				Hashicorp: &authority.HashicorpConfig{
					GroupID: "auth-startup-replay", Generation: 1, Bind: address, Advertise: address,
					Members: []hashicorpraft.Member{{ID: "auth", Address: address}}, Transport: transport,
					Heartbeat: 100 * time.Millisecond, Election: 100 * time.Millisecond, LeaderLease: 50 * time.Millisecond,
					SnapshotThreshold: 1 << 20, SnapshotInterval: time.Hour, TrailingLogs: 1024, RetainSnapshots: 2,
				},
			}
			first := openAuthStartupNode(t, consensus, nativeConfig)
			if err := startAuthStartupNode(ctx, first); err != nil {
				t.Fatal(err)
			}
			waitAuthStartupNode(t, ctx, first)
			if _, err := first.native.CreateNamespace(ctx, NamespacePolicy{Name: "before-snapshot", QuotaBytes: 4096}); err != nil {
				t.Fatal(err)
			}
			if err := first.authority.CreateHashiCorpSnapshot(ctx); err != nil {
				t.Fatal(err)
			}
			if err := first.native.DisableKey(ctx, "client-ak"); err != nil {
				t.Fatal(err)
			}
			if _, err := first.native.CreateNamespace(ctx, NamespacePolicy{Name: "after-snapshot", QuotaBytes: 8192}); err != nil {
				t.Fatal(err)
			}
			wantCut := first.authority.Status()
			wantDigest, err := first.native.ReplicationDigest(ctx)
			if err != nil {
				t.Fatal(err)
			}
			first.close(t)
			if mode != "complete" {
				db, err := bolt.Open(nativeConfig.StatePath, 0600, nil)
				if err != nil {
					t.Fatal(err)
				}
				changeErr := db.Update(func(tx *bolt.Tx) error {
					if mode == "wrong-marker-hash" {
						var marker appliedRecord
						if err := decodeRecord(tx.Bucket(metaBucket).Get(appliedKey), &marker); err != nil {
							return err
						}
						marker.Hash[0] ^= 1
						return putRecord(tx.Bucket(metaBucket), appliedKey, marker)
					}
					var record credentialRecord
					if err := decodeRecord(tx.Bucket(credentialBucket).Get([]byte("client-ak")), &record); err != nil {
						return err
					}
					record.Secret = strings.Repeat("z", 32)
					return putRecord(tx.Bucket(credentialBucket), []byte("client-ak"), record)
				})
				if err := errors.Join(changeErr, db.Close()); err != nil {
					t.Fatal(err)
				}
			}
			listener, err = net.Listen("tcp", address)
			if err != nil {
				t.Fatal(err)
			}
			second := openAuthStartupNode(t, consensus, nativeConfig)
			scratch := filepath.Join(root, "verification-scratch")
			if err := os.Mkdir(scratch, 0700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("TMPDIR", scratch)
			beforePointer := second.native.snapshot.Load()
			beforeDigest, err := second.native.ReplicationDigest(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if mode != "complete" && beforeDigest == wantDigest {
				t.Fatal("native negative control did not change complete logical contents")
			}
			beforeBytes, err := os.ReadFile(nativeConfig.StatePath)
			if err != nil {
				t.Fatal(err)
			}
			startErr := startAuthStartupNode(ctx, second)
			if entries, err := os.ReadDir(scratch); err != nil || len(entries) != 0 {
				t.Fatalf("Auth startup verification retained owned scratch: %v %v", entries, err)
			}
			if !authStartupSameCut(wantCut, second.authority.Status()) {
				t.Fatal("startup verification changed the original complete Authority cut")
			}
			if mode != "complete" {
				if startErr == nil || !strings.Contains(startErr.Error(), "Auth startup native contents differ") {
					t.Fatalf("native corruption did not hit complete-content rejection: %v", startErr)
				}
				if second.authority.Status().Active || second.authority.Check(ctx) == nil {
					t.Fatal("rejected native corruption became active")
				}
				if beforePointer != second.native.snapshot.Load() {
					t.Fatal("failed verification replaced the published Auth snapshot")
				}
			} else {
				if startErr != nil {
					t.Fatal(startErr)
				}
				waitAuthStartupNode(t, ctx, second)
				if _, err := second.native.Lookup("client-ak", ""); err == nil {
					t.Fatal("cold restart revived revoked source credential")
				}
				catalog, err := second.native.Catalog(ctx)
				if err != nil || len(catalog) != 3 {
					// adminConfig has the default namespace plus the two real
					// committed additions in this fixture.
					t.Fatalf("cold catalog=%+v err=%v", catalog, err)
				}
			}
			afterDigest, err := second.native.ReplicationDigest(ctx)
			if err != nil || afterDigest != beforeDigest {
				t.Fatalf("startup verification changed native content: %v", err)
			}
			afterBytes, err := os.ReadFile(nativeConfig.StatePath)
			if err != nil || !bytes.Equal(beforeBytes, afterBytes) {
				t.Fatalf("startup verification changed active DB bytes: %v", err)
			}
			if mode == "complete" {
				if beforeDigest != wantDigest {
					t.Fatal("cold reopen changed complete native content")
				}
				if _, err := second.native.CreateNamespace(ctx, NamespacePolicy{Name: "after-cold-reopen"}); err != nil {
					t.Fatal("cold runtime could not extend the original journal", err)
				}
			}
			second.close(t)
			probe, err := net.Listen("tcp", address)
			if err != nil {
				t.Fatalf("owned transport listener did not close: %v", err)
			}
			if err := probe.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func authStartupEncodingTables(t *testing.T) authSnapshotTables {
	t.Helper()
	var tables authSnapshotTables
	add := func(table int, key []byte, value any) {
		encoded, err := encodeRecord(value)
		if err != nil {
			t.Fatal(err)
		}
		tables[table] = append(tables[table], authSnapshotRecord{key: key, value: encoded})
	}
	add(0, headerKey, storeHeader{
		Version: storeVersion, Generation: persistedState{Version: cluster.ProtocolVersion, ClusterID: "auth-encoding", Epoch: 1, Incarnation: "original-generation"},
		MetaNodeID: "meta", RecoverySourceSequence: 4, RecoveryRetiredUsers: 1,
		NodeKeys: map[string]cluster.NodeKeys{"data-1": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}},
	})
	add(0, appliedKey, appliedRecord{Sequence: 5, Hash: [16]byte{1, 2, 3, 4}})
	add(0, revocationKey, uint64(1))
	add(1, namespaceKey(""), namespaceRecord{Version: storeVersion, Policy: NamespacePolicy{Revision: 1, QuotaBytes: 4096}})
	add(2, []byte("client-ak"), credentialRecord{Version: storeVersion, Info: CredentialInfo{AccessKeyID: "client-ak", Principal: "writer", Roles: []string{"client"}, Disabled: true, Revision: 2}, Secret: strings.Repeat("c", 32)})
	add(2, []byte("retired-ak"), credentialRecord{Version: storeVersion, Info: CredentialInfo{AccessKeyID: "retired-ak", Principal: "retired-writer", Roles: []string{"client"}, Disabled: true, Retired: true, Revision: 3}})
	add(3, sequenceKey(1), Revocation{Sequence: 1, AK: "client-ak", Revision: 2, Disabled: true})
	for table := range tables {
		sort.Slice(tables[table], func(i, j int) bool { return bytes.Compare(tables[table][i].key, tables[table][j].key) < 0 })
	}
	return tables
}

// A separate real process deliberately assigns Gob user type IDs in a
// different order. This covers native consumer encoding compatibility only;
// it does not manufacture Authority's private startup proof context.
func TestAuthAuthoritySnapshotStartupReplayGobProcessOrder(t *testing.T) {
	const helperEnv = "COMPACTFS_AUTH_STARTUP_GOB_HELPER"
	if output := os.Getenv(helperEnv); output != "" {
		// Register enough distinct wire types before any Auth record to make
		// this process's native IDs differ from an ordinary Auth startup.
		for index := 0; index < 256; index++ {
			kind := reflect.StructOf([]reflect.StructField{{Name: fmt.Sprintf("Padding%d", index), Type: reflect.TypeOf(uint64(0))}})
			if _, err := encodeRecord(reflect.New(kind).Elem().Interface()); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(output, encodeAuthTestTables(t, authStartupEncodingTables(t)), 0600); err != nil {
			t.Fatal(err)
		}
		return
	}
	root := t.TempDir()
	output := filepath.Join(root, "child-native.cpfsans")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAuthAuthoritySnapshotStartupReplayGobProcessOrder$", "-test.count=1", "-test.timeout=15s")
	command.Env = append(os.Environ(), helperEnv+"="+output)
	log, err := command.CombinedOutput()
	if err != nil || bytes.Contains(log, []byte("DATA RACE")) {
		t.Fatalf("Gob encoding child failed: %v\n%s", err, log)
	}
	childPayload, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	child, err := decodeAuthAuthoritySnapshot(childPayload)
	if err != nil {
		t.Fatal(err)
	}
	local := authStartupEncodingTables(t)
	if bytes.Equal(childPayload, encodeAuthTestTables(t, local)) || reflect.DeepEqual(child[2], local[2]) || reflect.DeepEqual(child[0][0].value, local[0][0].value) {
		t.Fatal("separate process did not produce different credential and marker Gob encodings")
	}
	if !sameAuthStartupTables(child, local) {
		t.Fatal("complete typed native records differ only by process Gob IDs")
	}
	db, err := bolt.Open(filepath.Join(root, "current.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	var snapshot *stateSnapshot
	if err := db.Update(func(tx *bolt.Tx) error {
		for table, name := range authSnapshotBuckets {
			bucket, err := tx.CreateBucket(name)
			if err != nil {
				return err
			}
			for _, row := range local[table] {
				if err := bucket.Put(row.key, row.value); err != nil {
					return err
				}
			}
		}
		var err error
		snapshot, err = validateAuthSnapshotState(ctx, tx)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	native := &Server{db: db, state: snapshot.header.Generation}
	native.snapshot.Store(snapshot)
	cut := authority.SnapshotDomain{Version: authority.SnapshotDomainVersion, Domain: "auth", Applied: 5, Payload: childPayload}
	native.applyMu.Lock()
	err = native.verifyAuthorityStartupReplay(ctx, cut, child, authority.SnapshotStartupReplayProof{Version: 1, Applied: 5})
	native.applyMu.Unlock()
	if err != nil {
		t.Fatalf("cross-process native reconstruction rejected complete equivalent records: %v", err)
	}
	// The public online participant must use the same full-schema logical
	// comparison, including recovery audit, retired users and revocations.
	before, err := os.ReadFile(db.Path())
	if err != nil {
		t.Fatal(err)
	}
	if err := native.SnapshotParticipant().Verify(ctx, cut, authority.NativeSnapshotReplay{Version: 1, SourceLast: 9, Applied: 5}); err != nil {
		t.Fatalf("online zero-tail cross-process native comparison: %v", err)
	}
	after, err := os.ReadFile(db.Path())
	if err != nil || !bytes.Equal(before, after) || native.snapshot.Load() != snapshot {
		t.Fatal("online cross-process comparison changed raw native bytes or RAM", err)
	}
}
