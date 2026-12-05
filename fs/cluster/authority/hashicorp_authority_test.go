package authority

import (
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
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

type hashicorpStartupPoisonDomain struct {
	mu           sync.Mutex
	applied      uint64
	failRestore  bool
	restoreCalls int
	restores     int
}

func TestHashiCorpDecorateStatusUsesCapturedRaftStatus(t *testing.T) {
	r := &authorityHashiCorpRaft{}
	r.activeTerm.Store(7)
	got := Status{Epoch: 3, Incarnation: "generation-a"}
	r.decorateStatus(&got, hashicorpraft.Status{
		State: "Leader", LeaderID: "authority-1", Leader: "127.0.0.1:23001",
		Term: 7, Started: true, Ready: true, NodeID: "authority-1",
	})
	if got.Consensus != string(EngineHashiCorpRaft) || got.Role != Leader || !got.Ready || !got.Active {
		t.Fatalf("decorateStatus projected %+v, want active leader", got)
	}
	if got.Term != 7 || got.LeaderID != "authority-1" || !got.VotingReady || got.Epoch != 3 || got.Incarnation != "generation-a" {
		t.Fatalf("decorateStatus lost captured/base fields: %+v", got)
	}
}

func (d *hashicorpStartupPoisonDomain) apply(_ context.Context, sequence uint64, _ []byte) error {
	d.mu.Lock()
	if sequence > d.applied {
		d.applied = sequence
	}
	d.mu.Unlock()
	return nil
}

func (d *hashicorpStartupPoisonDomain) watermark(context.Context) (uint64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.applied, nil
}

func (d *hashicorpStartupPoisonDomain) participant() SnapshotParticipant {
	return SnapshotParticipant{
		Capture: func(_ context.Context, cut SnapshotDomain) ([]byte, error) {
			d.mu.Lock()
			defer d.mu.Unlock()
			if cut.Applied != d.applied {
				return nil, fmt.Errorf("snapshot cut=%d domain=%d", cut.Applied, d.applied)
			}
			return []byte("startup-poison-domain"), nil
		},
		Restore: func(_ context.Context, image SnapshotDomain) error {
			d.mu.Lock()
			defer d.mu.Unlock()
			d.restoreCalls++
			if d.failRestore {
				return errHashicorpStartupRestore
			}
			if string(image.Payload) != "startup-poison-domain" {
				return errors.New("unexpected startup-poison snapshot")
			}
			d.applied, d.restores = image.Applied, d.restores+1
			return nil
		},
	}
}

var errHashicorpStartupRestore = errors.New("deliberate HashiCorp startup restore failure")

func hashicorpTestTransport(t *testing.T, id string) *hashicorpraft.SecureTransport {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "authority-marker-test-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true,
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
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: id},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, ca, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
	)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	fingerprint := sha256.Sum256(leafDER)
	return &hashicorpraft.SecureTransport{
		Certificate: cert, RootCAs: pool, ServerName: "127.0.0.1",
		PeerCertificates: map[string]string{id: hex.EncodeToString(fingerprint[:])},
	}
}

func hashicorpMarkerConfig(t *testing.T, directory string) Config {
	t.Helper()
	address := hashicorpMarkerAddress(t, directory)
	return Config{
		Directory: directory, ClusterID: "hashicorp-marker", NodeID: "authority-1",
		PeerNodeID: "raft:hashicorp-marker", Incarnation: "marker-generation", Epoch: 3,
		Role: Follower, Engine: EngineHashiCorpRaft, EngineVersion: EngineVersionV1,
		Hashicorp: &HashicorpConfig{
			GroupID: "hashicorp-marker-group", Generation: 2, Bind: address, Advertise: address,
			Members:   []hashicorpraft.Member{{ID: "authority-1", Address: address}},
			Transport: hashicorpTestTransport(t, "authority-1"),
		},
	}
}

var hashicorpMarkerAddresses sync.Map

// hashicorpMarkerAddress avoids a package-wide fixed port while retaining the
// same address when a fixture is reopened. Independent test binaries may run
// concurrently, and two migration-fence fixtures sharing a literal address
// otherwise fail before exercising the behavior under test.
func hashicorpMarkerAddress(t *testing.T, directory string) string {
	t.Helper()
	if address, ok := hashicorpMarkerAddresses.Load(directory); ok {
		return address.(string)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	actual, _ := hashicorpMarkerAddresses.LoadOrStore(directory, address)
	return actual.(string)
}

func TestHashiCorpEngineMarkerRequiresPlayableConfig(t *testing.T) {
	root := t.TempDir()
	missing := hashicorpMarkerConfig(t, filepath.Join(root, "missing"))
	missing.Hashicorp = nil
	if _, err := Open(missing); !errors.Is(err, ErrEngineIdentity) {
		t.Fatalf("missing runtime config err=%v, want ErrEngineIdentity", err)
	}
	if _, err := os.Stat(filepath.Join(missing.Directory, authorityEngineFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unplayable engine published a marker: %v", err)
	}

	mixed := hashicorpMarkerConfig(t, filepath.Join(root, "mixed"))
	mixed.Engine, mixed.Weighted = EngineWeightedRaft, true
	if _, err := Open(mixed); !errors.Is(err, ErrEngineIdentity) {
		t.Fatalf("weighted engine with HashiCorp config err=%v, want ErrEngineIdentity", err)
	}
	unplayable := hashicorpMarkerConfig(t, filepath.Join(root, "unplayable"))
	unplayable.Hashicorp.Transport = &hashicorpraft.SecureTransport{}
	if _, err := Open(unplayable); !errors.Is(err, ErrEngineIdentity) {
		t.Fatalf("unplayable TLS config err=%v, want ErrEngineIdentity", err)
	}
	if _, err := os.Stat(filepath.Join(unplayable.Directory, authorityEngineFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unplayable TLS config published a marker: %v", err)
	}
	badAddress := hashicorpMarkerConfig(t, filepath.Join(root, "bad-address"))
	badAddress.Hashicorp.Bind = "not-a-tcp-address"
	if _, err := Open(badAddress); !errors.Is(err, ErrEngineIdentity) {
		t.Fatalf("malformed HashiCorp address err=%v, want ErrEngineIdentity", err)
	}
	if _, err := os.Stat(filepath.Join(badAddress.Directory, authorityEngineFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("malformed HashiCorp address published a marker: %v", err)
	}
	badTimer := hashicorpMarkerConfig(t, filepath.Join(root, "bad-timer"))
	badTimer.Hashicorp.Commit = 500 * time.Microsecond
	if _, err := Open(badTimer); !errors.Is(err, ErrEngineIdentity) {
		t.Fatalf("invalid HashiCorp commit timeout err=%v, want ErrEngineIdentity", err)
	}
	if _, err := os.Stat(filepath.Join(badTimer.Directory, authorityEngineFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid HashiCorp commit timeout published a marker: %v", err)
	}

	directory := filepath.Join(root, "playable")
	cfg := hashicorpMarkerConfig(t, directory)
	first, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = first.Close(); err != nil {
		t.Fatal(err)
	}
	identity, exists, err := readEngineIdentity(directory)
	if err != nil || !exists || identity.Engine != EngineHashiCorpRaft || identity.EngineVersion != EngineVersionV1 {
		t.Fatalf("published HashiCorp marker=%+v exists=%t err=%v", identity, exists, err)
	}
	second, err := Open(cfg)
	if err != nil {
		t.Fatalf("reopen playable HashiCorp journal: %v", err)
	}
	if status := second.Status(); status.Consensus != string(EngineHashiCorpRaft) || status.Last != 0 {
		t.Fatalf("unexpected reopened status: %+v", status)
	}
	if err = second.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestHashiCorpEngineMarkerRejectsUnusableLocalCertificate(t *testing.T) {
	for _, name := range []string{"missing-key", "wrong-key", "malformed-leaf", "malformed-intermediate"} {
		t.Run(name, func(t *testing.T) {
			cfg := hashicorpMarkerConfig(t, filepath.Join(t.TempDir(), "authority"))
			certificate := &cfg.Hashicorp.Transport.Certificate
			switch name {
			case "missing-key":
				certificate.PrivateKey = nil
			case "wrong-key":
				certificate.PrivateKey = hashicorpTestTransport(t, cfg.NodeID).Certificate.PrivateKey
			case "malformed-leaf":
				certificate.Certificate = [][]byte{{1}}
			case "malformed-intermediate":
				certificate.Certificate = append(append([][]byte(nil), certificate.Certificate...), []byte{1})
			}
			fingerprint := sha256.Sum256(certificate.Certificate[0])
			cfg.Hashicorp.Transport.PeerCertificates[cfg.NodeID] = hex.EncodeToString(fingerprint[:])
			a, err := Open(cfg)
			if a != nil {
				_ = a.Close()
			}
			if !errors.Is(err, ErrEngineIdentity) {
				t.Errorf("unusable local certificate err=%v, want ErrEngineIdentity", err)
			}
			for _, file := range []string{authorityEngineFile, authorityDatabaseFileName} {
				if _, err := os.Lstat(filepath.Join(cfg.Directory, file)); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("unusable local certificate published %s: %v", file, err)
				}
			}
		})
	}
}

func TestHashiCorpEngineMarkerCannotBeClaimedWithoutRuntime(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "authority")
	cfg := hashicorpMarkerConfig(t, directory)
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	withoutRuntime := cfg
	withoutRuntime.Hashicorp = nil
	if _, err := Open(withoutRuntime); !errors.Is(err, ErrEngineIdentity) {
		t.Fatalf("marker claimed without runtime err=%v, want ErrEngineIdentity", err)
	}
}

func TestHashiCorpAuthorityErrorClassification(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		mapper func(error) error
		want   error
	}{
		{"proposal-timeout-indeterminate", context.DeadlineExceeded, mapHashicorpProposalError, ErrIndeterminate},
		{"proposal-committed-failure-indeterminate", hashicorpraft.ErrCommitted, mapHashicorpProposalError, ErrIndeterminate},
		{"proposal-not-leader", hashicorpraft.ErrNotLeader, mapHashicorpProposalError, ErrNotLeader},
		{"proposal-term-changed", hashicorpraft.ErrTermChanged, mapHashicorpProposalError, ErrNotLeader},
		{"leadership-timeout-not-leader", context.DeadlineExceeded, mapHashicorpLeadershipError, ErrNotLeader},
		{"leadership-lost-not-leader", hashicorpraft.ErrLeadershipLost, mapHashicorpLeadershipError, ErrNotLeader},
		{"leadership-closed", hashicorpraft.ErrClosed, mapHashicorpLeadershipError, ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.mapper(tc.err); !errors.Is(err, tc.want) {
				t.Fatalf("mapped error %v does not contain %v", err, tc.want)
			}
		})
	}
}

func TestHashiCorpProposalClosedPreservesUnknownOutcome(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		unknown bool
	}{
		{"closed-before-proposal", hashicorpraft.ErrClosed, false},
		{"closed-after-enqueue", errors.Join(hashicorpraft.ErrClosed, hashicorpraft.ErrIndeterminate), true},
		{"closed-after-commit", errors.Join(hashicorpraft.ErrClosed, hashicorpraft.ErrCommitted), true},
		{"wrapped-closed-after-enqueue", fmt.Errorf("proposal stopped: %w", errors.Join(hashicorpraft.ErrIndeterminate, hashicorpraft.ErrClosed)), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := mapHashicorpProposalError(tc.err)
			if !errors.Is(got, ErrClosed) || !errors.Is(got, tc.err) {
				t.Fatalf("mapped error %v lost closed or source error %v", got, tc.err)
			}
			if errors.Is(got, ErrIndeterminate) != tc.unknown {
				t.Fatalf("mapped error %v indeterminate=%t, want %t", got, errors.Is(got, ErrIndeterminate), tc.unknown)
			}
		})
	}
}

func TestHashiCorpAuthorityUnstartedFailClosed(t *testing.T) {
	cfg := hashicorpMarkerConfig(t, filepath.Join(t.TempDir(), "authority"))
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err = a.Register("domain", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err = a.Transact(ctx, "domain", func(context.Context, uint64) ([]byte, error) { return []byte("x"), nil }); !errors.Is(err, ErrNotReady) {
		t.Fatalf("unstarted HashiCorp write err=%v, want ErrNotReady", err)
	}
	if err = a.Check(ctx); !errors.Is(err, ErrNotReady) {
		t.Fatalf("unstarted HashiCorp check err=%v, want ErrNotReady", err)
	}
	if err = a.CreateHashiCorpSnapshot(ctx); !errors.Is(err, ErrNotReady) {
		t.Fatalf("unstarted HashiCorp snapshot err=%v, want ErrNotReady", err)
	}
}

func TestHashiCorpStartRejectsFreshConsensusForExistingAuthorityHistory(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "authority")
	a, err := Open(hashicorpMarkerConfig(t, directory))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err = a.Register("domain", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	hooks, err := a.RaftFSMHooks()
	if err != nil {
		t.Fatal(err)
	}
	entry := Entry{Sequence: 1, Epoch: a.cfg.Epoch, Incarnation: a.cfg.Incarnation, Domain: "domain", Payload: []byte("value")}
	entry.Hash = entryHash(entry)
	data, err := EncodeCommand(entry)
	if err != nil {
		t.Fatal(err)
	}
	value := hooks.Apply(context.Background(), &raft.Log{Index: 1, Term: 1, Type: raft.LogCommand, Data: data})
	if applyErr, ok := value.(error); ok {
		t.Fatalf("seed history: %v", applyErr)
	}
	err = a.StartHashiCorpRaft(context.Background(), func(context.Context, Status) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "requires durable") {
		t.Fatalf("start with Authority history but no consensus state err=%v", err)
	}
	if _, statErr := os.Stat(filepath.Join(directory, hashicorpStateDirName, hashicorpEngineMarkerFileName)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("failed startup published HashiCorp state: %v", statErr)
	}
}

func TestHashiCorpStartRejectsFreshStateSymlink(t *testing.T) {
	root := t.TempDir()
	directory := filepath.Join(root, "authority")
	a, err := Open(hashicorpMarkerConfig(t, directory))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	outside := filepath.Join(root, "outside")
	if err := os.Mkdir(outside, 0o700); err != nil {
		t.Fatal(err)
	}
	stateDir := filepath.Join(directory, hashicorpStateDirName)
	if err := os.Symlink(outside, stateDir); err != nil {
		t.Fatal(err)
	}
	if err := a.StartHashiCorpRaft(context.Background(), func(context.Context, Status) error { return nil }); err == nil {
		t.Fatal("fresh HashiCorp state symlink was accepted")
	}
	if entries, err := os.ReadDir(outside); err != nil {
		t.Fatal(err)
	} else if len(entries) != 0 {
		t.Fatalf("fresh state was created through symlink: %v", entries)
	}
}

func TestHashiCorpCloseWaitsForStartBeforeStoppingRuntime(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "authority")
	a, err := Open(hashicorpMarkerConfig(t, directory))
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	a.beforeHashicorpRuntimePublish = func() {
		close(entered)
		<-release
	}
	startDone := make(chan error, 1)
	go func() {
		startDone <- a.StartHashiCorpRaft(context.Background(), func(context.Context, Status) error { return nil })
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("HashiCorp start did not reach runtime publication boundary")
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- a.Close() }()
	select {
	case err := <-closeDone:
		t.Fatalf("Close returned before Start released Authority gate: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	close(release)
	if err := <-startDone; err != nil {
		t.Fatalf("start failed: %v", err)
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("close failed: %v", err)
	}
	a.mu.RLock()
	remaining := a.hashicorp
	a.mu.RUnlock()
	if remaining == nil || remaining.node.Status().State != "Closed" {
		t.Fatalf("Close returned with HashiCorp runtime state=%v", func() string {
			if remaining == nil {
				return "nil"
			}
			return remaining.node.Status().State
		}())
	}
}

func TestHashiCorpNativeReconcileRebuildsFreshDomainsAndPendingTail(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "authority")
	first, err := Open(hashicorpMarkerConfig(t, directory))
	if err != nil {
		t.Fatal(err)
	}
	register := func(a *Authority, alpha, beta *raftFSMDomain) {
		t.Helper()
		for name, domain := range map[string]*raftFSMDomain{"alpha": alpha, "beta": beta} {
			if err := a.Register(name, domain.apply); err != nil {
				t.Fatal(err)
			}
			if err := a.RegisterWatermark(name, domain.watermark); err != nil {
				t.Fatal(err)
			}
		}
	}
	alpha, beta := &raftFSMDomain{}, &raftFSMDomain{}
	register(first, alpha, beta)
	hooks, err := first.RaftFSMHooks()
	if err != nil {
		t.Fatal(err)
	}
	for _, log := range raftFSMCommandChain(t, first, 1, 1, []raftFSMStep{{"alpha", "one"}, {"beta", "two"}}) {
		if _, err := raftFSMApply(t, hooks, log); err != nil {
			t.Fatal(err)
		}
	}
	tailLog := raftFSMCommandLog(t, first, 3, 1, "alpha", "tail")
	tail, err := DecodeCommand(tailLog.Data, first.cfg.MaxEntryBytes)
	if err != nil {
		t.Fatal(err)
	}
	tail.Decision = "commit"
	if err := first.storeCommittedEntry(tail); err != nil {
		t.Fatal(err)
	}
	if status := first.Status(); status.Applied != 2 || status.Committed != 3 || !status.Pending {
		t.Fatalf("seed pending tail status=%+v", status)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(hashicorpMarkerConfig(t, directory))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	freshAlpha, freshBeta := &raftFSMDomain{}, &raftFSMDomain{}
	register(reopened, freshAlpha, freshBeta)
	if err := reopened.reconcileHashiCorpNativeState(context.Background()); err != nil {
		t.Fatal(err)
	}
	if marker, value, applies := freshAlpha.state(); marker != 3 || value != "tail" || applies != 2 {
		t.Fatalf("fresh alpha was not rebuilt through pending tail: marker=%d value=%q applies=%d", marker, value, applies)
	}
	if marker, value, applies := freshBeta.state(); marker != 2 || value != "two" || applies != 1 {
		t.Fatalf("fresh beta was not rebuilt: marker=%d value=%q applies=%d", marker, value, applies)
	}
	status := reopened.Status()
	if status.Last != 3 || status.Committed != 3 || status.Applied != 3 || status.Pending {
		t.Fatalf("native reconcile left incomplete Authority status: %+v", status)
	}
	if !reopened.hashiCorpNativeWatermarksAligned(context.Background(), status, map[string]uint64{"alpha": 3, "beta": 2}) {
		t.Fatal("aligned native watermarks did not qualify for the restart fast path")
	}
	misaligned := status
	misaligned.DomainApplied = cloneDomainApplied(status.DomainApplied)
	misaligned.DomainApplied["alpha"] = 2
	if reopened.hashiCorpNativeWatermarksAligned(context.Background(), misaligned, map[string]uint64{"alpha": 2, "beta": 2}) {
		t.Fatal("fast path accepted a committed head with a stale domain watermark")
	}
}

func TestHashiCorpStartupRestorePoisonRejectsRetry(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "authority")
	cfg := hashicorpMarkerConfig(t, directory)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err = listener.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Role = Leader
	cfg.Hashicorp.Bind, cfg.Hashicorp.Advertise, cfg.Hashicorp.Members[0].Address = address, address, address
	cfg.Hashicorp.Heartbeat, cfg.Hashicorp.Election, cfg.Hashicorp.LeaderLease = 100*time.Millisecond, 100*time.Millisecond, 50*time.Millisecond
	first, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	domain := &hashicorpStartupPoisonDomain{}
	if err = first.Register("domain", domain.apply); err != nil {
		t.Fatal(err)
	}
	if err = first.RegisterWatermark("domain", domain.watermark); err != nil {
		t.Fatal(err)
	}
	if err = first.RegisterSnapshotParticipant("domain", domain.participant()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err = first.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	for !first.Status().Active {
		select {
		case <-ctx.Done():
			_ = first.Close()
			t.Fatalf("activate first HashiCorp runtime: %v", ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	if _, err = first.Transact(ctx, "domain", func(context.Context, uint64) ([]byte, error) { return []byte("value"), nil }); err != nil {
		_ = first.Close()
		t.Fatal(err)
	}
	status := first.Status()
	if status.Last != 1 || domain.applied != 1 {
		_ = first.Close()
		t.Fatalf("unexpected first Authority status=%+v domain=%d", status, domain.applied)
	}
	if err = first.CreateHashiCorpSnapshot(ctx); err != nil {
		_ = first.Close()
		t.Fatal(err)
	}
	if snapshots, readErr := os.ReadDir(filepath.Join(directory, hashicorpStateDirName, "snapshots")); readErr != nil || len(snapshots) == 0 {
		_ = first.Close()
		t.Fatalf("snapshot was not persisted: entries=%d err=%v", len(snapshots), readErr)
	}
	if _, err = first.Transact(ctx, "domain", func(context.Context, uint64) ([]byte, error) { return []byte("tail"), nil }); err != nil {
		_ = first.Close()
		t.Fatal(err)
	}
	status = first.Status()
	if err = first.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	failing := &hashicorpStartupPoisonDomain{applied: status.Last, failRestore: true}
	if err = reopened.Register("domain", failing.apply); err != nil {
		t.Fatal(err)
	}
	if err = reopened.RegisterWatermark("domain", failing.watermark); err != nil {
		t.Fatal(err)
	}
	if err = reopened.RegisterSnapshotParticipant("domain", failing.participant()); err != nil {
		t.Fatal(err)
	}
	startErr := reopened.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil })
	if !errors.Is(startErr, errHashicorpStartupRestore) {
		t.Fatalf("startup restore error=%v, want deliberate restore failure", startErr)
	}
	failing.mu.Lock()
	restoreCalls := failing.restoreCalls
	restores := failing.restores
	failing.mu.Unlock()
	if restoreCalls != 1 {
		t.Fatalf("startup restore callback calls=%d, want 1", restoreCalls)
	}
	if restores != 0 {
		t.Fatalf("failed restore unexpectedly advanced domain: restores=%d", restores)
	}
	retryErr := reopened.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil })
	if !errors.Is(retryErr, ErrNotReady) || !errors.Is(retryErr, errHashicorpStartupRestore) {
		t.Fatalf("retry error=%v, want ErrNotReady and startup poison", retryErr)
	}
	failing.mu.Lock()
	restoreCalls = failing.restoreCalls
	restores = failing.restores
	failing.mu.Unlock()
	if restoreCalls != 1 {
		t.Fatalf("poisoned retry reran restore: calls=%d", restoreCalls)
	}
	if restores != 0 {
		t.Fatalf("poisoned retry reran restore: restores=%d", restores)
	}
}
