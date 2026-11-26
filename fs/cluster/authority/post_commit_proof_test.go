package authority

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hclog "github.com/hashicorp/go-hclog"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/raft"
)

const postCommitTestSecret = "post-commit-0123456789abcdef0123456789abcdef"

type postCommitTestNode struct {
	authority *Authority
	domains   map[string]*walOnlyTestDomain
	failApply atomic.Bool
}

type postCommitTestLink struct {
	mu     sync.Mutex
	client *cluster.RPCClient
}

// Two actual weighted voters communicate through authenticated TCP/WebSocket
// RPC. Counters observe only accepted, echoed nonempty ReadID/empty Append
// replies in the remote handler, never a synthetic fast-path counter. RAM
// domains make no claim about native DB or physical durability qualifications.
type postCommitTestCluster struct {
	ctx      context.Context
	nodes    map[string]*postCommitTestNode
	servers  map[string]*httptest.Server
	rpc      map[string]*cluster.RPCServer
	links    map[string]*postCommitTestLink
	reads    map[string]*atomic.Uint64
	attempts map[string]*atomic.Uint64
	reject   map[string]*atomic.Bool
}

func newPostCommitTestCluster(t *testing.T) *postCommitTestCluster {
	return newPostCommitTestClusterWithEligiblePeer(t, false)
}

func newPostCommitTestClusterWithEligiblePeer(t *testing.T, eligible bool) *postCommitTestCluster {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	f := &postCommitTestCluster{ctx: ctx, nodes: map[string]*postCommitTestNode{}, servers: map[string]*httptest.Server{},
		rpc: map[string]*cluster.RPCServer{}, links: map[string]*postCommitTestLink{}, reads: map[string]*atomic.Uint64{}, attempts: map[string]*atomic.Uint64{}, reject: map[string]*atomic.Bool{}}
	t.Cleanup(func() {
		cancel()
		for _, n := range f.nodes {
			if err := n.authority.Close(); err != nil {
				t.Error(err)
			}
		}
		for _, link := range f.links {
			link.mu.Lock()
			if link.client != nil {
				_ = link.client.Close()
			}
			link.mu.Unlock()
		}
		for id, rpc := range f.rpc {
			stop, done := context.WithTimeout(context.Background(), time.Second)
			_ = rpc.Close(stop)
			done()
			f.servers[id].Close()
		}
	})
	root := t.TempDir()
	keys := map[string]cluster.Identity{}
	members := []raft.Member{{ID: "a", Weight: 1, Priority: 10}, {ID: "b", Weight: 1, Priority: 0}}
	if eligible {
		members[1].Priority = 1
	}
	for _, m := range members {
		id := m.ID
		f.reads[id], f.reject[id] = &atomic.Uint64{}, &atomic.Bool{}
		f.attempts[id] = &atomic.Uint64{}
		keys[id+"-ak"] = cluster.Identity{Principal: id, SecretAccessKey: postCommitTestSecret + id, Roles: []string{"meta"}}
		a, err := Open(Config{Directory: filepath.Join(root, id), ClusterID: "post-commit-authority", NodeID: id,
			PeerNodeID: "raft:post-commit", Incarnation: "post-commit-generation", Epoch: 7, Role: Follower, Weighted: true, ReplicationTimeout: 300 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		n := &postCommitTestNode{authority: a, domains: map[string]*walOnlyTestDomain{}}
		f.nodes[id] = n
		for _, domain := range []string{"alpha", "beta"} {
			d := &walOnlyTestDomain{}
			n.domains[domain] = d
			if err := a.Register(domain, func(ctx context.Context, seq uint64, payload []byte) error {
				if n.failApply.Load() {
					return errors.New("post-commit fixture native Apply failure")
				}
				return d.apply(ctx, seq, payload)
			}); err != nil {
				t.Fatal(err)
			}
			if err := a.RegisterWatermark(domain, d.watermark); err != nil {
				t.Fatal(err)
			}
			if err := a.RegisterSnapshotParticipant(domain, d.participant()); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, m := range members {
		id := m.ID
		rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "post-commit-authority", NodeID: "meta", Keys: keys,
			Handler: func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
				var q raft.Request
				read := method == "authority.raft" && json.Unmarshal(raw, &q) == nil && q.Operation == "append" && q.ReadID != "" && len(q.Entries) == 0
				if read {
					f.attempts[p.ID].Add(1)
				}
				if f.reject[p.ID].Load() {
					return nil, cluster.Error(cluster.CodeUnavailable, "controlled peer rejection")
				}
				result, err := f.nodes[id].authority.HandleRPC(ctx, p, method, raw)
				if err == nil && read {
					if response, ok := result.(raft.Response); ok && response.Success && response.ReadID == q.ReadID {
						f.reads[p.ID].Add(1)
					}
				}
				return result, err
			}})
		if err != nil {
			t.Fatal(err)
		}
		f.rpc[id], f.servers[id] = rpc, httptest.NewServer(rpc)
		for _, other := range members {
			if other.ID != id {
				f.links[id+":"+other.ID] = &postCommitTestLink{}
			}
		}
	}
	for _, m := range members {
		id := m.ID
		cfg := raft.Config{Directory: filepath.Join(root, id, "raft"), ClusterID: "post-commit", NodeID: id, Members: members,
			ElectionTimeout: 300 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
			Call: func(ctx context.Context, target string, q raft.Request) (raft.Response, error) {
				return f.call(ctx, id, target, q)
			}}
		if eligible && id == "b" {
			// Eligible for the explicit higher-term Append, but a remains the
			// deterministic initial fixture leader.
			cfg.ElectionTimeout = 5 * time.Second
		}
		if err := raft.Initialize(cfg); err != nil {
			t.Fatal(err)
		}
		if err := f.nodes[id].authority.StartWeightedRaft(ctx, cfg, func(context.Context, Status) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	postCommitWait(t, ctx, func() bool { return f.nodes["a"].authority.Status().Active }, "weighted activation")
	return f
}

func (f *postCommitTestCluster) call(ctx context.Context, from, target string, q raft.Request) (raft.Response, error) {
	link := f.links[from+":"+target]
	link.mu.Lock()
	defer link.mu.Unlock()
	if link.client == nil {
		client, err := cluster.DialRPC(ctx, f.servers[target].URL, cluster.RPCClientConfig{ClusterID: "post-commit-authority", NodeID: "meta",
			AccessKeyID: from + "-ak", SecretAccessKey: postCommitTestSecret + from})
		if err != nil {
			return raft.Response{}, err
		}
		link.client = client
	}
	var response raft.Response
	err := link.client.Call(ctx, "authority.raft", q, &response)
	if err != nil {
		// Quorum cancellation does not close the multiplexed live transport.
		select {
		case <-link.client.Done():
			link.client = nil
		default:
		}
	}
	return response, err
}

func postCommitWait(t *testing.T, ctx context.Context, condition func() bool, boundary string) {
	t.Helper()
	for !condition() {
		select {
		case <-ctx.Done():
			t.Fatalf("%s: %v", boundary, ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func postCommitPrepare(value string) PrepareFunc {
	return func(_ context.Context, seq uint64) ([]byte, error) {
		return json.Marshal(walOnlyTestValue{Sequence: seq, Value: value})
	}
}

func (f *postCommitTestCluster) transact(t *testing.T, domain string) *PostCommitProof {
	t.Helper()
	a := f.nodes["a"].authority
	result, proof, err := a.TransactWithPostCommitProof(f.ctx, domain, postCommitPrepare(domain))
	if err != nil || proof == nil {
		t.Fatalf("successful exact proposal did not supply proof: result=%+v proof=%t err=%v", result, proof != nil, err)
	}
	if got := f.nodes["a"].domains[domain].state(); got.Sequence != result.Sequence {
		t.Fatalf("proposal returned before local Apply: sequence=%d applied=%d", result.Sequence, got.Sequence)
	}
	t.Cleanup(proof.Revoke)
	return proof
}

func TestPostCommitProofRevocationAndMintCancellationRequireFreshReadQuorum(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	for _, kind := range []string{"copied-wrapper", "mint-context-ended", "background-explicit-revoke"} {
		t.Run(kind, func(t *testing.T) {
			mintCtx, cancel := context.WithCancel(f.ctx)
			defer cancel()
			if kind == "background-explicit-revoke" {
				mintCtx = context.Background()
			}
			_, proof, err := a.TransactWithPostCommitProof(mintCtx, "alpha", postCommitPrepare(kind))
			if err != nil || proof == nil {
				t.Fatalf("mint: proof=%t err=%v", proof != nil, err)
			}
			defer proof.Revoke()
			switch kind {
			case "copied-wrapper":
				copyOfProof := *proof
				copyOfProof.Revoke()
				copyOfProof.Revoke()
			case "mint-context-ended":
				cancel()
			case "background-explicit-revoke":
				if proof.state.mintDone != nil {
					t.Fatal("background operation was assigned a fabricated expiry")
				}
				proof.Revoke()
			}
			before := f.reads["a"].Load()
			if err := a.ViewAfterCommit(f.ctx, proof, func(Status) error { return nil }); err != nil {
				t.Fatal(err)
			}
			if f.reads["a"].Load() <= before {
				t.Fatal("ended mint lifetime or shared revocation skipped a fresh read quorum")
			}
		})
	}
	var nilProof *PostCommitProof
	nilProof.Revoke()
	(&PostCommitProof{}).Revoke()
}

func TestPostCommitProofRevokedWhileWaitingForAdmissionUsesFreshQuorum(t *testing.T) {
	for _, kind := range []string{"authority-gate", "apply-lock"} {
		t.Run(kind, func(t *testing.T) {
			f := newPostCommitTestCluster(t)
			a := f.nodes["a"].authority
			proof := f.transact(t, "alpha")
			var unlock func()
			if kind == "authority-gate" {
				if err := a.acquire(f.ctx); err != nil {
					t.Fatal(err)
				}
				unlock = a.release
			} else {
				a.raftApplyMu.Lock()
				unlock = a.raftApplyMu.Unlock
			}
			var once sync.Once
			release := func() { once.Do(unlock) }
			defer release()
			before := f.reads["a"].Load()
			result := make(chan error, 1)
			go func() { result <- a.ViewAfterCommit(f.ctx, proof, func(Status) error { return nil }) }()
			postCommitWait(t, f.ctx, func() bool {
				return proof.state.consumed.Load() && (kind == "authority-gate" || len(a.gate) == 0)
			}, "post-commit attempt waiting on the held admission lock")
			select {
			case err := <-result:
				t.Fatalf("attempt bypassed the held admission lock: %v", err)
			default:
			}
			// This is the scope-finish window: the proof was already taken, but
			// it has not yet reached its locked validation/callback boundary.
			proof.Revoke()
			release()
			if err := <-result; err != nil {
				t.Fatal(err)
			}
			if f.reads["a"].Load() <= before {
				t.Fatal("revocation during admission wait failed to force a real read quorum")
			}
		})
	}
}

func TestPostCommitProofRevokeDoesNotCancelAlreadyAdmittedCallback(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	proof := f.transact(t, "alpha")
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	finish := func() { once.Do(func() { close(release) }) }
	defer finish()
	before := f.reads["a"].Load()
	result := make(chan error, 1)
	go func() {
		result <- a.ViewAfterCommit(f.ctx, proof, func(Status) error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-f.ctx.Done():
				return f.ctx.Err()
			}
		})
	}()
	select {
	case <-entered:
	case <-f.ctx.Done():
		t.Fatal("post-commit callback did not enter")
	}
	revoked := make(chan struct{})
	go func() { proof.Revoke(); close(revoked) }()
	select {
	case <-revoked:
	case <-f.ctx.Done():
		t.Fatal("Revoke waited for an already admitted callback")
	}
	select {
	case err := <-result:
		t.Fatalf("Revoke canceled or finished the admitted callback: %v", err)
	default:
	}
	finish()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if f.reads["a"].Load() != before {
		t.Fatal("already admitted exact proof unexpectedly ran another read quorum")
	}
}

func TestPostCommitProofAvoidsExactlyOneRealReadQuorum(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	proof := f.transact(t, "alpha")
	before := f.reads["a"].Load()
	if err := a.ViewBarrier(f.ctx, func(Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if f.reads["a"].Load() <= before {
		t.Fatal("ordinary view lacked an actual successful remote ReadID/empty Append")
	}
	before = f.reads["a"].Load()
	called := 0
	if err := a.ViewAfterCommit(f.ctx, proof, func(s Status) error {
		called++
		if s.Applied != 1 || f.nodes["a"].domains["alpha"].state().Sequence != 1 {
			t.Fatal("post-commit view was not the applied cut")
		}
		// Callback owns its status snapshot; it cannot poison the private proof
		// or the Authority's applied-domain map.
		s.DomainApplied["alpha"] = 999
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if called != 1 || f.reads["a"].Load() != before || a.Status().DomainApplied["alpha"] != 1 {
		t.Fatal("exact proof repeated a read quorum or aliased mutable status")
	}
	if err := a.ViewAfterCommit(f.ctx, proof, func(Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if f.reads["a"].Load() <= before {
		t.Fatal("consumed proof skipped a second read quorum")
	}
}

func TestPostCommitProofCopiedWrapperHasOnlyOneConcurrentUse(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	proof := f.transact(t, "alpha")
	copyOfProof := *proof
	before := f.reads["a"].Load()
	start := make(chan struct{})
	errorsOut := make(chan error, 2)
	var called atomic.Uint64
	for _, p := range []*PostCommitProof{proof, &copyOfProof} {
		go func(p *PostCommitProof) {
			<-start
			errorsOut <- a.ViewAfterCommit(f.ctx, p, func(Status) error { called.Add(1); return nil })
		}(p)
	}
	close(start)
	for range 2 {
		if err := <-errorsOut; err != nil {
			t.Fatal(err)
		}
	}
	if called.Load() != 2 || f.reads["a"].Load() <= before {
		t.Fatal("copying or concurrent use reused one proof twice")
	}
}

func TestPostCommitProofChangedCutAndInvalidScopeRequireReadQuorum(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	for _, kind := range []string{"nil", "zero", "other-authority", "application-tail", "snapshot"} {
		t.Run(kind, func(t *testing.T) {
			proof := f.transact(t, "alpha")
			switch kind {
			case "nil":
				proof = nil
			case "zero":
				proof = &PostCommitProof{}
			case "other-authority":
				other := newPostCommitTestCluster(t)
				proof = other.transact(t, "alpha")
			case "application-tail":
				if _, err := a.Transact(f.ctx, "beta", postCommitPrepare("interleaved")); err != nil {
					t.Fatal(err)
				}
			case "snapshot":
				if _, err := a.CreateLocalSnapshot(f.ctx); err != nil {
					t.Fatal(err)
				}
			}
			before := f.reads["a"].Load()
			if err := a.ViewAfterCommit(f.ctx, proof, func(s Status) error {
				if s.Applied != a.Status().Applied {
					t.Fatal("fallback view used an obsolete application cut")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if f.reads["a"].Load() <= before {
				t.Fatal("changed cut or foreign proof skipped its fresh read quorum")
			}
		})
	}
}

func TestPostCommitProofFailedAttemptConsumesAndReleasesOwnership(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	for _, kind := range []string{"nil-callback", "callback-error", "callback-panic", "canceled"} {
		t.Run(kind, func(t *testing.T) {
			proof := f.transact(t, "alpha")
			before := f.reads["a"].Load()
			sentinel := errors.New("post-commit callback failure")
			switch kind {
			case "nil-callback":
				if err := a.ViewAfterCommit(f.ctx, proof, nil); err == nil {
					t.Fatal("nil callback accepted")
				}
			case "callback-error":
				if err := a.ViewAfterCommit(f.ctx, proof, func(Status) error { return sentinel }); !errors.Is(err, sentinel) {
					t.Fatalf("callback error lost: %v", err)
				}
			case "callback-panic":
				func() {
					defer func() {
						if got := recover(); got != sentinel {
							t.Errorf("callback panic changed: %v", got)
						}
					}()
					_ = a.ViewAfterCommit(f.ctx, proof, func(Status) error { panic(sentinel) })
					t.Error("callback panic was swallowed")
				}()
			case "canceled":
				ctx, cancel := context.WithCancel(f.ctx)
				cancel()
				if err := a.ViewAfterCommit(ctx, proof, func(Status) error { t.Error("canceled callback ran"); return nil }); !errors.Is(err, context.Canceled) {
					t.Fatalf("cancellation lost: %v", err)
				}
			}
			if f.reads["a"].Load() != before {
				t.Fatal("eligible failed attempt unexpectedly ran a read quorum")
			}
			if err := a.ViewAfterCommit(f.ctx, proof, func(Status) error { return nil }); err != nil {
				t.Fatal(err)
			}
			if f.reads["a"].Load() <= before {
				t.Fatal("failed attempt retained its bypass or failed to return a lock")
			}
		})
	}
}

func TestPostCommitProofRefusesFencedClosedOrNewTermRuntime(t *testing.T) {
	for _, kind := range []string{"migration-fence", "closed", "term", "native-failure"} {
		t.Run(kind, func(t *testing.T) {
			f := newPostCommitTestClusterWithEligiblePeer(t, kind == "term")
			a := f.nodes["a"].authority
			proof := f.transact(t, "alpha")
			want := ErrNotLeader
			switch kind {
			case "migration-fence":
				s := a.Status()
				fence := testMigrationFence()
				fence.Destination = MigrationEngine{Engine: EngineWeightedRaft, Version: EngineVersionV1}
				fence.Source = migrationCutFromStatus(s, consensusEngine{ID: EngineWeightedRaft, Version: EngineVersionV1})
				if err := a.InstallMigrationFence(f.ctx, fence); err != nil {
					t.Fatal(err)
				}
				want = ErrMigrationFenced
			case "closed":
				if err := a.Close(); err != nil {
					t.Fatal(err)
				}
				want = ErrClosed
			case "term":
				v := a.RaftStatus()
				response, err := f.call(f.ctx, "b", "a", raft.Request{Operation: "append", ClusterID: "post-commit", NodeID: "b",
					ConfigHash: v.ConfigHash, Term: v.Term + 1, PrevLogIndex: v.Last, PrevLogTerm: v.Term, LeaderCommit: v.Commit})
				if err != nil || response.Term <= v.Term || a.Status().Active {
					t.Fatalf("real higher-term Append did not retire old leader: response=%+v err=%v", response, err)
				}
			case "native-failure":
				f.nodes["a"].failApply.Store(true)
				if _, _, err := a.TransactWithPostCommitProof(f.ctx, "alpha", postCommitPrepare("failed-native")); !errors.Is(err, ErrIndeterminate) {
					t.Fatalf("native Apply failure did not fail closed: %v", err)
				}
				if a.RaftStatus().Error == "" {
					t.Fatal("failed native Apply lost the engine failure reason")
				}
			}
			if err := a.ViewAfterCommit(f.ctx, proof, func(Status) error { t.Error("retired runtime callback ran"); return nil }); !errors.Is(err, want) {
				t.Fatalf("retired runtime error=%v want=%v", err, want)
			}
		})
	}
}

func TestPostCommitProofIsNeverMintedForFailedProposal(t *testing.T) {
	for _, kind := range []string{"prepare", "quorum", "native-apply", "canceled"} {
		t.Run(kind, func(t *testing.T) {
			f := newPostCommitTestCluster(t)
			a := f.nodes["a"].authority
			ctx := f.ctx
			prepare := postCommitPrepare("new-command")
			want := ErrIndeterminate
			switch kind {
			case "prepare":
				want = errors.New("prepare rejected")
				prepare = func(context.Context, uint64) ([]byte, error) { return nil, want }
			case "quorum":
				f.reject["a"].Store(true)
			case "native-apply":
				f.nodes["a"].failApply.Store(true)
			case "canceled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
				want = context.Canceled
			}
			result, proof, err := a.TransactWithPostCommitProof(ctx, "alpha", prepare)
			if err == nil || !errors.Is(err, want) || proof != nil || result != (Result{}) {
				t.Fatalf("failed transaction supplied success/proof: result=%+v proof=%t err=%v want=%v", result, proof != nil, err, want)
			}
		})
	}
}

func TestPostCommitProofCannotSkipUncommittedSameTermRaftTail(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	proof := f.transact(t, "alpha")
	s, before := a.Status(), a.RaftStatus()
	payload, err := postCommitPrepare("uncommitted-tail")(f.ctx, s.Last+1)
	if err != nil {
		t.Fatal(err)
	}
	entry := Entry{Sequence: s.Last + 1, Epoch: s.Epoch, Incarnation: s.Incarnation, Domain: "alpha", Payload: payload, Previous: s.HeadHash}
	entry.Hash = entryHash(entry)
	command, err := encodeLegacyCommand(entry)
	if err != nil {
		t.Fatal(err)
	}
	f.reject["a"].Store(true)
	proposalCtx, cancel := context.WithTimeout(f.ctx, 80*time.Millisecond)
	_, err = a.raft.engine.ProposeInTermProof(proposalCtx, before.Term, command)
	cancel()
	after := a.RaftStatus()
	if err == nil || !errors.Is(err, raft.ErrIndeterminate) || after.Term != before.Term || after.Last != before.Last+1 ||
		after.Commit != before.Commit || after.Applied != before.Applied || after.Last <= after.Commit || !a.Status().Active || a.Status().HeadHash != s.HeadHash {
		t.Fatalf("fixture did not preserve a same-term unresolved tail with unchanged active application cut: before=%+v after=%+v err=%v", before, after, err)
	}
	beforeAttempts := f.attempts["a"].Load()
	viewCtx, stop := context.WithTimeout(f.ctx, 100*time.Millisecond)
	defer stop()
	called := false
	err = a.ViewAfterCommit(viewCtx, proof, func(Status) error { called = true; return nil })
	if err == nil || called || f.attempts["a"].Load() <= beforeAttempts {
		t.Fatalf("old application cut bypassed the unresolved Raft tail or omitted fresh quorum: called=%t err=%v", called, err)
	}
}

func TestPostCommitProofCannotAdmitReopenedAuthorityWithoutRuntime(t *testing.T) {
	f := newPostCommitTestCluster(t)
	a := f.nodes["a"].authority
	proof := f.transact(t, "alpha")
	cfg, before := a.cfg, a.journalStatus()
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := reopened.journalStatus(); got.Last != before.Last || got.HeadHash != before.HeadHash || got.Applied != before.Applied {
		t.Fatal("ordinary same-directory Open did not retain the committed application cut")
	}
	// This narrowly proves old proof cannot activate/admit an ordinarily
	// reopened, not-yet-started runtime. Active foreign-instance fallback is
	// independently covered by the authenticated ReadID case above.
	err = reopened.ViewAfterCommit(f.ctx, proof, func(Status) error { t.Error("old runtime proof admitted reopened Authority"); return nil })
	if !errors.Is(err, ErrNotReady) {
		t.Fatalf("reopened Authority bypassed its original startup admission: %v", err)
	}
}

func TestPostCommitProofHashiCorpKeepsOriginalTransactionAndView(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := hashicorpMarkerConfig(t, filepath.Join(t.TempDir(), "authority"))
	cfg.Hashicorp.Bind, cfg.Hashicorp.Advertise, cfg.Hashicorp.Members[0].Address = address, address, address
	cfg.Hashicorp.Heartbeat, cfg.Hashicorp.Election, cfg.Hashicorp.LeaderLease = 100*time.Millisecond, 100*time.Millisecond, 50*time.Millisecond
	cfg.Hashicorp.Logger = hclog.NewNullLogger()
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	d := &walOnlyTestDomain{}
	if err := a.Register("alpha", d.apply); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("alpha", d.watermark); err != nil {
		t.Fatal(err)
	}
	if err := a.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	postCommitWait(t, ctx, func() bool { return a.Status().Active }, "HashiCorp activation")
	result, proof, err := a.TransactWithPostCommitProof(ctx, "alpha", postCommitPrepare("hashicorp"))
	if err != nil || proof != nil || result.Sequence != 1 || d.state().Sequence != 1 {
		t.Fatalf("HashiCorp transaction contract changed: result=%+v proof=%t err=%v", result, proof != nil, err)
	}
	if err := a.ViewAfterCommit(ctx, proof, func(s Status) error {
		if s.Applied != result.Sequence {
			t.Fatal("HashiCorp fallback view did not see completed Apply")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

type postCommitExchangePeer struct{ target *Authority }

func (p postCommitExchangePeer) Call(ctx context.Context, q Request) (Response, error) {
	return p.target.Exchange(ctx, q)
}

// Paired compatibility uses the real persisted Exchange state machine with a
// direct peer adapter. It is not authenticated-network or failover evidence.
func TestPostCommitProofPairedKeepsOriginalTransactionAndView(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	root := t.TempDir()
	a, err := Open(Config{Directory: filepath.Join(root, "a"), ClusterID: "paired-proof", NodeID: "a", PeerNodeID: "b",
		Incarnation: "paired-proof-generation", Epoch: 1, Role: Leader, ReplicationTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	b, err := Open(Config{Directory: filepath.Join(root, "b"), ClusterID: "paired-proof", NodeID: "b", PeerNodeID: "a",
		Incarnation: "paired-proof-generation", Epoch: 1, Role: Follower, ReplicationTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	da, db := &walOnlyTestDomain{}, &walOnlyTestDomain{}
	for node, d := range map[*Authority]*walOnlyTestDomain{a: da, b: db} {
		if err := node.Register("alpha", d.apply); err != nil {
			t.Fatal(err)
		}
		if err := node.RegisterWatermark("alpha", d.watermark); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.SetPeer(postCommitExchangePeer{b}); err != nil {
		t.Fatal(err)
	}
	if err := b.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Activate(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	result, proof, err := a.TransactWithPostCommitProof(ctx, "alpha", postCommitPrepare("paired"))
	if err != nil || proof != nil || result.Sequence != 1 || da.state().Sequence != 1 || db.state().Sequence != 1 {
		t.Fatalf("paired transaction contract changed: result=%+v proof=%t err=%v", result, proof != nil, err)
	}
	if err := a.ViewAfterCommit(ctx, proof, func(s Status) error {
		if s.Applied != result.Sequence {
			t.Fatal("paired fallback view did not see completed Apply")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
