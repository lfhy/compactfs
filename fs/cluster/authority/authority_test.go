package authority_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
)

const secret = "0123456789abcdef0123456789abcdef"

type authorityFixture struct {
	leader, follower             *cm.Authority
	leaderEngine, followerEngine *replica.Engine
	leaderBase, followerBase     meta.Engine
	peer                         *cm.RPCPeer
	server                       *cluster.RPCServer
	http                         *httptest.Server
	root                         string
}

func configs(root string) (cm.Config, cm.Config) {
	return cm.Config{Directory: filepath.Join(root, "a-wal"), ClusterID: "cluster", NodeID: "a", PeerNodeID: "b", Incarnation: "inc-1", Epoch: 1, Role: cm.Leader, ReplicationTimeout: time.Second}, cm.Config{Directory: filepath.Join(root, "b-wal"), ClusterID: "cluster", NodeID: "b", PeerNodeID: "a", Incarnation: "inc-1", Epoch: 1, Role: cm.Follower, ReplicationTimeout: time.Second}
}
func fixture(t *testing.T, root string) *authorityFixture {
	t.Helper()
	ca, cb := configs(root)
	a, err := cm.Open(ca)
	if err != nil {
		t.Fatal(err)
	}
	b, err := cm.Open(cb)
	if err != nil {
		t.Fatal(err)
	}
	ab, err := meta.OpenBolt(filepath.Join(root, "a.db"), meta.BoltOptions{SyncPolicy: meta.SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	bb, err := meta.OpenBolt(filepath.Join(root, "b.db"), meta.BoltOptions{SyncPolicy: meta.SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	ae, err := replica.NewEngine(ab, a, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	be, err := replica.NewEngine(bb, b, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	server, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "cluster", NodeID: "meta", Keys: map[string]cluster.Identity{"replica": {Principal: "a", SecretAccessKey: secret, Roles: []string{"meta"}}}, Handler: b.HandleRPC, MaxMessageBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	h := httptest.NewServer(server)
	peer, err := cm.NewRPCPeer(h.URL, cluster.RPCClientConfig{ClusterID: "cluster", NodeID: "meta", AccessKeyID: "replica", SecretAccessKey: secret})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.SetPeer(peer); err != nil {
		t.Fatal(err)
	}
	f := &authorityFixture{leader: a, follower: b, leaderEngine: ae, followerEngine: be, leaderBase: ab, followerBase: bb, peer: peer, server: server, http: h, root: root}
	if err := b.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	return f
}
func (f *authorityFixture) activate(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := f.leader.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.leader.Activate(ctx, func(context.Context, cm.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
}
func (f *authorityFixture) close() {
	_ = f.peer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = f.server.Close(ctx)
	f.http.Close()
	_ = f.leaderEngine.Close()
	_ = f.followerEngine.Close()
	_ = f.leader.Close()
	_ = f.follower.Close()
}
func put(engine meta.Engine, key, value string) error {
	return engine.Update(context.Background(), func(tx meta.Tx) error { return tx.Put([]byte("values"), []byte(key), []byte(value)) })
}
func value(t *testing.T, engine meta.Engine, key string) string {
	t.Helper()
	var value []byte
	err := engine.View(context.Background(), func(tx meta.ReadTx) error {
		var err error
		value, err = tx.Get([]byte("values"), []byte(key))
		return err
	})
	if errors.Is(err, meta.ErrNotFound) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	return string(value)
}
func TestTwoNodeDurableOrderingAndConcurrentPreparation(t *testing.T) {
	f := fixture(t, t.TempDir())
	defer f.close()
	f.activate(t)
	const n = 24
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := put(f.leaderEngine, fmt.Sprint(i), fmt.Sprint(i*i)); err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	for i := 0; i < n; i++ {
		if got := value(t, f.followerBase, fmt.Sprint(i)); got != fmt.Sprint(i*i) {
			t.Fatalf("follower %d=%q", i, got)
		}
	}
	s := f.leader.Status()
	if s.Applied != n || s.Committed != n || s.DomainApplied["namespace"] != n {
		t.Fatal(s)
	}
	seq, err := meta.ReadReplicatedSequence(context.Background(), f.followerBase, "namespace")
	if err != nil || seq != n {
		t.Fatalf("native marker %d %v", seq, err)
	}
	if err := f.follower.Check(context.Background()); !errors.Is(err, cm.ErrNotLeader) {
		t.Fatalf("follower exposed service: %v", err)
	}
}

type faultPeer struct {
	base      cm.Peer
	operation string
	before    bool
	once      sync.Once
}

type alteredProofPeer struct {
	base      cm.Peer
	operation string
	change    func(*cm.Status)
}

func (p alteredProofPeer) Call(ctx context.Context, r cm.Request) (cm.Response, error) {
	v, err := p.base.Call(ctx, r)
	if err == nil && r.Operation == p.operation {
		p.change(&v.Status)
	}
	return v, err
}

func TestCommitRejectsStandbyAcknowledgementWithoutIdenticalDurablePrefix(t *testing.T) {
	for _, tc := range []struct {
		name, operation string
		change          func(*cm.Status)
	}{
		{"prepare-hash", "prepare", func(s *cm.Status) { s.HeadHash = "another-entry" }},
		{"prepare-sequence", "prepare", func(s *cm.Status) { s.Last-- }},
		{"decision-commit", "decide", func(s *cm.Status) { s.Committed-- }},
		{"decision-apply", "decide", func(s *cm.Status) { s.Applied-- }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := fixture(t, t.TempDir())
			defer f.close()
			if err := f.leader.SetPeer(alteredProofPeer{f.peer, tc.operation, tc.change}); err != nil {
				t.Fatal(err)
			}
			f.activate(t)
			if err := put(f.leaderEngine, "proof", "value"); !errors.Is(err, cm.ErrIndeterminate) {
				t.Fatalf("unproved commit acknowledged: %v", err)
			}
			if err := f.leader.Check(context.Background()); !errors.Is(err, cm.ErrNotReady) {
				t.Fatalf("indeterminate authority remained readable: %v", err)
			}
			if got := value(t, f.leaderBase, "proof"); got != "" {
				t.Fatal("leader applied unproved commit")
			}
			if err := f.leader.SetPeer(f.peer); err != nil {
				t.Fatal(err)
			}
			f.activate(t)
			want := ""
			if tc.operation == "decide" {
				want = "value"
			}
			if got := value(t, f.leaderBase, "proof"); got != want {
				t.Fatalf("recovery: got=%q want=%q", got, want)
			}
		})
	}
}

func TestGlobalJournalInterleavesNamespaceAndPlacementDomain(t *testing.T) {
	f := fixture(t, t.TempDir())
	defer f.close()
	for _, a := range []*cm.Authority{f.leader, f.follower} {
		if err := a.Register("placement-test", func(context.Context, uint64, []byte) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	f.activate(t)
	if err := put(f.leaderEngine, "first", "one"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.leader.Commit(context.Background(), "placement-test", []byte("object")); err != nil {
		t.Fatal(err)
	}
	if err := put(f.leaderEngine, "second", "two"); err != nil {
		t.Fatal(err)
	}
	if s := f.leader.Status(); s.Applied != 3 || s.DomainApplied["namespace"] != 3 || s.DomainApplied["placement-test"] != 2 {
		t.Fatal(s)
	}
	if err := f.leader.Deactivate(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.activate(t)
	if got := value(t, f.leaderBase, "second"); got != "two" {
		t.Fatal(got)
	}
}

func TestActivationRechecksStandbyIdentityAfterRecovery(t *testing.T) {
	for _, change := range []func(*cm.Status){
		func(s *cm.Status) { s.Epoch++ },
		func(s *cm.Status) { s.Incarnation = "different-incarnation" },
		func(s *cm.Status) { s.Role = cm.Leader },
	} {
		f := fixture(t, t.TempDir())
		if err := f.leader.Recover(context.Background()); err != nil {
			f.close()
			t.Fatal(err)
		}
		if err := f.leader.SetPeer(alteredProofPeer{f.peer, "status", change}); err != nil {
			f.close()
			t.Fatal(err)
		}
		called := false
		err := f.leader.Activate(context.Background(), func(context.Context, cm.Status) error { called = true; return nil })
		if !errors.Is(err, cm.ErrDiverged) || called || f.leader.Status().Active {
			f.close()
			t.Fatalf("activation accepted changed standby: %v gate=%t", err, called)
		}
		f.close()
	}
}

func (p *faultPeer) Call(ctx context.Context, r cm.Request) (cm.Response, error) {
	fail := false
	if r.Operation == p.operation {
		p.once.Do(func() { fail = true })
	}
	if fail && p.before {
		return cm.Response{}, errors.New("partition before delivery")
	}
	response, err := p.base.Call(ctx, r)
	if fail {
		return cm.Response{}, errors.New("ack lost after delivery")
	}
	return response, err
}
func TestPreparedPartitionIsNeverAppliedAndAbortsWithoutSeqReuse(t *testing.T) {
	f := fixture(t, t.TempDir())
	defer f.close()
	if err := f.leader.SetPeer(&faultPeer{base: f.peer, operation: "prepare"}); err != nil {
		t.Fatal(err)
	}
	f.activate(t)
	err := put(f.leaderEngine, "uncommitted", "value")
	if !errors.Is(err, cm.ErrIndeterminate) {
		t.Fatal(err)
	}
	if got := value(t, f.leaderBase, "uncommitted"); got != "" {
		t.Fatal("uncommitted leader state visible")
	}
	if got := value(t, f.followerBase, "uncommitted"); got != "" {
		t.Fatal("uncommitted follower state visible")
	}
	if err := f.leader.Check(context.Background()); !errors.Is(err, cm.ErrNotReady) {
		t.Fatal(err)
	}
	if err := f.leader.SetPeer(f.peer); err != nil {
		t.Fatal(err)
	}
	f.activate(t)
	if err := put(f.leaderEngine, "after", "value"); err != nil {
		t.Fatal(err)
	}
	if s := f.leader.Status(); s.Applied != 2 || s.DomainApplied["namespace"] != 2 {
		t.Fatal(s)
	}
}
func TestDecidedAckLossCrashRestartKeepsCommit(t *testing.T) {
	for _, before := range []bool{false, true} {
		t.Run(fmt.Sprint(before), func(t *testing.T) {
			root := t.TempDir()
			f := fixture(t, root)
			if err := f.leader.SetPeer(&faultPeer{base: f.peer, operation: "decide", before: before}); err != nil {
				t.Fatal(err)
			}
			f.activate(t)
			if err := put(f.leaderEngine, "decided", "retained"); !errors.Is(err, cm.ErrIndeterminate) {
				t.Fatal(err)
			}
			if f.leader.Status().Committed != 1 || f.leader.Status().Applied != 0 {
				t.Fatal(f.leader.Status())
			}
			if err := f.leaderEngine.View(context.Background(), func(meta.ReadTx) error { return nil }); !errors.Is(err, cm.ErrNotReady) {
				t.Fatal("indeterminate state admitted reads", err)
			}
			f.close()
			f = fixture(t, root)
			defer f.close()
			f.activate(t)
			if got := value(t, f.leaderBase, "decided"); got != "retained" {
				t.Fatalf("committed entry rolled back: %q", got)
			}
			if got := value(t, f.followerBase, "decided"); got != "retained" {
				t.Fatal(got)
			}
			// Replaying the same prefix cannot undo a later transaction.
			if err := put(f.leaderEngine, "decided", "newer"); err != nil {
				t.Fatal(err)
			}
			if err := f.leader.Deactivate(context.Background()); err != nil {
				t.Fatal(err)
			}
			f.activate(t)
			if got := value(t, f.leaderBase, "decided"); got != "newer" {
				t.Fatal("replay rolled back newer state")
			}
		})
	}
}
func TestReplicaRejectsBadSequenceAndIdentity(t *testing.T) {
	f := fixture(t, t.TempDir())
	defer f.close()
	f.activate(t)
	if err := put(f.leaderEngine, "one", "value"); err != nil {
		t.Fatal(err)
	}
	response, err := f.peer.Call(context.Background(), cm.Request{Operation: "fetch", ClusterID: "cluster", NodeID: "a", Epoch: 1, Incarnation: "inc-1", Sequence: 1})
	if err != nil {
		t.Fatal(err)
	}
	e := *response.Entry
	e.Sequence = 3
	e.Decision = ""
	_, err = f.peer.Call(context.Background(), cm.Request{Operation: "prepare", ClusterID: "cluster", NodeID: "a", Epoch: 1, Incarnation: "inc-1", Entry: &e})
	if err == nil {
		t.Fatal("bad sequence accepted")
	}
	_, err = f.follower.Exchange(context.Background(), cm.Request{Operation: "status", ClusterID: "other", NodeID: "a"})
	if !errors.Is(err, cm.ErrDiverged) {
		t.Fatal(err)
	}
}
func TestPromotionRequiresExecutedFenceAndStaysInactive(t *testing.T) {
	f := fixture(t, t.TempDir())
	defer f.close()
	f.activate(t)
	options := cm.PromoteOptions{OldLeaderID: "a", NewPeerNodeID: "c", Incarnation: "inc-2", Epoch: 2}
	if _, err := f.follower.Promote(context.Background(), options); !errors.Is(err, cm.ErrFenceRequired) {
		t.Fatal(err)
	}
	executable := filepath.Join(t.TempDir(), "fence-node")
	marker := filepath.Join(t.TempDir(), "fenced")
	if err := os.WriteFile(executable, []byte("#!/bin/sh\nprintf fenced > \"$1\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	options.FenceCommand = []string{executable, marker}
	proof, err := f.follower.Promote(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	if !proof.Success || proof.ID == "" {
		t.Fatal(proof)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal("fencer was not run")
	}
	if s := f.follower.Status(); s.Role != cm.Leader || s.Epoch != 2 || s.Active || s.Ready || s.FenceID != proof.ID {
		t.Fatal(s)
	}
	if err := f.follower.Activate(context.Background(), func(context.Context, cm.Status) error { return nil }); !errors.Is(err, cm.ErrNotReady) {
		t.Fatal("promotion silently became single-copy active", err)
	}
	if _, err := f.follower.FenceProof(proof.ID); err != nil {
		t.Fatal(err)
	}
}
