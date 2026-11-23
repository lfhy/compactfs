//go:build linux

package hashicorpraft

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func proposalTestNode(t *testing.T, hooks Hooks) *Node {
	t.Helper()
	addr := testTCPAddr(t)
	node, err := Open(Options{
		Dir:              t.TempDir(),
		ClusterID:        "proposal-test-cluster",
		NodeID:           "node-1",
		PeerNodeID:       "raft:proposal-test-cluster",
		Incarnation:      "incarnation-1",
		Epoch:            7,
		GroupID:          "proposal-test-group",
		Generation:       1,
		Bind:             addr,
		Members:          []Member{{ID: "node-1", Address: addr}},
		HeartbeatTimeout: 100 * time.Millisecond,
		ElectionTimeout:  100 * time.Millisecond,
		LeaderLease:      50 * time.Millisecond,
		CommitTimeout:    10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Start(t.Context(), hooks); err != nil {
		_ = node.Close()
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for node.Status().State != "Leader" {
		if time.Now().After(deadline) {
			_ = node.Close()
			t.Fatalf("leader election timeout: %+v", node.Status())
		}
		time.Sleep(10 * time.Millisecond)
	}
	return node
}

func TestClassifyProposalFutureError(t *testing.T) {
	cases := []struct {
		name         string
		err          error
		want         []error
		notWant      error
		wantIndeterm bool
	}{
		{
			name: "shutdown", err: raft.ErrRaftShutdown,
			want: []error{ErrClosed, ErrIndeterminate}, wantIndeterm: true,
		},
		{
			name: "leadership lost", err: raft.ErrLeadershipLost,
			want: []error{ErrLeadershipLost, ErrIndeterminate}, wantIndeterm: true,
		},
		{
			name: "aborted by restore", err: raft.ErrAbortedByRestore,
			want: []error{ErrAbortedByRestore}, notWant: ErrIndeterminate,
		},
		{
			name: "enqueue timeout", err: raft.ErrEnqueueTimeout,
			want: []error{ErrEnqueueTimeout}, notWant: ErrIndeterminate,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyProposalFutureError(tc.err)
			for _, want := range tc.want {
				if !errors.Is(got, want) {
					t.Fatalf("err=%v does not wrap %v", got, want)
				}
			}
			if tc.notWant != nil && errors.Is(got, tc.notWant) {
				t.Fatalf("err=%v unexpectedly wraps %v", got, tc.notWant)
			}
			if errors.Is(got, ErrIndeterminate) != tc.wantIndeterm {
				t.Fatalf("err=%v ErrIndeterminate=%v, want %v",
					got, errors.Is(got, ErrIndeterminate), tc.wantIndeterm)
			}
		})
	}
}

func TestProposeShutdownReturnsIndeterminateWithoutHanging(t *testing.T) {
	var enteredOnce sync.Once
	entered := make(chan struct{})
	node := proposalTestNode(t, Hooks{
		Apply: func(ctx context.Context, _ *raft.Log) any {
			enteredOnce.Do(func() { close(entered) })
			<-ctx.Done()
			return ctx.Err()
		},
		Capture: func(context.Context) ([]byte, error) { return []byte("state"), nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error { return nil },
	})
	result := make(chan error, 1)
	go func() {
		_, err := node.Propose(context.Background(), []byte("blocked"))
		result <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		_ = node.Close()
		t.Fatal("apply callback was not reached")
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := node.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	select {
	case err := <-result:
		if !errors.Is(err, ErrIndeterminate) {
			t.Fatalf("proposal during shutdown err=%v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ProposeInTerm hung across shutdown")
	}
	if _, err := node.Propose(context.Background(), []byte("after-close")); !errors.Is(err, ErrClosed) {
		t.Fatalf("proposal after shutdown err=%v", err)
	}
}

func TestProposeCommittedApplyFailure(t *testing.T) {
	applyErr := errors.New("application rejected committed command")
	node := proposalTestNode(t, Hooks{
		Apply:   func(context.Context, *raft.Log) any { return applyErr },
		Capture: func(context.Context) ([]byte, error) { return []byte("state"), nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error { return nil },
	})
	defer func() { _ = node.Close() }()
	expectedTerm := node.Status().Term
	proposal, err := node.ProposeInTerm(t.Context(), expectedTerm, []byte("committed"))
	if err == nil {
		t.Fatal("committed apply failure was reported as success")
	}
	for _, want := range []error{ErrCommitted, ErrIndeterminate, applyErr} {
		if !errors.Is(err, want) {
			t.Fatalf("err=%v does not wrap %v", err, want)
		}
	}
	if proposal.Index == 0 || proposal.Term != expectedTerm {
		t.Fatalf("proposal=%+v, expected term=%d", proposal, expectedTerm)
	}
	if !strings.Contains(err.Error(), "application rejected committed command") {
		t.Fatalf("original apply error lost: %v", err)
	}
}

func TestRunningRejectsPoisonedFSM(t *testing.T) {
	restoreErr := errors.New("restore left a partial image")
	node := proposalTestNode(t, Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return []byte("state"), nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error { return restoreErr },
	})
	defer func() { _ = node.Close() }()
	node.mu.Lock()
	fsm := node.fsm
	node.mu.Unlock()
	if fsm == nil {
		t.Fatal("started node has no FSM")
	}
	meta := snapshotMetaForIdentity(node.Identity(), "leader", 100, node.Status().Term)
	encoded, err := encodeSnapshot(meta, []byte("partial-image"))
	if err != nil {
		t.Fatal(err)
	}
	if err := fsm.Restore(io.NopCloser(bytes.NewReader(encoded))); !errors.Is(err, ErrFSMPoisoned) ||
		!errors.Is(err, restoreErr) {
		t.Fatalf("restore failure err=%v", err)
	}
	if _, err := node.Propose(t.Context(), []byte("rejected")); !errors.Is(err, ErrFSMPoisoned) {
		t.Fatalf("proposal through poisoned FSM err=%v", err)
	}
	if err := node.Snapshot(t.Context()); !errors.Is(err, ErrFSMPoisoned) {
		t.Fatalf("snapshot through poisoned FSM err=%v", err)
	}
}
