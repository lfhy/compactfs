//go:build linux

package hashicorpraft

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func TestProposeContextCancellationIsIndeterminate(t *testing.T) {
	addr := testTCPAddr(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseApply := func() { releaseOnce.Do(func() { close(release) }) }
	var enteredOnce bool
	node, err := Open(Options{
		Dir: t.TempDir(), ClusterID: "cluster", NodeID: "node", PeerNodeID: "raft:cluster",
		Incarnation: "incarnation-1", Epoch: 7, GroupID: "group-1", Generation: 1,
		Bind: addr, Members: []Member{{ID: "node", Address: addr}},
		HeartbeatTimeout: 100 * time.Millisecond,
		ElectionTimeout:  100 * time.Millisecond,
		LeaderLease:      50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = node.Close() }()
	started := node.Start(context.Background(), Hooks{
		Apply: func(ctx context.Context, _ *raft.Log) any {
			if !enteredOnce {
				enteredOnce = true
				close(entered)
			}
			<-release
			return "applied"
		},
		Capture: func(context.Context) ([]byte, error) { return []byte("state"), nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error { return nil },
	})
	if err != nil {
		t.Fatal(started)
	}
	defer releaseApply()
	deadline := time.Now().Add(10 * time.Second)
	for node.Status().State != "Leader" {
		if time.Now().After(deadline) {
			t.Fatalf("leader election timeout: %+v", node.Status())
		}
		time.Sleep(10 * time.Millisecond)
	}

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := node.ProposeInTerm(ctx, node.Status().Term, []byte("blocked"))
		result <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("apply callback was not reached")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || !errors.Is(err, ErrIndeterminate) {
			t.Fatalf("canceled proposal err=%v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("canceled proposal did not return")
	}
	releaseApply()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	if err := node.Shutdown(shutdownCtx); err != nil {
		t.Fatal(err)
	}
}
