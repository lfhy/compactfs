package clustermeta

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestFailoverPersistsFenceThenProvisionAndResumesSameTransition(t *testing.T) {
	directory := t.TempDir()
	command := filepath.Join(directory, "replace-standby")
	log := filepath.Join(directory, "operations")
	if err := os.WriteFile(command, []byte("#!/bin/sh\nprintf 'provision:%s:%s\\n' \"$CPFS_FAILOVER_ID\" \"$CPFS_FAILOVER_FENCE_ID\" >> \"$1\"\nif [ ! -f \"$1.once\" ]; then touch \"$1.once\"; exit 1; fi\n"), 0700); err != nil {
		t.Fatal(err)
	}
	healthy := false
	var order []string
	var promoted FailoverTransition
	cfg := FailoverConfig{StatePath: filepath.Join(directory, "supervisor.db"), ClusterID: "cluster", ReplicaID: "b", OldLeaderID: "a", NewPeerID: "a", Epoch: 1,
		FenceCommand: []string{"/external/poweroff", "a"}, ProvisionCommand: []string{command, log}, FailureTimeout: time.Nanosecond,
		Probe: func(context.Context) error {
			if healthy {
				return nil
			}
			return errors.New("partition")
		},
		StopReplica: func(context.Context) error { order = append(order, "stop"); return nil },
		Promote: func(_ context.Context, s FailoverTransition) (FenceProof, error) {
			order = append(order, "fence")
			promoted = s
			return FenceProof{ID: "executed-proof", TransitionID: s.ID, OldLeaderID: "a", Command: s.FenceCommand, Success: true}, nil
		},
		StartLeader: func(_ context.Context, s FailoverTransition) error {
			order = append(order, "recover-gates-activate")
			if s.FenceID != "executed-proof" {
				t.Fatal("leader started without fence")
			}
			return nil
		},
	}
	c, err := NewFailoverController(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	// An unavailable network alone produces only a durable intent.
	for range 2 {
		if done, err := c.Step(ctx); done || err != nil {
			t.Fatalf("detect: %t %v", done, err)
		}
	}
	if len(order) != 0 || c.State().Phase != "fencing" {
		t.Fatal("network failure bypassed fencing")
	}
	if done, err := c.Step(ctx); done || err != nil {
		t.Fatal(done, err)
	}
	if !reflect.DeepEqual(order, []string{"stop", "fence"}) {
		t.Fatal(order)
	}
	if done, err := c.Step(ctx); done || err == nil {
		t.Fatal("replacement failure must keep leader stopped")
	}
	transition := c.State()
	if transition.Phase != "provisioning" || transition.ID == "" || transition.ID != promoted.ID || transition.LastError == "" {
		t.Fatal(transition)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// Crash recovery retries provisioning with the original ID and fence proof.
	c, err = NewFailoverController(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if done, err := c.Step(ctx); done || err != nil {
		t.Fatal(done, err)
	}
	if done, err := c.Step(ctx); !done || err != nil {
		t.Fatal(done, err)
	}
	if !reflect.DeepEqual(order, []string{"stop", "fence", "recover-gates-activate"}) {
		t.Fatal(order)
	}
	body, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Fields(string(body))
	if len(lines) != 2 || lines[0] != lines[1] || !strings.Contains(lines[0], transition.ID+":executed-proof") {
		t.Fatalf("provision idempotency context: %s", body)
	}
	if c.State().Epoch != 2 || c.State().Phase != "serving" {
		t.Fatal(c.State())
	}
}

func TestFailoverRefusesFailedFenceAndNoopCommands(t *testing.T) {
	directory := t.TempDir()
	starts := 0
	cfg := FailoverConfig{StatePath: filepath.Join(directory, "state.db"), ClusterID: "c", ReplicaID: "b", OldLeaderID: "a", NewPeerID: "a", Epoch: 1, FenceCommand: []string{"fencer"}, ProvisionCommand: []string{"provisioner"}, FailureTimeout: time.Nanosecond,
		Probe: func(context.Context) error { return errors.New("down") }, StopReplica: func(context.Context) error { return nil }, Promote: func(context.Context, FailoverTransition) (FenceProof, error) {
			return FenceProof{ID: "unexecuted", OldLeaderID: "a", Command: []string{"fencer"}}, nil
		}, StartLeader: func(context.Context, FailoverTransition) error { starts++; return nil }}
	for _, command := range [][]string{nil, {"sh", "-c", "fence"}, {"/bin/true"}, {"echo", "done"}} {
		invalid := cfg
		invalid.FenceCommand = command
		if controller, err := NewFailoverController(invalid); err == nil {
			controller.Close()
			t.Fatalf("accepted fence %v", command)
		}
	}
	c, err := NewFailoverController(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for range 2 {
		_, _ = c.Step(context.Background())
	}
	if _, err := c.Step(context.Background()); !errors.Is(err, ErrFenceRequired) {
		t.Fatalf("failed proof: %v", err)
	}
	if starts != 0 || c.State().Phase != "fencing" {
		t.Fatal("failed fence activated leader")
	}
}

func TestFailoverHealthyProbeResetsFailureWindow(t *testing.T) {
	down := true
	cfg := FailoverConfig{StatePath: filepath.Join(t.TempDir(), "state.db"), ClusterID: "c", ReplicaID: "b", OldLeaderID: "a", NewPeerID: "a", Epoch: 1, FenceCommand: []string{"fencer"}, ProvisionCommand: []string{"provisioner"}, FailureTimeout: time.Hour,
		Probe: func(context.Context) error {
			if down {
				return errors.New("unreachable")
			}
			return nil
		}, StopReplica: func(context.Context) error { t.Fatal("fenced healthy peer"); return nil }, Promote: func(context.Context, FailoverTransition) (FenceProof, error) { return FenceProof{}, nil }, StartLeader: func(context.Context, FailoverTransition) error { return nil }}
	c, err := NewFailoverController(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, _ = c.Step(context.Background())
	if c.State().FailedSince.IsZero() {
		t.Fatal("failure timer missing")
	}
	down = false
	_, _ = c.Step(context.Background())
	if !c.State().FailedSince.IsZero() || c.State().Phase != "monitoring" {
		t.Fatal(c.State())
	}
}

func TestAutomaticPromotionPassesDurableTransitionToRealFencer(t *testing.T) {
	root := t.TempDir()
	command := filepath.Join(root, "fence-replica")
	output := filepath.Join(root, "identity")
	if err := os.WriteFile(command, []byte("#!/bin/sh\nprintf '%s:%s:%s' \"$CPFS_FAILOVER_ID\" \"$CPFS_FAILOVER_EPOCH\" \"$CPFS_FAILOVER_INCARNATION\" > \"$1\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	a, err := Open(Config{Directory: filepath.Join(root, "wal"), ClusterID: "c", NodeID: "b", PeerNodeID: "a", Epoch: 1, Incarnation: "old", Role: Follower})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	transition := FailoverTransition{ID: "durable-transition", ClusterID: "c", ReplicaID: "b", OldLeaderID: "a", NewPeerID: "a", Epoch: 2, Incarnation: "new"}
	proof, err := a.Promote(WithFailoverTransition(context.Background(), transition), PromoteOptions{FenceCommand: []string{command, output}, OldLeaderID: "a", NewPeerNodeID: "a", Epoch: 2, Incarnation: "new"})
	if err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(output)
	if err != nil || string(body) != "durable-transition:2:new" {
		t.Fatalf("fencer identity: %s %v", body, err)
	}
	if proof.TransitionID != transition.ID || !proof.Success {
		t.Fatal(proof)
	}
}
