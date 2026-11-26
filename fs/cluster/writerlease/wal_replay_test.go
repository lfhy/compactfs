package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	bolt "go.etcd.io/bbolt"
)

// This uses a real single-voter HashiCorp runtime and the actual lease manager.
// It is a same-process restart regression, not cross-host or power-loss proof.
func TestHashiCorpLeaseStageFailureRecoversPendingCommand(t *testing.T) {
	for _, lifecycleClose := range []bool{false, true} {
		name := "stage-error"
		if lifecycleClose {
			name = "lifecycle-close"
		}
		t.Run(name, func(t *testing.T) { testHashiCorpLeasePendingRecovery(t, lifecycleClose) })
	}
}

func testHashiCorpLeasePendingRecovery(t *testing.T, lifecycleClose bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	directory := filepath.Join(t.TempDir(), "authority")
	cfg := authority.Config{Directory: directory, ClusterID: "lease-stage-replay", NodeID: "meta",
		PeerNodeID: "raft:lease-stage-replay", Incarnation: "generation", Epoch: 1,
		Role: authority.Leader, Engine: authority.EngineHashiCorpRaft, EngineVersion: authority.EngineVersionV1,
		ReplicationTimeout: 2 * time.Second,
		Hashicorp: &authority.HashicorpConfig{GroupID: "lease-stage-replay", Generation: 1,
			Bind: address, Advertise: address, Members: []hashicorpraft.Member{{ID: "meta", Address: address}},
			Transport: leaseHashiCorpTransport(t, "meta"), Heartbeat: 100 * time.Millisecond,
			Election: 100 * time.Millisecond, LeaderLease: 50 * time.Millisecond}}
	first, err := authority.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = first.Close() })
	clock := newRatchetLeaseClock(newSystemLeaseTimeSource())
	original := &Manager{authority: first, max: 64, now: clock.Now, state: state{leases: make(map[string]Record)}}
	var decided event
	var decidedSequence uint64
	stageReady := make(chan struct{})
	if err := first.RegisterWALOnly(Domain, original.apply, func(call context.Context, sequence uint64, payload []byte) (authority.StagedApply, error) {
		staged, err := original.stageApply(call, sequence, payload)
		if err != nil {
			return staged, err
		}
		var command event
		if err := json.Unmarshal(payload, &command); err != nil {
			staged.Discard()
			return authority.StagedApply{}, err
		}
		if command.Operation != "acquire" {
			return staged, nil
		}
		decided, decidedSequence = command, sequence
		if lifecycleClose {
			close(stageReady)
			// Authority.Close runs outside this callback. Node shutdown cancels
			// its actual FSM lifecycle before waiting for the callback to return.
			<-call.Done()
			return staged, nil
		}
		// Explicit stage failure is distinct from actual lifecycle cancellation.
		return staged, context.Canceled
	}); err != nil {
		t.Fatal(err)
	}
	if err := first.RegisterWatermark(Domain, original.AppliedSequence); err != nil {
		t.Fatal(err)
	}
	if err := first.RegisterSnapshotParticipant(Domain, authority.SnapshotParticipant{Capture: original.CaptureSnapshot, Restore: original.RestoreSnapshot}); err != nil {
		t.Fatal(err)
	}
	activate := func(context.Context, authority.Status) error { return nil }
	if err := first.StartHashiCorpRaft(ctx, activate); err != nil {
		t.Fatal(err)
	}
	waitActive := func(a *authority.Authority) {
		t.Helper()
		deadline := time.NewTimer(3 * time.Second)
		defer deadline.Stop()
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for !a.Status().Active {
			select {
			case <-ctx.Done():
				t.Fatalf("HashiCorp lease runtime did not activate: %v status=%+v", ctx.Err(), a.Status())
			case <-deadline.C:
				t.Fatalf("HashiCorp pending lease replay did not activate: status=%+v", a.Status())
			case <-tick.C:
			}
		}
	}
	waitActive(first)
	if _, err := original.FenceAll(ctx, "seed before pending acquire"); err != nil {
		t.Fatal(err)
	}
	acquireDone := make(chan error, 1)
	go func() {
		_, err := original.Acquire(ctx, leaseRequest("pending-real-lease", 73, 0, 100))
		acquireDone <- err
	}()
	closed := false
	if lifecycleClose {
		select {
		case <-stageReady:
		case <-ctx.Done():
			t.Fatal("real lease stage was not reached")
		}
		closeDone := make(chan error, 1)
		go func() { closeDone <- first.Close() }()
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatal(err)
			}
			closed = true
		case <-ctx.Done():
			t.Fatal("actual lifecycle cancellation deadlocked staged lease shutdown")
		}
	}
	select {
	case err := <-acquireDone:
		if err == nil {
			t.Fatal("failed stage returned a successful writer lease")
		}
	case <-ctx.Done():
		t.Fatal("cancelled lease acquisition did not return")
	}
	pending := first.Status()
	if pending.Last != 2 || pending.Committed != 2 || pending.Applied != 1 || !pending.Pending {
		t.Fatalf("stage failure did not leave the valid durable pending command: %+v", pending)
	}
	if got := original.SnapshotState(); got.Applied != 1 || got.Epoch != 1 || got.Fence != 1 || len(got.Leases) != 0 {
		t.Fatalf("failed stage published an unconfirmed lease: %+v", got)
	}
	if !closed {
		if err := first.Close(); err != nil {
			t.Fatal(err)
		}
	}
	// Close joins the FSM callback before reading the captured event and WAL.
	if decidedSequence != 2 || decided.Operation != "acquire" || decided.Record.ID != "pending-real-lease" {
		t.Fatalf("unexpected real lease command: seq=%d event=%+v", decidedSequence, decided)
	}
	raw, err := bolt.Open(filepath.Join(directory, "authority.db"), 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	err = raw.View(func(tx *bolt.Tx) error {
		var disk authority.Status
		if err := json.Unmarshal(tx.Bucket([]byte("authority-state-v1")).Get([]byte("state")), &disk); err != nil {
			return err
		}
		if disk.Committed != 2 || disk.Applied != 1 || !disk.Pending {
			t.Errorf("raw WAL lost pending decision: %+v", disk)
		}
		bucket := tx.Bucket([]byte("authority-raft-fsm-v1"))
		if bucket == nil {
			return errors.New("missing actual FSM watermark bucket")
		}
		if value := bucket.Get([]byte("watermark")); len(value) != 0 {
			var marker struct {
				Sequence uint64 `json:"sequence"`
			}
			if err := json.Unmarshal(value, &marker); err != nil {
				return err
			}
			if marker.Sequence != 1 {
				t.Errorf("failed command advanced FSM marker: %d", marker.Sequence)
			}
		}
		return nil
	})
	closeErr := raw.Close()
	if err != nil {
		t.Fatal(err)
	}
	if closeErr != nil {
		t.Fatal(closeErr)
	}
	reopened, err := authority.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	recovered, err := New(reopened, 64)
	if err != nil {
		t.Fatal(err)
	}
	// Reconciliation applies the pending event before the actual upstream log
	// replays its still-unmarked command index. Both must complete exactly once.
	if err := reopened.StartHashiCorpRaft(ctx, activate); err != nil {
		t.Fatal(err)
	}
	waitActive(reopened)
	if got := recovered.SnapshotState(); got.Applied != decidedSequence || got.Epoch != decided.Epoch ||
		got.Fence != decided.Fence || !reflect.DeepEqual(got.Leases, []Record{decided.Record}) {
		t.Fatalf("pending command replay changed lease body or applied it twice: %+v want=%+v", got, decided)
	}
	if err := recovered.Validate(ctx, decided.Record); err != nil {
		t.Fatalf("recovered token rejected: %v", err)
	}
	if status := reopened.Status(); status.Pending || status.Applied != 2 || status.Committed != 2 || status.DomainApplied[Domain] != 2 {
		t.Fatalf("recovered Authority watermarks incomplete: %+v", status)
	}
	before := recovered.SnapshotState()
	// The fast staging entry point does not acquire the ordinary replay skip.
	if staged, err := recovered.stageApply(ctx, decidedSequence, stageLeasePayload(t, decided)); err == nil {
		staged.Discard()
		t.Fatal("fresh Stage accepted a duplicate event epoch")
	}
	requireStageLeaseState(t, recovered, before)
}
