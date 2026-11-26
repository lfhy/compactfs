package writerlease

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

// This regression uses only the original Register/Apply API, a real lease
// manager, and an actual single-voter HashiCorp runtime. The injected Apply
// error represents a native result which cannot advance the Authority/FSM
// applied marker. It is same-process restart evidence, not power-loss proof.
func TestHashiCorpLeaseOrdinaryApplyReplayAfterCommittedPending(t *testing.T) {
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
	cfg := authority.Config{Directory: directory, ClusterID: "lease-ordinary-replay", NodeID: "meta",
		PeerNodeID: "raft:lease-ordinary-replay", Incarnation: "generation", Epoch: 1,
		Role: authority.Leader, Engine: authority.EngineHashiCorpRaft, EngineVersion: authority.EngineVersionV1,
		ReplicationTimeout: 2 * time.Second,
		Hashicorp: &authority.HashicorpConfig{GroupID: "lease-ordinary-replay", Generation: 1,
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
	injected := errors.New("after real lease Apply, before Authority applied persistence")
	if err := first.Register(Domain, func(call context.Context, sequence uint64, payload []byte) error {
		if err := original.apply(call, sequence, payload); err != nil {
			return err
		}
		var command event
		if err := json.Unmarshal(payload, &command); err != nil {
			return err
		}
		if command.Operation == "acquire" {
			decided, decidedSequence = command, sequence
			return injected
		}
		return nil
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
				t.Fatalf("HashiCorp repeated lease Apply prevented activation: status=%+v", a.Status())
			case <-tick.C:
			}
		}
	}
	if err := first.StartHashiCorpRaft(ctx, activate); err != nil {
		t.Fatal(err)
	}
	waitActive(first)
	if _, err := original.FenceAll(ctx, "seed before pending acquire"); err != nil {
		t.Fatal(err)
	}
	if _, err := original.Acquire(ctx, leaseRequest("ordinary-pending", 73, 0, 100)); err == nil {
		t.Fatal("failed ordinary Apply returned a successful writer lease")
	}
	if status := first.Status(); status.Last != 2 || status.Committed != 2 || status.Applied != 1 || !status.Pending {
		t.Fatalf("ordinary Apply error did not preserve committed/pending WAL: %+v", status)
	}
	if got := original.SnapshotState(); got.Applied != 2 || got.Epoch != 2 || got.Fence != 1 || len(got.Leases) != 1 {
		t.Fatalf("fixture did not complete the actual lease Apply: %+v", got)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	// Close joins the callback before its captured command is inspected.
	if decidedSequence != 2 || decided.Operation != "acquire" || decided.Record.ID != "ordinary-pending" {
		t.Fatalf("unexpected real lease command: seq=%d event=%+v", decidedSequence, decided)
	}
	var entry authority.Entry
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
			t.Errorf("raw WAL lost committed/pending decision: %+v", disk)
		}
		bucket := tx.Bucket([]byte("authority-raft-fsm-v1"))
		if bucket == nil {
			return errors.New("missing actual FSM watermark bucket")
		}
		var marker struct {
			Sequence uint64 `json:"sequence"`
		}
		if err := json.Unmarshal(bucket.Get([]byte("watermark")), &marker); err != nil {
			return err
		}
		if marker.Sequence != 1 {
			t.Errorf("failed command advanced actual FSM marker: %d", marker.Sequence)
		}
		_, last := tx.Bucket([]byte("authority-entries-v1")).Cursor().Last()
		if err := json.Unmarshal(last, &entry); err != nil {
			return err
		}
		if entry.Sequence != 2 || entry.Decision != "commit" || entry.Domain != Domain {
			t.Errorf("unexpected durable command: %+v", entry)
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
	// Retain the public FSM hook before starting consensus for the forged
	// sequence/hash test below; the actual recovery uses the normal runtime.
	hooks, err := reopened.RaftFSMHooks()
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.StartHashiCorpRaft(ctx, activate); err != nil {
		t.Fatal(err)
	}
	waitActive(reopened)
	want := SnapshotState{Version: snapshotVersion, Leases: []Record{decided.Record}, Fence: decided.Fence, Epoch: decided.Epoch, Applied: decidedSequence}
	if got := recovered.SnapshotState(); !reflect.DeepEqual(got, want) {
		t.Fatalf("repeated Apply changed token, epoch, fence or watermark: got=%+v want=%+v", got, want)
	}
	if err := recovered.Validate(ctx, decided.Record); err != nil {
		t.Fatalf("recovered token was rejected: %v", err)
	}
	if status := reopened.Status(); status.Pending || status.Applied != 2 || status.Committed != 2 || status.DomainApplied[Domain] != 2 {
		t.Fatalf("recovered Authority watermarks incomplete: %+v", status)
	}
	// A validly hashed different body at the old sequence must be rejected by
	// Authority before the manager's trusted already-applied shortcut.
	forged := decided
	forged.Record.ID = "forged-different-body"
	entry.Payload, err = json.Marshal(forged)
	if err != nil {
		t.Fatal(err)
	}
	entry.Hash, entry.Decision = "", ""
	hashInput, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	sum := xxh3.Hash128(hashInput).Bytes()
	entry.Hash = hex.EncodeToString(sum[:])
	command, err := authority.EncodeCommand(entry)
	if err != nil {
		t.Fatal(err)
	}
	result := hooks.Apply(ctx, &hraft.Log{Index: 100, Term: 1, Type: hraft.LogCommand, Data: command})
	if err, ok := result.(error); !ok || !errors.Is(err, authority.ErrDiverged) {
		t.Fatalf("different body at applied sequence bypassed Authority hash check: %v", result)
	}
	if got := recovered.SnapshotState(); !reflect.DeepEqual(got, want) {
		t.Fatalf("forged old sequence changed recovered lease: %+v", got)
	}
	// The manager still validates the event's basic version before its trusted
	// retry skip, and zero is never an already-applied Authority sequence.
	badVersion := decided
	badVersion.Version = -1
	badPayload, _ := json.Marshal(badVersion)
	if err := recovered.apply(ctx, decidedSequence, badPayload); err == nil {
		t.Fatal("replay shortcut accepted an invalid event version")
	}
	goodPayload, _ := json.Marshal(decided)
	if err := recovered.apply(ctx, 0, goodPayload); err == nil {
		t.Fatal("replay shortcut accepted zero sequence")
	}
}
