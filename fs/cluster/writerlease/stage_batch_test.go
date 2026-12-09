package writerlease

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	bolt "go.etcd.io/bbolt"
)

func stageBatchCommands(t *testing.T, events ...event) []authority.BatchCommand {
	t.Helper()
	commands := make([]authority.BatchCommand, len(events))
	for i, e := range events {
		commands[i] = authority.BatchCommand{Sequence: 11 + uint64(i), Payload: stageLeasePayload(t, e)}
	}
	return commands
}

func stageMixedBatch(t *testing.T) ([]authority.BatchCommand, Record) {
	t.Helper()
	a, b := stageLeaseRecord("a", 1, 3), stageLeaseRecord("b", 2, 4)
	renewed := b
	renewed.Epoch, renewed.Expires = 6, b.Expires.Add(time.Minute)
	c, d := stageLeaseRecord("c", 1, 7), stageLeaseRecord("d", 99, 10)
	d.Fence = 3
	return stageBatchCommands(t,
		event{Version: 1, Operation: "release", Fence: 2, Epoch: 5, Record: a},
		event{Version: 1, Operation: "renew", Fence: 2, Epoch: 6, Record: renewed},
		event{Version: 1, Operation: "acquire", Fence: 2, Epoch: 7, Record: c},
		event{Version: 2, Operation: "revoke", Fence: 2, Epoch: 8, Targets: []Record{renewed, c}, Reason: "cleanup"},
		event{Version: 1, Operation: "fence", Fence: 3, Epoch: 9},
		event{Version: 1, Operation: "acquire", Fence: 3, Epoch: 10, Record: d}), d
}

func TestStageBatchAppliesRelocatableReleases(t *testing.T) {
	m := stageLeaseManager()
	a, b := m.state.leases["a"], m.state.leases["b"]
	first, err := RelocatableReleasePayload(a)
	if err != nil {
		t.Fatal(err)
	}
	second, err := RelocatableReleasePayload(b)
	if err != nil {
		t.Fatal(err)
	}
	staged, err := m.stageBatchApply(t.Context(), []authority.BatchCommand{
		{Sequence: 11, Payload: first},
		{Sequence: 12, Payload: second},
	})
	if err != nil {
		t.Fatal(err)
	}
	staged.Publish()
	state := m.SnapshotState()
	if state.Epoch != 4 || state.Fence != 2 || state.Applied != 12 || len(state.Leases) != 0 {
		t.Fatalf("batch relocatable release state=%+v", state)
	}
}

func TestStageBatchPublishAndDiscardOwnOneCompletePrivateState(t *testing.T) {
	for _, publish := range []bool{false, true} {
		t.Run(fmt.Sprint(publish), func(t *testing.T) {
			m := stageLeaseManager()
			before := m.SnapshotState()
			commands, last := stageMixedBatch(t)
			ctx, cancel := context.WithCancel(t.Context())
			cancel() // committed FSM Apply must still finish.
			staged, err := m.stageBatchApply(ctx, commands)
			if err != nil {
				t.Fatal(err)
			}
			if m.state.applied != before.Applied || m.state.fence != before.Fence || m.state.epoch != before.Epoch ||
				len(m.state.leases) != len(before.Leases) || m.state.leases["a"] != before.Leases[0] || m.state.leases["b"] != before.Leases[1] {
				staged.Discard()
				t.Fatal("batch staging changed the visible state before journal durability")
			}
			if m.mu.TryRLock() {
				m.mu.RUnlock()
				staged.Discard()
				t.Fatal("batch staging did not retain exclusive publication ownership")
			}
			if publish {
				// The callback owns decoded state, not the borrowed input slice.
				for i := range commands {
					commands[i].Sequence = 1
					clear(commands[i].Payload)
				}
				staged.Publish()
				requireStageLeaseState(t, m, SnapshotState{Version: snapshotVersion, Fence: 3, Epoch: 10,
					Applied: 16, Leases: []Record{last}})
			} else {
				staged.Discard()
				requireStageLeaseState(t, m, before)
			}
		})
	}
}

func TestStageBatchLaterFailureDoesNotPublishItsValidEarlierPrefix(t *testing.T) {
	for _, edit := range []func([]authority.BatchCommand){
		func(commands []authority.BatchCommand) { commands[1].Payload = []byte(`{"version":99}`) },
		func(commands []authority.BatchCommand) {
			bad := stageLeaseRecord("overlap", 2, 6)
			commands[1].Payload = stageLeasePayload(t, event{Version: 1, Operation: "acquire", Fence: 2, Epoch: 6, Record: bad})
		},
		func(commands []authority.BatchCommand) { commands[1].Sequence++ },
		func(commands []authority.BatchCommand) { commands[0].Sequence = 0 },
		func(commands []authority.BatchCommand) { commands[0].Sequence = 10 },
	} {
		m := stageLeaseManager()
		before := m.SnapshotState()
		commands, _ := stageMixedBatch(t)
		edit(commands)
		staged, err := m.stageBatchApply(t.Context(), commands)
		if err == nil {
			staged.Discard()
			t.Fatal("invalid batch accepted")
		}
		if staged.Publish != nil || staged.Discard != nil {
			t.Fatal("failed batch unexpectedly lent publication ownership")
		}
		requireStageLeaseState(t, m, before)
	}
}

func TestStageBatchBoundsAndInterveningOtherDomainSequences(t *testing.T) {
	m := stageLeaseManager()
	m.max = 66
	before := m.SnapshotState()
	for _, count := range []int{0, MaxAcquireBatch + 1} {
		if _, err := m.stageBatchApply(t.Context(), make([]authority.BatchCommand, count)); !errors.Is(err, ErrInvalid) {
			t.Fatalf("batch length %d was not rejected: %v", count, err)
		}
		requireStageLeaseState(t, m, before)
	}
	commands := make([]authority.BatchCommand, MaxAcquireBatch)
	for i := range commands {
		record := stageLeaseRecord(fmt.Sprintf("batch-%02d", i), 100+uint64(i), 5+uint64(i))
		commands[i] = authority.BatchCommand{Sequence: 100 + uint64(i),
			Payload: stageLeasePayload(t, event{Version: 1, Operation: "acquire", Fence: 2, Epoch: record.Epoch, Record: record})}
	}
	staged, err := m.stageBatchApply(t.Context(), commands)
	if err != nil {
		t.Fatal(err)
	}
	staged.Publish()
	if got := m.SnapshotState(); len(got.Leases) != 66 || got.Applied != 163 || got.Epoch != 68 {
		t.Fatalf("bounded range lost a command or rejected other-domain gap: %+v", got)
	}
}

func TestStageBatchRealJournalRollbackDiscardsEveryPrivateChange(t *testing.T) {
	db, err := bolt.Open(filepath.Join(t.TempDir(), "batch.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	m := stageLeaseManager()
	before := m.SnapshotState()
	commands, _ := stageMixedBatch(t)
	staged, err := m.stageBatchApply(t.Context(), commands)
	if err != nil {
		t.Fatal(err)
	}
	injected := errors.New("rollback entire lease batch")
	err = db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucket([]byte("journal"))
		if err != nil {
			return err
		}
		for i, command := range commands {
			if err := bucket.Put([]byte{byte(i)}, command.Payload); err != nil {
				return err
			}
		}
		return injected
	})
	staged.Discard()
	if !errors.Is(err, injected) {
		t.Fatalf("expected actual bbolt rollback: %v", err)
	}
	requireStageLeaseState(t, m, before)
	if err := db.View(func(tx *bolt.Tx) error {
		if tx.Bucket([]byte("journal")) != nil {
			t.Error("rolled back batch became durable")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
