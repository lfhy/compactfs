package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

func preparedBatchManager(max int, now time.Time, held Record) (*Manager, *int) {
	reads := new(int)
	leases := make(map[string]Record)
	if held.ID != "" {
		leases[held.ID] = held
	}
	return &Manager{
		authority: new(authority.Authority),
		max:       max,
		now: func() time.Time {
			(*reads)++
			return now
		},
		state: state{leases: leases, fence: held.Fence, epoch: held.Epoch, applied: 9},
	}, reads
}

func preparedBatchRequest(id string, file uint64, start, end int64) Request {
	return Request{
		ID:          id,
		NamespaceID: "ns",
		FileID:      file,
		WriterID:    "writer",
		SessionID:   "session",
		HandleID:    "handle-" + id,
		Start:       start,
		End:         end,
		Exclusive:   true,
		TTL:         45 * time.Second,
	}
}

func TestPrepareAcquireBatchCumulativeEpochsAndApplyVisibility(t *testing.T) {
	held := stageLeaseRecord("held", 99, 4)
	now := held.Expires.Add(-time.Minute)
	m, reads := preparedBatchManager(8, now, held)
	requests := []Request{
		preparedBatchRequest("", 101, 0, 100),
		preparedBatchRequest("", 102, 0, 100),
		preparedBatchRequest("", 103, 0, 100),
	}
	input := append([]Request(nil), requests...)
	before := m.SnapshotState()

	plans, err := m.PrepareAcquireBatch(context.Background(), requests)
	if err != nil {
		t.Fatal(err)
	}
	if len(plans) != len(requests) || *reads != 1 {
		t.Fatalf("plans=%d clock reads=%d", len(plans), *reads)
	}
	if !reflect.DeepEqual(requests, input) {
		t.Fatal("prepared batch changed its caller-owned request slice")
	}
	ids := make(map[string]struct{}, len(plans))
	for index, plan := range plans {
		if plan == nil {
			t.Fatalf("plan %d is nil", index)
		}
		record := plan.Record()
		if record.ID == "" || record.FileID != requests[index].FileID || record.Epoch != held.Epoch+uint64(index)+1 ||
			record.Fence != held.Fence || !record.Expires.Equal(now.Add(requests[index].TTL)) {
			t.Fatalf("plan %d record=%+v", index, record)
		}
		if _, duplicate := ids[record.ID]; duplicate {
			t.Fatalf("duplicate generated ID %q", record.ID)
		}
		ids[record.ID] = struct{}{}
		if payload := plan.Payload(); payload != nil {
			t.Fatalf("unbound plan %d exposed payload %s", index, payload)
		}
	}
	if got := m.SnapshotState(); !reflect.DeepEqual(got, before) {
		t.Fatalf("prepare published visible state: got=%+v want=%+v", got, before)
	}

	commands := make([]authority.BatchCommand, len(plans))
	for index, plan := range plans {
		if err := plan.Bind(11 + uint64(index)); err != nil {
			t.Fatal(err)
		}
		if err := plan.Bind(11 + uint64(index)); err != nil {
			t.Fatalf("idempotent bind %d: %v", index, err)
		}
		payload := plan.Payload()
		if len(payload) == 0 {
			t.Fatalf("bound plan %d has no payload", index)
		}
		var event event
		if err := json.Unmarshal(payload, &event); err != nil || event.Epoch != plan.Record().Epoch {
			t.Fatalf("plan %d payload=%s event=%+v error=%v", index, payload, event, err)
		}
		commands[index] = authority.BatchCommand{Sequence: 11 + uint64(index), Payload: payload}
	}
	if err := plans[0].Bind(99); err == nil {
		t.Fatal("rebound prepared acquisition accepted a different sequence")
	}
	if got := m.SnapshotState(); !reflect.DeepEqual(got, before) {
		t.Fatalf("binding published visible state: got=%+v want=%+v", got, before)
	}

	staged, err := m.stageBatchApply(context.Background(), commands)
	if err != nil {
		t.Fatal(err)
	}
	// stageBatchApply owns visible-state publication until Publish or Discard.
	if m.state.epoch != before.Epoch || m.state.applied != before.Applied ||
		len(m.state.leases) != 1 || m.state.leases[held.ID] != held {
		staged.Discard()
		t.Fatal("batch staging changed visible lease state before Apply publication")
	}
	staged.Publish()
	got := m.SnapshotState()
	if got.Epoch != held.Epoch+uint64(len(plans)) || got.Applied != 13 || len(got.Leases) != len(plans)+1 {
		t.Fatalf("applied batch state=%+v", got)
	}
}

func TestPrepareAcquireBatchAggregateCapacityRejectsWithoutVisibleState(t *testing.T) {
	held := stageLeaseRecord("held", 99, 4)
	m, _ := preparedBatchManager(2, held.Expires.Add(-time.Minute), held)
	before := m.SnapshotState()
	requests := []Request{
		preparedBatchRequest("first", 1, 0, 100),
		preparedBatchRequest("second", 2, 0, 100),
	}
	plans, err := m.PrepareAcquireBatch(context.Background(), requests)
	if !errors.Is(err, ErrCapacity) || plans != nil {
		t.Fatalf("aggregate capacity plans=%+v error=%v", plans, err)
	}
	if got := m.SnapshotState(); !reflect.DeepEqual(got, before) {
		t.Fatalf("capacity refusal changed visible state: got=%+v want=%+v", got, before)
	}
}

func TestPrepareAcquireBatchRejectsConflictsAndDuplicateIDs(t *testing.T) {
	held := stageLeaseRecord("held", 7, 4)
	for _, test := range []struct {
		name     string
		requests []Request
		want     error
	}{
		{
			name:     "applied-conflict",
			requests: []Request{preparedBatchRequest("applied-conflict", 7, 50, 150)},
			want:     ErrConflict,
		},
		{
			name: "intra-batch-conflict",
			requests: []Request{
				preparedBatchRequest("batch-a", 8, 0, 100),
				preparedBatchRequest("batch-b", 8, 50, 150),
			},
			want: ErrConflict,
		},
		{
			name: "duplicate-id",
			requests: []Request{
				preparedBatchRequest("same", 8, 0, 100),
				preparedBatchRequest("same", 9, 0, 100),
			},
			want: ErrInvalid,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			m, _ := preparedBatchManager(8, held.Expires.Add(-time.Minute), held)
			before := m.SnapshotState()
			plans, err := m.PrepareAcquireBatch(context.Background(), test.requests)
			if !errors.Is(err, test.want) || plans != nil {
				t.Fatalf("plans=%+v error=%v want=%v", plans, err, test.want)
			}
			if got := m.SnapshotState(); !reflect.DeepEqual(got, before) {
				t.Fatalf("refusal changed visible state: got=%+v want=%+v", got, before)
			}
		})
	}
}
