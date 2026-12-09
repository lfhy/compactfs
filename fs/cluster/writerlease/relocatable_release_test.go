package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

// TestRelocatableReleaseKeepsDomainEpoch proves the fusion primitive: one
// exact record can be released at a later Authority sequence without consuming
// the writerlease epoch, so the next ordinary event still uses s.epoch+1. The
// record owner/epoch and current fence are still checked.
func TestRelocatableReleaseKeepsDomainEpoch(t *testing.T) {
	m := stageLeaseManager()
	a := m.state.leases["a"]
	payload, err := RelocatableReleasePayload(a)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.apply(context.Background(), 11, payload); err != nil {
		t.Fatalf("relocatable release: %v", err)
	}
	state := m.SnapshotState()
	if state.Epoch != 4 || state.Fence != 2 || state.Applied != 11 {
		t.Fatalf("relocatable release consumed epoch/fence: %+v", state)
	}
	if len(state.Leases) != 1 || state.Leases[0].ID != "b" {
		t.Fatalf("relocatable release removed the wrong records: %+v", state.Leases)
	}
	// A following ordinary acquire must still use the untouched epoch 5.
	record := stageLeaseRecord("c", 3, 5)
	acquire := event{Version: eventVersion, Operation: "acquire", Fence: 2, Epoch: 5, Record: record}
	if err := m.apply(context.Background(), 12, stageLeasePayload(t, acquire)); err != nil {
		t.Fatalf("ordinary acquire after relocatable release: %v", err)
	}
	if got := m.SnapshotState(); got.Epoch != 5 || got.Applied != 12 || len(got.Leases) != 2 {
		t.Fatalf("state after acquire: %+v", got)
	}
	// Replaying the already-applied release is an idempotent no-op.
	if err := m.apply(context.Background(), 11, payload); err != nil {
		t.Fatalf("replay: %v", err)
	}
	if got := m.SnapshotState(); got.Epoch != 5 || got.Applied != 12 || len(got.Leases) != 2 {
		t.Fatalf("replay changed state: %+v", got)
	}
	if got := m.state.leases["b"].Epoch; got != 4 {
		t.Fatalf("surviving lease epoch changed: %d", got)
	}
}

func TestRelocatableReleaseRejectsNonExactRecord(t *testing.T) {
	for _, test := range []struct {
		name  string
		edit  func(*event)
		apply bool
	}{
		{"wrong-record-epoch", func(e *event) { e.Record.Epoch++ }, true},
		{"wrong-record-fence", func(e *event) { e.Record.Fence = 3 }, true},
		{"different-owner", func(e *event) { e.Record.WriterID = "other" }, true},
		{"missing-lease", func(e *event) { e.Record.ID = "missing" }, true},
		{"event-epoch-consumed", func(e *event) { e.Epoch = 5 }, false},
		{"wrong-operation", func(e *event) { e.Operation = "acquire" }, false},
		{"zero-fence", func(e *event) { e.Fence, e.Record.Fence = 0, 0 }, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := stageLeaseManager()
			before := m.SnapshotState()
			e := event{Version: relocatableReleaseVersion, Operation: "release",
				Fence: 2, Record: m.state.leases["a"]}
			test.edit(&e)
			err := m.apply(context.Background(), 11, stageLeasePayload(t, e))
			if err == nil {
				t.Fatal("accepted a non-exact relocatable release")
			}
			if !errors.Is(err, ErrStale) && test.apply {
				t.Fatalf("exact-token failure is not ErrStale: %v", err)
			}
			requireStageLeaseState(t, m, before)
		})
	}
}

func TestRelocatableReleaseEncoderRequiresExactToken(t *testing.T) {
	record := stageLeaseRecord("a", 1, 3)
	for _, edit := range []func(*Record){
		func(r *Record) { r.ID = "" },
		func(r *Record) { r.Epoch = 0 },
		func(r *Record) { r.Fence = 0 },
	} {
		broken := record
		edit(&broken)
		if _, err := RelocatableReleasePayload(broken); !errors.Is(err, ErrInvalid) {
			t.Fatalf("encoder accepted an incomplete token: %v", err)
		}
	}
	payload, err := RelocatableReleasePayload(record)
	if err != nil {
		t.Fatal(err)
	}
	var decoded event
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Version != relocatableReleaseVersion || decoded.Operation != "release" || decoded.Epoch != 0 || decoded.Fence != record.Fence {
		t.Fatalf("encoded event: %+v", decoded)
	}
	if decoded.Record.ID != record.ID || decoded.Record.Epoch != record.Epoch {
		t.Fatalf("encoded record: %+v", decoded.Record)
	}
	if !time.Now().Before(decoded.Record.Expires) {
		t.Fatalf("encoder dropped the expiry: %v", decoded.Record.Expires)
	}
}
