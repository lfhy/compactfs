package hashicorpraft

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

func TestStartupReplayLogsScopeOwnsExpiresAndReturnsNoPartial(t *testing.T) {
	store, err := raftstore.Open(filepath.Join(t.TempDir(), "raft.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := store.StoreLogs([]*raft.Log{{Index: 1, Term: 2, Type: raft.LogCommand, Data: []byte("owned")}, {Index: 2, Term: 2, Type: raft.LogBarrier}}); err != nil {
		t.Fatal(err)
	}
	limits := raftstore.ObservationLimits{Records: 10, Bytes: 4096}
	ctx, revoke := startupReplayContext(t.Context(), store)
	defer revoke()
	logs, present, err := StartupReplayLogs(ctx, 1, 2, limits)
	if err != nil || !present || len(logs) != 2 {
		t.Fatalf("logs=%+v present=%v err=%v", logs, present, err)
	}
	logs[0].Data[0]++
	again, _, err := StartupReplayLogs(ctx, 1, 2, limits)
	if err != nil || string(again[0].Data) != "owned" {
		t.Fatalf("owner alias: %+v %v", again, err)
	}
	if logs, present, err := StartupReplayLogs(ctx, 1, 3, limits); logs != nil || !present || !errors.Is(err, raft.ErrLogNotFound) {
		t.Fatalf("missing=%+v %v %v", logs, present, err)
	}
	hard := raftstore.ObservationLimits{Records: raftstore.MaxObservationRecords, Bytes: raftstore.MaxObservationBytes}
	// The exact hard record bound is admitted (and reaches the actual missing
	// third log), while one more record is rejected before scanning/copying.
	if logs, present, err := StartupReplayLogs(ctx, 1, raftstore.MaxObservationRecords, hard); logs != nil || !present || !errors.Is(err, raft.ErrLogNotFound) {
		t.Fatalf("exact hard bound=%+v %v %v", logs, present, err)
	}
	if logs, present, err := StartupReplayLogs(ctx, 1, raftstore.MaxObservationRecords+1, hard); logs != nil || !present || !errors.Is(err, raftstore.ErrObservationLimit) {
		t.Fatalf("over hard bound=%+v %v %v", logs, present, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if logs, _, err := StartupReplayLogs(canceled, 1, 2, limits); logs != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel=%+v %v", logs, err)
	}
	revoke()
	for _, outside := range []context.Context{ctx, context.Background()} {
		if logs, present, err := StartupReplayLogs(outside, 1, 2, limits); logs != nil || present || err != nil {
			t.Fatalf("outside=%+v %v %v", logs, present, err)
		}
	}
}
