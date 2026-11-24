package quota

import (
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestReconcilePreservesPendingCreateReservation(t *testing.T) {
	state := NewState(100, meta.Snapshot{})
	if err := state.BeginCreate(2, 60); err != nil {
		t.Fatal(err)
	}
	// This snapshot was taken before the create published inode 2. It must not
	// erase the already-admitted reservation.
	state.Reconcile(meta.Snapshot{Entries: map[uint64]meta.Entry{
		1: {Inode: 1, Kind: meta.KindDirectory},
	}})
	if got := state.UsageBytes(); got != 60 {
		t.Fatalf("usage after stale reconcile = %d, want 60", got)
	}
	if err := state.BeginCreate(3, 50); err == nil {
		t.Fatal("stale reconcile released pending create quota")
	}
	state.CommitCreate(2)
	if got := state.UsageBytes(); got != 60 {
		t.Fatalf("usage after commit = %d, want 60", got)
	}
}

func TestReconcileDoesNotDoubleCountPublishedPendingCreate(t *testing.T) {
	state := NewState(100, meta.Snapshot{})
	if err := state.BeginCreate(2, 60); err != nil {
		t.Fatal(err)
	}
	// A transaction may publish the inode before the caller commits the
	// reservation marker. The size is represented once, not twice.
	state.Reconcile(meta.Snapshot{Entries: map[uint64]meta.Entry{
		1: {Inode: 1, Kind: meta.KindDirectory},
		2: {Inode: 2, Kind: meta.KindFile, Size: 60},
	}})
	if got := state.UsageBytes(); got != 60 {
		t.Fatalf("usage after published reconcile = %d, want 60", got)
	}
	state.CommitCreate(2)
	if got := state.UsageBytes(); got != 60 {
		t.Fatalf("usage after published commit = %d, want 60", got)
	}
}

func TestAbortCreateReleasesOnlyItsReservation(t *testing.T) {
	state := NewState(100, meta.Snapshot{})
	if err := state.BeginCreate(2, 60); err != nil {
		t.Fatal(err)
	}
	if err := state.BeginCreate(3, 30); err != nil {
		t.Fatal(err)
	}
	state.AbortCreate(2)
	if got := state.UsageBytes(); got != 30 {
		t.Fatalf("usage after abort = %d, want 30", got)
	}
	state.CommitCreate(3)
	if got := state.UsageBytes(); got != 30 {
		t.Fatalf("usage after second commit = %d, want 30", got)
	}
}
