package quota

import (
	"sync"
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

func fileSnapshot(sizes map[uint64]int64) meta.Snapshot {
	entries := make(map[uint64]meta.Entry, len(sizes))
	for inode, size := range sizes {
		entries[inode] = meta.Entry{Inode: inode, Kind: meta.KindFile, Size: size}
	}
	return meta.Snapshot{Entries: entries}
}

func TestReconcileIfUnchangedRejectsSnapshotTakenBeforeGrow(t *testing.T) {
	state := NewState(0, fileSnapshot(map[uint64]int64{7: 100}))
	stale := fileSnapshot(map[uint64]int64{7: 100})
	epoch := state.Epoch()
	if err := state.Grow(7, 200); err != nil {
		t.Fatal(err)
	}
	if state.ReconcileIfUnchanged(stale, epoch) {
		t.Fatal("stale snapshot taken before the grow was accepted")
	}
	if got := state.UsageBytes(); got != 200 {
		t.Fatalf("usage after rejected reconcile = %d, want 200", got)
	}
}

func TestReconcileIfUnchangedRejectsSnapshotMissingConcurrentCreate(t *testing.T) {
	state := NewState(0, meta.Snapshot{})
	epoch := state.Epoch()
	if err := state.BeginCreate(9, 50); err != nil {
		t.Fatal(err)
	}
	if state.ReconcileIfUnchanged(meta.Snapshot{}, epoch) {
		t.Fatal("stale snapshot taken before the create was accepted")
	}
	if got := state.UsageBytes(); got != 50 {
		t.Fatalf("usage after rejected reconcile = %d, want 50", got)
	}
}

func TestReconcileIfUnchangedAppliesQuietSnapshotOnce(t *testing.T) {
	state := NewState(0, meta.Snapshot{})
	snapshot := fileSnapshot(map[uint64]int64{3: 40})
	epoch := state.Epoch()
	if !state.ReconcileIfUnchanged(snapshot, epoch) {
		t.Fatal("quiet snapshot was rejected")
	}
	if got := state.UsageBytes(); got != 40 {
		t.Fatalf("usage after reconcile = %d, want 40", got)
	}
	if state.ReconcileIfUnchanged(snapshot, epoch) {
		t.Fatal("the same epoch was applied twice")
	}
}

// TestUnconditionalReconcileDropsConcurrentlyCreatedFile is the negative
// control for the epoch check: an unconditional publish of a snapshot taken
// before a create committed silently releases that file's quota, which is what
// ReconcileIfUnchanged refuses to do.
func TestUnconditionalReconcileDropsConcurrentlyCreatedFile(t *testing.T) {
	lost := NewState(0, meta.Snapshot{})
	epoch := lost.Epoch()
	if err := lost.BeginCreate(9, 50); err != nil {
		t.Fatal(err)
	}
	lost.CommitCreate(9)
	lost.Reconcile(meta.Snapshot{})
	if got := lost.UsageBytes(); got != 0 {
		t.Fatalf("unconditional reconcile unexpectedly kept the create: usage=%d", got)
	}

	guarded := NewState(0, meta.Snapshot{})
	epoch = guarded.Epoch()
	if err := guarded.BeginCreate(9, 50); err != nil {
		t.Fatal(err)
	}
	guarded.CommitCreate(9)
	if guarded.ReconcileIfUnchanged(meta.Snapshot{}, epoch) {
		t.Fatal("stale snapshot accepted after a committed create")
	}
	if got := guarded.UsageBytes(); got != 50 {
		t.Fatalf("guarded reconcile lost the create: usage=%d", got)
	}
}

func TestConcurrentGrowIsNeverLostByStaleReconcile(t *testing.T) {
	zerod := make(map[uint64]int64)
	for i := 0; i < 8; i++ {
		zerod[uint64(100+i)] = 0
	}
	state := NewState(0, fileSnapshot(zerod))
	const writers = 8
	const steps = 200
	var published sync.Mutex
	publishedSizes := make(map[uint64]int64, len(zerod))
	for inode, size := range zerod {
		publishedSizes[inode] = size
	}

	var reconcilerWG sync.WaitGroup
	var writersWG sync.WaitGroup
	stop := make(chan struct{})
	reconcilerWG.Add(1)
	go func() {
		defer reconcilerWG.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			epoch := state.Epoch()
			published.Lock()
			snapshot := fileSnapshot(publishedSizes)
			published.Unlock()
			before := state.UsageBytes()
			state.ReconcileIfUnchanged(snapshot, epoch)
			if after := state.UsageBytes(); after < before {
				t.Errorf("reconcile reduced usage without any removal: %d -> %d", before, after)
				return
			}
		}
	}()
	for i := 0; i < writers; i++ {
		writersWG.Add(1)
		go func(inode uint64) {
			defer writersWG.Done()
			for size := int64(1); size <= steps; size++ {
				if err := state.Grow(inode, size); err != nil {
					t.Errorf("grow inode %d to %d: %v", inode, size, err)
					return
				}
				published.Lock()
				publishedSizes[inode] = size
				published.Unlock()
			}
		}(uint64(100 + i))
	}
	writersWG.Wait()
	close(stop)
	reconcilerWG.Wait()
	if got, want := state.UsageBytes(), int64(writers*steps); got != want {
		t.Fatalf("usage after concurrent grow/reconcile = %d, want %d", got, want)
	}
}
