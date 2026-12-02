package placement

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"go.etcd.io/bbolt"
)

// captureApplyBatch plans the exact original publication commands without
// applying them, so tests can exercise the native range edge directly.
func captureApplyBatch(t *testing.T, s *Store, top *topology, keys []string) ([]clustermeta.BatchCommand, []Record, []Publication) {
	t.Helper()
	publications := make([]Publication, len(keys))
	for i, key := range keys {
		publications[i] = preparePublication(t, s, top, key, []byte(fmt.Sprintf("complete RF3 body %d", i)))
	}
	var commands []clustermeta.BatchCommand
	s.SetBatchCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
		payloads, err := prepare(ctx, 1)
		if err != nil {
			return err
		}
		commands = make([]clustermeta.BatchCommand, len(payloads))
		for i, payload := range payloads {
			if payload.Domain != "placement" {
				return fmt.Errorf("captured unexpected domain %q", payload.Domain)
			}
			previous := uint64(0)
			if i > 0 {
				previous = uint64(i)
			}
			commands[i] = clustermeta.BatchCommand{Sequence: uint64(i + 1), Previous: previous, Payload: payload.Payload}
		}
		return nil
	})
	records, err := s.PublishBatch(t.Context(), publications)
	s.SetBatchCommitter(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != len(publications) || len(commands) != len(publications) {
		t.Fatalf("captured records/commands=%d/%d want %d", len(records), len(commands), len(publications))
	}
	return commands, records, publications
}

func TestApplyBatchSharesNativeTransactionAndPublishesAfterOneSync(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	keys := []string{"batch-a", "batch-b", "batch-c", "batch-d"}
	commands, records, _ := captureApplyBatch(t, s, top, keys)
	originalSync := s.syncIndex
	var syncs atomic.Int64
	s.syncIndex = func() error { syncs.Add(1); return originalSync() }
	before := publicationApplyTxID(t, s)
	if err := s.ApplyBatch(t.Context(), commands); err != nil {
		t.Fatal(err)
	}
	if got := publicationApplyTxID(t, s) - before; got != 1 || syncs.Load() != 1 {
		t.Fatalf("native batch used %d Tx and %d Sync, want 1/1", got, syncs.Load())
	}
	if marker := publicationNativeMarker(t, s); marker != uint64(len(commands)) {
		t.Fatalf("native marker=%d want %d", marker, len(commands))
	}
	volume, err := s.ResolveVolume(t.Context(), records[0].DataVolumeID)
	if err != nil || volume.Objects != len(records) {
		t.Fatalf("shared volume=%+v err=%v", volume, err)
	}
	var bytes int64
	for i, record := range records {
		bytes += record.Descriptor.EncodedSize
		got, err := s.Lookup(t.Context(), keys[i])
		if err != nil || got.Reference() != record.Reference() {
			t.Fatalf("record %q=%+v err=%v", keys[i], got, err)
		}
	}
	if volume.EncodedBytes != bytes {
		t.Fatalf("shared volume bytes=%d want %d", volume.EncodedBytes, bytes)
	}
	if err := s.ApplyBatch(t.Context(), commands); err != nil {
		t.Fatalf("exact replay: %v", err)
	}
	replayed, err := s.ResolveVolume(t.Context(), records[0].DataVolumeID)
	if err != nil || replayed.Objects != len(records) || replayed.EncodedBytes != bytes || syncs.Load() != 2 {
		t.Fatalf("exact replay changed accounting or barrier: %+v err=%v syncs=%d", replayed, err, syncs.Load())
	}
}

func publicationApplyTxID(t *testing.T, s *Store) int {
	t.Helper()
	var id int
	if err := s.db.View(func(tx *bbolt.Tx) error { id = tx.ID(); return nil }); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestApplyBatchRollsBackWholeRangeOnLateConflict(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	commands, _, _ := captureApplyBatch(t, s, top, []string{"rollback-a", "rollback-b", "rollback-c"})
	var mutation indexMutation
	if err := json.Unmarshal(commands[2].Payload, &mutation); err != nil {
		t.Fatal(err)
	}
	mutation.Expected = "not-the-current-record"
	commands[2].Payload, _ = json.Marshal(mutation)
	var syncs atomic.Int64
	s.syncIndex = func() error { syncs.Add(1); return nil }
	if err := s.ApplyBatch(t.Context(), commands); !errors.Is(err, ErrPlacementChanged) {
		t.Fatalf("late CAS failure=%v", err)
	}
	if syncs.Load() != 0 || publicationNativeMarkerOrZero(t, s) != 0 {
		t.Fatalf("rolled-back range crossed native barrier: syncs=%d marker=%d", syncs.Load(), publicationNativeMarkerOrZero(t, s))
	}
	for _, key := range []string{"rollback-a", "rollback-b", "rollback-c"} {
		if _, err := s.Lookup(t.Context(), key); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("rolled-back key %q visible: %v", key, err)
		}
	}
}

func TestApplyBatchCanceledBeforeCommitLeavesNoPrefix(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	commands, _, _ := captureApplyBatch(t, s, top, []string{"cancel-a", "cancel-b"})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var syncs atomic.Int64
	s.syncIndex = func() error { syncs.Add(1); return nil }
	if err := s.ApplyBatch(ctx, commands); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled batch=%v", err)
	}
	if syncs.Load() != 0 || publicationNativeMarkerOrZero(t, s) != 0 {
		t.Fatalf("canceled batch reached native barrier: syncs=%d", syncs.Load())
	}
	if _, err := s.Lookup(t.Context(), "cancel-a"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("canceled key visible: %v", err)
	}
}

func TestApplyBatchFailedSyncReopensAndReplaysWithoutDoubleAccounting(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	keys := []string{"recover-a", "recover-b", "recover-c"}
	commands, records, _ := captureApplyBatch(t, s, top, keys)
	injected := errors.New("injected native range Sync")
	s.syncIndex = func() error { return injected }
	if err := s.ApplyBatch(t.Context(), commands); !errors.Is(err, injected) {
		t.Fatalf("Sync failure=%v", err)
	}
	if marker := publicationNativeMarker(t, s); marker != uint64(len(commands)) {
		t.Fatalf("failed Sync marker=%d want committed %d", marker, len(commands))
	}
	if _, err := s.Lookup(t.Context(), "recover-a"); !errors.Is(err, injected) {
		t.Fatalf("failed Sync did not close routes: %v", err)
	}
	cfg := s.cfg
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if err := reopened.ApplyBatch(t.Context(), commands); err != nil {
		t.Fatalf("exact replay: %v", err)
	}
	volume, err := reopened.ResolveVolume(t.Context(), records[0].DataVolumeID)
	if err != nil || volume.Objects != len(records) {
		t.Fatalf("replayed volume=%+v err=%v", volume, err)
	}
	for _, key := range keys {
		if _, err := reopened.Lookup(t.Context(), key); err != nil {
			t.Fatalf("replayed record %q: %v", key, err)
		}
	}
}

func TestApplyBatchRejectsSequenceGapBeforeNativeMutation(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	commands, _, _ := captureApplyBatch(t, s, top, []string{"gap-a", "gap-b", "gap-c"})
	var syncs atomic.Int64
	originalSync := s.syncIndex
	s.syncIndex = func() error { syncs.Add(1); return originalSync() }
	if err := s.ApplyBatch(t.Context(), commands[:1]); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyBatch(t.Context(), commands[2:]); !errors.Is(err, clustermeta.ErrSequence) {
		t.Fatalf("sequence gap=%v", err)
	}
	if syncs.Load() != 1 || publicationNativeMarkerOrZero(t, s) != 1 {
		t.Fatalf("sequence gap crossed native barrier: syncs=%d marker=%d", syncs.Load(), publicationNativeMarkerOrZero(t, s))
	}
	if _, err := s.Lookup(t.Context(), "gap-c"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("sequence gap published a record: %v", err)
	}
}

func TestApplyBatchAppliesPartialOverlapOnlyOnce(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	keys := []string{"overlap-a", "overlap-b", "overlap-c"}
	commands, records, _ := captureApplyBatch(t, s, top, keys)
	if err := s.ApplyBatch(t.Context(), commands[:1]); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyBatch(t.Context(), commands); err != nil {
		t.Fatal(err)
	}
	volume, err := s.ResolveVolume(t.Context(), records[0].DataVolumeID)
	if err != nil || volume.Objects != len(records) {
		t.Fatalf("partial overlap double-accounted volume: %+v err=%v", volume, err)
	}
	if marker := publicationNativeMarker(t, s); marker != uint64(len(commands)) {
		t.Fatalf("partial overlap marker=%d want %d", marker, len(commands))
	}
}

func TestApplyBatchAcceptsOtherDomainGlobalSequenceGap(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	commands, records, _ := captureApplyBatch(t, s, top, []string{"domain-gap-a", "domain-gap-b"})
	if err := s.ApplyBatch(t.Context(), commands[:1]); err != nil {
		t.Fatal(err)
	}
	next := commands[1]
	next.Sequence = 18
	next.Previous = commands[0].Sequence
	if err := s.ApplyBatch(t.Context(), []clustermeta.BatchCommand{next}); err != nil {
		t.Fatalf("other-domain global gap: %v", err)
	}
	if marker := publicationNativeMarker(t, s); marker != 18 {
		t.Fatalf("marker=%d want 18", marker)
	}
	volume, err := s.ResolveVolume(t.Context(), records[0].DataVolumeID)
	if err != nil || volume.Objects != len(records) {
		t.Fatalf("other-domain gap changed accounting: %+v err=%v", volume, err)
	}
}

func TestApplyBatchRejectsZeroSequenceSingleton(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	commands, _, _ := captureApplyBatch(t, s, top, []string{"zero-a"})
	commands[0].Sequence = 0
	if err := s.ApplyBatch(t.Context(), commands); err == nil {
		t.Fatal("zero-sequence native singleton was accepted")
	}
	if publicationNativeMarkerOrZero(t, s) != 0 {
		t.Fatal("zero-sequence native singleton advanced the marker")
	}
	if _, err := s.Lookup(t.Context(), "zero-a"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("zero-sequence native singleton published a record: %v", err)
	}
}
