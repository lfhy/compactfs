package raft

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"
)

// These fixtures use the real synchronous bbolt WAL and the production replay
// loop. They do not replace persistence with counters or claim product load.
func committedApplyBatchNode(t *testing.T, payloads ...[]byte) *Node {
	t.Helper()
	node := newEntryCacheTestNode(t, payloads...)
	node.mu.Lock()
	node.state.Commit = uint64(len(payloads))
	err := node.persistLocked(nil, 0)
	node.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func TestWeightedRaftApplyBatchOwnsEntriesAndStopsAtNoop(t *testing.T) {
	node := committedApplyBatchNode(t, []byte("one"), []byte("noop"), []byte("three"), []byte("four"))
	noop := Entry{Index: 2, Term: 1, Kind: "noop"}
	noop.Checksum = weightedEntryChecksum(noop)
	writeEntryCacheTestRaw(t, node, 2, marshalEntryCacheTestEntry(t, noop))
	var groups [][]uint64
	var retained []Entry
	node.cfg.Apply = func(context.Context, uint64, uint64, []byte) error {
		t.Fatal("bounded commands unexpectedly used scalar Apply")
		return nil
	}
	node.cfg.ApplyBatch = func(_ context.Context, entries []Entry) (int, error) {
		var indices []uint64
		for i := range entries {
			if entries[i].Kind != "command" {
				t.Fatal("noop reached batch hook")
			}
			indices = append(indices, entries[i].Index)
			entries[i].Index, entries[i].Term = 999, 999
			entries[i].Data[0] = '!'
		}
		retained = entries
		groups = append(groups, indices)
		return len(entries), nil
	}
	if err := node.applyCommitted(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(groups, [][]uint64{{1}, {3, 4}}) || node.Status().Applied != 4 {
		t.Fatalf("groups=%v status=%+v", groups, node.Status())
	}
	retained[0].Data[0] = '?'
	for index, expected := range map[uint64]string{1: "one", 3: "three", 4: "four"} {
		entry := readEntryCacheTestEntry(t, node, index)
		if string(entry.Data) != expected || entry.Index != index || entry.Term != 1 {
			t.Fatalf("callback changed WAL/cache entry: %+v want=%q", entry, expected)
		}
	}
}

func TestWeightedRaftApplyBatchPreservesValidPrefixBeforeBadWAL(t *testing.T) {
	for _, corruption := range []string{"missing", "json", "index", "checksum", "kind"} {
		t.Run(corruption, func(t *testing.T) {
			node := committedApplyBatchNode(t, []byte("one"), []byte("two"), []byte("three"))
			bad := readEntryCacheTestEntry(t, node, 3) // Warm reads must not hide later corruption.
			var raw []byte
			switch corruption {
			case "missing":
			case "json":
				raw = []byte("{broken")
			case "index":
				bad.Index = 8
				bad.Checksum = weightedEntryChecksum(bad)
				raw = marshalEntryCacheTestEntry(t, bad)
			case "checksum":
				bad.Data = []byte("changed")
				raw = marshalEntryCacheTestEntry(t, bad)
			case "kind":
				bad.Kind = "unknown"
				bad.Checksum = weightedEntryChecksum(bad)
				raw = marshalEntryCacheTestEntry(t, bad)
			}
			writeEntryCacheTestRaw(t, node, 3, raw)
			var applied []uint64
			node.cfg.ApplyBatch = func(_ context.Context, entries []Entry) (int, error) {
				for _, entry := range entries {
					applied = append(applied, entry.Index)
				}
				return len(entries), nil
			}
			if err := node.applyCommitted(t.Context()); err == nil {
				t.Fatal("corrupt committed WAL was accepted")
			}
			if !reflect.DeepEqual(applied, []uint64{1, 2}) || node.Status().Applied != 2 || node.Status().Error == "" {
				t.Fatalf("lost valid prefix or crossed corruption: applied=%v status=%+v", applied, node.Status())
			}
		})
	}
}

func TestWeightedRaftApplyBatchReportsExactSuccessfulPrefix(t *testing.T) {
	failure := errors.New("batch state-machine failure")
	for _, scenario := range []struct {
		name    string
		count   int
		err     error
		applied uint64
	}{
		{"partial-error", 1, failure, 1},
		{"full-error", 3, failure, 3},
		{"zero-error", 0, failure, 0},
		{"partial-nil", 1, nil, 1},
		{"zero-nil", 0, nil, 0},
		{"negative-count", -1, failure, 0},
		{"excess-count", 4, nil, 0},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			node := committedApplyBatchNode(t, []byte("one"), []byte("two"), []byte("three"))
			calls := 0
			node.cfg.ApplyBatch = func(_ context.Context, entries []Entry) (int, error) {
				calls++
				if len(entries) != 3 {
					t.Fatalf("unexpected batch size %d", len(entries))
				}
				return scenario.count, scenario.err
			}
			err := node.applyCommitted(t.Context())
			if err == nil || scenario.err != nil && !errors.Is(err, scenario.err) {
				t.Fatalf("error=%v want fail-closed with %v", err, scenario.err)
			}
			if calls != 1 || node.Status().Applied != scenario.applied || node.Status().Error == "" {
				t.Fatalf("calls=%d status=%+v want applied=%d", calls, node.Status(), scenario.applied)
			}
		})
	}
}

func TestWeightedRaftApplyBatchBoundsAndLargeSingleFallback(t *testing.T) {
	large := make([]byte, 1024)
	node := committedApplyBatchNode(t, large, []byte("two"), []byte("three"), []byte("four"), []byte("five"))
	node.cfg.MaxBatchEntries, node.cfg.MaxBatchBytes = 2, 512
	var scalar []uint64
	var groups [][]uint64
	node.cfg.Apply = func(_ context.Context, index, _ uint64, data []byte) error {
		if index != 1 || len(data) != len(large) {
			t.Fatalf("unexpected scalar fallback: index=%d bytes=%d", index, len(data))
		}
		scalar = append(scalar, index)
		return nil
	}
	node.cfg.ApplyBatch = func(_ context.Context, entries []Entry) (int, error) {
		var indices []uint64
		bytes := 0
		for _, entry := range entries {
			indices = append(indices, entry.Index)
			bytes += len(entry.Data)
		}
		if len(entries) > 2 || bytes > 512 {
			t.Fatalf("unbounded callback: entries=%d bytes=%d", len(entries), bytes)
		}
		groups = append(groups, indices)
		return len(entries), nil
	}
	if err := node.applyCommitted(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(scalar, []uint64{1}) || !reflect.DeepEqual(groups, [][]uint64{{2, 3}, {4, 5}}) {
		t.Fatalf("scalar=%v batches=%v", scalar, groups)
	}
}

func TestWeightedRaftApplyBatchBoundsTotalCommandBytes(t *testing.T) {
	payloads := make([][]byte, 16)
	for i := range payloads {
		payloads[i] = make([]byte, 256)
		payloads[i][0] = byte(i)
	}
	node := committedApplyBatchNode(t, payloads...)
	node.cfg.MaxBatchEntries, node.cfg.MaxBatchBytes = 64, 1024
	calls, applied := 0, 0
	node.cfg.Apply = func(context.Context, uint64, uint64, []byte) error {
		t.Fatal("bounded command unexpectedly used scalar Apply")
		return nil
	}
	node.cfg.ApplyBatch = func(_ context.Context, entries []Entry) (int, error) {
		calls++
		bytes := 0
		for _, entry := range entries {
			if entry.Index != uint64(applied+1) || entry.Data[0] != byte(applied) {
				t.Fatalf("batch split lost order: entry=%+v applied=%d", entry, applied)
			}
			applied++
			bytes += len(entry.Data)
		}
		if len(entries) == 0 || bytes > node.cfg.MaxBatchBytes {
			t.Fatalf("command byte budget exceeded: count=%d bytes=%d", len(entries), bytes)
		}
		return len(entries), nil
	}
	if err := node.applyCommitted(t.Context()); err != nil {
		t.Fatal(err)
	}
	if calls <= 1 || applied != len(payloads) || node.Status().Applied != uint64(len(payloads)) {
		t.Fatalf("byte-limited replay: calls=%d applied=%d status=%+v", calls, applied, node.Status())
	}
}

func TestWeightedRaftApplyBatchCancellationAndCloseKeepAppliedPrefix(t *testing.T) {
	for _, closing := range []bool{false, true} {
		t.Run(fmt.Sprintf("close=%t", closing), func(t *testing.T) {
			node := committedApplyBatchNode(t, []byte("one"), []byte("two"))
			entered := make(chan struct{})
			node.cfg.ApplyBatch = func(ctx context.Context, entries []Entry) (int, error) {
				if entries[0].Index != 1 {
					t.Fatalf("unexpected first command %+v", entries[0])
				}
				close(entered)
				<-ctx.Done()
				return 1, ctx.Err()
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			started := make(chan error, 1)
			go func() { started <- node.Start(ctx) }()
			batchWait(t, entered)
			closed := make(chan error, 1)
			if closing {
				go func() { closed <- node.Close() }()
			} else {
				cancel()
			}
			select {
			case err := <-started:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("startup error=%v want cancellation", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("batch callback did not release startup")
			}
			if closing {
				select {
				case err := <-closed:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("Close did not join ApplyBatch")
				}
			}
			if node.Status().Applied != 1 || node.Status().Ready {
				t.Fatalf("cancellation lost successful prefix: %+v", node.Status())
			}
		})
	}
}

func TestWeightedRaftApplyBatchCommittedHTTPWaitsForApplyAndSnapshot(t *testing.T) {
	_, leader := pendingTestCluster(t)
	before := leader.Status()
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	leader.mu.Lock()
	scalar := leader.cfg.Apply
	leader.cfg.ApplyBatch = func(ctx context.Context, entries []Entry) (int, error) {
		if len(entries) != 3 {
			return 0, fmt.Errorf("expected real committed group of three, got %d", len(entries))
		}
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
		for i, entry := range entries {
			if err := scalar(ctx, entry.Index, entry.Term, entry.Data); err != nil {
				return i, err
			}
		}
		return len(entries), nil
	}
	leader.mu.Unlock()
	proposed := make(chan batchOutcome, 1)
	go func() {
		indices, err := leader.ProposeBatchInTerm(t.Context(), before.Term, batchCommands("apply-hook"))
		proposed <- batchOutcome{indices, err}
	}()
	batchWait(t, entered)
	if status := leader.Status(); status.Commit != before.Last+3 || status.Applied != before.Applied {
		t.Fatalf("commit/apply confirmation moved early: %+v before=%+v", status, before)
	}
	captured := make(chan Snapshot, 1)
	snapshotted := make(chan error, 1)
	go func() {
		_, err := leader.CreateSnapshot(t.Context(), func(_ context.Context, snapshot Snapshot) ([]byte, error) {
			captured <- snapshot
			return []byte("complete-batch-state"), nil
		})
		snapshotted <- err
	}()
	select {
	case <-captured:
		t.Fatal("snapshot captured a partly applied group")
	case out := <-proposed:
		t.Fatalf("proposal returned before ApplyBatch completed: %+v", out)
	case <-time.After(30 * time.Millisecond):
	}
	releaseOnce.Do(func() { close(release) })
	if out := batchAwait(t, proposed); out.err != nil || len(out.indices) != 3 {
		t.Fatalf("batch outcome=%+v", out)
	}
	select {
	case err := <-snapshotted:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("snapshot did not follow batch publication")
	}
	if snapshot := <-captured; snapshot.Applied != before.Last+3 {
		t.Fatalf("snapshot cut=%+v want tail=%d", snapshot, before.Last+3)
	}
}

func TestWeightedRaftApplyBatchSnapshotTailReplaysOnEachOpen(t *testing.T) {
	directory := t.TempDir()
	initial := newSnapshotTestFSM()
	node := openSnapshotTestNode(t, directory, initial, true, false)
	weightedPropose(t, node, "snapshot-prefix")
	snapshot, err := node.CreateSnapshot(t.Context(), initial.capture)
	if err != nil {
		t.Fatal(err)
	}
	indices, err := node.ProposeBatchInTerm(t.Context(), node.Status().Term, batchCommands("snapshot-tail"))
	if err != nil {
		t.Fatal(err)
	}
	wantState, _, _ := initial.view()
	closeSnapshotTestNode(t, node)
	for round := 0; round < 2; round++ {
		fsm := newSnapshotTestFSM()
		cfg := snapshotTestConfig(directory, fsm, true)
		calls := 0
		cfg.ApplyBatch = func(ctx context.Context, entries []Entry) (int, error) {
			calls++
			for i, entry := range entries {
				if entry.Index <= snapshot.LastIncludedIndex {
					return i, errors.New("batch replay crossed restored snapshot")
				}
				if err := fsm.apply(ctx, entry.Index, entry.Term, entry.Data); err != nil {
					return i, err
				}
			}
			return len(entries), nil
		}
		reopened, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := reopened.Start(t.Context()); err != nil {
			_ = reopened.Close()
			t.Fatal(err)
		}
		state, applied, restores := fsm.view()
		if calls != 1 || restores != 1 || !reflect.DeepEqual(state, wantState) || !reflect.DeepEqual(applied, indices) {
			t.Fatalf("round=%d calls=%d restores=%d applied=%v state=%v", round, calls, restores, applied, state)
		}
		closeSnapshotTestNode(t, reopened)
	}
}

func TestWeightedRaftApplyBatchStillRequiresScalarApply(t *testing.T) {
	_, err := Open(Config{
		Directory: t.TempDir(), ClusterID: "batch-requires-scalar", NodeID: "a", Bootstrap: true,
		ApplyBatch: func(context.Context, []Entry) (int, error) { return 0, nil },
	})
	if err == nil {
		t.Fatal("optional hook replaced the required scalar fallback")
	}
}
