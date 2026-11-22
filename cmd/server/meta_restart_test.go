package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
)

func testMetaSnapshotRestart(index, term uint64) error {
	return &metaSnapshotRestartError{state: clustermeta.SnapshotRestartState{
		Generation: 1, LastIncludedIndex: index, LastIncludedTerm: term,
		Commit: index, Applied: index, DestinationNodeID: "meta", PayloadSHA256: "digest",
	}}
}

func TestWeightedMetaSupervisorOnlyRetriesTypedSnapshotSignal(t *testing.T) {
	want := errors.New("ordinary startup failure")
	runs := 0
	err := superviseWeightedMetaRestartsWithBackoff(context.Background(), func(context.Context) error {
		runs++
		return want
	}, nil, 0)
	if !errors.Is(err, want) || runs != 1 {
		t.Fatalf("non-sentinel error=%v runs=%d", err, runs)
	}

	runs = 0
	err = superviseWeightedMetaRestartsWithBackoff(context.Background(), func(context.Context) error {
		runs++
		if runs == 1 {
			return fmt.Errorf("%w: without typed cut", clustermeta.ErrSnapshotRestartRequired)
		}
		t.Fatal("untyped error was retried")
		return nil
	}, nil, 0)
	if err == nil || !strings.Contains(err.Error(), "no typed generation/cut") || runs != 1 {
		t.Fatalf("untyped retry error=%v runs=%d", err, runs)
	}
}

func TestWeightedMetaSupervisorBoundsNoProgressRestarts(t *testing.T) {
	runs := 0
	err := superviseWeightedMetaRestartsWithBackoff(context.Background(), func(context.Context) error {
		runs++
		return testMetaSnapshotRestart(20, 2)
	}, nil, 0)
	if !errors.Is(err, clustermeta.ErrSnapshotRestartRequired) || !strings.Contains(err.Error(), "after 3 restarts without progress") {
		t.Fatalf("bounded restart error=%v", err)
	}
	if runs != 1+maxMetaSnapshotRestartsWithoutProgress {
		t.Fatalf("restart attempts=%d want=%d", runs, 1+maxMetaSnapshotRestartsWithoutProgress)
	}
}

func TestWeightedMetaSupervisorHigherCutMakesProgress(t *testing.T) {
	cuts := []struct {
		index uint64
		term  uint64
	}{{20, 2}, {20, 2}, {30, 3}, {30, 3}, {40, 4}}
	runs := 0
	var logs bytes.Buffer
	err := superviseWeightedMetaRestartsWithBackoff(context.Background(), func(context.Context) error {
		if runs < len(cuts) {
			cut := cuts[runs]
			runs++
			return testMetaSnapshotRestart(cut.index, cut.term)
		}
		runs++
		return nil
	}, &logs, 0)
	if err != nil || runs != len(cuts)+1 {
		t.Fatalf("higher-cut supervisor error=%v runs=%d", err, runs)
	}
	if strings.Count(logs.String(), "progress=true") != 3 || strings.Count(logs.String(), "progress=false") != 2 {
		t.Fatalf("restart progress log=%q", logs.String())
	}
}

func TestWeightedMetaSupervisorCancellationDoesNotBecomeExitError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := superviseWeightedMetaRestartsWithBackoff(ctx, func(context.Context) error {
		cancel()
		return testMetaSnapshotRestart(20, 2)
	}, nil, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("cancelled supervisor error=%v", err)
	}
}

func TestWeightedMetaSupervisorStopsAfterSuccessfulRestart(t *testing.T) {
	runs := 0
	err := superviseWeightedMetaRestartsWithBackoff(context.Background(), func(context.Context) error {
		runs++
		if runs == 1 {
			return testMetaSnapshotRestart(20, 2)
		}
		return nil
	}, nil, 0)
	if err != nil || runs != 2 {
		t.Fatalf("successful restart error=%v runs=%d", err, runs)
	}
}

func TestNamespaceCloseAttemptsAllOwnersAfterFailure(t *testing.T) {
	fileErr := errors.New("file service close failed")
	runtimeErr := errors.New("runtime close failed")
	var calls []string
	err := closeNamespaceOwned(context.Background(), func(context.Context) error {
		calls = append(calls, "files")
		return fileErr
	}, []func() error{
		func() error {
			calls = append(calls, "runtime-1")
			return nil
		},
		func() error {
			calls = append(calls, "runtime-2")
			return runtimeErr
		},
	})
	if !errors.Is(err, fileErr) || !errors.Is(err, runtimeErr) {
		t.Fatalf("close errors=%v", err)
	}
	if got := strings.Join(calls, ","); got != "files,runtime-2,runtime-1" {
		t.Fatalf("close order=%q", got)
	}
}

func TestMetaSnapshotRestartCleanupFailureBlocksSupervisorRetry(t *testing.T) {
	runtimeErr := errors.New("runtime service close failed")
	authorityErr := errors.New("authority close failed")
	cleanup := errors.Join(runtimeErr, authorityErr)
	restart := &metaSnapshotRestartError{state: clustermeta.SnapshotRestartState{
		Generation: 1, LastIncludedIndex: 20, LastIncludedTerm: 2, DestinationNodeID: "meta",
	}}
	result := resolveMetaRunResult(cleanup, restart)
	if result == nil || errors.Is(result, clustermeta.ErrSnapshotRestartRequired) {
		t.Fatalf("cleanup failure remained restartable: %v", result)
	}
	if !errors.Is(result, runtimeErr) || !errors.Is(result, authorityErr) || !strings.Contains(result.Error(), "index=20") {
		t.Fatalf("cleanup classification=%v", result)
	}
	runs := 0
	err := superviseWeightedMetaRestartsWithBackoff(context.Background(), func(context.Context) error {
		runs++
		return result
	}, nil, 0)
	if runs != 1 || !errors.Is(err, result) {
		t.Fatalf("cleanup failure was retried: err=%v runs=%d", err, runs)
	}
}

func TestRestartCutAdvancedUsesGenerationIndexAndTerm(t *testing.T) {
	base := clustermeta.SnapshotRestartState{Generation: 2, LastIncludedIndex: 20, LastIncludedTerm: 3}
	for name, next := range map[string]clustermeta.SnapshotRestartState{
		"generation": {Generation: 3, LastIncludedIndex: 1, LastIncludedTerm: 1},
		"index":      {Generation: 2, LastIncludedIndex: 21, LastIncludedTerm: 1},
		"term":       {Generation: 2, LastIncludedIndex: 20, LastIncludedTerm: 4},
	} {
		if !restartCutAdvanced(next, base) {
			t.Fatalf("%s cut %+v did not advance %+v", name, next, base)
		}
	}
	for name, next := range map[string]clustermeta.SnapshotRestartState{
		"same":       base,
		"older":      {Generation: 1, LastIncludedIndex: 99, LastIncludedTerm: 9},
		"same-index": {Generation: 2, LastIncludedIndex: 20, LastIncludedTerm: 3},
	} {
		if restartCutAdvanced(next, base) {
			t.Fatalf("%s cut %+v incorrectly advanced %+v", name, next, base)
		}
	}
}
