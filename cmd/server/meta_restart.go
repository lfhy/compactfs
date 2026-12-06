package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
)

const maxMetaSnapshotRestartsWithoutProgress = 3

// metaSnapshotRestartError preserves both the Authority restart state and the
// public sentinel across MetaServer.Run's resource-close defers.
type metaSnapshotRestartError struct {
	state clustermeta.SnapshotRestartState
}

func (e *metaSnapshotRestartError) Error() string {
	return fmt.Sprintf("%v: generation=%d index=%d term=%d source=%s destination=%s local_committed=%d",
		clustermeta.ErrSnapshotRestartRequired, e.state.Generation, e.state.LastIncludedIndex,
		e.state.LastIncludedTerm, e.state.SourceNodeID, e.state.DestinationNodeID, e.state.LocalCommitted)
}

func (e *metaSnapshotRestartError) Unwrap() error {
	return clustermeta.ErrSnapshotRestartRequired
}

// metaSnapshotRestartBlockedError reports that a restart was requested but a
// prior Run could not prove every owned resource closed. It deliberately does
// not unwrap ErrSnapshotRestartRequired, so the supervisor cannot re-open a
// database or listener which may still be held by the failed attempt.
type metaSnapshotRestartBlockedError struct {
	state   clustermeta.SnapshotRestartState
	cleanup error
}

func (e *metaSnapshotRestartBlockedError) Error() string {
	return fmt.Sprintf("runtime snapshot restart blocked by incomplete resource cleanup: generation=%d index=%d term=%d source=%s destination=%s: %v",
		e.state.Generation, e.state.LastIncludedIndex, e.state.LastIncludedTerm,
		e.state.SourceNodeID, e.state.DestinationNodeID, e.cleanup)
}

func (e *metaSnapshotRestartBlockedError) Unwrap() error {
	return e.cleanup
}

func resolveMetaRunResult(result error, restart *metaSnapshotRestartError) error {
	if restart == nil {
		return result
	}
	if result != nil {
		return &metaSnapshotRestartBlockedError{state: restart.state, cleanup: result}
	}
	return restart
}

func metaSnapshotRestartState(err error) (clustermeta.SnapshotRestartState, bool) {
	var restart *metaSnapshotRestartError
	if !errors.As(err, &restart) || restart == nil {
		return clustermeta.SnapshotRestartState{}, false
	}
	return restart.state, true
}

func restartCutAdvanced(next, previous clustermeta.SnapshotRestartState) bool {
	if next.Generation != previous.Generation {
		return next.Generation > previous.Generation
	}
	if next.LastIncludedIndex != previous.LastIncludedIndex {
		return next.LastIncludedIndex > previous.LastIncludedIndex
	}
	return next.LastIncludedTerm > previous.LastIncludedTerm
}

// runWeightedMeta is the product entry point for automatic in-process recovery
// from a runtime InstallSnapshot. Each attempt constructs a new MetaServer after
// the previous attempt has closed every listener, database and Raft owner.
func (c *Command) runWeightedMeta(ctx context.Context, cfg cluster.Config) error {
	paths, err := normalizeMetaServerPaths(c)
	if err != nil {
		return err
	}
	return superviseWeightedMetaRestarts(ctx, func(runCtx context.Context) error {
		return clusterruntime.RunWithHashiCorpTargetStopResponseAndStopped(runCtx, func(life context.Context, enqueue func(context.Context, clustermeta.HashiCorpTargetStopRequest) error) error {
			return (&MetaServer{command: c, Identity: cfg, TargetStopAcceptedWithContext: enqueue}).Run(life)
		}, func(request clustermeta.HashiCorpTargetStopRequest, runErr error) error {
			return clustermeta.PublishHashiCorpTargetStopStoppedMarker(paths.Authority, request, time.Now().UTC(), runErr)
		})
	}, os.Stderr)
}

func superviseWeightedMetaRestarts(ctx context.Context, run func(context.Context) error, output io.Writer) error {
	return superviseWeightedMetaRestartsWithBackoff(ctx, run, output, 200*time.Millisecond)
}

func superviseWeightedMetaRestartsWithBackoff(ctx context.Context, run func(context.Context) error, output io.Writer, baseDelay time.Duration) error {
	if run == nil {
		return errors.New("weighted Meta runner required")
	}
	if baseDelay < 0 {
		return errors.New("weighted Meta restart backoff must not be negative")
	}
	var previous clustermeta.SnapshotRestartState
	havePrevious := false
	consecutive := 0
	for attempt := 1; ; attempt++ {
		err := run(ctx)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return nil
		}
		if !errors.Is(err, clustermeta.ErrSnapshotRestartRequired) {
			return err
		}
		state, ok := metaSnapshotRestartState(err)
		if !ok {
			return fmt.Errorf("snapshot restart signal has no typed generation/cut: %w", err)
		}
		progress := !havePrevious || restartCutAdvanced(state, previous)
		if havePrevious {
			if progress {
				consecutive = 0
			} else {
				consecutive++
				if consecutive >= maxMetaSnapshotRestartsWithoutProgress {
					return fmt.Errorf("weighted Meta remained at snapshot generation=%d index=%d after %d restarts without progress: %w",
						state.Generation, state.LastIncludedIndex, consecutive, err)
				}
			}
		}
		if output != nil {
			fmt.Fprintf(output, "compactfs Meta runtime snapshot restart attempt=%d generation=%d index=%d term=%d progress=%t\n",
				attempt, state.Generation, state.LastIncludedIndex, state.LastIncludedTerm, progress)
		}
		previous, havePrevious = state, true

		delay := baseDelay << min(consecutive, 3)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return nil
		case <-timer.C:
		}
	}
}
