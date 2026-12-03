package hashicorpraft

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/hashicorp/raft"
)

func TestCapturedFSMPositionTracksCompletedReplayAndExpires(t *testing.T) {
	identity := snapshotTestIdentity("receiver")
	rejected := errors.New("apply failed")
	var wantIndex, wantTerm uint64
	var contexts []context.Context
	f := newCallbackFSM(identity, Hooks{
		Apply: func(_ context.Context, log *raft.Log) any {
			if string(log.Data) == "reject" {
				return rejected
			}
			return nil
		},
		Capture: func(ctx context.Context) ([]byte, error) {
			index, term, present, err := CapturedFSMPosition(ctx)
			if err != nil || !present || index != wantIndex || term != wantTerm {
				t.Fatalf("captured index=%d term=%d present=%t err=%v, want %d/%d", index, term, present, err, wantIndex, wantTerm)
			}
			contexts = append(contexts, ctx)
			return []byte("image"), nil
		},
		Restore: func(context.Context, SnapshotMeta, []byte) error { return nil },
	}, t.Context(), 1024)
	capture := func(index, term uint64) {
		t.Helper()
		wantIndex, wantTerm = index, term
		snapshot, err := f.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		snapshot.Release()
		for _, ctx := range contexts {
			gotIndex, gotTerm, present, err := CapturedFSMPosition(ctx)
			if err != nil || present || gotIndex != 0 || gotTerm != 0 {
				t.Fatalf("capture context escaped its callback: %d/%d %t %v", gotIndex, gotTerm, present, err)
			}
		}
	}
	capture(0, 0)
	if result := f.Apply(&raft.Log{Index: 7, Term: 2, Type: raft.LogCommand}).(applyResult); result.err != nil {
		t.Fatal(result.err)
	}
	capture(7, 2)
	if result := f.Apply(&raft.Log{Index: 8, Term: 3, Type: raft.LogCommand, Data: []byte("reject")}).(applyResult); !errors.Is(result.err, rejected) {
		t.Fatal("expected rejected Apply")
	}
	capture(7, 2)
	// Generic hooks may accept an older duplicate. It does not regress the
	// already completed frontier. Authority independently validates duplicates.
	if result := f.Apply(&raft.Log{Index: 6, Term: 2, Type: raft.LogCommand}).(applyResult); result.err != nil {
		t.Fatal(result.err)
	}
	capture(7, 2)
	// Restore establishes the real replay base even when a native participant
	// retains a later, independently verified durable application cut. Capture
	// must expose this earlier position until the actual tail is delivered.
	raw, err := encodeSnapshot(snapshotMetaForIdentity(identity, "producer", 4, 1), []byte("older-base"))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Restore(io.NopCloser(bytes.NewReader(raw))); err != nil {
		t.Fatal(err)
	}
	capture(4, 1)
	if result := f.Apply(&raft.Log{Index: 7, Term: 2, Type: raft.LogCommand}).(applyResult); result.err != nil {
		t.Fatal(result.err)
	}
	capture(7, 2)
}

func TestCapturedFSMPositionDoesNotAdvanceDuringApply(t *testing.T) {
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan applyResult, 1)
	f := newCallbackFSM(Identity{}, Hooks{
		Apply: func(context.Context, *raft.Log) any { close(started); <-release; return nil },
		Capture: func(ctx context.Context) ([]byte, error) {
			index, term, present, err := CapturedFSMPosition(ctx)
			if err != nil || !present || index != 0 || term != 0 {
				t.Errorf("in-flight Apply counted as completed: %d/%d %t %v", index, term, present, err)
			}
			return nil, nil
		},
	}, t.Context(), 1024)
	go func() { done <- f.Apply(&raft.Log{Index: 9, Term: 3, Type: raft.LogCommand}).(applyResult) }()
	<-started
	snapshot, err := f.Snapshot()
	close(release)
	result := <-done
	if err != nil || result.err != nil {
		t.Fatalf("capture=%v apply=%v", err, result.err)
	}
	snapshot.Release()
}

func TestCapturedFSMPositionRevokesAfterCaptureFailure(t *testing.T) {
	for _, oversized := range []bool{false, true} {
		t.Run(map[bool]string{false: "callback-error", true: "oversized"}[oversized], func(t *testing.T) {
			var retained context.Context
			sentinel := errors.New("capture failure")
			f := newCallbackFSM(Identity{}, Hooks{Capture: func(ctx context.Context) ([]byte, error) {
				retained = ctx
				if oversized {
					return []byte("too large"), nil
				}
				return nil, sentinel
			}}, t.Context(), 1)
			_, err := f.Snapshot()
			if oversized && !errors.Is(err, ErrSnapshotTooLarge) || !oversized && !errors.Is(err, sentinel) {
				t.Fatalf("capture error=%v", err)
			}
			index, term, present, err := CapturedFSMPosition(retained)
			if err != nil || index != 0 || term != 0 || present {
				t.Fatalf("failed capture context retained: %d/%d %t %v", index, term, present, err)
			}
		})
	}
	for _, ctx := range []context.Context{nil, context.Background()} {
		index, term, present, err := CapturedFSMPosition(ctx)
		if index != 0 || term != 0 || present || ctx == nil && err == nil || ctx != nil && err != nil {
			t.Fatalf("unowned context: %d/%d %t %v", index, term, present, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	scoped, revoke := capturePositionContext(ctx, 7, 2)
	defer revoke()
	cancel()
	index, term, present, err := CapturedFSMPosition(scoped)
	if !errors.Is(err, context.Canceled) || index != 0 || term != 0 || present {
		t.Fatalf("canceled context: %d/%d %t %v", index, term, present, err)
	}
}
