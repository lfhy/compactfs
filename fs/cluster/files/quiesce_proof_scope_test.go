package files

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
)

type quiesceProofScopeFlush struct {
	core.Access
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	failure error
}

func (f *quiesceProofScopeFlush) SyncMetadata(ctx context.Context) error {
	f.once.Do(func() { close(f.entered) })
	select {
	case <-f.release:
		return f.failure
	case <-ctx.Done():
		return ctx.Err()
	}
}

// A storage barrier by itself does not grant proof permission. In particular,
// neither a flushing Quiesce nor a failed flush has entered capture yet.
func TestQuiesceProofUnavailableBeforeCaptureAndAfterFlushFailure(t *testing.T) {
	failure := errors.New("owned metadata flush failure")
	flush := &quiesceProofScopeFlush{entered: make(chan struct{}), release: make(chan struct{}), failure: failure}
	f := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(cfg *ServerConfig) { flush.Access = cfg.FileSystem; cfg.FileSystem = flush })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var once sync.Once
	release := func() { once.Do(func() { close(flush.release) }) }
	defer release()
	finished := make(chan error, 1)
	called := make(chan struct{}, 1)
	go func() { finished <- f.server.Quiesce(ctx, func() error { called <- struct{}{}; return nil }) }()
	select {
	case <-flush.entered:
	case <-ctx.Done():
		t.Fatal("metadata flush did not start")
	}
	if _, err := f.server.QuiesceProof(); !errors.Is(err, ErrQuiesceProofUnavailable) {
		t.Fatalf("proof before capture = %v", err)
	}
	f.server.mu.Lock()
	premature := f.server.quiesceProofScope != nil
	f.server.mu.Unlock()
	if premature {
		t.Fatal("proof scope was published before the fixed set finished flushing")
	}
	release()
	select {
	case err := <-finished:
		if !errors.Is(err, failure) {
			t.Fatalf("flush error = %v", err)
		}
	case <-ctx.Done():
		t.Fatal("failed flush did not join")
	}
	select {
	case <-called:
		t.Fatal("capture ran after a failed flush")
	default:
	}
	assertQuiesceProofScopeReleased(t, f.server)
}

func TestQuiesceProofScopeClearedOnCallbackFailurePanicAndCancel(t *testing.T) {
	for _, mode := range []string{"error", "panic", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			root := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
			child := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(cfg *ServerConfig) { cfg.NamespaceID = "child" })
			if err := root.server.AddNamespace("child", child.server); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			failure := errors.New("owned capture failure")
			var firstScope *quiesceProofScope
			var firstProof QuiesceProof
			var callbackErr error
			var returned error
			var panicked any
			func() {
				defer func() { panicked = recover() }()
				returned = root.server.Quiesce(ctx, func() error {
					root.server.mu.Lock()
					firstScope = root.server.quiesceProofScope
					root.server.mu.Unlock()
					firstProof, callbackErr = root.server.QuiesceProof()
					if callbackErr != nil {
						return callbackErr
					}
					if firstScope == nil || len(firstProof.Namespaces) != 2 {
						callbackErr = errors.New("capture lacks its fixed two-service scope")
						return callbackErr
					}
					// The returned DTO owns its namespace slice; editing it cannot change
					// this or a later callback's captured service identities.
					original := firstProof
					original.Namespaces = append([]QuiesceNamespaceProof(nil), firstProof.Namespaces...)
					firstProof.Namespaces[0].MetadataInstance = "outside mutation"
					again, err := root.server.QuiesceProof()
					if err != nil || !reflect.DeepEqual(again, original) {
						callbackErr = errors.New("proof result changed inside the fixed callback")
						return callbackErr
					}
					firstProof = original
					childProof, err := child.server.QuiesceProof()
					if err != nil || len(childProof.Namespaces) != 1 || childProof.Namespaces[0].NamespaceID != "child" {
						callbackErr = errors.New("nested callback lost its own fixed namespace scope")
						return callbackErr
					}
					if mode == "panic" {
						panic(failure)
					}
					if mode == "cancel" {
						cancel()
						return ctx.Err()
					}
					return failure
				})
			}()
			if callbackErr != nil {
				t.Fatal(callbackErr)
			}
			if mode == "panic" {
				if panicked != failure {
					t.Fatalf("callback panic = %v", panicked)
				}
			} else {
				if panicked != nil {
					t.Fatalf("unexpected callback panic: %v", panicked)
				}
				want := error(failure)
				if mode == "cancel" {
					want = context.Canceled
				}
				if !errors.Is(returned, want) {
					t.Fatalf("callback result = %v, want %v", returned, want)
				}
			}
			assertQuiesceProofScopeReleased(t, root.server)
			assertQuiesceProofScopeReleased(t, child.server)
			if err := root.server.Quiesce(t.Context(), func() error {
				root.server.mu.Lock()
				nextScope := root.server.quiesceProofScope
				root.server.mu.Unlock()
				if nextScope == nil || nextScope == firstScope {
					return errors.New("new callback reused the ended scope identity")
				}
				proof, err := root.server.QuiesceProof()
				if err != nil {
					return err
				}
				if !reflect.DeepEqual(proof, firstProof) {
					return errors.New("fresh callback changed original service identity")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			assertQuiesceProofScopeReleased(t, root.server)
			assertQuiesceProofScopeReleased(t, child.server)
		})
	}
}

func assertQuiesceProofScopeReleased(t *testing.T, s *Server) {
	t.Helper()
	s.mu.Lock()
	retained, barrier := s.quiesceProofScope != nil, s.quiescing
	s.mu.Unlock()
	if retained || barrier {
		t.Fatalf("callback retained scope=%t or mutation barrier=%t", retained, barrier)
	}
	if _, err := s.QuiesceProof(); !errors.Is(err, ErrQuiesceProofUnavailable) {
		t.Fatalf("proof outside callback = %v", err)
	}
}
