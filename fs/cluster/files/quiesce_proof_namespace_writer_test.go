package files

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
)

// This regression deliberately uses only the pre-fix Server fields and APIs,
// so the exact file can be overlaid on the old production source. The outer
// Quiesce holds namespaceMu.RLock; a failed TryRLock therefore proves that a
// real writer has queued, without a sleep or a production hook.
func TestQuiesceProofWithQueuedNamespaceWriter(t *testing.T) {
	for _, operation := range []string{"add_namespace", "close"} {
		t.Run(operation, func(t *testing.T) {
			root := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
			existing := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(cfg *ServerConfig) { cfg.NamespaceID = "existing" })
			if err := root.server.AddNamespace("existing", existing.server); err != nil {
				t.Fatal(err)
			}
			var added *integrationFixture
			if operation == "add_namespace" {
				added = newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(cfg *ServerConfig) { cfg.NamespaceID = "later" })
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			entered, readProof, finishCapture := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var readOnce, finishOnce sync.Once
			releaseProof := func() { readOnce.Do(func() { close(readProof) }) }
			releaseCapture := func() { finishOnce.Do(func() { close(finishCapture) }) }
			defer releaseProof()
			defer releaseCapture()
			type result struct {
				proof QuiesceProof
				err   error
			}
			captured, quiesced, writerDone := make(chan result, 1), make(chan error, 1), make(chan error, 1)
			go func() {
				quiesced <- root.server.Quiesce(ctx, func() error {
					close(entered)
					<-readProof
					proof, err := root.server.QuiesceProof()
					captured <- result{proof, err}
					<-finishCapture
					return err
				})
			}()
			select {
			case <-entered:
			case err := <-quiesced:
				t.Fatalf("Quiesce ended before capture: %v", err)
			case <-ctx.Done():
				t.Fatal("capture did not start")
			}
			go func() {
				if operation == "add_namespace" {
					writerDone <- root.server.AddNamespace("later", added.server)
				} else {
					writerDone <- root.server.Close(ctx)
				}
			}()
			for {
				if !root.server.namespaceMu.TryRLock() {
					break
				}
				root.server.namespaceMu.RUnlock()
				select {
				case err := <-writerDone:
					t.Fatalf("namespace writer passed the active outer read lock: %v", err)
				case <-ctx.Done():
					t.Fatal("namespace writer never queued")
				default:
					runtime.Gosched()
				}
			}
			releaseProof()
			select {
			case got := <-captured:
				if got.err != nil {
					t.Fatalf("proof with queued namespace writer: %v", got.err)
				}
				if len(got.proof.Namespaces) != 2 || got.proof.Namespaces[0].NamespaceID != "" || got.proof.Namespaces[1].NamespaceID != "existing" {
					t.Fatalf("proof lost the fixed callback namespace set: %+v", got.proof)
				}
			case <-ctx.Done():
				t.Fatal("QuiesceProof deadlocked behind the queued namespace writer")
			}
			select {
			case err := <-writerDone:
				t.Fatalf("namespace writer completed before capture returned: %v", err)
			default:
			}
			releaseCapture()
			select {
			case err := <-quiesced:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("Quiesce did not join")
			}
			select {
			case err := <-writerDone:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("namespace writer did not join")
			}
			if operation == "add_namespace" {
				if err := root.server.Quiesce(ctx, func() error {
					proof, err := root.server.QuiesceProof()
					if err != nil {
						return err
					}
					if len(proof.Namespaces) != 3 || proof.Namespaces[2].NamespaceID != "later" {
						return errors.New("next callback did not capture the newly published namespace")
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
