package auth

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestQuiesceProofIsCallbackScoped(t *testing.T) {
	s, _ := testServer(t, testConfig(t))
	if _, err := s.QuiesceProof(); !errors.Is(err, ErrQuiesceProofUnavailable) {
		t.Fatalf("proof outside callback = %v", err)
	}
	var proof QuiesceProof
	if err := s.Quiesce(context.Background(), func() error {
		var err error
		proof, err = s.QuiesceProof()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if proof.Version != QuiesceProofVersion || proof.ClusterID != "auth-test" || proof.NodeID != NodeID || proof.Epoch != 1 || proof.Incarnation != "generation-one" || proof.Sequence != 0 {
		t.Fatalf("unexpected proof: %+v", proof)
	}
	if _, err := s.QuiesceProof(); !errors.Is(err, ErrQuiesceProofUnavailable) {
		t.Fatalf("proof after callback = %v", err)
	}
}

func TestQuiesceDrainsLocalMutationAdmission(t *testing.T) {
	s, _ := testServer(t, testConfig(t))
	entered := make(chan struct{})
	release := make(chan struct{})
	mutationDone := make(chan error, 1)
	quiesceDone := make(chan error, 1)
	go func() {
		quiesceDone <- s.Quiesce(context.Background(), func() error {
			close(entered)
			go func() {
				_, err := s.CreateNamespace(context.Background(), NamespacePolicy{Name: "blocked"})
				mutationDone <- err
			}()
			select {
			case <-release:
				return nil
			case <-time.After(time.Second):
				return errors.New("quiesce callback timeout")
			}
		})
	}()
	<-entered
	select {
	case err := <-mutationDone:
		t.Fatalf("mutation entered quiesced server: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	if err := <-quiesceDone; err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-mutationDone:
		if err != nil {
			t.Fatalf("mutation after quiesce: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("mutation did not resume after quiesce")
	}
}

func TestQuiesceHonorsCancellationWhileWaitingForMutation(t *testing.T) {
	s, _ := testServer(t, testConfig(t))
	s.mutationMu.Lock()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	called := make(chan struct{})
	go func() {
		done <- s.Quiesce(ctx, func() error {
			close(called)
			return nil
		})
	}()
	cancel()
	s.mutationMu.Unlock()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("quiesce cancellation = %v", err)
	}
	select {
	case <-called:
		t.Fatal("canceled quiesce invoked callback")
	default:
	}
}
