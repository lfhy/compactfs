package clusterruntime

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestMigrationOwnerDrainRegistryRetiresAndRoutesDetachedEnd(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	fence := testOwnerDrainFence()
	digest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("8", 64)
	op := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: token, FenceSHA256: digest}
	fence.OperationToken = token
	var held atomic.Bool
	var released atomic.Int32
	var endCalls atomic.Int32
	registry, err := NewMigrationOwnerDrainRegistry(MigrationOwnerDrainRegistryConfig{
		Parent: parent,
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{Fence: &fence, Operation: &op}, nil
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			if endCalls.Add(1) == 1 {
				return cm.MigrationAdminResult{}, errors.New("detached registry End lost")
			}
			ended := fence
			ended.OperationToken = ""
			return cm.MigrationAdminResult{Fence: &ended}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer registry.Close()
	quiesce := func(_ context.Context, callback func() error) error {
		held.Store(true)
		defer func() {
			held.Store(false)
			released.Add(1)
		}()
		return callback()
	}
	key := MigrationOwnerDrainGenerationKey("generation-1")
	if err := registry.Activate(context.Background(), key, MigrationOwnerDrainGenerationConfig{Quiesce: quiesce, Proof: func(context.Context) (json.RawMessage, error) { return json.RawMessage(`{"registry":"held"}`), nil }}); err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Begin(context.Background(), fence.MigrationID, token); err != nil {
		t.Fatal(err)
	}
	if !held.Load() {
		t.Fatal("generation barrier was not held")
	}
	proof, err := registry.Proof(context.Background(), op)
	if err != nil {
		t.Fatalf("Proof: %v", err)
	}
	if err := cm.ValidateMigrationOperationProofResult(proof, op); err != nil || string(proof.QuiesceEvidence) != `{"registry":"held"}` {
		t.Fatalf("proof=%+v err=%v", proof, err)
	}
	if err := registry.Retire(context.Background(), key); err != nil {
		t.Fatalf("Retire: %v", err)
	}
	if held.Load() || released.Load() != 1 {
		t.Fatalf("barrier held=%t releases=%d", held.Load(), released.Load())
	}
	if err := registry.Retire(context.Background(), key); err != nil {
		t.Fatalf("repeated Retire: %v", err)
	}
	wrong := op
	wrong.Token = strings.Repeat("9", 64)
	if _, err := registry.End(context.Background(), wrong); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("wrong End error=%v", err)
	}
	if _, err := registry.End(context.Background(), op); err == nil || !strings.Contains(err.Error(), "detached registry End lost") {
		t.Fatalf("first End error=%v", err)
	}
	if _, err := registry.End(context.Background(), op); err != nil {
		t.Fatalf("retry End: %v", err)
	}
	if endCalls.Load() != 2 {
		t.Fatalf("End calls=%d", endCalls.Load())
	}
}

func TestMigrationOwnerDrainRegistryCallerCancellationRetainsBeginOperation(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	fence := testOwnerDrainFence()
	digest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("a", 64)
	op := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: token, FenceSHA256: digest}
	fence.OperationToken = token
	beginRelease := make(chan struct{})
	beginStarted := make(chan struct{})
	registry, err := NewMigrationOwnerDrainRegistry(MigrationOwnerDrainRegistryConfig{
		Parent: parent,
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			close(beginStarted)
			<-beginRelease
			return cm.MigrationAdminResult{Fence: &fence, Operation: &op}, nil
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			ended := fence
			ended.OperationToken = ""
			return cm.MigrationAdminResult{Fence: &ended}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer registry.Close()
	if err := registry.Activate(context.Background(), "generation-cancel", MigrationOwnerDrainGenerationConfig{
		Quiesce: func(_ context.Context, callback func() error) error { return callback() },
	}); err != nil {
		t.Fatal(err)
	}
	beginCtx, cancelBegin := context.WithCancel(context.Background())
	beginResult := make(chan error, 1)
	go func() {
		_, err := registry.Begin(beginCtx, fence.MigrationID, token)
		beginResult <- err
	}()
	<-beginStarted
	cancelBegin()
	select {
	case err := <-beginResult:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Begin error=%v, want caller cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Begin remained blocked after caller cancellation")
	}
	close(beginRelease)
	deadline := time.Now().Add(time.Second)
	for {
		if _, err := registry.End(context.Background(), op); err == nil {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("retained End failed: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestMigrationOwnerDrainRegistryRetireWaitsForPendingBegin(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	fence := testOwnerDrainFence()
	digest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("b", 64)
	op := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: token, FenceSHA256: digest}
	fence.OperationToken = token
	beginRelease := make(chan struct{})
	var held atomic.Bool
	registry, err := NewMigrationOwnerDrainRegistry(MigrationOwnerDrainRegistryConfig{
		Parent: parent,
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{Fence: &fence, Operation: &op}, nil
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			ended := fence
			ended.OperationToken = ""
			return cm.MigrationAdminResult{Fence: &ended}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer registry.Close()
	if err := registry.Activate(context.Background(), "generation-pending", MigrationOwnerDrainGenerationConfig{
		Quiesce: func(_ context.Context, callback func() error) error {
			held.Store(true)
			defer held.Store(false)
			<-beginRelease
			return callback()
		},
	}); err != nil {
		t.Fatal(err)
	}
	beginDone := make(chan error, 1)
	go func() {
		_, err := registry.Begin(context.Background(), fence.MigrationID, token)
		beginDone <- err
	}()
	deadline := time.Now().Add(time.Second)
	for !held.Load() {
		if time.Now().After(deadline) {
			t.Fatal("Begin did not enter generation barrier")
		}
		time.Sleep(time.Millisecond)
	}
	retireDone := make(chan error, 1)
	go func() { retireDone <- registry.Retire(context.Background(), "generation-pending") }()
	select {
	case err := <-retireDone:
		t.Fatalf("Retire completed before pending Begin: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(beginRelease)
	if err := <-beginDone; err != nil {
		t.Fatal(err)
	}
	if err := <-retireDone; err != nil {
		t.Fatal(err)
	}
	if held.Load() {
		t.Fatal("barrier remained held after retirement")
	}
	if _, err := registry.End(context.Background(), op); err != nil {
		t.Fatal(err)
	}
}

func TestMigrationOwnerDrainRegistryCloseDoesNotClaimEnd(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	fence := testOwnerDrainFence()
	digest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("c", 64)
	op := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: token, FenceSHA256: digest}
	fence.OperationToken = token
	entered := make(chan struct{})
	var endCalls atomic.Int32
	registry, err := NewMigrationOwnerDrainRegistry(MigrationOwnerDrainRegistryConfig{
		Parent: parent,
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{Fence: &fence, Operation: &op}, nil
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			endCalls.Add(1)
			return cm.MigrationAdminResult{}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.Activate(context.Background(), "generation-close", MigrationOwnerDrainGenerationConfig{
		Quiesce: func(_ context.Context, callback func() error) error {
			close(entered)
			return callback()
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Begin(context.Background(), fence.MigrationID, token); err != nil {
		t.Fatal(err)
	}
	<-entered
	cancel()
	if err := registry.Close(); err != nil {
		t.Fatal(err)
	}
	if endCalls.Load() != 0 {
		t.Fatalf("Close invoked distributed End %d times", endCalls.Load())
	}
}
