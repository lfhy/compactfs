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

func TestMigrationOwnerDrainSessionProofRequiresHeldBarrier(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	fence := testOwnerDrainFence()
	digest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("9", 64)
	op := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: token, FenceSHA256: digest}
	fence.OperationToken = token
	var held atomic.Bool
	session, err := NewMigrationOwnerDrainSession(MigrationOwnerDrainSessionConfig{
		Parent: parent,
		Quiesce: func(_ context.Context, callback func() error) error {
			held.Store(true)
			defer held.Store(false)
			return callback()
		},
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{Fence: &fence, Operation: &op}, nil
		},
		Proof: func(context.Context) (json.RawMessage, error) {
			if !held.Load() {
				t.Fatal("proof callback ran outside owner barrier")
			}
			return json.RawMessage(`{"owner":"held"}`), nil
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
	defer session.Close()
	if _, err := session.Begin(context.Background(), op.MigrationID, op.Token); err != nil {
		t.Fatal(err)
	}
	wrong := op
	wrong.Token = strings.Repeat("8", 64)
	if _, err := session.Proof(context.Background(), wrong); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("mismatched proof error=%v", err)
	}
	evidence, err := session.Proof(context.Background(), op)
	if err != nil || string(evidence) != `{"owner":"held"}` {
		t.Fatalf("proof=%s err=%v", evidence, err)
	}
	if _, err := session.End(context.Background(), op); err != nil {
		t.Fatal(err)
	}
	if _, err := session.Proof(context.Background(), op); err == nil {
		t.Fatal("proof succeeded after End")
	}
}

func TestMigrationOwnerDrainSessionHoldsQuiesceThroughEnd(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan struct{})
	var quiesced atomic.Bool
	var beginCalls, endCalls atomic.Int32
	fence := testOwnerDrainFence()
	baseDigest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("a", 64)
	op := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: token, FenceSHA256: baseDigest}
	fence.OperationToken = token
	session, err := NewMigrationOwnerDrainSession(MigrationOwnerDrainSessionConfig{
		Parent: parent,
		Quiesce: func(ctx context.Context, callback func() error) error {
			quiesced.Store(true)
			close(entered)
			defer quiesced.Store(false)
			return callback()
		},
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			beginCalls.Add(1)
			return cm.MigrationAdminResult{Fence: &fence, Operation: &op}, nil
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			endCalls.Add(1)
			ended := fence
			ended.OperationToken = ""
			return cm.MigrationAdminResult{Fence: &ended}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	result, err := session.Begin(context.Background(), fence.MigrationID, token)
	if err != nil || result.Operation == nil || *result.Operation != op {
		t.Fatalf("begin result=%+v err=%v", result, err)
	}
	<-entered
	if !quiesced.Load() {
		t.Fatal("owner barrier was released before End")
	}
	if got, err := session.End(context.Background(), op); err != nil || got.Fence == nil || got.Fence.OperationToken != "" {
		t.Fatalf("end result=%+v err=%v", got, err)
	}
	if quiesced.Load() {
		t.Fatal("owner barrier remained held after End")
	}
	if beginCalls.Load() != 1 || endCalls.Load() != 1 {
		t.Fatalf("callback counts begin=%d end=%d", beginCalls.Load(), endCalls.Load())
	}
}

func TestMigrationOwnerDrainSessionRejectsDifferentOperationAndRetriesEnd(t *testing.T) {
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
	var endCalls atomic.Int32
	session, err := NewMigrationOwnerDrainSession(MigrationOwnerDrainSessionConfig{
		Parent:  parent,
		Quiesce: func(_ context.Context, callback func() error) error { return callback() },
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{Fence: &fence, Operation: &op}, nil
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			if endCalls.Add(1) == 1 {
				return cm.MigrationAdminResult{}, errors.New("response lost")
			}
			ended := fence
			ended.OperationToken = ""
			return cm.MigrationAdminResult{Fence: &ended}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if _, err := session.Begin(context.Background(), fence.MigrationID, token); err != nil {
		t.Fatal(err)
	}
	wrong := op
	wrong.Token = strings.Repeat("c", 64)
	if _, err := session.End(context.Background(), wrong); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("wrong operation error=%v", err)
	}
	if _, err := session.End(context.Background(), op); err == nil || !strings.Contains(err.Error(), "response lost") {
		t.Fatalf("first End error=%v", err)
	}
	if _, err := session.End(context.Background(), op); err != nil {
		t.Fatalf("retry End: %v", err)
	}
	if endCalls.Load() != 2 {
		t.Fatalf("end callback calls=%d", endCalls.Load())
	}
}

func TestMigrationOwnerDrainSessionReleasesOnParentCancellation(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	fence := testOwnerDrainFence()
	digest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("d", 64)
	op := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: token, FenceSHA256: digest}
	fence.OperationToken = token
	released := make(chan struct{})
	session, err := NewMigrationOwnerDrainSession(MigrationOwnerDrainSessionConfig{
		Parent: parent,
		Quiesce: func(ctx context.Context, callback func() error) error {
			err := callback()
			close(released)
			return err
		},
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{Fence: &fence, Operation: &op}, nil
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			t.Fatal("End callback ran after parent cancellation")
			return cm.MigrationAdminResult{}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.Begin(context.Background(), fence.MigrationID, token); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case <-released:
	case <-time.After(2 * time.Second):
		t.Fatal("owner barrier did not release on parent cancellation")
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestMigrationOwnerDrainSessionReportsQuiesceRefusal(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	fence := testOwnerDrainFence()
	quiesceErr := errors.New("quiesce refused")
	session, err := NewMigrationOwnerDrainSession(MigrationOwnerDrainSessionConfig{
		Parent:  parent,
		Quiesce: func(context.Context, func() error) error { return quiesceErr },
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			t.Fatal("Begin callback ran after Quiesce refusal")
			return cm.MigrationAdminResult{}, nil
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			t.Fatal("End callback ran after Quiesce refusal")
			return cm.MigrationAdminResult{}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	ctx, cancelBegin := context.WithTimeout(context.Background(), time.Second)
	defer cancelBegin()
	if _, err := session.Begin(ctx, fence.MigrationID, strings.Repeat("e", 64)); !errors.Is(err, quiesceErr) {
		t.Fatalf("Begin error=%v, want quiesce refusal", err)
	}
}

func TestMigrationOwnerDrainSessionEndHonorsCallerCancellation(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	fence := testOwnerDrainFence()
	digest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("f", 64)
	op := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: token, FenceSHA256: digest}
	fence.OperationToken = token
	endStarted := make(chan struct{})
	endRelease := make(chan struct{})
	endReturned := make(chan struct{})
	session, err := NewMigrationOwnerDrainSession(MigrationOwnerDrainSessionConfig{
		Parent:  parent,
		Quiesce: func(ctx context.Context, callback func() error) error { return callback() },
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{Fence: &fence, Operation: &op}, nil
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			close(endStarted)
			<-endRelease
			close(endReturned)
			ended := fence
			ended.OperationToken = ""
			return cm.MigrationAdminResult{Fence: &ended}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if _, err := session.Begin(context.Background(), fence.MigrationID, token); err != nil {
		t.Fatal(err)
	}
	endCtx, cancelEnd := context.WithCancel(context.Background())
	endResult := make(chan error, 1)
	go func() {
		_, err := session.End(endCtx, op)
		endResult <- err
	}()
	select {
	case <-endStarted:
	case <-time.After(time.Second):
		t.Fatal("End callback did not start")
	}
	cancelEnd()
	select {
	case err := <-endResult:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("End error=%v, want caller cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("End remained blocked after caller cancellation")
	}
	close(endRelease)
	select {
	case <-endReturned:
	case <-time.After(time.Second):
		t.Fatal("End callback did not return")
	}
	if _, err := session.End(context.Background(), op); !errors.Is(err, errOwnerDrainSessionClosed) {
		t.Fatalf("second End error=%v, want closed session", err)
	}
}

func TestMigrationOwnerDrainSessionDetachesBarrierAndRetriesEnd(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	fence := testOwnerDrainFence()
	digest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("7", 64)
	op := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: token, FenceSHA256: digest}
	fence.OperationToken = token
	var held atomic.Bool
	var endCalls atomic.Int32
	released := make(chan struct{})
	session, err := NewMigrationOwnerDrainSession(MigrationOwnerDrainSessionConfig{
		Parent: parent,
		Quiesce: func(_ context.Context, callback func() error) error {
			held.Store(true)
			defer func() {
				held.Store(false)
				close(released)
			}()
			return callback()
		},
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{Fence: &fence, Operation: &op}, nil
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			if endCalls.Add(1) == 1 {
				return cm.MigrationAdminResult{}, errors.New("detached End response lost")
			}
			ended := fence
			ended.OperationToken = ""
			return cm.MigrationAdminResult{Fence: &ended}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if _, err := session.Begin(context.Background(), fence.MigrationID, token); err != nil {
		t.Fatal(err)
	}
	if !held.Load() {
		t.Fatal("owner barrier was not held after Begin")
	}
	if err := session.Detach(context.Background()); err != nil {
		t.Fatalf("Detach: %v", err)
	}
	if err := session.Detach(context.Background()); err != nil {
		t.Fatalf("repeated Detach: %v", err)
	}
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("Detach did not release owner barrier")
	}
	if held.Load() {
		t.Fatal("owner barrier remained held after Detach")
	}
	if _, err := session.End(context.Background(), op); err == nil || !strings.Contains(err.Error(), "detached End response lost") {
		t.Fatalf("first detached End error=%v", err)
	}
	if _, err := session.End(context.Background(), op); err != nil {
		t.Fatalf("retry detached End: %v", err)
	}
	if endCalls.Load() != 2 {
		t.Fatalf("detached End callback calls=%d", endCalls.Load())
	}
}

func testOwnerDrainFence() cm.MigrationFence {
	return cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: strings.Repeat("1", 32), AuthorityMigrationID: strings.Repeat("2", 32), NativeMigrationID: strings.Repeat("3", 32),
		Destination: cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1},
		Source: cm.MigrationCut{Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1,
			ClusterID: "owner-drain", NodeID: "node-a", Incarnation: "generation-a", Epoch: 1, Last: 1, Committed: 1, Applied: 1, HeadHash: strings.Repeat("a", 32)},
	}
}
