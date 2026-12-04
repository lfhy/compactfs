package authority

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

// These tests reuse real three-voter weighted Authority and synthetic native
// participants. The controlled lock owner establishes local contention only;
// it is not remote Auth Apply, an actual Auth owner drain or a product rollout.
// An owner remains held until the operation has returned, so a wall-clock
// deadline is only a test failure bound, never a quorum/fencing substitute.
const migrationQuiesceLockTestWait = 2 * time.Second

type migrationQuiesceTestOwner struct {
	kind    string
	held    chan struct{}
	release chan struct{}
	done    chan struct{}
	once    sync.Once
	err     error
}

// One child context covers one controlled attempt and all ordinary waiters
// started by that attempt. finished channels are independent of result channels:
// cleanup must join even after a result was consumed, or a failure skipped it.
type migrationQuiesceTestRound struct {
	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.Mutex
	owners   []*migrationQuiesceTestOwner
	finished []<-chan struct{}
	once     sync.Once
}

func newMigrationQuiesceTestRound(t *testing.T, parent context.Context) *migrationQuiesceTestRound {
	t.Helper()
	ctx, cancel := context.WithCancel(parent)
	round := &migrationQuiesceTestRound{ctx: ctx, cancel: cancel}
	t.Cleanup(func() { round.cleanup(t) })
	return round
}

func (round *migrationQuiesceTestRound) addOwner(owner *migrationQuiesceTestOwner) {
	round.mu.Lock()
	round.owners = append(round.owners, owner)
	round.mu.Unlock()
	// A callback can publish its owner concurrently with cleanup. In that
	// case cancellation also releases it, before cleanup joins the operation.
	if round.ctx.Err() != nil {
		owner.once.Do(func() { close(owner.release) })
	}
}

func (round *migrationQuiesceTestRound) start(fn func()) {
	finished := make(chan struct{})
	round.mu.Lock()
	round.finished = append(round.finished, finished)
	round.mu.Unlock()
	go func() { defer close(finished); fn() }()
}

func (round *migrationQuiesceTestRound) cleanup(t *testing.T) {
	t.Helper()
	round.once.Do(func() {
		// Cancellation precedes releasing a reverse owner: an old blocked
		// fence must not resume later and install into the next fixture leaf.
		round.cancel()
		round.mu.Lock()
		owners := append([]*migrationQuiesceTestOwner(nil), round.owners...)
		finished := append([]<-chan struct{}(nil), round.finished...)
		round.mu.Unlock()
		for _, owner := range owners {
			owner.once.Do(func() { close(owner.release) })
		}
		for i, completed := range finished {
			select {
			case <-completed:
			case <-time.After(migrationQuiesceLockTestWait):
				t.Errorf("controlled operation %d did not join after cancellation/owner release", i)
			}
		}
		// Include owners registered after the first snapshot. A join failure
		// already fails this leaf; its parent must not run another shared leaf.
		round.mu.Lock()
		owners = append([]*migrationQuiesceTestOwner(nil), round.owners...)
		round.mu.Unlock()
		for _, owner := range owners {
			releaseMigrationQuiesceTestOwner(t, owner)
		}
	})
}

func startMigrationQuiesceTestOwner(ctx context.Context, a *Authority, kind string) *migrationQuiesceTestOwner {
	owner := &migrationQuiesceTestOwner{kind: kind, held: make(chan struct{}), release: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(owner.done)
		switch kind {
		case "gate":
			owner.err = a.acquire(ctx)
			if owner.err != nil {
				close(owner.held)
				return
			}
			defer a.release()
		case "apply":
			a.raftApplyMu.Lock()
			defer a.raftApplyMu.Unlock()
		default:
			owner.err = errors.New("unknown migration test lock owner")
			close(owner.held)
			return
		}
		close(owner.held)
		select {
		case <-owner.release:
		case <-ctx.Done():
		}
	}()
	return owner
}

func waitMigrationQuiesceTestOwner(t *testing.T, owners <-chan *migrationQuiesceTestOwner) *migrationQuiesceTestOwner {
	t.Helper()
	var owner *migrationQuiesceTestOwner
	select {
	case owner = <-owners:
	case <-time.After(migrationQuiesceLockTestWait):
		t.Fatal("quiesce did not publish its controlled lock owner")
	}
	select {
	case <-owner.held:
		if owner.err != nil {
			t.Fatal(owner.err)
		}
	case <-time.After(migrationQuiesceLockTestWait):
		t.Fatal("controlled migration owner did not acquire its lock")
	}
	return owner
}

func releaseMigrationQuiesceTestOwner(t *testing.T, owner *migrationQuiesceTestOwner) {
	t.Helper()
	owner.once.Do(func() { close(owner.release) })
	select {
	case <-owner.done:
	case <-time.After(migrationQuiesceLockTestWait):
		t.Error("controlled migration owner did not release/join")
	}
}

func contendedMigrationQuiesce(round *migrationQuiesceTestRound, a *Authority, kind string, owners chan<- *migrationQuiesceTestOwner, callbackErrors chan<- error) MigrationQuiesceFunc {
	return func(ctx context.Context, callback func() error) (json.RawMessage, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		owner := startMigrationQuiesceTestOwner(round.ctx, a, kind)
		round.addOwner(owner)
		owners <- owner
		select {
		case <-owner.held:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if owner.err != nil {
			return nil, owner.err
		}
		err := callback()
		if callbackErrors != nil {
			callbackErrors <- err
		}
		if err != nil {
			return nil, err
		}
		return json.RawMessage(`{"fixture":"migration-lock-contention-only","production_owner_drain":false}`), nil
	}
}

func assertOrdinaryViewWaitsForMigrationTestOwner(t *testing.T, round *migrationQuiesceTestRound, a *Authority, owner *migrationQuiesceTestOwner) {
	t.Helper()
	viewStarted, viewDone := make(chan struct{}), make(chan error, 1)
	callbackRan := make(chan struct{})
	round.start(func() {
		close(viewStarted)
		viewDone <- a.ViewBarrier(round.ctx, func(Status) error { close(callbackRan); return nil })
	})
	<-viewStarted
	var acquireDone chan error
	if owner.kind == "gate" {
		acquireStarted := make(chan struct{})
		acquireDone = make(chan error, 1)
		round.start(func() {
			close(acquireStarted)
			err := a.acquire(round.ctx)
			if err == nil {
				a.release()
			}
			acquireDone <- err
		})
		<-acquireStarted
	}
	select {
	case err := <-viewDone:
		t.Fatalf("ordinary View returned while its owner remained held: %v", err)
	case err := <-acquireDone:
		t.Fatalf("ordinary acquire returned while its gate remained held: %v", err)
	case <-callbackRan:
		t.Fatal("ordinary View callback ran while its owner remained held")
	case <-time.After(25 * time.Millisecond):
	}
	releaseMigrationQuiesceTestOwner(t, owner)
	if acquireDone != nil {
		select {
		case err := <-acquireDone:
			if err != nil {
				t.Fatalf("ordinary acquire did not retain blocking success: %v", err)
			}
		case <-time.After(migrationQuiesceLockTestWait):
			t.Fatal("ordinary acquire did not resume after gate release")
		}
	}
	select {
	case err := <-viewDone:
		if err != nil {
			t.Fatalf("ordinary View did not retain blocking success: %v", err)
		}
	case <-time.After(migrationQuiesceLockTestWait):
		t.Fatal("ordinary View did not resume after owner release")
	}
	select {
	case <-callbackRan:
	default:
		t.Fatal("successful ordinary View skipped its callback")
	}
}

func TestMigrationSourceCaptureNativeQuiesceContentionRefusesWithoutWaiting(t *testing.T) {
	for _, kind := range []string{"gate", "apply"} {
		t.Run(kind, func(t *testing.T) {
			f := newSourceCaptureTestCluster(t)
			a, request := f.nodes["a"], sourceCaptureTestRequest()
			round := newMigrationQuiesceTestRound(t, f.ctx)
			defer round.cleanup(t)
			before := a.Status()
			owners := make(chan *migrationQuiesceTestOwner, 1)
			callbackErrors := make(chan error, 1)
			type outcome struct {
				capture MigrationSourceCapture
				err     error
			}
			done := make(chan outcome, 1)
			round.start(func() {
				capture, err := a.CaptureMigrationSource(round.ctx, request, contendedMigrationQuiesce(round, a, kind, owners, callbackErrors))
				done <- outcome{capture, err}
			})
			owner := waitMigrationQuiesceTestOwner(t, owners)
			select {
			case result := <-done:
				if !errors.Is(result.err, ErrNotReady) || errors.Is(result.err, ErrDiverged) || !reflect.DeepEqual(result.capture, MigrationSourceCapture{}) {
					t.Fatalf("native-held %s contention did not return zero/ErrNotReady: %v", kind, result.err)
				}
			case <-time.After(migrationQuiesceLockTestWait):
				t.Fatalf("native-held source capture waited for controlled %s owner", kind)
			}
			if err := <-callbackErrors; !errors.Is(err, ErrNotReady) || errors.Is(err, ErrDiverged) {
				t.Fatalf("callback refusal classification: %v", err)
			}
			if a.migrationFencePending.Load() {
				t.Fatal("source contention created a pending fence")
			}
			if _, ok := a.MigrationFence(); ok {
				t.Fatal("source contention installed a fence")
			}
			if !reflect.DeepEqual(before, a.Status()) {
				t.Fatal("source contention changed active generation/cut")
			}
			assertOrdinaryViewWaitsForMigrationTestOwner(t, round, a, owner)
			fresh, err := a.CaptureMigrationSource(f.ctx, request, sourceCaptureTestQuiesce)
			if err != nil {
				t.Fatalf("fresh explicit retry after %s release: %v", kind, err)
			}
			if fresh.Authority.Source != migrationCutFromStatus(before, consensusEngine{ID: EngineWeightedRaft, Version: EngineVersionV1}) {
				t.Fatal("contention retry refreshed the source application cut")
			}
		})
	}
}

func assertMigrationFenceHandlerContention(t *testing.T, f *sourceCaptureTestCluster, fence MigrationFence, kind string) {
	t.Helper()
	a := f.nodes["a"]
	round := newMigrationQuiesceTestRound(t, f.ctx)
	defer round.cleanup(t)
	before := a.Status()
	beforeFence, beforeFenced := a.MigrationFence()
	beforePending := a.migrationFencePending.Load()
	owners := make(chan *migrationQuiesceTestOwner, 1)
	callbackErrors := make(chan error, 1)
	handler := AdminMigrationHandlerWithQuiesce(a, contendedMigrationQuiesce(round, a, kind, owners, callbackErrors))
	raw, err := json.Marshal(MigrationFenceRequest{Fence: fence})
	if err != nil {
		t.Fatal(err)
	}
	type outcome struct {
		value any
		err   error
	}
	done := make(chan outcome, 1)
	round.start(func() {
		value, err := handler(round.ctx, cluster.Principal{ID: "operator", Roles: []string{"admin"}}, MethodMigrationFence, raw)
		done <- outcome{value, err}
	})
	waitMigrationQuiesceTestOwner(t, owners)
	select {
	case result := <-done:
		var remote *cluster.RPCError
		proof, ok := result.value.(MigrationAdminResult)
		if !errors.As(result.err, &remote) || remote.Code != cluster.CodeUnavailable || !ok || !reflect.DeepEqual(proof, MigrationAdminResult{}) {
			t.Fatalf("native-held fence %s contention returned proof/wrong classification: value=%+v err=%v", kind, result.value, result.err)
		}
	case <-time.After(migrationQuiesceLockTestWait):
		t.Fatalf("native-held fence waited for controlled %s owner", kind)
	}
	if err := <-callbackErrors; !errors.Is(err, ErrNotReady) || errors.Is(err, ErrDiverged) || errors.Is(err, ErrIndeterminate) {
		t.Fatalf("pre-proposal contention was classified as corruption/unknown: %v", err)
	}
	// Call the public SDK entry while this same owner remains held. A private
	// handler-only try mode would leave native.Quiesce -> public fence unsafe.
	publicDone := make(chan error, 1)
	round.start(func() { publicDone <- a.InstallMigrationFence(round.ctx, fence) })
	select {
	case err := <-publicDone:
		if !errors.Is(err, ErrNotReady) || errors.Is(err, ErrDiverged) || errors.Is(err, ErrIndeterminate) {
			t.Fatalf("public fence contention classification: %v", err)
		}
	case <-time.After(migrationQuiesceLockTestWait):
		t.Fatalf("public fence waited for controlled %s owner", kind)
	}
	if a.migrationFencePending.Load() != beforePending {
		t.Fatal("pre-proposal refusal changed pending fence state")
	}
	gotFence, gotFenced := a.MigrationFence()
	if gotFenced != beforeFenced || gotFence != beforeFence {
		t.Fatal("pre-proposal refusal changed durable fence")
	}
	if !reflect.DeepEqual(before, a.Status()) {
		t.Fatal("pre-proposal refusal retired/reactivated or changed source")
	}
}

func TestMigrationFenceQuiesceInitialAndExactRetryContentionReturnNoProof(t *testing.T) {
	f := newSourceCaptureTestCluster(t)
	a := f.nodes["a"]
	capture, err := a.CaptureMigrationSource(f.ctx, sourceCaptureTestRequest(), sourceCaptureTestQuiesce)
	if err != nil {
		t.Fatal(err)
	}
	fence := sourceCaptureTestFence(capture)
	for _, kind := range []string{"gate", "apply"} {
		if !t.Run("initial-"+kind, func(t *testing.T) { assertMigrationFenceHandlerContention(t, f, fence, kind) }) {
			return
		}
	}
	// Public InstallMigrationFence also uses try-only contention handling, so
	// the existing SDK pattern native.Quiesce -> public fence is protected.
	if err := a.InstallMigrationFence(f.ctx, fence); err != nil {
		t.Fatalf("public initial fence after refusals: %v", err)
	}
	if a.Status().Active || a.migrationFencePending.Load() {
		t.Fatal("durable fence did not retain original retired/pending state")
	}
	beforeRaft := a.RaftStatus()
	for _, kind := range []string{"gate", "apply"} {
		if !t.Run("same-fence-"+kind, func(t *testing.T) { assertMigrationFenceHandlerContention(t, f, fence, kind) }) {
			return
		}
	}
	handler := AdminMigrationHandlerWithQuiesce(a, sourceCaptureTestQuiesce)
	raw, err := json.Marshal(MigrationFenceRequest{Fence: fence})
	if err != nil {
		t.Fatal(err)
	}
	value, err := handler(f.ctx, cluster.Principal{ID: "operator", Roles: []string{"admin"}}, MethodMigrationFence, raw)
	proof, ok := value.(MigrationAdminResult)
	if err != nil || !ok || !proof.Quiesced || proof.ProofVersion != MigrationProofVersion || proof.Fence == nil || *proof.Fence != fence || proof.StableCut != fence.Source {
		t.Fatalf("same-fence explicit retry did not restore exact proof: value=%+v err=%v", value, err)
	}
	if a.RaftStatus().Last != beforeRaft.Last {
		t.Fatal("exact retry appended another control log entry")
	}
	if a.Status().Active || a.migrationFencePending.Load() {
		t.Fatal("same-fence retry reactivated source or retained pending")
	}
}

func TestMigrationQuiescePublicCancellationAndClosedPriority(t *testing.T) {
	f := newSourceCaptureTestCluster(t)
	a, request := f.nodes["a"], sourceCaptureTestRequest()
	capture, err := a.CaptureMigrationSource(f.ctx, request, sourceCaptureTestQuiesce)
	if err != nil {
		t.Fatal(err)
	}
	fence := sourceCaptureTestFence(capture)
	round := newMigrationQuiesceTestRound(t, f.ctx)
	defer round.cleanup(t)
	owners := make(chan *migrationQuiesceTestOwner, 1)
	controlled := startMigrationQuiesceTestOwner(round.ctx, a, "gate")
	round.addOwner(controlled)
	owners <- controlled
	owner := waitMigrationQuiesceTestOwner(t, owners)
	canceled, cancel := context.WithCancel(f.ctx)
	cancel()
	called := false
	quiesce := func(context.Context, func() error) (json.RawMessage, error) {
		called = true
		return nil, errors.New("canceled capture entered quiesce")
	}
	got, err := a.CaptureMigrationSource(canceled, request, quiesce)
	if !errors.Is(err, context.Canceled) || !reflect.DeepEqual(got, MigrationSourceCapture{}) || called {
		t.Fatalf("capture cancellation lost priority: %v called=%t", err, called)
	}
	if err := a.InstallMigrationFence(canceled, fence); !errors.Is(err, context.Canceled) {
		t.Fatalf("fence cancellation lost priority to contention: %v", err)
	}
	releaseMigrationQuiesceTestOwner(t, owner)
	if err := a.Check(f.ctx); err != nil {
		t.Fatalf("canceled try leaked gate ownership: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	got, err = a.CaptureMigrationSource(f.ctx, request, sourceCaptureTestQuiesce)
	if !errors.Is(err, ErrClosed) || !reflect.DeepEqual(got, MigrationSourceCapture{}) {
		t.Fatalf("closed capture classification/zero result: %v", err)
	}
	if err := a.InstallMigrationFence(f.ctx, fence); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed fence classification: %v", err)
	}
	got, err = a.CaptureMigrationSource(canceled, request, quiesce)
	if !errors.Is(err, context.Canceled) || !reflect.DeepEqual(got, MigrationSourceCapture{}) || called {
		t.Fatalf("closed capture cancellation priority: %v", err)
	}
	if err := a.InstallMigrationFence(canceled, fence); !errors.Is(err, context.Canceled) {
		t.Fatalf("closed fence cancellation priority: %v", err)
	}
}
