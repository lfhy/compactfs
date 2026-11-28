package authority

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
	bolt "go.etcd.io/bbolt"
)

// A real single-voter HashiCorp runtime and native bbolt domain. The existing
// journal hook pauses after the durable Authority transaction but before RAM
// publication: RAM Pending=false/Last=0 cannot prove that the FSM is complete.
// Retain the listening socket through Start, and join the Authority before
// releasing the native DB. No status/activation/watermark is manufactured.
type hashicorpBootstrapPrefixFixture struct {
	ctx       context.Context
	cancel    context.CancelFunc
	a         *Authority
	runtime   *authorityHashiCorpRaft
	db        *bolt.DB
	directory string
	entered   chan struct{}
	release   chan struct{}
	applied   chan struct{}
	unblock   sync.Once
	firstSync sync.Once
	calls     atomic.Uint64
	callers   sync.WaitGroup
}

func newHashicorpBootstrapPrefixFixture(t *testing.T, activate func(context.Context, *Authority) error) *hashicorpBootstrapPrefixFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	f := &hashicorpBootstrapPrefixFixture{
		ctx: ctx, cancel: cancel, directory: t.TempDir(),
		entered: make(chan struct{}), release: make(chan struct{}), applied: make(chan struct{}),
	}
	var err error
	f.db, err = bolt.Open(filepath.Join(f.directory, "native.db"), 0600, nil)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	// Register this before acquiring later resources so every setup failure
	// still releases the original native owner.
	t.Cleanup(func() {
		if err := f.db.Close(); err != nil {
			t.Errorf("close Bootstrap native DB: %v", err)
		}
	})
	if err := f.db.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucket([]byte("native")); return err }); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	address := listener.Addr().String()
	cfg := hashicorpMarkerConfig(t, filepath.Join(f.directory, "authority"))
	cfg.Role, cfg.ReplicationTimeout = Leader, 10*time.Second
	cfg.Hashicorp.Bind, cfg.Hashicorp.Advertise, cfg.Hashicorp.Members[0].Address = address, address, address
	cfg.Hashicorp.Heartbeat, cfg.Hashicorp.Election, cfg.Hashicorp.LeaderLease = 100*time.Millisecond, 100*time.Millisecond, 50*time.Millisecond
	cfg.Hashicorp.Transport.Listen = func(string, string) (net.Listener, error) { return listener, nil }
	f.a, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		f.releaseJournal()
		f.cancel()
		if err := f.a.Close(); err != nil {
			t.Errorf("close HashiCorp Bootstrap fixture: %v", err)
		}
		f.callers.Wait()
	})
	if err := f.a.Register("native-bootstrap", func(_ context.Context, sequence uint64, payload []byte) error {
		// Even shutdown must join this borrowed resource. The journal pause
		// deliberately ignores cancellation, as the old public call can return
		// while its already committed FSM still owns this native operation.
		if err := f.db.Update(func(tx *bolt.Tx) error {
			b := tx.Bucket([]byte("native"))
			var raw [8]byte
			binary.BigEndian.PutUint64(raw[:], sequence)
			if err := b.Put([]byte("sequence"), raw[:]); err != nil {
				return err
			}
			return b.Put([]byte("payload"), payload)
		}); err != nil {
			return err
		}
		if err := f.db.Sync(); err != nil {
			return err
		}
		f.calls.Add(1)
		f.firstSync.Do(func() { close(f.applied) })
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.a.RegisterWatermark("native-bootstrap", func(context.Context) (uint64, error) {
		sequence, _, err := f.native()
		return sequence, err
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.a.StartHashiCorpRaft(ctx, func(call context.Context, _ Status) error {
		if activate != nil {
			return activate(call, f.a)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	f.runtime, err = f.a.hashicorpRuntime()
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *hashicorpBootstrapPrefixFixture) releaseJournal() {
	f.unblock.Do(func() { close(f.release) })
}

func (f *hashicorpBootstrapPrefixFixture) native() (uint64, string, error) {
	var sequence uint64
	var payload string
	err := f.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("native"))
		if raw := b.Get([]byte("sequence")); len(raw) == 8 {
			sequence = binary.BigEndian.Uint64(raw)
		}
		payload = string(b.Get([]byte("payload")))
		return nil
	})
	return sequence, payload, err
}

func (f *hashicorpBootstrapPrefixFixture) call(fn func() error) <-chan error {
	result := make(chan error, 1)
	f.callers.Add(1)
	go func() { defer f.callers.Done(); result <- fn() }()
	return result
}

func (f *hashicorpBootstrapPrefixFixture) logCut(t *testing.T, stage string, extra any) {
	t.Helper()
	var disk Status
	if err := f.a.db.View(func(tx *bolt.Tx) error { return json.Unmarshal(tx.Bucket(stateBucket).Get(stateKey), &disk) }); err != nil {
		t.Fatal(err)
	}
	sequence, payload, err := f.native()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(map[string]any{
		"stage": stage, "journal_disk": disk, "journal_ram": f.a.journalStatus(),
		"raft": f.runtime.node.Status(), "native_seq": sequence, "native_payload": payload,
		"native_calls": f.calls.Load(), "extra": extra,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("HASHICORP_BOOTSTRAP_CUT %s", raw)
}

// Start and cancel the first actual public call. Observe reactivation's own
// committed Barrier before launching the second Bootstrap: its activation
// worker is now blocked behind the paused FSM, so a later Commit increase is
// caused by the new operation. Durable log decoding, never AppliedIndex, proves
// whether that operation appended an application command or an empty Barrier.
func (f *hashicorpBootstrapPrefixFixture) pauseCancelledFirst(t *testing.T, operation string) uint64 {
	t.Helper()
	hashicorpReadWaitUntil(t, f.ctx, "initial Bootstrap fixture activation", func() bool { return f.a.Status().Active })
	var journalCalls atomic.Uint64
	f.a.afterJournalTxBeforeRAM = func() {
		if journalCalls.Add(1) == 1 {
			close(f.entered)
			<-f.release
		}
	}
	old, cancelOld := context.WithCancel(f.ctx)
	defer cancelOld()
	first := f.call(func() error {
		if operation == "bootstrap" {
			return f.a.Bootstrap(old, "native-bootstrap", []byte("first-payload"))
		}
		_, err := f.a.Commit(old, "native-bootstrap", []byte("first-payload"))
		return err
	})
	select {
	case <-f.entered:
	case err := <-first:
		t.Fatalf("first public %s escaped journal pause: %v", operation, err)
	case <-f.ctx.Done():
		t.Fatal("first public command did not reach journal-before-RAM pause")
	}
	firstIndex := f.runtime.node.Status().Commit
	state := f.a.journalStatus()
	sequence, _, err := f.native()
	if err != nil || state.Last != 0 || state.Pending || sequence != 0 || f.calls.Load() != 0 {
		t.Fatalf("journal-before-RAM window absent: state=%+v native=%d calls=%d err=%v", state, sequence, f.calls.Load(), err)
	}
	f.logCut(t, "first-committed-before-RAM", map[string]any{"public_operation": operation})
	cancelOld()
	if err := hashicorpReadWaitResult(t, f.ctx, first); !errors.Is(err, context.Canceled) || !errors.Is(err, ErrIndeterminate) {
		t.Fatalf("cancelled first public %s: %v", operation, err)
	}
	if err := f.a.acquire(f.ctx); err != nil {
		t.Fatal(err)
	}
	f.a.release()
	hashicorpReadWaitUntil(t, f.ctx, "real reactivation Barrier committed behind first FSM", func() bool {
		return f.runtime.node.Status().Commit > firstIndex
	})
	previous := f.runtime.node.Status().Commit
	f.logCut(t, "reactivation-barrier-before-second", map[string]any{"previous_commit": previous})
	return previous
}

func (f *hashicorpBootstrapPrefixFixture) waitSecondCommitted(t *testing.T, previous uint64, result <-chan error) {
	t.Helper()
	hashicorpReadWaitUntil(t, f.ctx, "second Bootstrap's real committed log", func() bool {
		select {
		case err := <-result:
			t.Fatalf("second Bootstrap returned before the unfinished FSM: %v", err)
		default:
		}
		return len(f.a.gate) == 0 && f.runtime.node.Status().Commit > previous
	})
	if state := f.a.journalStatus(); state.Last != 0 || state.Pending || f.calls.Load() != 0 {
		t.Fatalf("first FSM completed before explicit release: state=%+v calls=%d", state, f.calls.Load())
	}
	f.logCut(t, "second-log-committed-first-FSM-still-paused", nil)
}

func (f *hashicorpBootstrapPrefixFixture) assertNative(t *testing.T, sequence uint64, payload string) {
	t.Helper()
	got, value, err := f.native()
	if err != nil || got != sequence || value != payload || f.calls.Load() != sequence {
		t.Errorf("native Apply/Sync changed: sequence=%d payload=%q calls=%d error=%v", got, value, f.calls.Load(), err)
	}
}

func (f *hashicorpBootstrapPrefixFixture) assertDurableCommands(t *testing.T, payloads ...string) {
	t.Helper()
	if err := f.a.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := raftstore.OpenReadOnly(filepath.Join(f.directory, "authority", hashicorpStateDirName, hashicorpStoreFileName))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	last, err := store.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	type commandRecord struct {
		Index uint64 `json:"index"`
		Entry Entry  `json:"entry"`
	}
	var commands []commandRecord
	var barriers []uint64
	for index := uint64(1); index <= last; index++ {
		var log raft.Log
		if err := store.GetLog(index, &log); err != nil {
			t.Fatal(err)
		}
		switch log.Type {
		case raft.LogCommand:
			entry, err := DecodeCommand(log.Data, MaxCommandPayloadBytes)
			if err != nil {
				t.Fatal(err)
			}
			commands = append(commands, commandRecord{Index: index, Entry: entry})
		case raft.LogBarrier:
			if len(log.Data) != 0 {
				t.Fatalf("Barrier has application bytes: %+v", log)
			}
			barriers = append(barriers, index)
		}
	}
	raw, err := json.Marshal(map[string]any{"last_index": last, "commands": commands, "barrier_indices": barriers})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("HASHICORP_BOOTSTRAP_DURABLE_LOG %s", raw)
	if len(commands) != len(payloads) {
		t.Errorf("Bootstrap appended an extra actual application command: got=%d want=%d commands=%+v", len(commands), len(payloads), commands)
	}
	for i, command := range commands {
		if i >= len(payloads) {
			break
		}
		if command.Entry.Sequence != uint64(i+1) || command.Entry.Domain != "native-bootstrap" || string(command.Entry.Payload) != payloads[i] {
			t.Errorf("durable application command %d differs: %+v want payload=%q", i, command, payloads[i])
		}
	}
}

func TestHashiCorpBootstrapWaitsForJournalBeforeRAMPrefix(t *testing.T) {
	for _, operation := range []string{"commit", "bootstrap"} {
		t.Run(operation, func(t *testing.T) {
			f := newHashicorpBootstrapPrefixFixture(t, nil)
			previous := f.pauseCancelledFirst(t, operation)
			second := f.call(func() error { return f.a.Bootstrap(f.ctx, "native-bootstrap", []byte("second-conflicting-seed")) })
			f.waitSecondCommitted(t, previous, second)
			f.releaseJournal()
			if err := hashicorpReadWaitResult(t, f.ctx, second); err != nil {
				t.Errorf("Bootstrap failed after first real FSM completed: %v", err)
			}
			f.assertNative(t, 1, "first-payload")
			f.logCut(t, "second-returned-after-first-release", nil)
			f.assertDurableCommands(t, "first-payload")
		})
	}
}

func TestHashiCorpBootstrapCancellationDoesNotSeedLateAndCloseJoinsNative(t *testing.T) {
	f := newHashicorpBootstrapPrefixFixture(t, nil)
	previous := f.pauseCancelledFirst(t, "commit")
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	second := f.call(func() error { return f.a.Bootstrap(ctx, "native-bootstrap", []byte("cancelled-conflicting-seed")) })
	f.waitSecondCommitted(t, previous, second)
	cancel()
	if err := hashicorpReadWaitResult(t, f.ctx, second); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled waiting Bootstrap did not return cancellation: %v", err)
	}
	closing := f.call(f.a.Close)
	hashicorpReadWaitUntil(t, f.ctx, "Bootstrap Close entering real Node shutdown", func() bool { return f.runtime.node.Status().State == "Closed" })
	select {
	case err := <-closing:
		t.Fatalf("Close returned while first FSM still borrowed the native DB: %v", err)
	default:
	}
	if sequence, _, err := f.native(); err != nil || sequence != 0 {
		t.Fatalf("native owner lost before join: sequence=%d error=%v", sequence, err)
	}
	f.releaseJournal()
	if err := hashicorpReadWaitResult(t, f.ctx, closing); err != nil {
		t.Fatal(err)
	}
	select {
	case <-f.applied:
	default:
		t.Fatal("Close returned before first native Update/Sync completed")
	}
	f.assertNative(t, 1, "first-payload")
	f.assertDurableCommands(t, "first-payload")
}

func TestHashiCorpBootstrapRejectsActualPriorFSMFailure(t *testing.T) {
	f := newHashicorpBootstrapPrefixFixture(t, nil)
	hashicorpReadWaitUntil(t, f.ctx, "initial activation before invalid command", func() bool { return f.a.Status().Active })
	before := f.a.Status()
	previous := f.runtime.node.Status().Commit
	f.a.raftApplyMu.Lock()
	var unlockOnce sync.Once
	unlock := func() { unlockOnce.Do(f.a.raftApplyMu.Unlock) }
	// Unlock before the fixture's Close cleanup on every failure path.
	t.Cleanup(unlock)
	bad := Entry{
		Sequence: 1, Epoch: before.Epoch, Incarnation: before.Incarnation,
		Domain: "native-bootstrap", Payload: []byte("invalid-first-command"), Hash: "bad-hash",
	}
	data, err := EncodeCommand(bad)
	if err != nil {
		t.Fatal(err)
	}
	proposal := f.call(func() error { _, err := f.runtime.node.ProposeInTerm(f.ctx, before.Term, data); return err })
	hashicorpReadWaitUntil(t, f.ctx, "real invalid command committed and dispatched", func() bool {
		s := f.runtime.node.Status()
		// Upstream Applied is only a dispatch observation here: the test still
		// owns the apply mutex, so the real FSM cannot have completed.
		return s.Commit > previous && s.Applied >= s.Commit
	})
	previous = f.runtime.node.Status().Commit
	second := f.call(func() error { return f.a.Bootstrap(f.ctx, "native-bootstrap", []byte("must-not-seed-after-FSM-error")) })
	f.waitSecondCommitted(t, previous, second)
	unlock()
	if err := hashicorpReadWaitResult(t, f.ctx, proposal); !errors.Is(err, hashicorpraft.ErrCommitted) {
		t.Errorf("actual bad-hash FSM did not report committed failure: %v", err)
	}
	if err := hashicorpReadWaitResult(t, f.ctx, second); !errors.Is(err, ErrNotReady) {
		t.Errorf("Bootstrap must reject the real preceding FSM failure as not ready: %v", err)
	}
	poison := f.runtime.poisoned()
	if poison == nil {
		t.Error("actual invalid command did not poison Authority")
	}
	f.assertNative(t, 0, "")
	var poisonText string
	if poison != nil {
		poisonText = poison.Error()
	}
	f.logCut(t, "actual-prior-FSM-failure", map[string]any{"poison": poisonText})
	f.assertDurableCommands(t, "invalid-first-command")
}

func TestHashiCorpBootstrapActivationBeforeActiveAndExistingHistoryNoop(t *testing.T) {
	type activationResult struct {
		before Status
		err    error
	}
	result := make(chan activationResult, 1)
	f := newHashicorpBootstrapPrefixFixture(t, func(ctx context.Context, a *Authority) error {
		before := a.Status()
		err := a.Bootstrap(ctx, "native-bootstrap", []byte("first-payload"))
		select {
		case result <- activationResult{before: before, err: err}:
		default:
		}
		return err
	})
	select {
	case r := <-result:
		if r.before.Active || !r.before.Ready || r.before.Role != Leader || r.err != nil {
			t.Fatalf("real activation Bootstrap before Active failed: before=%+v error=%v", r.before, r.err)
		}
	case <-f.ctx.Done():
		t.Fatal("activation Bootstrap did not complete")
	}
	hashicorpReadWaitUntil(t, f.ctx, "activation completes after Bootstrap native Sync", func() bool { return f.a.Status().Active })
	f.assertNative(t, 1, "first-payload")
	if err := f.a.Bootstrap(f.ctx, "native-bootstrap", []byte("existing-history-must-not-seed")); err != nil {
		t.Fatal(err)
	}
	f.assertNative(t, 1, "first-payload")
	res, err := f.a.Commit(f.ctx, "native-bootstrap", []byte("ordinary-after-bootstrap"))
	if err != nil || res.Sequence != 2 {
		t.Fatalf("ordinary real quorum proposal after Bootstrap: result=%+v error=%v", res, err)
	}
	if err := f.a.Check(f.ctx); err != nil {
		t.Fatal(err)
	}
	f.assertNative(t, 2, "ordinary-after-bootstrap")
	f.logCut(t, "activation-positive-complete", nil)
	f.assertDurableCommands(t, "first-payload", "ordinary-after-bootstrap")
}
