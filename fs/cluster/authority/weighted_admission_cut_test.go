package authority

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

// This regression drives the original native Apply/Sync and real single-voter
// weighted Raft. It pauses the real journal transaction after durable commit
// but before RAM publication, then captures a cancelled caller's old journal
// cut before actual reactivation. It is not a power-loss or product test.
func TestWeightedTransactRejectsCutChangedDuringReactivation(t *testing.T) {
	for _, batch := range []bool{false, true} {
		name := "scalar"
		if batch {
			name = "wal-only-batch"
		}
		t.Run(name, func(t *testing.T) { testWeightedTransactRejectsCutChangedDuringReactivation(t, batch) })
	}
}

func testWeightedTransactRejectsCutChangedDuringReactivation(t *testing.T, batch bool) {
	testWeightedTransactReactivationAdmission(t, batch, false)
}

func TestTransactBatchRejectsRealReactivationCut(t *testing.T) {
	testWeightedTransactReactivationAdmission(t, false, true)
}

func testWeightedTransactReactivationAdmission(t *testing.T, batch, nativeBatch bool) {
	a := openApplyTestAuthority(t, filepath.Join(t.TempDir(), "authority"))
	native, err := bolt.Open(filepath.Join(t.TempDir(), "native.db"), 0600, &bolt.Options{NoSync: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if batch {
		d := &walOnlyTestDomain{}
		if err := a.RegisterWALOnlyBatch("wal-memory", d.apply, d.stage, walBatchStage(d)); err != nil {
			t.Fatal(err)
		}
	}
	entered, releaseNative := make(chan struct{}), make(chan struct{})
	statusCaptured, releaseStatus := make(chan Status, 1), make(chan struct{})
	var nativeOnce, statusOnce sync.Once
	unblockNative := func() { nativeOnce.Do(func() { close(releaseNative) }) }
	unblockStatus := func() { statusOnce.Do(func() { close(releaseStatus) }) }
	t.Cleanup(func() {
		unblockNative()
		unblockStatus()
		if err := a.Close(); err != nil {
			t.Errorf("close Authority: %v", err)
		}
		if err := native.Close(); err != nil {
			t.Errorf("close native: %v", err)
		}
	})
	var nativeCalls atomic.Uint64
	readNative := func() (uint64, string) {
		var seq uint64
		var payload string
		if err := native.View(func(tx *bolt.Tx) error {
			b := tx.Bucket([]byte("native"))
			if b == nil {
				return nil
			}
			if p := b.Get([]byte("seq")); len(p) == 8 {
				seq = binary.BigEndian.Uint64(p)
			}
			payload = string(b.Get([]byte("payload")))
			return nil
		}); err != nil {
			t.Error(err)
		}
		return seq, payload
	}
	apply := ApplyFunc(func(ctx context.Context, seq uint64, payload []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		nativeCalls.Add(1)
		if err := native.Update(func(tx *bolt.Tx) error {
			b, err := tx.CreateBucketIfNotExists([]byte("native"))
			if err != nil {
				return err
			}
			if p := b.Get([]byte("seq")); len(p) == 8 && binary.BigEndian.Uint64(p) >= seq {
				return nil
			}
			var encoded [8]byte
			binary.BigEndian.PutUint64(encoded[:], seq)
			if err := b.Put([]byte("seq"), encoded[:]); err != nil {
				return err
			}
			return b.Put([]byte("payload"), payload)
		}); err != nil {
			return err
		}
		if err := native.Sync(); err != nil {
			return err
		}
		return nil
	})
	var journalCalls atomic.Uint64
	a.afterJournalTxBeforeRAM = func() {
		if journalCalls.Add(1) == 1 {
			close(entered)
			<-releaseNative
		}
	}
	mode := "original-register"
	err = a.Register("placement", apply)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("placement", func(context.Context) (uint64, error) {
		seq, _ := readNative()
		return seq, nil
	}); err != nil {
		t.Fatal(err)
	}
	cfg := raft.Config{Directory: filepath.Join(a.cfg.Directory, "raft"), ClusterID: "reentry-review", NodeID: a.cfg.NodeID, Members: []raft.Member{{ID: a.cfg.NodeID, Weight: 1, Priority: 1}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err := raft.Initialize(cfg); err != nil {
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(context.Background(), cfg, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	wait := func(label string, f func() bool) {
		t.Helper()
		limit := time.NewTimer(5 * time.Second)
		defer limit.Stop()
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for !f() {
			select {
			case <-limit.C:
				t.Fatalf("%s timed out: Authority=%+v Raft=%+v", label, a.Status(), a.RaftStatus())
			case <-tick.C:
			}
		}
	}
	wait("initial activation", func() bool { return a.Status().Active })
	initial := a.Status()
	logCut := func(stage string, extra map[string]any) {
		t.Helper()
		var persisted Status
		if err := a.db.View(func(tx *bolt.Tx) error {
			return json.Unmarshal(tx.Bucket(stateBucket).Get(stateKey), &persisted)
		}); err != nil {
			t.Fatal(err)
		}
		seq, payload := readNative()
		x := map[string]any{"stage": stage, "registration": mode, "journal_ram": a.journalStatus(), "journal_disk": persisted, "raft": a.RaftStatus(), "native_seq": seq, "native_payload": payload, "extra": extra}
		b, err := json.Marshal(x)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("REENTRY_CUT %s", b)
	}
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	defer cancelFirst()
	first := make(chan error, 1)
	go func() { _, err := a.Commit(firstCtx, "placement", []byte("first-payload")); first <- err }()
	select {
	case <-entered:
	case err := <-first:
		t.Fatalf("first escaped journal/RAM gate: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("no committed-journal/RAM boundary")
	}
	cancelFirst()
	select {
	case err := <-first:
		if !errors.Is(err, context.Canceled) || !errors.Is(err, ErrIndeterminate) {
			t.Fatalf("first caller error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first caller did not leave")
	}
	logCut("first-cancelled-committed-journal-before-ram-and-native", nil)
	if a.Status().Active {
		t.Fatal("cancelled caller did not revoke activeTerm")
	}
	a.afterTransactStatus = func(s Status) { statusCaptured <- s; <-releaseStatus }
	secondCtx, cancelSecond := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelSecond()
	second := make(chan error, 1)
	var prepareSeq atomic.Uint64
	go func() {
		prepare := func(_ context.Context, seq uint64) ([]byte, error) {
			prepareSeq.Store(seq)
			return []byte("second-different-payload"), nil
		}
		var err error
		if nativeBatch {
			_, err = a.TransactBatch(secondCtx, func(ctx context.Context, seq uint64) ([]DomainPayload, error) {
				payload, err := prepare(ctx, seq)
				return []DomainPayload{{Domain: "placement", Payload: payload}, {Domain: "placement", Payload: []byte("third-different-payload")}}, err
			})
		} else if batch {
			_, err = a.TransactWALOnlyBatch(secondCtx, "wal-memory", func(ctx context.Context, seq uint64) ([][]byte, error) {
				payload, err := prepare(ctx, seq)
				return [][]byte{payload, payload}, err
			})
		} else {
			_, err = a.Transact(secondCtx, "placement", prepare)
		}
		second <- err
	}()
	var captured Status
	select {
	case captured = <-statusCaptured:
	case err := <-second:
		t.Fatalf("second did not reach status capture: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("no second status capture")
	}
	logCut("second-holds-gate-after-status-before-decorate", map[string]any{"captured_status": captured})
	unblockNative()
	wait("actual old FSM completion and reactivation", func() bool {
		s := a.Status()
		r := a.RaftStatus()
		return s.Active && s.Activation > initial.Activation && s.Last == 1 && s.Applied == 1 && r.Commit == r.Applied
	})
	logCut("actual-reactivation-with-second-still-holding-old-status", map[string]any{"captured_status": captured})
	beforeRejected := a.RaftStatus()
	unblockStatus()
	select {
	case err := <-second:
		logCut("second-returned", map[string]any{"error": reentryErrString(err), "prepare_seq": prepareSeq.Load(), "captured_status": captured})
		if !errors.Is(err, ErrNotReady) {
			t.Errorf("changed admission cut error=%v want ErrNotReady", err)
		}
	case <-secondCtx.Done():
		t.Fatal("second transaction did not finish")
	}
	if got := prepareSeq.Load(); got != 0 {
		t.Errorf("rejected stale cut reached prepare: sequence=%d", got)
	}
	if s := a.RaftStatus(); s.Error != "" || s.Last != beforeRejected.Last || s.Commit != beforeRejected.Commit || s.Applied != beforeRejected.Applied {
		t.Errorf("rejected cut appended or poisoned real weighted Raft: before=%+v after=%+v", beforeRejected, s)
	}
	if s := a.journalStatus(); s.Last != 1 || s.Committed != 1 || s.Applied != 1 || s.Pending {
		t.Errorf("rejected cut changed the complete first journal: %+v", s)
	}
	if seq, payload := readNative(); seq != 1 || payload != "first-payload" || nativeCalls.Load() != 1 {
		t.Errorf("rejected cut changed native state: seq=%d payload=%q calls=%d", seq, payload, nativeCalls.Load())
	}
	// The rejected call must not retry a resource-owning prepare. A distinct
	// caller explicitly requests the next operation with fresh admission.
	a.afterTransactStatus = nil
	var freshCalls int
	fresh, err := a.Transact(secondCtx, "placement", func(_ context.Context, seq uint64) ([]byte, error) {
		freshCalls++
		if seq != 2 {
			return nil, errors.New("fresh caller did not receive sequence 2")
		}
		return []byte("explicit-fresh-payload"), nil
	})
	logCut("explicit-fresh-call-returned", map[string]any{"error": reentryErrString(err), "result": fresh, "prepare_calls": freshCalls})
	if err != nil || fresh.Sequence != 2 || freshCalls != 1 {
		t.Fatalf("fresh call did not complete exactly once: result=%+v error=%v prepareCalls=%d", fresh, err, freshCalls)
	}
	if s := a.journalStatus(); s.Last != 2 || s.Committed != 2 || s.Applied != 2 || s.Pending {
		t.Fatalf("fresh call did not preserve complete journal: %+v", s)
	}
	if s := a.RaftStatus(); s.Error != "" || s.Last != beforeRejected.Last+1 || s.Commit != s.Applied {
		t.Fatalf("fresh call left unusable weighted Raft: %+v", s)
	}
	if seq, payload := readNative(); seq != 2 || payload != "explicit-fresh-payload" || nativeCalls.Load() != 2 {
		t.Fatalf("fresh call lost original native Apply/Sync: seq=%d payload=%q calls=%d", seq, payload, nativeCalls.Load())
	}
	if err := a.Check(secondCtx); err != nil {
		t.Fatalf("fresh successful call did not retain admission: %v", err)
	}
}

func reentryErrString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
