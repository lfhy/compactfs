package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

// walOnlyTestDomain is a deterministic WAL-rebuilt RAM fixture. It is not the
// production writerlease manager or a separately durable native state machine.
// The optional native DB is used only to measure the unchanged Register path.
type walOnlyTestDomain struct {
	mu         sync.Mutex
	value      atomic.Pointer[walOnlyTestValue]
	stages     atomic.Uint64
	publishes  atomic.Uint64
	discards   atomic.Uint64
	applyCalls atomic.Uint64
	stageError error
	afterStage func(context.Context)
	onPublish  func()
	native     *bolt.DB
}

type walOnlyTestValue struct {
	Sequence uint64 `json:"sequence"`
	Value    string `json:"value"`
}

func (d *walOnlyTestDomain) state() walOnlyTestValue {
	if value := d.value.Load(); value != nil {
		return *value
	}
	return walOnlyTestValue{}
}

func walOnlyDecode(seq uint64, payload []byte) (walOnlyTestValue, error) {
	var value walOnlyTestValue
	if err := json.Unmarshal(payload, &value); err != nil {
		return value, err
	}
	if value.Sequence != seq {
		return value, errors.New("WAL-only fixture sequence mismatch")
	}
	return value, nil
}

func (d *walOnlyTestDomain) apply(_ context.Context, seq uint64, payload []byte) error {
	d.applyCalls.Add(1)
	value, err := walOnlyDecode(seq, payload)
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if seq <= d.state().Sequence {
		return nil
	}
	if d.native != nil {
		if err = d.native.Update(func(tx *bolt.Tx) error {
			b, err := tx.CreateBucketIfNotExists([]byte("native-fixture"))
			if err != nil {
				return err
			}
			return b.Put([]byte("value"), payload)
		}); err != nil {
			return err
		}
	}
	d.value.Store(&value)
	return nil
}

func (d *walOnlyTestDomain) stage(ctx context.Context, seq uint64, payload []byte) (StagedApply, error) {
	d.stages.Add(1)
	d.mu.Lock()
	value, err := walOnlyDecode(seq, payload)
	if err != nil {
		d.mu.Unlock()
		return StagedApply{}, err
	}
	if d.stageError != nil {
		return StagedApply{Discard: func() { d.discards.Add(1); d.mu.Unlock() }}, d.stageError
	}
	if d.afterStage != nil {
		d.afterStage(ctx)
	}
	return StagedApply{
		Publish: func() {
			if d.onPublish != nil {
				d.onPublish()
			}
			d.value.Store(&value)
			d.publishes.Add(1)
			d.mu.Unlock()
		},
		Discard: func() { d.discards.Add(1); d.mu.Unlock() },
	}, nil
}

func (d *walOnlyTestDomain) watermark(context.Context) (uint64, error) {
	return d.state().Sequence, nil
}

func (d *walOnlyTestDomain) participant() SnapshotParticipant {
	return SnapshotParticipant{
		Capture: func(_ context.Context, cut SnapshotDomain) ([]byte, error) {
			value := d.state()
			if value.Sequence != cut.Applied {
				return nil, errors.New("WAL-only fixture snapshot cut mismatch")
			}
			return json.Marshal(value)
		},
		Restore: func(_ context.Context, image SnapshotDomain) error {
			value, err := walOnlyDecode(image.Applied, image.Payload)
			if err != nil {
				return err
			}
			d.mu.Lock()
			d.value.Store(&value)
			d.mu.Unlock()
			return nil
		},
	}
}

func walOnlyEntry(t *testing.T, a *Authority, value string) Entry {
	t.Helper()
	s := a.journalStatus()
	payload, err := json.Marshal(walOnlyTestValue{Sequence: s.Last + 1, Value: value})
	if err != nil {
		t.Fatal(err)
	}
	e := Entry{Sequence: s.Last + 1, Epoch: a.cfg.Epoch, Incarnation: a.cfg.Incarnation, Domain: "wal-memory", Previous: s.HeadHash, Payload: payload}
	e.Hash = entryHash(e)
	return e
}

func walOnlyApply(t *testing.T, a *Authority, engine string, ctx context.Context, entry Entry) error {
	t.Helper()
	if engine == "weighted" {
		data, err := encodeLegacyCommand(entry)
		if err != nil {
			t.Fatal(err)
		}
		return a.applyWeighted(ctx, 10+entry.Sequence, 3, data)
	}
	data, err := EncodeCommand(entry)
	if err != nil {
		t.Fatal(err)
	}
	hooks, err := a.RaftFSMHooks()
	if err != nil {
		t.Fatal(err)
	}
	result := hooks.Apply(ctx, &hraft.Log{Index: 10 + entry.Sequence, Term: 3, Type: hraft.LogCommand, Data: data})
	if err, ok := result.(error); ok {
		return err
	}
	proof, ok := result.(RaftApplyResult)
	if !ok || proof.Sequence != entry.Sequence || proof.HeadHash != entry.Hash {
		t.Fatalf("unexpected FSM completion proof: %#v", result)
	}
	return nil
}

func walOnlyPersisted(t *testing.T, a *Authority) Status {
	t.Helper()
	var status Status
	if err := a.db.View(func(tx *bolt.Tx) error { return json.Unmarshal(tx.Bucket(stateBucket).Get(stateKey), &status) }); err != nil {
		t.Fatal(err)
	}
	return status
}

func walOnlyAssertComplete(t *testing.T, a *Authority, d *walOnlyTestDomain, entry Entry) {
	t.Helper()
	for _, status := range []Status{a.journalStatus(), walOnlyPersisted(t, a)} {
		if status.Last != entry.Sequence || status.Committed != entry.Sequence || status.Applied != entry.Sequence || status.Pending || status.HeadHash != entry.Hash || status.DomainApplied[entry.Domain] != entry.Sequence {
			t.Fatalf("incomplete WAL-only state: %+v", status)
		}
	}
	value, err := walOnlyDecode(entry.Sequence, entry.Payload)
	if err != nil || d.state() != value {
		t.Fatalf("domain publication differs: got=%+v want=%+v err=%v", d.state(), value, err)
	}
}

func TestWALOnlyApplySingleTransactionAndNativeFallback(t *testing.T) {
	for _, engine := range []string{"weighted", "hashicorp"} {
		for _, walOnly := range []bool{true, false} {
			name := engine + "/native"
			if walOnly {
				name = engine + "/wal-only"
			}
			t.Run(name, func(t *testing.T) {
				a := openApplyTestAuthority(t, t.TempDir())
				d := &walOnlyTestDomain{}
				var nativeBefore int
				if walOnly {
					if err := a.RegisterWALOnly("wal-memory", d.apply, d.stage); err != nil {
						t.Fatal(err)
					}
				} else {
					db, err := bolt.Open(filepath.Join(t.TempDir(), "native.db"), 0600, nil)
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					d.native = db
					if err = db.View(func(tx *bolt.Tx) error { nativeBefore = tx.ID(); return nil }); err != nil {
						t.Fatal(err)
					}
					if err = a.Register("wal-memory", d.apply); err != nil {
						t.Fatal(err)
					}
				}
				entry := walOnlyEntry(t, a, "owned-journal")
				before := authorityWriteTxID(t, a)
				if err := walOnlyApply(t, a, engine, context.Background(), entry); err != nil {
					t.Fatal(err)
				}
				want := uint64(2)
				if walOnly {
					want = 1
				}
				if got := authorityWriteTxID(t, a) - before; got != want {
					t.Fatalf("Authority write transactions=%d, want %d", got, want)
				}
				walOnlyAssertComplete(t, a, d, entry)
				if walOnly {
					if d.stages.Load() != 1 || d.publishes.Load() != 1 || d.discards.Load() != 0 || d.applyCalls.Load() != 0 {
						t.Fatalf("wrong staged ownership: stage=%d publish=%d discard=%d original=%d", d.stages.Load(), d.publishes.Load(), d.discards.Load(), d.applyCalls.Load())
					}
				} else if err := d.native.View(func(tx *bolt.Tx) error {
					if tx.ID()-nativeBefore != 1 || !bytes.Equal(tx.Bucket([]byte("native-fixture")).Get([]byte("value")), entry.Payload) {
						t.Fatal("native durability transaction was bypassed")
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if engine == "hashicorp" {
					wm := mustRaftFSMWatermark(t, a)
					if wm.Index != 11 || wm.Sequence != 1 || wm.HeadHash != entry.Hash {
						t.Fatalf("watermark=%+v", wm)
					}
				}
				stored, err := a.getEntry(entry.Sequence)
				if err != nil {
					t.Fatal(err)
				}
				entry.Decision = "commit"
				got, _ := json.Marshal(stored)
				wantBytes, _ := json.Marshal(entry)
				if !bytes.Equal(got, wantBytes) {
					t.Fatal("WAL-only optimization changed canonical old Entry bytes")
				}
			})
		}
	}
}

func TestWALOnlyStageFailurePreservesCommittedPendingAndRetries(t *testing.T) {
	for _, engine := range []string{"weighted", "hashicorp"} {
		t.Run(engine, func(t *testing.T) {
			a := openApplyTestAuthority(t, t.TempDir())
			fault := errors.New("stage validation rejected command")
			d := &walOnlyTestDomain{stageError: fault}
			if err := a.RegisterWALOnly("wal-memory", d.apply, d.stage); err != nil {
				t.Fatal(err)
			}
			entry := walOnlyEntry(t, a, "committed-even-if-stage-fails")
			if err := walOnlyApply(t, a, engine, context.Background(), entry); !errors.Is(err, fault) {
				t.Fatalf("stage error=%v", err)
			}
			for _, status := range []Status{a.journalStatus(), walOnlyPersisted(t, a)} {
				if status.Last != 1 || status.Committed != 1 || status.Applied != 0 || !status.Pending || status.HeadHash != entry.Hash || status.DomainApplied[entry.Domain] != 0 {
					t.Fatalf("stage failure lost committed pending command: %+v", status)
				}
			}
			stored, err := a.getEntry(1)
			if err != nil || stored.Hash != entry.Hash || stored.Decision != "commit" || !bytes.Equal(stored.Payload, entry.Payload) {
				t.Fatalf("missing original committed entry: %+v err=%v", stored, err)
			}
			if d.discards.Load() != 1 || d.publishes.Load() != 0 || d.state().Sequence != 0 {
				t.Fatal("failed stage published or retained its lock")
			}
			if err = a.Check(context.Background()); err == nil {
				t.Fatal("unstarted failed Authority admitted a client")
			}
			if err = walOnlyApply(t, a, engine, context.Background(), entry); err != nil {
				t.Fatalf("committed fallback replay: %v", err)
			}
			walOnlyAssertComplete(t, a, d, entry)
			if d.stages.Load() != 1 || d.applyCalls.Load() != 1 {
				t.Fatal("pending prefix was staged again instead of replaying original Apply")
			}
		})
	}
}

func TestWALOnlyTransactionRollbackDiscardsAndReleasesOwnership(t *testing.T) {
	for _, engine := range []string{"weighted", "hashicorp"} {
		t.Run(engine, func(t *testing.T) {
			a := openApplyTestAuthority(t, t.TempDir())
			d := &walOnlyTestDomain{}
			if err := a.RegisterWALOnly("wal-memory", d.apply, d.stage); err != nil {
				t.Fatal(err)
			}
			fault := errors.New("rollback after entry, state and FSM writes")
			a.walOnlyCommitBefore = func() error { return fault }
			entry := walOnlyEntry(t, a, "rollback")
			before := authorityWriteTxID(t, a)
			if err := walOnlyApply(t, a, engine, context.Background(), entry); !errors.Is(err, fault) {
				t.Fatalf("transaction error=%v", err)
			}
			if authorityWriteTxID(t, a) != before || walOnlyPersisted(t, a).Last != 0 || a.journalStatus().Last != 0 || d.state().Sequence != 0 || d.publishes.Load() != 0 || d.discards.Load() != 1 {
				t.Fatal("rolled-back transaction published state or failed to discard")
			}
			if err := a.db.View(func(tx *bolt.Tx) error {
				if tx.Bucket(entriesBucket).Get(seqKey(1)) != nil || tx.Bucket(fsmBucket).Get([]byte(raftFSMWatermarkKey)) != nil {
					t.Fatal("rollback left entry or watermark")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			a.walOnlyCommitBefore = nil
			if err := walOnlyApply(t, a, engine, context.Background(), entry); err != nil {
				t.Fatalf("discard did not release stage owner: %v", err)
			}
			walOnlyAssertComplete(t, a, d, entry)
		})
	}
}

func TestWALOnlyCallerCancellationCannotSkipCommittedPublication(t *testing.T) {
	for _, engine := range []string{"weighted", "hashicorp"} {
		t.Run(engine, func(t *testing.T) {
			a := openApplyTestAuthority(t, t.TempDir())
			d := &walOnlyTestDomain{}
			if err := a.RegisterWALOnly("wal-memory", d.apply, d.stage); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			entry := walOnlyEntry(t, a, "cancel-after-durable")
			a.walOnlyCommitAfter = func() {
				if persisted := walOnlyPersisted(t, a); persisted.Applied != 1 || persisted.DomainApplied[entry.Domain] != 1 {
					t.Fatalf("hook before durable transaction: %+v", persisted)
				}
				if a.journalStatus().Applied != 0 || d.state().Sequence != 0 {
					t.Fatal("RAM was published before the transaction finish hook")
				}
				cancel()
			}
			d.onPublish = func() {
				if a.journalStatus().Applied != 0 || walOnlyPersisted(t, a).Applied != 1 {
					t.Fatal("Authority RAM advanced before domain RAM publication")
				}
			}
			if err := walOnlyApply(t, a, engine, ctx, entry); err != nil {
				t.Fatalf("durable publication was cancelled: %v", err)
			}
			walOnlyAssertComplete(t, a, d, entry)
			if ctx.Err() == nil || d.publishes.Load() != 1 || d.discards.Load() != 0 {
				t.Fatal("cancellation interrupted final ownership transfer")
			}
		})
	}
}

func TestWALOnlyStageCancellationKeepsPendingAndReleasesLock(t *testing.T) {
	for _, engine := range []string{"weighted", "hashicorp"} {
		t.Run(engine, func(t *testing.T) {
			a := openApplyTestAuthority(t, t.TempDir())
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			d := &walOnlyTestDomain{afterStage: func(context.Context) { cancel() }}
			if err := a.RegisterWALOnly("wal-memory", d.apply, d.stage); err != nil {
				t.Fatal(err)
			}
			entry := walOnlyEntry(t, a, "cancel-before-transaction")
			if err := walOnlyApply(t, a, engine, ctx, entry); !errors.Is(err, context.Canceled) {
				t.Fatalf("stage cancellation=%v", err)
			}
			if status := walOnlyPersisted(t, a); status.Committed != 1 || status.Applied != 0 || !status.Pending {
				t.Fatalf("cancel discarded committed command: %+v", status)
			}
			if d.discards.Load() != 1 || d.publishes.Load() != 0 {
				t.Fatal("cancelled stage ownership was not discarded once")
			}
			if err := walOnlyApply(t, a, engine, context.Background(), entry); err != nil {
				t.Fatal(err)
			}
			walOnlyAssertComplete(t, a, d, entry)
		})
	}
}

func TestWALOnlyAbortPendingAndDuplicateStayOnOriginalPath(t *testing.T) {
	for _, engine := range []string{"weighted", "hashicorp"} {
		for _, prefix := range []string{"abort", "undecided", "duplicate"} {
			t.Run(engine+"/"+prefix, func(t *testing.T) {
				a := openApplyTestAuthority(t, t.TempDir())
				d := &walOnlyTestDomain{}
				if err := a.RegisterWALOnly("wal-memory", d.apply, d.stage); err != nil {
					t.Fatal(err)
				}
				entry := walOnlyEntry(t, a, prefix)
				switch prefix {
				case "abort":
					entry.Decision = "abort"
				case "undecided":
					if err := a.storeEntry(entry); err != nil {
						t.Fatal(err)
					}
				case "duplicate":
					if err := walOnlyApply(t, a, engine, context.Background(), entry); err != nil {
						t.Fatal(err)
					}
				}
				stages := d.stages.Load()
				if err := walOnlyApply(t, a, engine, context.Background(), entry); err != nil {
					t.Fatal(err)
				}
				if d.stages.Load() != stages {
					t.Fatal("old prefix, duplicate or abort used fresh staged path")
				}
				if prefix == "abort" {
					if d.state().Sequence != 0 || a.journalStatus().Applied != 1 || a.journalStatus().DomainApplied[entry.Domain] != 0 {
						t.Fatal("abort applied domain state")
					}
				} else {
					walOnlyAssertComplete(t, a, d, entry)
				}
			})
		}
	}
}

func TestWALOnlyRegistrationContract(t *testing.T) {
	a := openApplyTestAuthority(t, t.TempDir())
	d := &walOnlyTestDomain{}
	for _, tc := range []struct {
		name  string
		apply ApplyFunc
		stage StageApplyFunc
	}{
		{"", d.apply, d.stage}, {strings.Repeat("x", 129), d.apply, d.stage}, {"nil-apply", nil, d.stage}, {"nil-stage", d.apply, nil},
	} {
		if err := a.RegisterWALOnly(tc.name, tc.apply, tc.stage); err == nil {
			t.Fatalf("invalid registration %q accepted", tc.name)
		}
	}
	if err := a.RegisterWALOnly("wal-memory", d.apply, d.stage); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWALOnly("wal-memory", d.apply, d.stage); err == nil {
		t.Fatal("duplicate WAL-only registration accepted")
	}
	if err := a.Register("wal-memory", d.apply); err == nil {
		t.Fatal("WAL-only domain could be registered again as native")
	}
	cfg := raft.Config{Directory: filepath.Join(a.cfg.Directory, "raft"), ClusterID: "wal-registration", NodeID: a.cfg.NodeID, Members: []raft.Member{{ID: a.cfg.NodeID, Weight: 1, Priority: 1}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err := raft.Initialize(cfg); err != nil {
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(context.Background(), cfg, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWALOnly("late", d.apply, d.stage); err == nil {
		t.Fatal("registration after real consensus Start accepted")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWALOnly("closed", d.apply, d.stage); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed registration=%v", err)
	}
}

func TestWALOnlyIncompleteStageOwnershipPreservesPending(t *testing.T) {
	for _, missing := range []string{"publish", "discard"} {
		t.Run(missing, func(t *testing.T) {
			a := openApplyTestAuthority(t, t.TempDir())
			d := &walOnlyTestDomain{}
			stage := func(context.Context, uint64, []byte) (StagedApply, error) {
				p := StagedApply{Publish: func() { d.publishes.Add(1) }, Discard: func() { d.discards.Add(1) }}
				if missing == "publish" {
					p.Publish = nil
				} else {
					p.Discard = nil
				}
				return p, nil
			}
			if err := a.RegisterWALOnly("wal-memory", d.apply, stage); err != nil {
				t.Fatal(err)
			}
			entry := walOnlyEntry(t, a, "invalid-stage-ownership")
			if err := walOnlyApply(t, a, "weighted", context.Background(), entry); err == nil {
				t.Fatal("incomplete ownership accepted")
			}
			if s := walOnlyPersisted(t, a); s.Committed != 1 || s.Applied != 0 || !s.Pending {
				t.Fatalf("bad stage lost committed pending entry: %+v", s)
			}
			if d.publishes.Load() != 0 || missing == "publish" && d.discards.Load() != 1 {
				t.Fatal("bad stage was published or not discarded")
			}
		})
	}
}

func TestWALOnlyFSMHookFailureRollsBackEntryAndAppliedCut(t *testing.T) {
	a := openApplyTestAuthority(t, t.TempDir())
	d := &walOnlyTestDomain{}
	if err := a.RegisterWALOnly("wal-memory", d.apply, d.stage); err != nil {
		t.Fatal(err)
	}
	entry := walOnlyEntry(t, a, "bad-fsm-watermark")
	fault := errors.New("FSM watermark write failed")
	before := authorityWriteTxID(t, a)
	if err := a.applyRaftEntryTx(context.Background(), entry, "commit", func(tx *bolt.Tx) error {
		if err := tx.Bucket(fsmBucket).Put([]byte("rollback-probe"), []byte("must-not-survive")); err != nil {
			return err
		}
		return fault
	}); !errors.Is(err, fault) {
		t.Fatalf("FSM hook error=%v", err)
	}
	if authorityWriteTxID(t, a) != before || walOnlyPersisted(t, a).Last != 0 || a.journalStatus().Last != 0 || d.publishes.Load() != 0 || d.discards.Load() != 1 {
		t.Fatal("FSM hook rollback published a partial cut")
	}
	if err := a.db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(fsmBucket).Get([]byte("rollback-probe")) != nil || tx.Bucket(entriesBucket).Get(seqKey(1)) != nil {
			t.Fatal("hook rollback left durable bytes")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := walOnlyApply(t, a, "hashicorp", context.Background(), entry); err != nil {
		t.Fatal(err)
	}
	walOnlyAssertComplete(t, a, d, entry)
}

func TestWALOnlySnapshotRestoreAndFreshTail(t *testing.T) {
	open := func(directory string) (*Authority, *walOnlyTestDomain, hashicorpraft.Hooks) {
		a := openApplyTestAuthority(t, directory)
		d := &walOnlyTestDomain{}
		if err := a.RegisterWALOnly("wal-memory", d.apply, d.stage); err != nil {
			t.Fatal(err)
		}
		if err := a.RegisterWatermark("wal-memory", d.watermark); err != nil {
			t.Fatal(err)
		}
		if err := a.RegisterSnapshotParticipant("wal-memory", d.participant()); err != nil {
			t.Fatal(err)
		}
		hooks, err := a.RaftFSMHooks()
		if err != nil {
			t.Fatal(err)
		}
		return a, d, hooks
	}
	a, d, hooks := open(filepath.Join(t.TempDir(), "source"))
	first := walOnlyEntry(t, a, "snapshot")
	if err := walOnlyApply(t, a, "hashicorp", context.Background(), first); err != nil {
		t.Fatal(err)
	}
	payload, err := hooks.Capture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	b, e, restore := open(filepath.Join(t.TempDir(), "restored"))
	if err = restore.Restore(context.Background(), hashicorpraft.SnapshotMeta{AppliedIndex: 11, AppliedTerm: 3}, payload); err != nil {
		t.Fatal(err)
	}
	walOnlyAssertComplete(t, b, e, first)
	if e.stages.Load() != 0 || e.applyCalls.Load() != 0 || e.state() != d.state() {
		t.Fatal("snapshot restore replayed or staged historical domain commands")
	}
	tail := walOnlyEntry(t, b, "tail")
	before := authorityWriteTxID(t, b)
	if err = walOnlyApply(t, b, "hashicorp", context.Background(), tail); err != nil {
		t.Fatal(err)
	}
	if authorityWriteTxID(t, b)-before != 1 {
		t.Fatal("fresh tail after snapshot did not use one journal transaction")
	}
	walOnlyAssertComplete(t, b, e, tail)
}
