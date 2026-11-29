package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

// The dynamic assertion lets the pre-feature source execute this regression
// and report the absent capability rather than fail to compile. This is a new
// kernel capability test, not a claim that the old scalar API was incorrect.
type mixedBatchAPI interface {
	TransactBatch(context.Context, PrepareDomainBatchFunc) ([]Result, error)
}

func requireMixedBatch(t *testing.T, a *Authority) mixedBatchAPI {
	t.Helper()
	api, ok := any(a).(mixedBatchAPI)
	if !ok {
		t.Fatal("Authority has no explicit mixed-domain TransactBatch kernel")
	}
	return api
}

type mixedBatchNative struct {
	db        *bolt.DB
	failAt    atomic.Uint64
	failSync  atomic.Bool
	calls     atomic.Uint64
	syncs     atomic.Uint64
	before    func(uint64)
	afterSync func(uint64)
}

func openMixedBatchNative(t *testing.T, path string) *mixedBatchNative {
	t.Helper()
	db, err := bolt.Open(path, 0600, &bolt.Options{NoSync: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	n := &mixedBatchNative{db: db}
	t.Cleanup(func() { _ = db.Close() })
	return n
}

func (n *mixedBatchNative) apply(ctx context.Context, seq uint64, payload []byte) error {
	n.calls.Add(1)
	if n.before != nil {
		n.before(seq)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if n.failAt.Load() == seq && !n.failSync.Load() {
		return errors.New("native apply fixture failure")
	}
	value, err := walOnlyDecode(seq, payload)
	if err != nil {
		return err
	}
	if err := n.db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("native"))
		if err != nil {
			return err
		}
		var old walOnlyTestValue
		if raw := b.Get([]byte("state")); raw != nil {
			if err := json.Unmarshal(raw, &old); err != nil {
				return err
			}
		}
		if old.Sequence >= seq {
			return nil
		}
		data, err := json.Marshal(value)
		if err != nil {
			return err
		}
		return b.Put([]byte("state"), data)
	}); err != nil {
		return err
	}
	n.syncs.Add(1)
	if n.failAt.Load() == seq && n.failSync.Load() {
		return errors.New("native sync fixture failure")
	}
	if err := n.db.Sync(); err != nil {
		return err
	}
	if n.afterSync != nil {
		n.afterSync(seq)
	}
	return nil
}

func (n *mixedBatchNative) state() (walOnlyTestValue, error) {
	var value walOnlyTestValue
	err := n.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("native"))
		if b == nil || b.Get([]byte("state")) == nil {
			return nil
		}
		return json.Unmarshal(b.Get([]byte("state")), &value)
	})
	return value, err
}

func startMixedBatch(t *testing.T, a *Authority) {
	t.Helper()
	cfg := raft.Config{Directory: filepath.Join(a.cfg.Directory, "raft"), ClusterID: "mixed-batch",
		NodeID: a.cfg.NodeID, Members: []raft.Member{{ID: a.cfg.NodeID, Weight: 1, Priority: 1}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if _, err := os.Stat(filepath.Join(cfg.Directory, "weighted-raft.db")); errors.Is(err, os.ErrNotExist) {
		if err := raft.Initialize(cfg); err != nil {
			t.Fatal(err)
		}
	} else if err != nil {
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(t.Context(), cfg, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	postCommitWait(t, t.Context(), func() bool { return a.Status().Active }, "mixed batch activation")
}

func mixedBatchCommands(t *testing.T, seq uint64, domains ...string) []DomainPayload {
	t.Helper()
	commands := make([]DomainPayload, len(domains))
	for i, domain := range domains {
		payload, err := json.Marshal(walOnlyTestValue{Sequence: seq + uint64(i), Value: domain + "-value"})
		if err != nil {
			t.Fatal(err)
		}
		commands[i] = DomainPayload{Domain: domain, Payload: payload}
	}
	return commands
}

func TestTransactBatchMixedNativeAndWALOnlyOriginalCommands(t *testing.T) {
	a := openApplyTestAuthority(t, filepath.Join(t.TempDir(), "authority"))
	api := requireMixedBatch(t, a)
	n := openMixedBatchNative(t, filepath.Join(t.TempDir(), "native.db"))
	t.Cleanup(func() { _ = a.Close() })
	d := &walOnlyTestDomain{}
	registerMixedBatchNative(t, a, n)
	if err := a.RegisterWALOnlyBatch("wal-memory", d.apply, d.stage, walBatchStage(d)); err != nil {
		t.Fatal(err)
	}
	startMixedBatch(t, a)
	before, calls := authorityWriteTxID(t, a), 0
	var planned []DomainPayload
	results, err := api.TransactBatch(t.Context(), func(ctx context.Context, seq uint64) ([]DomainPayload, error) {
		calls++
		planned = mixedBatchCommands(t, seq, "native", "wal-memory", "native")
		return planned, nil
	})
	if err != nil || len(results) != 3 || calls != 1 {
		t.Fatalf("batch results=%+v err=%v prepares=%d", results, err, calls)
	}
	if n.calls.Load() != 2 || n.syncs.Load() != 2 || d.state().Sequence != 2 || authorityWriteTxID(t, a)-before != 5 {
		t.Fatalf("native durability was coalesced or skipped: calls=%d sync=%d tx=%d", n.calls.Load(), n.syncs.Load(), authorityWriteTxID(t, a)-before)
	}
	s := a.journalStatus()
	if s.Last != 3 || s.Committed != 3 || s.Applied != 3 || s.Pending || s.DomainApplied["native"] != 3 || s.DomainApplied["wal-memory"] != 2 {
		t.Fatalf("incorrect mixed cut: %+v", s)
	}
	previous := ""
	for i, result := range results {
		e, err := a.getEntry(uint64(i + 1))
		if err != nil {
			t.Fatal(err)
		}
		want := Entry{Sequence: uint64(i + 1), Epoch: a.cfg.Epoch, Incarnation: a.cfg.Incarnation, Domain: planned[i].Domain, Payload: planned[i].Payload, Previous: previous, Decision: "commit"}
		want.Hash = entryHash(want)
		gotJSON, _ := json.Marshal(e)
		wantJSON, _ := json.Marshal(want)
		if result.Sequence != want.Sequence || !bytes.Equal(gotJSON, wantJSON) {
			t.Fatalf("changed original standalone entry: got=%s want=%s", gotJSON, wantJSON)
		}
		previous = want.Hash
	}
}

func TestTransactBatchPlanRejectionNeverProposesOrReplaysPrepare(t *testing.T) {
	a := openApplyTestAuthority(t, filepath.Join(t.TempDir(), "authority"))
	if err := a.Register("native", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	startMixedBatch(t, a)
	fault := errors.New("caller planning failure")
	for _, name := range []string{"nil", "empty", "count", "missing-domain", "empty-domain", "long-domain", "entry-bytes", "encoded-bytes", "error", "cancel"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			before, raftBefore, calls := authorityWriteTxID(t, a), a.RaftStatus().Last, 0
			var prepare PrepareDomainBatchFunc
			if name != "nil" {
				prepare = func(context.Context, uint64) ([]DomainPayload, error) {
					calls++
					switch name {
					case "empty":
						return nil, nil
					case "count":
						return make([]DomainPayload, MaxTransactBatchEntries+1), nil
					case "missing-domain", "empty-domain", "long-domain":
						domain := "missing"
						if name == "empty-domain" {
							domain = ""
						} else if name == "long-domain" {
							domain = strings.Repeat("x", 129)
						}
						return []DomainPayload{{Domain: "native"}, {Domain: domain}}, nil
					case "entry-bytes":
						return []DomainPayload{{Domain: "native", Payload: make([]byte, a.cfg.MaxEntryBytes+1)}}, nil
					case "encoded-bytes":
						return []DomainPayload{{Domain: "native", Payload: make([]byte, 3<<20)}, {Domain: "native", Payload: make([]byte, 3<<20)}}, nil
					case "error":
						return nil, fault
					case "cancel":
						cancel()
					}
					return []DomainPayload{{Domain: "native"}}, nil
				}
			}
			results, err := a.TransactBatch(ctx, prepare)
			want := 1
			if name == "nil" {
				want = 0
			}
			if err == nil || errors.Is(err, ErrIndeterminate) || len(results) != 0 || calls != want || authorityWriteTxID(t, a) != before || a.RaftStatus().Last != raftBefore || a.journalStatus().Last != 0 {
				t.Fatalf("rejection touched durable state: results=%+v err=%v calls=%d", results, err, calls)
			}
			if name == "error" && !errors.Is(err, fault) || name == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatalf("caller error lost: %v", err)
			}
		})
	}
}

func TestTransactBatchAdmissionBeforeResourceOwningPrepare(t *testing.T) {
	for _, field := range []string{"last", "committed", "applied", "head", "pending", "epoch", "incarnation", "active-term", "sequence-exhausted", "range-overflow"} {
		t.Run(field, func(t *testing.T) {
			a := openApplyTestAuthority(t, filepath.Join(t.TempDir(), "authority"))
			if err := a.Register("native", func(context.Context, uint64, []byte) error { return nil }); err != nil {
				t.Fatal(err)
			}
			startMixedBatch(t, a)
			r, _ := a.weightedRuntime()
			// These are white-box admission guard controls, not simulated
			// quorum evidence. The existing reactivation regression separately
			// drives the real cancelled-FSM/activation interleaving.
			if field == "sequence-exhausted" || field == "range-overflow" {
				a.mu.Lock()
				a.state.Last = ^uint64(0)
				if field == "range-overflow" {
					a.state.Last--
				}
				a.state.Committed, a.state.Applied = a.state.Last, a.state.Last
				a.mu.Unlock()
			} else {
				a.afterTransactStatus = func(Status) {
					a.mu.Lock()
					defer a.mu.Unlock()
					switch field {
					case "last":
						a.state.Last++
					case "committed":
						a.state.Committed++
					case "applied":
						a.state.Applied++
					case "head":
						a.state.HeadHash = "changed"
					case "pending":
						a.state.Pending = true
					case "epoch":
						a.state.Epoch++
					case "incarnation":
						a.state.Incarnation = "changed"
					case "active-term":
						r.activeTerm.Store(0)
					}
				}
			}
			before, raftBefore, calls := authorityWriteTxID(t, a), a.RaftStatus().Last, 0
			results, err := a.TransactBatch(t.Context(), func(context.Context, uint64) ([]DomainPayload, error) {
				calls++
				return []DomainPayload{{Domain: "native"}, {Domain: "native"}}, nil
			})
			want := 0
			if field == "range-overflow" {
				want = 1
			}
			if err == nil || errors.Is(err, ErrIndeterminate) || len(results) != 0 || calls != want || authorityWriteTxID(t, a) != before || a.RaftStatus().Last != raftBefore {
				t.Fatalf("stale cut reached prepare/proposal: err=%v calls=%d results=%v", err, calls, results)
			}
		})
	}
}

func TestTransactBatchUnsupportedAndCancelledRejectBeforePrepare(t *testing.T) {
	for _, mode := range []string{"weighted-unstarted", "paired", "hashicorp", "closed", "cancelled", "fenced"} {
		t.Run(mode, func(t *testing.T) {
			cfg := Config{Directory: t.TempDir(), ClusterID: "batch-admission", NodeID: "a", PeerNodeID: "b", Incarnation: "generation", Epoch: 1, Role: Leader, Weighted: mode != "paired" && mode != "hashicorp"}
			if mode == "hashicorp" {
				cfg = hashicorpMarkerConfig(t, cfg.Directory)
			}
			a, err := Open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = a.Close() })
			if mode == "closed" {
				_ = a.Close()
			}
			if mode == "fenced" {
				a.migrationFence = &MigrationFence{}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if mode == "cancelled" {
				cancel()
			}
			calls := 0
			results, err := a.TransactBatch(ctx, func(context.Context, uint64) ([]DomainPayload, error) { calls++; return nil, nil })
			if err == nil || errors.Is(err, ErrIndeterminate) || calls != 0 || len(results) != 0 {
				t.Fatalf("unsupported engine/admission invoked prepare: mode=%s err=%v calls=%d", mode, err, calls)
			}
		})
	}
}

func TestTransactBatchCancelledCallerDoesNotCancelOwnedCommittedApply(t *testing.T) {
	a := openApplyTestAuthority(t, filepath.Join(t.TempDir(), "authority"))
	n := openMixedBatchNative(t, filepath.Join(t.TempDir(), "native.db"))
	t.Cleanup(func() { _ = a.Close() })
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	n.before = func(seq uint64) {
		if seq == 1 {
			close(entered)
			<-release
		}
	}
	registerMixedBatchNative(t, a, n)
	startMixedBatch(t, a)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	planned := mixedBatchCommands(t, 1, "native", "native", "native")
	type outcome struct {
		results []Result
		err     error
	}
	done := make(chan outcome, 1)
	go func() {
		results, err := a.TransactBatch(ctx, func(context.Context, uint64) ([]DomainPayload, error) { return planned, nil })
		done <- outcome{results, err}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("committed native Apply did not start")
	}
	cancel()
	var got outcome
	select {
	case got = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("cancelled caller did not return")
	}
	if !errors.Is(got.err, ErrIndeterminate) || !errors.Is(got.err, context.Canceled) || len(got.results) != 3 {
		t.Fatalf("lost unknown outcome identities: %+v", got)
	}
	// Mutation after return is legal. Late FSM work owns the original bytes.
	for _, command := range planned {
		for i := range command.Payload {
			command.Payload[i] = 'x'
		}
	}
	unblock()
	postCommitWait(t, t.Context(), func() bool { return a.journalStatus().Applied == 3 }, "late committed group Apply")
	state, err := n.state()
	if err != nil || state.Sequence != 3 || state.Value != "native-value" || n.calls.Load() != 3 || n.syncs.Load() != 3 {
		t.Fatalf("caller payload or cancellation leaked into committed FSM: state=%+v err=%v calls=%d syncs=%d", state, err, n.calls.Load(), n.syncs.Load())
	}
}

func TestTransactBatchNativeFailureRetainsOrderedPrefixAndReplays(t *testing.T) {
	for _, syncFailure := range []bool{false, true} {
		name := "apply"
		if syncFailure {
			name = "sync"
		}
		t.Run(name, func(t *testing.T) {
			directory := filepath.Join(t.TempDir(), "authority")
			a := openApplyTestAuthority(t, directory)
			n := openMixedBatchNative(t, filepath.Join(t.TempDir(), "native.db"))
			t.Cleanup(func() { _ = a.Close() })
			n.failAt.Store(2)
			n.failSync.Store(syncFailure)
			registerMixedBatchNative(t, a, n)
			startMixedBatch(t, a)
			results, err := a.TransactBatch(t.Context(), func(_ context.Context, seq uint64) ([]DomainPayload, error) {
				return mixedBatchCommands(t, seq, "native", "native", "native"), nil
			})
			if !errors.Is(err, ErrIndeterminate) || len(results) != 3 {
				t.Fatalf("native failure lost admitted group: results=%v err=%v", results, err)
			}
			s := a.journalStatus()
			if s.Last != 2 || s.Committed != 2 || s.Applied != 1 || !s.Pending || s.DomainApplied["native"] != 1 {
				t.Fatalf("failed native advanced confirmed prefix: %+v", s)
			}
			value, err := n.state()
			if err != nil {
				t.Fatal(err)
			}
			wantNative := uint64(1)
			if syncFailure {
				wantNative = 2
			}
			if value.Sequence != wantNative {
				t.Fatalf("wrong original native failure boundary: %+v", value)
			}
			if err := a.Close(); err != nil {
				t.Fatal(err)
			}
			n.failAt.Store(0)
			reopened := openApplyTestAuthority(t, directory)
			registerMixedBatchNative(t, reopened, n)
			startMixedBatch(t, reopened)
			s = reopened.journalStatus()
			if s.Last != 3 || s.Committed != 3 || s.Applied != 3 || s.Pending || s.DomainApplied["native"] != 3 {
				t.Fatalf("committed tail was not replayed: %+v", s)
			}
			value, err = n.state()
			if err != nil || value.Sequence != 3 {
				t.Fatalf("native replay failed: %+v %v", value, err)
			}
		})
	}
}

func registerMixedBatchNative(t *testing.T, a *Authority, n *mixedBatchNative) {
	t.Helper()
	if err := a.Register("native", n.apply); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("native", func(context.Context) (uint64, error) { value, err := n.state(); return value.Sequence, err }); err != nil {
		t.Fatal(err)
	}
}

func TestTransactBatchNewActivationWithUnchangedJournalIsFresh(t *testing.T) {
	a := openApplyTestAuthority(t, filepath.Join(t.TempDir(), "authority"))
	if err := a.Register("native", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	startMixedBatch(t, a)
	r, _ := a.weightedRuntime()
	a.afterTransactStatus = func(Status) { r.activation.Add(1) }
	calls := 0
	results, err := a.TransactBatch(t.Context(), func(context.Context, uint64) ([]DomainPayload, error) {
		calls++
		return []DomainPayload{{Domain: "native"}}, nil
	})
	if err != nil || calls != 1 || len(results) != 1 {
		t.Fatalf("fresh decorated activation rejected: results=%v err=%v calls=%d", results, err, calls)
	}
}
