package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

type nativeRangeAPI interface{ RegisterNativeRange(...string) error }

func requireNativeRange(t *testing.T, a *Authority) nativeRangeAPI {
	t.Helper()
	api, ok := any(a).(nativeRangeAPI)
	if !ok {
		t.Fatal("Authority has no explicit RegisterNativeRange kernel")
	}
	return api
}

type nativeRangeState struct {
	Sequence uint64
	Count    uint64
}

type nativeRangeDomain struct {
	db                    *bolt.DB
	calls, batches, syncs atomic.Uint64
	fail                  string
	before, afterSync     func(uint64)
}

func openNativeRangeDomain(t *testing.T, path string) *nativeRangeDomain {
	t.Helper()
	db, err := bolt.Open(path, 0600, &bolt.Options{NoSync: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	n := &nativeRangeDomain{db: db}
	t.Cleanup(func() { _ = db.Close() })
	return n
}

func (n *nativeRangeDomain) state() (nativeRangeState, error) {
	var s nativeRangeState
	err := n.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("native"))
		if b == nil {
			return nil
		}
		return json.Unmarshal(b.Get([]byte("state")), &s)
	})
	return s, err
}

func (n *nativeRangeDomain) apply(ctx context.Context, seq uint64, payload []byte) error {
	n.calls.Add(1)
	return n.run(ctx, []BatchCommand{{Sequence: seq, Payload: payload}}, false)
}

func (n *nativeRangeDomain) batch(ctx context.Context, commands []BatchCommand) error {
	n.batches.Add(1)
	if len(commands) < 2 {
		return errors.New("original NativeBatch contract excludes singleton")
	}
	return n.run(ctx, commands, true)
}

func (n *nativeRangeDomain) run(ctx context.Context, commands []BatchCommand, checkPrevious bool) error {
	last := commands[len(commands)-1].Sequence
	if n.before != nil {
		n.before(last)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if n.fail == "apply" {
		return errors.New("fixture native Apply failed")
	}
	if n.fail == "panic" {
		panic("fixture native panic")
	}
	if err := n.db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("native"))
		if err != nil {
			return err
		}
		var s nativeRangeState
		if raw := b.Get([]byte("state")); raw != nil {
			if err := json.Unmarshal(raw, &s); err != nil {
				return err
			}
		}
		if checkPrevious && s.Sequence != commands[0].Previous {
			return fmt.Errorf("wrong native predecessor: marker=%d previous=%d", s.Sequence, commands[0].Previous)
		}
		for i, command := range commands {
			if i > 0 && command.Previous != commands[i-1].Sequence {
				return ErrSequence
			}
			if _, err := walOnlyDecode(command.Sequence, command.Payload); err != nil {
				return err
			}
			if command.Sequence <= s.Sequence {
				continue
			}
			if err := b.Put(seqKey(command.Sequence), command.Payload); err != nil {
				return err
			}
			s.Sequence = command.Sequence
			s.Count++
		}
		data, err := json.Marshal(s)
		if err != nil {
			return err
		}
		return b.Put([]byte("state"), data)
	}); err != nil {
		return err
	}
	n.syncs.Add(1)
	if n.fail == "sync" {
		return errors.New("fixture native Sync failed")
	}
	if err := n.db.Sync(); err != nil {
		return err
	}
	if n.afterSync != nil {
		n.afterSync(last)
	}
	return nil
}

func registerNativeRangeDomains(t *testing.T, a *Authority, p, n *nativeRangeDomain, opt bool) {
	t.Helper()
	if err := a.RegisterNativeBatch("primary", p.apply, p.batch); err != nil {
		t.Fatal(err)
	}
	if err := a.Register("suffix", n.apply); err != nil {
		t.Fatal(err)
	}
	for domain, native := range map[string]*nativeRangeDomain{"primary": p, "suffix": n} {
		if err := a.RegisterWatermark(domain, func(context.Context) (uint64, error) { s, e := native.state(); return s.Sequence, e }); err != nil {
			t.Fatal(err)
		}
	}
	if opt {
		if err := requireNativeRange(t, a).RegisterNativeRange("primary", "suffix"); err != nil {
			t.Fatal(err)
		}
	}
}

func nativeRangeCommands(t *testing.T, a *Authority, domains ...string) ([]Entry, []raft.Entry) {
	t.Helper()
	s := a.journalStatus()
	entries := make([]Entry, len(domains))
	commands := make([]raft.Entry, len(domains))
	for i, domain := range domains {
		seq := s.Last + uint64(i) + 1
		payload, _ := json.Marshal(walOnlyTestValue{Sequence: seq, Value: domain + "-value"})
		e := Entry{Sequence: seq, Epoch: a.cfg.Epoch, Incarnation: a.cfg.Incarnation, Domain: domain, Payload: payload, Previous: s.HeadHash}
		e.Hash = entryHash(e)
		data, err := encodeLegacyCommand(e)
		if err != nil {
			t.Fatal(err)
		}
		entries[i] = e
		commands[i] = raft.Entry{Index: 100 + seq, Term: 3, Kind: "command", Data: data}
		s.HeadHash = e.Hash
	}
	return entries, commands
}

func TestNativeRangeRegistrationIsExplicitOwnedAndBounded(t *testing.T) {
	noop := func(context.Context, uint64, []byte) error { return nil }
	batch := func(context.Context, []BatchCommand) error { return nil }
	a := openApplyTestAuthority(t, t.TempDir())
	api := requireNativeRange(t, a)
	for _, domain := range []string{"a", "b", "c"} {
		if err := a.RegisterNativeBatch(domain, noop, batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Register("plain", noop); err != nil {
		t.Fatal(err)
	}
	d := &walOnlyTestDomain{}
	if err := a.RegisterWALOnly("wal", d.apply, d.stage); err != nil {
		t.Fatal(err)
	}
	for _, pattern := range [][]string{nil, {"a"}, {"a", "a"}, {"a", "b", "a"}, {"a", "missing"}, {"a", "wal"}, {"plain", "plain"}, make([]string, 65)} {
		if err := api.RegisterNativeRange(pattern...); err == nil {
			t.Fatalf("invalid pattern accepted: %v", pattern)
		}
	}
	owned := []string{"a", "b"}
	if err := api.RegisterNativeRange(owned...); err != nil {
		t.Fatal(err)
	}
	owned[1] = "missing"
	for _, pattern := range [][]string{{"a", "b"}, {"a", "c"}} {
		if err := api.RegisterNativeRange(pattern...); err == nil {
			t.Fatal("same first domain overwritten")
		}
	}
	if err := api.RegisterNativeRange("c", "b"); err != nil {
		t.Fatal(err)
	}
	_, commands := nativeRangeCommands(t, a, "a", "b")
	before := authorityWriteTxID(t, a)
	if done, err := a.applyWeightedBatch(t.Context(), commands); err != nil || done != 2 || authorityWriteTxID(t, a)-before != 2 {
		t.Fatalf("owned pattern changed: done=%d err=%v tx=%d", done, err, authorityWriteTxID(t, a)-before)
	}
	closed := openApplyTestAuthority(t, t.TempDir())
	closedAPI := requireNativeRange(t, closed)
	_ = closed.Close()
	if !errors.Is(closedAPI.RegisterNativeRange("a", "b"), ErrClosed) {
		t.Fatal("closed registration accepted")
	}
	plain := openApplyTestAuthority(t, t.TempDir())
	if err := plain.Register("a", noop); err != nil {
		t.Fatal(err)
	}
	if err := plain.Register("b", noop); err != nil {
		t.Fatal(err)
	}
	if err := requireNativeRange(t, plain).RegisterNativeRange("a", "b"); err == nil {
		t.Fatal("pattern without native batch accepted")
	}
	active := openApplyTestAuthority(t, t.TempDir())
	if err := active.RegisterNativeBatch("a", noop, batch); err != nil {
		t.Fatal(err)
	}
	if err := active.Register("b", noop); err != nil {
		t.Fatal(err)
	}
	startMixedBatch(t, active)
	if err := requireNativeRange(t, active).RegisterNativeRange("a", "b"); err == nil {
		t.Fatal("running registration accepted")
	}
}

func TestNativeRangeTwoJournalTransactionsOriginalBytesAndSingleton(t *testing.T) {
	for _, k := range []int{1, 8, 63} {
		t.Run(fmt.Sprint(k), func(t *testing.T) {
			a := openApplyTestAuthority(t, t.TempDir())
			p := openNativeRangeDomain(t, filepath.Join(t.TempDir(), "p.db"))
			n := openNativeRangeDomain(t, filepath.Join(t.TempDir(), "n.db"))
			registerNativeRangeDomains(t, a, p, n, true)
			// Establish nonzero per-domain predecessors through the original path.
			_, prefix := nativeRangeCommands(t, a, "primary", "suffix")
			for _, command := range prefix {
				if err := a.applyWeighted(t.Context(), command.Index, command.Term, command.Data); err != nil {
					t.Fatal(err)
				}
			}
			domains := append(make([]string, k), "suffix")
			for i := 0; i < k; i++ {
				domains[i] = "primary"
			}
			entries, commands := nativeRangeCommands(t, a, domains...)
			before := authorityWriteTxID(t, a)
			ps, ns := p.syncs.Load(), n.syncs.Load()
			pc, pb := p.calls.Load(), p.batches.Load()
			if done, err := a.applyWeightedBatch(t.Context(), commands); err != nil || done != k+1 {
				t.Fatalf("done=%d err=%v", done, err)
			}
			if authorityWriteTxID(t, a)-before != 2 || p.syncs.Load()-ps != 1 || n.syncs.Load()-ns != 1 {
				t.Fatal("range changed journal/native Sync edges")
			}
			if k == 1 {
				if p.calls.Load()-pc != 1 || p.batches.Load() != pb {
					t.Fatal("singleton invoked NativeBatch")
				}
			} else if p.batches.Load()-pb != 1 || p.calls.Load() != pc {
				t.Fatal("native batch not preserved")
			}
			s := a.journalStatus()
			if s.Pending || s.Applied != uint64(k+3) || s.DomainApplied["primary"] != uint64(k+2) || s.DomainApplied["suffix"] != uint64(k+3) {
				t.Fatalf("wrong cut %+v", s)
			}
			for _, e := range entries {
				stored, err := a.getEntry(e.Sequence)
				e.Decision = "commit"
				want, _ := json.Marshal(e)
				got, _ := json.Marshal(stored)
				if err != nil || !bytes.Equal(want, got) {
					t.Fatal("original journal entry changed")
				}
			}
			before = authorityWriteTxID(t, a)
			if done, err := a.applyWeightedBatch(t.Context(), commands); err != nil || done != len(commands) || authorityWriteTxID(t, a) != before {
				t.Fatalf("old replay changed journal: %d %v", done, err)
			}
			pv, _ := p.state()
			nv, _ := n.state()
			if pv.Count != uint64(k+1) || nv.Count != 2 {
				t.Fatalf("replay double-counted: p=%+v n=%+v", pv, nv)
			}
		})
	}
}

type nativeRangeObservation struct {
	Done                                     int
	Failed                                   bool
	Status                                   Status
	Tx                                       uint64
	PCalls, PBatches, PSyncs, NCalls, NSyncs uint64
}

func TestNativeRangeIneligibleSuffixRetainsLegacyPrefix(t *testing.T) {
	for _, mode := range []string{"json", "hash", "sequence", "previous", "epoch", "incarnation", "abort", "unknown", "wal", "control", "extra", "partial", "count", "bytes"} {
		t.Run(mode, func(t *testing.T) {
			var observed [2]nativeRangeObservation
			for i, opt := range []bool{false, true} {
				a := openApplyTestAuthority(t, t.TempDir())
				p := openNativeRangeDomain(t, filepath.Join(t.TempDir(), "p.db"))
				n := openNativeRangeDomain(t, filepath.Join(t.TempDir(), "n.db"))
				registerNativeRangeDomains(t, a, p, n, opt)
				w := &walOnlyTestDomain{}
				if err := a.RegisterWALOnly("wal", w.apply, w.stage); err != nil {
					t.Fatal(err)
				}
				domains := []string{"primary", "primary", "suffix"}
				if mode == "partial" {
					domains = domains[:2]
				}
				if mode == "extra" {
					domains = append(domains, "primary")
				}
				if mode == "count" {
					domains = make([]string, 65)
					for j := range domains {
						domains[j] = "primary"
					}
					domains[64] = "suffix"
				}
				entries, commands := nativeRangeCommands(t, a, domains...)
				if mode == "bytes" {
					previous := ""
					for j := range entries {
						e := &entries[j]
						e.Previous = previous
						e.Payload, _ = json.Marshal(walOnlyTestValue{Sequence: e.Sequence, Value: strings.Repeat("x", (21<<20)/10)})
						e.Hash = entryHash(*e)
						commands[j].Data, _ = encodeLegacyCommand(*e)
						previous = e.Hash
					}
					totalPayload, totalEncoded := 0, 0
					for j := range entries {
						totalPayload += len(entries[j].Payload)
						totalEncoded += len(commands[j].Data)
					}
					if totalPayload >= MaxWALOnlyBatchBytes || totalEncoded <= MaxWALOnlyBatchBytes {
						t.Fatal("fixture did not isolate encoded byte limit")
					}
				} else if mode != "partial" && mode != "extra" && mode != "count" {
					e := entries[2]
					switch mode {
					case "json":
						commands[2].Data = []byte("{")
					case "hash":
						e.Hash = "bad"
					case "sequence":
						e.Sequence++
					case "previous":
						e.Previous = "bad"
					case "epoch":
						e.Epoch++
					case "incarnation":
						e.Incarnation = "bad"
					case "abort":
						e.Decision = "abort"
					case "unknown":
						e.Domain = "unknown"
					case "wal":
						e.Domain = "wal"
					case "control":
						commands[2].Data = []byte(`{"format":"compactfs-authority-migration-fence-command","version":1}`)
					}
					if mode != "json" && mode != "control" {
						if mode != "hash" {
							e.Hash = entryHash(e)
						}
						commands[2].Data, _ = encodeLegacyCommand(e)
					}
				}
				before := authorityWriteTxID(t, a)
				done, err := a.applyWeightedBatch(t.Context(), commands)
				observed[i] = nativeRangeObservation{done, err != nil, a.journalStatus(), authorityWriteTxID(t, a) - before, p.calls.Load(), p.batches.Load(), p.syncs.Load(), n.calls.Load(), n.syncs.Load()}
			}
			if !reflect.DeepEqual(observed[0], observed[1]) {
				t.Fatalf("ineligible range changed legacy prefix:\nlegacy=%+v\nopt=%+v", observed[0], observed[1])
			}
		})
	}
}

func TestNativeRangeFailureLeavesWholePendingAndReplays(t *testing.T) {
	for _, mode := range []string{"first-apply", "first-sync", "last-apply", "last-sync", "panic", "mark", "store", "cancel-before", "cancel-between", "cancel-after-native"} {
		t.Run(mode, func(t *testing.T) {
			directory := filepath.Join(t.TempDir(), "authority")
			a := openApplyTestAuthority(t, directory)
			p := openNativeRangeDomain(t, filepath.Join(t.TempDir(), "p.db"))
			n := openNativeRangeDomain(t, filepath.Join(t.TempDir(), "n.db"))
			registerNativeRangeDomains(t, a, p, n, true)
			entries, commands := nativeRangeCommands(t, a, "primary", "primary", "suffix")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch mode {
			case "first-apply":
				p.fail = "apply"
			case "first-sync":
				p.fail = "sync"
			case "last-apply":
				n.fail = "apply"
			case "last-sync":
				n.fail = "sync"
			case "panic":
				n.fail = "panic"
			case "mark":
				n.afterSync = func(uint64) { _ = a.db.Close() }
			case "store":
				_ = a.db.Close()
			case "cancel-before":
				cancel()
			case "cancel-between":
				p.afterSync = func(uint64) { cancel() }
			case "cancel-after-native":
				n.afterSync = func(uint64) { cancel() }
			}
			done := 0
			var err error
			var caught any
			func() { defer func() { caught = recover() }(); done, err = a.applyWeightedBatch(ctx, commands) }()
			if mode == "cancel-after-native" {
				if err != nil || caught != nil || done != 3 || a.journalStatus().Pending {
					t.Fatalf("late cancellation lost durable mark: %d %v %v", done, err, caught)
				}
				return
			}
			if mode == "panic" {
				if caught == nil {
					t.Fatal("native panic swallowed")
				}
			} else if err == nil || done != 0 {
				t.Fatalf("failure returned native prefix: %d %v", done, err)
			}
			s := a.journalStatus()
			wantLast := uint64(3)
			if mode == "store" || mode == "cancel-before" {
				wantLast = 0
			}
			if s.Last != wantLast || s.Committed != wantLast || s.Applied != 0 || s.Pending != (wantLast != 0) || len(s.DomainApplied) != 0 {
				t.Fatalf("wrong pending cut %+v", s)
			}
			if strings.HasPrefix(mode, "first") && n.calls.Load() != 0 {
				t.Fatal("failure applied later domain")
			}
			_ = a.Close()
			p.fail = ""
			n.fail = ""
			p.afterSync = nil
			n.afterSync = nil
			reopened := openApplyTestAuthority(t, directory)
			registerNativeRangeDomains(t, reopened, p, n, false)
			for _, command := range commands {
				if err := reopened.applyWeighted(t.Context(), command.Index, command.Term, command.Data); err != nil {
					t.Fatal(err)
				}
			}
			s = reopened.journalStatus()
			pv, _ := p.state()
			nv, _ := n.state()
			if s.Pending || s.Applied != 3 || s.DomainApplied["primary"] != 2 || s.DomainApplied["suffix"] != 3 || pv.Count != 2 || nv.Count != 1 {
				t.Fatalf("scalar reopen failed/double-counted: %+v p=%+v n=%+v", s, pv, nv)
			}
			for _, e := range entries {
				stored, err := reopened.getEntry(e.Sequence)
				if err != nil || stored.Hash != e.Hash {
					t.Fatal("reopen lost original command")
				}
			}
		})
	}
}

func TestNativeRangeCommittedFailureAndProofRuntimeReopen(t *testing.T) {
	for _, failure := range []bool{false, true} {
		t.Run(fmt.Sprint(failure), func(t *testing.T) {
			directory := filepath.Join(t.TempDir(), "authority")
			a := openApplyTestAuthority(t, directory)
			p := openNativeRangeDomain(t, filepath.Join(t.TempDir(), "p.db"))
			n := openNativeRangeDomain(t, filepath.Join(t.TempDir(), "n.db"))
			registerNativeRangeDomains(t, a, p, n, true)
			if failure {
				n.fail = "apply"
			}
			startMixedBatch(t, a)
			results, proof, err := a.TransactBatchWithPostCommitProof(t.Context(), func(_ context.Context, seq uint64) ([]DomainPayload, error) {
				return mixedBatchCommands(t, seq, "primary", "primary", "suffix"), nil
			})
			if len(results) != 3 {
				t.Fatalf("original range missing %v %v", results, err)
			}
			if failure {
				if !errors.Is(err, ErrIndeterminate) || proof != nil {
					t.Fatalf("failed range granted proof: %v %v", proof, err)
				}
				s := a.journalStatus()
				if s.Applied != 0 || s.Last != 3 || !s.Pending {
					t.Fatalf("failure prefix %+v", s)
				}
				if err := a.Check(t.Context()); err == nil {
					t.Fatal("failed runtime admitted authority read")
				}
			} else {
				if err != nil || proof == nil {
					t.Fatalf("complete range proof missing %v", err)
				}
				used, err := a.TryViewAfterCommit(t.Context(), proof, func(s Status) error {
					if s.Pending || s.Applied != 3 {
						return ErrSequence
					}
					return nil
				})
				if err != nil || !used {
					t.Fatalf("complete proof failed: %t %v", used, err)
				}
			}
			if err := a.Close(); err != nil {
				t.Fatal(err)
			}
			n.fail = ""
			reopened := openApplyTestAuthority(t, directory)
			registerNativeRangeDomains(t, reopened, p, n, false)
			startMixedBatch(t, reopened)
			s := reopened.journalStatus()
			pv, _ := p.state()
			nv, _ := n.state()
			if s.Pending || s.Applied != 3 || pv.Count != 2 || nv.Count != 1 {
				t.Fatalf("Raft scalar replay failed %+v %+v %+v", s, pv, nv)
			}
			if _, err := reopened.Transact(t.Context(), "suffix", func(_ context.Context, seq uint64) ([]byte, error) {
				return json.Marshal(walOnlyTestValue{Sequence: seq, Value: "new"})
			}); err != nil {
				t.Fatalf("post-replay mutation failed: %v", err)
			}
		})
	}
}

func TestNativeRangeMaxPatternAndScalarSuffixRuns(t *testing.T) {
	t.Run("64-domain-pattern", func(t *testing.T) {
		a := openApplyTestAuthority(t, t.TempDir())
		pattern := make([]string, 64)
		noop := func(context.Context, uint64, []byte) error { return nil }
		for i := range pattern {
			pattern[i] = fmt.Sprintf("domain-%d", i)
			var err error
			if i == 0 {
				err = a.RegisterNativeBatch(pattern[i], noop, func(context.Context, []BatchCommand) error { return errors.New("singleton batch forbidden") })
			} else {
				err = a.Register(pattern[i], noop)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		if err := requireNativeRange(t, a).RegisterNativeRange(pattern...); err != nil {
			t.Fatal(err)
		}
		_, commands := nativeRangeCommands(t, a, pattern...)
		before := authorityWriteTxID(t, a)
		if done, err := a.applyWeightedBatch(t.Context(), commands); err != nil || done != 64 || authorityWriteTxID(t, a)-before != 2 {
			t.Fatalf("max pattern failed: %d %v", done, err)
		}
	})
	t.Run("ordinary-run-keeps-each-sync", func(t *testing.T) {
		a := openApplyTestAuthority(t, t.TempDir())
		p := openNativeRangeDomain(t, filepath.Join(t.TempDir(), "p.db"))
		n := openNativeRangeDomain(t, filepath.Join(t.TempDir(), "n.db"))
		registerNativeRangeDomains(t, a, p, n, true)
		_, commands := nativeRangeCommands(t, a, "primary", "primary", "suffix", "suffix")
		before := authorityWriteTxID(t, a)
		if done, err := a.applyWeightedBatch(t.Context(), commands); err != nil || done != 4 || authorityWriteTxID(t, a)-before != 2 || p.syncs.Load() != 1 || n.syncs.Load() != 2 || n.calls.Load() != 2 {
			t.Fatalf("ordinary native run lost Sync: %d %v", done, err)
		}
	})
}

func TestNativeRangeBorrowedDomainCutNeverAdvancesOnPartialSync(t *testing.T) {
	a := openApplyTestAuthority(t, t.TempDir())
	p := openNativeRangeDomain(t, filepath.Join(t.TempDir(), "p.db"))
	n := openNativeRangeDomain(t, filepath.Join(t.TempDir(), "n.db"))
	registerNativeRangeDomains(t, a, p, n, true)
	_, prefix := nativeRangeCommands(t, a, "primary", "suffix")
	for _, command := range prefix {
		if err := a.applyWeighted(t.Context(), command.Index, command.Term, command.Data); err != nil {
			t.Fatal(err)
		}
	}
	borrowed := a.journalStatusApply().DomainApplied
	p.afterSync = func(uint64) {
		if borrowed["primary"] != 1 || borrowed["suffix"] != 2 || a.journalStatus().Applied != 2 {
			t.Fatal("native progress escaped private frontier")
		}
	}
	n.fail = "apply"
	_, commands := nativeRangeCommands(t, a, "primary", "primary", "suffix")
	if done, err := a.applyWeightedBatch(t.Context(), commands); err == nil || done != 0 {
		t.Fatalf("partial native result: %d %v", done, err)
	}
	if !reflect.DeepEqual(borrowed, map[string]uint64{"primary": 1, "suffix": 2}) {
		t.Fatalf("borrowed domain map mutated: %v", borrowed)
	}
}

func TestNativeRangeThreeAuthenticatedVotersDurableOriginalCommands(t *testing.T) {
	for _, k := range []int{1, 8} {
		t.Run(fmt.Sprint(k), func(t *testing.T) {
			primaries := map[string]*nativeRangeDomain{}
			suffixes := map[string]*nativeRangeDomain{}
			f := newWALBatchNetworkFixtureWithDomains(t, false, func(a *Authority) {
				p := openNativeRangeDomain(t, filepath.Join(t.TempDir(), a.cfg.NodeID+"-p.db"))
				n := openNativeRangeDomain(t, filepath.Join(t.TempDir(), a.cfg.NodeID+"-n.db"))
				primaries[a.cfg.NodeID] = p
				suffixes[a.cfg.NodeID] = n
				registerNativeRangeDomains(t, a, p, n, true)
				t.Cleanup(func() { _ = a.Close() })
			})
			a := f.nodes["a"].a
			before := map[string]uint64{}
			for id, node := range f.nodes {
				before[id] = authorityWriteTxID(t, node.a)
			}
			var planned []DomainPayload
			results, proof, err := a.TransactBatchWithPostCommitProof(f.ctx, func(_ context.Context, seq uint64) ([]DomainPayload, error) {
				domains := make([]string, k+1)
				for i := 0; i < k; i++ {
					domains[i] = "primary"
				}
				domains[k] = "suffix"
				planned = mixedBatchCommands(t, seq, domains...)
				return planned, nil
			})
			if err != nil || len(results) != k+1 || proof == nil {
				t.Fatalf("three-voter range failed: %v %v", results, err)
			}
			proof.Revoke()
			for id, node := range f.nodes {
				postCommitWait(t, f.ctx, func() bool { return node.a.journalStatus().Applied == uint64(k+1) }, id+" native range")
				s := node.a.journalStatus()
				p, n := primaries[id], suffixes[id]
				ps, pe := p.state()
				ns, ne := n.state()
				if s.Pending || s.Last != uint64(k+1) || s.Committed != s.Last || s.DomainApplied["primary"] != uint64(k) || s.DomainApplied["suffix"] != uint64(k+1) || ps.Count != uint64(k) || ns.Count != 1 || pe != nil || ne != nil || p.syncs.Load() != 1 || n.syncs.Load() != 1 || authorityWriteTxID(t, node.a)-before[id] != 2 {
					t.Fatalf("%s incomplete durable cut: %+v p=%+v n=%+v tx=%d", id, s, ps, ns, authorityWriteTxID(t, node.a)-before[id])
				}
				previous := ""
				for i, command := range planned {
					entry, err := node.a.getEntry(uint64(i + 1))
					if err != nil || entry.Domain != command.Domain || !bytes.Equal(entry.Payload, command.Payload) || entry.Previous != previous || entry.Hash != entryHash(entry) || entry.Decision != "commit" {
						t.Fatalf("%s altered original command %d", id, i)
					}
					previous = entry.Hash
				}
			}
		})
	}
}

func TestNativeRangeCallerCancelLeavesOwnedFSMAndReadsBlocked(t *testing.T) {
	a := openApplyTestAuthority(t, t.TempDir())
	p := openNativeRangeDomain(t, filepath.Join(t.TempDir(), "p.db"))
	n := openNativeRangeDomain(t, filepath.Join(t.TempDir(), "n.db"))
	registerNativeRangeDomains(t, a, p, n, true)
	entered, release := make(chan struct{}), make(chan struct{})
	var released atomic.Bool
	n.before = func(uint64) { close(entered); <-release }
	defer func() {
		if released.CompareAndSwap(false, true) {
			close(release)
		}
	}()
	startMixedBatch(t, a)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	type response struct {
		results []Result
		proof   *PostCommitProof
		err     error
	}
	reply := make(chan response, 1)
	go func() {
		results, proof, err := a.TransactBatchWithPostCommitProof(ctx, func(_ context.Context, seq uint64) ([]DomainPayload, error) {
			return mixedBatchCommands(t, seq, "primary", "primary", "suffix"), nil
		})
		reply <- response{results, proof, err}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("native callback not entered")
	}
	readCtx, stopRead := context.WithTimeout(t.Context(), 50*time.Millisecond)
	var readCalled atomic.Bool
	readErr := a.ViewBarrier(readCtx, func(Status) error { readCalled.Store(true); return nil })
	stopRead()
	if readErr == nil || readCalled.Load() {
		t.Fatal("partial native range admitted authoritative read")
	}
	cancel()
	select {
	case got := <-reply:
		if !errors.Is(got.err, ErrIndeterminate) || len(got.results) != 3 || got.proof != nil {
			t.Fatalf("caller cancel lost unknown outcome: %+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("caller cancel blocked behind owned native callback")
	}
	if released.CompareAndSwap(false, true) {
		close(release)
	}
	postCommitWait(t, t.Context(), func() bool { return a.journalStatus().Applied == 3 }, "owned native range apply after caller cancel")
	s := a.journalStatus()
	ps, _ := p.state()
	ns, _ := n.state()
	if s.Pending || ps.Count != 2 || ns.Count != 1 {
		t.Fatalf("caller cancellation abandoned committed FSM: %+v %+v %+v", s, ps, ns)
	}
}
