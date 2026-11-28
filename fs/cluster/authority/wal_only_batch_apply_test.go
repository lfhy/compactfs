package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

func walBatchStage(d *walOnlyTestDomain) StageBatchApplyFunc {
	return func(ctx context.Context, commands []BatchCommand) (StagedApply, error) {
		d.stages.Add(1)
		d.mu.Lock()
		var value walOnlyTestValue
		for _, command := range commands {
			var err error
			value, err = walOnlyDecode(command.Sequence, command.Payload)
			if err != nil {
				d.mu.Unlock()
				return StagedApply{}, err
			}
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
		}, d.stageError
	}
}

func walBatchEntries(t *testing.T, a *Authority, n int) ([]Entry, []raft.Entry) {
	t.Helper()
	s := a.journalStatus()
	entries, commands := make([]Entry, n), make([]raft.Entry, n)
	for i := range entries {
		seq := s.Last + uint64(i) + 1
		payload, err := json.Marshal(walOnlyTestValue{Sequence: seq, Value: "original-format-command"})
		if err != nil {
			t.Fatal(err)
		}
		e := Entry{Sequence: seq, Epoch: a.cfg.Epoch, Incarnation: a.cfg.Incarnation, Domain: "wal-memory", Previous: s.HeadHash, Payload: payload}
		e.Hash = entryHash(e)
		data, err := encodeLegacyCommand(e)
		if err != nil {
			t.Fatal(err)
		}
		entries[i], commands[i] = e, raft.Entry{Index: 10 + seq, Term: 3, Kind: "command", Data: data}
		s.HeadHash = e.Hash
	}
	return entries, commands
}

func TestWALOnlyBatchApplyOneDurableTransactionAndOriginalBytes(t *testing.T) {
	a := openApplyTestAuthority(t, t.TempDir())
	d := &walOnlyTestDomain{}
	if err := a.RegisterWALOnlyBatch("wal-memory", d.apply, d.stage, walBatchStage(d)); err != nil {
		t.Fatal(err)
	}
	entries, commands := walBatchEntries(t, a, 3)
	before := authorityWriteTxID(t, a)
	n, err := a.applyWeightedBatch(context.Background(), commands)
	if err != nil || n != 3 || authorityWriteTxID(t, a)-before != 1 {
		t.Fatalf("batch n=%d err=%v transactions=%d", n, err, authorityWriteTxID(t, a)-before)
	}
	walOnlyAssertComplete(t, a, d, entries[2])
	if d.stages.Load() != 1 || d.publishes.Load() != 1 || d.discards.Load() != 0 || d.applyCalls.Load() != 0 {
		t.Fatal("batch did not transfer exactly one staged owner")
	}
	for _, e := range entries {
		stored, err := a.getEntry(e.Sequence)
		if err != nil {
			t.Fatal(err)
		}
		e.Decision = "commit"
		want, _ := json.Marshal(e)
		got, _ := json.Marshal(stored)
		if !bytes.Equal(got, want) {
			t.Fatal("batch changed original standalone journal entry bytes")
		}
	}
	// Duplicate replay uses original Apply, with no new journal transaction.
	n, err = a.applyWeightedBatch(context.Background(), commands)
	if err != nil || n != 3 || authorityWriteTxID(t, a)-before != 1 || d.applyCalls.Load() != 3 || d.stages.Load() != 1 {
		t.Fatalf("duplicate replay n=%d err=%v", n, err)
	}
}

func TestWALOnlyBatchFailureOwnershipAndCommittedReplay(t *testing.T) {
	for _, mode := range []string{"stage", "stage-cancel", "missing-publish", "missing-discard", "rollback", "cancel-after-durable"} {
		t.Run(mode, func(t *testing.T) {
			a := openApplyTestAuthority(t, t.TempDir())
			d := &walOnlyTestDomain{}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			fault := errors.New("batch failure fixture")
			stage := walBatchStage(d)
			switch mode {
			case "stage":
				d.stageError = fault
			case "stage-cancel":
				d.afterStage = func(context.Context) { cancel() }
			case "missing-publish", "missing-discard":
				// Invalid providers must retain no lock for the absent finish.
				stage = func(context.Context, []BatchCommand) (StagedApply, error) {
					p := StagedApply{Publish: func() { d.publishes.Add(1) }, Discard: func() { d.discards.Add(1) }}
					if mode == "missing-publish" {
						p.Publish = nil
					} else {
						p.Discard = nil
					}
					return p, nil
				}
			case "rollback":
				a.walOnlyCommitBefore = func() error { return fault }
			case "cancel-after-durable":
				a.walOnlyCommitAfter = func() {
					if walOnlyPersisted(t, a).Applied != 3 || a.journalStatus().Applied != 0 || d.state().Sequence != 0 {
						t.Fatal("durable-before-RAM boundary was skipped")
					}
					cancel()
				}
				d.onPublish = func() {
					if a.journalStatus().Applied != 0 {
						t.Fatal("Authority RAM advanced before domain publication")
					}
				}
			}
			if err := a.RegisterWALOnlyBatch("wal-memory", d.apply, d.stage, stage); err != nil {
				t.Fatal(err)
			}
			entries, commands := walBatchEntries(t, a, 3)
			before := authorityWriteTxID(t, a)
			n, err := a.applyWeightedBatch(ctx, commands)
			if mode == "cancel-after-durable" {
				if err != nil || n != 3 || d.publishes.Load() != 1 || d.discards.Load() != 0 || authorityWriteTxID(t, a)-before != 1 {
					t.Fatalf("durable publication interrupted n=%d err=%v", n, err)
				}
				walOnlyAssertComplete(t, a, d, entries[2])
				return
			}
			if err == nil || n != 0 || d.publishes.Load() != 0 || d.state().Sequence != 0 {
				t.Fatalf("failure published n=%d err=%v", n, err)
			}
			if mode != "missing-discard" && d.discards.Load() != 1 {
				t.Fatal("stage ownership was not discarded exactly once")
			}
			s := walOnlyPersisted(t, a)
			if mode == "rollback" {
				if s.Last != 0 || authorityWriteTxID(t, a) != before {
					t.Fatal("transaction rollback left a partial journal")
				}
				if err := a.db.View(func(tx *bolt.Tx) error {
					for _, e := range entries {
						if tx.Bucket(entriesBucket).Get(seqKey(e.Sequence)) != nil {
							t.Fatal("rolled back entry persisted")
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				a.walOnlyCommitBefore = nil
			} else {
				if s.Last != 3 || s.Committed != 3 || s.Applied != 0 || !s.Pending || s.HeadHash != entries[2].Hash {
					t.Fatalf("decided range lost on stage failure %+v", s)
				}
				for _, e := range entries {
					got, err := a.getEntry(e.Sequence)
					if err != nil || got.Decision != "commit" || got.Hash != e.Hash {
						t.Fatalf("original pending entry lost %+v err=%v", got, err)
					}
				}
			}
			// Already committed pending entries must use ordinary replay and
			// must not require another StageBatch or leave a lent lock behind.
			d.stageError, d.afterStage = nil, nil
			for _, command := range commands {
				if err := a.applyWeighted(context.Background(), command.Index, command.Term, command.Data); err != nil {
					t.Fatal(err)
				}
			}
			walOnlyAssertComplete(t, a, d, entries[2])
		})
	}
}

func TestWALOnlyBatchMalformedSuffixKeepsExactValidPrefix(t *testing.T) {
	for _, corruption := range []string{"json", "hash", "sequence", "previous", "epoch", "incarnation"} {
		t.Run(corruption, func(t *testing.T) {
			a := openApplyTestAuthority(t, t.TempDir())
			d := &walOnlyTestDomain{}
			if err := a.RegisterWALOnlyBatch("wal-memory", d.apply, d.stage, walBatchStage(d)); err != nil {
				t.Fatal(err)
			}
			entries, commands := walBatchEntries(t, a, 3)
			e := entries[2]
			switch corruption {
			case "json":
				commands[2].Data = []byte("{")
			case "hash":
				e.Hash = "bad"
			case "sequence":
				e.Sequence++
				e.Hash = entryHash(e)
			case "previous":
				e.Previous = "bad"
				e.Hash = entryHash(e)
			case "epoch":
				e.Epoch++
				e.Hash = entryHash(e)
			case "incarnation":
				e.Incarnation = "other"
				e.Hash = entryHash(e)
			}
			if corruption != "json" {
				commands[2].Data, _ = encodeLegacyCommand(e)
			}
			n, err := a.applyWeightedBatch(context.Background(), commands)
			if n != 2 || err == nil {
				t.Fatalf("malformed suffix count=%d err=%v", n, err)
			}
			walOnlyAssertComplete(t, a, d, entries[1])
		})
	}
}

func TestWALOnlyBatchUnregisteredRangeUsesOriginalApply(t *testing.T) {
	for _, walOnly := range []bool{false, true} {
		a := openApplyTestAuthority(t, t.TempDir())
		d := &walOnlyTestDomain{}
		var err error
		if walOnly {
			err = a.RegisterWALOnly("wal-memory", d.apply, d.stage)
		} else {
			err = a.Register("wal-memory", d.apply)
		}
		if err != nil {
			t.Fatal(err)
		}
		entries, commands := walBatchEntries(t, a, 3)
		before := authorityWriteTxID(t, a)
		n, err := a.applyWeightedBatch(context.Background(), commands)
		want := uint64(6)
		if walOnly {
			want = 3
		}
		if err != nil || n != 3 || authorityWriteTxID(t, a)-before != want {
			t.Fatalf("fallback n=%d err=%v transactions=%d want=%d", n, err, authorityWriteTxID(t, a)-before, want)
		}
		walOnlyAssertComplete(t, a, d, entries[2])
	}
}
