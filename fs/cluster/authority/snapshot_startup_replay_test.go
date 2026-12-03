package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	bolt "go.etcd.io/bbolt"
)

// These are owner/FSM validation tests, not consensus qualification. The real
// native cold-open integration separately exercises the production Start scope.
func startupJournalFixture(t *testing.T) (*Authority, AuthoritySnapshotImage, []Entry, []raft.Log, raftFSMWatermark) {
	t.Helper()
	a, err := Open(hashicorpMarkerConfig(t, filepath.Join(t.TempDir(), "authority")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, domain := range []string{"alpha", "beta"} {
		var applied uint64
		if err := a.Register(domain, func(_ context.Context, sequence uint64, _ []byte) error { applied = sequence; return nil }); err != nil {
			t.Fatal(err)
		}
		if err := a.RegisterWatermark(domain, func(context.Context) (uint64, error) { return applied, nil }); err != nil {
			t.Fatal(err)
		}
	}
	var journal []Entry
	var logs []raft.Log
	for i, domain := range []string{"alpha", "beta", "alpha"} {
		entry := Entry{Sequence: uint64(i + 1), Epoch: a.cfg.Epoch, Incarnation: a.cfg.Incarnation, Domain: domain, Payload: []byte{byte(i + 1)}}
		if i > 0 {
			entry.Previous = journal[i-1].Hash
		}
		entry.Hash = entryHash(entry)
		body, err := EncodeCommand(entry)
		if err != nil {
			t.Fatal(err)
		}
		log := raft.Log{Index: uint64(i + 1), Term: 2, Type: raft.LogCommand, Data: body}
		if err, ok := a.applyRaftLog(t.Context(), &log).(error); ok {
			t.Fatal(err)
		}
		entry.Decision = "commit"
		journal = append(journal, entry)
		logs = append(logs, log)
	}
	image := AuthoritySnapshotImage{AuthorityVersion: Version, ClusterID: a.cfg.ClusterID, SourceNodeID: a.cfg.NodeID, SourceIncarnation: a.cfg.Incarnation, SourceEpoch: a.cfg.Epoch,
		Last: 1, Committed: 1, Applied: 1, HeadHash: journal[0].Hash, DomainApplied: map[string]uint64{"alpha": 1}, Journal: cloneSnapshotEntries(journal[:1]),
		Domains: []SnapshotDomain{{Version: SnapshotDomainVersion, Domain: "alpha", Applied: 1, Payload: []byte("alpha snapshot")}, {Version: SnapshotDomainVersion, Domain: "beta", Payload: []byte("empty beta")}}}
	if err := ValidateAuthoritySnapshotImage(image); err != nil {
		t.Fatal(err)
	}
	wm, err := a.readRaftWatermark()
	if err != nil {
		t.Fatal(err)
	}
	return a, image, journal, logs, wm
}

func TestSnapshotStartupReplayScopeBindsImageOwnsAndExpires(t *testing.T) {
	a, image, journal, _, wm := startupJournalFixture(t)
	validated, status, err := a.validatedStartupJournal(t.Context(), image, wm)
	if err != nil || !reflect.DeepEqual(validated, journal) {
		t.Fatalf("validated=%+v err=%v", validated, err)
	}
	ctx, revoke := bindSnapshotStartupReplay(t.Context(), image, validated, status.Status)
	defer revoke()
	proof, ok, err := SnapshotStartupReplay(ctx, image.Domains[0])
	if err != nil || !ok || proof.Version != 1 || proof.Applied != 3 || len(proof.Entries) != 1 || proof.Entries[0].Sequence != 3 {
		t.Fatalf("proof=%+v ok=%v err=%v", proof, ok, err)
	}
	proof.Entries[0].Payload[0]++
	again, _, err := SnapshotStartupReplay(ctx, image.Domains[0])
	if err != nil || !bytes.Equal(again.Entries[0].Payload, journal[2].Payload) {
		t.Fatalf("proof aliases owner: %+v %v", again, err)
	}
	for _, change := range []func(*SnapshotDomain){func(x *SnapshotDomain) { x.Domain = "foreign" }, func(x *SnapshotDomain) { x.Version++ }, func(x *SnapshotDomain) { x.Applied++ }, func(x *SnapshotDomain) { x.Payload = []byte("other snapshot") }} {
		x := image.Domains[0]
		change(&x)
		got, _, err := SnapshotStartupReplay(ctx, x)
		if err == nil || !reflect.DeepEqual(got, SnapshotStartupReplayProof{}) {
			t.Fatalf("drift proof=%+v err=%v", got, err)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if got, _, err := SnapshotStartupReplay(canceled, image.Domains[0]); !errors.Is(err, context.Canceled) || !reflect.DeepEqual(got, SnapshotStartupReplayProof{}) {
		t.Fatalf("canceled=%+v %v", got, err)
	}
	revoke()
	for _, outside := range []context.Context{ctx, context.Background()} {
		if got, ok, err := SnapshotStartupReplay(outside, image.Domains[0]); ok || err != nil || !reflect.DeepEqual(got, SnapshotStartupReplayProof{}) {
			t.Fatalf("outside=%+v %v %v", got, ok, err)
		}
	}
}

func TestSnapshotStartupReplayValidatesWholePersistentJournal(t *testing.T) {
	cases := []struct {
		name        string
		bucket, key []byte
		change      func([]byte) []byte
	}{
		{"missing-tail", entriesBucket, seqKey(3), func([]byte) []byte { return nil }},
		{"unknown-tail-field", entriesBucket, seqKey(2), func(b []byte) []byte {
			return append(append([]byte(nil), b[:len(b)-1]...), []byte(`,"unknown":true}`)...)
		}},
		{"corrupt-tail-hash", entriesBucket, seqKey(2), func(b []byte) []byte {
			var e Entry
			_ = json.Unmarshal(b, &e)
			e.Payload = []byte("wrong")
			out, _ := json.Marshal(e)
			return out
		}},
		{"undecided-tail", entriesBucket, seqKey(3), func(b []byte) []byte {
			var e Entry
			_ = json.Unmarshal(b, &e)
			e.Decision = ""
			out, _ := json.Marshal(e)
			return out
		}},
		{"state-ram-gap", stateBucket, stateKey, func(b []byte) []byte {
			var s Status
			_ = json.Unmarshal(b, &s)
			s.Applied--
			out, _ := json.Marshal(s)
			return out
		}},
		{"state-domain-gap", stateBucket, stateKey, func(b []byte) []byte {
			var s Status
			_ = json.Unmarshal(b, &s)
			s.DomainApplied["beta"] = 1
			out, _ := json.Marshal(s)
			return out
		}},
		{"foreign-history", entriesBucket, seqKey(1), func(b []byte) []byte {
			var e Entry
			_ = json.Unmarshal(b, &e)
			e.Incarnation = "foreign"
			e.Hash = entryHash(e)
			out, _ := json.Marshal(e)
			return out
		}},
		{"fsm-null", fsmBucket, []byte(raftFSMWatermarkKey), func(b []byte) []byte { return bytes.Replace(b, []byte(`"sequence":3`), []byte(`"sequence":null`), 1) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, image, _, _, wm := startupJournalFixture(t)
			if err := a.db.Update(func(tx *bolt.Tx) error {
				b := tx.Bucket(tc.bucket)
				raw := append([]byte(nil), b.Get(tc.key)...)
				changed := tc.change(raw)
				if bytes.Equal(raw, changed) {
					t.Fatal("mutation unchanged")
				}
				if changed == nil {
					return b.Delete(tc.key)
				}
				return b.Put(tc.key, changed)
			}); err != nil {
				t.Fatal(err)
			}
			before := a.journalStatus()
			got, status, err := a.validatedStartupJournal(t.Context(), image, wm)
			if err == nil || got != nil || !reflect.DeepEqual(status, startupReplayCut{}) {
				t.Fatalf("accepted corrupt cut: journal=%+v status=%+v err=%v", got, status, err)
			}
			if !reflect.DeepEqual(a.journalStatus(), before) {
				t.Fatal("failed validation changed RAM")
			}
		})
	}
}

func TestSnapshotStartupReplayBindsExactRetainedRaftTail(t *testing.T) {
	a, image, journal, logs, wm := startupJournalFixture(t)
	meta := hashicorpraft.SnapshotMeta{AppliedIndex: 1, AppliedTerm: 2}
	if err := a.validateStartupRaftTail(t.Context(), image, meta, journal, logs[1:], wm); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		change func([]raft.Log) []raft.Log
	}{
		{"missing", func(x []raft.Log) []raft.Log { return x[:1] }},
		{"foreign-command", func(x []raft.Log) []raft.Log {
			var e Entry
			_ = json.Unmarshal([]byte(`{}`), &e)
			e = journal[1]
			e.Decision = ""
			e.Incarnation = "foreign"
			e.Hash = entryHash(e)
			x[0].Data, _ = EncodeCommand(e)
			return x
		}},
		{"future-term", func(x []raft.Log) []raft.Log { x[0].Term = 3; return x }},
		{"wrong-final-hash", func(x []raft.Log) []raft.Log { x[1].Data = []byte("unknown"); return x }},
		{"unknown-type", func(x []raft.Log) []raft.Log { x[0].Type = 99; return x }},
		{"missing-command", func(x []raft.Log) []raft.Log { x[0].Type = raft.LogNoop; return x }},
		{"index-gap", func(x []raft.Log) []raft.Log { x[0].Index++; return x }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			x := append([]raft.Log(nil), logs[1:]...)
			x = tc.change(x)
			if err := a.validateStartupRaftTail(t.Context(), image, meta, journal, x, wm); err == nil {
				t.Fatal("accepted incompatible retained tail")
			}
		})
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := a.validateStartupRaftTail(canceled, image, meta, journal, logs[1:], wm); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel=%v", err)
	}
}
