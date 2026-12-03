//go:build linux

package authority

import (
	"bytes"
	"errors"
	"os"
	"reflect"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// Use the real owner/FSM path for both supported command encodings. Repeating
// the current application head at a fresh Raft index and recording an abort
// must preserve all native contents, while both exact raw command hashes remain
// part of the persisted recovery proof.
func TestVerifyHashiCorpDurableStateWireHeadRetryAndAbort(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		name := "canonical"
		if legacy {
			name = "legacy"
		}
		t.Run(name, func(t *testing.T) {
			f, a, source := newNativeVerificationFixture(t, 1)
			sourceBefore := bytes.Clone(source)
			image, err := DecodeAuthoritySnapshotImage(source)
			if err != nil {
				t.Fatal(err)
			}
			r, err := a.hashicorpRuntime()
			if err != nil {
				t.Fatal(err)
			}
			beforeNative := make(map[string][]byte)
			for domain, native := range f.domains[0] {
				payload, err := native.participant().Capture(f.ctx, SnapshotDomain{Version: SnapshotDomainVersion, Domain: domain, Applied: image.DomainApplied[domain]})
				if err != nil {
					t.Fatal(err)
				}
				beforeNative[domain] = payload
			}
			beforeFile, err := os.ReadFile(f.domains[0]["alpha"].file)
			if err != nil {
				t.Fatal(err)
			}
			encode := EncodeCommand
			if legacy {
				encode = encodeLegacyCommand
			}
			head := image.Journal[len(image.Journal)-1]
			head.Decision = ""
			entries := []struct {
				name  string
				entry Entry
			}{
				{name: "current-head-retry", entry: head},
				{name: "abort", entry: Entry{
					Sequence: image.Last + 1, Epoch: head.Epoch, Incarnation: head.Incarnation,
					Domain: "alpha", Payload: []byte(`{"key":"abort-must-not-apply","value":"never"}`),
					Previous: image.HeadHash, Decision: "abort",
				}},
			}
			entries[1].entry.Hash = entryHash(entries[1].entry)
			for _, test := range entries {
				t.Run(test.name, func(t *testing.T) {
					command, err := encode(test.entry)
					if err != nil {
						t.Fatal(err)
					}
					state := a.Status()
					proposal, err := r.node.ProposeInTerm(f.ctx, state.Term, command)
					if err != nil {
						t.Fatalf("actual %s proposal failed: %v", test.name, err)
					}
					wm, err := a.readRaftWatermark()
					if err != nil || wm.Index != proposal.Index || wm.Term != proposal.Term || wm.Kind != "command" || wm.Sequence != test.entry.Sequence || wm.PayloadSHA256 != nativeVerificationSHA(command) {
						t.Fatalf("actual wire command did not reach its exact durable FSM watermark: wm=%+v proposal=%+v err=%v", wm, proposal, err)
					}
					verified, err := a.VerifyHashiCorpDurableState(f.ctx, source, hashicorpObservationLimits())
					if err != nil || verified.Version != 1 || verified.SHA256 == "" || verified.StoreSHA256 == "" || verified.DurableSHA256 == "" || verified.BaseID != "" || len(verified.Snapshots) != 0 || verified.CoveredThrough != verified.Native.RaftBefore.Applied || verified.Native.Application.Last != test.entry.Sequence || verified.Native.Application.Applied != test.entry.Sequence || verified.Native.FSM.PayloadSHA256 != nativeVerificationSHA(command) || !reflect.DeepEqual(verified.Native.Application.DomainApplied, image.DomainApplied) || len(verified.Native.Domains) != 2 {
						t.Fatalf("supported %s wire command failed complete durable verification: result=%+v err=%v", test.name, verified, err)
					}
					for _, domain := range verified.Native.Domains {
						if domain.Entries != 0 || domain.SourceApplied != image.DomainApplied[domain.Domain] || domain.Applied != domain.SourceApplied {
							t.Fatalf("head retry/abort changed the native replay cut: %+v", domain)
						}
					}
				})
			}
			for domain, native := range f.domains[0] {
				payload, err := native.participant().Capture(f.ctx, SnapshotDomain{Version: SnapshotDomainVersion, Domain: domain, Applied: image.DomainApplied[domain]})
				if err != nil || !bytes.Equal(payload, beforeNative[domain]) {
					t.Fatalf("head retry/abort changed complete native %s contents: %v", domain, err)
				}
			}
			afterFile, err := os.ReadFile(f.domains[0]["alpha"].file)
			if err != nil || !bytes.Equal(beforeFile, afterFile) || !bytes.Equal(source, sourceBefore) {
				t.Fatalf("head retry/abort or verification changed native file/source bytes: %v", err)
			}
		})
	}
}

func TestDurableJournalLogRejectsExplicitWireCommit(t *testing.T) {
	a := &Authority{cfg: Config{MaxEntryBytes: 4096}}
	entry := Entry{Sequence: 1, Epoch: 1, Incarnation: "wire-generation", Domain: "alpha", Payload: []byte(`{"key":"base","value":"committed"}`), Decision: "commit"}
	entry.Hash = entryHash(entry)
	journal := []Entry{entry}
	for _, legacy := range []bool{false, true} {
		name, encode := "canonical", EncodeCommand
		if legacy {
			name, encode = "legacy", encodeLegacyCommand
		}
		t.Run(name, func(t *testing.T) {
			command, err := encode(entry)
			if err != nil {
				t.Fatal(err)
			}
			got, err := a.durableJournalLog(raft.Log{Index: 2, Term: 1, Type: raft.LogCommand, Data: command}, journal)
			if !errors.Is(err, ErrRaftFSMReplay) || !reflect.DeepEqual(got, Entry{}) {
				t.Fatalf("explicit wire commit must fail before matching committed journal: got=%+v err=%v", got, err)
			}
			wire := entry
			wire.Decision = ""
			command, err = encode(wire)
			if err != nil {
				t.Fatal(err)
			}
			got, err = a.durableJournalLog(raft.Log{Index: 2, Term: 1, Type: raft.LogCommand, Data: command}, journal)
			if err != nil || !sameStartupEntry(got, entry) {
				t.Fatalf("ordinary empty wire decision must retain commit compatibility: got=%+v err=%v", got, err)
			}
		})
	}
}

func TestVerifyDurableStableTerms(t *testing.T) {
	current := func(value uint64) raftstore.Uint64Record {
		return raftstore.Uint64Record{Key: []byte("CurrentTerm"), Value: value}
	}
	vote := func(value uint64) raftstore.Uint64Record {
		return raftstore.Uint64Record{Key: []byte("LastVoteTerm"), Value: value}
	}
	for _, test := range []struct {
		name    string
		term    uint64
		records []raftstore.Uint64Record
		valid   bool
	}{
		{name: "current-only", term: 7, records: []raftstore.Uint64Record{current(7)}, valid: true},
		{name: "same-term-vote", term: 7, records: []raftstore.Uint64Record{current(7), vote(7)}, valid: true},
		{name: "older-vote", term: 7, records: []raftstore.Uint64Record{current(7), vote(6)}, valid: true},
		{name: "zero-vote", term: 7, records: []raftstore.Uint64Record{current(7), vote(0)}, valid: true},
		{name: "missing-current", term: 7, records: []raftstore.Uint64Record{vote(7)}},
		{name: "empty", term: 7},
		{name: "current-behind", term: 7, records: []raftstore.Uint64Record{current(6)}},
		{name: "current-ahead", term: 7, records: []raftstore.Uint64Record{current(8)}},
		{name: "future-vote", term: 7, records: []raftstore.Uint64Record{current(7), vote(8)}},
		{name: "zero-runtime-term", records: []raftstore.Uint64Record{current(0)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := verifyDurableStableTerms(test.records, test.term)
			if test.valid && err != nil || !test.valid && !errors.Is(err, ErrRaftFSMWatermark) {
				t.Fatalf("stable terms valid=%v err=%v", test.valid, err)
			}
		})
	}
}
