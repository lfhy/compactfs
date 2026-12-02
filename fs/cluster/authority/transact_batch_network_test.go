package authority

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"hash/fnv"
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/utils/raft"
)

// Only this test's live bbolt v1.5.0 file is observed. Both meta headers and
// their FNV checksums are checked before selecting the highest transaction.
// The fixture is a stable activated leader with no concurrent proposals or
// elections; this measures its local batch WAL transaction, not remote Syncs
// or the number of transactions in an arbitrary production interval.
func mixedBatchRaftTxID(t *testing.T, directory string) uint64 {
	t.Helper()
	f, err := os.Open(filepath.Join(directory, "raft", "weighted-raft.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	first := make([]byte, 80)
	if _, err := f.ReadAt(first, 0); err != nil {
		t.Fatal(err)
	}
	pageSize := binary.NativeEndian.Uint32(first[24:28])
	if pageSize < 1024 || pageSize > 1<<20 || pageSize&(pageSize-1) != 0 {
		t.Fatalf("invalid observed page size %d", pageSize)
	}
	var best uint64
	for i := uint64(0); i < 2; i++ {
		p := make([]byte, 80)
		if _, err := f.ReadAt(p, int64(i)*int64(pageSize)); err != nil {
			t.Fatal(err)
		}
		sum := fnv.New64a()
		_, _ = sum.Write(p[16:72])
		txid := binary.NativeEndian.Uint64(p[64:72])
		pgid := binary.NativeEndian.Uint64(p[56:64])
		root := binary.NativeEndian.Uint64(p[32:40])
		freelist := binary.NativeEndian.Uint64(p[48:56])
		if binary.NativeEndian.Uint64(p[:8]) != i || binary.NativeEndian.Uint16(p[8:10]) != 4 || binary.NativeEndian.Uint32(p[16:20]) != 0xED0CDAED || binary.NativeEndian.Uint32(p[20:24]) != 2 || binary.NativeEndian.Uint32(p[24:28]) != pageSize || sum.Sum64() != binary.NativeEndian.Uint64(p[72:80]) || txid%2 != i || pgid < 4 || root >= pgid || (freelist >= pgid && freelist != ^uint64(0)) {
			t.Fatalf("invalid observed meta page %d", i)
		}
		if txid > best {
			best = txid
		}
	}
	return best
}

func TestTransactBatchThreeAuthenticatedVotersMixedNativeDurability(t *testing.T) {
	natives := map[string]*mixedBatchNative{}
	f := newWALBatchNetworkFixtureWithDomains(t, false, func(a *Authority) {
		n := openMixedBatchNative(t, filepath.Join(t.TempDir(), a.cfg.NodeID+".db"))
		natives[a.cfg.NodeID] = n
		registerMixedBatchNative(t, a, n)
		// Join the Authority before this native participant is closed.
		t.Cleanup(func() { _ = a.Close() })
	})
	leader := f.nodes["a"].a
	before := leader.RaftStatus()
	raftTxBefore := mixedBatchRaftTxID(t, leader.cfg.Directory)
	authorityBefore := map[string]uint64{}
	for id, node := range f.nodes {
		authorityBefore[id] = authorityWriteTxID(t, node.a)
	}
	var planned []DomainPayload
	results, err := leader.TransactBatch(f.ctx, func(_ context.Context, seq uint64) ([]DomainPayload, error) {
		planned = mixedBatchCommands(t, seq, "native", walBatchNetworkDomain, "native")
		payload, err := json.Marshal(walBatchNetworkEvent{Sequence: seq + 1, Key: "mixed-wal"})
		if err != nil {
			return nil, err
		}
		planned[1].Payload = payload
		return planned, nil
	})
	if err != nil || len(results) != 3 {
		t.Fatalf("mixed group failed: results=%v err=%v", results, err)
	}
	after := leader.RaftStatus()
	if before.Term != after.Term || before.Role != "leader" || after.Role != "leader" || after.Last != before.Last+3 || after.Applied != after.Last || after.Commit != after.Last {
		t.Fatalf("leader changed during measured group: before=%+v after=%+v", before, after)
	}
	// Priority-zero voters require the local durable append before fanout.
	if got := mixedBatchRaftTxID(t, leader.cfg.Directory) - raftTxBefore; got != 2 {
		t.Fatalf("leader batch used %d local Raft transactions, want 2", got)
	}
	for id, node := range f.nodes {
		postCommitWait(t, f.ctx, func() bool { return node.a.journalStatus().Applied == 3 }, id+" mixed Apply")
		s := node.a.journalStatus()
		n := natives[id]
		native, err := n.state()
		if err != nil || s.Last != 3 || s.Committed != 3 || s.Pending || s.DomainApplied["native"] != 3 || s.DomainApplied[walBatchNetworkDomain] != 2 || native.Sequence != 3 || n.calls.Load() != 2 || n.syncs.Load() != 2 || node.d.state().Sequence != 2 || node.d.state().Keys["mixed-wal"] != 2 {
			t.Fatalf("%s missing native/WAL durability: journal=%+v native=%+v err=%v calls=%d syncs=%d wal=%+v", id, s, native, err, n.calls.Load(), n.syncs.Load(), node.d.state())
		}
		if delta := authorityWriteTxID(t, node.a) - authorityBefore[id]; delta != 5 {
			t.Fatalf("%s skipped per-native Authority transactions: got %d want 5", id, delta)
		}
		previous := ""
		for i, command := range planned {
			entry, err := node.a.getEntry(uint64(i + 1))
			if err != nil {
				t.Fatal(err)
			}
			if entry.Sequence != uint64(i+1) || entry.Domain != command.Domain || !bytes.Equal(entry.Payload, command.Payload) || entry.Previous != previous || entry.Hash != entryHash(entry) || entry.Decision != "commit" {
				t.Fatalf("%s changed original entry: %+v", id, entry)
			}
			previous = entry.Hash
		}
		t.Logf("%s: native Apply/Sync=2/2, Authority Tx+5, original mixed entries=3", id)
	}
	if f.acks.Load() == 0 {
		t.Fatal("no authenticated whole-tail remote durable ACK")
	}
	t.Log("stable leader with priority-zero voters: Raft Tx+2; no auto-collection, native transaction coalescing, or throughput claim")
}

func TestTransactBatchMalformedSuffixKeepsMixedAppliedPrefix(t *testing.T) {
	a := openApplyTestAuthority(t, filepath.Join(t.TempDir(), "authority"))
	n := openMixedBatchNative(t, filepath.Join(t.TempDir(), "native.db"))
	t.Cleanup(func() { _ = a.Close() })
	registerMixedBatchNative(t, a, n)
	d := &walOnlyTestDomain{}
	if err := a.RegisterWALOnlyBatch("wal-memory", d.apply, d.stage, walBatchStage(d)); err != nil {
		t.Fatal(err)
	}
	planned := mixedBatchCommands(t, 1, "native", "wal-memory")
	commands := make([]raft.Entry, 0, 3)
	previous := ""
	for i, command := range planned {
		entry := Entry{Sequence: uint64(i + 1), Epoch: a.cfg.Epoch, Incarnation: a.cfg.Incarnation, Domain: command.Domain, Payload: command.Payload, Previous: previous}
		entry.Hash = entryHash(entry)
		data, err := encodeLegacyCommand(entry)
		if err != nil {
			t.Fatal(err)
		}
		commands = append(commands, raft.Entry{Index: uint64(i + 1), Term: 1, Kind: "command", Data: data})
		previous = entry.Hash
	}
	commands = append(commands, raft.Entry{Index: 3, Term: 1, Kind: "command", Data: []byte(`{"malformed":`)})
	applied, err := a.applyWeightedBatch(t.Context(), commands)
	s := a.journalStatus()
	if err == nil || applied != 2 || s.Last != 2 || s.Committed != 2 || s.Applied != 2 || s.Pending || s.DomainApplied["native"] != 1 || s.DomainApplied["wal-memory"] != 2 || n.calls.Load() != 1 || n.syncs.Load() != 1 || d.state().Sequence != 2 {
		t.Fatalf("bad suffix suppressed/advanced valid prefix: applied=%d err=%v journal=%+v", applied, err, s)
	}
}
