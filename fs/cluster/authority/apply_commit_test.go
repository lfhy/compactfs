package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	bolt "go.etcd.io/bbolt"
)

func openApplyTestAuthority(t *testing.T, directory string) *Authority {
	t.Helper()
	a, err := Open(Config{
		Directory: directory, ClusterID: "apply-commit-test", NodeID: "node-a", PeerNodeID: "node-b",
		Incarnation: "generation-1", Epoch: 1, Role: Leader, Weighted: true,
		Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	return a
}

func applyTestCommand(t *testing.T, sequence uint64, payload []byte) ([]byte, Entry) {
	t.Helper()
	e := Entry{
		Sequence: sequence, Epoch: 1, Incarnation: "generation-1",
		Domain: "namespace", Payload: append([]byte(nil), payload...),
	}
	e.Hash = entryHash(e)
	data, err := encodeLegacyCommand(e)
	if err != nil {
		t.Fatal(err)
	}
	return data, e
}

func authorityWriteTxID(t *testing.T, a *Authority) uint64 {
	t.Helper()
	var id uint64
	if err := a.db.View(func(tx *bolt.Tx) error {
		id = uint64(tx.ID())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestApplyCommittedRaftCommandUsesTwoAuthorityTransactions(t *testing.T) {
	a := openApplyTestAuthority(t, t.TempDir())
	if err := a.Register("namespace", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	data, entry := applyTestCommand(t, 1, []byte(`{"key":"root"}`))
	before := authorityWriteTxID(t, a)
	if err := a.applyWeighted(context.Background(), 1, 1, data); err != nil {
		t.Fatal(err)
	}
	after := authorityWriteTxID(t, a)
	if got := after - before; got != 2 {
		t.Fatalf("fresh weighted command used %d bbolt write transactions, want 2", got)
	}
	status := a.Status()
	if status.Last != entry.Sequence || status.Committed != entry.Sequence || status.Applied != entry.Sequence || status.Pending {
		t.Fatalf("fresh command left incomplete status: %+v", status)
	}
}

func TestStoreCommittedRangeRejectsNonFreshStatusBeforeJournal(t *testing.T) {
	a := openApplyTestAuthority(t, t.TempDir())
	_, entry := applyTestCommand(t, 1, []byte(`{"key":"root"}`))
	status := a.Status()
	status.Last, status.Committed, status.Applied, status.Pending = 3, 3, 1, true
	before := authorityWriteTxID(t, a)
	if _, err := a.storeCommittedRangeWithStatus([]Entry{entry}, status); !errors.Is(err, ErrSequence) {
		t.Fatalf("non-fresh range status=%v", err)
	}
	if after := authorityWriteTxID(t, a); after != before {
		t.Fatalf("rejected range changed journal transactions: %d -> %d", before, after)
	}
	if got := a.Status(); got.Last != 0 || got.Committed != 0 || got.Applied != 0 || got.Pending {
		t.Fatalf("rejected range changed Authority state: %+v", got)
	}
}

func TestApplyRaftFSMCommandUsesTwoAuthorityTransactions(t *testing.T) {
	a := openApplyTestAuthority(t, t.TempDir())
	if err := a.Register("namespace", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	_, entry := applyTestCommand(t, 1, []byte(`{"key":"root"}`))
	watermark := raftFSMWatermark{
		Format: raftFSMWatermarkFormat, Version: raftFSMWatermarkVersion,
		Index: 11, Term: 3, Kind: "command", Sequence: entry.Sequence, HeadHash: entry.Hash,
	}
	before := authorityWriteTxID(t, a)
	if err := a.applyRaftEntryTx(context.Background(), entry, "commit", func(tx *bolt.Tx) error {
		return putRaftWatermark(tx, watermark)
	}); err != nil {
		t.Fatal(err)
	}
	after := authorityWriteTxID(t, a)
	if got := after - before; got != 2 {
		t.Fatalf("fresh HashiCorp FSM command used %d bbolt write transactions, want 2", got)
	}
	status := a.Status()
	if status.Last != entry.Sequence || status.Committed != entry.Sequence || status.Applied != entry.Sequence || status.Pending {
		t.Fatalf("FSM command left incomplete status: %+v", status)
	}
}

func TestApplyCommittedRaftCommandRetriesAfterNativeFailure(t *testing.T) {
	directory := t.TempDir()
	a := openApplyTestAuthority(t, directory)
	var fail = true
	if err := a.Register("namespace", func(context.Context, uint64, []byte) error {
		if fail {
			fail = false
			return errors.New("injected native apply failure")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	data, entry := applyTestCommand(t, 1, []byte(`{"key":"retry"}`))
	if err := a.applyWeighted(context.Background(), 1, 1, data); err == nil {
		t.Fatal("native failure was not returned")
	}
	status := a.Status()
	if status.Last != entry.Sequence || status.Committed != entry.Sequence || status.Applied != 0 || !status.Pending {
		t.Fatalf("native failure did not preserve a pending committed prefix: %+v", status)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(Config{
		Directory: directory, ClusterID: "apply-commit-test", NodeID: "node-a", PeerNodeID: "node-b",
		Incarnation: "generation-1", Epoch: 1, Role: Leader, Weighted: true,
		Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var retries int
	if err := reopened.Register("namespace", func(context.Context, uint64, []byte) error {
		retries++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := reopened.applyWeighted(context.Background(), 1, 1, data); err != nil {
		t.Fatal(err)
	}
	status = reopened.Status()
	if retries != 1 || status.Last != entry.Sequence || status.Committed != entry.Sequence || status.Applied != entry.Sequence || status.Pending {
		t.Fatalf("durable committed replay did not recover: retries=%d status=%+v", retries, status)
	}
}

func TestApplyWeightedRejectsTamperedPayloadBeforeValidatedStore(t *testing.T) {
	a := openApplyTestAuthority(t, t.TempDir())
	_, entry := applyTestCommand(t, 1, []byte(`{"key":"before"}`))
	entry.Payload = []byte(`{"key":"tampered"}`)
	tampered, err := encodeLegacyCommand(entry)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.applyWeighted(context.Background(), 1, 1, tampered); !errors.Is(err, ErrDiverged) {
		t.Fatalf("tampered apply error = %v, want %v", err, ErrDiverged)
	}
	if status := a.Status(); status.Last != 0 || status.Committed != 0 || status.Applied != 0 {
		t.Fatalf("tampered command changed authority state: %+v", status)
	}
}

func TestValidatedCommittedStorePreservesCommitAndAbortWireBytes(t *testing.T) {
	for _, decision := range []string{"commit", "abort"} {
		t.Run(decision, func(t *testing.T) {
			a := openApplyTestAuthority(t, t.TempDir())
			entry := Entry{
				Sequence: 1, Epoch: 1, Incarnation: "generation-1", Domain: "namespace",
				Payload: []byte(`{"key":"wire"}`), Decision: decision,
			}
			entry.Hash = entryHash(entry)
			if _, err := a.storeCommittedEntryWithStatusValidated(entry, a.journalStatus()); err != nil {
				t.Fatal(err)
			}
			var got []byte
			if err := a.db.View(func(tx *bolt.Tx) error {
				raw := tx.Bucket(entriesBucket).Get(seqKey(entry.Sequence))
				got = append([]byte(nil), raw...)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			want, err := json.Marshal(entry)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("persisted %s entry bytes changed:\n got %s\nwant %s", decision, got, want)
			}
		})
	}
}

func TestUnvalidatedCommittedStoreRejectsTamperedHash(t *testing.T) {
	a := openApplyTestAuthority(t, t.TempDir())
	entry := Entry{
		Sequence: 1, Epoch: 1, Incarnation: "generation-1", Domain: "namespace",
		Payload: []byte(`{"key":"wire"}`), Decision: "commit", Hash: "00000000000000000000000000000000",
	}
	if _, err := a.storeCommittedEntryWithStatus(entry, a.journalStatus()); !errors.Is(err, ErrSequence) {
		t.Fatalf("tampered direct committed store error = %v, want %v", err, ErrSequence)
	}
}
