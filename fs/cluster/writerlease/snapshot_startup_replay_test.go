package writerlease

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

// Consumer-only tests deliberately call the private verifier with a DTO. The
// real HashiCorp cold-open regression covers the unforgeable owner context.
func TestWriterleaseSnapshotStartupReplayReconstructsCompleteState(t *testing.T) {
	_, m := openInactiveLeaseManager(t, t.TempDir())
	base := SnapshotState{Version: 1, Leases: []Record{}, Fence: 1, Epoch: 1, Applied: 1}
	if err := m.RestoreSnapshotState(base); err != nil {
		t.Fatal(err)
	}
	record := Record{ID: "cold-lease", NamespaceID: "namespace", FileID: 7, WriterID: "writer", SessionID: "session", HandleID: "handle", Start: 0, End: 4096, Fence: 1, Epoch: 2, Expires: time.Date(2026, 12, 3, 1, 0, 0, 0, time.UTC)}
	payload := stageLeasePayload(t, event{Version: 1, Operation: "acquire", Fence: 1, Epoch: 2, Record: record})
	if err := m.apply(t.Context(), 3, payload); err != nil {
		t.Fatal(err)
	}
	proof := authority.SnapshotStartupReplayProof{Version: 1, Applied: 3, Entries: []authority.Entry{{Sequence: 3, Domain: Domain, Decision: "commit", Payload: payload}}}
	before := m.SnapshotState()
	if err := m.verifyStartupSnapshotReplay(t.Context(), base, proof); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, m.SnapshotState()) {
		t.Fatal("verification modified live lease state")
	}
	if err := m.RestoreSnapshotState(base); !errors.Is(err, ErrInvalid) {
		t.Fatalf("plain repeated restore=%v", err)
	}
	for _, tc := range []struct {
		name   string
		change func(*authority.SnapshotStartupReplayProof)
	}{
		{"missing-tail", func(p *authority.SnapshotStartupReplayProof) { p.Entries = nil }},
		{"future-cut", func(p *authority.SnapshotStartupReplayProof) { p.Applied++ }},
		{"unknown-version", func(p *authority.SnapshotStartupReplayProof) { p.Version++ }},
		{"foreign-domain", func(p *authority.SnapshotStartupReplayProof) { p.Entries[0].Domain = "foreign" }},
		{"abort", func(p *authority.SnapshotStartupReplayProof) { p.Entries[0].Decision = "abort" }},
		{"content-with-same-marker", func(p *authority.SnapshotStartupReplayProof) {
			changed := record
			changed.HandleID = "other"
			p.Entries[0].Payload = stageLeasePayload(t, event{Version: 1, Operation: "acquire", Fence: 1, Epoch: 2, Record: changed})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := proof
			p.Entries = append([]authority.Entry(nil), proof.Entries...)
			tc.change(&p)
			if err := m.verifyStartupSnapshotReplay(t.Context(), base, p); err == nil {
				t.Fatal("accepted invalid replay")
			}
			if !reflect.DeepEqual(before, m.SnapshotState()) {
				t.Fatal("failed replay modified manager")
			}
		})
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := m.verifyStartupSnapshotReplay(canceled, base, proof); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel=%v", err)
	}
	// No lease-domain event after the snapshot still needs complete equality:
	// reconciliation has made the manager nonfresh before snapshot Restore.
	equal := authority.SnapshotStartupReplayProof{Version: 1, Applied: 3}
	if err := m.verifyStartupSnapshotReplay(t.Context(), before, equal); err != nil {
		t.Fatal(err)
	}
}
