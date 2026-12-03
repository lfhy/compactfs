package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

func leaseVerificationImage(t *testing.T, state SnapshotState) authority.SnapshotDomain {
	t.Helper()
	payload, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	return authority.SnapshotDomain{Version: authority.SnapshotDomainVersion, Domain: Domain, Applied: state.Applied, Payload: payload}
}

// These callback-level tests supply a DTO, not an Authority verification proof.
// The actual online Authority consumer separately validates its owned journal.
func TestWriterleaseSnapshotVerifyCompleteState(t *testing.T) {
	m := &Manager{max: 64, now: func() time.Time { panic("verification consulted lease clock") }, state: state{leases: make(map[string]Record)}}
	base := SnapshotState{Version: 1, Leases: []Record{}, Fence: 1, Epoch: 1, Applied: 1}
	if err := m.RestoreSnapshotState(base); err != nil {
		t.Fatal(err)
	}
	// This already-expired absolute deadline must remain present in both the
	// original image and replay result; verification is not lease collection.
	record := Record{ID: "verified-lease", NamespaceID: "namespace", FileID: 7, WriterID: "writer", SessionID: "session", HandleID: "handle", Start: 0, End: 4096, Fence: 1, Epoch: 2, Expires: time.Date(2020, 1, 2, 3, 4, 5, 678, time.UTC)}
	acquire := stageLeasePayload(t, event{Version: 1, Operation: "acquire", Fence: 1, Epoch: 2, Record: record})
	renewed := record
	renewed.Epoch++
	renewed.Expires = renewed.Expires.Add(time.Second)
	renew := stageLeasePayload(t, event{Version: 1, Operation: "renew", Fence: 1, Epoch: 3, Record: renewed})
	replay := authority.NativeSnapshotReplay{Version: 1, SourceLast: 2, Applied: 5, Entries: []authority.Entry{
		{Sequence: 3, Domain: Domain, Decision: "commit", Payload: acquire},
		{Sequence: 5, Domain: Domain, Decision: "commit", Payload: renew},
	}}
	for _, entry := range replay.Entries {
		if err := m.apply(t.Context(), entry.Sequence, entry.Payload); err != nil {
			t.Fatal(err)
		}
	}
	image := leaseVerificationImage(t, base)
	before := m.SnapshotState()
	imageBefore := append([]byte(nil), image.Payload...)
	proofBefore, err := json.Marshal(replay)
	if err != nil {
		t.Fatal(err)
	}
	unchanged := func(t *testing.T) {
		t.Helper()
		if !reflect.DeepEqual(before, m.SnapshotState()) {
			t.Fatal("verification changed complete active lease state")
		}
		proofAfter, err := json.Marshal(replay)
		if err != nil || string(proofAfter) != string(proofBefore) || !reflect.DeepEqual(image.Payload, imageBefore) {
			t.Fatal("verification mutated caller-owned source or replay", err)
		}
	}
	if err := m.VerifySnapshot(t.Context(), image, replay); err != nil {
		t.Fatal(err)
	}
	unchanged(t)
	if len(before.Leases) != 1 || before.Leases[0] != renewed || before.Fence != 1 || before.Epoch != 3 || before.Applied != 5 {
		t.Fatal("fixture omitted absolute deadline or complete global lease marks")
	}
	for _, tc := range []struct {
		name   string
		change func(*authority.NativeSnapshotReplay)
	}{
		{"replay-version", func(p *authority.NativeSnapshotReplay) { p.Version++ }},
		{"source-before-domain", func(p *authority.NativeSnapshotReplay) { p.SourceLast = 0 }},
		{"entry-at-source", func(p *authority.NativeSnapshotReplay) { p.Entries[0].Sequence = p.SourceLast }},
		{"missing-tail", func(p *authority.NativeSnapshotReplay) { p.Entries = nil }},
		{"missing-last", func(p *authority.NativeSnapshotReplay) { p.Entries = p.Entries[:1] }},
		{"reversed-tail", func(p *authority.NativeSnapshotReplay) { p.Entries[0], p.Entries[1] = p.Entries[1], p.Entries[0] }},
		{"duplicate-sequence", func(p *authority.NativeSnapshotReplay) { p.Entries[1].Sequence = p.Entries[0].Sequence }},
		{"foreign-domain", func(p *authority.NativeSnapshotReplay) { p.Entries[0].Domain = "auth" }},
		{"abort", func(p *authority.NativeSnapshotReplay) { p.Entries[0].Decision = "abort" }},
		{"future-entry", func(p *authority.NativeSnapshotReplay) { p.Entries[1].Sequence++ }},
		{"malformed-payload", func(p *authority.NativeSnapshotReplay) { p.Entries[1].Payload = []byte("broken JSON") }},
		{"event-version", func(p *authority.NativeSnapshotReplay) {
			p.Entries[1].Payload = stageLeasePayload(t, event{Version: 99, Operation: "renew", Fence: 1, Epoch: 3, Record: renewed})
		}},
		{"same-cut-different-deadline", func(p *authority.NativeSnapshotReplay) {
			changed := renewed
			changed.Expires = changed.Expires.Add(time.Nanosecond)
			p.Entries[1].Payload = stageLeasePayload(t, event{Version: 1, Operation: "renew", Fence: 1, Epoch: 3, Record: changed})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			candidate := replay
			candidate.Entries = append([]authority.Entry(nil), replay.Entries...)
			tc.change(&candidate)
			if err := m.VerifySnapshot(t.Context(), image, candidate); err == nil {
				t.Fatal("accepted invalid or content-divergent replay")
			}
			unchanged(t)
		})
	}
	// Global source cut can be ahead of this domain when no domain entry has
	// changed. Equality still covers all records, fence and event epoch.
	equalImage := leaseVerificationImage(t, before)
	zero := authority.NativeSnapshotReplay{Version: 1, SourceLast: 7, Applied: before.Applied}
	if err := m.VerifySnapshot(t.Context(), equalImage, zero); err != nil {
		t.Fatal("zero-tail full equality rejected", err)
	}
	for _, tc := range []struct {
		name   string
		change func(*SnapshotState)
	}{
		{"deadline", func(p *SnapshotState) { p.Leases[0].Expires = p.Leases[0].Expires.Add(time.Nanosecond) }},
		{"owner", func(p *SnapshotState) { p.Leases[0].HandleID = "other-handle" }},
		{"fence", func(p *SnapshotState) { p.Fence++; p.Leases[0].Fence++ }},
		{"epoch", func(p *SnapshotState) { p.Epoch++ }},
	} {
		t.Run("zero-tail-"+tc.name, func(t *testing.T) {
			candidate := before
			candidate.Leases = append([]Record(nil), before.Leases...)
			tc.change(&candidate)
			if err := m.VerifySnapshot(t.Context(), leaseVerificationImage(t, candidate), zero); err == nil || !errors.Is(err, ErrInvalid) {
				t.Fatalf("accepted complete-content divergence at unchanged applied sequence: %v", err)
			}
			unchanged(t)
		})
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := m.VerifySnapshot(canceled, image, replay); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled verification=%v", err)
	}
	unchanged(t)
	if err := m.RestoreSnapshot(t.Context(), image); !errors.Is(err, ErrInvalid) {
		t.Fatalf("online Verify loosened plain-context fresh Restore: %v", err)
	}
}
