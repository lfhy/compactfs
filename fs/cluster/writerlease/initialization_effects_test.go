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

func initializationLeaseSource(t *testing.T) (*Manager, authority.SnapshotDomain, Record) {
	t.Helper()
	m := &Manager{max: 64, now: func() time.Time { panic("initialization classification consulted the lease clock") }, state: state{leases: make(map[string]Record)}}
	held := Record{ID: "old-source-lease", NamespaceID: "namespace", FileID: 7, WriterID: "writer", SessionID: "session", HandleID: "handle", Start: 0, End: 4096, Fence: 1, Epoch: 2, Expires: time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)}
	base := SnapshotState{Version: 1, Leases: []Record{held}, Fence: 1, Epoch: 2, Applied: 2}
	if err := m.RestoreSnapshotState(base); err != nil {
		t.Fatal(err)
	}
	return m, leaseVerificationImage(t, base), held
}

func TestWriterleaseInitializationEffectsFencesAndOwnership(t *testing.T) {
	m, image, _ := initializationLeaseSource(t)
	replay := authority.NativeSnapshotReplay{Version: 1, SourceLast: 6, Applied: 10, Entries: []authority.Entry{
		{Sequence: 7, Domain: Domain, Decision: "commit", Payload: stageLeasePayload(t, event{Version: 1, Operation: "fence", Fence: 2, Epoch: 3, Reason: "Meta activation term=2 activation=1"})},
		// Activation is process-local: a replacement may start again at one.
		{Sequence: 10, Domain: Domain, Decision: "commit", Payload: stageLeasePayload(t, event{Version: 1, Operation: "fence", Fence: 3, Epoch: 4, Reason: "Meta activation term=3 activation=1"})},
	}}
	for _, e := range replay.Entries {
		if err := m.apply(t.Context(), e.Sequence, e.Payload); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.VerifySnapshot(t.Context(), image, replay); err != nil {
		t.Fatal(err)
	}
	before := m.SnapshotState()
	rawBefore, _ := json.Marshal(replay)
	sourceBefore := string(image.Payload)
	got, err := m.ClassifyInitialization(t.Context(), image, replay)
	want := authority.NativeInitializationEffects{Version: 1, Domain: Domain, SourceApplied: 2, Applied: 10, Entries: 2, Kind: "writerlease_fences"}
	if err != nil || got != want {
		t.Fatalf("fence effects=%+v error=%v", got, err)
	}
	if !reflect.DeepEqual(before, m.SnapshotState()) || len(before.Leases) != 0 || before.Fence != 3 || before.Epoch != 4 {
		t.Fatal("classification changed or omitted actual complete fence state")
	}
	rawAfter, _ := json.Marshal(replay)
	if string(rawAfter) != string(rawBefore) || string(image.Payload) != sourceBefore {
		t.Fatal("classification changed owned caller inputs")
	}
	zero := authority.NativeSnapshotReplay{Version: 1, SourceLast: 6, Applied: image.Applied}
	if got, err := m.ClassifyInitialization(t.Context(), image, zero); err != nil || got.Entries != 0 || got.Applied != image.Applied {
		t.Fatalf("zero domain tail=%+v %v", got, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := m.ClassifyInitialization(ctx, image, replay); !errors.Is(err, context.Canceled) || got != (authority.NativeInitializationEffects{}) {
		t.Fatalf("canceled result=%+v %v", got, err)
	}
	for _, tc := range []struct {
		name   string
		change func(*authority.NativeSnapshotReplay)
	}{
		{"abort", func(p *authority.NativeSnapshotReplay) { p.Entries[0].Decision = "abort" }},
		{"foreign-domain", func(p *authority.NativeSnapshotReplay) { p.Entries[0].Domain = "namespace" }},
		{"entry-at-source", func(p *authority.NativeSnapshotReplay) { p.Entries[0].Sequence = p.SourceLast }},
		{"missing-final", func(p *authority.NativeSnapshotReplay) { p.Entries = p.Entries[:1] }},
		{"duplicate-sequence", func(p *authority.NativeSnapshotReplay) { p.Entries[1].Sequence = p.Entries[0].Sequence }},
		{"unknown-json-field", func(p *authority.NativeSnapshotReplay) {
			raw := p.Entries[0].Payload
			p.Entries[0].Payload = append(append([]byte(nil), raw[:len(raw)-1]...), []byte(`,"unknown":true}`)...)
		}},
		{"duplicate-json-field", func(p *authority.NativeSnapshotReplay) {
			raw := p.Entries[0].Payload
			p.Entries[0].Payload = append(append([]byte(nil), raw[:len(raw)-1]...), []byte(`,"epoch":3}`)...)
		}},
		{"skipped-fence", func(p *authority.NativeSnapshotReplay) {
			var e event
			_ = json.Unmarshal(p.Entries[0].Payload, &e)
			e.Fence++
			p.Entries[0].Payload = stageLeasePayload(t, e)
		}},
		{"hidden-record", func(p *authority.NativeSnapshotReplay) {
			var e event
			_ = json.Unmarshal(p.Entries[0].Payload, &e)
			e.Record.ID = "hidden-business"
			p.Entries[0].Payload = stageLeasePayload(t, e)
		}},
		{"reason-not-activation", func(p *authority.NativeSnapshotReplay) {
			var e event
			_ = json.Unmarshal(p.Entries[0].Payload, &e)
			e.Reason = "operator action"
			p.Entries[0].Payload = stageLeasePayload(t, e)
		}},
		{"reason-leading-zero", func(p *authority.NativeSnapshotReplay) {
			var e event
			_ = json.Unmarshal(p.Entries[0].Payload, &e)
			e.Reason = "Meta activation term=02 activation=1"
			p.Entries[0].Payload = stageLeasePayload(t, e)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var candidate authority.NativeSnapshotReplay
			_ = json.Unmarshal(rawBefore, &candidate)
			tc.change(&candidate)
			got, err := m.ClassifyInitialization(t.Context(), image, candidate)
			if err == nil || got != (authority.NativeInitializationEffects{}) {
				t.Fatalf("invalid effects accepted=%+v error=%v", got, err)
			}
		})
	}
}

// A final fence removes the new lease and makes final native contents look
// like initialization, but the complete verified application history contains
// a real acquisition. Native equality alone must not qualify this effects lane.
func TestWriterleaseInitializationEffectsRejectsAcquireThenFence(t *testing.T) {
	m, image, held := initializationLeaseSource(t)
	acquired := held
	acquired.ID = "new-business-lease"
	acquired.FileID = 8
	acquired.Epoch = 3
	replay := authority.NativeSnapshotReplay{Version: 1, SourceLast: 6, Applied: 8, Entries: []authority.Entry{
		{Sequence: 7, Domain: Domain, Decision: "commit", Payload: stageLeasePayload(t, event{Version: 1, Operation: "acquire", Fence: 1, Epoch: 3, Record: acquired})},
		{Sequence: 8, Domain: Domain, Decision: "commit", Payload: stageLeasePayload(t, event{Version: 1, Operation: "fence", Fence: 2, Epoch: 4, Reason: "Meta activation term=2 activation=1"})},
	}}
	for _, e := range replay.Entries {
		if err := m.apply(t.Context(), e.Sequence, e.Payload); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.VerifySnapshot(t.Context(), image, replay); err != nil {
		t.Fatalf("legitimate full native verification: %v", err)
	}
	if len(m.SnapshotState().Leases) != 0 {
		t.Fatal("final fence did not erase the business lease")
	}
	if got, err := m.ClassifyInitialization(t.Context(), image, replay); err == nil || got != (authority.NativeInitializationEffects{}) {
		t.Fatalf("business prefix hidden by final fence=%+v %v", got, err)
	}
}
