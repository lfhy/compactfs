package auth

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

// These are direct participant inputs, not an Authority provenance capability.
// Actual same-window/global-tail consumption is exercised by product RPCs.
func TestAuthInitializationEffectsRequireUnchangedDomain(t *testing.T) {
	cfg := adminConfig(t)
	s, _ := testServer(t, cfg)
	seed, err := s.ReplicationSeed(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(t.Context(), 1, seed); err != nil {
		t.Fatal(err)
	}
	callbacks := s.SnapshotParticipant()
	image := authority.SnapshotDomain{Version: authority.SnapshotDomainVersion, Domain: "auth", Applied: 1}
	image.Payload, err = callbacks.Capture(t.Context(), image)
	if err != nil {
		t.Fatal(err)
	}
	if callbacks.ClassifyInitialization == nil {
		t.Fatal("native Auth participant has no effects consumer")
	}
	s.gate = func(context.Context) error { panic("effects entered Gate") }
	before, err := os.ReadFile(cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	pointer := s.snapshot.Load()
	// Domain markers need not equal the global source frontier.
	replay := authority.NativeSnapshotReplay{Version: 1, SourceLast: 12, Applied: 1}
	if err := callbacks.Verify(t.Context(), image, replay); err != nil {
		t.Fatal(err)
	}
	got, err := callbacks.ClassifyInitialization(t.Context(), image, replay)
	if err != nil || got != (authority.NativeInitializationEffects{Version: 1, Domain: "auth", SourceApplied: 1, Applied: 1, Kind: "auth_unchanged"}) {
		t.Fatalf("unchanged effects=%+v err=%v", got, err)
	}
	mutation, err := encodeRecord(struct{ Version uint16 }{storeVersion})
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*authority.SnapshotDomain, *authority.NativeSnapshotReplay){
		func(i *authority.SnapshotDomain, _ *authority.NativeSnapshotReplay) { i.Version++ },
		func(i *authority.SnapshotDomain, _ *authority.NativeSnapshotReplay) { i.Domain = "placement" },
		func(i *authority.SnapshotDomain, _ *authority.NativeSnapshotReplay) { i.Payload = nil },
		func(_ *authority.SnapshotDomain, r *authority.NativeSnapshotReplay) { r.Version++ },
		func(_ *authority.SnapshotDomain, r *authority.NativeSnapshotReplay) { r.SourceLast = 0 },
		func(_ *authority.SnapshotDomain, r *authority.NativeSnapshotReplay) { r.Applied++ },
		func(_ *authority.SnapshotDomain, r *authority.NativeSnapshotReplay) {
			r.Entries = []authority.Entry{{Sequence: 13, Domain: "auth", Decision: "commit", Payload: seed}}
			r.Applied = 13
		},
		func(_ *authority.SnapshotDomain, r *authority.NativeSnapshotReplay) {
			r.Entries = []authority.Entry{{Sequence: 13, Domain: "auth", Decision: "commit", Payload: mutation}}
			r.Applied = 13
		},
		func(_ *authority.SnapshotDomain, r *authority.NativeSnapshotReplay) {
			r.Entries = []authority.Entry{{Sequence: 13, Domain: "auth", Decision: "abort"}}
		},
	} {
		badImage, badReplay := image, replay
		change(&badImage, &badReplay)
		if out, err := callbacks.ClassifyInitialization(t.Context(), badImage, badReplay); err == nil || out != (authority.NativeInitializationEffects{}) {
			t.Fatalf("accepted changed effects %+v: %+v %v", badReplay, out, err)
		}
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if out, err := callbacks.ClassifyInitialization(canceled, image, replay); !errors.Is(err, context.Canceled) || out != (authority.NativeInitializationEffects{}) {
		t.Fatalf("cancel result=%+v err=%v", out, err)
	}
	if out, err := callbacks.ClassifyInitialization(nil, image, replay); err == nil || out != (authority.NativeInitializationEffects{}) {
		t.Fatalf("nil context result=%+v err=%v", out, err)
	}
	after, err := os.ReadFile(cfg.StatePath)
	if err != nil || !bytes.Equal(before, after) || s.snapshot.Load() != pointer {
		t.Fatalf("classification wrote active Auth state: %v", err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if out, err := callbacks.ClassifyInitialization(t.Context(), image, replay); err == nil || out != (authority.NativeInitializationEffects{}) {
		t.Fatalf("closed native result=%+v err=%v", out, err)
	}
}
