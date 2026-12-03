package placement

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestPlacementInitializationEffectsExactIdentityOnly(t *testing.T) {
	fixture := newSnapshotInstallFixture(t)
	participant, image := placementOnlineZeroFixture(t, fixture, false)
	callback := participant.Callbacks().ClassifyInitialization
	if callback == nil {
		t.Fatal("placement participant has no effects consumer")
	}
	identity := fixture.expect.StorageIdentity
	digest := sha256.Sum256([]byte(identity))
	for _, count := range []int{0, 2} {
		replay := authority.NativeSnapshotReplay{Version: 1, SourceLast: image.Applied + 7, Applied: image.Applied}
		for i := 0; i < count; i++ {
			payload, err := json.Marshal(indexMutation{Version: 1, Init: true, Identity: identity})
			if err != nil {
				t.Fatal(err)
			}
			sequence := replay.SourceLast + uint64(i) + 1
			if err := participant.store.Apply(t.Context(), sequence, payload); err != nil {
				t.Fatal(err)
			}
			replay.Entries = append(replay.Entries, authority.Entry{Sequence: sequence, Domain: SnapshotDomain, Decision: "commit", Payload: payload})
			replay.Applied = sequence
		}
		if err := participant.Callbacks().Verify(t.Context(), image, replay); err != nil {
			t.Fatal(err)
		}
		scratch := t.TempDir()
		t.Setenv("TMPDIR", scratch)
		before, pinned := snapshotFileDigest(t, participant.store.cfg.Path), participant.store.identityPinned
		got, err := callback(t.Context(), image, replay)
		want := authority.NativeInitializationEffects{Version: 1, Domain: SnapshotDomain, SourceApplied: image.Applied, Applied: replay.Applied, Entries: uint64(count), Kind: "placement_identity", BackendIdentitySHA256: hex.EncodeToString(digest[:])}
		if err != nil || got != want {
			t.Fatalf("identity-only effects=%+v want=%+v err=%v", got, want, err)
		}
		assertPlacementOnlineReadOnly(t, participant, before, pinned, identity, scratch)
	}
}

// Direct callback negatives exercise the grammar/range consumer only; they do
// not manufacture Authority provenance or pretend that rejected payloads ran.
func TestPlacementInitializationEffectsRejectBusinessAndNoncanonical(t *testing.T) {
	fixture := newSnapshotInstallFixture(t)
	participant, image := placementOnlineZeroFixture(t, fixture, false)
	identity := fixture.expect.StorageIdentity
	canonical := func(m indexMutation) []byte {
		t.Helper()
		p, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	base := indexMutation{Version: 1, Init: true, Identity: identity}
	valid := canonical(base)
	cases := map[string][]byte{
		"record":          canonical(func() indexMutation { m := base; m.Record = &Record{}; return m }()),
		"delete":          canonical(func() indexMutation { m := base; m.Delete = true; return m }()),
		"key":             canonical(func() indexMutation { m := base; m.Key = "business"; return m }()),
		"expected":        canonical(func() indexMutation { m := base; m.Expected = "cas"; return m }()),
		"volume":          canonical(func() indexMutation { m := base; m.Volume = &DataVolume{}; return m }()),
		"volume-expected": canonical(func() indexMutation { m := base; m.VolumeExpected = "cas"; return m }()),
		"volume-epoch":    canonical(func() indexMutation { m := base; m.VolumeEpoch = 2; return m }()),
		"identity":        canonical(func() indexMutation { m := base; m.Identity += "-different"; return m }()),
		"not-init":        canonical(func() indexMutation { m := base; m.Init = false; return m }()),
		"version":         canonical(func() indexMutation { m := base; m.Version++; return m }()),
		"unknown":         append(append([]byte(nil), valid[:len(valid)-1]...), []byte(`,"business":true}`)...),
		"duplicate":       append(append([]byte(nil), valid[:len(valid)-1]...), []byte(`,"init":true}`)...),
		"whitespace":      append([]byte(" "), valid...),
		"batch":           append(append([]byte("["), valid...), ']'),
		"trailing":        append(append([]byte(nil), valid...), []byte("{}")...),
	}
	scratch := t.TempDir()
	t.Setenv("TMPDIR", scratch)
	before, pinned := snapshotFileDigest(t, participant.store.cfg.Path), participant.store.identityPinned
	for name, payload := range cases {
		t.Run(name, func(t *testing.T) {
			replay := authority.NativeSnapshotReplay{Version: 1, SourceLast: image.Applied, Applied: image.Applied + 1, Entries: []authority.Entry{{Sequence: image.Applied + 1, Domain: SnapshotDomain, Decision: "commit", Payload: payload}}}
			if got, err := participant.ClassifyInitialization(t.Context(), image, replay); err == nil || got != (authority.NativeInitializationEffects{}) {
				t.Fatalf("accepted business/malformed command: %+v %v", got, err)
			}
			assertPlacementOnlineReadOnly(t, participant, before, pinned, identity, scratch)
		})
	}
	zero := authority.NativeSnapshotReplay{Version: 1, SourceLast: image.Applied, Applied: image.Applied}
	for _, change := range []func(*authority.SnapshotDomain, *authority.NativeSnapshotReplay){
		func(i *authority.SnapshotDomain, _ *authority.NativeSnapshotReplay) { i.Version++ },
		func(i *authority.SnapshotDomain, _ *authority.NativeSnapshotReplay) { i.Domain = "auth" },
		func(i *authority.SnapshotDomain, _ *authority.NativeSnapshotReplay) { i.Payload = []byte("bad source") },
		func(_ *authority.SnapshotDomain, r *authority.NativeSnapshotReplay) { r.Version++ },
		func(_ *authority.SnapshotDomain, r *authority.NativeSnapshotReplay) { r.SourceLast = image.Applied - 1 },
		func(_ *authority.SnapshotDomain, r *authority.NativeSnapshotReplay) { r.Applied++ },
	} {
		i, r := image, zero
		change(&i, &r)
		if got, err := participant.ClassifyInitialization(t.Context(), i, r); err == nil || got != (authority.NativeInitializationEffects{}) {
			t.Fatalf("accepted wrong range/source: %+v %v", got, err)
		}
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := participant.ClassifyInitialization(canceled, image, zero); !errors.Is(err, context.Canceled) || got != (authority.NativeInitializationEffects{}) {
		t.Fatalf("cancel result=%+v err=%v", got, err)
	}
	if got, err := participant.ClassifyInitialization(nil, image, zero); err == nil || got != (authority.NativeInitializationEffects{}) {
		t.Fatalf("nil context result=%+v err=%v", got, err)
	}
	assertPlacementOnlineReadOnly(t, participant, before, pinned, identity, scratch)
	// Rebase remains supported by Verify; this effects profile is deliberately
	// stricter and cannot claim it as an unchanged storage identity.
	cross, crossImage := placementOnlineZeroFixture(t, fixture, true)
	if err := cross.Verify(context.Background(), crossImage, zero); err != nil {
		t.Fatal(err)
	}
	if got, err := cross.ClassifyInitialization(t.Context(), crossImage, zero); !errors.Is(err, ErrSnapshotIdentity) || got != (authority.NativeInitializationEffects{}) {
		t.Fatalf("cross identity result=%+v err=%v", got, err)
	}
}
