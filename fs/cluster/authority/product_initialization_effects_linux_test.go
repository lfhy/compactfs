//go:build linux

package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// These are actual three-voter mTLS Authority/runtime window tests. The native
// map and classifiers are explicit mechanism fixtures, not the production
// Meta/Auth effect grammars or product owner. Actual product Run tests qualify
// those registered consumers independently.
func productEffectsFixture(t *testing.T, service string) (*nativeVerificationFixture, *Authority, ProductInitializationCaptureRequest, ProductInitializationOwner) {
	t.Helper()
	names, err := initializationEffectDomains(service)
	if err != nil {
		t.Fatal(err)
	}
	f, a, request, owner := productCaptureFixtureWithDomains(t, service, names)
	a.mu.Lock()
	for _, name := range names {
		participant := a.snapshots[name]
		participant.ClassifyInitialization = func(_ context.Context, image SnapshotDomain, replay NativeSnapshotReplay) (NativeInitializationEffects, error) {
			kind := map[string]string{"auth": "auth_unchanged", "namespace": "namespace_markers", "placement": "placement_identity", "writer-lease": "writerlease_fences"}[image.Domain]
			out := NativeInitializationEffects{Version: 1, Domain: image.Domain, SourceApplied: image.Applied, Applied: replay.Applied, Entries: uint64(len(replay.Entries)), Kind: kind}
			if image.Domain == "namespace" || image.Domain == "placement" {
				out.BackendIdentitySHA256 = nativeVerificationSHA([]byte("explicit-fixture-backend"))
			}
			return out, nil
		}
		a.snapshots[name] = participant
	}
	a.mu.Unlock()
	return f, a, request, owner
}

func requireZeroProductEffects(t *testing.T, got ProductInitializationEffectsCapture, err error) {
	t.Helper()
	if err == nil || !reflect.DeepEqual(got, ProductInitializationEffectsCapture{}) {
		t.Fatalf("effects result not fail-closed: err=%v result=%+v", err, got)
	}
}

func TestProductInitializationEffectsCaptureRealWindow(t *testing.T) {
	for _, service := range []string{"meta", "auth"} {
		t.Run(service, func(t *testing.T) {
			f, a, request, owner := productEffectsFixture(t, service)
			source := bytes.Clone(request.SourceImage)
			names, _ := initializationEffectDomains(service)
			if service == "meta" {
				for _, name := range names {
					if _, err := a.Commit(f.ctx, name, []byte(`{"key":"fixture-marker","value":"initialized"}`)); err != nil {
						t.Fatal(err)
					}
				}
			}
			var order []string
			a.mu.Lock()
			for _, name := range names {
				participant := a.snapshots[name]
				original := participant.ClassifyInitialization
				participant.ClassifyInitialization = func(ctx context.Context, image SnapshotDomain, replay NativeSnapshotReplay) (NativeInitializationEffects, error) {
					order = append(order, image.Domain)
					if a.raftApplyMu.TryLock() {
						a.raftApplyMu.Unlock()
						t.Error("classifier escaped the original Apply window")
					}
					effect, err := original(ctx, image, replay)
					// A classifier owns both bytes and all entry payloads. These
					// changes must not affect the global digest, second owner or
					// the next capture's source/native verification.
					image.Payload[0] ^= 1
					for i := range replay.Entries {
						replay.Entries[i].Payload[0] ^= 1
					}
					return effect, err
				}
				a.snapshots[name] = participant
			}
			a.mu.Unlock()
			observe := func(_ context.Context, w ProductInitializationWindow) (ProductInitializationOwner, error) {
				order = append(order, "owner")
				w.Live.DomainApplied[names[0]] = 999
				return owner, nil
			}
			got, err := a.CaptureHashiCorpProductInitializationEffects(f.ctx, request, observe)
			if err != nil {
				t.Fatal(err)
			}
			wantOrder := append(append([]string{"owner"}, names...), "owner")
			if !reflect.DeepEqual(order, wantOrder) || got.Version != 1 || got.Capture.Owner != owner || got.Capture.Live.DomainApplied[names[0]] == 999 || !bytes.Equal(source, request.SourceImage) {
				t.Fatalf("effects escaped original owned window: order=%v got=%+v", order, got)
			}
			wantEntries := uint64(0)
			if service == "meta" {
				wantEntries = 3
			}
			if got.TailEntries != wantEntries || len(got.Domains) != len(names) || got.Capture.Durable.Native.Application.Last-got.Capture.Durable.Native.SourceLast != wantEntries {
				t.Fatalf("effects omitted application tail: %+v", got)
			}
			raw, err := json.Marshal(got)
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := DecodeProductInitializationEffectsCapture(raw)
			if err != nil || !reflect.DeepEqual(decoded, got) {
				t.Fatalf("strict effects round trip: %v", err)
			}
			again, err := a.CaptureHashiCorpProductInitializationEffects(f.ctx, request, observe)
			if err != nil || again.TailSHA256 != got.TailSHA256 || !reflect.DeepEqual(again.Domains, got.Domains) {
				t.Fatalf("classifier mutation contaminated subsequent capture: %v", err)
			}
			// Returned maps/slices belong to the caller. Original v1 does not
			// need the new callback and keeps its original result shape.
			got.Capture.Live.DomainApplied[names[0]] = 123
			got.Domains[0].Kind = "caller-change"
			a.mu.Lock()
			for _, name := range names {
				participant := a.snapshots[name]
				participant.ClassifyInitialization = nil
				a.snapshots[name] = participant
			}
			a.mu.Unlock()
			v1, err := a.CaptureHashiCorpProductInitialization(f.ctx, request, observe)
			if err != nil || v1.Live.DomainApplied[names[0]] == 123 || !bytes.Equal(request.SourceImage, source) {
				t.Fatalf("optional classifier changed original v1 capture: %v", err)
			}
		})
	}
}

func TestProductInitializationEffectsCaptureRejectsClassifierBoundaries(t *testing.T) {
	f, a, request, owner := productEffectsFixture(t, "meta")
	observe := func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
		return owner, nil
	}
	a.mu.RLock()
	original := a.snapshots["namespace"]
	a.mu.RUnlock()
	for _, name := range []string{"missing", "error", "version", "domain", "source", "applied", "entries", "kind", "empty-backend", "foreign-backend", "cancel", "retired-after-classifier"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(f.ctx)
			defer cancel()
			participant := original
			participant.ClassifyInitialization = func(ctx context.Context, image SnapshotDomain, replay NativeSnapshotReplay) (NativeInitializationEffects, error) {
				effect, err := original.ClassifyInitialization(ctx, image, replay)
				if err != nil {
					return effect, err
				}
				switch name {
				case "error":
					return NativeInitializationEffects{}, errors.New("explicit classifier rejection")
				case "version":
					effect.Version++
				case "domain":
					effect.Domain = "foreign"
				case "source":
					effect.SourceApplied++
				case "applied":
					effect.Applied++
				case "entries":
					effect.Entries++
				case "kind":
					effect.Kind = "arbitrary_business"
				case "empty-backend":
					effect.BackendIdentitySHA256 = ""
				case "foreign-backend":
					effect.BackendIdentitySHA256 = strings.Repeat("f", 64)
				case "cancel":
					cancel()
				}
				return effect, nil
			}
			if name == "missing" {
				participant.ClassifyInitialization = nil
			}
			a.mu.Lock()
			a.snapshots["namespace"] = participant
			a.mu.Unlock()
			defer func() { a.mu.Lock(); a.snapshots["namespace"] = original; a.mu.Unlock() }()
			observer := observe
			if name == "retired-after-classifier" {
				calls := 0
				observer = func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
					calls++
					if calls == 2 {
						return ProductInitializationOwner{}, ErrNotReady
					}
					return owner, nil
				}
			}
			got, err := a.CaptureHashiCorpProductInitializationEffects(ctx, request, observer)
			requireZeroProductEffects(t, got, err)
		})
	}
	for _, name := range []string{"nil-context", "nil-authority", "nil-observer", "low-limit"} {
		t.Run(name, func(t *testing.T) {
			ctx, target, observer, req := f.ctx, a, ProductInitializationObserver(observe), request
			switch name {
			case "nil-context":
				ctx = nil
			case "nil-authority":
				target = nil
			case "nil-observer":
				observer = nil
			case "low-limit":
				req.Limits = raftstore.ObservationLimits{Records: 1, Bytes: 1}
			}
			got, err := target.CaptureHashiCorpProductInitializationEffects(ctx, req, observer)
			requireZeroProductEffects(t, got, err)
		})
	}
}

func TestProductInitializationEffectsCaptureRejectsGlobalTail(t *testing.T) {
	for _, service := range []string{"auth", "meta", "foreign"} {
		t.Run(service, func(t *testing.T) {
			fixtureService := service
			if service == "foreign" {
				fixtureService = "meta"
			}
			var f *nativeVerificationFixture
			var a *Authority
			var request ProductInitializationCaptureRequest
			var owner ProductInitializationOwner
			if service == "foreign" {
				f, a, request, owner = productCaptureFixture(t, "meta")
			} else {
				f, a, request, owner = productEffectsFixture(t, fixtureService)
			}
			observe := func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
				return owner, nil
			}
			if service == "auth" {
				if _, err := a.Commit(f.ctx, "auth", []byte(`{"key":"business","value":"changed"}`)); err != nil {
					t.Fatal(err)
				}
			} else if service == "meta" {
				state := a.Status()
				entry := Entry{Sequence: state.Last + 1, Epoch: state.Epoch, Incarnation: state.Incarnation, Domain: "namespace", Payload: []byte(`{"key":"abort","value":"never"}`), Previous: state.HeadHash, Decision: "abort"}
				entry.Hash = entryHash(entry)
				command, err := EncodeCommand(entry)
				if err != nil {
					t.Fatal(err)
				}
				runtime, err := a.hashicorpRuntime()
				if err != nil {
					t.Fatal(err)
				}
				if _, err := runtime.node.ProposeInTerm(f.ctx, state.Term, command); err != nil {
					t.Fatal(err)
				}
			}
			got, err := a.CaptureHashiCorpProductInitializationEffects(f.ctx, request, observe)
			requireZeroProductEffects(t, got, err)
			// Original v1 intentionally retains its later-business/abort and
			// arbitrary registered-domain observation contract.
			if _, err := a.CaptureHashiCorpProductInitialization(f.ctx, request, observe); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestProductInitializationEffectsCaptureStrictProtocol(t *testing.T) {
	f, a, request, owner := productEffectsFixture(t, "auth")
	observe := func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
		return owner, nil
	}
	got, err := a.CaptureHashiCorpProductInitializationEffects(f.ctx, request, observe)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	for _, malformed := range [][]byte{append(bytes.Clone(raw), '\n'), []byte("null"), bytes.Replace(raw, []byte(`"version":1`), []byte(`"version":1,"version":1`), 1), append([]byte(`{"unknown":0,`), raw[1:]...)} {
		out, err := DecodeProductInitializationEffectsCapture(malformed)
		requireZeroProductEffects(t, out, err)
	}
	for _, name := range []string{"version", "outer-sha", "nested-sha", "tail-sha", "tail-count", "missing-domain", "source-cut", "domain-count", "kind", "extra-backend"} {
		t.Run(name, func(t *testing.T) {
			var out ProductInitializationEffectsCapture
			if err := json.Unmarshal(raw, &out); err != nil {
				t.Fatal(err)
			}
			switch name {
			case "version":
				out.Version++
			case "outer-sha":
				out.SHA256 = strings.Repeat("0", 64)
			case "nested-sha":
				out.Capture.SHA256 = strings.Repeat("0", 64)
			case "tail-sha":
				out.TailSHA256 = "bad"
			case "tail-count":
				out.TailEntries++
			case "missing-domain":
				out.Domains = nil
			case "source-cut":
				out.Domains[0].SourceApplied++
			case "domain-count":
				out.Domains[0].Entries++
			case "kind":
				out.Domains[0].Kind = "business"
			case "extra-backend":
				out.Domains[0].BackendIdentitySHA256 = strings.Repeat("a", 64)
			}
			if name != "outer-sha" {
				out.SHA256 = ""
				canonical, err := json.Marshal(out)
				if err != nil {
					t.Fatal(err)
				}
				out.SHA256 = nativeVerificationSHA(canonical)
			}
			encoded, err := json.Marshal(out)
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := DecodeProductInitializationEffectsCapture(encoded)
			requireZeroProductEffects(t, decoded, err)
		})
	}
	params, err := MarshalProductInitializationCaptureRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	admin := cluster.Principal{AccessKeyID: "fixture-admin", Roles: []string{"admin"}}
	var calls int
	handler := AdminProductInitializationEffectsHandler(a, "auth", func(ctx context.Context, p cluster.Principal, window ProductInitializationWindow) (ProductInitializationOwner, error) {
		calls++
		if p.AccessKeyID != admin.AccessKeyID {
			t.Error("effects handler lost authenticated principal")
		}
		return observe(ctx, window)
	})
	for _, input := range []struct {
		principal cluster.Principal
		method    string
		raw       []byte
	}{
		{cluster.Principal{Roles: []string{"user"}}, MethodMigrationCaptureInitEffects, params},
		{admin, MethodMigrationCaptureInit, params},
		{admin, MethodMigrationCaptureInitEffects, []byte(`{"version":2}`)},
	} {
		result, err := handler(f.ctx, input.principal, input.method, input.raw)
		if err == nil || !reflect.DeepEqual(result, ProductInitializationEffectsCapture{}) || calls != 0 {
			t.Fatal("effects handler admitted invalid request")
		}
	}
	result, err := handler(f.ctx, admin, MethodMigrationCaptureInitEffects, params)
	if err != nil || calls != 2 {
		t.Fatalf("exact effects admin operation failed: %v calls=%d", err, calls)
	}
	if _, ok := result.(ProductInitializationEffectsCapture); !ok {
		t.Fatal("effects handler returned wrong result type")
	}
}
