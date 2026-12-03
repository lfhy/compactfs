//go:build linux

package authority

import (
	"bytes"
	"context"
	"reflect"
	"strings"
	"testing"
)

// One real protocol1 runtime capture supplies the original v1 schema/digests.
// Every history-v2 value below is an explicitly synthetic codec fixture, not
// an observation of real history files or a product-v2 execution claim.
func TestHistoryCaptureCodecIndependentVersionedProductAndMemberBindings(t *testing.T) {
	f, a, request, owner := productCaptureFixture(t, "meta")
	v1, err := a.CaptureHashiCorpProductInitialization(f.ctx, request, func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
		return owner, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if request.Version != 1 || owner.Version != 1 || v1.Version != 1 || v1.Binding.ServingHistory != nil || v1.Records != v1.Durable.Records+18 {
		t.Fatal("actual protocol1 fixture lost its original result/request/owner version or exact count")
	}
	v1Raw := mustJSON(t, v1)
	if bytes.Contains(v1Raw, []byte(`"serving_history"`)) {
		t.Fatal("nil history changed original v1 canonical bytes")
	}
	decoded, err := DecodeProductInitializationCapture(v1Raw)
	if err != nil || !reflect.DeepEqual(decoded, v1) {
		t.Fatalf("original v1 roundtrip changed: %v", err)
	}
	resign := func(out ProductInitializationCapture) []byte {
		out.SHA256 = ""
		out.SHA256 = nativeVerificationSHA(mustJSON(t, out))
		return mustJSON(t, out)
	}
	zero := func(t *testing.T, raw []byte) {
		t.Helper()
		got, decodeErr := DecodeProductInitializationCapture(raw)
		if decodeErr == nil || !reflect.DeepEqual(got, ProductInitializationCapture{}) {
			t.Fatalf("strict codec returned nonzero on invalid fixture: got=%+v err=%v", got, decodeErr)
		}
	}
	makeV2 := func(attempted, granted bool) ProductInitializationCapture {
		out := v1
		out.Version = ProductInitializationCaptureHistoryVersion
		h := HashiCorpFirstStartServingHistory{Version: 1, NodeID: out.Live.NodeID, AuthorityService: out.AuthorityService, OriginSHA256: strings.Repeat("a", 64), ActivationHoldSHA256: out.Binding.ActivationHoldSHA256, ServingHoldSHA256: out.Binding.ServingHoldSHA256, SeedInventorySHA256: out.Binding.SeedInventorySHA256, BootstrapSHA256: strings.Repeat("b", 64), AuthorizationAttempted: attempted, Granted: granted}
		out.Records = out.Durable.Records + 24
		if attempted {
			h.AuthorizationSHA256 = strings.Repeat("c", 64)
			out.Records += 2
		}
		if granted {
			out.Records += 2
		}
		out.Binding.ServingHistory = &h
		out.Bytes += 512
		return out
	}
	for _, phase := range []struct {
		name               string
		attempted, granted bool
	}{{"origin", false, false}, {"intent", true, false}, {"grant", true, true}} {
		t.Run("synthetic-v2-"+phase.name, func(t *testing.T) {
			out := makeV2(phase.attempted, phase.granted)
			raw := resign(out)
			got, decodeErr := DecodeProductInitializationCapture(raw)
			if decodeErr != nil {
				t.Fatal(decodeErr)
			}
			if got.Version != 2 || got.Binding.ServingHistory == nil || got.Binding.ServingHistory.Version != 1 || got.Binding.ServingHistory.AuthorizationAttempted != phase.attempted || got.Binding.ServingHistory.Granted != phase.granted || !bytes.Equal(raw, mustJSON(t, got)) {
				t.Fatal("synthetic v2 codec lost its exact optional history/schema phase")
			}
		})
	}
	for _, kind := range []string{"v1-count-plus-one", "v1-count-minus-one", "v1-with-history", "v2-without-history", "unknown-result-version", "history-version", "foreign-node", "foreign-service", "hold", "leaf", "seed", "bad-origin-digest", "bad-bootstrap-digest", "bad-authorization-digest", "attempt-without-digest", "digest-without-attempt", "granted-without-attempt", "record-plus-one", "record-minus-one"} {
		t.Run(kind, func(t *testing.T) {
			out := makeV2(true, true)
			switch kind {
			case "v1-count-plus-one":
				out = v1
				out.Records++
			case "v1-count-minus-one":
				out = v1
				out.Records--
			case "v1-with-history":
				out.Version = ProductInitializationCaptureVersion
				out.Records = out.Durable.Records + 18
			case "v2-without-history":
				out.Binding.ServingHistory = nil
				out.Records = out.Durable.Records + 18
			case "unknown-result-version":
				out.Version = 99
			case "history-version":
				out.Binding.ServingHistory.Version = 2
			case "foreign-node":
				out.Binding.ServingHistory.NodeID = "foreign-history-node"
			case "foreign-service":
				out.Binding.ServingHistory.AuthorityService = "auth"
			case "hold":
				out.Binding.ServingHistory.ActivationHoldSHA256 = strings.Repeat("e", 64)
			case "leaf":
				out.Binding.ServingHistory.ServingHoldSHA256 = strings.Repeat("e", 64)
			case "seed":
				out.Binding.ServingHistory.SeedInventorySHA256 = strings.Repeat("e", 64)
			case "bad-origin-digest":
				out.Binding.ServingHistory.OriginSHA256 = "not-a-sha"
			case "bad-bootstrap-digest":
				out.Binding.ServingHistory.BootstrapSHA256 = "not-a-sha"
			case "bad-authorization-digest":
				out.Binding.ServingHistory.AuthorizationSHA256 = "not-a-sha"
			case "attempt-without-digest":
				out = makeV2(true, false)
				out.Binding.ServingHistory.AuthorizationSHA256 = ""
			case "digest-without-attempt":
				out = makeV2(false, false)
				out.Binding.ServingHistory.AuthorizationSHA256 = strings.Repeat("d", 64)
			case "granted-without-attempt":
				out = makeV2(false, false)
				out.Binding.ServingHistory.Granted = true
				out.Binding.ServingHistory.AuthorizationSHA256 = strings.Repeat("d", 64)
				out.Records += 2
			case "record-plus-one":
				out.Records++
			case "record-minus-one":
				out.Records--
			}
			// Recompute the outer SHA so semantic/schema guards, rather than a
			// stale checksum, must reject every mutation.
			zero(t, resign(out))
		})
	}
	t.Run("outer-digest", func(t *testing.T) {
		out := makeV2(false, false)
		out.SHA256 = strings.Repeat("0", 64)
		zero(t, mustJSON(t, out))
	})
	t.Run("member-binding-legacy", func(t *testing.T) {
		binding := memberCaptureBinding(v1.Binding)
		if err := validateMemberCaptureBinding(binding); err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(mustJSON(t, binding), []byte(`"serving_history"`)) {
			t.Fatal("member protocol1 binding added a history field")
		}
	})
	for _, phase := range []struct {
		name               string
		attempted, granted bool
	}{{"origin", false, false}, {"intent", true, false}, {"grant", true, true}} {
		t.Run("member-binding-"+phase.name, func(t *testing.T) {
			binding := memberCaptureBinding(makeV2(phase.attempted, phase.granted).Binding)
			if binding.ServingHistory == nil {
				t.Fatal("member binding dropped the typed history from product binding")
			}
			if err := validateMemberCaptureBinding(binding); err != nil {
				t.Fatal(err)
			}
		})
	}
	for _, kind := range []string{"history-version", "empty-node", "unknown-service", "hold", "leaf", "seed", "bad-origin-digest", "bad-bootstrap-digest", "bad-authorization-digest", "granted-without-attempt"} {
		t.Run("member-binding-"+kind, func(t *testing.T) {
			binding := memberCaptureBinding(makeV2(true, true).Binding)
			if binding.ServingHistory == nil {
				t.Fatal("synthetic member history fixture was not copied")
			}
			switch kind {
			case "history-version":
				binding.ServingHistory.Version = 2
			case "empty-node":
				binding.ServingHistory.NodeID = ""
			case "unknown-service":
				binding.ServingHistory.AuthorityService = "unknown"
			case "hold":
				binding.ServingHistory.ActivationHoldSHA256 = strings.Repeat("e", 64)
			case "leaf":
				binding.ServingHistory.ServingHoldSHA256 = strings.Repeat("e", 64)
			case "seed":
				binding.ServingHistory.SeedInventorySHA256 = strings.Repeat("e", 64)
			case "bad-origin-digest":
				binding.ServingHistory.OriginSHA256 = "bad"
			case "bad-bootstrap-digest":
				binding.ServingHistory.BootstrapSHA256 = "bad"
			case "bad-authorization-digest":
				binding.ServingHistory.AuthorizationSHA256 = "bad"
			case "granted-without-attempt":
				binding.ServingHistory.AuthorizationAttempted = false
			}
			if err := validateMemberCaptureBinding(binding); err == nil {
				t.Fatalf("member binding accepted synthetic invalid history %s", kind)
			}
		})
	}
	// The former v1 capture must still encode identically after every test;
	// the synthetic optional pointer may not mutate its native maps or binding.
	if !bytes.Equal(v1Raw, mustJSON(t, v1)) {
		t.Fatal("synthetic history changed the real original v1 capture")
	}
}
