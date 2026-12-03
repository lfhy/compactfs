package authority

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/lfhy/compactfs/utils/raftstore"
)

const (
	NativeInitializationEffectsVersion         = uint32(1)
	ProductInitializationEffectsCaptureVersion = uint32(1)
)

// NativeInitializationEffects is one registered native participant's local
// classification of the explicit source plus its exact committed domain tail.
// The complete native comparison is independently required by the original
// verifier. Kind is one of auth_unchanged, namespace_markers,
// placement_identity or writerlease_fences. BackendIdentitySHA256 binds the
// complete backend identity only for namespace_markers and placement_identity.
// This describes effects, not who submitted the commands or their purpose.
type NativeInitializationEffects struct {
	Version               uint32 `json:"version"`
	Domain                string `json:"domain"`
	SourceApplied         uint64 `json:"source_applied"`
	Applied               uint64 `json:"applied"`
	Entries               uint64 `json:"entries"`
	Kind                  string `json:"kind"`
	BackendIdentitySHA256 string `json:"backend_identity_sha256,omitempty"`
}

// ProductInitializationEffectsCapture adds application-effect classification
// to an unchanged v1 product capture, in the very same verified Apply window.
// TailSHA256 covers the canonical JSON object version, source_image_sha256,
// source_last, application and entries (every full post-source Entry in order).
// Digests bind observed bytes; they are not signatures or authorization.
//
// This does not prove actor provenance, initialization-only intent, absence of
// historical serving grants, complete control history, all-member state or a
// permitted migration transition. Existing grants do not prohibit capture.
// The existing durable control/recovery diagnostic retains its original scope.
type ProductInitializationEffectsCapture struct {
	Version     uint32                        `json:"version"`
	Capture     ProductInitializationCapture  `json:"capture"`
	TailEntries uint64                        `json:"tail_entries"`
	TailSHA256  string                        `json:"tail_sha256"`
	Domains     []NativeInitializationEffects `json:"domains"`
	SHA256      string                        `json:"sha256,omitempty"`
}

type productInitializationEffectsVerification struct {
	tailEntries uint64
	tailSHA256  string
	domains     []NativeInitializationEffects
}

// CaptureHashiCorpProductInitializationEffects requires every participant's
// classifier inside the original capture's gate -> fresh ReadBarrier -> Apply
// window. It rejects every post-source abort and unsupported application
// domain/effect. Auth requires the entire application tail to be empty. Meta
// requires exactly namespace, placement and writer-lease and matching nonempty
// namespace/placement backend identity hashes. No Restore, repair, startup
// capability or serving authorization is used. Every error returns zero.
func (a *Authority) CaptureHashiCorpProductInitializationEffects(ctx context.Context, request ProductInitializationCaptureRequest, observer ProductInitializationObserver) (ProductInitializationEffectsCapture, error) {
	var zero ProductInitializationEffectsCapture
	effects := &productInitializationEffectsVerification{}
	capture, err := a.captureHashiCorpProductInitialization(ctx, request, observer, effects)
	if err != nil {
		return zero, err
	}
	return finalizeProductInitializationEffects(ctx, capture, effects)
}

func finalizeProductInitializationEffects(ctx context.Context, capture ProductInitializationCapture, effects *productInitializationEffectsVerification) (ProductInitializationEffectsCapture, error) {
	var zero ProductInitializationEffectsCapture
	out := ProductInitializationEffectsCapture{Version: ProductInitializationEffectsCaptureVersion, Capture: capture, TailEntries: effects.tailEntries, TailSHA256: effects.tailSHA256, Domains: effects.domains}
	if err := validateProductInitializationEffects(out.Capture, out.TailEntries, out.TailSHA256, out.Domains); err != nil {
		return zero, err
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	if len(raw) > MaxProductInitializationCaptureJSONBytes {
		return zero, raftstore.ErrObservationLimit
	}
	out.SHA256 = nativeVerificationSHA(raw)
	encoded, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	if len(encoded) > MaxProductInitializationCaptureJSONBytes {
		return zero, raftstore.ErrObservationLimit
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return out, nil
}

func (v *productInitializationEffectsVerification) capture(ctx context.Context, service string, image AuthoritySnapshotImage, journal []Entry, participants map[string]SnapshotParticipant, native HashiCorpNativeStateVerification) error {
	if native.SourceLast != image.Last || image.Last > uint64(len(journal)) || native.Application.Last != uint64(len(journal)) {
		return ErrDiverged
	}
	// The original verifier already charged and strictly validated all raw
	// journal records, including aborts. Do not discard aborts when classifying
	// the global tail, or lend this owner's slices to a participant.
	tail := cloneSnapshotEntries(journal[image.Last:])
	if service == "auth" && len(tail) != 0 {
		return fmt.Errorf("%w: Auth initialization effects require an empty application tail", ErrDiverged)
	}
	names, err := initializationEffectDomains(service)
	if err != nil {
		return err
	}
	if len(participants) != len(names) || len(image.Domains) != len(names) || len(native.Domains) != len(names) {
		return fmt.Errorf("%w: initialization effect domain set differs", ErrDiverged)
	}
	sections := make(map[string]SnapshotDomain, len(image.Domains))
	for _, section := range image.Domains {
		sections[section.Domain] = section
	}
	tails := make(map[string][]Entry, len(names))
	for _, entry := range tail {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Decision != "commit" {
			return fmt.Errorf("%w: initialization effects reject post-source decision %q", ErrDiverged, entry.Decision)
		}
		if _, ok := sections[entry.Domain]; !ok {
			return ErrDiverged
		}
		tails[entry.Domain] = append(tails[entry.Domain], entry)
	}
	var classified []NativeInitializationEffects
	for i, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		section, ok := sections[name]
		participant, registered := participants[name]
		if !ok || !registered || native.Domains[i].Domain != name {
			return ErrDiverged
		}
		if participant.ClassifyInitialization == nil {
			return fmt.Errorf("%w: domain %q lacks initialization effect classifier", ErrNotReady, name)
		}
		proof := native.Domains[i]
		entries := tails[name]
		if proof.SourceApplied != section.Applied || proof.Entries != uint64(len(entries)) || proof.Applied != native.Application.DomainApplied[name] {
			return ErrDiverged
		}
		copied := SnapshotDomain{Version: section.Version, Domain: section.Domain, Applied: section.Applied, Payload: append([]byte(nil), section.Payload...)}
		replay := NativeSnapshotReplay{Version: 1, SourceLast: image.Last, Applied: proof.Applied, Entries: cloneSnapshotEntries(entries)}
		effect, err := participant.ClassifyInitialization(ctx, copied, replay)
		if err != nil {
			return fmt.Errorf("classify initialization domain %q: %w", name, err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if effect.Version != NativeInitializationEffectsVersion || effect.Domain != name || effect.SourceApplied != proof.SourceApplied || effect.Applied != proof.Applied || effect.Entries != proof.Entries {
			return fmt.Errorf("%w: initialization effect cut differs for %q", ErrDiverged, name)
		}
		classified = append(classified, effect)
	}
	raw, err := json.Marshal(struct {
		Version           uint32                  `json:"version"`
		SourceImageSHA256 string                  `json:"source_image_sha256"`
		SourceLast        uint64                  `json:"source_last"`
		Application       HashiCorpApplicationCut `json:"application"`
		Entries           []Entry                 `json:"entries"`
	}{1, native.SourceImageSHA256, image.Last, native.Application, tail})
	if err != nil {
		return err
	}
	// Reuse the same schema/cut checks without creating a product owner or
	// Active/Complete state for member-local verification.
	digest := nativeVerificationSHA(raw)
	if err := validateInitializationEffects(service, native.Application, native.SourceLast, native.Domains, uint64(len(tail)), digest, classified); err != nil {
		return err
	}
	v.tailEntries, v.tailSHA256, v.domains = uint64(len(tail)), digest, classified
	return nil
}

func initializationEffectDomains(service string) ([]string, error) {
	switch service {
	case "auth":
		return []string{"auth"}, nil
	case "meta":
		return []string{"namespace", "placement", "writer-lease"}, nil
	default:
		return nil, ErrDiverged
	}
}

func validateProductInitializationEffects(capture ProductInitializationCapture, tailEntries uint64, tailSHA string, effects []NativeInitializationEffects) error {
	native := capture.Durable.Native
	return validateInitializationEffects(capture.AuthorityService, native.Application, native.SourceLast, native.Domains, tailEntries, tailSHA, effects)
}

func validateInitializationEffects(service string, application HashiCorpApplicationCut, sourceLast uint64, proofs []NativeDomainVerification, tailEntries uint64, tailSHA string, effects []NativeInitializationEffects) error {
	names, err := initializationEffectDomains(service)
	if err != nil {
		return err
	}
	if !isLowerHex(tailSHA, 64) || sourceLast > application.Last || application.Last != application.Committed || application.Last != application.Applied || application.Last-sourceLast != tailEntries || len(effects) != len(names) || len(proofs) != len(names) || len(application.DomainApplied) != len(names) {
		return ErrDiverged
	}
	if service == "auth" && tailEntries != 0 {
		return ErrDiverged
	}
	var count uint64
	backend := ""
	for i, name := range names {
		effect, proof := effects[i], proofs[i]
		applied, ok := application.DomainApplied[name]
		if !ok || proof.Domain != name || effect.Domain != name || effect.Version != NativeInitializationEffectsVersion || effect.SourceApplied != proof.SourceApplied || effect.Applied != proof.Applied || effect.Applied != applied || effect.Entries != proof.Entries || effect.SourceApplied > sourceLast || effect.SourceApplied > effect.Applied || effect.Applied > application.Last || effect.Entries > tailEntries-count {
			return ErrDiverged
		}
		if effect.Entries == 0 && effect.Applied != effect.SourceApplied || effect.Entries > 0 && effect.Applied <= sourceLast {
			return ErrDiverged
		}
		count += effect.Entries
		kind := map[string]string{"auth": "auth_unchanged", "namespace": "namespace_markers", "placement": "placement_identity", "writer-lease": "writerlease_fences"}[name]
		if effect.Kind != kind {
			return ErrDiverged
		}
		if name == "namespace" || name == "placement" {
			if !isLowerHex(effect.BackendIdentitySHA256, 64) || backend != "" && effect.BackendIdentitySHA256 != backend {
				return fmt.Errorf("%w: initialization backend identities differ", ErrDiverged)
			}
			backend = effect.BackendIdentitySHA256
		} else if effect.BackendIdentitySHA256 != "" {
			return ErrDiverged
		}
	}
	if count != tailEntries {
		return ErrDiverged
	}
	return nil
}

// DecodeProductInitializationEffectsCapture checks canonical bounded JSON,
// every nested capture (legacy v1 or history-bearing v2), exact domain/cut/count
// coverage, and the outer digest.
// Without the raw journal it cannot independently recompute TailSHA256; that
// digest is produced inside the actual owner window and is not a signature.
func DecodeProductInitializationEffectsCapture(raw []byte) (ProductInitializationEffectsCapture, error) {
	var zero ProductInitializationEffectsCapture
	if len(raw) == 0 || len(raw) > MaxProductInitializationCaptureJSONBytes {
		return zero, raftstore.ErrObservationLimit
	}
	var out ProductInitializationEffectsCapture
	if err := decodeHashiCorpObservedJSON(raw, &out); err != nil {
		return zero, err
	}
	want := out.SHA256
	out.SHA256 = ""
	canonical, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	if out.Version != ProductInitializationEffectsCaptureVersion || !isLowerHex(want, 64) || nativeVerificationSHA(canonical) != want {
		return zero, ErrSnapshotImageDigestMismatch
	}
	out.SHA256 = want
	nested, err := json.Marshal(out.Capture)
	if err != nil {
		return zero, err
	}
	if _, err := DecodeProductInitializationCapture(nested); err != nil {
		return zero, err
	}
	if err := validateProductInitializationEffects(out.Capture, out.TailEntries, out.TailSHA256, out.Domains); err != nil {
		return zero, err
	}
	return out, nil
}
