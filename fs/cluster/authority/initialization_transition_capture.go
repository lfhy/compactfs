package authority

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

const (
	ProductInitializationTransitionCaptureVersion         = uint32(1)
	HashiCorpMemberInitializationTransitionCaptureVersion = uint32(1)
)

var ErrInitializationTransitionNotHeld = errors.New("authority: initialization transition requires unattempted protocol-two serving history")

// ProductInitializationTransitionCapture combines the actual active leader
// owner, classified native application effects, complete retained post-seed
// control-free history, and protocol-two unattempted authorization observations
// from one original verified window. Product retains its existing v1 effects
// wrapper and v2 history-bearing product record, byte for byte.
//
// This historical local evidence does not grant serving, prove actor/source
// history before the seed, authenticate an external leader evidence hash,
// serialize trusted operators, or replace a whole-target inventory consumer.
type ProductInitializationTransitionCapture struct {
	Version     uint32                              `json:"version"`
	Product     ProductInitializationEffectsCapture `json:"product"`
	SeedHistory HashiCorpSeedHistory                `json:"seed_history"`
	SeedTree    hashicorpraft.DurableSnapshotTree   `json:"seed_tree"`
	SHA256      string                              `json:"sha256,omitempty"`
}

// HashiCorpMemberInitializationTransitionCapture is local-only evidence from
// one existing member Apply window. It has no fresh quorum, Active/owner or
// local Complete requirement. TailSHA256 retains the original local application
// identity in its digest; neither it nor SeedHistory.LogsSHA256 is expected to
// be identical across members. Every actual native domain is reconstructed
// and classified independently, without fabricating a product owner.
type HashiCorpMemberInitializationTransitionCapture struct {
	Version     uint32                            `json:"version"`
	Member      HashiCorpMemberStateCapture       `json:"member"`
	TailEntries uint64                            `json:"tail_entries"`
	TailSHA256  string                            `json:"tail_sha256"`
	Domains     []NativeInitializationEffects     `json:"domains"`
	SeedHistory HashiCorpSeedHistory              `json:"seed_history"`
	SeedTree    hashicorpraft.DurableSnapshotTree `json:"seed_tree"`
	SHA256      string                            `json:"sha256,omitempty"`
}

// CaptureHashiCorpProductInitializationTransition reuses the original request,
// principal-aware owner observer, fresh quorum and native/durable window. Both
// original static-chain loads must require serving protocol two and observe no
// intent or grant. The supported publisher's durable intent history is checked,
// not an invented TTL or globally atomic filesystem/consensus authorization.
// ReadBarrier may persist Raft state; classifiers and observers only read.
// Every failure returns the wholly zero result, with the old APIs unchanged.
func (a *Authority) CaptureHashiCorpProductInitializationTransition(ctx context.Context, request ProductInitializationCaptureRequest, observer ProductInitializationObserver) (ProductInitializationTransitionCapture, error) {
	var zero ProductInitializationTransitionCapture
	effects, history, tree := &productInitializationEffectsVerification{}, &seedHistoryVerification{}, &seedTreeVerification{}
	capture, err := a.captureHashiCorpProductInitializationProfile(ctx, request, observer, effects, history, tree, true)
	if err != nil {
		return zero, err
	}
	product, err := finalizeProductInitializationEffects(ctx, capture, effects)
	if err != nil {
		return zero, err
	}
	out := ProductInitializationTransitionCapture{Version: ProductInitializationTransitionCaptureVersion, Product: product, SeedHistory: history.out, SeedTree: tree.out}
	raw, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	out.SHA256 = nativeVerificationSHA(raw)
	encoded, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	checked, err := DecodeProductInitializationTransitionCapture(encoded)
	if err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return checked, nil
}

// CaptureHashiCorpMemberInitializationTransition adds the original classifiers
// and seed-history checker inside the same member-local recovery window. Both
// static-chain loads must observe protocol two with no authorization attempt.
// It performs no ReadBarrier and never substitutes a leader's native contents
// for this member, or supplies owner/Complete/serving permission to a follower.
// All raw reads share the existing request budget; no second capture is joined.
func (a *Authority) CaptureHashiCorpMemberInitializationTransition(ctx context.Context, request HashiCorpMemberStateCaptureRequest, observer HashiCorpMemberStateObserver) (HashiCorpMemberInitializationTransitionCapture, error) {
	var zero HashiCorpMemberInitializationTransitionCapture
	effects, history, tree := &productInitializationEffectsVerification{}, &seedHistoryVerification{}, &seedTreeVerification{}
	member, err := a.captureHashiCorpMemberStateProfile(ctx, request, observer, effects, history, tree, true)
	if err != nil {
		return zero, err
	}
	out := HashiCorpMemberInitializationTransitionCapture{Version: HashiCorpMemberInitializationTransitionCaptureVersion, Member: member, TailEntries: effects.tailEntries, TailSHA256: effects.tailSHA256, Domains: effects.domains, SeedHistory: history.out, SeedTree: tree.out}
	raw, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	out.SHA256 = nativeVerificationSHA(raw)
	encoded, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	checked, err := DecodeHashiCorpMemberInitializationTransitionCapture(encoded)
	if err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return checked, nil
}

func requireUnattemptedInitializationHistory(history *HashiCorpFirstStartServingHistory) error {
	if history == nil {
		return ErrInitializationTransitionNotHeld
	}
	if err := validateFirstStartServingHistoryObservation(history, "", "", history.ActivationHoldSHA256, history.ServingHoldSHA256, history.SeedInventorySHA256); err != nil {
		return err
	}
	if history.AuthorizationAttempted || history.Granted || history.AuthorizationSHA256 != "" {
		return ErrInitializationTransitionNotHeld
	}
	return nil
}

// The raw subtree digest uses the original inventory algorithm and the same
// already-owned snapshot file bytes. It is local evidence, not a signature or
// proof that a privileged operator never replaced an entire member root.
type seedTreeVerification struct {
	out hashicorpraft.DurableSnapshotTree
}
