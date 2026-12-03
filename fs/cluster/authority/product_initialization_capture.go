package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

const (
	ProductInitializationCaptureVersion = uint32(1)
	// The request and owner remain v1. Only responses carrying serving history
	// use v2, preserving the exact legacy response/count contract.
	ProductInitializationCaptureHistoryVersion = uint32(2)
	// These are bounds of the new capture operation, not changes to snapshots
	// or the transport's independently enforced complete-frame bounds.
	MaxProductInitializationSourceImageBytes = 32 << 20
	MaxProductInitializationCaptureJSONBytes = 48 << 20
)

// ProductInitializationCaptureRequest carries the original operator-loaded
// image. It never names a server filesystem path. Limits cover the existing
// durable verification and both reads of the local canonical evidence chain.
type ProductInitializationCaptureRequest struct {
	Version              uint32                      `json:"version"`
	AuthorityService     string                      `json:"authority_service"`
	RolloutMigrationID   string                      `json:"rollout_migration_id"`
	TargetDigest         string                      `json:"target_digest"`
	ReceiptSHA256        string                      `json:"receipt_sha256"`
	ActivationHoldSHA256 string                      `json:"activation_hold_sha256"`
	SourceImageSHA256    string                      `json:"source_image_sha256"`
	SourceImage          []byte                      `json:"source_image"`
	Limits               raftstore.ObservationLimits `json:"limits"`
}

// ProductInitializationWindow is one owned live generation within the actual
// quorum/native/durable verification window. Its map is a private copy for
// each observer invocation. It grants no permission to serve or mutate.
type ProductInitializationWindow struct{ Live Status }

// ProductInitializationOwner describes milestones published by the actual
// product owner, not inferred from Complete or Authority.Status. Its producer
// must revoke the immutable owner record before draining that product owner.
type ProductInitializationOwner struct {
	Version            uint32 `json:"version"`
	AuthorityService   string `json:"authority_service"`
	ClusterID          string `json:"cluster_id"`
	NodeID             string `json:"node_id"`
	Incarnation        string `json:"incarnation"`
	Epoch              uint64 `json:"epoch"`
	Term               uint64 `json:"term"`
	Activation         uint64 `json:"activation"`
	MetaFenceAll       bool   `json:"meta_fence_all,omitempty"`
	MetaAuthorityBound bool   `json:"meta_authority_bound,omitempty"`
	MetaServicesOpened bool   `json:"meta_services_opened,omitempty"`
	AuthBootstrapped   bool   `json:"auth_bootstrapped,omitempty"`
}

// ProductInitializationObserver runs twice under Authority gate -> raftApplyMu,
// after the original complete durable/native verification. It must only read
// immutable product data/atomics, return the same owner, and check its lifetime.
// It must not call Authority, acquire native/Files/placement locks, perform
// network I/O, or mutate the product. ctx cannot interrupt an ignoring callback.
type ProductInitializationObserver func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error)

// ProductInitializationCaptureBinding binds the original canonical local
// first-start v2 chain. Seed/bundle hashes are the historical values anchored
// by the original hold/sidecar; no current raft.db expectation is refreshed.
// CanonicalRecordsSHA256 additionally covers every loaded record's name and
// exact raw SHA, including the completed inventory's original timestamp.
type ProductInitializationCaptureBinding struct {
	RolloutMigrationID       string                             `json:"rollout_migration_id"`
	AuthorityMigrationID     string                             `json:"authority_migration_id"`
	TargetMigrationID        string                             `json:"target_migration_id"`
	TargetDigest             string                             `json:"target_digest"`
	AuthorityMigrationSHA256 string                             `json:"authority_migration_sha256"`
	TargetManifestSHA256     string                             `json:"target_manifest_sha256"`
	ReceiptSHA256            string                             `json:"receipt_sha256"`
	RestoreSidecarSHA256     string                             `json:"restore_sidecar_sha256"`
	ActivationHoldSHA256     string                             `json:"activation_hold_sha256"`
	ServingHoldSHA256        string                             `json:"serving_hold_sha256"`
	ActivationReleaseSHA256  string                             `json:"activation_release_sha256"`
	ActivationCompleteSHA256 string                             `json:"activation_complete_sha256"`
	BundleSHA256             string                             `json:"bundle_sha256"`
	SeedInventorySHA256      string                             `json:"seed_inventory_sha256"`
	SeedStateSHA256          string                             `json:"seed_state_sha256"`
	CompletedInventorySHA256 string                             `json:"completed_inventory_sha256"`
	CanonicalRecordsSHA256   string                             `json:"canonical_records_sha256"`
	ServingHistory           *HashiCorpFirstStartServingHistory `json:"serving_history,omitempty"`
}

// ProductInitializationCapture is a historical local active-owner observation.
// It does not classify the tail as initialization-only, prove all members,
// authorize transition/serving, validate an external proof set, or sign data.
// Existing local/remote serving grants and later business writes are not
// excluded. The fresh ReadBarrier may persist Raft state; the observer and
// native comparison do not repair or mutate active native contents.
type ProductInitializationCapture struct {
	Version          uint32                              `json:"version"`
	AuthorityService string                              `json:"authority_service"`
	Owner            ProductInitializationOwner          `json:"owner"`
	Live             Status                              `json:"live"`
	Binding          ProductInitializationCaptureBinding `json:"binding"`
	Durable          HashiCorpDurableStateVerification   `json:"durable"`
	Records          uint64                              `json:"records"`
	Bytes            uint64                              `json:"bytes"`
	SHA256           string                              `json:"sha256,omitempty"`
}

type productInitializationVerification struct {
	request        ProductInitializationCaptureRequest
	observer       ProductInitializationObserver
	effects        *productInitializationEffectsVerification
	requireHeld    bool
	live           Status
	owner          ProductInitializationOwner
	binding        ProductInitializationCaptureBinding
	records, bytes uint64
}

// CaptureHashiCorpProductInitialization consumes the mandatory actual product
// observer inside the existing verifier's gate/barrier/apply window. Every
// failure returns zero. No additional public v1 verifier fields are changed.
func (a *Authority) CaptureHashiCorpProductInitialization(ctx context.Context, request ProductInitializationCaptureRequest, observer ProductInitializationObserver) (ProductInitializationCapture, error) {
	return a.captureHashiCorpProductInitialization(ctx, request, observer, nil)
}

func (a *Authority) captureHashiCorpProductInitialization(ctx context.Context, request ProductInitializationCaptureRequest, observer ProductInitializationObserver, effects *productInitializationEffectsVerification) (ProductInitializationCapture, error) {
	return a.captureHashiCorpProductInitializationProfile(ctx, request, observer, effects, nil, nil, false)
}

func (a *Authority) captureHashiCorpProductInitializationProfile(ctx context.Context, request ProductInitializationCaptureRequest, observer ProductInitializationObserver, effects *productInitializationEffectsVerification, history *seedHistoryVerification, tree *seedTreeVerification, requireHeld bool) (ProductInitializationCapture, error) {
	var zero ProductInitializationCapture
	if ctx == nil {
		return zero, errors.New("authority: nil product capture context")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if a == nil {
		return zero, ErrClosed
	}
	if observer == nil {
		return zero, fmt.Errorf("%w: product initialization observer required", ErrNotReady)
	}
	if err := validateProductInitializationRequest(request); err != nil {
		return zero, err
	}
	// Own the same bounded bytes used for the SHA and the actual verifier.
	request.SourceImage = append([]byte(nil), request.SourceImage...)
	if nativeVerificationSHA(request.SourceImage) != request.SourceImageSHA256 {
		return zero, ErrSnapshotImageDigestMismatch
	}
	init := &productInitializationVerification{request: request, observer: observer, effects: effects, requireHeld: requireHeld}
	durable := &nativeDurableVerification{initialization: init, seedHistory: history, seedTree: tree}
	native, err := a.verifyHashiCorpNativeState(ctx, request.SourceImage, request.Limits, durable)
	if err != nil {
		return zero, err
	}
	verified, err := durable.result(ctx, native)
	if err != nil {
		return zero, err
	}
	out := ProductInitializationCapture{Version: ProductInitializationCaptureVersion, AuthorityService: request.AuthorityService, Owner: init.owner, Live: init.live, Binding: init.binding, Durable: verified, Records: verified.Records + init.records, Bytes: verified.Bytes + init.bytes}
	if out.Binding.ServingHistory != nil {
		out.Version = ProductInitializationCaptureHistoryVersion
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

func validateProductInitializationRequest(r ProductInitializationCaptureRequest) error {
	if r.Version != ProductInitializationCaptureVersion || !validFirstStartAuthorityService(r.AuthorityService) || !migrationIDPattern.MatchString(r.RolloutMigrationID) || !isLowerHex(r.TargetDigest, 64) || !isLowerHex(r.ReceiptSHA256, 64) || !isLowerHex(r.ActivationHoldSHA256, 64) || !isLowerHex(r.SourceImageSHA256, 64) {
		return fmt.Errorf("%w: invalid product capture request identity/schema", ErrMigrationMismatch)
	}
	if len(r.SourceImage) == 0 || len(r.SourceImage) > MaxProductInitializationSourceImageBytes || r.Limits.Records == 0 || r.Limits.Records > raftstore.MaxObservationRecords || r.Limits.Bytes == 0 || r.Limits.Bytes > raftstore.MaxObservationBytes || uint64(len(r.SourceImage)) > r.Limits.Bytes {
		return raftstore.ErrObservationLimit
	}
	return nil
}

func (v *productInitializationVerification) capture(ctx context.Context, a *Authority, r *authorityHashiCorpRaft, image AuthoritySnapshotImage, cut Status, native HashiCorpNativeStateVerification, durable HashiCorpDurableStateVerification, journal []Entry, participants map[string]SnapshotParticipant) error {
	live, err := productInitializationLive(ctx, a, r, cut, native.RaftBefore, 0)
	if err != nil {
		return err
	}
	usedRecords, usedBytes := native.Records+durable.Records, native.Bytes+durable.Bytes
	if usedRecords > v.request.Limits.Records || usedBytes > v.request.Limits.Bytes {
		return raftstore.ErrObservationLimit
	}
	charge := func(key, raw []byte) error {
		if usedRecords+v.records == v.request.Limits.Records || uint64(len(key)) > v.request.Limits.Bytes-usedBytes-v.bytes || uint64(len(raw)) > v.request.Limits.Bytes-usedBytes-v.bytes-uint64(len(key)) {
			return raftstore.ErrObservationLimit
		}
		v.records++
		v.bytes += uint64(len(key)) + uint64(len(raw))
		return ctx.Err()
	}
	load := func() (ProductInitializationCaptureBinding, error) {
		binding, err := a.loadProductInitializationBinding(ctx, v.request, image, live.Term, charge, func() raftstore.ObservationLimits {
			return raftstore.ObservationLimits{Records: v.request.Limits.Records - usedRecords - v.records, Bytes: v.request.Limits.Bytes - usedBytes - v.bytes}
		})
		if err != nil {
			return ProductInitializationCaptureBinding{}, err
		}
		if v.requireHeld {
			if err := requireUnattemptedInitializationHistory(binding.ServingHistory); err != nil {
				return ProductInitializationCaptureBinding{}, err
			}
		}
		return binding, nil
	}
	before, err := load()
	if err != nil {
		return err
	}
	first, err := v.observer(ctx, ProductInitializationWindow{Live: cloneProductInitializationLive(live)})
	if err != nil {
		return err
	}
	if err := validateProductInitializationOwner(first, live, v.request.AuthorityService); err != nil {
		return err
	}
	if v.effects != nil {
		if err := v.effects.capture(ctx, v.request.AuthorityService, image, journal, participants, native); err != nil {
			return err
		}
	}
	if _, err := productInitializationLive(ctx, a, r, cut, r.node.Status(), live.Activation); err != nil {
		return err
	}
	second, err := v.observer(ctx, ProductInitializationWindow{Live: cloneProductInitializationLive(live)})
	if err != nil {
		return err
	}
	if err := validateProductInitializationOwner(second, live, v.request.AuthorityService); err != nil {
		return err
	}
	if first != second {
		return fmt.Errorf("%w: product initialization owner changed", ErrNotReady)
	}
	after, err := load()
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(before, after) {
		return fmt.Errorf("%w: product capture canonical evidence changed", ErrMigrationMismatch)
	}
	v.live, v.owner, v.binding = cloneProductInitializationLive(live), first, before
	return v.finalCheck(ctx, a, r, native.RaftBefore)
}

func productInitializationLive(ctx context.Context, a *Authority, r *authorityHashiCorpRaft, cut Status, status hashicorpraft.Status, activation uint64) (Status, error) {
	if err := a.hashicorpObservationAdmission(ctx, r, status, status.Term); err != nil {
		return Status{}, err
	}
	live := cloneProductInitializationLive(cut)
	r.decorateStatus(&live, status)
	if !live.Ready || !live.Active || live.Pending || live.FenceID != "" || live.Term == 0 || live.Activation == 0 || r.activeTerm.Load() != live.Term || (activation != 0 && activation != live.Activation) {
		return Status{}, ErrNotReady
	}
	return live, nil
}
func (v *productInitializationVerification) finalCheck(ctx context.Context, a *Authority, r *authorityHashiCorpRaft, status hashicorpraft.Status) error {
	live, err := productInitializationLive(ctx, a, r, v.live, status, v.live.Activation)
	if err != nil {
		return err
	}
	if live.Term != v.live.Term || live.Epoch != v.live.Epoch || live.Incarnation != v.live.Incarnation {
		return ErrNotReady
	}
	return nil
}
func cloneProductInitializationLive(s Status) Status {
	s.DomainApplied = cloneDomainApplied(s.DomainApplied)
	return s
}
func validateProductInitializationOwner(o ProductInitializationOwner, s Status, service string) error {
	if o.Version != ProductInitializationCaptureVersion || o.AuthorityService != service || o.ClusterID != s.ClusterID || o.NodeID != s.NodeID || o.Incarnation != s.Incarnation || o.Epoch != s.Epoch || o.Term != s.Term || o.Activation != s.Activation {
		return fmt.Errorf("%w: product initialization owner generation differs", ErrNotReady)
	}
	if service == "meta" {
		if !o.MetaFenceAll || !o.MetaAuthorityBound || !o.MetaServicesOpened || o.AuthBootstrapped {
			return ErrNotReady
		}
	} else if service != "auth" || !o.AuthBootstrapped || o.MetaFenceAll || o.MetaAuthorityBound || o.MetaServicesOpened {
		return ErrNotReady
	}
	return nil
}

func (a *Authority) loadProductInitializationBinding(ctx context.Context, request ProductInitializationCaptureRequest, image AuthoritySnapshotImage, term uint64, charge func([]byte, []byte) error, remaining func() raftstore.ObservationLimits) (ProductInitializationCaptureBinding, error) {
	return a.loadProductInitializationBindingProfile(ctx, request, image, term, charge, remaining, true, nil)
}

func (a *Authority) loadProductInitializationBindingProfile(ctx context.Context, request ProductInitializationCaptureRequest, image AuthoritySnapshotImage, term uint64, charge func([]byte, []byte) error, remaining func() raftstore.ObservationLimits, requireComplete bool, checkTarget func(HashiCorpTargetManifest) error) (ProductInitializationCaptureBinding, error) {
	var zero ProductInitializationCaptureBinding
	directory, err := normalizeHashiCorpEvidenceDirectory(a.cfg.Directory)
	if err != nil {
		return zero, err
	}
	hashes := make(map[string]string)
	read := func(path string, max int64, out any) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := filepath.Base(path)
		if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
			return err
		}
		left := remaining()
		if left.Records == 0 || uint64(len(name)) >= left.Bytes {
			return raftstore.ErrObservationLimit
		}
		left.Bytes -= uint64(len(name))
		if uint64(max) > left.Bytes {
			max = int64(left.Bytes)
		}
		raw, err := readHashiCorpRegularFile(path, max)
		if err != nil {
			return err
		}
		if err := charge([]byte(name), raw); err != nil {
			return err
		}
		if err := decodeHashiCorpObservedJSON(raw, out); err != nil {
			return fmt.Errorf("%w: product capture canonical record %q: %v", ErrMigrationMismatch, name, err)
		}
		hashes[name] = nativeVerificationSHA(raw)
		return nil
	}
	var manifest AuthorityMigrationManifest
	if err := read(filepath.Join(directory, authorityMigrationFile), maxMigrationManifestBytes, &manifest); err != nil {
		return zero, err
	}
	if err := manifest.validate(); err != nil {
		return zero, err
	}
	var target HashiCorpTargetManifest
	if err := read(HashiCorpTargetManifestPath(directory), maxHashicorpTargetManifestBytes, &target); err != nil {
		return zero, err
	}
	if err := ValidateHashiCorpTargetManifestForAuthority(target, manifest); err != nil {
		return zero, err
	}
	if err := validateHashiCorpTargetManifestForRuntime(target, a.cfg); err != nil {
		return zero, err
	}
	if checkTarget != nil {
		if err := checkTarget(target); err != nil {
			return zero, err
		}
	}
	var receipt AuthorityConversionReceipt
	if err := read(AuthorityConversionReceiptPath(directory), maxAuthorityConversionReceiptBytes, &receipt); err != nil {
		return zero, err
	}
	if err := ValidateAuthorityConversionReceiptForTarget(receipt, manifest, target); err != nil {
		return zero, err
	}
	if err := ValidateAuthoritySnapshotImageAtMigrationCut(image, manifest); err != nil {
		return zero, err
	}
	if receipt.ImageSHA256 != request.SourceImageSHA256 || receipt.ImageBytes != int64(len(request.SourceImage)) || receipt.JournalEntries != image.Last || receipt.JournalHeadHash != image.HeadHash {
		return zero, fmt.Errorf("%w: original source image differs from receipt", ErrMigrationMismatch)
	}
	if err := validateConversionDomains(receipt.NativeDomains, image.DomainApplied); err != nil {
		return zero, err
	}
	var sidecar HashiCorpFirstStartRestore
	if err := read(HashiCorpFirstStartRestorePath(directory), maxHashicorpFirstStartRestoreBytes, &sidecar); err != nil {
		return zero, err
	}
	if err := validateHashiCorpFirstStartRestore(sidecar); err != nil {
		return zero, err
	}
	var hold HashiCorpFirstStartActivationHold
	if err := read(HashiCorpFirstStartActivationHoldPath(directory), maxHashicorpFirstStartActivationBytes, &hold); err != nil {
		return zero, err
	}
	if err := validateHashiCorpFirstStartActivationHold(hold); err != nil {
		return zero, err
	}
	if hold.FormatVersion != hashicorpFirstStartServingActivationVersion || !hold.RequireServing || hold.AuthorityService != request.AuthorityService || hold.RolloutMigrationID != request.RolloutMigrationID || hold.AuthorityMigrationID != manifest.MigrationID || hold.TargetMigrationID != target.MigrationID || hold.TargetDigest != target.TargetDigest || request.TargetDigest != target.TargetDigest {
		return zero, fmt.Errorf("%w: product capture v2 hold scope differs", ErrMigrationMismatch)
	}
	if sidecar.NodeID != a.cfg.NodeID || !targetHasFirstStartMember(target, a.cfg.NodeID) || sidecar.AuthorityMigrationID != manifest.MigrationID || sidecar.TargetMigrationID != target.MigrationID || sidecar.TargetDigest != target.TargetDigest || sidecar.ReceiptSHA256 != hashes[filepath.Base(AuthorityConversionReceiptPath(directory))] || sidecar.SeedInventorySHA256 != hold.SeedInventorySHA256 {
		return zero, fmt.Errorf("%w: product capture restore sidecar differs", ErrMigrationMismatch)
	}
	var leaf HashiCorpFirstStartServingHold
	if err := read(HashiCorpFirstStartServingHoldPath(directory), maxHashicorpFirstStartActivationBytes, &leaf); err != nil {
		return zero, err
	}
	wantLeaf, err := buildFirstStartServingHold(hold, a.cfg.NodeID, request.AuthorityService, hashes[filepath.Base(HashiCorpFirstStartRestorePath(directory))])
	if err != nil {
		return zero, err
	}
	if leaf != wantLeaf {
		return zero, fmt.Errorf("%w: product capture serving leaf differs", ErrMigrationMismatch)
	}
	var release HashiCorpFirstStartActivationRelease
	if err := read(HashiCorpFirstStartActivationReleasePath(directory), maxHashicorpFirstStartActivationBytes, &release); err != nil {
		return zero, err
	}
	if err := validateHashiCorpFirstStartActivationRelease(release); err != nil {
		return zero, err
	}
	holdSHA := hashes[filepath.Base(HashiCorpFirstStartActivationHoldPath(directory))]
	if release.HoldSHA256 != holdSHA || release.RolloutMigrationID != hold.RolloutMigrationID || request.ActivationHoldSHA256 != holdSHA || request.ReceiptSHA256 != sidecar.ReceiptSHA256 {
		return zero, fmt.Errorf("%w: product capture release/request differs", ErrMigrationMismatch)
	}
	if requireComplete {
		var complete HashiCorpFirstStartActivationComplete
		if err := read(HashiCorpFirstStartActivationCompletePath(directory), maxHashicorpFirstStartActivationBytes, &complete); err != nil {
			return zero, err
		}
		if err := validateHashiCorpFirstStartActivationComplete(complete); err != nil {
			return zero, err
		}
		if complete.RolloutMigrationID != hold.RolloutMigrationID || complete.HoldSHA256 != holdSHA || complete.ReleaseSHA256 != hashes[filepath.Base(HashiCorpFirstStartActivationReleasePath(directory))] || complete.CompletedInventorySHA256 != release.CompletedInventorySHA256 || complete.ActivatedTerm > term {
			return zero, fmt.Errorf("%w: product capture historical completion differs", ErrMigrationMismatch)
		}
	}
	var inventory HashiCorpTargetStateInventory
	if err := read(AuthorityConversionInventoryPath(directory), maxStateInventoryDocumentBytes, &inventory); err != nil {
		return zero, err
	}
	inventorySHA, err := HashiCorpTargetStateInventorySHA256(target, inventory)
	if err != nil {
		return zero, err
	}
	if inventorySHA != release.CompletedInventorySHA256 {
		return zero, fmt.Errorf("%w: product capture completed inventory differs", ErrMigrationMismatch)
	}
	var servingHistory *HashiCorpFirstStartServingHistory
	if hold.ServingProtocolVersion == HashiCorpFirstStartServingHistoryProtocolVersion {
		binding := firstStartServingBinding{directory: directory, hold: hold, target: target, leaf: leaf, holdSHA: holdSHA, leafSHA: hashes[filepath.Base(HashiCorpFirstStartServingHoldPath(directory))], release: &release, releaseSHA: hashes[filepath.Base(HashiCorpFirstStartActivationReleasePath(directory))]}
		history, err := readFirstStartServingHistory(ctx, binding, read)
		if err != nil {
			return zero, err
		}
		servingHistory = &history
	} else if err := rejectFirstStartServingHistoryFiles(directory); err != nil {
		return zero, err
	}
	raw, err := json.Marshal(hashes)
	if err != nil {
		return zero, err
	}
	return ProductInitializationCaptureBinding{RolloutMigrationID: hold.RolloutMigrationID, AuthorityMigrationID: manifest.MigrationID, TargetMigrationID: target.MigrationID, TargetDigest: target.TargetDigest,
		AuthorityMigrationSHA256: hashes[authorityMigrationFile], TargetManifestSHA256: hashes[filepath.Base(HashiCorpTargetManifestPath(directory))], ReceiptSHA256: sidecar.ReceiptSHA256, RestoreSidecarSHA256: leaf.RestoreSidecarSHA256,
		ActivationHoldSHA256: holdSHA, ServingHoldSHA256: hashes[filepath.Base(HashiCorpFirstStartServingHoldPath(directory))], ActivationReleaseSHA256: hashes[filepath.Base(HashiCorpFirstStartActivationReleasePath(directory))], ActivationCompleteSHA256: hashes[filepath.Base(HashiCorpFirstStartActivationCompletePath(directory))],
		BundleSHA256: hold.BundleSHA256, SeedInventorySHA256: hold.SeedInventorySHA256, SeedStateSHA256: sidecar.SeedStateSHA256, CompletedInventorySHA256: inventorySHA, CanonicalRecordsSHA256: nativeVerificationSHA(raw), ServingHistory: servingHistory}, ctx.Err()
}

// MarshalProductInitializationCaptureRequest validates and encodes the strict
// request used by CLI and RPC. No image bytes are included in any result.
func MarshalProductInitializationCaptureRequest(request ProductInitializationCaptureRequest) ([]byte, error) {
	if err := validateProductInitializationRequest(request); err != nil {
		return nil, err
	}
	if nativeVerificationSHA(request.SourceImage) != request.SourceImageSHA256 {
		return nil, ErrSnapshotImageDigestMismatch
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxProductInitializationCaptureJSONBytes {
		return nil, raftstore.ErrObservationLimit
	}
	return raw, nil
}
func DecodeProductInitializationCaptureRequest(raw []byte) (ProductInitializationCaptureRequest, error) {
	var zero ProductInitializationCaptureRequest
	if len(raw) == 0 || len(raw) > MaxProductInitializationCaptureJSONBytes {
		return zero, raftstore.ErrObservationLimit
	}
	var out ProductInitializationCaptureRequest
	if err := decodeHashiCorpObservedJSON(raw, &out); err != nil {
		return zero, err
	}
	if err := validateProductInitializationRequest(out); err != nil {
		return zero, err
	}
	if nativeVerificationSHA(out.SourceImage) != out.SourceImageSHA256 {
		return zero, ErrSnapshotImageDigestMismatch
	}
	return out, nil
}

// DecodeProductInitializationCapture checks the entire exact returned digest
// and sanitized schema. It is bookkeeping, not external-proof authorization.
func DecodeProductInitializationCapture(raw []byte) (ProductInitializationCapture, error) {
	var zero ProductInitializationCapture
	if len(raw) == 0 || len(raw) > MaxProductInitializationCaptureJSONBytes {
		return zero, raftstore.ErrObservationLimit
	}
	var out ProductInitializationCapture
	if err := decodeHashiCorpObservedJSON(raw, &out); err != nil {
		return zero, err
	}
	want := out.SHA256
	out.SHA256 = ""
	canonical, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	if !isLowerHex(want, 64) || nativeVerificationSHA(canonical) != want {
		return zero, ErrSnapshotImageDigestMismatch
	}
	out.SHA256 = want
	if (out.Version != ProductInitializationCaptureVersion && out.Version != ProductInitializationCaptureHistoryVersion) ||
		(out.Version == ProductInitializationCaptureHistoryVersion) != (out.Binding.ServingHistory != nil) || !out.Live.Ready || !out.Live.Active || out.Live.Pending || out.Live.FenceID != "" || out.Live.Term == 0 || out.Live.Activation == 0 || out.Durable.Version != 1 || out.Durable.Native.Version != 1 || out.Durable.Native.Identity.NodeID != out.Live.NodeID || out.Records > raftstore.MaxObservationRecords || out.Bytes > raftstore.MaxObservationBytes {
		return zero, ErrDiverged
	}
	if err := validateProductInitializationOwner(out.Owner, out.Live, out.AuthorityService); err != nil {
		return zero, err
	}
	// Raw canonical round-trip above rejects unknown/duplicate/trailing fields.
	// Nested v1 digests remain independently bound by their existing contracts.
	native := out.Durable.Native
	nativeSHA := native.SHA256
	native.SHA256 = ""
	nativeRaw, err := json.Marshal(native)
	if err != nil || nativeVerificationSHA(nativeRaw) != nativeSHA {
		return zero, ErrDiverged
	}
	durable := out.Durable
	durableSHA := durable.SHA256
	durable.SHA256 = ""
	durableRaw, err := json.Marshal(durable)
	if err != nil || nativeVerificationSHA(durableRaw) != durableSHA {
		return zero, ErrDiverged
	}
	if !migrationIDPattern.MatchString(out.Binding.RolloutMigrationID) || !migrationIDPattern.MatchString(out.Binding.AuthorityMigrationID) || !migrationIDPattern.MatchString(out.Binding.TargetMigrationID) || out.Records != out.Durable.Records+2*(9+firstStartServingHistoryObservationRecords(out.Binding.ServingHistory)) || out.Bytes <= out.Durable.Bytes || !reflect.DeepEqual(hashicorpApplicationCut(out.Live), out.Durable.Native.Application) {
		return zero, ErrDiverged
	}
	if err := validateFirstStartServingHistoryObservation(out.Binding.ServingHistory, out.Live.NodeID, out.AuthorityService, out.Binding.ActivationHoldSHA256, out.Binding.ServingHoldSHA256, out.Binding.SeedInventorySHA256); err != nil {
		return zero, err
	}
	for _, digest := range []string{out.Binding.TargetDigest, out.Binding.AuthorityMigrationSHA256, out.Binding.TargetManifestSHA256, out.Binding.ReceiptSHA256, out.Binding.RestoreSidecarSHA256, out.Binding.ActivationHoldSHA256, out.Binding.ServingHoldSHA256, out.Binding.ActivationReleaseSHA256, out.Binding.ActivationCompleteSHA256, out.Binding.BundleSHA256, out.Binding.SeedInventorySHA256, out.Binding.SeedStateSHA256, out.Binding.CompletedInventorySHA256, out.Binding.CanonicalRecordsSHA256} {
		if !isLowerHex(digest, 64) {
			return zero, ErrDiverged
		}
	}
	return out, nil
}
