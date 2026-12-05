package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

const (
	HashiCorpInitializationTransitionProtocolVersion   = uint32(1)
	MaxHashiCorpInitializationTransitionProofBytes     = 32 << 20
	HashiCorpInitializationTransitionMaxMemberAttempts = uint32(32)
)

// HashiCorpInitializationTransitionMemberArtifacts is the fixed, canonical
// evidence set for one configured target member. These bytes are supplied by
// the coordinator; this collector validates and rebinds them, it never reads a
// path or accepts a server-side locator.
type HashiCorpInitializationTransitionMemberArtifacts struct {
	Sidecar              []byte `json:"sidecar"`
	ServingHold          []byte `json:"serving_hold"`
	ServingHistoryOrigin []byte `json:"serving_history_origin"`
	Complete             []byte `json:"complete,omitempty"`
	EngineIdentity       []byte `json:"engine_identity,omitempty"`
	BootstrapState       []byte `json:"bootstrap_state,omitempty"`
}

// HashiCorpInitializationTransitionArtifacts contains the eight common
// canonical records and every member's immutable sidecar/serving leaf. Source
// image bytes are deliberately kept only in the request and are never copied
// into a proof result.
type HashiCorpInitializationTransitionArtifacts struct {
	AuthorityMigration []byte                                                      `json:"authority_migration"`
	TargetManifest     []byte                                                      `json:"target_manifest"`
	Receipt            []byte                                                      `json:"receipt"`
	SeedInventory      []byte                                                      `json:"seed_inventory"`
	CompletedInventory []byte                                                      `json:"completed_inventory"`
	RestoreBundle      []byte                                                      `json:"restore_bundle"`
	ActivationHold     []byte                                                      `json:"activation_hold"`
	ActivationRelease  []byte                                                      `json:"activation_release"`
	Members            map[string]HashiCorpInitializationTransitionMemberArtifacts `json:"members"`
}

type HashiCorpInitializationTransitionSpec struct {
	Version              uint32                                     `json:"version"`
	AuthorityService     string                                     `json:"authority_service"`
	RolloutMigrationID   string                                     `json:"rollout_migration_id"`
	SourceImage          []byte                                     `json:"source_image"`
	LeaderNodeID         string                                     `json:"leader_node_id"`
	Artifacts            HashiCorpInitializationTransitionArtifacts `json:"artifacts"`
	AuthorityDirectories map[string]string                          `json:"authority_directories"`
	Endpoints            map[string]string                          `json:"endpoints"`
	RPC                  cluster.RPCClientConfig                    `json:"-"`
	Limits               raftstore.ObservationLimits                `json:"limits"`
}

type HashiCorpInitializationTransitionProofMember struct {
	NodeID   string          `json:"node_id"`
	Attempts uint32          `json:"attempts"`
	Raw      json.RawMessage `json:"raw"`
	SHA256   string          `json:"sha256"`
}

type HashiCorpInitializationTransitionProofSet struct {
	Version            uint32                                         `json:"version"`
	AuthorityService   string                                         `json:"authority_service"`
	RolloutMigrationID string                                         `json:"rollout_migration_id"`
	TargetDigest       string                                         `json:"target_digest"`
	SourceImageSHA256  string                                         `json:"source_image_sha256"`
	LeaderNodeID       string                                         `json:"leader_node_id"`
	LeaderTerm         uint64                                         `json:"leader_term"`
	Artifacts          HashiCorpInitializationTransitionArtifacts     `json:"artifacts"`
	InitialLeaderRaw   json.RawMessage                                `json:"initial_leader_raw"`
	Members            []HashiCorpInitializationTransitionProofMember `json:"members"`
	FinalLeaderRaw     json.RawMessage                                `json:"final_leader_raw"`
	SHA256             string                                         `json:"sha256,omitempty"`
}

// CollectHashiCorpInitializationTransition directly calls the configured
// product admin endpoint for the first leader, every exact target member, and
// the same leader again. RPC credentials identify the product service (for
// example "meta"), not a Raft member. Member identity is accepted only from a
// strict response whose ExpectedNodeID equals the fixed endpoint map key.
// This is evidence collection, never a serving grant or transition decision.
func CollectHashiCorpInitializationTransition(ctx context.Context, spec HashiCorpInitializationTransitionSpec) (HashiCorpInitializationTransitionProofSet, error) {
	var zero HashiCorpInitializationTransitionProofSet
	if err := validateWholeTransitionSpec(ctx, &spec); err != nil {
		return zero, err
	}
	inputBudget := wholeTransitionBudget{limit: MaxHashiCorpInitializationTransitionProofBytes}
	if err := chargeWholeArtifacts(&inputBudget, spec.Artifacts); err != nil {
		return zero, err
	}
	spec.Artifacts = cloneWholeArtifactsWithoutSource(spec.Artifacts)
	target, receipt, _, hold, err := validateWholeTransitionArtifacts(ctx, spec)
	if err != nil {
		return zero, err
	}
	budget := wholeTransitionBudget{limit: MaxHashiCorpInitializationTransitionProofBytes}
	if err := chargeWholeArtifacts(&budget, spec.Artifacts); err != nil {
		return zero, err
	}
	sourceSHA := AuthoritySnapshotImageSHA256(spec.SourceImage)
	request := ProductInitializationCaptureRequest{Version: ProductInitializationCaptureVersion, AuthorityService: spec.AuthorityService, RolloutMigrationID: spec.RolloutMigrationID, TargetDigest: target.TargetDigest, ReceiptSHA256: receiptDigestForWhole(receipt), ActivationHoldSHA256: holdDigestForWhole(hold), SourceImageSHA256: sourceSHA, SourceImage: append([]byte(nil), spec.SourceImage...), Limits: spec.Limits}
	initialRaw, initial, err := wholeProductRPC(ctx, wholeControlEndpoint(spec.Endpoints[spec.LeaderNodeID], spec.AuthorityService), spec.RPC, request, &budget)
	if err != nil {
		return zero, fmt.Errorf("authority: initial leader %s capture: %w", spec.LeaderNodeID, err)
	}
	if err := validateWholeLeader(initial, spec, target, sourceSHA, spec.Artifacts, true); err != nil {
		return zero, err
	}
	leaderSHA := nativeVerificationSHA(initialRaw)
	members := make([]HashiCorpInitializationTransitionProofMember, 0, len(target.Members))
	for _, targetMember := range target.Members {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		nodeID := targetMember.NodeID
		memberRequest := HashiCorpMemberStateCaptureRequest{Version: HashiCorpMemberStateCaptureVersion, Base: request, ExpectedNodeID: nodeID, ExpectedApplication: initial.Product.Capture.Durable.Native.Application, LeaderNodeID: spec.LeaderNodeID, LeaderTerm: initial.Product.Capture.Owner.Term, LeaderEvidenceSHA256: leaderSHA}
		raw, member, attempts, err := wholeMemberRPC(ctx, wholeControlEndpoint(spec.Endpoints[nodeID], spec.AuthorityService), spec.RPC, memberRequest, &budget)
		if err != nil {
			return zero, fmt.Errorf("authority: member %s capture: %w", nodeID, err)
		}
		if err := validateWholeMember(member, spec, target, sourceSHA, nodeID, initial, leaderSHA, spec.Artifacts); err != nil {
			return zero, err
		}
		members = append(members, HashiCorpInitializationTransitionProofMember{NodeID: nodeID, Attempts: attempts, Raw: append(json.RawMessage(nil), raw...), SHA256: nativeVerificationSHA(raw)})
	}
	finalRaw, final, err := wholeProductRPC(ctx, wholeControlEndpoint(spec.Endpoints[spec.LeaderNodeID], spec.AuthorityService), spec.RPC, request, &budget)
	if err != nil {
		return zero, fmt.Errorf("authority: final leader %s capture: %w", spec.LeaderNodeID, err)
	}
	if err := validateWholeLeader(final, spec, target, sourceSHA, spec.Artifacts, true); err != nil {
		return zero, err
	}
	if err := compareWholeLeaderWindow(initial, final); err != nil {
		return zero, err
	}
	out := HashiCorpInitializationTransitionProofSet{Version: HashiCorpInitializationTransitionProtocolVersion, AuthorityService: spec.AuthorityService, RolloutMigrationID: spec.RolloutMigrationID, TargetDigest: target.TargetDigest, SourceImageSHA256: sourceSHA, LeaderNodeID: spec.LeaderNodeID, LeaderTerm: initial.Product.Capture.Owner.Term, Artifacts: cloneWholeArtifactsWithoutSource(spec.Artifacts), InitialLeaderRaw: append(json.RawMessage(nil), initialRaw...), Members: members, FinalLeaderRaw: append(json.RawMessage(nil), finalRaw...)}
	out, err = sealHashiCorpInitializationTransitionProof(out)
	if err != nil {
		return zero, err
	}
	if err := ValidateHashiCorpInitializationTransitionProofSet(out, spec.SourceImage); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return out, nil
}

func wholeProductRPC(ctx context.Context, endpoint string, cfg cluster.RPCClientConfig, request ProductInitializationCaptureRequest, budget *wholeTransitionBudget) ([]byte, ProductInitializationTransitionCapture, error) {
	var zero ProductInitializationTransitionCapture
	if endpoint == "" {
		return nil, zero, fmt.Errorf("%w: product endpoint missing", ErrMigrationMismatch)
	}
	client, err := cluster.DialRPC(ctx, endpoint, cfg)
	if err != nil {
		return nil, zero, err
	}
	defer client.Close()
	raw, err := wholeProductRPCRetry(ctx, func() ([]byte, error) {
		var raw json.RawMessage
		if err := client.Call(ctx, MethodMigrationCaptureInitTransition, request, &raw); err != nil {
			return nil, err
		}
		return append([]byte(nil), raw...), nil
	})
	if err != nil {
		return nil, zero, err
	}
	if err := budget.charge(raw); err != nil {
		return nil, zero, err
	}
	out, err := DecodeProductInitializationTransitionCapture(raw)
	if err != nil {
		return nil, zero, err
	}
	return append([]byte(nil), raw...), out, nil
}

// wholeProductRPCRetry retries only a definite unavailable result from the
// same fixed endpoint and request. The first successful response anchors the
// leader evidence; no retry changes the target member or starts a new
// collection window. Invalid, conflict and internal errors remain terminal.
func wholeProductRPCRetry(ctx context.Context, call func() ([]byte, error)) ([]byte, error) {
	var zero []byte
	if ctx == nil || call == nil {
		return zero, errors.New("authority: invalid whole product RPC retry")
	}
	delay := 25 * time.Millisecond
	for attempt := uint32(1); attempt <= HashiCorpInitializationTransitionMaxMemberAttempts; attempt++ {
		raw, err := call()
		if err == nil {
			return append([]byte(nil), raw...), nil
		}
		var unavailable *cluster.RPCError
		if !errors.As(err, &unavailable) || unavailable.Code != cluster.CodeUnavailable || attempt == HashiCorpInitializationTransitionMaxMemberAttempts {
			return zero, err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return zero, ctx.Err()
		case <-timer.C:
		}
		if delay < 250*time.Millisecond {
			delay *= 2
			if delay > 250*time.Millisecond {
				delay = 250 * time.Millisecond
			}
		}
	}
	return zero, ctx.Err()
}

// Retry only a definite unavailable result from the same read-only member RPC.
// The initial leader bytes, source, term, application cut and every accepted
// member stay fixed. Retrying the whole collection would append another leader
// barrier and can keep followers permanently one commit behind.
func wholeMemberRPC(ctx context.Context, endpoint string, cfg cluster.RPCClientConfig, request HashiCorpMemberStateCaptureRequest, budget *wholeTransitionBudget) ([]byte, HashiCorpMemberInitializationTransitionCapture, uint32, error) {
	var zero HashiCorpMemberInitializationTransitionCapture
	client, err := cluster.DialRPC(ctx, endpoint, cfg)
	if err != nil {
		return nil, zero, 0, err
	}
	defer client.Close()
	delay := 25 * time.Millisecond
	for attempt := uint32(1); attempt <= HashiCorpInitializationTransitionMaxMemberAttempts; attempt++ {
		var raw json.RawMessage
		err := client.Call(ctx, MethodMigrationCaptureMemberInitTransition, request, &raw)
		if err == nil {
			if err := budget.charge(raw); err != nil {
				return nil, zero, 0, err
			}
			out, err := DecodeHashiCorpMemberInitializationTransitionCapture(raw)
			if err != nil {
				return nil, zero, 0, err
			}
			return append([]byte(nil), raw...), out, attempt, nil
		}
		var unavailable *cluster.RPCError
		if !errors.As(err, &unavailable) || unavailable.Code != cluster.CodeUnavailable || attempt == HashiCorpInitializationTransitionMaxMemberAttempts {
			return nil, zero, 0, err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, zero, 0, ctx.Err()
		case <-timer.C:
		}
		if delay < 250*time.Millisecond {
			delay *= 2
			if delay > 250*time.Millisecond {
				delay = 250 * time.Millisecond
			}
		}
	}
	panic("unreachable bounded member capture loop")
}

func validateWholeTransitionSpec(ctx context.Context, spec *HashiCorpInitializationTransitionSpec) error {
	if ctx == nil {
		return errors.New("authority: nil whole transition context")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if spec.Version != HashiCorpInitializationTransitionProtocolVersion || !validFirstStartAuthorityService(spec.AuthorityService) || !migrationIDPattern.MatchString(spec.RolloutMigrationID) || spec.LeaderNodeID == "" || !utf8.ValidString(spec.LeaderNodeID) || len(spec.SourceImage) == 0 || len(spec.SourceImage) > MaxProductInitializationSourceImageBytes || spec.Limits.Records == 0 || spec.Limits.Records > raftstore.MaxObservationRecords || spec.Limits.Bytes == 0 || spec.Limits.Bytes > raftstore.MaxObservationBytes || uint64(len(spec.SourceImage)) > spec.Limits.Bytes {
		return fmt.Errorf("%w: invalid whole transition spec", ErrMigrationMismatch)
	}
	if spec.RPC.ClusterID == "" || spec.RPC.NodeID == "" || spec.RPC.AccessKeyID == "" || len(spec.RPC.SecretAccessKey) < 32 {
		return fmt.Errorf("%w: shared service RPC credentials required", ErrMigrationMismatch)
	}
	if spec.RPC.MaxMessageBytes == 0 {
		spec.RPC.MaxMessageBytes = 64 << 20
	}
	if spec.RPC.MaxMessageBytes <= 0 || spec.RPC.MaxMessageBytes > 64<<20 {
		return raftstore.ErrObservationLimit
	}
	if len(spec.AuthorityDirectories) == 0 || len(spec.Endpoints) == 0 || len(spec.AuthorityDirectories) != len(spec.Endpoints) {
		return fmt.Errorf("%w: exact target directory/endpoint maps required", ErrMigrationMismatch)
	}
	for node, endpoint := range spec.Endpoints {
		if node == "" || endpoint == "" || spec.AuthorityDirectories[node] == "" || !filepath.IsAbs(spec.AuthorityDirectories[node]) {
			return fmt.Errorf("%w: incomplete target endpoint map", ErrMigrationMismatch)
		}
		parsed, err := url.Parse(endpoint)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" || parsed.User != nil || parsed.Fragment != "" {
			return fmt.Errorf("%w: invalid fixed control endpoint", ErrMigrationMismatch)
		}
	}
	owned := append([]byte(nil), spec.SourceImage...)
	spec.SourceImage = owned
	if AuthoritySnapshotImageSHA256(owned) == "" {
		return ErrSnapshotImageDigestMismatch
	}
	spec.Endpoints = cloneWholeStringMap(spec.Endpoints)
	spec.AuthorityDirectories = cloneWholeStringMap(spec.AuthorityDirectories)
	return nil
}

func validateWholeTransitionArtifacts(ctx context.Context, spec HashiCorpInitializationTransitionSpec) (HashiCorpTargetManifest, AuthorityConversionReceipt, HashiCorpAuthoritySeedInventory, HashiCorpFirstStartActivationHold, error) {
	var target HashiCorpTargetManifest
	var receipt AuthorityConversionReceipt
	var seed HashiCorpAuthoritySeedInventory
	var hold HashiCorpFirstStartActivationHold
	var authority AuthorityMigrationManifest
	if err := decodeWholeCanonical(spec.Artifacts.AuthorityMigration, &authority); err != nil {
		return target, receipt, seed, hold, err
	}
	if err := authority.validate(); err != nil {
		return target, receipt, seed, hold, err
	}
	if err := decodeWholeCanonical(spec.Artifacts.TargetManifest, &target); err != nil {
		return target, receipt, seed, hold, err
	}
	if err := ValidateHashiCorpTargetManifestForAuthority(target, authority); err != nil {
		return target, receipt, seed, hold, err
	}
	if err := exactWholeTargetMaps(spec, target); err != nil {
		return target, receipt, seed, hold, err
	}
	if err := decodeWholeCanonical(spec.Artifacts.Receipt, &receipt); err != nil {
		return target, receipt, seed, hold, err
	}
	if err := ValidateAuthorityConversionReceiptForTarget(receipt, authority, target); err != nil {
		return target, receipt, seed, hold, err
	}
	image, err := DecodeAuthoritySnapshotImage(spec.SourceImage)
	if err != nil {
		return target, receipt, seed, hold, err
	}
	if err := ValidateAuthoritySnapshotImageAtMigrationCut(image, authority); err != nil {
		return target, receipt, seed, hold, err
	}
	sourceSHA := AuthoritySnapshotImageSHA256(spec.SourceImage)
	if receipt.ImageSHA256 != sourceSHA || receipt.ImageBytes != int64(len(spec.SourceImage)) || receipt.JournalEntries != image.Last || receipt.JournalHeadHash != image.HeadHash {
		return target, receipt, seed, hold, fmt.Errorf("%w: source image differs from receipt", ErrMigrationMismatch)
	}
	if err := decodeWholeCanonical(spec.Artifacts.SeedInventory, &seed); err != nil {
		return target, receipt, seed, hold, err
	}
	if err := ValidateHashiCorpAuthoritySeedInventory(target, seed); err != nil {
		return target, receipt, seed, hold, err
	}
	seedSHA, err := HashiCorpAuthoritySeedInventorySHA256(target, seed)
	if err != nil {
		return target, receipt, seed, hold, err
	}
	if err := decodeWholeCanonical(spec.Artifacts.ActivationHold, &hold); err != nil {
		return target, receipt, seed, hold, err
	}
	if err := validateHashiCorpFirstStartActivationHold(hold); err != nil {
		return target, receipt, seed, hold, err
	}
	if hold.AuthorityService != spec.AuthorityService || hold.RolloutMigrationID != spec.RolloutMigrationID || hold.TargetDigest != target.TargetDigest || hold.SeedInventorySHA256 != seedSHA || hold.ServingProtocolVersion != HashiCorpFirstStartServingHistoryProtocolVersion || !hold.RequireServing {
		return target, receipt, seed, hold, ErrMigrationMismatch
	}
	var completed HashiCorpTargetStateInventory
	if err := decodeWholeCanonical(spec.Artifacts.CompletedInventory, &completed); err != nil {
		return target, receipt, seed, hold, err
	}
	if err := ValidateHashiCorpTargetStateInventory(target, completed); err != nil {
		return target, receipt, seed, hold, err
	}
	completedSHA, err := HashiCorpTargetStateInventorySHA256(target, completed)
	if err != nil {
		return target, receipt, seed, hold, err
	}
	var bundle HashiCorpFirstStartRestoreBundle
	if err := decodeWholeCanonical(spec.Artifacts.RestoreBundle, &bundle); err != nil {
		return target, receipt, seed, hold, err
	}
	if nativeVerificationSHA(spec.Artifacts.RestoreBundle) != hold.BundleSHA256 {
		return target, receipt, seed, hold, ErrMigrationMismatch
	}
	if len(spec.Artifacts.Members) != len(target.Members) {
		return target, receipt, seed, hold, ErrMigrationMismatch
	}
	sidecars := make(map[string]HashiCorpFirstStartRestore, len(target.Members))
	for _, m := range target.Members {
		ma, ok := spec.Artifacts.Members[m.NodeID]
		if !ok {
			return target, receipt, seed, hold, ErrMigrationMismatch
		}
		var side HashiCorpFirstStartRestore
		if err := decodeWholeCanonical(ma.Sidecar, &side); err != nil {
			return target, receipt, seed, hold, err
		}
		if err := ValidateHashiCorpFirstStartRestore(side, authority, target, receipt, seed, m.NodeID); err != nil {
			return target, receipt, seed, hold, err
		}
		sidecars[m.NodeID] = side
		var leaf HashiCorpFirstStartServingHold
		if err := decodeWholeCanonical(ma.ServingHold, &leaf); err != nil {
			return target, receipt, seed, hold, err
		}
		if err := validateFirstStartServingHold(leaf); err != nil {
			return target, receipt, seed, hold, err
		}
		sideSHA := nativeVerificationSHA(ma.Sidecar)
		holdSHA := hashWholeCanonical(spec.Artifacts.ActivationHold)
		wantLeaf, err := buildFirstStartServingHold(hold, m.NodeID, spec.AuthorityService, sideSHA)
		if err != nil || leaf != wantLeaf {
			return target, receipt, seed, hold, ErrMigrationMismatch
		}
		var origin firstStartServingHistoryOrigin
		if err := decodeWholeCanonical(ma.ServingHistoryOrigin, &origin); err != nil {
			return target, receipt, seed, hold, err
		}
		leafSHA := nativeVerificationSHA(ma.ServingHold)
		if err := validateFirstStartServingHistoryOrigin(origin, firstStartServingBinding{hold: hold, leaf: leaf, holdSHA: holdSHA, leafSHA: leafSHA}); err != nil {
			return target, receipt, seed, hold, err
		}
		if len(ma.EngineIdentity) == 0 || len(ma.BootstrapState) == 0 {
			return target, receipt, seed, hold, fmt.Errorf("%w: member identity/bootstrap evidence missing", ErrMigrationMismatch)
		}
		var identity hashicorpraft.Identity
		if err := decodeWholeCanonical(ma.EngineIdentity, &identity); err != nil {
			return target, receipt, seed, hold, err
		}
		var bootstrap firstStartServingHistoryBootstrap
		if err := decodeWholeCanonical(ma.BootstrapState, &bootstrap); err != nil {
			return target, receipt, seed, hold, err
		}
		expected, err := wholeExpectedIdentity(target, m.NodeID)
		if err != nil || identity != expected {
			return target, receipt, seed, hold, ErrEngineIdentity
		}
		if bootstrap.Engine != identity.Engine || bootstrap.FormatVersion != identity.FormatVersion || bootstrap.NodeID != m.NodeID || bootstrap.ClusterID != target.ClusterID || bootstrap.PeerNodeID != m.PeerNodeID || bootstrap.Incarnation != m.Incarnation || bootstrap.Epoch != target.Epoch || bootstrap.GroupID != target.GroupID || bootstrap.Generation != target.Generation || bootstrap.ConfigurationSHA256 != identity.ConfigurationSHA256 || (bootstrap.State != "initializing" && bootstrap.State != "complete") {
			return target, receipt, seed, hold, ErrEngineIdentity
		}
		row, ok := hashicorpSeedMember(seed, m.NodeID)
		if !ok || nativeVerificationSHA(ma.EngineIdentity) != row.IdentitySHA256 {
			return target, receipt, seed, hold, ErrMigrationMismatch
		}
		bootstrap.State = "initializing"
		normalized, err := json.Marshal(bootstrap)
		if err != nil || nativeVerificationSHA(normalized) != row.BootstrapSHA256 || origin.BootstrapSHA256 != row.BootstrapSHA256 {
			return target, receipt, seed, hold, ErrMigrationMismatch
		}
		if len(ma.Complete) != 0 {
			var complete HashiCorpFirstStartActivationComplete
			if err := decodeWholeCanonical(ma.Complete, &complete); err != nil {
				return target, receipt, seed, hold, err
			}
			if err := validateHashiCorpFirstStartActivationComplete(complete); err != nil {
				return target, receipt, seed, hold, err
			}
		}
		if m.NodeID == spec.LeaderNodeID && len(ma.Complete) == 0 {
			return target, receipt, seed, hold, fmt.Errorf("%w: leader completion record missing", ErrMigrationMismatch)
		}
	}
	for node := range spec.Artifacts.Members {
		if !targetHasFirstStartMember(target, node) {
			return target, receipt, seed, hold, ErrMigrationMismatch
		}
	}
	if err := ValidateHashiCorpFirstStartRestoreBundle(bundle, authority, target, receipt, seed, sidecars); err != nil {
		return target, receipt, seed, hold, err
	}
	var release HashiCorpFirstStartActivationRelease
	if err := decodeWholeCanonical(spec.Artifacts.ActivationRelease, &release); err != nil {
		return target, receipt, seed, hold, err
	}
	if err := validateHashiCorpFirstStartActivationRelease(release); err != nil {
		return target, receipt, seed, hold, err
	}
	holdSHA, _ := HashiCorpFirstStartActivationHoldSHA256(hold)
	if release.HoldSHA256 != holdSHA || release.RolloutMigrationID != hold.RolloutMigrationID || release.CompletedInventorySHA256 != completedSHA {
		return target, receipt, seed, hold, ErrMigrationMismatch
	}
	for node, ma := range spec.Artifacts.Members {
		if len(ma.Complete) == 0 {
			continue
		}
		var complete HashiCorpFirstStartActivationComplete
		if err := decodeWholeCanonical(ma.Complete, &complete); err != nil {
			return target, receipt, seed, hold, err
		}
		if complete.RolloutMigrationID != hold.RolloutMigrationID || complete.HoldSHA256 != holdSHA || complete.ReleaseSHA256 != nativeVerificationSHA(spec.Artifacts.ActivationRelease) || complete.CompletedInventorySHA256 != completedSHA {
			return target, receipt, seed, hold, fmt.Errorf("%w: completion chain differs for %s", ErrMigrationMismatch, node)
		}
	}
	if err := ctx.Err(); err != nil {
		return target, receipt, seed, hold, err
	}
	return target, receipt, seed, hold, nil
}

func exactWholeTargetMaps(spec HashiCorpInitializationTransitionSpec, target HashiCorpTargetManifest) error {
	if len(spec.Endpoints) != len(target.Members) || len(spec.AuthorityDirectories) != len(target.Members) || !targetHasFirstStartMember(target, spec.LeaderNodeID) {
		return ErrMigrationMismatch
	}
	seen := make(map[string]struct{}, len(target.Members))
	paths := make(map[string]string, len(target.Members))
	urls := make(map[string]struct{}, len(target.Members))
	for _, m := range target.Members {
		if _, ok := seen[m.NodeID]; ok {
			return ErrMigrationMismatch
		}
		seen[m.NodeID] = struct{}{}
		endpoint, directory := spec.Endpoints[m.NodeID], spec.AuthorityDirectories[m.NodeID]
		if endpoint == "" || directory == "" || !filepath.IsAbs(directory) || filepath.Clean(directory) != directory {
			return ErrMigrationMismatch
		}
		parsed, err := url.Parse(endpoint)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || (parsed.Path != "" && parsed.Path != "/") || parsed.RawPath != "" || parsed.String() != endpoint {
			return ErrMigrationMismatch
		}
		canonicalEndpoint := strings.TrimRight(endpoint, "/")
		if _, ok := urls[canonicalEndpoint]; ok {
			return ErrMigrationMismatch
		}
		urls[canonicalEndpoint] = struct{}{}

		for other, path := range paths {
			if path == directory || strings.HasPrefix(path, directory+string(filepath.Separator)) || strings.HasPrefix(directory, path+string(filepath.Separator)) {
				return fmt.Errorf("%w: target roots %s and %s overlap", ErrMigrationMismatch, other, m.NodeID)
			}
		}
		paths[m.NodeID] = directory
	}
	for id := range spec.Endpoints {
		if _, ok := seen[id]; !ok {
			return ErrMigrationMismatch
		}
	}
	for id := range spec.AuthorityDirectories {
		if _, ok := seen[id]; !ok {
			return ErrMigrationMismatch
		}
	}
	return nil
}

func hashWholeCanonical(raw []byte) string { return nativeVerificationSHA(raw) }

func decodeWholeCanonical(raw []byte, out any) error {
	if len(raw) == 0 || len(raw) > MaxHashiCorpInitializationTransitionProofBytes {
		return raftstore.ErrObservationLimit
	}
	if err := decodeHashiCorpObservedJSON(raw, out); err != nil {
		return err
	}
	canonical, err := json.Marshal(out)
	if err != nil || !reflect.DeepEqual(canonical, raw) {
		return fmt.Errorf("%w: noncanonical transition artifact", ErrMigrationMismatch)
	}
	return nil
}
func receiptDigestForWhole(r AuthorityConversionReceipt) string {
	d, _ := AuthorityConversionReceiptSHA256(r)
	return d
}
func holdDigestForWhole(h HashiCorpFirstStartActivationHold) string {
	d, _ := HashiCorpFirstStartActivationHoldSHA256(h)
	return d
}
func cloneWholeArtifactsWithoutSource(a HashiCorpInitializationTransitionArtifacts) HashiCorpInitializationTransitionArtifacts {
	out := a
	out.AuthorityMigration = append([]byte(nil), a.AuthorityMigration...)
	out.TargetManifest = append([]byte(nil), a.TargetManifest...)
	out.Receipt = append([]byte(nil), a.Receipt...)
	out.SeedInventory = append([]byte(nil), a.SeedInventory...)
	out.CompletedInventory = append([]byte(nil), a.CompletedInventory...)
	out.RestoreBundle = append([]byte(nil), a.RestoreBundle...)
	out.ActivationHold = append([]byte(nil), a.ActivationHold...)
	out.ActivationRelease = append([]byte(nil), a.ActivationRelease...)
	out.Members = make(map[string]HashiCorpInitializationTransitionMemberArtifacts, len(a.Members))
	for k, v := range a.Members {
		out.Members[k] = HashiCorpInitializationTransitionMemberArtifacts{Sidecar: append([]byte(nil), v.Sidecar...), ServingHold: append([]byte(nil), v.ServingHold...), ServingHistoryOrigin: append([]byte(nil), v.ServingHistoryOrigin...), Complete: append([]byte(nil), v.Complete...), EngineIdentity: append([]byte(nil), v.EngineIdentity...), BootstrapState: append([]byte(nil), v.BootstrapState...)}
	}
	return out
}
func validateWholeLeader(p ProductInitializationTransitionCapture, spec HashiCorpInitializationTransitionSpec, target HashiCorpTargetManifest, sourceSHA string, artifacts HashiCorpInitializationTransitionArtifacts, requireComplete bool) error {
	c := p.Product.Capture
	if p.Version != ProductInitializationTransitionCaptureVersion || c.AuthorityService != spec.AuthorityService || c.Binding.TargetDigest != target.TargetDigest || c.Durable.Native.SourceImageSHA256 != sourceSHA || c.Binding.ServingHistory == nil || c.Binding.ServingHistory.AuthorizationAttempted || c.Binding.ServingHistory.Granted || c.Binding.ServingHistory.AuthorizationSHA256 != "" || p.SeedTree.ID != p.SeedHistory.SeedID || c.Owner.NodeID != spec.LeaderNodeID {
		return ErrMigrationMismatch
	}
	expected, err := wholeExpectedIdentity(target, spec.LeaderNodeID)
	if err != nil || c.Durable.Native.Identity != expected {
		return ErrEngineIdentity
	}
	if err := validateWholeBinding(c.Binding, artifacts, spec.LeaderNodeID, requireComplete); err != nil {
		return err
	}
	if err := validateWholeSeed(p.SeedHistory, p.SeedTree, artifacts, spec.LeaderNodeID, sourceSHA); err != nil {
		return err
	}
	return nil
}
func validateWholeMember(p HashiCorpMemberInitializationTransitionCapture, spec HashiCorpInitializationTransitionSpec, target HashiCorpTargetManifest, sourceSHA, node string, leader ProductInitializationTransitionCapture, leaderSHA string, artifacts HashiCorpInitializationTransitionArtifacts) error {
	m := p.Member
	if p.Version != HashiCorpMemberInitializationTransitionCaptureVersion || m.ExpectedNodeID != node || m.AuthorityService != spec.AuthorityService || m.Binding.TargetDigest != target.TargetDigest || m.SourceImageSHA256 != sourceSHA || m.LeaderNodeID != spec.LeaderNodeID || m.LeaderTerm != leader.Product.Capture.Owner.Term || m.LeaderEvidenceSHA256 != leaderSHA || m.Binding.ServingHistory == nil || m.Binding.ServingHistory.AuthorizationAttempted || m.Binding.ServingHistory.Granted || p.SeedTree.ID != p.SeedHistory.SeedID {
		return ErrMigrationMismatch
	}
	expected, err := wholeExpectedIdentity(target, node)
	if err != nil || m.Identity != expected || !m.LocalOnly || !sameMemberSharedApplication(m.Application, leader.Product.Capture.Durable.Native.Application) || !reflect.DeepEqual(m.ExpectedApplication, leader.Product.Capture.Durable.Native.Application) || p.TailEntries != leader.Product.TailEntries || !reflect.DeepEqual(p.Domains, leader.Product.Domains) {
		return ErrEngineIdentity
	}
	if err := validateWholeBinding(productBindingFromMember(m.Binding), artifacts, node, false); err != nil {
		return err
	}
	if err := validateWholeSeed(p.SeedHistory, p.SeedTree, artifacts, node, sourceSHA); err != nil {
		return err
	}
	return nil
}

func productBindingFromMember(m HashiCorpMemberStateCaptureBinding) ProductInitializationCaptureBinding {
	return ProductInitializationCaptureBinding{RolloutMigrationID: m.RolloutMigrationID, AuthorityMigrationID: m.AuthorityMigrationID, TargetMigrationID: m.TargetMigrationID, TargetDigest: m.TargetDigest, AuthorityMigrationSHA256: m.AuthorityMigrationSHA256, TargetManifestSHA256: m.TargetManifestSHA256, ReceiptSHA256: m.ReceiptSHA256, RestoreSidecarSHA256: m.RestoreSidecarSHA256, ActivationHoldSHA256: m.ActivationHoldSHA256, ServingHoldSHA256: m.ServingHoldSHA256, ActivationReleaseSHA256: m.ActivationReleaseSHA256, BundleSHA256: m.BundleSHA256, SeedInventorySHA256: m.SeedInventorySHA256, SeedStateSHA256: m.SeedStateSHA256, CompletedInventorySHA256: m.CompletedInventorySHA256, CanonicalRecordsSHA256: m.CanonicalRecordsSHA256, ServingHistory: cloneFirstStartServingHistory(m.ServingHistory)}
}

func validateWholeBinding(binding ProductInitializationCaptureBinding, artifacts HashiCorpInitializationTransitionArtifacts, node string, requireComplete bool) error {
	member, ok := artifacts.Members[node]
	if !ok {
		return ErrMigrationMismatch
	}
	var authority AuthorityMigrationManifest
	var target HashiCorpTargetManifest
	var receipt AuthorityConversionReceipt
	var seed HashiCorpAuthoritySeedInventory
	var hold HashiCorpFirstStartActivationHold
	var completed HashiCorpTargetStateInventory
	for _, record := range []struct {
		raw []byte
		out any
	}{{artifacts.AuthorityMigration, &authority}, {artifacts.TargetManifest, &target}, {artifacts.Receipt, &receipt}, {artifacts.SeedInventory, &seed}, {artifacts.ActivationHold, &hold}, {artifacts.CompletedInventory, &completed}} {
		if err := decodeWholeCanonical(record.raw, record.out); err != nil {
			return err
		}
	}
	receiptSHA, err := AuthorityConversionReceiptSHA256(receipt)
	if err != nil {
		return err
	}
	seedSHA, err := HashiCorpAuthoritySeedInventorySHA256(target, seed)
	if err != nil {
		return err
	}
	inventorySHA, err := HashiCorpTargetStateInventorySHA256(target, completed)
	if err != nil {
		return err
	}
	want := map[string]string{
		authorityMigrationFile:                   nativeVerificationSHA(artifacts.AuthorityMigration),
		hashicorpTargetManifestFile:              nativeVerificationSHA(artifacts.TargetManifest),
		authorityConversionReceiptFile:           nativeVerificationSHA(artifacts.Receipt),
		hashicorpFirstStartRestoreFile:           nativeVerificationSHA(member.Sidecar),
		hashicorpFirstStartActivationHoldFile:    nativeVerificationSHA(artifacts.ActivationHold),
		hashicorpFirstStartServingHoldFile:       nativeVerificationSHA(member.ServingHold),
		authorityConversionInventoryFile:         nativeVerificationSHA(artifacts.CompletedInventory),
		hashicorpFirstStartActivationReleaseFile: nativeVerificationSHA(artifacts.ActivationRelease),
		firstStartServingHistoryOriginFile:       nativeVerificationSHA(member.ServingHistoryOrigin),
		"engine-identity.json":                   nativeVerificationSHA(member.EngineIdentity),
		"bootstrap-state.json":                   nativeVerificationSHA(member.BootstrapState),
	}
	if requireComplete {
		want[hashicorpFirstStartActivationCompleteFile] = nativeVerificationSHA(member.Complete)
	}
	for _, raw := range [][]byte{artifacts.AuthorityMigration, artifacts.TargetManifest, artifacts.Receipt, artifacts.ActivationHold, artifacts.CompletedInventory, artifacts.RestoreBundle, artifacts.ActivationRelease, member.Sidecar, member.ServingHold, member.ServingHistoryOrigin, member.EngineIdentity, member.BootstrapState} {
		if len(raw) == 0 {
			return ErrMigrationMismatch
		}
	}
	if requireComplete && len(member.Complete) == 0 {
		return ErrMigrationMismatch
	}
	var originForBootstrap firstStartServingHistoryOrigin
	if err := decodeWholeCanonical(member.ServingHistoryOrigin, &originForBootstrap); err != nil {
		return err
	}
	row, ok := hashicorpSeedMember(seed, node)
	if !ok {
		return ErrMigrationMismatch
	}
	var sideForRow HashiCorpFirstStartRestore
	if err := decodeWholeCanonical(member.Sidecar, &sideForRow); err != nil {
		return err
	}
	if binding.SeedStateSHA256 != row.StateSHA256 || sideForRow.SeedStateSHA256 != row.StateSHA256 {
		return ErrMigrationMismatch
	}
	var id hashicorpraft.Identity
	if err := decodeWholeCanonical(member.EngineIdentity, &id); err != nil {
		return err
	}
	expectedID, err := wholeExpectedIdentity(target, node)
	if err != nil || id != expectedID || nativeVerificationSHA(member.EngineIdentity) != row.IdentitySHA256 {
		return ErrEngineIdentity
	}
	var boot firstStartServingHistoryBootstrap
	if err := decodeWholeCanonical(member.BootstrapState, &boot); err != nil {
		return err
	}
	if boot.Engine != id.Engine || boot.FormatVersion != id.FormatVersion || boot.ClusterID != id.ClusterID || boot.NodeID != id.NodeID || boot.PeerNodeID != id.PeerNodeID || boot.Incarnation != id.Incarnation || boot.Epoch != id.Epoch || boot.GroupID != id.GroupID || boot.Generation != id.Generation || boot.ConfigurationSHA256 != id.ConfigurationSHA256 || (boot.State != "initializing" && boot.State != "complete") {
		return ErrEngineIdentity
	}
	boot.State = "initializing"
	bootRaw, err := json.Marshal(boot)
	if err != nil || nativeVerificationSHA(bootRaw) != row.BootstrapSHA256 || originForBootstrap.BootstrapSHA256 != row.BootstrapSHA256 {
		return ErrMigrationMismatch
	}
	if binding.RolloutMigrationID != hold.RolloutMigrationID || binding.AuthorityMigrationID != authority.MigrationID || binding.TargetMigrationID != target.MigrationID || binding.TargetDigest != target.TargetDigest || binding.AuthorityMigrationSHA256 != want[authorityMigrationFile] || binding.TargetManifestSHA256 != want[hashicorpTargetManifestFile] || binding.ReceiptSHA256 != receiptSHA || binding.RestoreSidecarSHA256 != want[hashicorpFirstStartRestoreFile] || binding.ActivationHoldSHA256 != holdDigestForWhole(hold) || binding.ServingHoldSHA256 != want[hashicorpFirstStartServingHoldFile] || binding.ActivationReleaseSHA256 != want[hashicorpFirstStartActivationReleaseFile] || binding.BundleSHA256 != hold.BundleSHA256 || binding.SeedInventorySHA256 != seedSHA || binding.SeedStateSHA256 == "" || binding.CompletedInventorySHA256 != inventorySHA {
		return ErrMigrationMismatch
	}
	if requireComplete {
		if binding.ActivationCompleteSHA256 != want[hashicorpFirstStartActivationCompleteFile] {
			return ErrMigrationMismatch
		}
	} else if binding.ActivationCompleteSHA256 != "" {
		return ErrMigrationMismatch
	}
	var side HashiCorpFirstStartRestore
	if err := decodeWholeCanonical(member.Sidecar, &side); err != nil {
		return err
	}
	if binding.SeedStateSHA256 != side.SeedStateSHA256 {
		return ErrMigrationMismatch
	}
	var origin firstStartServingHistoryOrigin
	if err := decodeWholeCanonical(member.ServingHistoryOrigin, &origin); err != nil {
		return err
	}
	h := binding.ServingHistory
	if h == nil || h.Version != firstStartServingHistoryVersion || h.NodeID != node || h.AuthorityService != hold.AuthorityService || h.OriginSHA256 != nativeVerificationSHA(member.ServingHistoryOrigin) || h.ActivationHoldSHA256 != origin.ActivationHoldSHA256 || h.ServingHoldSHA256 != origin.ServingHoldSHA256 || h.SeedInventorySHA256 != origin.SeedInventorySHA256 || h.BootstrapSHA256 != origin.BootstrapSHA256 || h.AuthorizationAttempted || h.AuthorizationSHA256 != "" || h.Granted {
		return ErrInitializationTransitionNotHeld
	}
	canonical, err := json.Marshal(want)
	if err != nil || nativeVerificationSHA(canonical) != binding.CanonicalRecordsSHA256 {
		return ErrMigrationMismatch
	}
	return nil
}

func validateWholeSeed(history HashiCorpSeedHistory, tree hashicorpraft.DurableSnapshotTree, artifacts HashiCorpInitializationTransitionArtifacts, node, sourceSHA string) error {
	var target HashiCorpTargetManifest
	var seed HashiCorpAuthoritySeedInventory
	if err := decodeWholeCanonical(artifacts.TargetManifest, &target); err != nil {
		return err
	}
	if err := decodeWholeCanonical(artifacts.SeedInventory, &seed); err != nil {
		return err
	}
	if history.SourceImageSHA256 != sourceSHA || history.Version != HashiCorpSeedHistoryVerificationVersion || history.SeedID == "" || history.SeedIndex != hashicorpraft.FreshSnapshotIndex || history.SeedTerm != hashicorpraft.FreshSnapshotTerm || history.SeedProducerNodeID == "" || history.SeedProducerPeerNodeID == "" {
		return ErrDiverged
	}
	var row HashiCorpTargetStateRecord
	found := false
	for _, m := range seed.Members {
		if m.NodeID == node {
			row = m
			found = true
			break
		}
	}
	if !found || tree.ID != history.SeedID || tree.Files != row.SnapshotFiles || tree.Bytes != row.SnapshotBytes || tree.SHA256 != row.SnapshotsSHA256 || history.SeedProducerNodeID == "" {
		return ErrDiverged
	}
	producerOK := false
	for _, m := range target.Members {
		if m.NodeID == history.SeedProducerNodeID && m.PeerNodeID == history.SeedProducerPeerNodeID {
			producerOK = true
		}
	}
	if !producerOK {
		return ErrEngineIdentity
	}
	_ = target
	return nil
}

func compareWholeLeaderWindow(a, b ProductInitializationTransitionCapture) error {
	ac, bc := a.Product.Capture, b.Product.Capture
	if ac.Owner != bc.Owner || !reflect.DeepEqual(ac.Binding, bc.Binding) || !reflect.DeepEqual(ac.Durable.Native.Application, bc.Durable.Native.Application) || a.Product.TailEntries != b.Product.TailEntries || a.Product.TailSHA256 != b.Product.TailSHA256 || !reflect.DeepEqual(a.Product.Domains, b.Product.Domains) || !sameWholeSeedTree(a.SeedTree, b.SeedTree) {
		return ErrNotReady
	}
	if err := compareWholeSeedHistoryWindow(a.SeedHistory, b.SeedHistory); err != nil {
		return err
	}
	return nil
}

func sameWholeSeedTree(a, b hashicorpraft.DurableSnapshotTree) bool {
	return a.Version == b.Version && a.ID == b.ID && a.Files == b.Files && a.Bytes == b.Bytes && a.SHA256 == b.SHA256
}

// A fresh read barrier may append another Raft barrier between the two leader
// captures. The immutable seed identity and all non-barrier history must stay
// fixed; only that bounded barrier suffix may advance the counters and log
// digest.
func compareWholeSeedHistoryWindow(a, b HashiCorpSeedHistory) error {
	if a.Version != b.Version || a.SeedID != b.SeedID || a.SeedIndex != b.SeedIndex || a.SeedTerm != b.SeedTerm ||
		a.SeedProducerNodeID != b.SeedProducerNodeID || a.SeedProducerPeerNodeID != b.SeedProducerPeerNodeID ||
		a.SourceImageSHA256 != b.SourceImageSHA256 || a.SeedMetadataSHA256 != b.SeedMetadataSHA256 || a.SeedStateSHA256 != b.SeedStateSHA256 ||
		a.ThroughTerm != b.ThroughTerm || a.Commands != b.Commands || a.Configurations != b.Configurations || a.Noops != b.Noops {
		return ErrNotReady
	}
	if b.Through < a.Through || b.LogCount < a.LogCount || b.Barriers < a.Barriers ||
		b.Through-a.Through != b.LogCount-a.LogCount || b.LogCount-a.LogCount != b.Barriers-a.Barriers {
		return ErrNotReady
	}
	return nil
}

type wholeTransitionBudget struct {
	used  uint64
	limit uint64
}

func (b *wholeTransitionBudget) charge(raw []byte) error {
	if b.used > b.limit || uint64(len(raw)) > b.limit-b.used {
		return raftstore.ErrObservationLimit
	}
	b.used += uint64(len(raw))
	return nil
}
func chargeWholeArtifacts(b *wholeTransitionBudget, a HashiCorpInitializationTransitionArtifacts) error {
	if len(a.Members) > raftstore.MaxObservationRecords {
		return raftstore.ErrObservationLimit
	}
	raws := [][]byte{a.AuthorityMigration, a.TargetManifest, a.Receipt, a.SeedInventory, a.CompletedInventory, a.RestoreBundle, a.ActivationHold, a.ActivationRelease}
	for _, raw := range raws {
		if err := b.charge(raw); err != nil {
			return err
		}
	}
	ids := make([]string, 0, len(a.Members))
	for id := range a.Members {
		if !utf8.ValidString(id) {
			return ErrMigrationMismatch
		}
		if err := b.charge([]byte(id)); err != nil {
			return err
		}
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		m := a.Members[id]
		for _, raw := range [][]byte{m.Sidecar, m.ServingHold, m.ServingHistoryOrigin, m.Complete, m.EngineIdentity, m.BootstrapState} {
			if err := b.charge(raw); err != nil {
				return err
			}
		}
	}
	return nil
}

func sealHashiCorpInitializationTransitionProof(p HashiCorpInitializationTransitionProofSet) (HashiCorpInitializationTransitionProofSet, error) {
	var zero HashiCorpInitializationTransitionProofSet
	raw, err := json.Marshal(p)
	if err != nil {
		return zero, err
	}
	if uint64(len(raw)) > MaxHashiCorpInitializationTransitionProofBytes {
		return zero, raftstore.ErrObservationLimit
	}
	p.SHA256 = nativeVerificationSHA(raw)
	raw, err = json.Marshal(p)
	if err != nil {
		return zero, err
	}
	if err := boundWholeProofJSON(p, raw); err != nil {
		return zero, err
	}
	return p, nil
}

func wholeExpectedIdentity(target HashiCorpTargetManifest, node string) (hashicorpraft.Identity, error) {
	peers := make([]hashicorpraft.Member, 0, len(target.Members))
	var member HashiCorpTargetMember
	for _, m := range target.Members {
		peers = append(peers, hashicorpraft.Member{ID: m.NodeID, Address: m.Address})
		if m.NodeID == node {
			member = m
		}
	}
	if member.NodeID == "" {
		return hashicorpraft.Identity{}, ErrEngineIdentity
	}
	configSHA, err := hashicorpraft.StaticConfigurationSHA256(peers)
	if err != nil {
		return hashicorpraft.Identity{}, err
	}
	return hashicorpraft.Identity{Engine: hashicorpraft.EngineName, FormatVersion: hashicorpraft.FormatVersion, ClusterID: target.ClusterID, NodeID: member.NodeID, PeerNodeID: member.PeerNodeID, Incarnation: member.Incarnation, Epoch: target.Epoch, GroupID: target.GroupID, Generation: target.Generation, ConfigurationSHA256: configSHA}, nil
}

func cloneWholeStringMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func wholeControlEndpoint(origin, service string) string {
	origin = strings.TrimRight(origin, "/")
	if service == "auth" {
		return origin + "/v1/auth/control"
	}
	return origin + "/v1/control"
}
