package clusterruntime

// This file implements the offline weighted-to-HashiCorp conversion boundary
// between a stopped product source and a fresh HashiCorp target set. It reads
// the captured source cut, the durable source fence/membership and the
// operator's prepared native manifest, publishes the CPFSAIM1 image artifact,
// and writes the canonical conversion receipt consumed by the seed and
// first-start gates. It never opens a source database, starts Raft, imports a
// weighted WAL, or authorizes target serving.

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"time"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
)

// AuthorityConversionSpec is the complete offline conversion input. Every
// path must already exist except the receipt and image artifact destinations.
// Now is operator-owned and becomes both artifact and receipt CreatedAt; an
// exact retry must supply the same value. Inspect ignores Now.
type AuthorityConversionSpec struct {
	AuthoritySource  string
	SourceCapture    string
	SourceMembership string
	NativeManifest   string
	TargetManifest   string
	ImageDirectory   string
	Receipt          string
	Now              time.Time
}

// AuthorityConversionResult is the non-secret summary printed by the CLI. It
// contains digests only; the capture image and native payloads stay in their
// operator-owned files.
type AuthorityConversionResult struct {
	MigrationID          string `json:"migration_id"`
	AuthorityMigrationID string `json:"authority_migration_id"`
	NativeMigrationID    string `json:"native_migration_id"`
	SourceFenceID        string `json:"source_fence_id"`
	SourceCutDigest      string `json:"source_cut_digest"`
	TargetDigest         string `json:"target_digest"`
	ImageSHA256          string `json:"image_sha256"`
	ImageBytes           int64  `json:"image_bytes"`
	JournalEntries       uint64 `json:"journal_entries"`
	JournalHeadHash      string `json:"journal_head_hash"`
	NativeManifestDigest string `json:"native_manifest_digest"`
	NativeDomains        int    `json:"native_domains"`
	FreshAppliedIndex    uint64 `json:"fresh_applied_index"`
	FreshAppliedTerm     uint64 `json:"fresh_applied_term"`
	ReceiptSHA256        string `json:"receipt_sha256"`
	CreatedAt            string `json:"created_at"`
}

type authorityConversionInputs struct {
	paths        map[string]string
	authority    clusterauthority.AuthorityMigrationManifest
	native       NativeMigrationManifest
	capture      clusterauthority.MigrationSourceCapture
	membership   clusterauthority.WeightedSourceMembershipEvidence
	fence        clusterauthority.MigrationFence
	image        clusterauthority.AuthoritySnapshotImage
	target       clusterauthority.HashiCorpTargetManifest
	domains      []clusterauthority.AuthorityConversionDomain
	nativeDigest string
}

// PlanHashiCorpAuthorityConversion validates every input against the same
// durable source cut before publishing anything. The image artifact is
// published only after all source/capture/membership/native/target checks pass;
// the receipt is published last with no-replace semantics.
func PlanHashiCorpAuthorityConversion(spec AuthorityConversionSpec) (AuthorityConversionResult, error) {
	var zero AuthorityConversionResult
	if spec.Now.IsZero() || spec.Now.UTC().Format(time.RFC3339) != spec.Now.UTC().Truncate(time.Second).Format(time.RFC3339) {
		return zero, fmt.Errorf("%w: conversion requires an explicit whole-second UTC created_at", ErrNativeMigration)
	}
	inputs, err := loadAuthorityConversionInputs(spec)
	if err != nil {
		return zero, err
	}
	now := spec.Now.UTC()
	artifact, err := clusterauthority.PublishAuthoritySnapshotImageArtifact(inputs.paths["image directory"], inputs.authority, inputs.capture.SourceImage, now)
	if err != nil {
		return zero, fmt.Errorf("publish image artifact: %w", err)
	}
	receipt, err := clusterauthority.NewAuthorityConversionReceipt(inputs.authority, inputs.fence, inputs.membership, artifact,
		inputs.image, inputs.nativeDigest, inputs.domains, inputs.target, now)
	if err != nil {
		return zero, err
	}
	if err := clusterauthority.ValidateAuthorityConversionReceiptForTarget(receipt, inputs.authority, inputs.target); err != nil {
		return zero, err
	}
	if err := clusterauthority.PublishAuthorityConversionReceipt(inputs.paths["receipt"], receipt); err != nil {
		return zero, fmt.Errorf("publish conversion receipt: %w", err)
	}
	return authorityConversionResult(receipt)
}

// VerifyHashiCorpAuthorityConversion re-reads the published artifact and
// receipt plus every source input, and re-runs the constructor-grade binding
// checks without writing anything. It is the operator's pre-seed gate.
func VerifyHashiCorpAuthorityConversion(spec AuthorityConversionSpec) (AuthorityConversionResult, error) {
	var zero AuthorityConversionResult
	inputs, err := loadAuthorityConversionInputs(spec)
	if err != nil {
		return zero, err
	}
	artifact, payload, err := clusterauthority.LoadAuthoritySnapshotImageArtifact(inputs.paths["image directory"], inputs.authority)
	if err != nil {
		return zero, fmt.Errorf("load image artifact: %w", err)
	}
	if !bytes.Equal(payload, inputs.capture.SourceImage) {
		return zero, fmt.Errorf("%w: published image artifact differs from the capture", clusterauthority.ErrMigrationMismatch)
	}
	receipt, err := clusterauthority.LoadAuthorityConversionReceipt(inputs.paths["receipt"])
	if err != nil {
		return zero, fmt.Errorf("load conversion receipt: %w", err)
	}
	if err := clusterauthority.ValidateAuthorityConversionReceipt(receipt, inputs.authority, inputs.fence, inputs.membership,
		artifact, inputs.image, inputs.nativeDigest, inputs.domains, inputs.target); err != nil {
		return zero, err
	}
	if err := clusterauthority.ValidateAuthorityConversionReceiptForTarget(receipt, inputs.authority, inputs.target); err != nil {
		return zero, err
	}
	return authorityConversionResult(receipt)
}

func authorityConversionResult(receipt clusterauthority.AuthorityConversionReceipt) (AuthorityConversionResult, error) {
	receiptRaw, err := clusterauthority.MarshalAuthorityConversionReceipt(receipt)
	if err != nil {
		return AuthorityConversionResult{}, err
	}
	receiptSum := sha256.Sum256(receiptRaw)
	return AuthorityConversionResult{
		MigrationID: receipt.MigrationID, AuthorityMigrationID: receipt.AuthorityMigrationID,
		NativeMigrationID: receipt.NativeMigrationID, SourceFenceID: receipt.SourceFenceID,
		SourceCutDigest: receipt.SourceCutDigest, TargetDigest: receipt.TargetDigest,
		ImageSHA256: receipt.ImageSHA256, ImageBytes: receipt.ImageBytes,
		JournalEntries: receipt.JournalEntries, JournalHeadHash: receipt.JournalHeadHash,
		NativeManifestDigest: receipt.NativeManifestDigest, NativeDomains: len(receipt.NativeDomains),
		FreshAppliedIndex: receipt.FreshAppliedIndex, FreshAppliedTerm: receipt.FreshAppliedTerm,
		ReceiptSHA256: hex.EncodeToString(receiptSum[:]), CreatedAt: receipt.CreatedAt,
	}, nil
}

func loadAuthorityConversionInputs(spec AuthorityConversionSpec) (authorityConversionInputs, error) {
	var zero authorityConversionInputs
	inputs := []struct {
		label string
		value string
	}{
		{"authority source", spec.AuthoritySource},
		{"source capture", spec.SourceCapture},
		{"source membership", spec.SourceMembership},
		{"native manifest", spec.NativeManifest},
		{"target manifest", spec.TargetManifest},
		{"image directory", spec.ImageDirectory},
		{"receipt", spec.Receipt},
	}
	paths := make(map[string]string, len(inputs))
	for _, input := range inputs {
		if strings.TrimSpace(input.value) == "" {
			return zero, fmt.Errorf("%w: %s path is required", ErrNativeMigration, input.label)
		}
		absolute, err := filepath.Abs(input.value)
		if err != nil || absolute == "." || absolute == string(filepath.Separator) {
			return zero, fmt.Errorf("%w: invalid %s path", ErrNativeMigration, input.label)
		}
		if err := rejectNativeMigrationPathSymlinks(absolute); err != nil {
			return zero, fmt.Errorf("%w: %s path: %v", ErrNativeMigration, input.label, err)
		}
		paths[input.label] = absolute
	}
	for i := 0; i < len(inputs); i++ {
		for j := i + 1; j < len(inputs); j++ {
			left, right := inputs[i].label, inputs[j].label
			// Membership evidence is produced beside the source Authority and
			// may sit inside it; the seed gate accepts that layout. Every other
			// input must be outside the stopped source root.
			if (left == "authority source" && right == "source membership") || (left == "source membership" && right == "authority source") {
				continue
			}
			if nativeMigrationPathsOverlap(paths[left], paths[right]) {
				return zero, fmt.Errorf("%w: %s and %s paths overlap", ErrNativeMigration, left, right)
			}
		}
	}

	var loaded authorityConversionInputs
	loaded.paths = paths
	authorityManifest, err := clusterauthority.LoadAuthorityMigrationManifest(paths["authority source"])
	if err != nil {
		return zero, fmt.Errorf("authority manifest: %w", err)
	}
	if authorityManifest.Source.Engine != clusterauthority.EngineWeightedRaft ||
		authorityManifest.Destination != (clusterauthority.MigrationEngine{Engine: clusterauthority.EngineHashiCorpRaft, Version: clusterauthority.EngineVersionV1}) {
		return zero, fmt.Errorf("%w: conversion requires a weighted source planned to hashicorp/v1", clusterauthority.ErrMigrationMismatch)
	}
	nativeManifest, err := readNativeMigrationManifest(paths["native manifest"])
	if err != nil {
		return zero, fmt.Errorf("native manifest: %w", err)
	}
	if nativeManifest.Phase != nativeMigrationPhasePlan {
		return zero, fmt.Errorf("%w: native manifest is not in prepared phase", clusterauthority.ErrMigrationMismatch)
	}
	if err := ValidateNativeMigrationCutAgainstAuthorityManifest(nativeManifest.Source, authorityManifest, authorityManifest.Destination); err != nil {
		return zero, fmt.Errorf("native cut: %w", err)
	}
	capture, err := clusterauthority.LoadMigrationSourceCapture(paths["source capture"])
	if err != nil {
		return zero, fmt.Errorf("source capture: %w", err)
	}
	if err := clusterauthority.ValidateMigrationSourceCaptureAtSource(paths["authority source"], capture, authorityManifest, nativeManifest.MigrationID); err != nil {
		return zero, fmt.Errorf("source capture at source: %w", err)
	}
	membership, err := clusterauthority.LoadWeightedSourceMembershipEvidence(paths["source membership"], authorityManifest)
	if err != nil {
		return zero, fmt.Errorf("source membership: %w", err)
	}
	if err := clusterauthority.ValidateWeightedSourceMembershipEvidenceAtSource(paths["authority source"], authorityManifest, membership); err != nil {
		return zero, fmt.Errorf("source membership at source: %w", err)
	}
	if !reflect.DeepEqual(membership, capture.Membership) {
		return zero, fmt.Errorf("%w: source membership file differs from capture membership", clusterauthority.ErrMigrationMismatch)
	}
	fence, err := clusterauthority.ReadMigrationFence(paths["authority source"], capture.SourceFenceID)
	if err != nil {
		return zero, fmt.Errorf("source fence: %w", err)
	}
	if fence.NativeMigrationID != nativeManifest.MigrationID || fence.AuthorityMigrationID != authorityManifest.MigrationID ||
		fence.Source != authorityManifest.Source || fence.Destination != authorityManifest.Destination {
		return zero, fmt.Errorf("%w: durable source fence is not bound to the conversion cut", clusterauthority.ErrMigrationMismatch)
	}
	image, err := clusterauthority.DecodeAuthoritySnapshotImage(capture.SourceImage)
	if err != nil {
		return zero, fmt.Errorf("source image: %w", err)
	}
	if err := clusterauthority.ValidateAuthoritySnapshotImageAtMigrationCut(image, authorityManifest); err != nil {
		return zero, fmt.Errorf("source image cut: %w", err)
	}
	target, err := clusterauthority.LoadHashiCorpTargetManifest(paths["target manifest"])
	if err != nil {
		return zero, fmt.Errorf("target manifest: %w", err)
	}
	if err := clusterauthority.ValidateHashiCorpTargetManifestForAuthority(target, authorityManifest); err != nil {
		return zero, fmt.Errorf("target manifest: %w", err)
	}

	domains := make([]clusterauthority.AuthorityConversionDomain, 0, len(nativeManifest.Domains))
	for _, domain := range nativeManifest.Domains {
		domains = append(domains, clusterauthority.AuthorityConversionDomain{
			Domain: domain.Name, Applied: domain.Applied, Bytes: domain.Size,
			Mode: domain.Mode, SHA256: domain.SHA256,
		})
	}
	sort.Slice(domains, func(i, j int) bool { return domains[i].Domain < domains[j].Domain })
	nativeRaw, err := json.Marshal(nativeManifest)
	if err != nil {
		return zero, fmt.Errorf("encode native manifest: %w", err)
	}
	nativeSum := sha256.Sum256(nativeRaw)

	loaded.authority, loaded.native, loaded.capture = authorityManifest, nativeManifest, capture
	loaded.membership, loaded.fence, loaded.image, loaded.target = membership, fence, image, target
	loaded.domains, loaded.nativeDigest = domains, hex.EncodeToString(nativeSum[:])
	return loaded, nil
}
