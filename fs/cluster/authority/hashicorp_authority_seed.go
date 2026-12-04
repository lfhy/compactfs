package authority

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lfhy/compactfs/utils"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// HashiCorpAuthoritySeedSpec describes an offline, fresh static-group seed.
// The Authority snapshot image must already have been validated against the
// source migration cut. Each destination is a new member state directory;
// source Authority bytes and the image artifact are never modified. The
// source directory and fence id identify the durable quorum/fencing result
// that must match the migration manifest before any target bytes are written.
//
// This primitive creates fresh HashiCorp configuration/WAL/snapshot state for
// every target member. It deliberately does not convert weighted Raft entries
// into a HashiCorp log: the CPFSAIM1 image is the application baseline and the
// target Raft group starts at its own index/term one. A caller must still run
// the normal Authority open/start and operator fence checks before serving.
type HashiCorpAuthoritySeedSpec struct {
	Authority       AuthorityMigrationManifest
	Target          HashiCorpTargetManifest
	SourceDirectory string
	SourceFenceID   string
	// ConversionReceiptPath is optional. When present, the receipt is an
	// explicit weighted-to-HashiCorp conversion marker and is validated against
	// the source fence, target and CPFSAIM1 image before any destination bytes
	// are written. It is evidence only; seed state remains initializing until
	// a real HashiCorp Node.Start restores it.
	ConversionReceiptPath string
	// SourceMembershipPath is required when the source engine is weighted
	// Raft. It is an independent, canonical sidecar; validating it before
	// staging prevents a target seed from silently inventing source members.
	SourceMembershipPath string
	// SourceCapturePath is optional. When present, the bounded capture artifact
	// is checked against the same source manifest, durable fence/native plan and
	// CPFSAIM1 payload before any member seed bytes are written. This is an
	// offline evidence gate; it does not stop a writer or make fence→start
	// atomic. Empty preserves the established seed-only compatibility path.
	SourceCapturePath string
	ImageDir          string
	Destinations      map[string]string
	Quarantine        string
	Inventory         string
}

// HashiCorpAuthoritySeedInventory records the durable files produced by a
// fresh seed. Its bootstrap markers are intentionally "initializing" until a
// real Node.Start restores the snapshot and publishes the completed marker,
// so it is distinct from HashiCorpTargetStateInventory.
type HashiCorpAuthoritySeedInventory struct {
	Format        string                       `json:"format"`
	FormatVersion uint32                       `json:"format_version"`
	MigrationID   string                       `json:"migration_id"`
	TargetDigest  string                       `json:"target_digest"`
	Members       []HashiCorpTargetStateRecord `json:"members"`
	CreatedAt     string                       `json:"created_at"`
}

// PrepareHashiCorpAuthoritySeed materializes one fresh HashiCorp static-group
// state directory per target member from a validated CPFSAIM1 artifact. The
// operation is offline and fail-closed: destinations must be absent (or all
// already valid for an idempotent retry), every partial state is moved to the
// supplied quarantine directory, and no data is deleted.
//
// A successful return includes a read-only state inventory. If Inventory is
// non-empty, the canonical inventory is also published with no-replace
// semantics before the function returns. Existing serving state is never
// overwritten; use QuarantineHashiCorpTargetState for an explicit rollback.
func PrepareHashiCorpAuthoritySeed(spec HashiCorpAuthoritySeedSpec) (HashiCorpAuthoritySeedInventory, error) {
	var zero HashiCorpAuthoritySeedInventory
	if err := ValidateHashiCorpTargetManifestForAuthority(spec.Target, spec.Authority); err != nil {
		return zero, err
	}
	if strings.TrimSpace(spec.SourceDirectory) == "" || !migrationIDPattern.MatchString(spec.SourceFenceID) {
		return zero, fmt.Errorf("%w: source Authority directory and durable fence id are required", ErrMigrationMismatch)
	}
	if spec.Authority.Destination != (MigrationEngine{Engine: EngineHashiCorpRaft, Version: EngineVersionV1}) {
		return zero, fmt.Errorf("%w: Authority migration destination is not HashiCorp Raft", ErrMigrationMismatch)
	}
	if spec.ImageDir == "" || spec.Quarantine == "" {
		return zero, fmt.Errorf("%w: image and quarantine directories are required", ErrMigrationMismatch)
	}
	destinations, err := normalizeHashiCorpStateDirectories(spec.Target, spec.Destinations, false)
	if err != nil {
		return zero, err
	}
	imageDir, err := filepath.Abs(spec.ImageDir)
	if err != nil {
		return zero, fmt.Errorf("%w: image directory: %v", ErrMigrationMismatch, err)
	}
	quarantine, err := filepath.Abs(spec.Quarantine)
	if err != nil {
		return zero, fmt.Errorf("%w: quarantine directory: %v", ErrMigrationMismatch, err)
	}
	for label, path := range map[string]string{"image": imageDir, "quarantine": quarantine} {
		if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
			return zero, fmt.Errorf("%w: %s path: %v", ErrMigrationMismatch, label, err)
		}
	}
	for _, destination := range destinations {
		if pathsOverlapEither(imageDir, destination) || pathsOverlapEither(quarantine, destination) {
			return zero, fmt.Errorf("%w: seed support path overlaps member state", ErrMigrationMismatch)
		}
	}
	if pathsOverlapEither(imageDir, quarantine) {
		return zero, fmt.Errorf("%w: image and quarantine directories overlap", ErrMigrationMismatch)
	}
	sourceDirectory, err := filepath.Abs(spec.SourceDirectory)
	if err != nil {
		return zero, fmt.Errorf("%w: source Authority directory: %v", ErrMigrationMismatch, err)
	}
	if err := rejectAuthorityMigrationPathSymlinks(sourceDirectory); err != nil {
		return zero, fmt.Errorf("%w: source Authority directory: %v", ErrMigrationMismatch, err)
	}
	for _, path := range destinations {
		if pathsOverlapEither(sourceDirectory, path) || pathsOverlapEither(sourceDirectory, imageDir) || pathsOverlapEither(sourceDirectory, quarantine) {
			return zero, fmt.Errorf("%w: source Authority directory overlaps seed state or support path", ErrMigrationMismatch)
		}
	}
	fence, err := ReadMigrationFence(sourceDirectory, spec.SourceFenceID)
	if err != nil {
		return zero, err
	}
	if err := ValidateHashiCorpAuthoritySeedSourceFence(fence, spec.Authority); err != nil {
		return zero, err
	}
	var membership WeightedSourceMembershipEvidence
	if spec.Authority.Source.Engine == EngineWeightedRaft {
		var loadErr error
		if strings.TrimSpace(spec.SourceMembershipPath) == "" {
			return zero, fmt.Errorf("%w: weighted source membership evidence is required", ErrMigrationMismatch)
		}
		membershipPath, pathErr := filepath.Abs(spec.SourceMembershipPath)
		if pathErr != nil {
			return zero, fmt.Errorf("%w: source membership evidence path: %v", ErrMigrationMismatch, pathErr)
		}
		if err := rejectHashiCorpStatePathSymlinks(membershipPath); err != nil {
			return zero, fmt.Errorf("%w: source membership evidence path: %v", ErrMigrationMismatch, err)
		}
		if pathsOverlapEither(membershipPath, imageDir) || pathsOverlapEither(membershipPath, quarantine) {
			return zero, fmt.Errorf("%w: source membership evidence overlaps seed support path", ErrMigrationMismatch)
		}
		for _, destination := range destinations {
			if pathsOverlapEither(membershipPath, destination) {
				return zero, fmt.Errorf("%w: source membership evidence overlaps member state", ErrMigrationMismatch)
			}
		}
		membership, loadErr = LoadWeightedSourceMembershipEvidence(membershipPath, spec.Authority)
		if loadErr != nil {
			return zero, loadErr
		}
		if err := ValidateWeightedSourceMembershipEvidenceAtSource(sourceDirectory, spec.Authority, membership); err != nil {
			return zero, err
		}
	}
	inventoryPath := ""
	if spec.Inventory != "" {
		inventoryPath, err = filepath.Abs(spec.Inventory)
		if err != nil {
			return zero, fmt.Errorf("%w: inventory path: %v", ErrMigrationMismatch, err)
		}
		if err := rejectHashiCorpStatePathSymlinks(inventoryPath); err != nil {
			return zero, fmt.Errorf("%w: inventory path: %v", ErrMigrationMismatch, err)
		}
		for _, destination := range destinations {
			if pathsOverlapEither(inventoryPath, destination) || pathsOverlapEither(inventoryPath, quarantine) || pathsOverlapEither(inventoryPath, imageDir) || pathsOverlapEither(inventoryPath, sourceDirectory) {
				return zero, fmt.Errorf("%w: inventory path overlaps seed state or support path", ErrMigrationMismatch)
			}
		}
	}
	artifact, payload, err := LoadAuthoritySnapshotImageArtifact(imageDir, spec.Authority)
	if err != nil {
		return zero, err
	}
	if sourceCapturePath := strings.TrimSpace(spec.SourceCapturePath); sourceCapturePath != "" {
		capturePath, pathErr := filepath.Abs(sourceCapturePath)
		if pathErr != nil {
			return zero, fmt.Errorf("%w: source capture path: %v", ErrMigrationMismatch, pathErr)
		}
		if err := rejectHashiCorpStatePathSymlinks(capturePath); err != nil {
			return zero, fmt.Errorf("%w: source capture path: %v", ErrMigrationMismatch, err)
		}
		supportPaths := map[string]string{"image": imageDir, "source Authority": sourceDirectory, "quarantine": quarantine, "inventory": inventoryPath}
		for label, path := range supportPaths {
			if path == "" {
				continue
			}
			if pathsOverlapEither(capturePath, path) {
				return zero, fmt.Errorf("%w: source capture overlaps %s path", ErrMigrationMismatch, label)
			}
		}
		for node, destination := range destinations {
			if pathsOverlapEither(capturePath, destination) {
				return zero, fmt.Errorf("%w: source capture overlaps member state %q", ErrMigrationMismatch, node)
			}
		}
		capture, loadErr := LoadMigrationSourceCapture(capturePath)
		if loadErr != nil {
			return zero, fmt.Errorf("%w: load source capture: %v", ErrMigrationMismatch, loadErr)
		}
		if bindErr := ValidateMigrationSourceCaptureAtSource(sourceDirectory, capture, spec.Authority, fence.NativeMigrationID); bindErr != nil {
			return zero, fmt.Errorf("%w: validate source capture: %v", ErrMigrationMismatch, bindErr)
		}
		if capture.SourceFenceID != spec.SourceFenceID || capture.SourceImageSHA256 != artifact.ImageSHA256 ||
			capture.SourceImageSHA256 != AuthoritySnapshotImageSHA256(payload) || int64(len(capture.SourceImage)) != artifact.ImageBytes ||
			!bytes.Equal(capture.SourceImage, payload) {
			return zero, fmt.Errorf("%w: source capture fence or image differs from seed artifact", ErrMigrationMismatch)
		}
	}
	if spec.ConversionReceiptPath != "" {
		if err := validateHashiCorpAuthoritySeedConversionReceipt(spec, fence, membership, artifact, payload, imageDir, sourceDirectory, quarantine, destinations); err != nil {
			return zero, err
		}
	}
	allMembers := make([]hashicorpraft.Member, 0, len(spec.Target.Members))
	for _, member := range spec.Target.Members {
		allMembers = append(allMembers, hashicorpraft.Member{ID: member.NodeID, Address: member.Address})
	}

	// An all-present target is an idempotent retry. Inspect it before touching
	// anything, including the quarantine path. A mixed target is ambiguous and
	// must be resolved by the operator rather than guessed at here.
	present := 0
	for _, member := range spec.Target.Members {
		info, statErr := os.Lstat(destinations[member.NodeID])
		if statErr == nil {
			if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
				return zero, fmt.Errorf("%w: destination state for %q is not a regular directory", ErrMigrationMismatch, member.NodeID)
			}
			present++
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return zero, fmt.Errorf("%w: inspect destination state for %q: %v", ErrMigrationMismatch, member.NodeID, statErr)
		}
	}
	if present == len(spec.Target.Members) {
		// Idempotence must remain bound to the artifact supplied by this retry.
		// The portable seed inventory hashes files and metadata, but does not
		// carry the opaque CPFSAIM1 payload digest. Revalidate each still-fresh
		// snapshot before accepting an all-present retry, so a target seeded from
		// another image cannot be mistaken for the requested image.
		for _, member := range spec.Target.Members {
			destination := destinations[member.NodeID]
			if _, validateErr := hashicorpraft.ValidateFreshStaticSnapshot(hashicorpraft.FreshSnapshotValidationSpec{
				Dir: destination,
				Identity: hashicorpraft.IdentitySpec{
					ClusterID: spec.Target.ClusterID, NodeID: member.NodeID, PeerNodeID: member.PeerNodeID,
					Incarnation: member.Incarnation, Epoch: member.Epoch, GroupID: spec.Target.GroupID,
					Generation: spec.Target.Generation, Members: allMembers,
				},
				PayloadSHA256: artifact.ImageSHA256,
			}); validateErr != nil {
				return zero, fmt.Errorf("%w: existing seed member %q does not match image artifact: %v", ErrMigrationMismatch, member.NodeID, validateErr)
			}
		}
		inventory, err := inspectHashiCorpAuthoritySeed(spec.Target, destinations, time.Now().UTC())
		if err != nil {
			return zero, err
		}
		if inventoryPath != "" {
			if err := PublishHashiCorpAuthoritySeedInventory(inventoryPath, spec.Target, inventory); err != nil {
				return zero, err
			}
			return LoadHashiCorpAuthoritySeedInventory(inventoryPath, spec.Target)
		}
		return inventory, nil
	}
	if present != 0 {
		return zero, fmt.Errorf("%w: target has a partial set of member state directories", ErrMigrationMismatch)
	}

	type stagedState struct {
		node        string
		stage       string
		destination string
	}
	staged := make([]stagedState, 0, len(spec.Target.Members))
	quarantinePublished := func() error {
		if len(staged) == 0 {
			return nil
		}
		if err := utils.MkdirAll(quarantine, 0700); err != nil {
			return err
		}
		var joined error
		for _, item := range staged {
			for _, source := range []string{item.stage, item.destination} {
				info, statErr := os.Lstat(source)
				if errors.Is(statErr, os.ErrNotExist) {
					continue
				}
				if statErr != nil {
					joined = errors.Join(joined, statErr)
					continue
				}
				if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
					joined = errors.Join(joined, fmt.Errorf("%w: partial state %s is not a directory", ErrMigrationMismatch, source))
					continue
				}
				target := filepath.Join(quarantine, hashicorpStateNodeSuffix(item.node))
				if _, targetErr := os.Lstat(target); targetErr == nil {
					joined = errors.Join(joined, fmt.Errorf("%w: quarantine already contains %q", ErrMigrationMismatch, item.node))
					continue
				} else if !errors.Is(targetErr, os.ErrNotExist) {
					joined = errors.Join(joined, targetErr)
					continue
				}
				if renameErr := os.Rename(source, target); renameErr != nil {
					joined = errors.Join(joined, renameErr)
				} else if syncErr := utils.SyncDir(filepath.Dir(source)); syncErr != nil {
					joined = errors.Join(joined, syncErr)
				}
				break
			}
		}
		if inventoryPath != "" {
			if info, statErr := os.Lstat(inventoryPath); statErr == nil {
				if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
					joined = errors.Join(joined, fmt.Errorf("%w: seed inventory is not a regular file", ErrMigrationMismatch))
				} else {
					inventoryTarget := filepath.Join(quarantine, "seed-inventory-"+spec.Target.MigrationID+".json")
					if _, targetErr := os.Lstat(inventoryTarget); errors.Is(targetErr, os.ErrNotExist) {
						if renameErr := os.Rename(inventoryPath, inventoryTarget); renameErr != nil {
							joined = errors.Join(joined, renameErr)
						} else if syncErr := utils.SyncDir(filepath.Dir(inventoryPath)); syncErr != nil {
							joined = errors.Join(joined, syncErr)
						}
					} else if targetErr == nil {
						joined = errors.Join(joined, fmt.Errorf("%w: quarantine already contains seed inventory", ErrMigrationMismatch))
					} else {
						joined = errors.Join(joined, targetErr)
					}
				}
			} else if !errors.Is(statErr, os.ErrNotExist) {
				joined = errors.Join(joined, statErr)
			}
		}
		joined = errors.Join(joined, utils.SyncDir(quarantine))
		return joined
	}
	fail := func(cause error) (HashiCorpAuthoritySeedInventory, error) {
		return zero, errors.Join(cause, quarantinePublished())
	}

	for _, member := range spec.Target.Members {
		destination := destinations[member.NodeID]
		if err := utils.MkdirAll(filepath.Dir(destination), 0700); err != nil {
			return fail(err)
		}
		stage := destination + ".compactfs-hashicorp-seed-" + spec.Target.MigrationID + "-" + hashicorpStateNodeSuffix(member.NodeID)
		if _, statErr := os.Lstat(stage); statErr == nil {
			return fail(fmt.Errorf("%w: seed staging directory already exists for %q", ErrMigrationMismatch, member.NodeID))
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return fail(statErr)
		}
		if err := os.Mkdir(stage, 0700); err != nil {
			return fail(fmt.Errorf("%w: create seed staging directory for %q: %v", ErrMigrationMismatch, member.NodeID, err))
		}
		staged = append(staged, stagedState{node: member.NodeID, stage: stage, destination: destination})
		_, err = hashicorpraft.PrepareFreshStaticSnapshot(hashicorpraft.FreshSnapshotSpec{
			Dir: stage,
			Identity: hashicorpraft.IdentitySpec{
				ClusterID: spec.Target.ClusterID, NodeID: member.NodeID, PeerNodeID: member.PeerNodeID,
				Incarnation: member.Incarnation, Epoch: member.Epoch, GroupID: spec.Target.GroupID,
				Generation: spec.Target.Generation, Members: allMembers,
			},
			Payload: payload, PayloadSHA256: artifact.ImageSHA256,
		})
		if err != nil {
			return fail(fmt.Errorf("%w: prepare member %q: %v", ErrMigrationMismatch, member.NodeID, err))
		}
		if _, err := inspectHashiCorpAuthoritySeedMember(spec.Target, member, stage); err != nil {
			return fail(err)
		}
	}
	for _, item := range staged {
		if err := publishHashiCorpDirectoryNoReplace(item.stage, item.destination); err != nil {
			return fail(fmt.Errorf("%w: publish member %q: %v", ErrMigrationMismatch, item.node, err))
		}
		if err := utils.SyncDir(filepath.Dir(item.destination)); err != nil {
			return fail(fmt.Errorf("%w: sync member parent %q: %v", ErrMigrationMismatch, item.node, err))
		}
	}
	inventory, err := inspectHashiCorpAuthoritySeed(spec.Target, destinations, time.Now().UTC())
	if err != nil {
		return fail(err)
	}
	if inventoryPath != "" {
		if err := PublishHashiCorpAuthoritySeedInventory(inventoryPath, spec.Target, inventory); err != nil {
			return fail(err)
		}
		return LoadHashiCorpAuthoritySeedInventory(inventoryPath, spec.Target)
	}
	return inventory, nil
}

func validateHashiCorpAuthoritySeedConversionReceipt(spec HashiCorpAuthoritySeedSpec, fence MigrationFence, membership WeightedSourceMembershipEvidence, artifact AuthoritySnapshotImageArtifact, payload []byte, imageDir, sourceDirectory, quarantine string, destinations map[string]string) error {
	receiptPath, err := filepath.Abs(spec.ConversionReceiptPath)
	if err != nil || receiptPath == "." || receiptPath == string(filepath.Separator) {
		return fmt.Errorf("%w: conversion receipt path is invalid", ErrMigrationMismatch)
	}
	if err := rejectHashiCorpStatePathSymlinks(receiptPath); err != nil {
		return fmt.Errorf("%w: conversion receipt path: %v", ErrMigrationMismatch, err)
	}
	for label, path := range map[string]string{"image": imageDir, "source Authority": sourceDirectory, "quarantine": quarantine} {
		if pathsOverlapEither(receiptPath, path) {
			return fmt.Errorf("%w: conversion receipt overlaps %s path", ErrMigrationMismatch, label)
		}
	}
	for node, destination := range destinations {
		if pathsOverlapEither(receiptPath, destination) {
			return fmt.Errorf("%w: conversion receipt overlaps member state %q", ErrMigrationMismatch, node)
		}
	}
	receipt, err := LoadAuthorityConversionReceipt(receiptPath)
	if err != nil {
		return fmt.Errorf("conversion receipt rejected: %w", err)
	}
	if err := ValidateAuthorityConversionReceiptForTarget(receipt, spec.Authority, spec.Target); err != nil {
		return fmt.Errorf("conversion receipt rejected: %w", err)
	}
	// Older source runtimes persisted their current engine in Destination.
	// Preserve that compatibility while new cross-engine fences already name
	// the post-cut target and therefore need no normalization.
	receiptFence := fence
	receiptFence.Destination = spec.Authority.Destination
	if receipt.SourceFenceID != spec.SourceFenceID || receipt.SourceFenceDigest != authorityConversionDigest(receiptFence) {
		return fmt.Errorf("%w: conversion receipt is not bound to the source fence", ErrMigrationMismatch)
	}
	if receipt.NativeMigrationID != fence.NativeMigrationID {
		return fmt.Errorf("%w: conversion receipt native migration differs from source fence", ErrMigrationMismatch)
	}
	if spec.Authority.Source.Engine == EngineWeightedRaft && receipt.SourceMembershipDigest != authorityConversionDigest(membership) {
		return fmt.Errorf("%w: conversion receipt is not bound to source membership evidence", ErrMigrationMismatch)
	}
	if receipt.ImageSHA256 != artifact.ImageSHA256 || receipt.ImageBytes != artifact.ImageBytes {
		return fmt.Errorf("%w: conversion receipt image artifact differs", ErrMigrationMismatch)
	}
	image, err := DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		return fmt.Errorf("%w: decode conversion receipt image: %v", ErrMigrationMismatch, err)
	}
	if receipt.JournalEntries != image.Applied || receipt.JournalHeadHash != image.HeadHash {
		return fmt.Errorf("%w: conversion receipt image cut differs", ErrMigrationMismatch)
	}
	return nil
}

// ValidateHashiCorpAuthoritySeedSourceFence binds the durable source fence to
// the exact Authority migration cut consumed by the fresh seed. The fence's
// installation path performs the live quorum barrier; this check only binds
// its persisted result and does not claim cross-host or power-loss evidence.
func ValidateHashiCorpAuthoritySeedSourceFence(fence MigrationFence, authority AuthorityMigrationManifest) error {
	if err := authority.validate(); err != nil {
		return err
	}
	if err := fence.validate(); err != nil {
		return err
	}
	sourceEngine := MigrationEngine{Engine: authority.Source.Engine, Version: authority.Source.EngineVersion}
	if fence.AuthorityMigrationID != authority.MigrationID ||
		(fence.Destination != sourceEngine && fence.Destination != authority.Destination) || fence.Source != authority.Source {
		return fmt.Errorf("%w: source fence does not match Authority migration cut", ErrMigrationMismatch)
	}
	return nil
}

const (
	hashicorpAuthoritySeedInventoryFormat  = "compactfs-hashicorp-authority-seed"
	hashicorpAuthoritySeedInventoryVersion = uint32(1)
)

func inspectHashiCorpAuthoritySeed(target HashiCorpTargetManifest, directories map[string]string, now time.Time) (HashiCorpAuthoritySeedInventory, error) {
	if err := ValidateHashiCorpTargetManifest(target); err != nil {
		return HashiCorpAuthoritySeedInventory{}, err
	}
	normalized, err := normalizeHashiCorpStateDirectories(target, directories, true)
	if err != nil {
		return HashiCorpAuthoritySeedInventory{}, err
	}
	inventory := HashiCorpAuthoritySeedInventory{
		Format: hashicorpAuthoritySeedInventoryFormat, FormatVersion: hashicorpAuthoritySeedInventoryVersion,
		MigrationID: target.MigrationID, TargetDigest: target.TargetDigest,
		CreatedAt: now.UTC().Format(time.RFC3339), Members: make([]HashiCorpTargetStateRecord, 0, len(target.Members)),
	}
	for _, member := range target.Members {
		record, err := inspectHashiCorpAuthoritySeedMember(target, member, normalized[member.NodeID])
		if err != nil {
			return HashiCorpAuthoritySeedInventory{}, err
		}
		inventory.Members = append(inventory.Members, record)
	}
	if err := ValidateHashiCorpAuthoritySeedInventory(target, inventory); err != nil {
		return HashiCorpAuthoritySeedInventory{}, err
	}
	return inventory, nil
}

func inspectHashiCorpAuthoritySeedMember(target HashiCorpTargetManifest, member HashiCorpTargetMember, directory string) (HashiCorpTargetStateRecord, error) {
	return inspectHashiCorpTargetStateMemberWithBootstrap(target, member, directory, true)
}

// ValidateHashiCorpAuthoritySeedInventory validates the portable record for
// initializing member state. It does not authorize serving; Node.Start must
// still restore the image and publish a completed bootstrap marker.
func ValidateHashiCorpAuthoritySeedInventory(target HashiCorpTargetManifest, inventory HashiCorpAuthoritySeedInventory) error {
	if err := ValidateHashiCorpTargetManifest(target); err != nil {
		return err
	}
	if inventory.Format != hashicorpAuthoritySeedInventoryFormat || inventory.FormatVersion != hashicorpAuthoritySeedInventoryVersion ||
		inventory.MigrationID != target.MigrationID || inventory.TargetDigest != target.TargetDigest || len(inventory.Members) != len(target.Members) {
		return fmt.Errorf("%w: HashiCorp seed inventory identity or version mismatch", ErrMigrationMismatch)
	}
	if created, err := time.Parse(time.RFC3339, inventory.CreatedAt); err != nil || created.UTC().Format(time.RFC3339) != inventory.CreatedAt {
		return fmt.Errorf("%w: invalid HashiCorp seed inventory timestamp", ErrMigrationMismatch)
	}
	want := make(map[string]struct{}, len(target.Members))
	for _, member := range target.Members {
		want[member.NodeID] = struct{}{}
	}
	previous := ""
	seen := make(map[string]bool, len(inventory.Members))
	for _, record := range inventory.Members {
		if previous != "" && record.NodeID <= previous {
			return fmt.Errorf("%w: HashiCorp seed inventory members are not sorted", ErrMigrationMismatch)
		}
		if seen[record.NodeID] {
			return fmt.Errorf("%w: duplicate HashiCorp seed inventory member %q", ErrMigrationMismatch, record.NodeID)
		}
		if _, ok := want[record.NodeID]; !ok {
			return fmt.Errorf("%w: unknown HashiCorp seed inventory member %q", ErrMigrationMismatch, record.NodeID)
		}
		for name, digest := range map[string]string{
			"identity_sha256": record.IdentitySHA256, "raft_store_sha256": record.RaftStoreSHA256,
			"bootstrap_sha256": record.BootstrapSHA256, "snapshots_sha256": record.SnapshotsSHA256,
			"state_sha256": record.StateSHA256,
		} {
			if !isLowerHex(digest, 64) {
				return fmt.Errorf("%w: invalid %s for %q", ErrMigrationMismatch, name, record.NodeID)
			}
		}
		if record.StateSHA256 != combinedStateDigest(record.IdentitySHA256, record.RaftStoreSHA256, record.BootstrapSHA256, record.SnapshotsSHA256) {
			return fmt.Errorf("%w: seed state digest does not cover %q", ErrMigrationMismatch, record.NodeID)
		}
		seen[record.NodeID] = true
		previous = record.NodeID
	}
	return nil
}

// LoadHashiCorpAuthoritySeedInventory reads the canonical seed inventory. It
// is evidence for the offline seed only; an initializing marker never
// authorizes serving.
func LoadHashiCorpAuthoritySeedInventory(path string, target HashiCorpTargetManifest) (HashiCorpAuthoritySeedInventory, error) {
	var inventory HashiCorpAuthoritySeedInventory
	normalized, err := normalizeHashiCorpInventoryPath(path)
	if err != nil {
		return inventory, err
	}
	raw, err := readHashiCorpRegularFile(normalized, maxStateInventoryDocumentBytes)
	if err != nil {
		return inventory, fmt.Errorf("%w: read HashiCorp seed inventory: %v", ErrMigrationMismatch, err)
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return inventory, fmt.Errorf("%w: HashiCorp seed inventory: %v", ErrMigrationMismatch, err)
	}
	if err := json.Unmarshal(raw, &inventory); err != nil {
		return inventory, fmt.Errorf("%w: decode HashiCorp seed inventory: %v", ErrMigrationMismatch, err)
	}
	canonical, err := json.Marshal(inventory)
	if err != nil || !bytes.Equal(raw, canonical) {
		return inventory, fmt.Errorf("%w: HashiCorp seed inventory is not canonical JSON", ErrMigrationMismatch)
	}
	if err := ValidateHashiCorpAuthoritySeedInventory(target, inventory); err != nil {
		return inventory, err
	}
	return inventory, nil
}

// PublishHashiCorpAuthoritySeedInventory writes the canonical seed inventory
// without replacement. A changed retry is a fork, just like target state
// inventories; the file is evidence only and never enables serving.
func PublishHashiCorpAuthoritySeedInventory(path string, target HashiCorpTargetManifest, inventory HashiCorpAuthoritySeedInventory) error {
	if err := ValidateHashiCorpAuthoritySeedInventory(target, inventory); err != nil {
		return err
	}
	path, err := filepath.Abs(path)
	if err != nil || path == "." || path == string(filepath.Separator) {
		return fmt.Errorf("%w: invalid HashiCorp seed inventory path", ErrMigrationMismatch)
	}
	if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
		return err
	}
	raw, err := json.Marshal(inventory)
	if err != nil {
		return err
	}
	if info, statErr := os.Lstat(path); statErr == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: seed inventory is not a regular file", ErrMigrationMismatch)
		}
		got, readErr := readHashiCorpRegularFile(path, maxStateInventoryDocumentBytes)
		if readErr != nil {
			return fmt.Errorf("%w: read existing seed inventory: %v", ErrMigrationMismatch, readErr)
		}
		if bytes.Equal(got, raw) {
			return nil
		}
		existing, err := LoadHashiCorpAuthoritySeedInventory(path, target)
		if err != nil {
			return err
		}
		if existing.MigrationID == inventory.MigrationID && existing.TargetDigest == inventory.TargetDigest && slicesEqual(existing.Members, inventory.Members) {
			// CreatedAt records the first durable observation. It must not make
			// a later idempotent retry look like a fork.
			return nil
		}
		return fmt.Errorf("%w: seed inventory already has different bytes", ErrMigrationFork)
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	if err := utils.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".compactfs-hashicorp-seed-inventory-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Link(tmpName, path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return PublishHashiCorpAuthoritySeedInventory(path, target, inventory)
		}
		return fmt.Errorf("%w: publish HashiCorp seed inventory: %v", ErrMigrationMismatch, err)
	}
	return utils.SyncDir(filepath.Dir(path))
}
