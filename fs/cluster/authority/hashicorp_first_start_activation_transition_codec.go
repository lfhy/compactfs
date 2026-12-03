package authority

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"time"
	"unicode/utf8"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// Load/Decode validate canonical local bindings only. Neither authenticates a
// source fence or a whole-target proof, opens Raft, nor permits product serving.
func LoadHashiCorpFirstStartActivationTransitionIntent(path string) (HashiCorpFirstStartActivationTransitionIntent, error) {
	var zero HashiCorpFirstStartActivationTransitionIntent
	if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
		return zero, err
	}
	raw, err := readHashiCorpRegularFile(path, MaxHashiCorpFirstStartActivationTransitionBytes)
	if err != nil {
		return zero, err
	}
	return DecodeHashiCorpFirstStartActivationTransitionIntent(raw)
}

func DecodeHashiCorpFirstStartActivationTransitionIntent(raw []byte) (HashiCorpFirstStartActivationTransitionIntent, error) {
	var zero HashiCorpFirstStartActivationTransitionIntent
	if len(raw) == 0 || len(raw) > MaxHashiCorpFirstStartActivationTransitionBytes {
		return zero, raftstore.ErrObservationLimit
	}
	var intent HashiCorpFirstStartActivationTransitionIntent
	if err := decodeHashiCorpObservedJSON(raw, &intent); err != nil {
		return zero, err
	}
	canonical, err := MarshalHashiCorpFirstStartActivationTransitionIntent(intent)
	if err != nil {
		return zero, err
	}
	if !bytes.Equal(raw, canonical) {
		return zero, ErrMigrationMismatch
	}
	return intent, nil
}

func MarshalHashiCorpFirstStartActivationTransitionIntent(intent HashiCorpFirstStartActivationTransitionIntent) ([]byte, error) {
	if err := validateFirstStartActivationTransitionIntent(intent, true); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(intent)
	if err != nil {
		return nil, err
	}
	if err := boundFirstStartActivationTransitionIntent(intent, uint64(len(raw))); err != nil {
		return nil, err
	}
	return raw, nil
}

func sealFirstStartActivationTransitionIntent(intent HashiCorpFirstStartActivationTransitionIntent) (HashiCorpFirstStartActivationTransitionIntent, error) {
	var zero HashiCorpFirstStartActivationTransitionIntent
	if err := validateFirstStartActivationTransitionIntent(intent, false); err != nil {
		return zero, err
	}
	raw, err := json.Marshal(intent)
	if err != nil {
		return zero, err
	}
	intent.SHA256 = nativeVerificationSHA(raw)
	if _, err := MarshalHashiCorpFirstStartActivationTransitionIntent(intent); err != nil {
		return zero, err
	}
	return intent, nil
}

func boundFirstStartActivationTransitionIntent(intent HashiCorpFirstStartActivationTransitionIntent, jsonBytes uint64) error {
	b := wholeTransitionBudget{limit: MaxHashiCorpFirstStartActivationTransitionBytes}
	if jsonBytes > b.limit {
		return raftstore.ErrObservationLimit
	}
	b.used = jsonBytes
	if err := chargeWholeArtifacts(&b, intent.Artifacts); err != nil {
		return err
	}
	for _, value := range []string{intent.AuthorityService, intent.RolloutMigrationID, intent.ReceiptPath, intent.SeedInventoryPath, intent.RestoreBundlePath, intent.SourceImageDirectory, intent.InventoryPath, intent.ReleasedAt} {
		if !utf8.ValidString(value) {
			return ErrMigrationMismatch
		}
		if err := b.charge([]byte(value)); err != nil {
			return err
		}
	}
	for _, paths := range []map[string]string{intent.AuthorityDirectories, intent.StateDirectories} {
		if len(paths) > raftstore.MaxObservationRecords {
			return raftstore.ErrObservationLimit
		}
		for id, path := range paths {
			if !utf8.ValidString(id) || !utf8.ValidString(path) {
				return ErrMigrationMismatch
			}
			if err := b.charge([]byte(id)); err != nil {
				return err
			}
			if err := b.charge([]byte(path)); err != nil {
				return err
			}
		}
	}
	if err := b.charge(intent.SourceImageArtifactBytes); err != nil {
		return err
	}
	var artifact AuthoritySnapshotImageArtifact
	if err := decodeWholeCanonical(intent.SourceImageArtifactBytes, &artifact); err != nil {
		return err
	}
	if artifact.ImageBytes <= 0 || uint64(artifact.ImageBytes) > b.limit-b.used {
		return raftstore.ErrObservationLimit
	}
	return nil
}

func firstStartActivationTransitionAbsolute(path string) bool {
	return path != "" && utf8.ValidString(path) && filepath.IsAbs(path) && filepath.Clean(path) == path && path != string(filepath.Separator)
}

func validateFirstStartActivationTransitionPaths(intent HashiCorpFirstStartActivationTransitionIntent, path string) error {
	files := []string{intent.ReceiptPath, intent.SeedInventoryPath, intent.RestoreBundlePath, intent.InventoryPath}
	if path != "" {
		files = append(files, path)
	}
	if !firstStartActivationTransitionAbsolute(intent.SourceImageDirectory) {
		return ErrMigrationMismatch
	}
	for i, file := range files {
		if !firstStartActivationTransitionAbsolute(file) || pathsOverlapEither(file, intent.SourceImageDirectory) {
			return ErrMigrationMismatch
		}
		for _, other := range files[:i] {
			if pathsOverlapEither(file, other) {
				return ErrMigrationMismatch
			}
		}
		for _, root := range intent.AuthorityDirectories {
			if pathsOverlapEither(file, root) {
				return ErrMigrationMismatch
			}
		}
	}
	roots := make([]string, 0, len(intent.AuthorityDirectories))
	for id, root := range intent.AuthorityDirectories {
		if id == "" || !utf8.ValidString(id) || !firstStartActivationTransitionAbsolute(root) || intent.StateDirectories[id] != filepath.Join(root, hashicorpStateDirName) || pathsOverlapEither(root, intent.SourceImageDirectory) {
			return ErrMigrationMismatch
		}
		roots = append(roots, root)
	}
	if len(intent.StateDirectories) != len(intent.AuthorityDirectories) || firstStartServingReleasePathsOverlap(roots) {
		return ErrMigrationMismatch
	}
	return nil
}

func validateFirstStartActivationTransitionIntent(intent HashiCorpFirstStartActivationTransitionIntent, digest bool) error {
	if intent.Format != hashicorpActivationTransitionIntentFormat || intent.FormatVersion != 1 || !validFirstStartAuthorityService(intent.AuthorityService) || intent.RolloutMigrationID == "" {
		return ErrMigrationMismatch
	}
	if err := boundFirstStartActivationTransitionIntent(intent, 0); err != nil {
		return err
	}
	if err := validateFirstStartActivationTransitionPaths(intent, ""); err != nil {
		return err
	}
	var authority AuthorityMigrationManifest
	if err := decodeWholeCanonical(intent.Artifacts.AuthorityMigration, &authority); err != nil {
		return err
	}
	if err := authority.validate(); err != nil {
		return err
	}
	var target HashiCorpTargetManifest
	if err := decodeWholeCanonical(intent.Artifacts.TargetManifest, &target); err != nil {
		return err
	}
	if err := ValidateHashiCorpTargetManifestForAuthority(target, authority); err != nil {
		return err
	}
	if len(intent.AuthorityDirectories) != len(target.Members) || len(intent.Artifacts.Members) != len(target.Members) {
		return ErrMigrationMismatch
	}
	var receipt AuthorityConversionReceipt
	if err := decodeWholeCanonical(intent.Artifacts.Receipt, &receipt); err != nil {
		return err
	}
	if err := ValidateAuthorityConversionReceiptForTarget(receipt, authority, target); err != nil {
		return err
	}
	var artifact AuthoritySnapshotImageArtifact
	if err := decodeWholeCanonical(intent.SourceImageArtifactBytes, &artifact); err != nil {
		return err
	}
	if artifact.Format != authoritySnapshotImageArtifactFormat || artifact.FormatVersion != authoritySnapshotImageArtifactVersion || artifact.MigrationID != authority.MigrationID || artifact.SourceDigest != authority.SourceDigest || artifact.Destination != authority.Destination || artifact.ImageSHA256 != receipt.ImageSHA256 || artifact.ImageBytes != receipt.ImageBytes || intent.SourceImageSHA256 != artifact.ImageSHA256 {
		return ErrMigrationMismatch
	}
	stamp, err := time.Parse(time.RFC3339, artifact.CreatedAt)
	if err != nil || stamp.UTC().Format(time.RFC3339) != artifact.CreatedAt {
		return ErrMigrationMismatch
	}
	var seed HashiCorpAuthoritySeedInventory
	if err := decodeWholeCanonical(intent.Artifacts.SeedInventory, &seed); err != nil {
		return err
	}
	if err := ValidateHashiCorpAuthoritySeedInventory(target, seed); err != nil {
		return err
	}
	seedSHA, err := HashiCorpAuthoritySeedInventorySHA256(target, seed)
	if err != nil {
		return err
	}
	var hold HashiCorpFirstStartActivationHold
	if err := decodeWholeCanonical(intent.Artifacts.ActivationHold, &hold); err != nil {
		return err
	}
	if err := validateHashiCorpFirstStartActivationHold(hold); err != nil {
		return err
	}
	if hold.RolloutMigrationID != intent.RolloutMigrationID || hold.AuthorityMigrationID != authority.MigrationID || hold.TargetMigrationID != target.MigrationID || hold.TargetDigest != target.TargetDigest || hold.AuthorityService != intent.AuthorityService || !hold.RequireServing || hold.ServingProtocolVersion != HashiCorpFirstStartServingHistoryProtocolVersion || hold.SeedInventorySHA256 != seedSHA || hold.CreatedAt != intent.ReleasedAt {
		return ErrMigrationMismatch
	}
	var completed HashiCorpTargetStateInventory
	if err := decodeWholeCanonical(intent.Artifacts.CompletedInventory, &completed); err != nil {
		return err
	}
	if err := ValidateHashiCorpTargetStateInventory(target, completed); err != nil {
		return err
	}
	completedSHA, err := HashiCorpTargetStateInventorySHA256(target, completed)
	if err != nil {
		return err
	}
	if completedSHA != intent.CompletedInventorySHA256 || nativeVerificationSHA(intent.Artifacts.CompletedInventory) != intent.CompletedInventoryRawSHA256 || completed.CreatedAt != intent.ReleasedAt {
		return ErrMigrationMismatch
	}
	var release HashiCorpFirstStartActivationRelease
	if err := decodeWholeCanonical(intent.Artifacts.ActivationRelease, &release); err != nil {
		return err
	}
	if err := validateHashiCorpFirstStartActivationRelease(release); err != nil {
		return err
	}
	holdSHA := nativeVerificationSHA(intent.Artifacts.ActivationHold)
	if release.HoldSHA256 != holdSHA || release.CompletedInventorySHA256 != completedSHA || release.RolloutMigrationID != hold.RolloutMigrationID || release.ReleasedAt != intent.ReleasedAt {
		return ErrMigrationMismatch
	}
	var bundle HashiCorpFirstStartRestoreBundle
	if err := decodeWholeCanonical(intent.Artifacts.RestoreBundle, &bundle); err != nil {
		return err
	}
	if nativeVerificationSHA(intent.Artifacts.RestoreBundle) != hold.BundleSHA256 {
		return ErrMigrationMismatch
	}
	sidecars := make(map[string]HashiCorpFirstStartRestore, len(target.Members))
	for _, m := range target.Members {
		ma, ok := intent.Artifacts.Members[m.NodeID]
		if !ok || intent.AuthorityDirectories[m.NodeID] == "" || len(ma.Complete) != 0 {
			return ErrMigrationMismatch
		}
		var side HashiCorpFirstStartRestore
		if err := decodeWholeCanonical(ma.Sidecar, &side); err != nil {
			return err
		}
		if err := ValidateHashiCorpFirstStartRestore(side, authority, target, receipt, seed, m.NodeID); err != nil {
			return err
		}
		sidecars[m.NodeID] = side
		var leaf HashiCorpFirstStartServingHold
		if err := decodeWholeCanonical(ma.ServingHold, &leaf); err != nil {
			return err
		}
		wantLeaf, err := buildFirstStartServingHold(hold, m.NodeID, intent.AuthorityService, nativeVerificationSHA(ma.Sidecar))
		if err != nil || leaf != wantLeaf {
			return ErrMigrationMismatch
		}
		var origin firstStartServingHistoryOrigin
		if err := decodeWholeCanonical(ma.ServingHistoryOrigin, &origin); err != nil {
			return err
		}
		if err := validateFirstStartServingHistoryOrigin(origin, firstStartServingBinding{hold: hold, leaf: leaf, holdSHA: holdSHA, leafSHA: nativeVerificationSHA(ma.ServingHold)}); err != nil {
			return err
		}
		var identity hashicorpraft.Identity
		if err := decodeWholeCanonical(ma.EngineIdentity, &identity); err != nil {
			return err
		}
		expected, err := wholeExpectedIdentity(target, m.NodeID)
		if err != nil || identity != expected {
			return ErrEngineIdentity
		}
		var boot firstStartServingHistoryBootstrap
		if err := decodeWholeCanonical(ma.BootstrapState, &boot); err != nil {
			return err
		}
		if boot.State != "complete" || boot.Engine != identity.Engine || boot.FormatVersion != identity.FormatVersion || boot.ClusterID != identity.ClusterID || boot.NodeID != identity.NodeID || boot.PeerNodeID != identity.PeerNodeID || boot.Incarnation != identity.Incarnation || boot.Epoch != identity.Epoch || boot.GroupID != identity.GroupID || boot.Generation != identity.Generation || boot.ConfigurationSHA256 != identity.ConfigurationSHA256 {
			return ErrEngineIdentity
		}
		row, ok := hashicorpSeedMember(seed, m.NodeID)
		if !ok || row.IdentitySHA256 != nativeVerificationSHA(ma.EngineIdentity) {
			return ErrMigrationMismatch
		}
		boot.State = "initializing"
		normalized, err := json.Marshal(boot)
		if err != nil || row.BootstrapSHA256 != nativeVerificationSHA(normalized) || origin.BootstrapSHA256 != row.BootstrapSHA256 {
			return ErrMigrationMismatch
		}
		matched := false
		for _, cr := range completed.Members {
			if cr.NodeID == m.NodeID {
				matched = cr.IdentitySHA256 == nativeVerificationSHA(ma.EngineIdentity) && cr.BootstrapSHA256 == nativeVerificationSHA(ma.BootstrapState)
				break
			}
		}
		if !matched {
			return ErrMigrationMismatch
		}
	}
	if err := ValidateHashiCorpFirstStartRestoreBundle(bundle, authority, target, receipt, seed, sidecars); err != nil {
		return err
	}
	if digest {
		saved := intent.SHA256
		if !isLowerHex(saved, 64) {
			return ErrMigrationMismatch
		}
		intent.SHA256 = ""
		raw, err := json.Marshal(intent)
		if err != nil {
			return err
		}
		if nativeVerificationSHA(raw) != saved {
			return ErrMigrationMismatch
		}
	} else if intent.SHA256 != "" {
		return ErrMigrationMismatch
	}
	return nil
}
